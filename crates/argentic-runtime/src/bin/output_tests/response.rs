use super::{execute, host_golden::Session, reopen_host, serve};
use serde_json::{json, Value};
use std::{collections::BTreeSet, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

/// Accept one provider request and consume its body.
async fn request(provider: &TcpListener) -> TcpStream {
    let mut stream = BufReader::new(provider.accept().await.unwrap().0);
    let mut length = 0;
    loop {
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap_or_default();
        if name.eq_ignore_ascii_case("content-length") {
            length = value.trim().parse().unwrap();
        }
    }
    stream.read_exact(&mut vec![0; length]).await.unwrap();
    stream.into_inner()
}

async fn reply(mut stream: TcpStream, delta: Value, finish: &str) {
    let event = json!({"id":"r","object":"chat.completion.chunk","created":1,"model":"m",
        "choices":[{"index":0,"delta":delta,"finish_reason":finish}],
        "usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}});
    let body = format!("data: {event}\n\ndata: [DONE]\n\n");
    let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close";
    let response = format!("{head}\r\ncontent-length: {}\r\n\r\n{body}", body.len());
    stream.write_all(response.as_bytes()).await.unwrap();
}

/// Poll the projection until the only activation matches.
async fn activation(session: &mut Session, scope: &Value, ready: fn(&Value) -> bool) -> Value {
    loop {
        let page = session.send(json!({"op":"inspect","query":scope})).await;
        let items = page["result"]["items"]
            .as_array()
            .unwrap_or_else(|| panic!("Inspect failed: {page}"));
        let found = items.iter().find(|item| item["kind"] == "activation");
        if let Some(value) = found.map(|item| &item["value"]).filter(|v| ready(v)) {
            return value.clone();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn stdio_returns_only_the_accepted_turn() {
    let provider = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::write(workspace.join("memo.txt"), "coast-37").unwrap();
    // Windows has no Argentic shell.
    let permissions = json!({"preset":"workspace","rules":[{"action":"shell","effect":"deny"}]});
    let source = json!({"contract":"agsdl-0.4.0","id":"response",
        "agents":{"worker":{"harness":"argentic","model":{"name":"local/m"},"permissions":permissions}},
        "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker","instance":"new",
            "prompt":"Read memo.txt and reply with its code.","next":[]}}}});
    std::fs::write(dir.path().join("source.json"), source.to_string()).unwrap();
    let policy = json!({"owner":{"projectId":"project","planId":"response","branch":"standalone"},
        "sourceRevision":"1","permissions":"workspace","readOnly":false});
    std::fs::write(dir.path().join("policy.json"), policy.to_string()).unwrap();
    let config = json!({"personReviewAvailable":false,"providers":{"local":{
        "protocol":"chat-completions","models":["m"],"contextWindowTokens":32768,
        "baseUrl":format!("http://{}/v1", provider.local_addr().unwrap())}}});
    let host = reopen_host(dir.path())
        .await
        .with_argentic(serde_json::from_value(config).unwrap())
        .unwrap();
    let allowed = BTreeSet::from(["argentic".to_owned()]);
    let (mut session, read, write) = Session::new();
    let serving = serve(
        &host,
        BufReader::new(read),
        write,
        std::future::pending(),
        |command| execute(&host, command, &allowed),
    );
    let client = async {
        session.read(true).await;
        let entry = json!({"deliveryId":"entry-1","messageJson":"{}"});
        let started = session
            .send(json!({"op":"start","requestId":"start-1","entry":entry}))
            .await;
        let id = &started["result"]["receipt"]["identity"]["systemStartId"];
        assert!(id.is_string(), "Start failed: {started}");
        let scope = json!({"systemStartId":id,"source":started["result"]["source"]});
        let call = json!({"content":"Checking the memo.","tool_calls":[{"index":0,"id":"c1",
            "type":"function","function":{"name":"read","arguments":"{\"path\":\"memo.txt\"}"}}]});
        reply(request(&provider).await, call, "tool_calls").await;

        // The provider holds the last turn, so the activation cannot finish yet.
        let held = request(&provider).await;
        let running = activation(&mut session, &scope, |value| value["physical"] == true).await;
        let query = json!({"op":"response","systemStartId":id,"activationId":running["id"]});
        assert_eq!(
            session.send(query.clone()).await,
            json!({"result":{"response":null}})
        );
        reply(held, json!({"content":"coast-37"}), "stop").await;

        let done = activation(&mut session, &scope, |value| value["workText"].is_string()).await;
        assert_eq!(done["workText"], "Checking the memo.\ncoast-37");
        assert_eq!(
            session.send(query).await,
            json!({"result":{"response":{
                "text":"coast-37","finishedBy":"turnEnded","results":{}}}})
        );
        let unknown = session
            .send(json!({"op":"response","systemStartId":id,"activationId":"unknown"}))
            .await;
        assert_eq!(unknown["error"]["code"], "CORRELATION");
        let quit = session.send(json!({"op":"quit","approved":[id]})).await;
        assert_eq!(quit["result"]["drained"], true);
    };
    let session = async { tokio::join!(serving, client).0 };
    tokio::time::timeout(Duration::from_secs(30), session)
        .await
        .expect("session stalled")
        .unwrap();
}
