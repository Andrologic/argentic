//! Exercise the real read-only app-server with an empty account and loopback Responses.
use super::super::{
    context::{additional_context030, output_schema030, parse_envelope030, skill_tool030},
    signals::TurnSignals,
    usage::Ledger,
};
use super::*;
use crate::agsdl_host_codex::protocol::required;
use axum::{body::to_bytes, extract::Request, http::header, Router};
use std::{collections::BTreeSet, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};

const MODEL: &str = "gpt-5.3-codex";
const PROVIDER: &str = "argentic-local";

#[tokio::test]
#[ignore = "requires the official Linux ARM64 Codex 0.180.0 package, /dev/shm and native sandbox"]
async fn real_offline_codex_resume_usage_and_interrupt() {
    timeout(Duration::from_secs(60), exercise())
        .await
        .unwrap()
        .unwrap();
}

async fn exercise() -> HostResult<()> {
    std::env::var_os("ARGENTIC_CODEX_EXECUTABLE").expect("set ARGENTIC_CODEX_EXECUTABLE");
    let temp = physical::physical_tempdir(true);
    let config = crate::test_context::context(temp.path().join("config"));
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let profile = profile::prepare_physical_qa(&config).await?;
    assert_eq!(
        serde_json::from_str::<Value>(&profile.identity())?["version"],
        "0.180.0"
    );
    assert!(!profile.directory.join("codex/auth.json").exists());

    // A reply is released only after the main test has inspected the whole POST.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let (send, mut calls) = mpsc::unbounded_channel();
    let router = Router::new().fallback(move |request: Request| async move {
        let (reply, response) = oneshot::channel::<String>();
        send.send((request, reply)).unwrap();
        (
            [(header::CONTENT_TYPE, "text/event-stream")],
            response.await.unwrap_or_default(),
        )
    });
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let provider = format!(
        r#"model_providers.{PROVIDER}={{name="Argentic Local",base_url="{url}",wire_api="responses",requires_openai_auth=false,supports_websockets=false,stream_max_retries=0,request_max_retries=0}}"#
    );
    let ledger = Ledger::default();
    let key = ("system".into(), "worker".into());
    let mut thread = String::new();
    for step in 1..=3 {
        let mut command = profile.app_server_command(&workspace, true, None)?;
        command.args([
            "-c",
            &format!("model_provider={PROVIDER:?}"),
            "-c",
            &provider,
            "-c",
            "check_for_update_on_startup=false",
            "-c",
            "analytics.enabled=false",
        ]);
        let mut process = ContainedBackgroundProcess::spawn(command).unwrap();
        let mut client = Client::new(
            process.take_stdin().unwrap(),
            process.take_stdout().unwrap(),
        );
        thread = open_thread(&mut client, &profile, &workspace, &url, &thread, step).await?;
        assert!(calls.is_empty(), "unexpected request before turn/start");
        let resources = BTreeMap::from([("demo".into(), format!("proof-context-{step}"))]);
        let turn = client.request("turn/start", json!({
            "threadId":thread, "input":[{"type":"text","text":format!("mission-{step}"),"text_elements":[]}],
            "permissions":"macro-agsdl","approvalPolicy":"never","approvalsReviewer":"user",
            "outputSchema":output_schema030(),"additionalContext":additional_context030(&resources),"effort":"medium"
        })).await?;
        let turn = required(&turn["turn"], "id")?;
        ledger.turn(&key);
        let mut signals = TurnSignals::new(&ledger, &key, &thread, &turn, None);
        let (request, mut reply) = calls.recv().await.unwrap();
        check_post(request, step).await;
        let interrupted = step == 3;
        if interrupted {
            // Keep the HTTP response pending until the native cancellation is confirmed.
            client
                .request("turn/interrupt", json!({"threadId":thread,"turnId":turn}))
                .await?;
            timeout(Duration::from_secs(5), reply.closed())
                .await
                .expect("the interrupted turn kept the HTTP request alive");
        } else {
            reply.send(events(step)).unwrap();
        }
        let mut final_text = None;
        let mut requests = BTreeSet::new();
        loop {
            let event = client.notification().await?;
            let params = &event["params"];
            if interrupted {
                if signals
                    .interrupted(&mut client, &event, &mut requests)
                    .await?
                {
                    assert_eq!(params["turn"]["status"], "interrupted");
                    break;
                }
            } else if !signals.observe(&event)? {
                if event["method"] == "turn/completed" {
                    assert_eq!(params["threadId"], thread);
                    assert_eq!(params["turn"]["id"], turn);
                    assert_eq!(params["turn"]["status"], "completed");
                    break;
                }
                let item = &params["item"];
                if event["method"] == "item/completed" && item["type"] == "agentMessage" {
                    assert_eq!(params["threadId"], thread);
                    assert_eq!(params["turnId"], turn);
                    assert_eq!(item["phase"], "final_answer");
                    let envelope = parse_envelope030(&required(item, "text")?)?;
                    assert_eq!(envelope.submission_json, r#"{"results":{}}"#);
                    assert!(final_text.replace(envelope.text).is_none());
                }
            }
        }
        assert!(signals.failure.is_none());
        let usage = &ledger.finish(&key).entry(Duration::ZERO, interrupted)["usage"];
        assert_eq!(usage["partial"], interrupted);
        if interrupted {
            assert_eq!(usage["samples"], 0);
            assert!(usage["inputTokens"].is_null() && usage["outputTokens"].is_null());
        } else {
            assert_eq!(final_text.unwrap(), format!("Accepted-{step}"));
            assert_eq!(usage["samples"], 1);
            assert_eq!(usage["inputTokens"], 13);
            assert_eq!(usage["outputTokens"], 5);
            assert_eq!(usage["cacheReadTokens"], 2);
            assert_eq!(usage["reasoningTokens"], 1);
        }
        drop(client);
        assert!(process.wait().await.unwrap().success());
        process.terminate_bounded().await.unwrap();
    }
    assert!(
        timeout(Duration::from_millis(100), calls.recv())
            .await
            .is_err(),
        "unexpected fourth request"
    );
    server.abort();
    Ok(())
}

async fn open_thread(
    client: &mut Client,
    profile: &profile::Profile,
    workspace: &Path,
    url: &str,
    previous: &str,
    step: u8,
) -> HostResult<String> {
    client.initialize().await?;
    let config = client
        .request(
            "config/read",
            json!({"includeLayers":true, "cwd":profile.bootstrap}),
        )
        .await?;
    assert_eq!(config["config"]["model_provider"], PROVIDER);
    let provider = &config["config"]["model_providers"][PROVIDER];
    assert_eq!(provider["base_url"], url);
    assert_eq!(provider["requires_openai_auth"], false);
    let account = client
        .request("account/read", json!({"refreshToken":false}))
        .await?;
    assert_eq!(account.get("account"), Some(&Value::Null));
    client
        .preflight(profile, workspace.to_str().unwrap(), true)
        .await?;
    let mut params = json!({
        "model":MODEL, "cwd":profile.bootstrap, "runtimeWorkspaceRoots":[profile.bootstrap],
        "approvalPolicy":"never","approvalsReviewer":"user","permissions":"macro-agsdl",
        "developerInstructions":"Return the structured result."
    });
    let response = if previous.is_empty() {
        params["ephemeral"] = json!(false);
        params["dynamicTools"] = json!([skill_tool030()]);
        client.request("thread/start", params).await?
    } else {
        params["threadId"] = json!(previous);
        client.request("thread/resume", params).await?
    };
    assert_eq!(response["modelProvider"], PROVIDER);
    assert_eq!(response["model"], MODEL);
    assert_eq!(response["approvalPolicy"], "never");
    assert_eq!(response["activePermissionProfile"]["id"], "macro-agsdl");
    assert_eq!(response["cwd"], json!(profile.bootstrap));
    assert_eq!(
        response["runtimeWorkspaceRoots"],
        json!([profile.bootstrap])
    );
    assert_eq!(response["instructionSources"], json!([]));
    let thread = required(&response["thread"], "id")?;
    if !previous.is_empty() {
        assert_eq!(thread, previous);
        client.request("thread/inject_items", json!({"threadId":thread,"items":[{
            "type":"message","role":"developer","content":[{"type":"input_text","text":format!("Current step: {step}.")}]
        }]})).await?;
    }
    Ok(thread)
}

async fn check_post(request: Request, step: u8) {
    assert_eq!(request.method(), "POST");
    assert_eq!(request.uri(), "/v1/responses");
    assert!(!request.headers().contains_key(header::AUTHORIZATION));
    let data = to_bytes(request.into_body(), 1_000_000).await.unwrap();
    let body: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(body["model"], MODEL);
    assert_eq!(body["text"]["format"]["schema"], output_schema030());
    assert!(body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["name"] == "agsdl_load_skill"));
    let has =
        |role: &str, text: &str| {
            body["input"].as_array().unwrap().iter().any(|message| {
                message["role"] == role && message["content"].to_string().contains(text)
            })
        };
    assert!(has("user", &format!("mission-{step}")));
    assert!(body["input"]
        .to_string()
        .contains(&format!("proof-context-{step}")));
    if step > 1 {
        assert!(has("assistant", &format!("Accepted-{}", step - 1)));
        assert!(has("developer", &format!("Current step: {step}.")));
    }
}

fn events(step: u8) -> String {
    let text =
        json!({"text":format!("Accepted-{step}"),"submissionJson":r#"{"results":{}}"#}).to_string();
    let item = json!({"type":"message","id":format!("msg_{step}"),"phase":"final_answer","role":"assistant","status":"completed",
        "content":[{"type":"output_text","text":text,"annotations":[]} ]});
    let id = format!("resp_{step}");
    let events = [
        json!({"type":"response.created","response":{"id":id,"object":"response","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.done","output_index":0,"item":item}),
        json!({"type":"response.completed","response":{"id":id,"object":"response","status":"completed","output":[item],
            "usage":{"input_tokens":13,"input_tokens_details":{"cached_tokens":2},
              "output_tokens":5,"output_tokens_details":{"reasoning_tokens":1},"total_tokens":18}}}),
    ];
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}
