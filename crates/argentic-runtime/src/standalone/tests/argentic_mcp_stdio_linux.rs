use super::*;
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PEER: &str = r#"
import json, os, pathlib, sys, time, urllib.error, urllib.request

def blocked(operation):
    try:
        operation()
    except OSError:
        return True
    return False

def probe(port):
    try:
        urllib.request.urlopen(f"http://127.0.0.2:{port}/", timeout=2).close()
    except urllib.error.HTTPError as error:
        denied_code = error.code
    else:
        denied_code = 200
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2) as reply:
        allowed_body = reply.read().decode()
    pathlib.Path("/tmp/usable").write_text("private")
    return {
        "read": pathlib.Path("allowed").read_text(),
        "restricted": blocked(lambda: pathlib.Path("restricted").read_text()),
        "workspace_read_only": blocked(lambda: pathlib.Path("forbidden").write_text("escape")),
        "outside_read_only": blocked(lambda: pathlib.Path("/escape").write_text("escape")),
        "allowed_network": allowed_body,
        "denied_network": denied_code,
        "denied_dispatched": pathlib.Path("/tmp/denied-called").exists(),
        "host_env": "ARGENTIC_REQUIRE_LANDLOCK" in os.environ,
    }

for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    if method == "initialize":
        result = {"protocolVersion": "2025-11-25", "capabilities": {"tools": {}},
                  "serverInfo": {"name": "fixture", "version": "1"}}
    elif method == "tools/list":
        result = {"tools": [{"name": name, "inputSchema": {"type": "object"}}
                            for name in ("probe", "denied", "block", "crash")]}
    elif method == "tools/call":
        name = request["params"]["name"]
        if name == "crash":
            os._exit(23)
        if name == "block":
            os.fork()
            time.sleep(120)
        if name == "denied":
            pathlib.Path("/tmp/denied-called").touch()
        data = probe(request["params"]["arguments"]["port"]) if name == "probe" else {}
        result = {"content": [{"type": "text", "text": "Sandbox probe"}], "structuredContent": data}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
"#;

fn require_sandbox() -> bool {
    if let Err(error) = argentic_harness::tools::linux_mcp::preflight() {
        assert!(
            !["ARGENTIC_REQUIRE_BWRAP", "ARGENTIC_REQUIRE_LANDLOCK"]
                .iter()
                .any(|name| std::env::var(name).as_deref() == Ok("1")),
            "{error}"
        );
        eprintln!("Skipping Linux MCP stdio test: {error}");
        return false;
    }
    assert!(
        Path::new("/usr/bin/python3").is_file(),
        "The MCP fixture requires system Python"
    );
    true
}

async fn fixture(server: &Server, tag: &str) -> (Fixture, Host, RetainedStart030) {
    let mut doc = document();
    doc["mcpServers"] = json!({"local":{"command":["/usr/bin/python3","-B","peer.py",tag]}});
    doc["agents"]["worker"]["mcpServers"] = json!(["local"]);
    doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only","rules":[
        {"action":"network","match":"127.0.0.1","effect":"allow"},
        {"action":"network","match":"127.0.0.2","effect":"deny"},
        {"action":"read","match":"restricted","effect":"deny"},
        {"action":"mcp","match":"local/*","effect":"allow"},
        {"action":"mcp","match":"local/denied","effect":"deny"}
    ]});
    let mut f = Fixture::new(&doc.to_string());
    for (name, contents) in [
        ("peer.py", PEER),
        ("allowed", "workspace-read"),
        ("restricted", "hidden"),
    ] {
        std::fs::write(f.workspace.join(name), contents).unwrap();
    }
    let mut policy: Value = serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
    policy["permissions"] = json!("full");
    let bytes = serde_json::to_vec(&policy).unwrap();
    std::fs::write(&f.policy, &bytes).unwrap();
    f.digest = digest(bytes);
    let mut cfg = config(&server.base_url, None);
    cfg["shellNetwork"] = json!("intercept");
    let host = open(&f, false)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let run = start(&host).await;
    (f, host, run)
}

fn fixture_processes(tag: &str) -> usize {
    std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter_map(|entry| std::fs::read(entry.path().join("cmdline")).ok())
        .filter(|command| {
            command.starts_with(b"/usr/bin/python3\0")
                && command
                    .split(|&byte| byte == 0)
                    .any(|arg| arg == tag.as_bytes())
        })
        .count()
}

#[tokio::test]
async fn linux_mcp_stdio_confines_the_server_and_joins_its_descendants_on_stop() {
    if !require_sandbox() {
        return;
    }
    let mut server = Server::start().await;
    let tag = uuid::Uuid::new_v4().to_string();
    let (f, host, run) = fixture(&server, &tag).await;
    let first = server.next().await;
    let tools = first.body["tools"].to_string();
    assert!(tools.contains("mcp__local__probe"));
    assert!(!tools.contains("mcp__local__denied"));
    first.tool("mcp__local__denied", json!({}));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let allowed = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut bytes = [0; 1024];
        assert_ne!(stream.read(&mut bytes).await.unwrap(), 0);
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 9\r\n\r\npermitted",
            )
            .await
            .unwrap();
    });
    let second = server.next().await;
    assert!(second.body["messages"]
        .to_string()
        .contains("Unknown or denied MCP tool"));
    second.tool("mcp__local__probe", json!({"port":port}));
    let third = server.next().await;
    let envelope: Value = serde_json::from_str(
        third.body["messages"].as_array().unwrap().last().unwrap()["content"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let result: Value = serde_json::from_str(envelope["text"].as_str().unwrap()).unwrap();
    assert_eq!(
        result["structuredContent"],
        json!({
            "read": "workspace-read",
            "restricted": true,
            "workspace_read_only": true,
            "outside_read_only": true,
            "allowed_network": "permitted",
            "denied_network": 403,
            "denied_dispatched": false,
            "host_env": false
        })
    );
    allowed.await.unwrap();
    assert!(!f.workspace.join("forbidden").exists());

    third.tool("mcp__local__block", json!({}));
    until(async || fixture_processes(&tag) == 2).await;
    host.stop(EngineStopRequest {
        request_id: "stop-linux-stdio".into(),
        system_start_id: run.receipt.identity.system_start_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    assert_eq!(finish(&host, &run).await["verdict"], "cancelled");
    assert_eq!(fixture_processes(&tag), 0);
    close(&host).await;
}

#[tokio::test]
async fn linux_mcp_stdio_reports_a_crash_without_restarting_the_server() {
    if !require_sandbox() {
        return;
    }
    let mut server = Server::start().await;
    let tag = uuid::Uuid::new_v4().to_string();
    let (_f, host, run) = fixture(&server, &tag).await;
    server.next().await.tool("mcp__local__crash", json!({}));
    let next = server.next().await;
    assert!(next.body["messages"]
        .to_string()
        .contains("MCP server is unavailable"));
    assert_eq!(fixture_processes(&tag), 0);
    next.tool("mcp__local__crash", json!({}));
    let done = server.next().await;
    assert_eq!(fixture_processes(&tag), 0);
    submit_done(done);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[tokio::test]
async fn linux_mcp_stdio_retires_the_snapshot_after_live_read_revocation() {
    if !require_sandbox() {
        return;
    }
    let mut server = Server::start().await;
    let tag = uuid::Uuid::new_v4().to_string();
    let (_f, host, run) = fixture(&server, &tag).await;
    let first = server.next().await;
    assert_eq!(fixture_processes(&tag), 1);
    host.policies.0.write().await.policy.permissions = serde_json::from_value(json!({
        "preset":"full",
        "rules":[{"action":"read","match":"allowed","effect":"deny"}]
    }))
    .unwrap();
    // If this call reached the server, two tagged processes would stay live.
    first.tool("mcp__local__block", json!({}));
    let second = server.next().await;
    assert!(second.body["messages"]
        .to_string()
        .contains("MCP call denied"));
    until(async || fixture_processes(&tag) == 0).await;
    submit_done(second);
    completed(&finish(&host, &run).await);
    close(&host).await;
}
