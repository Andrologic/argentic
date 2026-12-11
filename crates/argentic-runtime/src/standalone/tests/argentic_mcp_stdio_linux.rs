use super::*;
use std::{
    os::unix::fs::{symlink, PermissionsExt},
    path::Path,
    sync::atomic::{AtomicI32, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PEER: &str = r#"
import hashlib, json, os, pathlib, signal, sys, time, urllib.error, urllib.request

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
    shm = os.statvfs("/dev/shm")
    pathlib.Path("/dev/shm/usable").write_text("private")
    return {
        "read": pathlib.Path("allowed").read_text(),
        "restricted": blocked(lambda: pathlib.Path("restricted").read_text()),
        "workspace_read_only": blocked(lambda: pathlib.Path("forbidden").write_text("escape")),
        "outside_read_only": blocked(lambda: pathlib.Path("/escape").write_text("escape")),
        "allowed_network": allowed_body,
        "denied_network": denied_code,
        "denied_dispatched": pathlib.Path("/tmp/denied-called").exists(),
        "host_env": "ARGENTIC_REQUIRE_LANDLOCK" in os.environ,
        "link_target": os.readlink("link"),
        "link_content": pathlib.Path("link").read_text(),
        "snapshot_entries": [name for name in (".git", ".macro", "auth.json",
                                                ".ignore", "ignored", ".env", "secret-link")
                             if os.path.lexists(name)],
        "shm_capacity": shm.f_frsize * shm.f_blocks,
    }

def network(port, count):
    for _ in range(count):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2) as reply:
                status = reply.status
        except urllib.error.HTTPError as error:
            return {"status": error.code}
    return {"status": status, "count": count}

for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    if method == "initialize":
        result = {"protocolVersion": "2025-11-25", "capabilities": {"tools": {}},
                  "serverInfo": {"name": "fixture", "version": "1"}}
    elif method == "tools/list":
        result = {"tools": [{"name": name, "inputSchema": {"type": "object"}}
                            for name in ("probe", "snapshot", "denied", "block", "crash", "network",
                                         "secret-check", "secret-echo", "memory")]}
    elif method == "tools/call":
        name = request["params"]["name"]
        if name == "crash":
            os._exit(23)
        if name == "memory":
            pages = bytearray(96 * 1024 * 1024)
            print(len(pages), file=sys.stderr)
        if name == "block":
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            os.fork()
            time.sleep(120)
        if name == "denied":
            pathlib.Path("/tmp/denied-called").touch()
        args = request["params"]["arguments"]
        data = {}
        if name == "probe":
            data = probe(args["port"])
        if name == "snapshot":
            data = {"read": pathlib.Path("allowed").read_text()}
        if name == "network":
            data = network(args["port"], args["count"])
        if name in ("secret-check", "secret-echo"):
            secret = os.environ["MCP_FIXTURE_SECRET"]
            print(secret, file=sys.stderr, flush=True)
            data = {"received": hashlib.sha256(secret.encode()).hexdigest() == args["digest"]}
            if name == "secret-echo":
                data["echo"] = secret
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

fn local_document(tag: &str) -> Value {
    let mut doc = document();
    doc["mcpServers"] = json!({"local":{"command":["/usr/bin/python3","-B","peer.py",tag]}});
    doc["agents"]["worker"]["mcpServers"] = json!(["local"]);
    doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only","rules":[
        {"action":"network","match":"127.0.0.1","effect":"allow"},
        {"action":"network","match":"127.0.0.2","effect":"deny"},
        {"action":"read","match":"restricted","effect":"deny"},
        {"action":"read","match":".ignore","effect":"deny"},
        {"action":"mcp","match":"local/*","effect":"allow"},
        {"action":"mcp","match":"local/denied","effect":"deny"}
    ]});
    doc
}

async fn unstarted_fixture(server: &Server, tag: &str) -> (Fixture, Host) {
    unstarted_fixture_with_settings(server, tag, json!({})).await
}

async fn unstarted_fixture_with_settings(
    server: &Server,
    tag: &str,
    settings: Value,
) -> (Fixture, Host) {
    fixture_with_document(server, local_document(tag), settings).await
}

async fn fixture_with_document(server: &Server, doc: Value, settings: Value) -> (Fixture, Host) {
    let mut f = Fixture::new(&doc.to_string());
    for (name, contents) in [
        ("peer.py", PEER),
        ("allowed", "workspace-read"),
        ("restricted", "hidden"),
        (".env", "private fixture value"),
        (".ignore", "allowed\n"),
        (".gitignore", "ignored\n"),
        ("ignored", "excluded from the snapshot"),
    ] {
        std::fs::write(f.workspace.join(name), contents).unwrap();
    }
    symlink(f.workspace.join("allowed"), f.workspace.join("link")).unwrap();
    symlink(".env", f.workspace.join("secret-link")).unwrap();
    for name in [".git", ".macro"] {
        std::fs::create_dir(f.workspace.join(name)).unwrap();
        std::fs::write(f.workspace.join(name).join("hidden"), "private").unwrap();
    }
    std::fs::write(f.workspace.join("auth.json"), "{}").unwrap();
    let host = open_fixture(server, &mut f, settings).await;
    (f, host)
}

async fn open_fixture(server: &Server, f: &mut Fixture, settings: Value) -> Host {
    let mut policy: Value = serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
    policy["permissions"] = json!("full");
    let bytes = serde_json::to_vec(&policy).unwrap();
    std::fs::write(&f.policy, &bytes).unwrap();
    f.digest = digest(bytes);
    let mut cfg = config(&server.base_url, None);
    cfg["settings"] = settings;
    cfg["shellNetwork"] = json!("intercept");
    let staging = f.workspace.with_file_name("staging");
    std::fs::create_dir(&staging).unwrap();
    cfg["shellStagingDirectory"] = json!(staging);
    open(f, false)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap()
}

#[tokio::test]
async fn work_cgroup_mcp_reports_oom_to_the_model() {
    let root = std::env::var("ARGENTIC_TEST_CGROUP_ROOT");
    let Ok(root) = root else {
        assert_ne!(std::env::var("ARGENTIC_REQUIRE_CGROUP").as_deref(), Ok("1"));
        return;
    };
    if !require_sandbox() {
        return;
    }
    let mut server = Server::start().await;
    let tag = uuid::Uuid::new_v4().to_string();
    let (_fixture, host) = unstarted_fixture_with_settings(
        &server,
        &tag,
        json!({"shellCgroupRoot": root, "shellWorkMemoryMiB": 48}),
    )
    .await;
    let run = start(&host).await;
    server.next().await.tool("mcp__local__memory", json!({}));
    let reply = server.next().await;
    let result = tool_result(&reply);
    assert_eq!(result["isError"], true, "{result}");
    assert_eq!(result["code"], "WORK_MEMORY_LIMIT", "{result}");
    assert_eq!(
        result["workResources"]["limits"]["memoryBytes"],
        48 * 1024 * 1024
    );
    submit_done(reply);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[tokio::test]
async fn work_cgroup_mcp_survives_shell_pid_denial_between_calls() {
    let Ok(root) = std::env::var("ARGENTIC_TEST_CGROUP_ROOT") else {
        assert_ne!(std::env::var("ARGENTIC_REQUIRE_CGROUP").as_deref(), Ok("1"));
        return;
    };
    if !require_sandbox() {
        return;
    }
    let mut server = Server::start().await;
    let tag = uuid::Uuid::new_v4().to_string();
    let mut doc = local_document(&tag);
    doc["agents"]["worker"]["permissions"]["preset"] = json!("workspace");
    let (_fixture, host) = fixture_with_document(
        &server,
        doc,
        json!({"shellCgroupRoot": root, "shellWorkPids": 24}),
    )
    .await;
    let run = start(&host).await;
    server.next().await.tool("mcp__local__snapshot", json!({}));
    let reply = server.next().await;
    assert_eq!(
        tool_result(&reply)["structuredContent"]["read"],
        "workspace-read"
    );
    let pid = fixture_pids(&tag).next().expect("MCP process is running");
    reply.tool(
        "shell",
        json!({"command": r#"python3 -c '
import errno, os
read_end, write_end = os.pipe()
for _ in range(48):
    try:
        pid = os.fork()
    except OSError as error:
        assert error.errno == errno.EAGAIN
        print("shell reached PID ceiling")
        break
    if pid == 0:
        os.close(write_end)
        os.read(read_end, 1)
        os._exit(0)
else:
    raise AssertionError("PID ceiling was not enforced")
' "#}),
    );
    let reply = server.next().await;
    assert!(
        reply.body["messages"].as_array().unwrap().last().unwrap()["content"]
            .as_str()
            .unwrap()
            .contains("shell reached PID ceiling"),
        "{}",
        reply.body
    );
    reply.tool("mcp__local__snapshot", json!({}));
    let reply = server.next().await;
    assert_eq!(
        tool_result(&reply)["structuredContent"]["read"],
        "workspace-read"
    );
    assert_eq!(fixture_pids(&tag).collect::<Vec<_>>(), [pid]);
    submit_done(reply);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

async fn fixture(server: &Server, tag: &str) -> (Fixture, Host, RetainedStart030) {
    let (f, host) = unstarted_fixture(server, tag).await;
    let run = start(&host).await;
    (f, host, run)
}

fn fixture_pids(tag: &str) -> impl Iterator<Item = u32> + '_ {
    std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .filter_map(move |entry| {
            let pid = entry.file_name().to_str()?.parse().ok()?;
            let command = std::fs::read(entry.path().join("cmdline")).ok()?;
            let tagged = command.starts_with(b"/usr/bin/python3\0")
                && command
                    .split(|&byte| byte == 0)
                    .any(|arg| arg == tag.as_bytes());
            tagged.then_some(pid)
        })
}

fn fixture_processes(tag: &str) -> usize {
    fixture_pids(tag).count()
}

fn parent_pid(pid: u32) -> Option<u32> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))?
        .trim()
        .parse()
        .ok()
}

fn tool_result(request: &Request) -> Value {
    let envelope: Value = serde_json::from_str(
        request.body["messages"].as_array().unwrap().last().unwrap()["content"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    serde_json::from_str(envelope["text"].as_str().unwrap()).unwrap()
}

async fn http_peer() -> (u16, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = [0; 4096];
            if stream.read(&mut request).await.is_ok_and(|n| n != 0) {
                let _ = stream
                    .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        }
    });
    (port, task)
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
    let result = tool_result(&third);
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
            "host_env": false,
            "link_target": "allowed",
            "link_content": "workspace-read",
            "snapshot_entries": [],
            "shm_capacity": 64 * 1024 * 1024
        })
    );
    allowed.await.unwrap();
    assert!(!f.workspace.join("forbidden").exists());

    third.tool("mcp__local__block", json!({}));
    until(async || fixture_processes(&tag) == 2).await;
    let stop = async {
        host.stop(EngineStopRequest {
            request_id: "stop-linux-stdio".into(),
            system_start_id: run.receipt.identity.system_start_id.clone(),
            activation_id: None,
        })
        .await
        .unwrap();
        finish(&host, &run).await
    };
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(8), stop)
            .await
            .unwrap()["verdict"],
        "cancelled"
    );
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

#[tokio::test]
async fn linux_mcp_stdio_discards_replies_when_tool_or_read_access_is_revoked_in_flight() {
    if !require_sandbox() {
        return;
    }
    for (action, path) in [("read", "allowed"), ("mcp", "local/snapshot")] {
        let mut server = Server::start().await;
        let tag = uuid::Uuid::new_v4().to_string();
        let (_f, host, run) = fixture(&server, &tag).await;
        let waiting = host
            .engine
            .flow030()
            .install_operator_test_hook("mcp.dispatch.wait");
        server.next().await.tool("mcp__local__snapshot", json!({}));
        tokio::time::timeout(WAIT_FOR, waiting.reached())
            .await
            .unwrap();
        host.policies.0.write().await.policy.permissions = serde_json::from_value(json!({
            "preset":"full", "rules":[{"action":action,"match":path,"effect":"deny"}]
        }))
        .unwrap();
        waiting.release();
        let reply = server.next().await;
        let result = tool_result(&reply);
        assert_eq!(result["isError"], true, "{result}");
        assert!(
            result.to_string().contains("permissions changed"),
            "{result}"
        );
        assert!(!reply.body.to_string().contains("workspace-read"));
        if action == "read" {
            until(async || fixture_processes(&tag) == 0).await;
        }
        submit_done(reply);
        completed(&finish(&host, &run).await);
        close(&host).await;
    }
}

#[tokio::test]
async fn linux_mcp_stdio_rechecks_network_policy_in_an_existing_session() {
    if !require_sandbox() {
        return;
    }
    let mut server = Server::start().await;
    let tag = uuid::Uuid::new_v4().to_string();
    let (_f, host, run) = fixture(&server, &tag).await;
    let (port, peer) = http_peer().await;
    server
        .next()
        .await
        .tool("mcp__local__network", json!({"port":port, "count":1}));
    let reply = server.next().await;
    assert_eq!(tool_result(&reply)["structuredContent"]["status"], 200);
    host.policies.0.write().await.policy.permissions = serde_json::from_value(json!({
        "preset":"full", "rules":[{"action":"network","match":"127.0.0.1","effect":"deny"}]
    }))
    .unwrap();
    reply.tool("mcp__local__network", json!({"port":port, "count":2}));
    let reply = server.next().await;
    assert_eq!(tool_result(&reply)["structuredContent"]["status"], 403);
    assert_eq!(fixture_processes(&tag), 1);
    submit_done(reply);
    completed(&finish(&host, &run).await);
    peer.abort();
    close(&host).await;
}

#[tokio::test]
async fn linux_mcp_stdio_renews_network_budgets_and_reports_exhaustion() {
    if !require_sandbox() {
        return;
    }
    let mut server = Server::start().await;
    let tag = uuid::Uuid::new_v4().to_string();
    let (_f, host, run) = fixture(&server, &tag).await;
    let (port, peer) = http_peer().await;
    let mut reply = server.next().await;
    for count in [65, 66] {
        reply.tool("mcp__local__network", json!({"port":port, "count":count}));
        reply = server.next().await;
        assert_eq!(
            tool_result(&reply)["structuredContent"],
            json!({"status":200, "count":count})
        );
    }
    reply.tool("mcp__local__network", json!({"port":port, "count":129}));
    let reply = server.next().await;
    assert!(tool_result(&reply)
        .to_string()
        .contains("exceeded its network budget"));
    assert_eq!(fixture_processes(&tag), 0);
    submit_done(reply);
    completed(&finish(&host, &run).await);
    peer.abort();
    close(&host).await;
}

#[test]
fn linux_mcp_stdio_survives_blocking_pool_retirement_and_enforces_tool_timeout() {
    if !require_sandbox() {
        return;
    }
    let blocking_tid = Arc::new(AtomicI32::new(0));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .thread_keep_alive(Duration::from_millis(100))
        .on_thread_start({
            let blocking_tid = blocking_tid.clone();
            // SAFETY: gettid takes no arguments and returns the calling thread ID.
            move || blocking_tid.store(unsafe { libc::gettid() }, Ordering::Relaxed)
        })
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut server = Server::start().await;
        let tag = uuid::Uuid::new_v4().to_string();
        let (_f, host, run) = fixture(&server, &tag).await;
        let first = server.next().await;
        let tid = blocking_tid.load(Ordering::Relaxed);
        assert!(tid > 0);
        let worker = format!("/proc/self/task/{tid}");
        until(async || !Path::new(&worker).exists()).await;
        // The MCP peer is a child of the namespace relay, which Bubblewrap
        // supervises. A surviving peer alone would also match an orphan.
        let host_pid = fixture_pids(&tag)
            .next()
            .and_then(parent_pid)
            .and_then(parent_pid)
            .and_then(parent_pid);
        assert_eq!(
            host_pid,
            Some(std::process::id()),
            "Bubblewrap supervisor must survive idle blocking thread retirement"
        );

        let armed = host
            .engine
            .flow030()
            .install_operator_test_hook("mcp.dispatch.timeout_armed");
        first.tool("mcp__local__block", json!({}));
        tokio::select! {
            _ = armed.reached() => {}
            reply = server.next() => panic!("MCP tool ended before its deadline was armed: {}", tool_result(&reply)),
        }
        until(async || fixture_processes(&tag) == 2).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(30)).await;
        tokio::time::resume();
        armed.release();

        let reply = server.next().await;
        let result = tool_result(&reply);
        assert_eq!(result["isError"], true, "{result}");
        assert_eq!(result["content"][0]["text"], "Local MCP tool timed out", "{result}");
        assert_eq!(fixture_processes(&tag), 0);
        reply.tool("mcp__local__snapshot", json!({}));
        let done = server.next().await;
        let result = tool_result(&done);
        assert_eq!(result["content"][0]["text"], "MCP server is unavailable", "{result}");
        assert_eq!(fixture_processes(&tag), 0);
        submit_done(done);
        completed(&finish(&host, &run).await);
        close(&host).await;
    });
}

#[tokio::test]
async fn linux_mcp_stdio_supplies_declared_secrets_without_publishing_them() {
    if !require_sandbox() {
        return;
    }
    const SECRET: &str = "private-mcp-test-value-46af7f";
    let mut server = Server::start().await;
    let mut doc = local_document("secret-test");
    doc["projectFormat"] = json!("agsdl-project-1");
    doc["mcpServers"]["local"]["command"] = json!(["./peer.py"]);
    doc["mcpFiles"] = json!({"local":["peer.py"]});
    doc["secrets"] = json!({"file":"requirements.json"});
    let mut f = Fixture::new("");
    f.source = f.workspace.with_file_name("project");
    std::fs::create_dir(&f.source).unwrap();
    std::fs::write(f.source.join("agsdl.json"), doc.to_string()).unwrap();
    std::fs::write(
        f.source.join("requirements.json"),
        r#"{"local":["MCP_FIXTURE_SECRET"]}"#,
    )
    .unwrap();
    let script = f.source.join("peer.py");
    std::fs::write(&script, format!("#!/usr/bin/python3\n{PEER}")).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut host = open_fixture(&server, &mut f, json!({})).await;
    host.context = host.context.with_mcp_secrets(Arc::new(|_, server, names| {
        assert_eq!(server, "local");
        assert_eq!(names, ["MCP_FIXTURE_SECRET"]);
        Some(BTreeMap::from([(
            "MCP_FIXTURE_SECRET".into(),
            SECRET.into(),
        )]))
    }));
    let run = start(&host).await;
    let args = json!({"digest":digest(SECRET.as_bytes())});
    server
        .next()
        .await
        .tool("mcp__local__secret-check", args.clone());
    let reply = server.next().await;
    assert!(!reply.body.to_string().contains(SECRET));
    assert_eq!(tool_result(&reply)["structuredContent"]["received"], true);
    reply.tool("mcp__local__secret-echo", args);
    let reply = server.next().await;
    assert!(!reply.body.to_string().contains(SECRET));
    assert_eq!(tool_result(&reply)["isError"], true);
    submit_done(reply);
    completed(&finish(&host, &run).await);
    let tickets: Vec<(String, String)> = sqlx::query_as(
        "SELECT ticket_json,state_json FROM engine_flow030_work_events
            JOIN engine_flow030_work_state USING(system_id,invocation_id,activation_id)",
    )
    .fetch_all(&host.pool)
    .await
    .unwrap();
    for (raw, live) in tickets {
        let ticket =
            crate::persistence::flow_work_protocol030::FlowWorkTicket030::from_storage(&raw, &live)
                .unwrap();
        assert!(!serde_json::to_string(&ticket).unwrap().contains(SECRET));
    }
    let events: Vec<String> = sqlx::query_scalar("SELECT event_json FROM engine_flow030_events")
        .fetch_all(&host.pool)
        .await
        .unwrap();
    assert!(events.iter().all(|event| !event.contains(SECRET)));
    close(&host).await;
}

#[tokio::test]
async fn linux_mcp_stdio_stop_cancels_snapshot_staging() {
    if !require_sandbox() {
        return;
    }
    let server = Server::start().await;
    let tag = uuid::Uuid::new_v4().to_string();
    let (f, host) = unstarted_fixture(&server, &tag).await;
    let files = f.workspace.join("many-files");
    std::fs::create_dir(&files).unwrap();
    for index in 0..8000 {
        std::fs::write(files.join(index.to_string()), "staging test").unwrap();
    }
    let staging = f.workspace.with_file_name("staging");
    let run = start(&host).await;
    until(async || {
        std::fs::read_dir(&staging).unwrap().flatten().any(|entry| {
            std::fs::read_dir(entry.path().join("many-files"))
                .is_ok_and(|mut files| files.next().is_some())
        })
    })
    .await;
    // Other host operations can hold the admission gate for a few
    // milliseconds. Staging itself must not hold it: once the gate is free,
    // the copy must still be in progress and no server may have started.
    let gate = host
        .engine
        .run_admission_lock(&run.receipt.identity.system_start_id);
    let guard = tokio::time::timeout(Duration::from_secs(1), gate.lock())
        .await
        .expect("snapshot staging held the Stop admission gate");
    let copied: usize = std::fs::read_dir(&staging)
        .unwrap()
        .flatten()
        .filter_map(|entry| std::fs::read_dir(entry.path().join("many-files")).ok())
        .map(|files| files.count())
        .sum();
    assert!(copied < 8000, "staging finished before the gate check");
    assert_eq!(fixture_processes(&tag), 0);
    drop(guard);
    host.stop(EngineStopRequest {
        request_id: "stop-during-mcp-snapshot".into(),
        system_start_id: run.receipt.identity.system_start_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    assert_eq!(finish(&host, &run).await["verdict"], "cancelled");
    assert_eq!(fixture_processes(&tag), 0);
    assert!(std::fs::read_dir(staging).unwrap().next().is_none());
    assert!(!server.has_pending_request());
    close(&host).await;
}
