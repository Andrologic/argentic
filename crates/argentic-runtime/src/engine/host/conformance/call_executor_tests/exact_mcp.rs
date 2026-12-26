//! Direct remote calls admitted by an exact server and tool rule.
use super::*;
use crate::test_context::Policy;
use axum::{extract::State, http::StatusCode, response::IntoResponse, routing::post, Json, Router};

type Apply = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

/// A policy change the peer applies while it answers the named method.
struct Change {
    method: &'static str,
    apply: Apply,
}

/// Withdraws every rule of the project layer.
fn withdraw(policy: &Arc<Policy>) -> Apply {
    let policy = policy.clone();
    Box::new(move || Box::pin(async move { policy.set_project(layer(&[])).await }))
}

#[derive(Clone, Default)]
struct Peer {
    /// Methods in arrival order, with the tool name for `tools/call`.
    requests: Arc<Mutex<Vec<String>>>,
    change: Arc<Mutex<Option<Change>>>,
}

impl Peer {
    fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }
    fn calls(&self) -> Vec<String> {
        self.requests()
            .into_iter()
            .filter(|request| request.starts_with("call:"))
            .collect()
    }
}

async fn reply(State(peer): State<Peer>, Json(message): Json<Value>) -> axum::response::Response {
    let method = message["method"].as_str().unwrap();
    peer.requests.lock().unwrap().push(match method {
        "tools/call" => format!("call:{}", message["params"]["name"].as_str().unwrap()),
        method => method.into(),
    });
    let change = peer
        .change
        .lock()
        .unwrap()
        .take_if(|change| change.method == method);
    if let Some(change) = change {
        // Waits for the lease of the current handoff, like a real revocation.
        (change.apply)().await;
    }
    let result = match method {
        "initialize" => json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}}}),
        "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
        "tools/call" => json!({"content":[{"type":"text","text":"found"}]}),
        other => panic!("unexpected MCP method {other}"),
    };
    Json(json!({"jsonrpc":"2.0","id":message["id"],"result":result})).into_response()
}

fn rules(patterns: &[&str]) -> Value {
    let rules: Vec<_> = patterns
        .iter()
        .map(|pattern| json!({"action":"mcp","match":pattern,"effect":"allow"}))
        .collect();
    json!({"preset":"read-only","rules":rules})
}
fn layer(patterns: &[&str]) -> crate::permissions::RequestedPermissions {
    serde_json::from_value(rules(patterns)).unwrap()
}

fn search() -> Value {
    json!({"type":"call","mcp":{"server":"docs","tool":"search"}})
}

struct Run {
    fixture: Fixture,
    config: crate::host::HostContext,
    policy: Arc<Policy>,
    peer: Peer,
    server: tokio::task::JoinHandle<()>,
}

/// A read-only host, capture and project that allow the given patterns.
async fn prepare(document: Value, patterns: [&[&str]; 3]) -> Run {
    prepare_layers(document, patterns.map(rules), true, None).await
}

/// Captured, host and project layers, with optional exact commands in each.
async fn prepare_layers(
    mut document: Value,
    [captured, host, project]: [Value; 3],
    read_only: bool,
    commands: Option<&[&str]>,
) -> Run {
    let peer = Peer::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/mcp", post(reply))
        .with_state(peer.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    document["mcpServers"] = json!({"docs":{"url":format!("http://{addr}/mcp")}});
    let mut fixture = json!({"document":document,"entry":{},"timeline":[],"nativeCalls":true,
        "capturedPermissions":{"agsdlHostPermissions":captured,"readOnly":read_only}});
    if let Some(commands) = commands {
        fixture["linuxReadOnlyCommands"] = json!(commands);
    }
    let fixture = Fixture::new(&fixture.to_string()).await;
    let (config, policy) =
        crate::test_context::context_with_policy(fixture.config.root().to_owned());
    policy
        .set_ceiling(serde_json::from_value(host).unwrap())
        .await;
    policy
        .set_project(serde_json::from_value(project).unwrap())
        .await;
    policy.set_project_read_only(read_only);
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    if let Some(commands) = commands {
        let list = || Some(commands.iter().map(|command| command.to_string()).collect());
        policy.set_commands(list(), list());
    }
    let config = config.with_mcp_http(Arc::new(move |_, server, _, addresses, _| {
        assert_eq!((server, addresses), ("docs", &[addr][..]));
        Some(BTreeMap::new())
    }));
    Run {
        fixture,
        config,
        policy,
        peer,
        server,
    }
}

impl Run {
    fn transport(&self) -> Arc<crate::engine::calls::executor::NativeCallTransport030> {
        Arc::new(crate::engine::calls::executor::NativeCallTransport030 {
            config: self.config.clone(),
            humans: None,
        })
    }
    async fn finish(self) -> (crate::persistence::flow_store030::FlowView030, Peer) {
        let _tasks = start_calls(&self.fixture, self.config.clone(), self.transport());
        let view = finish(&self.fixture).await;
        self.server.abort();
        (view, self.peer)
    }
}

fn error_code(view: &crate::persistence::flow_store030::FlowView030, at: usize) -> Option<&str> {
    match &view.state.activations[at].result {
        Some(WorkResultRecord030::Failed { error }) => Some(&error.code),
        _ => None,
    }
}

#[tokio::test]
async fn exact_rule_runs_a_remote_call_in_a_read_only_project() {
    let exact: &[&str] = &["docs/search"];
    let (view, peer) = prepare(document(search()), [exact; 3]).await.finish().await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert_eq!(peer.calls(), ["call:search"]);
}

#[tokio::test]
async fn refused_calls_never_contact_the_server() {
    let exact: &[&str] = &["docs/search"];
    let cases: [(&str, [&[&str]; 3]); 6] = [
        ("captured host", [&[], exact, exact]),
        ("current host", [exact, &[], exact]),
        ("current project", [exact, exact, &[]]),
        ("another tool", [&["docs/write"]; 3]),
        ("another server", [&["wiki/search"]; 3]),
        ("pattern", [&["docs/*"]; 3]),
    ];
    futures::future::join_all(cases.map(|(name, patterns)| async move {
        let (view, peer) = prepare(document(search()), patterns).await.finish().await;
        assert_eq!(error_code(&view, 0), Some("CALL_FAILED"), "{name}");
        assert_eq!(peer.requests(), [""; 0], "{name}");
    }))
    .await;
}

#[tokio::test]
async fn revocation_after_launch_prevents_the_tool_dispatch() {
    let run = prepare(document(search()), [&["docs/search"]; 3]).await;
    *run.peer.change.lock().unwrap() = Some(Change {
        method: "initialize",
        apply: withdraw(&run.policy),
    });
    let (view, peer) = run.finish().await;
    assert_eq!(error_code(&view, 0), Some("CALL_FAILED"));
    assert_eq!(peer.requests()[0], "initialize");
    assert_eq!(peer.calls(), [""; 0]);
}

#[tokio::test]
async fn revocation_applies_to_the_next_call_of_the_same_tool() {
    let mut doc = document(search());
    doc["flow"]["steps"]["check"]["next"] = json!("again");
    doc["flow"]["steps"]["again"] = search();
    let run = prepare(doc, [&["docs/search"]; 3]).await;
    *run.peer.change.lock().unwrap() = Some(Change {
        method: "tools/call",
        apply: withdraw(&run.policy),
    });
    let (view, peer) = run.finish().await;
    // The first request was already delivered and keeps its result.
    assert_eq!(error_code(&view, 0), None);
    assert_eq!(error_code(&view, 1), Some("CALL_FAILED"));
    assert_eq!(peer.calls(), ["call:search"]);
    assert_eq!(
        peer.requests()
            .iter()
            .filter(|m| *m == "initialize")
            .count(),
        1
    );
}

#[tokio::test]
async fn restart_qualification_checks_the_exact_tool_of_every_call() {
    use crate::engine::calls::executor::qualify_restart;
    let mut doc = document(search());
    doc["flow"]["steps"]["check"]["next"] = json!("read");
    doc["flow"]["steps"]["read"] = json!({"type":"call","mcp":{"server":"docs","tool":"read"}});
    let both: &[&str] = &["docs/search", "docs/read"];
    let run = prepare(doc, [both; 3]).await;
    let capture = flow::inspect_run(
        run.fixture.host.flow030(),
        &run.fixture.host,
        &run.fixture.pool,
        &run.fixture.owner,
    )
    .await
    .unwrap()
    .capture;
    let check = async || {
        let policy = run
            .config
            .lock_ceiling_and_project("project")
            .await
            .unwrap();
        qualify_restart(&run.config, &capture, &policy).map_err(|error| error.code)
    };
    assert_eq!(check().await, Ok(()));
    run.policy.set_project(layer(&["docs/search"])).await;
    assert_eq!(check().await, Err("PERMISSION".into()));
    run.policy.set_project(layer(both)).await;
    run.policy.set_ceiling(layer(&["docs/read"])).await;
    assert_eq!(check().await, Err("PERMISSION".into()));
    run.server.abort();

    // A command in the same flow still needs workspace permissions.
    let mut doc = document(search());
    doc["flow"]["steps"]["check"]["next"] = json!("local");
    doc["flow"]["steps"]["local"] = json!({"type":"call","command":"true"});
    let run = prepare(doc, [both; 3]).await;
    let capture = flow::inspect_run(
        run.fixture.host.flow030(),
        &run.fixture.host,
        &run.fixture.pool,
        &run.fixture.owner,
    )
    .await
    .unwrap()
    .capture;
    let policy = run
        .config
        .lock_ceiling_and_project("project")
        .await
        .unwrap();
    assert_eq!(
        qualify_restart(&run.config, &capture, &policy)
            .unwrap_err()
            .code,
        "PERMISSION"
    );
    run.server.abort();
}

type Rights = Arc<Mutex<BTreeMap<String, Vec<bool>>>>;

/// Records what each admitted agent may do, then submits a result.
struct RecordRights(Rights);
impl AgentExecutor030 for RecordRights {
    fn prepare(&self, work: PreparedEffectiveAgentWork030) -> Result<AttestedWorkPolicy030> {
        use crate::permissions::*;
        let allowed = ["search", "write"]
            .map(|tool| ActionRequest::Mcp {
                server: "docs".into(),
                tool: Some(tool.into()),
            })
            .into_iter()
            .chain([ActionRequest::Shell {
                command: "true".into(),
            }])
            .map(|request| {
                evaluate_effective(work.policy(), &request, ExecutionPurpose::Agent)
                    .unwrap()
                    .effect
                    == Effect::Allow
            })
            .collect();
        self.0
            .lock()
            .unwrap()
            .insert(work.agent().to_owned(), allowed);
        AttestedWorkPolicy030::from_codex(work)
    }
    fn run(
        &self,
        _: AgentWork030,
        events: WorkEventSink030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move {
            let submit = json!({"kind":"submit","callId":"result",
                "argumentsJson":r#"{"results":{"data":true}}"#});
            events.emit(submit, &cancel).await.map(drop)
        })
    }
}

#[tokio::test]
async fn a_direct_call_grant_does_not_extend_agents_in_the_same_flow() {
    let mut doc = document(search());
    doc["agents"] = json!({
        "reader":{"harness":"codex","permissions":"read-only"},
        "searcher":{"harness":"codex","permissions":rules(&["docs/search"])},
        "builder":{"harness":"codex","permissions":"workspace"}
    });
    for agent in doc["agents"].as_object_mut().unwrap().values_mut() {
        agent["results"] = json!({"data":{"required":true}});
    }
    let steps = &mut doc["flow"]["steps"];
    steps["check"]["next"] = json!(["reader", "searcher", "builder"]);
    for agent in ["reader", "searcher", "builder"] {
        steps[agent] = json!({"type":"agent","agent":agent});
    }
    let run = prepare(doc, [&["docs/search"]; 3]).await;
    let rights = Rights::default();
    let _tasks = start_calls_with_agents(
        &run.fixture,
        run.config.clone(),
        run.transport(),
        "codex",
        Arc::new(RecordRights(rights.clone())),
    );
    let view = finish(&run.fixture).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    run.server.abort();
    assert_eq!(run.peer.calls(), ["call:search"]);
    // Columns: docs/search, docs/write, shell.
    assert_eq!(
        *rights.lock().unwrap(),
        BTreeMap::from([
            ("reader".to_owned(), vec![false, false, false]),
            ("searcher".to_owned(), vec![true, false, false]),
            ("builder".to_owned(), vec![true, false, false]),
        ])
    );
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
mod with_commands;
