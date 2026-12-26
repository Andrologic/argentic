//! Production call adapter, real confined children, native supervisor and Rust adapters.
use super::*;

#[cfg(any(
    all(target_os = "macos", target_arch = "aarch64"),
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    )
))]
async fn host_fixture(document: Value) -> (Fixture, crate::tasks::StreamTasks) {
    host_fixture_with_entry(document, json!({})).await
}
#[cfg(any(
    all(target_os = "macos", target_arch = "aarch64"),
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    )
))]
async fn host_fixture_with_entry(
    document: Value,
    entry: Value,
) -> (Fixture, crate::tasks::StreamTasks) {
    let f =
        Fixture::new(&json!({"document":document,"entry":entry,"timeline":[]}).to_string()).await;
    let transport = Arc::new(crate::engine::calls::executor::NativeCallTransport030 {
        config: f.config.clone(),
        humans: Some(Arc::new(crate::engine::human::executor::CallHumans030 {
            agent: None,
            app: f.host.clone(),
            pool: f.pool.clone(),
            identity: f.identity.clone(),
        })),
    });
    let tasks = start_calls(&f, f.config.clone(), transport);
    (f, tasks)
}

#[cfg(unix)]
fn start_calls(
    f: &Fixture,
    config: crate::host::HostContext,
    transport: Arc<dyn crate::engine::calls::executor::CallTransport030>,
) -> crate::tasks::StreamTasks {
    start_calls_with_agents(
        f,
        config,
        transport,
        "codex",
        Arc::new(Executor {
            whole_stop: Default::default(),
            steer_script: Default::default(),
            deferred: Default::default(),
            plans: Default::default(),
            running: Arc::new(Mutex::new(Vec::new())),
            wake: watch::channel(0).0,
        }),
    )
}

#[cfg(unix)]
fn start_calls_with_agents(
    f: &Fixture,
    config: crate::host::HostContext,
    transport: Arc<dyn crate::engine::calls::executor::CallTransport030>,
    harness: &str,
    agents: Arc<dyn AgentExecutor030>,
) -> crate::tasks::StreamTasks {
    let tasks = crate::tasks::StreamTasks::default();
    let host = &f.host;
    host.flow030()
        .supervisors
        .reserve(&f.owner.system_start_id)
        .unwrap();
    spawn_supervisor030(
        f.host.clone(),
        f.pool.clone(),
        config.clone(),
        tasks.clone(),
        f.owner.clone(),
        Executors030 {
            agents: std::collections::BTreeMap::from([(harness.into(), agents)]),
            calls: Some(Arc::new(crate::engine::calls::executor::CallExecutor030 {
                config,
                pool: f.pool.clone(),
                tasks: tasks.clone(),
                owner: f.owner.clone(),
                transport,
            })),
            humans: Some(Arc::new(crate::engine::human::executor::HumanExecutor030 {
                pool: f.pool.clone(),
                tasks: tasks.clone(),
            })),
            clock: Some(Arc::new(
                crate::engine::human::executor::HumanClockRuntime030 {
                    app: f.host.clone(),
                    pool: f.pool.clone(),
                    tasks: tasks.clone(),
                    identity: f.identity.clone(),
                },
            )),
        },
    )
    .unwrap();
    tasks
}
#[cfg(unix)]
async fn finish(f: &Fixture) -> crate::persistence::flow_store030::FlowView030 {
    finish_within(f, std::time::Duration::from_secs(25)).await
}
/// Time allowed for a run that moves multi-megabyte outputs. Each engine
/// transition parses and validates them several times; in debug builds on a
/// macOS CI runner, a fixed route of a 2.8 MB output took longer than the
/// 25 seconds `finish` allows. This only bounds a hung run.
#[cfg(unix)]
const LARGE_OUTPUT_RUN: std::time::Duration = std::time::Duration::from_secs(240);
/// Like `finish`, with a longer bound for multi-megabyte outputs.
#[cfg(unix)]
async fn finish_within(
    f: &Fixture,
    within: std::time::Duration,
) -> crate::persistence::flow_store030::FlowView030 {
    let host = &f.host;
    let result = tokio::time::timeout(
        within,
        host.flow030().supervisors.wait(&f.owner.system_start_id),
    )
    .await;
    if result.is_err() {
        host.flow030().supervisors.cancel(&f.owner.system_start_id);
    }
    let cleanup = host
        .flow030()
        .supervisors
        .wait(&f.owner.system_start_id)
        .await;
    assert!(result.is_ok(), "Native call did not terminate");
    cleanup.unwrap();
    let view = flow::inspect_run(host.flow030(), host, &f.pool, &f.owner)
        .await
        .unwrap()
        .flow;
    assert!(view.state.activations.iter().all(|a| !a.physical));
    let page = crate::engine::projection::read(
        host,
        &f.pool,
        crate::engine::projection::RuntimeProjectionQuery030 {
            system_start_id: f.owner.system_start_id.clone(),
            source: serde_json::from_value(f.plan.source.clone()).unwrap(),
            snapshot_id: Some(f.identity.snapshot_id.clone()),
        },
        None,
    )
    .await
    .unwrap();
    for item in page.items {
        if let crate::engine::projection::RuntimeProjectionItem030::Activation { value } = item {
            let activation = view
                .state
                .activations
                .iter()
                .find(|a| a.id == value.id)
                .unwrap();
            assert_eq!(
                value.call_result_json,
                activation
                    .result
                    .as_ref()
                    .filter(|_| {
                        f.plan.steps.iter().any(|s| {
                            Some(&s.address) == activation.step.as_ref() && s.r#type == "call"
                        })
                    })
                    .map(|r| serde_json::to_string(r).unwrap())
            );
        }
    }
    f.pool.close().await;
    view
}
fn document(step: Value) -> Value {
    json!({"contract":"agsdl-0.3.0","id":"native-calls","agents":{},"flow":{"entry":"check","steps":{"check":step}}})
}

#[cfg(any(
    all(target_os = "macos", target_arch = "aarch64"),
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    )
))]
#[cfg_attr(target_os = "linux", ignore = "Requires Bubblewrap and Landlock")]
#[tokio::test]
async fn native_commands_normalize_and_route_without_git_or_agents() {
    for (step, expected) in [
        (
            json!({"type":"call","command":"printf '{\"n\":9007199254740993}'; printf diagnostic >&2; exit 7","parse":"json","next":{"passed":[],"failed":[]}}),
            json!({"outcome":"failed","data":{"exitCode":7,"output":"{\"n\":9007199254740993}diagnostic","value":{"n":9007199254740993u64}}}),
        ),
        (
            json!({"type":"call","command":"printf 'a\\n\\nb\\r\\n'","parse":"lines"}),
            json!({"outcome":"passed","data":{"exitCode":0,"output":"a\n\nb\r\n","value":["a","b"]}}),
        ),
    ] {
        let (f, _) = host_fixture(document(step)).await;
        assert!(!f._temp.path().join("workspace/.git").exists());
        let view = finish(&f).await;
        assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
        let output: Value = serde_json::from_str(
            serde_json::to_value(&view.state.activations[0].result).unwrap()["outputJson"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(output, expected);
    }
    let mut doc = document(
        json!({"type":"call","command":"printf invalid; exit 3","parse":"json","onError":"recover"}),
    );
    doc["flow"]["steps"]["recover"] = json!({"type":"call","command":"printf recovered"});
    let (f, _) = host_fixture(doc).await;
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert!(
        matches!(&view.state.activations[0].result, Some(WorkResultRecord030::Failed { error }) if error.code == "OUTPUT_INVALID")
    );
    assert_eq!(view.state.activations.len(), 2);
    let mut doc = document(
        json!({"type":"call","command":"printf '\\377'","parse":"json","onError":"recover"}),
    );
    doc["flow"]["steps"]["recover"] = json!({"type":"call","command":"true"});
    let (f, _) = host_fixture(doc).await;
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert!(
        matches!(&view.state.activations[0].result, Some(WorkResultRecord030::Failed { error }) if error.code == "OUTPUT_INVALID")
    );
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn native_call_stop_joins_real_child_and_never_starts_successor() {
    let doc = document(
        json!({"type":"call","command":"sleep 120 & printf '%s %s' \"$$\" \"$!\" > pids; wait","next":"after","onError":"after"}),
    );
    stop_and_assert(doc, false).await;
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn native_shutdown_joins_real_call_and_descendant_before_revocation() {
    let doc = document(
        json!({"type":"call","command":"sleep 120 & printf '%s %s' \"$$\" \"$!\" > pids; wait","next":"after","onError":"after"}),
    );
    stop_and_assert(doc, true).await;
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn native_mcp_stop_joins_real_server_and_child() {
    let server = r#"while IFS= read -r line; do case "$line" in *'"method":"initialize"'*) printf '%s\n' '{"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2025-11-25","capabilities":{},"serverInfo":{"name":"fixture","version":"1"}}}' ;; *'"method":"tools/call"'*) sleep 120 & printf '%s %s' "$$" "$!" > pids; wait ;; esac; done"#;
    let mut doc = document(
        json!({"type":"call","mcp":{"server":"local","tool":"check"},"next":"after","onError":"after"}),
    );
    doc["mcpServers"] = json!({"local":{"command":["/bin/sh","-c",server]}});
    stop_and_assert(doc, false).await;
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
async fn stop_and_assert(mut doc: Value, shutdown: bool) {
    doc["flow"]["steps"]["after"] = json!({"type":"call","command":"printf forbidden > successor"});
    let (f, tasks) = host_fixture(doc).await;
    let path = f._temp.path().join("workspace/pids");
    let observed = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Ok(raw) = std::fs::read_to_string(&path) {
                let pids = raw
                    .split_whitespace()
                    .map(|p| p.parse::<i32>().unwrap())
                    .collect::<Vec<_>>();
                if pids.len() == 2 {
                    return pids;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    let host = &f.host;
    let view = if shutdown {
        let generation = host.start_lease().await.unwrap().generation().to_owned();
        let control = host
            .flow030()
            .retiring_controls(&generation)
            .unwrap()
            .into_iter()
            .find(|control| control.identity().system_start_id == f.owner.system_start_id)
            .unwrap();
        let approved = host.shutdown_active_runs(&f.pool).await.unwrap();
        assert_eq!(approved, std::slice::from_ref(&f.owner.system_start_id));
        tokio::time::timeout(
            std::time::Duration::from_secs(20),
            host.prepare_shutdown(&f.pool, &tasks, &approved),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(host.start_lease().await.is_err());
        control.read(&f.pool).await.unwrap()
    } else {
        crate::engine::flow::stop::request(
            host.flow030(),
            &f.pool,
            &tasks,
            &crate::persistence::dto::EngineStopRequest {
                system_start_id: f.owner.system_start_id.clone(),
                request_id: "stop-command".into(),
                activation_id: None,
            },
        )
        .await
        .unwrap();
        finish(&f).await
    };
    let pids = observed.expect("Confined command did not start");
    assert_eq!(view.state.verdict.as_deref(), Some("cancelled"));
    assert!(!view.state.activations.iter().any(|work| work.physical));
    assert_eq!(view.state.activations.len(), 1);
    assert!(!f._temp.path().join("workspace/successor").exists());
    for pid in pids {
        assert_eq!(
            // SAFETY: Signal zero probes each fixture PID without delivering a signal.
            unsafe { libc::kill(pid, 0) },
            -1,
            "Child {pid} survived Stop"
        );
    }
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn native_stdio_mcp_preserves_structured_error_result_and_operands() {
    // The server checks the exact argument bytes before replying, like a real
    // stdio server. No model-side result shortcuts or global MCP clients.
    let server = r#"while IFS= read -r line; do case "$line" in *'"method":"initialize"'*) printf '%s\n' '{"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2025-11-25","capabilities":{},"serverInfo":{"name":"fixture","version":"1"}}}' ;; *'"method":"tools/call"'*) case "$line" in *'9007199254740993'*) printf '%s\n' '{"jsonrpc":"2.0","id":"2","result":{"content":[{"type":"text","text":"failed check"}],"structuredContent":{"n":9007199254740993},"isError":true}}' ;; *) exit 12 ;; esac ;; esac; done"#;
    let mut doc = document(
        json!({"type":"call","mcp":{"server":"local","tool":"check"},"arguments":{"n":{"value":{"$serde_json::private::RawValue":9007199254740993u64}}},"next":{"passed":[],"failed":"after"}}),
    );
    doc["mcpServers"] = json!({"local":{"command":["/bin/sh","-c",server]}});
    doc["flow"]["steps"]["after"] = json!({"type":"call","command":"printf after"});
    let (f, _) = host_fixture(doc).await;
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert_eq!(view.state.activations.len(), 2);
    assert_eq!(
        serde_json::to_value(&view.state.activations[0].result).unwrap()["outputJson"].as_str(),
        Some(r#"{"outcome":"failed","data":{"n":9007199254740993}}"#)
    );
}

#[test]
fn native_preflight_allows_https_mcp_and_qualifies_endpoint_schemes() {
    let base = document(json!({"type":"call","command":"true"}));
    assert!(crate::engine::qualification::product_slice030(&base.to_string(), None).is_none());
    let mut steer = base.clone();
    steer["agents"] = json!({"worker":{"harness":"codex","permissions":"read-only"}});
    steer["flow"]["steps"]["check"] = json!({"type":"agent","agent":"worker","delivery":"steer"});
    assert!(crate::engine::qualification::product_slice030(&steer.to_string(), None).is_none());
    let mut doc = document(json!({"type":"call","mcp":{"server":"remote","tool":"check"}}));
    doc["mcpServers"] = json!({"remote":{"url":"https://example.invalid/mcp"}});
    assert!(crate::engine::qualification::product_slice030(&doc.to_string(), None).is_none());
    doc["mcpServers"]["remote"]["url"] = json!("http://example.invalid/mcp");
    let diagnostic =
        crate::engine::qualification::product_slice030(&doc.to_string(), None).unwrap();
    assert_eq!(diagnostic.pointer, "/mcpServers/remote/url");
    assert_eq!(diagnostic.code, "MCP_ENDPOINT_UNSUPPORTED");
    let mut doc = base.clone();
    doc["flow"]["steps"]["check"]["type"] = json!("approval");
    assert!(crate::engine::qualification::product_slice030(&doc.to_string(), None).is_none());
    doc["flow"]["steps"]["check"]["timeoutMs"] = json!(10);
    assert!(crate::engine::qualification::product_slice030(&doc.to_string(), None).is_none());
    let plan = json!({"steps":[],"routes":[{"targets":[{},{}]}]});
    assert!(crate::engine::qualification::product_slice030(
        &base.to_string(),
        Some(&plan.to_string())
    )
    .is_none());
}

#[test]
fn stdio_preflight_matches_the_confined_transport_platform() {
    let mut doc = document(json!({"type":"call","command":"true"}));
    doc["mcpServers"] = json!({"local":{"command":["/usr/bin/true"]}});
    doc["agents"] = json!({"worker":{
        "harness":"codex","mcpServers":["local"],"permissions":"workspace"
    }});
    let report = crate::api::qualify_product(&doc, None, None).unwrap();
    let expected = (!cfg!(all(target_os = "macos", target_arch = "aarch64")))
        .then_some("MCP_STDIO_UNAVAILABLE");
    assert_eq!(report.mcp_servers["local"].agent_equipment, ["worker"]);
    assert_eq!(
        report.blocking_diagnostic().map(|d| d.code.as_str()),
        expected
    );

    doc["agents"] = json!({});
    assert!(crate::api::qualify_product(&doc, None, None)
        .unwrap()
        .blocking_diagnostic()
        .is_none());
    doc["flow"]["steps"]["check"] = json!({"type":"call","mcp":{"server":"local","tool":"check"}});
    let report = crate::api::qualify_product(&doc, None, None).unwrap();
    assert_eq!(
        report.blocking_diagnostic().map(|d| d.code.as_str()),
        expected
    );
}

#[test]
fn mcp_qualification_reports_direct_and_equipped_usage_after_permission_exclusions() {
    use crate::api::{product_slice, qualify_product};
    use crate::permissions::RequestedPermissions;

    let mut doc = document(json!({"type":"call","mcp":{"server":"remote","tool":"check"}}));
    doc["mcpServers"] = json!({
        "remote":{"url":"https://example.invalid/mcp"},
        "issues":{"url":"http://example.invalid/mcp"},
        "unused":{"url":"https://example.invalid:65536/mcp"}
    });
    doc["agents"] = json!({"reviewer":{
        "harness":"codex","mcpServers":["issues","remote"],
        "permissions":{"preset":"workspace","rules":[
            {"action":"mcp","match":"issues/check","effect":"allow"},
            {"action":"mcp","match":"issues/*","effect":"deny"}
        ]}
    }});
    doc["compositions"] = json!({"review":{"steps":{"lookup":{
        "type":"call","mcp":{"server":"remote","tool":"check"}
    }}}});

    let report = qualify_product(&doc, None, None).unwrap();
    assert!(report.blocking_diagnostic().is_none());
    assert_eq!(
        report.mcp_servers["remote"].direct_call_steps,
        ["/flow/steps/check", "/compositions/review/steps/lookup"]
    );
    assert_eq!(report.mcp_servers["remote"].agent_equipment, ["reviewer"]);
    for name in ["issues", "unused"] {
        let server = &report.mcp_servers[name];
        assert!(!server.is_used());
        assert!(server.blocking_diagnostic().is_none());
        let issue = server.diagnostic.as_ref().unwrap();
        assert_eq!(issue.code, "MCP_ENDPOINT_UNSUPPORTED");
        assert_eq!(issue.pointer, format!("/mcpServers/{name}/url"));
    }
    assert!(product_slice(&doc.to_string(), None).is_none());

    // A denial for one tool still permits discovery.
    doc["agents"]["reviewer"]["permissions"]["rules"][1]["match"] = json!("issues/write*");
    let report = qualify_product(&doc, None, None).unwrap();
    assert_eq!(report.mcp_servers["issues"].agent_equipment, ["reviewer"]);
    assert_eq!(
        report.blocking_diagnostic().unwrap().pointer,
        "/mcpServers/issues/url"
    );

    let host: RequestedPermissions = serde_json::from_value(json!({"preset":"workspace","rules":[
        {"action":"mcp","match":"issues/*","effect":"deny"}
    ]}))
    .unwrap();
    let report = qualify_product(&doc, None, Some(&host)).unwrap();
    assert!(report.blocking_diagnostic().is_none());
    assert_eq!(report.mcp_servers["remote"].agent_equipment, ["reviewer"]);
    assert!(!report.mcp_servers["issues"].is_used());

    doc["flow"]["steps"]["check"]["mcp"]["server"] = json!("issues");
    let report = qualify_product(&doc, None, Some(&host)).unwrap();
    assert_eq!(
        report.mcp_servers["issues"].direct_call_steps,
        ["/flow/steps/check"]
    );
    assert_eq!(
        report.blocking_diagnostic().unwrap().pointer,
        "/mcpServers/issues/url"
    );
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn native_mcp_operand_failure_routes_without_launching_server() {
    let mut doc = document(
        json!({"type":"call","mcp":{"server":"local","tool":"check"},"arguments":{"missing":{"path":["missing"]}},"onError":"recover"}),
    );
    doc["mcpServers"] =
        json!({"local":{"command":["/bin/sh","-c","printf forbidden > server-started"]}});
    doc["flow"]["steps"]["recover"] = json!({"type":"call","command":"printf recovered"});
    let (f, _) = host_fixture(doc).await;
    let workspace = f._temp.path().join("workspace");
    let server_started = workspace.join("server-started");
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert!(
        matches!(&view.state.activations[0].result, Some(WorkResultRecord030::Failed { error }) if error.code == "OPERAND")
    );
    assert!(view.effects.iter().all(|row| row["status"] == "settled"));
    assert!(!server_started.exists());
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn native_command_deadline_waits_for_the_real_child_before_routing_timeout() {
    let mut doc = document(
        json!({"type":"call","command":"sleep 120 & child=$!; printf '%s' \"$child\" > timeout-child; wait","timeoutMs":700,"onError":"recover"}),
    );
    doc["flow"]["steps"]["recover"] =
        json!({"type":"call","command":"test ! -e timeout-forbidden; printf recovered"});
    let (f, _) = host_fixture(doc).await;
    let file = f._temp.path().join("workspace/timeout-child");
    let pid = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Ok(raw) = std::fs::read_to_string(&file) {
                if let Ok(pid) = raw.parse::<i32>() {
                    break pid;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert!(
        matches!(&view.state.activations[0].result,Some(WorkResultRecord030::Failed{error}) if error.code=="TIMEOUT")
    );
    assert_eq!(
        // SAFETY: Signal zero checks the test child's PID without delivering a signal.
        unsafe { libc::kill(pid, 0) },
        -1,
        "Timed-out child must be absent before the route"
    );
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn native_mcp_question_answers_and_expires_while_machine_time_is_paused() {
    let server = r#"while IFS= read -r line; do case "$line" in *'"method":"initialize"'*) printf '%s\n' '{"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2025-11-25","capabilities":{},"serverInfo":{"name":"question-fixture","version":"1"}}}' ;; *'"method":"tools/call"'*) printf '%s\n' '{"jsonrpc":"2.0","id":"person","method":"elicitation/create","params":{"message":"Release note?","requestedSchema":{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}}}' ;; *'"id":"person"'*) printf '%s\n' '{"jsonrpc":"2.0","id":"2","result":{"content":[],"structuredContent":{"answered":true},"isError":false}}' ;; esac; done"#;
    for expire in [false, true] {
        let mut step =
            json!({"type":"call","mcp":{"server":"local","tool":"check"},"timeoutMs":1500});
        if expire {
            step["answerTimeoutMs"] = json!(200);
        }
        let mut doc = document(step);
        doc["mcpServers"] = json!({"local":{"command":["/bin/sh","-c",server]}});
        let (f, _) = host_fixture(doc).await;
        let scope = crate::persistence::public030::HumanScope030 {
            system_start_id: f.identity.system_start_id.clone(),
            source: serde_json::from_value(f.plan.source.clone()).unwrap(),
        };
        let page = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let page = f
                    .host
                    .human_page(&f.pool, scope.clone(), None)
                    .await
                    .unwrap();
                if !page.requests.is_empty() {
                    break page;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        if !expire {
            tokio::time::sleep(std::time::Duration::from_millis(1600)).await;
            let host = &f.host;
            let broker = host
                .flow030()
                .humans
                .broker(host, &f.pool, &f.identity)
                .await
                .unwrap();
            let _operation = broker.operation.lock().await;
            broker.submit(host,crate::engine::human::HumanSubmission030 {key: None,scope:scope.clone(),request_id:page.requests[0].id.clone(),expected_revision:"0".into(),answer:crate::engine::human::HumanAnswer030::Question {answer_json:r#"{"action":"accept","content":{"text":"Écrit par une personne."}}"#.into()}},crate::engine::human::HumanOrigin030::Person).await.unwrap();
            broker.pump(host, &CancellationToken::new()).await.unwrap();
        }
        let view = finish(&f).await;
        assert_eq!(
            view.state.verdict.as_deref(),
            Some("succeeded"),
            "Machine timeout must pause during the human wait"
        );
    }
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn nested_composition_call_outputs_use_the_actual_joined_call_owner() {
    let doc = json!({"contract":"agsdl-0.3.0","id":"nested-native-calls","agents":{},
    "compositions":{
        "inner":{"entry":"call","outputs":["done"],"steps":{"call":{"type":"call","command":"printf nested","next":{"output":"done"}}}},
        "outer":{"entry":"inner","outputs":["done"],"steps":{"inner":{"type":"compose","composition":"inner","next":{"done":{"output":"done"}}}}}
    },
    "flow":{"entry":"first","steps":{
        "first":{"type":"compose","composition":"outer","next":{"done":"second"}},
        "second":{"type":"compose","composition":"outer","next":{"done":"after"}},
        "after":{"type":"call","command":"printf after"}
    }}});
    let (f, _) = host_fixture(doc).await;
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    let calls = view
        .state
        .activations
        .iter()
        .filter(|a| a.start_effect_id.is_some())
        .map(|a| a.step.as_ref().unwrap().join("/"))
        .collect::<Vec<_>>();
    assert_eq!(calls, ["first/inner/call", "second/inner/call", "after"]);
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn nested_entry_approval_keeps_host_prompt_provenance_through_its_output() {
    let doc = json!({"contract":"agsdl-0.3.0","id":"nested-entry-approval","agents":{},
    "compositions":{
        "inner":{"entry":"approve","outputs":["done"],"steps":{"approve":{"type":"approval","next":{"yes":{"output":"done"}}}}},
        "outer":{"entry":"inner","outputs":["done"],"steps":{"inner":{"type":"compose","composition":"inner","next":{"done":{"output":"done"}}}}}
    },
    "flow":{"entry":"outer","steps":{
        "outer":{"type":"compose","composition":"outer","next":{"done":"after"}},
        "after":{"type":"call","command":"printf after"}
    }}});
    let (f, _) = host_fixture_with_entry(doc, json!({"prompt":"Synthetic entry"})).await;
    let scope = crate::persistence::public030::HumanScope030 {
        system_start_id: f.identity.system_start_id.clone(),
        source: serde_json::from_value(f.plan.source.clone()).unwrap(),
    };
    let page = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let page = f
                .host
                .human_page(&f.pool, scope.clone(), None)
                .await
                .unwrap();
            if !page.requests.is_empty() {
                break page;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let host = &f.host;
    let broker = host
        .flow030()
        .humans
        .broker(host, &f.pool, &f.identity)
        .await
        .unwrap();
    {
        let _operation = broker.operation.lock().await;
        broker
            .submit(
                host,
                crate::engine::human::HumanSubmission030 {
                    key: None,
                    scope,
                    request_id: page.requests[0].id.clone(),
                    expected_revision: "0".into(),
                    answer: crate::engine::human::HumanAnswer030::Approval {
                        choice: "yes".into(),
                        comment: "Synthetic comment".into(),
                    },
                },
                crate::engine::human::HumanOrigin030::Person,
            )
            .await
            .unwrap();
        broker.pump(host, &CancellationToken::new()).await.unwrap();
    }
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    let approval = view
        .state
        .activations
        .iter()
        .find(|a| a.step == Some(vec!["outer".into(), "inner".into(), "approve".into()]))
        .unwrap();
    let Some(WorkResultRecord030::Completed { output_json, .. }) = &approval.result else {
        panic!("approval result missing")
    };
    let output: Value = serde_json::from_str(output_json).unwrap();
    assert_eq!(output["message"]["prompt"], "Synthetic entry");
}

#[cfg(unix)]
#[tokio::test]
async fn retained_stdio_refuses_unverified_programs_and_reserved_secrets_before_vault_access() {
    use crate::{
        agsdl_host_confinement::{OsCeiling, SandboxPolicy},
        engine::calls::executor::mcp_server,
        engine::calls::native::CommandGrant,
    };
    use std::{fs, os::unix::fs::PermissionsExt};

    let project = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let root = workspace.path().canonicalize().unwrap();
    let mutable = root.join("server");
    fs::write(&mutable, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&mutable, fs::Permissions::from_mode(0o700)).unwrap();
    let sandbox =
        SandboxPolicy::from_authorized_ceilings("mcp-config-test".into(), &[OsCeiling::default()])
            .unwrap();
    let doc = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0",
        "id":"retained-mcp-refusal","agents":{},
        "mcpServers":{
            "absolute":{"command":[mutable]},
            "shell":{"command":["/bin/sh",mutable]},
            "inline":{"command":["sh","-c","exit 0"]},
            "system":{"command":["/bin/echo"]},
            "relative":{"command":["relative.sh"]},
            "path":{"command":["sh","server.sh"]},
            "loader":{"command":["sh","server.sh"]}
        },
        "mcpFiles":{"relative":["relative.sh"],"path":["server.sh"],"loader":["server.sh"]},
        "secrets":{"file":"requirements.json"}
    });
    fs::write(project.path().join("agsdl.json"), doc.to_string()).unwrap();
    fs::write(project.path().join("server.sh"), "#!/bin/sh\nexit 0\n").unwrap();
    let relative = project.path().join("relative.sh");
    fs::write(&relative, "#!  tools/interp\nexit 0\n").unwrap();
    fs::set_permissions(&relative, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        project.path().join("requirements.json"),
        r#"{"absolute":["TOKEN"],"relative":["TOKEN"]}"#,
    )
    .unwrap();
    let f = Fixture::new_with_project(r#"{"entry":{},"timeline":[]}"#, false, Some(project.path()))
        .await;
    let mut capture = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
        .await
        .unwrap()
        .capture;
    // Older retained captures could declare reserved names.
    let mut private: Value = serde_json::from_str(&capture.private_capture_json).unwrap();
    let mut scope: Value =
        serde_json::from_str(private["callScopeJson"].as_str().unwrap()).unwrap();
    scope["projectMcp"]["secrets"]["path"] = json!(["PATH"]);
    scope["projectMcp"]["secrets"]["loader"] = json!(["DYLD_INSERT_LIBRARIES"]);
    private["callScopeJson"] = json!(scope.to_string());
    capture.private_capture_json = private.to_string();
    let config = f.config.clone().with_mcp_secrets(Arc::new(|_, _, _| {
        panic!("Refused MCP configuration must not query the vault")
    }));
    for (server, expected) in [
        ("absolute", "CALL_FAILED"),
        ("shell", "CALL_FAILED"),
        ("inline", "CALL_FAILED"),
        ("system", "CALL_FAILED"),
        ("relative", "CALL_FAILED"),
        ("path", "MCP_SECRET_RESERVED"),
        ("loader", "MCP_SECRET_RESERVED"),
    ] {
        let grant = CommandGrant {
            workspace: root.clone(),
            environment: BTreeMap::from([("PATH".into(), "/usr/bin:/bin".into())]),
            sandbox: sandbox.clone(),
        };
        let error = mcp_server(&config, grant, &capture, server)
            .err()
            .unwrap_or_else(|| panic!("MCP config for {server} was accepted"));
        assert_eq!(error.code, expected, "{server}: {error:?}");
        if server == "relative" {
            assert!(
                error.detail.contains("absolute shebang interpreter"),
                "{error:?}"
            );
        }
    }
}

#[cfg(unix)]
struct RetainedStdio(
    crate::host::HostContext,
    Arc<dyn crate::engine::calls::native::HostPort>,
);

#[cfg(unix)]
impl crate::engine::calls::executor::CallTransport030 for RetainedStdio {
    fn start(
        &self,
        grant: crate::engine::calls::native::CommandGrant,
        prepared: crate::engine::calls::PreparedCall030,
        capture: StartCapture030,
        attempt: crate::engine::calls::CallAttempt030,
        control: crate::engine::calls::native::Control,
        recovery: crate::engine::calls::executor::CallRecovery,
    ) -> crate::engine::calls::native::Result<
        BoxFuture<'static, Result<crate::persistence::call_protocol030::CallEnd030>>,
    > {
        use crate::engine::calls::executor::{mcp_server, run_transport, StartedTransport};
        let crate::engine::calls::PreparedCall030::Mcp { server, .. } = &prepared else {
            unreachable!();
        };
        let config = mcp_server(&self.0, grant, &capture, server)?;
        let started = crate::engine::calls::native::raw_mcp::start_test_stdio(config)?;
        let humans = self.1.clone();
        Ok(Box::pin(async move {
            run_transport(
                StartedTransport::Mcp(Box::new(started)),
                &prepared,
                &attempt,
                &control,
                humans,
                recovery.admit_tool,
            )
            .await
        }))
    }
}

#[cfg(unix)]
#[tokio::test]
async fn stdio_failed_human_reply_stays_reserved_and_replays_after_reopen() {
    let (f, _) = stdio_failed_human_reply_reserved().await;
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{replay:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn replay_ties_reserved_mcp_question_to_its_call_receipt_and_capture() {
    let (f, request_id) = stdio_failed_human_reply_reserved().await;
    let path = f._temp.path().join("run.db");
    // Rewrites one table with its immutability triggers set aside, as a
    // damaged or forged file would present it.
    let forge = |name: &str, table: &'static str, sql: &'static str| {
        let forged = f._temp.path().join(name);
        std::fs::copy(&path, &forged).unwrap();
        let request_id = request_id.clone();
        async move {
            let pool = crate::sqlite::open_file(&forged).await.unwrap();
            let triggers: Vec<(String, String)> = sqlx::query_as(
                "SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name=?",
            )
            .bind(table)
            .fetch_all(&pool)
            .await
            .unwrap();
            for (name, _) in &triggers {
                sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP TRIGGER \"{name}\"")))
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            let changed = sqlx::query(sql)
                .bind(&request_id)
                .execute(&pool)
                .await
                .unwrap()
                .rows_affected();
            assert_eq!(changed, 1, "{sql}");
            for (_, sql) in &triggers {
                sqlx::raw_sql(sqlx::AssertSqlSafe(sql.as_str()))
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            pool.close().await;
            forged
        }
    };
    let forged = [
        forge(
            "question-call.db",
            "engine_flow030_human_requests",
            "UPDATE engine_flow030_human_requests SET payload_json=json_set(payload_json,'$.nativeCallId','forged-call') WHERE request_id=?",
        )
        .await,
        forge(
            "declaration.db",
            "engine_flow030_calls",
            "UPDATE engine_flow030_calls SET
                attempt_json=json_set(attempt_json,'$.declarationJson',''||json_set(json_extract(attempt_json,'$.declarationJson'),'$.mcp.tool','forged')),
                receipt_json=json_set(receipt_json,'$.attempt.declarationJson',''||json_set(json_extract(receipt_json,'$.attempt.declarationJson'),'$.mcp.tool','forged'))
             WHERE ?<>'' AND status='terminal'",
        )
        .await,
    ];
    for path in forged {
        let replay = crate::persistence::replay_verify030::verify_path030(
            &path,
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(!replay.ok, "{path:?} replayed");
    }
}

#[cfg(unix)]
async fn stdio_failed_human_reply_reserved() -> (Fixture, String) {
    let server = r#"set -eu
IFS= read -r init
printf '%s\n' '{"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2025-11-25","capabilities":{},"serverInfo":{"name":"fixture","version":"1"}}}'
IFS= read -r initialized
IFS= read -r call
exec 0<&-
printf '%s\n' '{"jsonrpc":"2.0","id":"person","method":"elicitation/create","params":{"message":"Continue?","requestedSchema":{"type":"object","properties":{}}}}'
"#;
    let mut doc = document(json!({"type":"call","mcp":{"server":"local","tool":"check"}}));
    doc["contract"] = json!(argentic_core::AGSDL_040);
    doc["mcpServers"] = json!({"local":{"command":["/bin/sh","-c",server]}});
    let f = Fixture::new(&json!({"document":doc,"entry":{},"timeline":[]}).to_string()).await;
    let humans = Arc::new(crate::engine::human::executor::CallHumans030 {
        agent: None,
        app: f.host.clone(),
        pool: f.pool.clone(),
        identity: f.identity.clone(),
    });
    let _tasks = start_calls(
        &f,
        f.config.clone(),
        Arc::new(RetainedStdio(f.config.clone(), humans)),
    );
    let scope = crate::persistence::public030::HumanScope030 {
        system_start_id: f.identity.system_start_id.clone(),
        source: serde_json::from_value(f.plan.source.clone()).unwrap(),
    };
    let request_id = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let page = f
                .host
                .human_page(&f.pool, scope.clone(), None)
                .await
                .unwrap();
            if let Some(request) = page.requests.first() {
                break request.id.clone();
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    f.host
        .submit_person(
            &f.pool,
            crate::api::HumanSubmission {
                answer_id: None,
                scope,
                request_id: request_id.clone(),
                expected_revision: "0".into(),
                answer: crate::api::HumanAnswer030::Question {
                    answer_json: r#"{"action":"accept","content":{}}"#.into(),
                },
            },
        )
        .await
        .unwrap();
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("failed"));
    assert!(
        matches!(&view.state.activations[0].result, Some(WorkResultRecord030::Failed { error }) if error.code == "CALL_FAILED")
    );

    let path = f._temp.path().join("run.db");
    let reopened = crate::sqlite::open_file(&path).await.unwrap();
    crate::api::interrupt_previous_runs(&reopened)
        .await
        .unwrap();
    let delivery: String =
        sqlx::query_scalar("SELECT delivery FROM engine_flow030_human_requests WHERE request_id=?")
            .bind(&request_id)
            .fetch_one(&reopened)
            .await
            .unwrap();
    assert_eq!(delivery, "reserved");
    let interrupted: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_interruptions")
        .fetch_one(&reopened)
        .await
        .unwrap();
    assert_eq!(interrupted, 0);
    reopened.close().await;
    (f, request_id)
}

#[cfg(unix)]
#[tokio::test]
async fn retained_stdio_uses_workspace_and_isolates_secrets_across_servers_and_reopen() {
    use std::{fs, os::unix::fs::PermissionsExt};
    const FIRST: &str = "runtime-test-first-secret";
    const SECOND: &str = "runtime-test-second-secret";
    let project = tempfile::tempdir().unwrap();
    fs::create_dir(project.path().join("mcp")).unwrap();
    let doc = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"retained-mcp","agents":{},
        "mcpServers":{"first":{"command":["./mcp/first.sh"]},"second":{"command":["sh","mcp/second.sh"]}},
        "mcpFiles":{"first":["mcp/first.sh"],"second":["mcp/second.sh"]},
        "secrets":{"file":"requirements.json"},
        "flow":{"entry":"first","steps":{
            "first":{"type":"call","mcp":{"server":"first","tool":"check"},"next":"second"},
            "second":{"type":"call","mcp":{"server":"second","tool":"check"}}
        }}
    });
    fs::write(project.path().join("agsdl.json"), doc.to_string()).unwrap();
    fs::write(
        project.path().join("requirements.json"),
        r#"{"first":["FIRST_TOKEN"],"second":["SECOND_TOKEN"]}"#,
    )
    .unwrap();
    for (server, name, other, size) in [
        ("first", "FIRST_TOKEN", "SECOND_TOKEN", FIRST.len()),
        ("second", "SECOND_TOKEN", "FIRST_TOKEN", SECOND.len()),
    ] {
        let script = format!(
            r#"#!/bin/sh
set -eu
test -f cwd-marker
test "${{#{name}}}" = "{size}"
test -z "${{{other}+set}}"
printf '%s\n' "${{{name}}}" >&2
IFS= read -r init
printf '%s\n' '{{"jsonrpc":"2.0","id":"1","result":{{"protocolVersion":"2025-11-25","capabilities":{{}},"serverInfo":{{"name":"fixture","version":"1"}}}}}}'
IFS= read -r initialized
IFS= read -r call
printf '%s\n' '{{"jsonrpc":"2.0","id":"2","result":{{"structuredContent":{{"checked":"{server}"}},"content":[]}}}}'
"#
        );
        let path = project.path().join(format!("mcp/{server}.sh"));
        fs::write(&path, script).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let f = Fixture::new_with_project(r#"{"entry":{},"timeline":[]}"#, false, Some(project.path()))
        .await;
    let unstarted =
        Fixture::new_with_project(r#"{"entry":{},"timeline":[]}"#, false, Some(project.path()))
            .await;
    project.close().unwrap();
    fs::write(f._temp.path().join("workspace/cwd-marker"), "").unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let observed = seen.clone();
    let config = f
        .config
        .clone()
        .with_mcp_secrets(Arc::new(move |source, server, names| {
            assert_eq!(source.owner.project_id, "project");
            observed.lock().unwrap().push(server.to_owned());
            let (key, value) = match server {
                "first" => ("FIRST_TOKEN", FIRST),
                "second" => ("SECOND_TOKEN", SECOND),
                _ => unreachable!(),
            };
            assert_eq!(names, [key]);
            Some(BTreeMap::from([(key.into(), value.into())]))
        }));
    let _tasks = start_calls(
        &f,
        config.clone(),
        Arc::new(RetainedStdio(
            config,
            Arc::new(crate::engine::calls::executor::NoHuman),
        )),
    );
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert_eq!(*seen.lock().unwrap(), ["first", "second"]);
    for (index, name) in ["first", "second"].into_iter().enumerate() {
        assert_eq!(
            serde_json::from_str::<Value>(
                serde_json::to_value(&view.state.activations[index].result).unwrap()["outputJson"]
                    .as_str()
                    .unwrap()
            )
            .unwrap(),
            json!({"outcome":"passed","data":{"checked":name}}),
        );
    }
    for (fixture, expected) in [(&f, "succeeded"), (&unstarted, "interrupted")] {
        fixture.pool.close().await;
        let path = fixture._temp.path().join("run.db");
        let options = sqlx::sqlite::SqliteConnectOptions::new().filename(&path);
        let pool = SqlitePool::connect_with(options).await.unwrap();
        crate::api::interrupt_previous_runs(&pool).await.unwrap();
        let projection = fixture
            .host
            .runtime_projection(
                &pool,
                crate::api::RuntimeProjectionQuery030 {
                    system_start_id: fixture.identity.system_start_id.clone(),
                    source: serde_json::from_value(fixture.plan.source.clone()).unwrap(),
                    snapshot_id: Some(fixture.identity.snapshot_id.clone()),
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(projection.verdict.as_deref(), Some(expected));
        pool.close().await;
        let db = fs::read(path).unwrap();
        for secret in [FIRST, SECOND] {
            assert!(!db
                .windows(secret.len())
                .any(|window| window == secret.as_bytes()));
        }
    }
    assert_eq!(*seen.lock().unwrap(), ["first", "second"]);
}

#[cfg(unix)]
#[tokio::test]
async fn native_http_mcp_isolates_server_secrets_and_rejects_echoes_before_persistence() {
    use crate::test_context::mcp::*;
    let peer = Peer::start().await;
    let project = tempfile::tempdir().unwrap();
    let mut servers = peer.servers();
    // A URI allowed by AgSDL that the native HTTP client cannot use.
    servers["unused"] = json!({"url":"https://example.invalid:65536/mcp"});
    let doc = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"remote-calls","agents":{},
        "mcpServers":servers, "secrets":{"file":"requirements.json"},
        "flow":{"entry":"first","steps":{
            "first":{"type":"call","mcp":{"server":"first","tool":"check"},"arguments":{"value":{"value":9007199254740993u64}},"next":"echo"},
            "echo":{"type":"call","mcp":{"server":"first","tool":"echo"},"onError":"second"},
            "second":{"type":"call","mcp":{"server":"second","tool":"check"}}
        }}
    });
    std::fs::write(project.path().join("agsdl.json"), doc.to_string()).unwrap();
    std::fs::write(project.path().join("requirements.json"), REQUIREMENTS).unwrap();
    let fixture =
        Fixture::new_with_project(r#"{"entry":{},"timeline":[]}"#, false, Some(project.path()))
            .await;
    project.close().unwrap();
    let config = peer.configure(fixture.config.clone());
    let _tasks = start_calls(
        &fixture,
        config.clone(),
        Arc::new(crate::engine::calls::executor::NativeCallTransport030 {
            config,
            humans: None,
        }),
    );
    let view = finish(&fixture).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert_eq!(
        peer.calls(),
        [
            ("first".into(), "check".into()),
            ("first".into(), "echo".into()),
            ("second".into(), "check".into())
        ]
    );
    assert!(
        matches!(&view.state.activations[1].result, Some(WorkResultRecord030::Failed { error }) if error.code == "CALL_FAILED")
    );
    let output = serde_json::to_value(&view.state.activations[0].result).unwrap();
    assert!(output["outputJson"]
        .as_str()
        .unwrap()
        .contains("9007199254740993"));
    assert_no_secrets(&fixture._temp.path().join("run.db"));
}

#[cfg(unix)]
#[tokio::test]
async fn native_http_mcp_stop_remains_uncertain_after_reopen() {
    remote_mcp_unconfirmed(false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn native_http_mcp_default_deadline_pauses_for_forms() {
    remote_mcp_unconfirmed(true).await;
}

#[cfg(unix)]
#[tokio::test]
async fn native_remote_mcp_routes_safe_budget_expiration_and_honors_authored_timeout() {
    use crate::test_context::mcp::Peer;
    use futures::FutureExt;
    use std::{num::NonZeroU64, time::Duration};

    for (before_launch, authored, deadline, code) in [
        (true, None, 20, "CALL_FAILED"),
        (false, None, 20, "CALL_FAILED"),
        (false, Some(120_000), 120_000, "TIMEOUT"),
    ] {
        let peer = Peer::start().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let initializing = Arc::new(tokio::sync::Notify::new());
        let server = tokio::spawn({
            let initializing = initializing.clone();
            async move {
                let app = axum::Router::new().route(
                    "/first",
                    axum::routing::post(move |axum::Json(message): axum::Json<Value>| async move {
                        assert_eq!(message["method"], "initialize");
                        initializing.notify_one();
                        std::future::pending::<axum::http::StatusCode>().await
                    }),
                );
                axum::serve(listener, app).await.unwrap();
            }
        });
        let mut step = json!({
            "type":"call",
            "mcp":{"server":"first","tool":"check"},
            "arguments":{"n":{"value":{"$serde_json::private::RawValue":1}}},
            "onError":"after"
        });
        if let Some(authored) = authored {
            step["timeoutMs"] = json!(authored);
        }
        let project = tempfile::tempdir().unwrap();
        let mut servers = peer.servers();
        servers["first"]["url"] = json!(format!("http://{addr}/first"));
        let doc = json!({
            "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"expire-remote","agents":{},
            "mcpServers":servers,"secrets":{"file":"requirements.json"},
            "flow":{"entry":"first","steps":{
                "first":step,
                "after":{"type":"call","mcp":{"server":"second","tool":"check"}}
            }}
        });
        std::fs::write(project.path().join("agsdl.json"), doc.to_string()).unwrap();
        std::fs::write(
            project.path().join("requirements.json"),
            r#"{"second":["SECOND_TOKEN"]}"#,
        )
        .unwrap();
        let f =
            Fixture::new_with_project(r#"{"entry":{},"timeline":[]}"#, false, Some(project.path()))
                .await;
        let clock = f
            .host
            .flow030()
            .human_runtime()
            .virtual_clock()
            .await
            .unwrap();
        let authorize = peer.authorize();
        let config = peer
            .configure(f.config.clone())
            .with_remote_mcp_tool_budget_ms(NonZeroU64::new(20).unwrap())
            .with_mcp_http(Arc::new(move |source, server, url, addresses, names| {
                if server == "first" {
                    assert_eq!(addresses, [addr]);
                    assert!(names.is_empty());
                    Some(BTreeMap::new())
                } else {
                    authorize(source, server, url, addresses, names)
                }
            }));
        let gate = before_launch.then(|| {
            f.host
                .flow030()
                .install_operator_test_hook("call.before_launch")
        });
        let _tasks = start_calls(
            &f,
            config.clone(),
            Arc::new(crate::engine::calls::executor::NativeCallTransport030 {
                config,
                humans: None,
            }),
        );
        if let Some(gate) = &gate {
            tokio::time::timeout(Duration::from_secs(10), gate.reached())
                .await
                .unwrap();
        } else {
            tokio::time::timeout(Duration::from_secs(10), initializing.notified())
                .await
                .unwrap();
        }
        let recorded: String = sqlx::query_scalar(
            "SELECT timeout_json FROM engine_flow030_clock_works WHERE kind='call'",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert_eq!(recorded, deadline.to_string());
        clock.advance_to(deadline + 1).unwrap();
        if let Some(gate) = gate {
            let broker = f
                .host
                .flow030()
                .humans
                .broker(&f.host, &f.pool, &f.identity)
                .await
                .unwrap();
            let _operation = broker.operation.lock().await;
            broker.tick(&f.host).await.unwrap();
            broker
                .pump(&f.host, &CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(broker.timeout_controls().await.unwrap().len(), 1);
            gate.release();
        }
        f.host
            .flow030()
            .supervisors
            .wake(&f.identity.system_start_id);
        let view = finish(&f).await;
        assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
        assert!(
            matches!(&view.state.activations[0].result, Some(WorkResultRecord030::Failed { error }) if error.code == code)
        );
        assert_eq!(peer.calls(), [("second".into(), "check".into())]);
        if before_launch {
            assert!(initializing.notified().now_or_never().is_none());
        }
        let replay = crate::persistence::replay_verify030::verify_path030(
            &f._temp.path().join("run.db"),
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{:?}", replay.divergence);
        server.abort();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn lost_http_answer_response_projects_human_termination_uncertainty() {
    use crate::test_context::mcp::*;
    let peer = Peer::start().await;
    let project = tempfile::tempdir().unwrap();
    let doc = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"lost-answer","agents":{},
        "mcpServers":peer.servers(),"secrets":{"file":"requirements.json"},
        "flow":{"entry":"first","steps":{
            "first":{"type":"call","mcp":{"server":"first","tool":"form-lost"}}
        }}
    });
    std::fs::write(project.path().join("agsdl.json"), doc.to_string()).unwrap();
    std::fs::write(project.path().join("requirements.json"), REQUIREMENTS).unwrap();
    let f = Fixture::new_with_project(r#"{"entry":{},"timeline":[]}"#, false, Some(project.path()))
        .await;
    let config = peer.configure(f.config.clone());
    let _tasks = start_calls(
        &f,
        config.clone(),
        Arc::new(crate::engine::calls::executor::NativeCallTransport030 {
            config,
            humans: Some(Arc::new(crate::engine::human::executor::CallHumans030 {
                agent: None,
                app: f.host.clone(),
                pool: f.pool.clone(),
                identity: f.identity.clone(),
            })
                as Arc<dyn crate::engine::calls::native::HostPort>),
        }),
    );
    let scope = crate::persistence::public030::HumanScope030 {
        system_start_id: f.identity.system_start_id.clone(),
        source: serde_json::from_value(f.plan.source.clone()).unwrap(),
    };
    let request_id = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let page = f
                .host
                .human_page(&f.pool, scope.clone(), None)
                .await
                .unwrap();
            if let Some(request) = page.requests.first() {
                break request.id.clone();
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    f.host
        .submit_person(
            &f.pool,
            crate::api::HumanSubmission {
                answer_id: None,
                scope: scope.clone(),
                request_id: request_id.clone(),
                expected_revision: "0".into(),
                answer: crate::api::HumanAnswer030::Question {
                    answer_json: r#"{"action":"accept","content":{}}"#.into(),
                },
            },
        )
        .await
        .unwrap();
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        f.host.flow030().supervisors.wait(&f.owner.system_start_id),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code, "MCP_TERMINATION_UNCERTAIN");
    let delivery: String =
        sqlx::query_scalar("SELECT delivery FROM engine_flow030_human_requests WHERE request_id=?")
            .bind(&request_id)
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert_eq!(delivery, "reserved");
    let run = f
        .host
        .runtime_projection(
            &f.pool,
            crate::api::RuntimeProjectionQuery030 {
                system_start_id: f.owner.system_start_id.clone(),
                source: serde_json::from_value(f.plan.source.clone()).unwrap(),
                snapshot_id: Some(f.identity.snapshot_id.clone()),
            },
            None,
        )
        .await
        .unwrap();
    assert!(run.termination_uncertain);
    let page = f.host.human_page(&f.pool, scope, None).await.unwrap();
    assert_eq!(page.requests[0].status, "uncertain");
    let facts: serde_json::Value =
        serde_json::from_str(page.requests[0].flow_json.as_deref().unwrap()).unwrap();
    assert_eq!(facts["state"]["kind"], "uncertain");
    assert_eq!(facts["state"]["phase"], "afterResolution");
    assert_eq!(facts["state"]["resolution"]["reason"], "person");
    assert_no_secrets(&f._temp.path().join("run.db"));
}

#[cfg(unix)]
async fn remote_mcp_unconfirmed(expire: bool) {
    use crate::test_context::mcp::*;
    let peer = Peer::start().await;
    let project = tempfile::tempdir().unwrap();
    let tool = if expire { "form" } else { "blocked" };
    let doc = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"stop-remote","agents":{},
        "mcpServers":peer.servers(),"secrets":{"file":"requirements.json"},
        "flow":{"entry":"first","steps":{
            "first":{"type":"call","mcp":{"server":"first","tool":tool},"onError":"after","next":"after"},
            "after":{"type":"call","mcp":{"server":"second","tool":"check"}}
        }}
    });
    std::fs::write(project.path().join("agsdl.json"), doc.to_string()).unwrap();
    std::fs::write(project.path().join("requirements.json"), REQUIREMENTS).unwrap();
    let f = Fixture::new_with_project(r#"{"entry":{},"timeline":[]}"#, false, Some(project.path()))
        .await;
    let clock = if expire {
        Some(
            f.host
                .flow030()
                .human_runtime()
                .virtual_clock()
                .await
                .unwrap(),
        )
    } else {
        None
    };
    let config = peer.configure(f.config.clone());
    let tasks = start_calls(
        &f,
        config.clone(),
        Arc::new(crate::engine::calls::executor::NativeCallTransport030 {
            config,
            humans: expire.then(|| {
                Arc::new(crate::engine::human::executor::CallHumans030 {
                    agent: None,
                    app: f.host.clone(),
                    pool: f.pool.clone(),
                    identity: f.identity.clone(),
                }) as Arc<dyn crate::engine::calls::native::HostPort>
            }),
        }),
    );
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while peer.calls().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    if let Some(clock) = clock {
        let budget = crate::host::HostContext::DEFAULT_REMOTE_MCP_TOOL_BUDGET_MS.get();
        let recorded: String = sqlx::query_scalar(
            "SELECT timeout_json FROM engine_flow030_clock_works WHERE kind='call'",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert_eq!(recorded, budget.to_string());
        let request =
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    if let Some(request) = sqlx::query_scalar::<_, String>(
                    "SELECT request_id FROM engine_flow030_human_requests WHERE kind='question'",
                ).fetch_optional(&f.pool).await.unwrap() {
                    break request;
                }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        let broker = f
            .host
            .flow030()
            .humans
            .broker(&f.host, &f.pool, &f.identity)
            .await
            .unwrap();
        {
            let _operation = broker.operation.lock().await;
            clock.advance_to(budget + 1).unwrap();
            broker.tick(&f.host).await.unwrap();
            broker
                .pump(&f.host, &CancellationToken::new())
                .await
                .unwrap();
            assert!(broker.timeout_controls().await.unwrap().is_empty());
        }
        f.host
            .submit_person(
                &f.pool,
                crate::api::HumanSubmission {
                    answer_id: None,
                    scope: crate::persistence::public030::HumanScope030 {
                        system_start_id: f.identity.system_start_id.clone(),
                        source: serde_json::from_value(f.plan.source.clone()).unwrap(),
                    },
                    request_id: request.clone(),
                    expected_revision: "0".into(),
                    answer: crate::api::HumanAnswer030::Question {
                        answer_json: r#"{"action":"accept","content":{}}"#.into(),
                    },
                },
            )
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let delivery: String = sqlx::query_scalar(
                    "SELECT delivery FROM engine_flow030_human_requests WHERE request_id=?",
                )
                .bind(&request)
                .fetch_one(&f.pool)
                .await
                .unwrap();
                if delivery == "acknowledged" {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        clock.advance_to(2 * budget + 2).unwrap();
        f.host
            .flow030()
            .supervisors
            .wake(&f.identity.system_start_id);
    } else {
        crate::engine::flow::stop::request(
            f.host.flow030(),
            &f.pool,
            &tasks,
            &crate::persistence::dto::EngineStopRequest {
                system_start_id: f.owner.system_start_id.clone(),
                request_id: "stop-remote".into(),
                activation_id: None,
            },
        )
        .await
        .unwrap();
    }
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        f.host.flow030().supervisors.wait(&f.owner.system_start_id),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code, "MCP_TERMINATION_UNCERTAIN");
    let projection = f
        .host
        .runtime_projection(
            &f.pool,
            crate::api::RuntimeProjectionQuery030 {
                system_start_id: f.owner.system_start_id.clone(),
                source: serde_json::from_value(f.plan.source.clone()).unwrap(),
                snapshot_id: Some(f.identity.snapshot_id.clone()),
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(projection.stopping, !expire);
    assert!(projection.termination_uncertain);
    assert_eq!(
        projection.verdict.as_deref(),
        expire.then_some("interrupted")
    );
    assert_eq!(peer.calls(), [("first".into(), tool.into())]);
    if expire {
        let reason: String = sqlx::query_scalar("SELECT reason FROM engine_flow030_clock_controls")
            .fetch_one(&f.pool)
            .await
            .unwrap();
        assert_eq!(reason, "TIMEOUT");
        let replay = crate::persistence::replay_verify030::verify_path030(
            &f._temp.path().join("run.db"),
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{:?}", replay.divergence);
    }
    f.pool.close().await;
    if !expire {
        let reopened = crate::sqlite::open_file(&f._temp.path().join("run.db"))
            .await
            .unwrap();
        crate::api::interrupt_previous_runs(&reopened)
            .await
            .unwrap();
        let engine = crate::Engine::new();
        crate::engine::flow::recover_pending_stops030(&engine, &reopened)
            .await
            .unwrap();
        let stop = engine
            .ensure_stop(
                &reopened,
                &crate::tasks::StreamTasks::default(),
                &f.identity.system_start_id,
            )
            .await
            .unwrap();
        assert!(
            matches!(stop, crate::persistence::public::PublicStopState::Uncertain { request_id } if request_id == "stop-remote")
        );
        reopened.close().await;
    }
    assert_no_secrets(&f._temp.path().join("run.db"));
}

#[cfg(unix)]
#[derive(Default)]
struct PausedInitialization {
    received: tokio::sync::Notify,
    resume: tokio::sync::Notify,
    deleted: tokio::sync::Notify,
    calls: std::sync::atomic::AtomicUsize,
}

#[cfg(unix)]
async fn start_initializing_call(
    timeout: Option<u64>,
) -> (
    Fixture,
    crate::tasks::StreamTasks,
    Arc<PausedInitialization>,
    Arc<crate::engine::runtime::clock::VirtualClock030>,
    tokio::task::JoinHandle<()>,
) {
    use axum::{http::StatusCode, response::IntoResponse, routing::post};
    use std::{num::NonZeroU64, sync::atomic::Ordering::SeqCst, time::Duration};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = Arc::new(PausedInitialization::default());
    let route = post({
        let peer = peer.clone();
        move |axum::Json(message): axum::Json<Value>| {
            let peer = peer.clone();
            async move {
                let result = match message["method"].as_str().unwrap() {
                    "initialize" => {
                        peer.received.notify_one();
                        peer.resume.notified().await;
                        json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},
                            "serverInfo":{"name":"paused","version":"1"}})
                    }
                    "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
                    "tools/call" => {
                        peer.calls.fetch_add(1, SeqCst);
                        json!({"content":[]})
                    }
                    other => panic!("Unexpected MCP method {other}"),
                };
                (
                    [("mcp-session-id", "paused")],
                    axum::Json(json!({"jsonrpc":"2.0","id":message["id"],"result":result})),
                )
                    .into_response()
            }
        }
    })
    .delete({
        let peer = peer.clone();
        move || async move {
            peer.deleted.notify_one();
            StatusCode::NO_CONTENT
        }
    });
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().route("/mcp", route))
            .await
            .unwrap();
    });
    let project = tempfile::tempdir().unwrap();
    let mut step = json!({"type":"call","mcp":{"server":"remote","tool":"check"}});
    if let Some(timeout) = timeout {
        step["timeoutMs"] = json!(timeout);
    }
    let doc = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"paused-remote","agents":{},
        "mcpServers":{"remote":{"url":format!("http://{addr}/mcp")}},
        "flow":{"entry":"check","steps":{"check":step}}
    });
    std::fs::write(project.path().join("agsdl.json"), doc.to_string()).unwrap();
    let fixture =
        Fixture::new_with_project(r#"{"entry":{},"timeline":[]}"#, false, Some(project.path()))
            .await;
    let clock = fixture
        .host
        .flow030()
        .human_runtime()
        .virtual_clock()
        .await
        .unwrap();
    let config = fixture
        .config
        .clone()
        .with_remote_mcp_tool_budget_ms(NonZeroU64::new(50).unwrap())
        .with_mcp_http(Arc::new(move |_, _, _, addresses, names| {
            assert_eq!(addresses, [addr]);
            assert!(names.is_empty());
            Some(BTreeMap::new())
        }));
    let tasks = start_calls(
        &fixture,
        config.clone(),
        Arc::new(crate::engine::calls::executor::NativeCallTransport030 {
            config,
            humans: None,
        }),
    );
    tokio::time::timeout(Duration::from_secs(10), peer.received.notified())
        .await
        .unwrap();
    (fixture, tasks, peer, clock, server)
}

#[cfg(unix)]
#[tokio::test]
async fn direct_remote_mcp_does_not_dispatch_after_durable_stop_during_initialize() {
    use std::{sync::atomic::Ordering::SeqCst, time::Duration};
    let (f, tasks, peer, _, server) = start_initializing_call(None).await;
    let dispatch = f
        .host
        .flow030()
        .supervisors
        .dispatcher(&f.owner.system_start_id)
        .unwrap()
        .lock
        .unwrap();
    let guard = dispatch.lock().await;
    f.host
        .request_stop(
            &f.pool,
            &tasks,
            &EngineStopRequest {
                system_start_id: f.owner.system_start_id.clone(),
                activation_id: None,
                request_id: "stop-during-initialize".into(),
            },
        )
        .await
        .unwrap();

    // The dispatcher cannot process StopWork until the transport has closed.
    peer.resume.notify_one();
    tokio::time::timeout(Duration::from_secs(10), peer.deleted.notified())
        .await
        .unwrap();
    assert_eq!(peer.calls.load(SeqCst), 0);
    drop(guard);
    assert_eq!(finish(&f).await.state.verdict.as_deref(), Some("cancelled"));
    server.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_attests_expired_remote_call_deadlines_for_replay() {
    use std::time::Duration;
    for timeout in [Some(25), None] {
        let (f, tasks, _, clock, server) = start_initializing_call(timeout).await;
        let dispatch = f
            .host
            .flow030()
            .supervisors
            .dispatcher(&f.owner.system_start_id)
            .unwrap()
            .lock
            .unwrap();
        let guard = dispatch.lock().await;
        clock.advance_to(timeout.unwrap_or(50) + 1).unwrap();
        let approved = f.host.shutdown_active_runs(&f.pool).await.unwrap();
        let shutdown = f.host.prepare_shutdown(&f.pool, &tasks, &approved);
        let stopping = async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT json_extract(state_json,'$.stopping') FROM engine_flow030_runs",
            )
            .fetch_one(&f.pool)
            .await
            .unwrap()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            drop(guard);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(shutdown, stopping)
        })
        .await
        .unwrap();
        result.unwrap();
        let joined: i64 = sqlx::query_scalar(
            "SELECT joined FROM engine_flow030_clock_controls WHERE reason='TIMEOUT'",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert_eq!(joined, 1);
        f.pool.close().await;
        let replay = crate::persistence::replay_verify030::verify_path030(
            &f._temp.path().join("run.db"),
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{replay:?}");
        let path = f._temp.path().join("run.db");
        let pool = crate::sqlite::open_file(&path).await.unwrap();
        assert_eq!(
            sqlx::query("UPDATE engine_flow030_clock_controls SET joined='invalid'")
                .execute(&pool)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        pool.close().await;
        let replay = crate::persistence::replay_verify030::verify_path030(
            &path,
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert_eq!(replay.divergence.unwrap().field, "human.readback");
        server.abort();
    }
}

#[cfg(unix)]
struct ScheduledCommand(std::sync::atomic::AtomicUsize);

#[cfg(unix)]
impl crate::engine::calls::executor::CallTransport030 for ScheduledCommand {
    fn start(
        &self,
        _: crate::engine::calls::native::CommandGrant,
        _: crate::engine::calls::PreparedCall030,
        _: StartCapture030,
        _: crate::engine::calls::CallAttempt030,
        _: crate::engine::calls::native::Control,
        _: crate::engine::calls::executor::CallRecovery,
    ) -> crate::engine::calls::native::Result<
        BoxFuture<'static, Result<crate::persistence::call_protocol030::CallEnd030>>,
    > {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Box::pin(async {
            Ok(crate::persistence::call_protocol030::CallEnd030::Returned {
                event: crate::engine::calls::CallEvent030::StartFailed,
            })
        }))
    }
}

/// Returns a complete command receipt with the given stdout, then empty ones.
#[cfg(unix)]
struct ReturnedStdout(std::sync::Mutex<Option<String>>);

#[cfg(unix)]
impl crate::engine::calls::executor::CallTransport030 for ReturnedStdout {
    fn start(
        &self,
        _: crate::engine::calls::native::CommandGrant,
        _: crate::engine::calls::PreparedCall030,
        _: StartCapture030,
        _: crate::engine::calls::CallAttempt030,
        _: crate::engine::calls::native::Control,
        _: crate::engine::calls::executor::CallRecovery,
    ) -> crate::engine::calls::native::Result<
        BoxFuture<'static, Result<crate::persistence::call_protocol030::CallEnd030>>,
    > {
        let stdout = self.0.lock().unwrap().take().unwrap_or_default();
        Ok(Box::pin(async move {
            Ok(crate::persistence::call_protocol030::CallEnd030::Returned {
                event: crate::engine::calls::CallEvent030::CommandReceipt {
                    stdout,
                    stderr: String::new(),
                    exit_code: 0,
                },
            })
        }))
    }
}

/// A command output too deep or too large for later route steps fails the
/// call with OUTPUT_INVALID, so `onError` applies. It used to be refused only
/// as an engine error, which interrupted the run and recurred on resume.
#[cfg(unix)]
#[tokio::test]
async fn command_output_too_deep_or_large_to_deliver_fails_the_call_not_the_run() {
    let nested = |depth: usize| format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
    let deepest = argentic_core::MAX_WORK_OUTPUT_DEPTH - 2;
    for (parse, stdout, refused) in [
        (Some("json"), nested(deepest), false),
        (Some("json"), nested(126), true),
        (Some("json"), nested(127), true),
        // The engine refuses the normalized output by size: each quote is
        // escaped twice once the output is carried as a JSON string.
        (None, "\"".repeat(900_000), true),
        // The receipt is refused before it reaches the engine.
        (None, "x".repeat(4_500_000), true),
    ] {
        let mut step = json!({"type":"call","command":"true","onError":"recover"});
        if let Some(parse) = parse {
            step["parse"] = json!(parse);
        }
        let mut doc = document(step);
        doc["flow"]["steps"]["recover"] = json!({"type":"call","command":"true"});
        let f = Fixture::new(&json!({"document":doc,"entry":{},"timeline":[]}).to_string()).await;
        let _tasks = start_calls(
            &f,
            f.config.clone(),
            Arc::new(ReturnedStdout(Some(stdout).into())),
        );
        let view = finish_within(&f, LARGE_OUTPUT_RUN).await;
        assert_eq!(
            view.state.verdict.as_deref(),
            Some("succeeded"),
            "{parse:?}"
        );
        let first = &view.state.activations[0].result;
        if refused {
            assert!(
                matches!(first, Some(WorkResultRecord030::Failed { error }) if error.code == "OUTPUT_INVALID"),
                "{parse:?}: {first:?}"
            );
            assert_eq!(view.state.activations.len(), 2);
        } else {
            assert!(
                matches!(first, Some(WorkResultRecord030::Completed { .. })),
                "{parse:?}"
            );
        }
        let replay = crate::persistence::replay_verify030::verify_path030(
            &f._temp.path().join("run.db"),
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{parse:?}: {:?}", replay.divergence);
    }
}

/// Returns a complete MCP receipt with the given structured content, and
/// empty command receipts.
#[cfg(unix)]
struct ReturnedStructured(std::sync::Mutex<Option<String>>);

#[cfg(unix)]
impl crate::engine::calls::executor::CallTransport030 for ReturnedStructured {
    fn start(
        &self,
        _: crate::engine::calls::native::CommandGrant,
        prepared: crate::engine::calls::PreparedCall030,
        _: StartCapture030,
        _: crate::engine::calls::CallAttempt030,
        _: crate::engine::calls::native::Control,
        _: crate::engine::calls::executor::CallRecovery,
    ) -> crate::engine::calls::native::Result<
        BoxFuture<'static, Result<crate::persistence::call_protocol030::CallEnd030>>,
    > {
        use crate::engine::calls::{CallEvent030, PreparedCall030};
        let event = match prepared {
            PreparedCall030::Mcp { .. } => CallEvent030::ToolReturned {
                is_error: false,
                text: String::new(),
                structured_content_json: self.0.lock().unwrap().take(),
            },
            PreparedCall030::Command { .. } => CallEvent030::CommandReceipt {
                stdout: String::new(),
                stderr: String::new(),
                exit_code: 0,
            },
        };
        Ok(Box::pin(async move {
            Ok(crate::persistence::call_protocol030::CallEnd030::Returned { event })
        }))
    }
}

/// MCP structured content too deep for later route steps, or for durable
/// JSON at all, fails the call with OUTPUT_INVALID so `onError` applies. At
/// 128 levels the transport keeps the raw bytes, and validating them when
/// the receipt was received used to interrupt the run.
#[cfg(unix)]
#[tokio::test]
async fn mcp_structured_content_too_deep_fails_the_call_not_the_run() {
    let nested = |depth: usize| format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
    // The output nests structured content one level deeper (`data`).
    let deepest = argentic_core::MAX_WORK_OUTPUT_DEPTH - 1;
    for (depth, refused) in [
        (deepest, false),
        (deepest + 1, true),
        (127, true),
        (128, true),
    ] {
        let mut doc = document(
            json!({"type":"call","mcp":{"server":"local","tool":"check"},"onError":"recover"}),
        );
        doc["mcpServers"] = json!({"local":{"command":["/bin/true"]}});
        doc["flow"]["steps"]["recover"] = json!({"type":"call","command":"true"});
        let f = Fixture::new(&json!({"document":doc,"entry":{},"timeline":[]}).to_string()).await;
        let _tasks = start_calls(
            &f,
            f.config.clone(),
            Arc::new(ReturnedStructured(Some(nested(depth)).into())),
        );
        let view = finish(&f).await;
        assert_eq!(view.state.verdict.as_deref(), Some("succeeded"), "{depth}");
        let first = &view.state.activations[0].result;
        if refused {
            assert!(
                matches!(first, Some(WorkResultRecord030::Failed { error }) if error.code == "OUTPUT_INVALID"),
                "{depth}: {first:?}"
            );
            assert_eq!(view.state.activations.len(), 2, "{depth}");
        } else {
            assert!(
                matches!(first, Some(WorkResultRecord030::Completed { .. })),
                "{depth}"
            );
        }
        let replay = crate::persistence::replay_verify030::verify_path030(
            &f._temp.path().join("run.db"),
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{depth}: {:?}", replay.divergence);
    }
}

/// A fixed delivery repeats its source output in the message, the route
/// source and the producer. When that exceeds the route transport, the target
/// fails with OUTPUT_LIMIT and its `onError` applies. It used to be refused
/// as an engine INPUT_LIMIT, which interrupted the run.
#[cfg(unix)]
#[tokio::test]
async fn fixed_route_too_large_to_deliver_fails_its_target_not_the_run() {
    let mut doc = document(json!({"type":"call","command":"true","next":"worker"}));
    doc["agents"] = json!({"worker":{"harness":"codex","permissions":"read-only"}});
    doc["flow"]["steps"]["worker"] = json!({"type":"agent","agent":"worker","onError":"recover"});
    doc["flow"]["steps"]["recover"] = json!({"type":"call","command":"true"});
    let f = Fixture::new(
        &json!({"document":doc,"entry":{},"timeline":[],"nativeCalls":true}).to_string(),
    )
    .await;
    // Below the call output limit, but three copies exceed the route result.
    let stdout = "x".repeat(2_800_000);
    let _tasks = start_calls(
        &f,
        f.config.clone(),
        Arc::new(ReturnedStdout(Some(stdout).into())),
    );
    let view = finish_within(&f, LARGE_OUTPUT_RUN).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    let results = view
        .state
        .activations
        .iter()
        .map(|a| {
            let step = a.step.clone().unwrap_or_default().join("/");
            match &a.result {
                Some(WorkResultRecord030::Completed { .. }) => (step, "completed".to_owned()),
                Some(WorkResultRecord030::Failed { error }) => (step, error.code.clone()),
                None => (step, "none".to_owned()),
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(
        results,
        [
            ("check".to_owned(), "completed".to_owned()),
            // The target never started: its failure is an effect.
            ("worker".to_owned(), "none".to_owned()),
            ("recover".to_owned(), "completed".to_owned()),
        ]
    );
    assert!(view.effects.iter().any(|row| matches!(
        serde_json::from_value::<FlowEffect030>(row["effect"].clone()).unwrap().kind,
        FlowEffectKind030::Failure { step: Some(step), error, .. }
            if step == ["worker"] && error.code == "OUTPUT_LIMIT"
    )));
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

/// Returns a complete receipt for every command: the given stdout for those
/// that print it (`printf big`), an empty one otherwise.
#[cfg(unix)]
struct PrintedStdout(String);

#[cfg(unix)]
impl crate::engine::calls::executor::CallTransport030 for PrintedStdout {
    fn start(
        &self,
        _: crate::engine::calls::native::CommandGrant,
        prepared: crate::engine::calls::PreparedCall030,
        _: StartCapture030,
        _: crate::engine::calls::CallAttempt030,
        _: crate::engine::calls::native::Control,
        _: crate::engine::calls::executor::CallRecovery,
    ) -> crate::engine::calls::native::Result<
        BoxFuture<'static, Result<crate::persistence::call_protocol030::CallEnd030>>,
    > {
        let big = matches!(&prepared,
            crate::engine::calls::PreparedCall030::Command { command, .. } if command == "printf big");
        let stdout = if big { self.0.clone() } else { String::new() };
        Ok(Box::pin(async move {
            Ok(crate::persistence::call_protocol030::CallEnd030::Returned {
                event: crate::engine::calls::CallEvent030::CommandReceipt {
                    stdout,
                    stderr: String::new(),
                    exit_code: 0,
                },
            })
        }))
    }
}

#[cfg(unix)]
async fn nested_fanout_output(
    next: Value,
    after: Value,
    recover: Value,
) -> (Fixture, crate::tasks::StreamTasks) {
    let mut doc = document(json!({
        "type":"call","command":"true","parse":"json",
        "next":{"step":"outer","each":["data","value"],"max":1}
    }));
    doc["agents"] = json!({"worker":{"harness":"codex","permissions":"read-only",
        "results":{"items":{"required":true},"data":{"required":true}}}});
    let steps = &mut doc["flow"]["steps"];
    steps["outer"] = json!({
        "type":"agent","agent":"worker","instance":"new",
        "next":{"step":"leaf","each":["results","items"],"max":1}
    });
    steps["leaf"] = json!({"type":"agent","agent":"worker","instance":"new","next":"innerJoin"});
    steps["innerJoin"] = json!({"type":"join","next":"outerJoin"});
    steps["outerJoin"] = json!({"type":"join","next":next});
    steps["after"] = after;
    steps["recover"] = recover;
    let f = Fixture::new(
        &json!({"document":doc,"entry":{},"timeline":[],"nativeCalls":true}).to_string(),
    )
    .await;
    // Agent output adds two levels and the fan-out joins add six more.
    let arguments = format!(
        r#"{{"results":{{"items":[0],"data":{}0{}}}}}"#,
        "[".repeat(117),
        "]".repeat(117)
    );
    let tasks = start_calls_with_agents(
        &f,
        f.config.clone(),
        Arc::new(ReturnedStdout(Some("[0]".to_owned()).into())),
        "codex",
        Arc::new(EmittingAgent(vec![json!({
            "kind":"submit","callId":"result","argumentsJson":arguments
        })])),
    );
    (f, tasks)
}

#[cfg(unix)]
#[tokio::test]
async fn whole_join_output_that_is_too_deep_for_a_message_fails_its_target() {
    // The authored resource wraps the entire 125-level join output in three more.
    let (f, _tasks) = nested_fanout_output(
        json!({"step":"after","message":{"resources":{"whole":{"from":[]}}}}),
        json!({"type":"agent","agent":"worker","onError":"recover"}),
        json!({"type":"call","command":"true"}),
    )
    .await;
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert!(view.effects.iter().any(|row| matches!(
        serde_json::from_value::<FlowEffect030>(row["effect"].clone()).unwrap().kind,
        FlowEffectKind030::Failure { step: Some(step), error, .. }
            if step == ["after"] && error.code == "OUTPUT_LIMIT"
    )));
    assert!(view.state.activations.iter().any(|a| {
        a.step.as_deref().is_some_and(|step| step == ["recover"])
            && matches!(a.result, Some(WorkResultRecord030::Completed { .. }))
    }));
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

#[cfg(unix)]
#[tokio::test]
async fn approval_payload_at_the_json_depth_limit_fails_its_target() {
    // Selecting all branches adds two levels to the 125-level join output.
    // The approval request would wrap the 127-level message in one more object.
    let (f, _tasks) = nested_fanout_output(
        json!({"step":"after","message":{"resources":{"whole":{"from":["branches"]}}}}),
        json!({"type":"approval","next":{"accept":[]},"onError":"recover"}),
        json!({"type":"approval","title":"Recovery","next":{"accept":[]}}),
    )
    .await;
    let scope = crate::persistence::public030::HumanScope030 {
        system_start_id: f.identity.system_start_id.clone(),
        source: serde_json::from_value(f.plan.source.clone()).unwrap(),
    };
    let page = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let page = f
                .host
                .human_page(&f.pool, scope.clone(), None)
                .await
                .unwrap();
            if !page.requests.is_empty() {
                break page;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let [request] = page.requests.as_slice() else {
        panic!(
            "Expected only the recovery approval, got {:?}",
            page.requests
        );
    };
    assert!(matches!(
        &request.content,
        crate::persistence::public030::HumanContent030::Approval { title, .. }
            if title == "Recovery"
    ));
    f.host
        .submit_person(
            &f.pool,
            crate::api::HumanSubmission {
                answer_id: None,
                scope: scope.clone(),
                request_id: request.id.clone(),
                expected_revision: request.revision.clone(),
                answer: crate::engine::human::HumanAnswer030::Approval {
                    choice: "accept".into(),
                    comment: String::new(),
                },
            },
        )
        .await
        .unwrap();
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert!(view.effects.iter().any(|row| matches!(
        serde_json::from_value::<FlowEffect030>(row["effect"].clone()).unwrap().kind,
        FlowEffectKind030::Failure { step: Some(step), error, .. }
            if step == ["after"] && error.code == "OUTPUT_LIMIT"
    )));
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);

    // Older runtimes let SQLite retain a payload that serde cannot read.
    let pool = crate::sqlite::open_file(&f._temp.path().join("run.db"))
        .await
        .unwrap();
    let payload = format!(r#"{{"message":{}0{}}}"#, "[".repeat(127), "]".repeat(127));
    let inserted = sqlx::query(
        "INSERT INTO engine_flow030_human_requests
            (system_id,invocation_id,request_id,kind,work_ids_json,payload_json,opened_ms,deadline_json)
         SELECT system_id,invocation_id,'legacy-deep-approval',kind,work_ids_json,?,opened_ms,deadline_json
         FROM engine_flow030_human_requests WHERE system_id=? AND invocation_id=? AND request_id=?",
    )
    .bind(payload)
    .bind(&f.identity.system_start_id)
    .bind(&f.identity.flow_invocation_id)
    .bind(&request.id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(inserted.rows_affected(), 1);
    let page = f.host.human_page(&pool, scope, None).await.unwrap();
    assert_eq!(page.requests.len(), 2);
    assert_eq!(page.requests[0].id, request.id);
    assert_eq!(page.requests[1].id, "legacy-deep-approval");
    assert!(matches!(
        &page.requests[1].content,
        crate::persistence::public030::HumanContent030::Approval { title, choices, .. }
            if title == "Content unavailable" && choices.is_empty()
    ));
    pool.close().await;
}

/// Two fixed branches each produce an output every step accepts, but the
/// join aggregates both, and the next route's preparation input carries that
/// aggregate twice: beyond the route transport. The route's target fails with
/// OUTPUT_LIMIT and its `onError` applies. It used to be refused as an
/// engine INPUT_LIMIT before preparation, which interrupted the run.
#[cfg(unix)]
#[tokio::test]
async fn route_input_too_large_to_prepare_fails_its_target_not_the_run() {
    let mut doc = document(json!({"type":"call","command":"true","next":["left","right"]}));
    doc["flow"]["steps"]["left"] = json!({"type":"call","command":"printf big","next":"join"});
    doc["flow"]["steps"]["right"] = json!({"type":"call","command":"printf big","next":"join"});
    doc["flow"]["steps"]["join"] = json!({"type":"join","next":"after"});
    doc["flow"]["steps"]["after"] = json!({"type":"call","command":"true","onError":"recover"});
    doc["flow"]["steps"]["recover"] = json!({"type":"call","command":"true"});
    let f = Fixture::new(&json!({"document":doc,"entry":{},"timeline":[]}).to_string()).await;
    // Each output is below the call output limit; the aggregate is 4.2 MB.
    let _tasks = start_calls(
        &f,
        f.config.clone(),
        Arc::new(PrintedStdout("x".repeat(2_100_000))),
    );
    let view = finish_within(&f, LARGE_OUTPUT_RUN).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    let results = view
        .state
        .activations
        .iter()
        .map(|a| {
            let step = a.step.clone().unwrap_or_default().join("/");
            match &a.result {
                Some(WorkResultRecord030::Completed { .. }) => (step, "completed".to_owned()),
                Some(WorkResultRecord030::Failed { error }) => (step, error.code.clone()),
                None => (step, "none".to_owned()),
            }
        })
        .filter(|(step, _)| step != "join")
        .collect::<Vec<_>>();
    assert_eq!(
        results,
        [
            ("check".to_owned(), "completed".to_owned()),
            ("left".to_owned(), "completed".to_owned()),
            ("right".to_owned(), "completed".to_owned()),
            // The target never started: its failure is an effect.
            ("after".to_owned(), "none".to_owned()),
            ("recover".to_owned(), "completed".to_owned()),
        ]
    );
    assert!(view.effects.iter().any(|row| matches!(
        serde_json::from_value::<FlowEffect030>(row["effect"].clone()).unwrap().kind,
        FlowEffectKind030::Failure { step: Some(step), error, .. }
            if step == ["after"] && error.code == "OUTPUT_LIMIT"
    )));
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

#[cfg(unix)]
async fn scheduled_command(with_recovery: bool) -> Fixture {
    let mut doc = document(json!({"type":"call","command":"printf done","timeoutMs":60000}));
    doc["contract"] = json!(argentic_core::AGSDL_040);
    if with_recovery {
        doc["flow"]["steps"]["check"]["onError"] = json!("recover");
        doc["flow"]["steps"]["recover"] = json!({"type":"call","command":"printf recovered"});
    }
    Fixture::new(&json!({"document":doc,"entry":{},"timeline":[]}).to_string()).await
}

#[cfg(unix)]
#[tokio::test]
async fn stop_between_call_handoff_and_clock_admission_settles_not_started() {
    let f = scheduled_command(false).await;
    let runtime = f.host.flow030();
    let gap = runtime.install_operator_test_hook("call.clock_admission");
    let transport = Arc::new(ScheduledCommand(0.into()));
    let _tasks = start_calls(&f, f.config.clone(), transport.clone());
    tokio::time::timeout(std::time::Duration::from_secs(10), gap.reached())
        .await
        .unwrap();
    flow::request_system_stop030(
        runtime,
        &f.pool,
        &EngineStopRequest {
            system_start_id: f.identity.system_start_id.clone(),
            request_id: "stop-before-clock".into(),
            activation_id: None,
        },
    )
    .await
    .unwrap();
    gap.release();
    assert_eq!(finish(&f).await.state.verdict.as_deref(), Some("cancelled"));
    assert_eq!(transport.0.load(std::sync::atomic::Ordering::SeqCst), 0);

    let path = f._temp.path().join("run.db");
    let reopened = crate::sqlite::open_file(&path).await.unwrap();
    let physical: String = sqlx::query_scalar(
        "SELECT json_extract(receipt_json,'$.received.physical.kind') FROM engine_flow030_calls",
    )
    .fetch_one(&reopened)
    .await
    .unwrap();
    assert_eq!(physical, "notStarted");
    let replay = crate::persistence::replay_verify030::verify_path030(
        &path,
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

/// A refused launch settles NotStarted only for a StopWork of this call or a
/// global Stop; any other refusal fails the supervisor. A pause is the other
/// eligibility change a run can see, and it cannot reach an admitted call:
/// the operator refuses it, so the call still launches and the run succeeds.
#[cfg(unix)]
#[tokio::test]
async fn pause_cannot_refuse_the_launch_of_an_admitted_call() {
    // The scripted transport reports StartFailed for every call, so a normal
    // call failure routes to `recover` (a second launch) before the run
    // fails; a supervisor failure of `check` would never launch `recover`.
    let f = scheduled_command(true).await;
    let runtime = f.host.flow030();
    let gap = runtime.install_operator_test_hook("call.before_launch");
    let transport = Arc::new(ScheduledCommand(0.into()));
    let _tasks = start_calls(&f, f.config.clone(), transport.clone());
    let deadline = std::time::Duration::from_secs(10);
    tokio::time::timeout(deadline, gap.reached()).await.unwrap();
    let capture = flow::inspect_run(runtime, &f.host, &f.pool, &f.owner)
        .await
        .unwrap()
        .capture;
    let error = f
        .host
        .control_run(
            &f.pool,
            crate::api::OperatorRequest {
                scope: crate::api::RuntimeProjectionScope030 {
                    system_start_id: f.owner.system_start_id.clone(),
                    source: capture.source,
                    snapshot_id: f.identity.snapshot_id.clone(),
                },
                request_id: "pause".into(),
                action: crate::api::OperatorAction::PauseRun,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "HOST_CAPABILITY", "{error:?}");
    gap.release();
    let view = finish(&f).await;
    assert!(!view.state.paused);
    assert_eq!(view.state.verdict.as_deref(), Some("failed"));
    assert_eq!(transport.0.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[cfg(unix)]
#[tokio::test]
async fn refused_launch_without_call_stop_fails_the_supervisor() {
    let f = scheduled_command(true).await;
    let runtime = f.host.flow030();
    let gap = runtime.install_operator_test_hook("call.before_launch");
    let transport = Arc::new(ScheduledCommand(0.into()));
    let _tasks = start_calls(&f, f.config.clone(), transport.clone());
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        gap.reached().await;
        // Standalone refuses Pause while a call is admitted. Inject a paused
        // durable state to exercise launch's independent admission check.
        sqlx::query("UPDATE engine_flow030_runs SET state_json=json_set(state_json,'$.paused',json('true')) WHERE system_id=?")
            .bind(&f.identity.system_start_id)
            .execute(&f.pool)
            .await
            .unwrap();
        let state = flow::inspect_run(runtime, &f.host, &f.pool, &f.owner)
            .await
            .unwrap()
            .flow
            .state;
        assert!(state.paused);
        assert!(!state.stopping);
        assert!(state.activations.iter().all(|activation| activation.stop_effect_id.is_none()));
        gap.release();
        let error = runtime.supervisors.wait(&f.identity.system_start_id).await.unwrap_err();
        assert_eq!(error.code, "CORRELATION", "{error:?}");
        assert_eq!(error.message, "Call is no longer eligible");
        assert_eq!(transport.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    }).await.unwrap();
}

/// Starts every call and keeps it running until the call is stopped.
#[cfg(unix)]
struct RunsUntilStopped(Arc<tokio::sync::Notify>);

#[cfg(unix)]
impl crate::engine::calls::executor::CallTransport030 for RunsUntilStopped {
    fn start(
        &self,
        _: crate::engine::calls::native::CommandGrant,
        _: crate::engine::calls::PreparedCall030,
        _: StartCapture030,
        _: crate::engine::calls::CallAttempt030,
        control: crate::engine::calls::native::Control,
        _: crate::engine::calls::executor::CallRecovery,
    ) -> crate::engine::calls::native::Result<
        BoxFuture<'static, Result<crate::persistence::call_protocol030::CallEnd030>>,
    > {
        let started = self.0.clone();
        Ok(Box::pin(async move {
            started.notify_one();
            control.stop.cancelled().await;
            Ok(crate::persistence::call_protocol030::CallEnd030::Stopped)
        }))
    }
}

/// Reconciliation finishes its admission-serialised settle loop before the
/// supervisor claims the call StopWork, then reads the effects after that
/// handoff committed but before its release. The live supervisor still owns
/// the empty handoff and must release and join it, then stop the call.
#[cfg(unix)]
#[tokio::test]
async fn reconcile_preserves_committed_call_stop_work_handoff() {
    reconcile_during_call_stop_work(false).await;
}

/// The same race one step earlier: reconciliation reads the effects after
/// the StopWork claim committed but before its admission. A cancel there
/// would leave a tombstone that refuses admission with CORRELATION.
#[cfg(unix)]
#[tokio::test]
async fn reconcile_preserves_claimed_unadmitted_call_stop_work() {
    reconcile_during_call_stop_work(true).await;
}

#[cfg(unix)]
async fn reconcile_during_call_stop_work(claim: bool) {
    let f = scheduled_command(false).await;
    let runtime = f.host.flow030();
    let started = Arc::new(tokio::sync::Notify::new());
    let tasks = start_calls(
        &f,
        f.config.clone(),
        Arc::new(RunsUntilStopped(started.clone())),
    );
    let deadline = std::time::Duration::from_secs(10);
    tokio::time::timeout(deadline, started.notified())
        .await
        .unwrap();
    let before_claim = runtime.install_operator_test_hook("call.before_stop_claim");
    let settled = runtime.install_operator_test_hook("stop.reconcile.settled");
    let reconciled = runtime.install_operator_test_hook("stop.reconciled");
    let stop = flow::request_system_stop030(
        runtime,
        &f.pool,
        &EngineStopRequest {
            system_start_id: f.identity.system_start_id.clone(),
            request_id: "stop-running-call".into(),
            activation_id: None,
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(deadline, async {
        let mut reconcile = Box::pin(crate::engine::flow::stop::reconcile(
            runtime,
            &f.pool,
            &tasks,
            stop.control(),
        ));
        tokio::select! {
            _ = settled.reached() => (),
            result = &mut reconcile => panic!("Reconciliation returned early: {result:?}"),
        }
        before_claim.reached().await;
        // Installed while the supervisor waits before the StopWork claim.
        let handoff = runtime.install_operator_test_hook(if claim {
            "effect.claim.ack"
        } else {
            "stop_work.handoff.ack"
        });
        before_claim.release();
        handoff.reached().await;
        settled.release();
        tokio::select! {
            _ = reconciled.reached() => (),
            result = &mut reconcile => panic!("Reconciliation returned early: {result:?}"),
        }
        handoff.release();
        reconciled.release();
        reconcile.await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(finish(&f).await.state.verdict.as_deref(), Some("cancelled"));
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

#[cfg(unix)]
#[tokio::test]
async fn replay_after_crash_immediately_following_call_terminal_commit() {
    for with_recovery in [false, true] {
        let f = scheduled_command(with_recovery).await;
        let runtime = f.host.flow030();
        let gap = runtime.install_operator_test_hook("call.terminal");
        let _tasks = start_calls(&f, f.config.clone(), Arc::new(ScheduledCommand(0.into())));
        tokio::time::timeout(std::time::Duration::from_secs(10), gap.reached())
            .await
            .unwrap();
        let view = flow::inspect_run(runtime, &f.host, &f.pool, &f.owner)
            .await
            .unwrap()
            .flow;
        assert_eq!(
            view.state.verdict.as_deref(),
            if with_recovery { None } else { Some("failed") }
        );
        runtime
            .supervisors
            .crash_operator_fixture(&f.identity.system_start_id)
            .await;
        let path = f._temp.path().join("run.db");
        let reopened = crate::sqlite::open_file(&path).await.unwrap();
        crate::api::interrupt_previous_runs(&reopened)
            .await
            .unwrap();
        let replay = crate::persistence::replay_verify030::verify_path030(
            &path,
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{:?}", replay.divergence);
    }
}

#[cfg(unix)]
#[derive(Default)]
struct BranchCalls {
    fast_started: tokio::sync::Notify,
    release_fast: tokio::sync::Notify,
    after_started: tokio::sync::Notify,
    release_after: tokio::sync::Notify,
    slow_launches: std::sync::atomic::AtomicUsize,
}

#[cfg(unix)]
struct BranchTransport(Arc<BranchCalls>);

#[cfg(unix)]
impl crate::engine::calls::executor::CallTransport030 for BranchTransport {
    fn start(
        &self,
        _: crate::engine::calls::native::CommandGrant,
        prepared: crate::engine::calls::PreparedCall030,
        _: StartCapture030,
        _: crate::engine::calls::CallAttempt030,
        _: crate::engine::calls::native::Control,
        _: crate::engine::calls::executor::CallRecovery,
    ) -> crate::engine::calls::native::Result<
        BoxFuture<'static, Result<crate::persistence::call_protocol030::CallEnd030>>,
    > {
        let crate::engine::calls::PreparedCall030::Command { command, .. } = prepared else {
            unreachable!();
        };
        let calls = self.0.clone();
        Ok(Box::pin(async move {
            match command.as_str() {
                // The slow branch starts only after the winner agent runs.
                "printf pre" => calls.fast_started.notified().await,
                "printf slow" => {
                    calls
                        .slow_launches
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                "printf after" => {
                    calls.after_started.notify_one();
                    calls.release_after.notified().await;
                }
                _ => (),
            }
            Ok(crate::persistence::call_protocol030::CallEnd030::Returned {
                event: crate::engine::calls::CallEvent030::CommandReceipt {
                    stdout: String::new(),
                    stderr: String::new(),
                    exit_code: 0,
                },
            })
        }))
    }
}

/// The quorum winner: an agent that submits once the test releases it.
#[cfg(unix)]
struct BranchWinner(Arc<BranchCalls>);

#[cfg(unix)]
impl AgentExecutor030 for BranchWinner {
    fn prepare(&self, work: PreparedEffectiveAgentWork030) -> Result<AttestedWorkPolicy030> {
        AttestedWorkPolicy030::from_codex(work)
    }
    fn run(
        &self,
        _: AgentWork030,
        events: WorkEventSink030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        let calls = self.0.clone();
        Box::pin(async move {
            calls.fast_started.notify_one();
            tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                _ = calls.release_fast.notified() => (),
            }
            events
                .emit(
                    json!({"kind":"submit","callId":"winner","argumentsJson":"{\"choice\":\"passed\"}"}),
                    &cancel,
                )
                .await?;
            Ok(())
        })
    }
}

/// A global Stop commits after the quorum's branch StopWork for the losing
/// call but before its worker settles. The worker's refused launch then sees
/// both; it settles NotStarted once, the supervisor still claims or skips the
/// branch StopWork, and the run ends cancelled and replays.
#[cfg(unix)]
#[tokio::test]
async fn global_stop_between_branch_stop_work_and_worker_settlement() {
    use std::time::Duration;
    let doc = json!({"contract":argentic_core::AGSDL_040,"id":"branch-stop",
    "agents":{"winner":{"harness":"codex","permissions":"read-only"}},
    "flow":{"entry":"lead","steps":{
        "lead":{"type":"call","command":"printf lead","next":["pre","fast"]},
        "pre":{"type":"call","command":"printf pre","next":"slow"},
        "slow":{"type":"call","command":"printf slow","timeoutMs":1000,"next":{"passed":"join","failed":"join"}},
        "fast":{"type":"agent","agent":"winner","next":{"passed":"join"}},
        "join":{"type":"join","quorum":{"count":1,"accept":["passed"]},"remaining":"stop",
            "next":{"reached":"after","missed":[]}},
        "after":{"type":"call","command":"printf after","next":[]}
    }}});
    let f = Fixture::new(
        &json!({"document":doc,"entry":{},"timeline":[],"hostCalls":true}).to_string(),
    )
    .await;
    let runtime = f.host.flow030();
    // lead and pre launch first; pre waits for the winner agent to start.
    let gap = runtime.install_nth_operator_test_hook("call.before_launch", 3);
    let worker = runtime.install_nth_operator_test_hook("call.worker_finished", 3);
    let calls = Arc::new(BranchCalls::default());
    let _tasks = start_calls_with_agents(
        &f,
        f.config.clone(),
        Arc::new(BranchTransport(calls.clone())),
        "codex",
        Arc::new(BranchWinner(calls.clone())),
    );
    let deadline = Duration::from_secs(10);
    tokio::time::timeout(deadline, gap.reached()).await.unwrap();
    let slow: String = sqlx::query_scalar(
        "SELECT activation_id FROM engine_flow030_clock_works WHERE kind='call' AND timeout_json='1000' AND retired=0",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    let stop = runtime.install_operator_test_hook("call.before_stop_claim");
    calls.release_fast.notify_one();
    tokio::time::timeout(deadline, stop.reached())
        .await
        .expect("quorum did not stop the slow call");
    flow::request_system_stop030(
        runtime,
        &f.pool,
        &EngineStopRequest {
            system_start_id: f.identity.system_start_id.clone(),
            request_id: "global-stop".into(),
            activation_id: None,
        },
    )
    .await
    .unwrap();
    let state = flow::inspect_run(runtime, &f.host, &f.pool, &f.owner)
        .await
        .unwrap()
        .flow
        .state;
    assert!(state.stopping);
    assert!(state
        .activations
        .iter()
        .any(|a| a.id == slow && a.stop_effect_id.is_some()));
    gap.release();
    tokio::time::timeout(deadline, worker.reached())
        .await
        .expect("the slow worker did not settle");
    worker.release();
    stop.release();
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("cancelled"));
    assert_eq!(
        calls
            .slow_launches
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    let path = f._temp.path().join("run.db");
    let reopened = crate::sqlite::open_file(&path).await.unwrap();
    let physical: String = sqlx::query_scalar(
        "SELECT receipt_json ->> '$.received.physical.kind' FROM engine_flow030_calls WHERE activation_id=?",
    )
    .bind(&slow)
    .fetch_one(&reopened)
    .await
    .unwrap();
    reopened.close().await;
    assert_eq!(physical, "notStarted");
    let replay = crate::persistence::replay_verify030::verify_path030(
        &path,
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

/// A quorum StopWork reaches the losing call between clock admission and
/// launch. The worker settles NotStarted while the run continues; that commit
/// must retire the call clock so its later deadline writes no TIMEOUT.
#[cfg(unix)]
#[tokio::test]
async fn branch_stop_before_launch_retires_the_call_deadline_and_replays() {
    use std::time::Duration;
    // (deadline committed before the branch Stop, crash after the NotStarted commit)
    for (deadline_first, crash) in [(false, false), (false, true), (true, false)] {
        let doc = json!({"contract":argentic_core::AGSDL_040,"id":"branch-stop",
        "agents":{"winner":{"harness":"codex","permissions":"read-only"}},
        "flow":{"entry":"lead","steps":{
            "lead":{"type":"call","command":"printf lead","next":["pre","fast"]},
            "pre":{"type":"call","command":"printf pre","next":"slow"},
            "slow":{"type":"call","command":"printf slow","timeoutMs":1000,"next":{"passed":"join","failed":"join"}},
            "fast":{"type":"agent","agent":"winner","next":{"passed":"join"}},
            "join":{"type":"join","quorum":{"count":1,"accept":["passed"]},"remaining":"stop",
                "next":{"reached":"after","missed":[]}},
            "after":{"type":"call","command":"printf after","next":[]}
        }}});
        let f = Fixture::new(
            &json!({"document":doc,"entry":{},"timeline":[],"hostCalls":true}).to_string(),
        )
        .await;
        let clock = f
            .host
            .flow030()
            .human_runtime()
            .virtual_clock()
            .await
            .unwrap();
        let runtime = f.host.flow030();
        // lead and pre launch first; pre waits for the winner agent to start.
        let gap = runtime.install_nth_operator_test_hook("call.before_launch", 3);
        let ack = crash.then(|| runtime.install_operator_test_hook("call.stop_before_launch"));
        let worker =
            (!crash).then(|| runtime.install_nth_operator_test_hook("call.worker_finished", 3));
        let calls = Arc::new(BranchCalls::default());
        let _tasks = start_calls_with_agents(
            &f,
            f.config.clone(),
            Arc::new(BranchTransport(calls.clone())),
            "codex",
            Arc::new(BranchWinner(calls.clone())),
        );
        tokio::time::timeout(Duration::from_secs(10), gap.reached())
            .await
            .unwrap();
        let slow: String = sqlx::query_scalar(
            "SELECT activation_id FROM engine_flow030_clock_works WHERE kind='call' AND timeout_json='1000' AND retired=0",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        let broker = f
            .host
            .flow030()
            .humans
            .broker(&f.host, &f.pool, &f.identity)
            .await
            .unwrap();
        let tick = || async {
            let _operation = broker.operation.lock().await;
            broker.tick(&f.host).await.unwrap();
            broker
                .pump(&f.host, &CancellationToken::new())
                .await
                .unwrap();
        };
        if deadline_first {
            clock.advance_to(1001).unwrap();
            tick().await;
            assert_eq!(broker.timeout_controls().await.unwrap().len(), 1);
        }
        // With no earlier deadline, hold the supervisor before it can claim or
        // signal the committed StopWork. Keep the signalled case for TIMEOUT.
        let stop = runtime.install_operator_test_hook(if deadline_first {
            "call.stop_signalled"
        } else {
            "call.before_stop_claim"
        });
        calls.release_fast.notify_one();
        tokio::time::timeout(Duration::from_secs(10), stop.reached())
            .await
            .expect("quorum did not stop the slow call");
        assert!(flow::inspect_run(runtime, &f.host, &f.pool, &f.owner)
            .await
            .unwrap()
            .flow
            .state
            .activations
            .iter()
            .any(|a| a.id == slow && a.stop_effect_id.is_some()));
        gap.release();
        if let Some(ack) = ack {
            tokio::time::timeout(Duration::from_secs(10), ack.reached())
                .await
                .unwrap();
            let pending: String = sqlx::query_scalar(
                "SELECT json_extract(ticket_json ->> '$.eventJson','$.event.workId')
                 FROM engine_flow030_clock_events
                 WHERE output_json IS NULL
                   AND json_extract(ticket_json ->> '$.eventJson','$.event.kind')='retire'",
            )
            .fetch_one(&f.pool)
            .await
            .unwrap();
            assert_eq!(pending, slow);
            runtime
                .supervisors
                .crash_operator_fixture(&f.identity.system_start_id)
                .await;
            let path = f._temp.path().join("run.db");
            let reopened = crate::sqlite::open_file(&path).await.unwrap();
            crate::api::interrupt_previous_runs(&reopened)
                .await
                .unwrap();
            reopened.close().await;
            let replay = crate::persistence::replay_verify030::verify_path030(
                &path,
                &f.identity.system_start_id,
                &f.identity.flow_invocation_id,
            )
            .await;
            assert!(replay.ok, "{:?}", replay.divergence);
            continue;
        }
        if let Some(worker) = worker {
            tokio::time::timeout(Duration::from_secs(10), worker.reached())
                .await
                .expect("the slow worker did not finish while StopWork was pending");
            worker.release();
        }
        stop.release();
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                _ = calls.after_started.notified() => (),
                outcome = runtime.supervisors.wait(&f.owner.system_start_id) => {
                    panic!("the supervisor exited before continuing after the quorum: {outcome:?}");
                }
            }
        })
        .await
        .expect("the flow did not continue after the quorum");
        // The slow deadline passes while the run is still live.
        clock.advance_to(2001).unwrap();
        tick().await;
        let retired: i64 = sqlx::query_scalar(
            "SELECT retired FROM engine_flow030_clock_works WHERE activation_id=?",
        )
        .bind(&slow)
        .fetch_one(&f.pool)
        .await
        .unwrap();
        let controls: Vec<i64> =
            sqlx::query_scalar("SELECT joined FROM engine_flow030_clock_controls")
                .fetch_all(&f.pool)
                .await
                .unwrap();
        assert_eq!(controls, if deadline_first { vec![1] } else { vec![] });
        let physical: String = sqlx::query_scalar(
            "SELECT receipt_json ->> '$.received.physical.kind' FROM engine_flow030_calls WHERE activation_id=?",
        )
        .bind(&slow)
        .fetch_one(&f.pool)
        .await
        .unwrap();
        calls.release_after.notify_one();
        f.host
            .flow030()
            .supervisors
            .wake(&f.identity.system_start_id);
        let view = finish(&f).await;
        assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
        assert_eq!(retired, 1);
        assert_eq!(physical, "notStarted");
        assert!(view
            .state
            .activations
            .iter()
            .any(|a| a.id == slow && a.result.is_none() && a.stop_effect_id.is_some()));
        assert_eq!(
            calls
                .slow_launches
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        let replay = crate::persistence::replay_verify030::verify_path030(
            &f._temp.path().join("run.db"),
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{:?}", replay.divergence);
    }
}

/// An agent that emits the given events in order, then ends.
#[cfg(unix)]
struct EmittingAgent(Vec<Value>);

#[cfg(unix)]
impl AgentExecutor030 for EmittingAgent {
    fn prepare(&self, work: PreparedEffectiveAgentWork030) -> Result<AttestedWorkPolicy030> {
        AttestedWorkPolicy030::from_codex(work)
    }
    fn run(
        &self,
        _: AgentWork030,
        events: WorkEventSink030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        let script = self.0.clone();
        Box::pin(async move {
            for event in script {
                events.emit(event, &cancel).await?;
            }
            Ok(())
        })
    }
}

#[cfg(unix)]
#[tokio::test]
async fn file_work_replay_checks_pending_and_committed_agent_journals() {
    use crate::persistence::replay_verify030::{verify_path030, verify_path030_with_work};

    let mut doc = document(json!({"type":"agent","agent":"worker","next":"second"}));
    doc["agents"] = json!({"worker":{"harness":"codex","permissions":"read-only","results":{"data":{"required":true}}}});
    doc["flow"]["steps"]["second"] = json!({"type":"agent","agent":"worker","instance":"new"});
    let f = Fixture::new(&json!({"document":doc,"entry":{},"timeline":[]}).to_string()).await;
    let gap = f
        .host
        .flow030()
        .install_nth_operator_test_hook("work.join.reserved", 2);
    let script = vec![
        json!({"kind":"visibleText","messageId":"m","textParts":["a".repeat(18000)]}),
        json!({"kind":"submit","callId":"result","argumentsJson":"{\"results\":{\"data\":true}}"}),
    ];
    let _tasks = start_calls_with_agents(
        &f,
        f.config.clone(),
        Arc::new(ReturnedStdout(Some(String::new()).into())),
        "codex",
        Arc::new(EmittingAgent(script)),
    );
    tokio::time::timeout(std::time::Duration::from_secs(30), gap.reached())
        .await
        .unwrap();
    let path = f._temp.path().join("run.db");
    let id = &f.identity;
    let full = || verify_path030_with_work(&path, &id.system_start_id, &id.flow_invocation_id);
    let baseline = full().await;
    assert!(baseline.ok, "{baseline:?}");
    let shape: (i64,i64,i64,i64) = sqlx::query_as("SELECT count(DISTINCT activation_id),sum(decision_json IS NULL),
            sum(ticket_json ->> '$.stateJson' LIKE '@work-state/2:%'),sum(ticket_json ->> '$.stateJson' NOT LIKE '@work-state/%')
            FROM engine_flow030_work_events").fetch_one(&f.pool).await.unwrap();
    assert_eq!(shape, (2, 1, 4, 2));
    // Keep an independent prefix at the reservation boundary.
    let partial = f._temp.path().join("partial.db");
    sqlx::query("VACUUM INTO ?")
        .bind(partial.to_str().unwrap())
        .execute(&f.pool)
        .await
        .unwrap();
    gap.release();
    assert_eq!(finish(&f).await.state.verdict.as_deref(), Some("succeeded"));
    let baseline = full().await;
    assert!(baseline.ok, "{baseline:?}");

    let pool = crate::sqlite::open_file(&path).await.unwrap();
    // A provider operation reserved at the same revision as physical end
    // can lose the CAS and follow the winner in insertion order.
    let (raw, provider): (String, String) = sqlx::query_as(
        "SELECT e.ticket_json,a.provider_attempt_id FROM engine_flow030_work_events e
         JOIN engine_flow030_work_authorizations a USING(system_id,invocation_id,activation_id)
         WHERE a.provider_attempt_id IS NOT NULL ORDER BY e.rowid DESC LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let mut ticket: crate::persistence::flow_work_protocol030::FlowWorkTicket030 =
        serde_json::from_str(&raw).unwrap();
    ticket.ticket_id = "other-ticket".into();
    let input = &mut ticket.input;
    input.event_id = "lost".into();
    input.control = false;
    input.native_call = Some(crate::persistence::work_dto030::NativeCall030 {
        provider_attempt_id: provider.clone(),
        native_call_id: "lost-call".into(),
    });
    let mut envelope: Value = serde_json::from_str(&input.event_json).unwrap();
    envelope["eventId"] = json!("lost");
    envelope["event"] = json!({"kind":"visibleText","messageId":"lost","textParts":["lost"]});
    input.event_json = envelope.to_string();
    let activation = &input.context.work.activation_id;
    sqlx::query(
        "INSERT INTO engine_flow030_work_authorizations VALUES (?,?,'lost',?,?,?,'lost-call')",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(activation)
    .bind(serde_json::to_string(input).unwrap())
    .bind(provider)
    .execute(&pool)
    .await
    .unwrap();
    let loser = serde_json::to_string(&ticket).unwrap();
    sqlx::query("INSERT INTO engine_flow030_work_events VALUES (?,?,'lost',?,?,NULL)")
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&ticket.input.context.work.activation_id)
        .bind(&loser)
        .execute(&pool)
        .await
        .unwrap();
    let replay = full().await;
    assert!(replay.ok, "{replay:?}");
    // A valid digest for the current state cannot replace the reserved prefix.
    sqlx::query("UPDATE engine_flow030_work_events SET ticket_json=json_set(ticket_json,'$.stateJson',
        (SELECT decision_json ->> '$.stateJson' FROM engine_flow030_work_events WHERE decision_json IS NOT NULL ORDER BY rowid DESC LIMIT 1))
        WHERE event_id='lost'").execute(&pool).await.unwrap();
    let error = full().await.divergence.unwrap();
    assert_eq!(error.event_id.as_deref(), Some("lost"));
    assert_eq!(error.field, "work.ticket.state");
    sqlx::query("UPDATE engine_flow030_work_events SET ticket_json=? WHERE event_id='lost'")
        .bind(loser)
        .execute(&pool)
        .await
        .unwrap();

    let event_id: String = sqlx::query_scalar(
        "SELECT event_id FROM engine_flow030_work_events ORDER BY rowid LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::raw_sql("DROP TRIGGER engine_flow030_work_decision_immutable")
        .execute(&pool)
        .await
        .unwrap();
    let (raw, live): (String, String) = sqlx::query_as(
        "SELECT decision_json,state_json FROM engine_flow030_work_events
         JOIN engine_flow030_work_state USING(system_id,invocation_id,activation_id) WHERE event_id=?",
    ).bind(&event_id).fetch_one(&pool).await.unwrap();
    sqlx::query(
        "UPDATE engine_flow030_work_events SET decision_json=json_set(decision_json,'$.stateJson',
        (decision_json ->> '$.stateJson') || '0') WHERE event_id=?",
    )
    .bind(&event_id)
    .execute(&pool)
    .await
    .unwrap();
    let error = full().await.divergence.unwrap();
    assert_eq!(error.event_id.as_ref(), Some(&event_id));
    assert_eq!(error.field, "work.decision");

    // Exercise a file containing plain, zlib and prefix records together.
    let mut old =
        crate::persistence::work_dto030::ProtocolDecision030::from_storage(&raw, &live).unwrap();
    old.state_json = crate::persistence::flow_work_protocol030::legacy_work_frame(&old.state_json);
    sqlx::query("UPDATE engine_flow030_work_events SET decision_json=? WHERE event_id=?")
        .bind(serde_json::to_string(&old).unwrap())
        .bind(&event_id)
        .execute(&pool)
        .await
        .unwrap();
    let replay = full().await;
    assert!(replay.ok, "{replay:?}");
    sqlx::query("UPDATE engine_flow030_work_events SET decision_json=json_set(decision_json,'$.receiptJson','{}') WHERE event_id=?")
        .bind(&event_id).execute(&pool).await.unwrap();
    pool.close().await;
    assert!(
        verify_path030(&path, &id.system_start_id, &id.flow_invocation_id)
            .await
            .ok
    );
    let divergence = full().await.divergence.unwrap();
    assert_eq!(divergence.event_id.as_ref(), Some(&event_id));
    assert_eq!(divergence.field, "work.decision.receipt");

    let partial_pool = crate::sqlite::open_file(&partial).await.unwrap();
    let pending: String = sqlx::query_scalar(
        "SELECT event_id FROM engine_flow030_work_events WHERE decision_json IS NULL",
    )
    .fetch_one(&partial_pool)
    .await
    .unwrap();
    sqlx::query("UPDATE engine_flow030_work_events SET ticket_json=json_set(ticket_json,'$.generation','another-owner') WHERE event_id=?")
        .bind(&pending).execute(&partial_pool).await.unwrap();
    let read_partial =
        || verify_path030_with_work(&partial, &id.system_start_id, &id.flow_invocation_id);
    let divergence = read_partial().await.divergence.unwrap();
    assert_eq!(divergence.event_id.as_ref(), Some(&pending));
    assert_eq!(divergence.field, "work.ticket.generation");

    sqlx::raw_sql("DROP TRIGGER engine_flow030_work_event_retained; DELETE FROM engine_flow030_work_events WHERE decision_json IS NULL")
        .execute(&partial_pool).await.unwrap();
    partial_pool.close().await;
    assert_eq!(
        read_partial().await.divergence.unwrap().field,
        "work.authorization.count"
    );
}

/// Runs one agent step emitting `script`, with `onError: recover`, and
/// returns each step's result code.
#[cfg(unix)]
async fn run_emitting_agent(
    script: Vec<Value>,
    within: std::time::Duration,
) -> Vec<(String, String)> {
    let mut doc = document(json!({"type":"agent","agent":"worker","onError":"recover"}));
    doc["agents"] = json!({"worker":{"harness":"codex","permissions":"read-only",
        "maxCorrections":5,"results":{"data":{"required":true}}}});
    doc["flow"]["steps"]["recover"] = json!({"type":"call","command":"true"});
    let f = Fixture::new(
        &json!({"document":doc,"entry":{},"timeline":[],"nativeCalls":true}).to_string(),
    )
    .await;
    let start = std::time::Instant::now();
    let _tasks = start_calls_with_agents(
        &f,
        f.config.clone(),
        Arc::new(ReturnedStdout(Some(String::new()).into())),
        "codex",
        Arc::new(EmittingAgent(script)),
    );
    let view = finish_within(&f, within).await;
    let run_time = start.elapsed();
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    let path = f._temp.path().join("run.db");
    let start = std::time::Instant::now();
    let replay = crate::persistence::replay_verify030::verify_path030(
        &path,
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
    let flow_time = start.elapsed();
    let start = std::time::Instant::now();
    let replay = crate::persistence::replay_verify030::verify_path030_with_work(
        &path,
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    let full_time = start.elapsed();
    assert!(replay.ok, "{:?}", replay.divergence);
    let pool = crate::sqlite::open_file(&path).await.unwrap();
    let (decisions, bytes): (i64,i64) = sqlx::query_as(
        "SELECT count(decision_json),sum(length(cast(ticket_json AS blob))+length(cast(decision_json AS blob))) FROM engine_flow030_work_events",
    ).fetch_one(&pool).await.unwrap();
    let live: i64 = sqlx::query_scalar(
        "SELECT sum(length(cast(state_json AS blob))) FROM engine_flow030_work_state",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let busy: i64 = sqlx::query_scalar("PRAGMA wal_checkpoint(TRUNCATE)")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(busy, 0);
    pool.close().await;
    let file = std::fs::metadata(&path).unwrap().len();
    assert!(decisions > 0);
    println!("work decisions={decisions}, stored ticket and decision bytes={bytes}, live bytes={live}, SQLite bytes={file}, run={run_time:?}, flow replay={flow_time:?}, flow and work replay={full_time:?}");
    view.state
        .activations
        .iter()
        .map(|a| {
            let step = a.step.clone().unwrap_or_default().join("/");
            match &a.result {
                Some(WorkResultRecord030::Completed { .. }) => (step, "completed".to_owned()),
                Some(WorkResultRecord030::Failed { error }) => (step, error.code.clone()),
                None => (step, "none".to_owned()),
            }
        })
        .collect()
}

#[cfg(unix)]
fn work_failed_with_output_limit() -> Vec<(String, String)> {
    vec![
        ("check".to_owned(), "OUTPUT_LIMIT".to_owned()),
        ("recover".to_owned(), "completed".to_owned()),
    ]
}

/// Emits `events` visible texts and records, after each committed event, how
/// many native operations the owned registry still holds.
#[cfg(unix)]
struct ReleaseCheckingAgent {
    events: usize,
    number_probe: Option<argentic_core::calculation::NativeNumber>,
    attached: Arc<std::sync::Mutex<Vec<usize>>>,
}

#[cfg(unix)]
impl AgentExecutor030 for ReleaseCheckingAgent {
    fn prepare(&self, work: PreparedEffectiveAgentWork030) -> Result<AttestedWorkPolicy030> {
        AttestedWorkPolicy030::from_codex(work)
    }
    fn run(
        &self,
        work: AgentWork030,
        events: WorkEventSink030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        let (count, attached) = (self.events, self.attached.clone());
        if let Some(number) = self.number_probe {
            *work.attempt.journal.lock().unwrap() = Some(
                argentic_core::calculation::WorkJournalEvaluator::new(number),
            );
        }
        Box::pin(async move {
            for event in 0..count {
                events
                    .emit(
                        json!({"kind":"visibleText","messageId":event.to_string(),"textParts":["Working"],"marker":777}),
                        &cancel,
                    )
                    .await?;
                attached
                    .lock()
                    .unwrap()
                    .push(work.tasks.attached_operations030());
            }
            events
                .emit(
                    json!({"kind":"submit","callId":"result","argumentsJson":r#"{"results":{"data":{"$serde_json::private::RawValue":[{"$serde_json::private::RawValue":true}]}}}"#}),
                    &cancel,
                )
                .await?;
            attached
                .lock()
                .unwrap()
                .push(work.tasks.attached_operations030());
            Ok(())
        })
    }
}

/// The cheap counterpart of the ignored test below: each committed work event
/// releases its owned operation, so a long session never reaches the
/// registry's 1,000-attachment bound.
#[cfg(unix)]
#[tokio::test]
async fn committed_work_events_release_their_owned_operations() {
    static DECODES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let mut doc = document(json!({"type":"agent","agent":"worker"}));
    doc["agents"] = json!({"worker":{"harness":"codex","permissions":"read-only",
        "results":{"data":{"required":true}}}});
    let f = Fixture::new(
        &json!({"document":doc,"entry":{},"timeline":[],"nativeCalls":true}).to_string(),
    )
    .await;
    let attached = Arc::new(std::sync::Mutex::new(Vec::new()));
    let _tasks = start_calls_with_agents(
        &f,
        f.config.clone(),
        Arc::new(ReturnedStdout(Some(String::new()).into())),
        "codex",
        Arc::new(ReleaseCheckingAgent {
            events: 5,
            number_probe: Some(|raw| {
                if raw == "777" {
                    DECODES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                crate::native_numbers::normalize(raw)
            }),
            attached: attached.clone(),
        }),
    );
    let view = finish(&f).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert_eq!(*attached.lock().unwrap(), [0; 6]);
    assert_eq!(DECODES.load(std::sync::atomic::Ordering::Relaxed), 5);
    assert!(view.state.activations.iter().any(|activation| {
        matches!(&activation.result, Some(WorkResultRecord030::Completed { output_json, .. })
            if output_json.contains("$serde_json::private::RawValue"))
    }));
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &f.identity.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);

    // Flow replay checks settlement. Independently reopen the stored final
    // ticket and reproduce every work receipt and the final journal with a cold controller.
    use crate::persistence::{
        flow_work_protocol030::FlowWorkTicket030, work_dto030::ProtocolDecision030,
    };
    use sqlx::Connection;
    let mut db = sqlx::SqliteConnection::connect_with(
        &sqlx::sqlite::SqliteConnectOptions::new()
            .filename(f._temp.path().join("run.db"))
            .read_only(true),
    )
    .await
    .unwrap();
    let (ticket, decision, live): (String, String, String) = sqlx::query_as(
        "SELECT ticket_json,decision_json,state_json FROM engine_flow030_work_events e
         JOIN engine_flow030_work_state USING(system_id,invocation_id,activation_id) ORDER BY e.rowid DESC LIMIT 1"
    ).fetch_one(&mut db).await.unwrap();
    let ticket = FlowWorkTicket030::from_storage(&ticket, &live).unwrap();
    let decision = ProtocolDecision030::from_storage(&decision, &live).unwrap();
    assert_eq!(ticket.input.expected_revision, "6");
    let cold =
        crate::calculation::work(&serde_json::to_string(&ticket.work_input()).unwrap()).unwrap();
    let cold: crate::engine::work::HostWorkOutput030 = serde_json::from_str(&cold).unwrap();
    assert_eq!(cold.receipt_json, decision.receipt_json);
    assert_eq!(cold.state_json, decision.state_json);
}

#[cfg(unix)]
#[tokio::test]
async fn stop_preserves_an_owned_return_or_joins_it_if_the_supervisor_is_gone() {
    for (claim, crash) in [(true, false), (false, false), (false, true)] {
        let doc = json!({"contract":argentic_core::AGSDL_040,"id":"return-stop","agents":{
            "worker":{"harness":"codex","permissions":"read-only","results":{"data":{"required":true}}}
        }});
        let f = Fixture::new(&json!({"document":doc,"timeline":[]}).to_string()).await;
        let runtime = f.host.flow030();
        let before_claim = runtime.install_operator_test_hook("return.before_claim");
        let tasks = start_calls_with_agents(
            &f,
            f.config.clone(),
            Arc::new(ReturnedStdout(None.into())),
            "codex",
            Arc::new(ReleaseCheckingAgent {
                events: 0,
                number_probe: None,
                attached: Default::default(),
            }),
        );
        flow::deliver030(
            &f.host,
            &f.pool,
            flow::DeliveryRequest030 {
                scope: crate::api::RuntimeProjectionScope030 {
                    system_start_id: f.identity.system_start_id.clone(),
                    snapshot_id: f.identity.snapshot_id.clone(),
                    source: serde_json::from_value(f.plan.source.clone()).unwrap(),
                },
                delivery_id: "mission".into(),
                agent_name: "worker".into(),
                instance: None,
                delivery: "queue".into(),
                message_json: "{}".into(),
            },
        )
        .await
        .unwrap();
        let id = &f.identity.system_start_id;
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            before_claim.reached().await;
            let reconcile = runtime.install_operator_test_hook("stop.reconcile");
            let reconciled = runtime.install_operator_test_hook("stop.reconciled");
            let stop = EngineStopRequest {
                system_start_id: id.clone(),
                request_id: "stop-during-return".into(),
                activation_id: None,
            };
            let mut stop = Box::pin(f.host.request_stop(&f.pool, &tasks, &stop));
            tokio::select! {
                _ = reconcile.reached() => (),
                result = &mut stop => panic!("Stop returned before reconciliation: {result:?}"),
            }
            let handoff = runtime.install_operator_test_hook(if claim {
                "effect.claim.ack"
            } else {
                "return.handoff.ack"
            });
            before_claim.release();
            handoff.reached().await;
            if crash {
                assert_eq!(tasks.unjoined_flow_effects(id).unwrap().len(), 1);
                runtime.supervisors.crash_operator_fixture(id).await;
                assert!(!runtime.supervisors.has_task(id).unwrap());
            }
            reconcile.release();
            tokio::select! {
                _ = reconciled.reached() => (),
                result = &mut stop => panic!("Stop returned before reconciliation completed: {result:?}"),
            }
            handoff.release();
            reconciled.release();
            stop.await.unwrap();
            if !crash {
                runtime.supervisors.wait(id).await.unwrap();
            }
            assert!(tasks.unjoined_flow_effects(id).unwrap().is_empty());
        })
        .await
        .unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "six file-backed SQLite runs with strict replay"]
async fn sqlite_work_journal_growth() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use sha2::{Digest, Sha256};

    for varied in [false, true] {
        for count in [128, 256, 512] {
            let mut script = Vec::new();
            for event in 0..count {
                // Both inputs carry 1,024 printable bytes per visible text.
                let text = if varied {
                    let bytes: Vec<u8> = (0..24)
                        .flat_map(|block| Sha256::digest(format!("{event}/{block}")))
                        .collect();
                    STANDARD.encode(bytes)
                } else {
                    "a".repeat(1024)
                };
                script.push(
                    json!({"kind":"visibleText","messageId":event.to_string(),"textParts":[text]}),
                );
            }
            script.push(json!({"kind":"submit","callId":"result","argumentsJson":r#"{"results":{"data":true}}"#}));
            println!("varied={varied} events={count}");
            assert_eq!(
                run_emitting_agent(script, std::time::Duration::from_secs(900)).await,
                [("check".to_owned(), "completed".to_owned())]
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "full-size SQLite run with strict replay"]
async fn more_than_a_thousand_work_events_can_complete_and_replay() {
    let mut script = (0..1_001)
        .map(|event| {
            json!({"kind":"visibleText","messageId":event.to_string(),"textParts":["Working"]})
        })
        .collect::<Vec<_>>();
    script.push(
        json!({"kind":"submit","callId":"result","argumentsJson":"{\"results\":{\"data\":true}}"}),
    );
    assert_eq!(
        run_emitting_agent(script, std::time::Duration::from_secs(900)).await,
        [("check".to_owned(), "completed".to_owned())]
    );
}

/// Submissions corrected with SIZE stay in the work journal. Two of them
/// filled it until the next transition exceeded the work transport, which
/// the broker refused, interrupting the run. Now the work fails with
/// OUTPUT_LIMIT and its step's `onError` applies.
#[cfg(unix)]
#[tokio::test]
async fn corrected_submissions_that_fill_the_work_journal_fail_the_work_not_the_run() {
    // Quotes are escaped at each level of nesting: each submission is 1 MB
    // as a provider event (below an owned operation's 2 MB) and about 4 MB
    // in the journal a work transition carries.
    let submit = |id: &str, quotes: usize| {
        json!({"kind":"submit","callId":id,
            "argumentsJson":json!({"results":{"data":"\"".repeat(quotes)}}).to_string()})
    };
    let script = vec![
        submit("first", 250_000),
        submit("second", 250_000),
        submit("small", 1_000),
    ];
    assert_eq!(
        run_emitting_agent(script, LARGE_OUTPUT_RUN).await,
        work_failed_with_output_limit()
    );
}

/// Visible text after an acceptance is copied into the final output. It used
/// to grow the physical end's transition past the work transport, which the
/// broker refused, interrupting the run. Now the work fails with
/// OUTPUT_LIMIT and its step's `onError` applies.
#[cfg(unix)]
#[tokio::test]
async fn visible_text_that_overflows_the_final_output_fails_the_work_not_the_run() {
    let script = vec![
        json!({"kind":"submit","callId":"result",
            "argumentsJson":json!({"results":{"data":"x".repeat(1_740_000)}}).to_string()}),
        json!({"kind":"visibleText","messageId":"late","textParts":["y".repeat(400_000)]}),
    ];
    assert_eq!(
        run_emitting_agent(script, LARGE_OUTPUT_RUN).await,
        work_failed_with_output_limit()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn follow_up_reopening_does_not_repeat_a_returned_mcp_call() {
    use crate::test_context::mcp::{Peer, REQUIREMENTS};
    use std::time::Duration;

    for (boundary, status, verdict) in [
        ("call.tool_returned", "launched", "interrupted"),
        ("call.received", "received", "interrupted"),
        ("call.terminal", "terminal", "succeeded"),
    ] {
        let peer = Peer::start().await;
        let project = tempfile::tempdir().unwrap();
        let document = json!({
            "projectFormat": crate::source::PROJECT_FORMAT_2,
            "contract": argentic_core::AGSDL_050,
            "id": "application-follow-up",
            "agents": {},
            "mcpServers": peer.servers(),
            "secrets": {"file":"requirements.json"},
            "flow": {
                "input":{"type":"object","properties":{"receipt":{"type":"string"}},"required":["receipt"]},
                "entry":"followUp",
                "steps":{"followUp":{"type":"call","mcp":{"server":"first","tool":"check"},
                    "arguments":{"value":{"input":["receipt"]}}}}
            }
        });
        std::fs::write(project.path().join("agsdl.json"), document.to_string()).unwrap();
        std::fs::write(project.path().join("requirements.json"), REQUIREMENTS).unwrap();
        let fixture = json!({"entry":{"resources":{"input":{
            "value":{"receipt":"application-42"},"mediaType":"application/json"
        }}},"timeline":[]});
        let f = Fixture::new_with_project(&fixture.to_string(), false, Some(project.path())).await;
        let runtime = f.host.flow030();
        let hook = runtime.install_operator_test_hook(boundary);
        let config = peer.configure(f.config.clone());
        let _tasks = start_calls(
            &f,
            config.clone(),
            Arc::new(crate::engine::calls::executor::NativeCallTransport030 {
                config,
                humans: None,
            }),
        );
        tokio::time::timeout(Duration::from_secs(25), hook.reached())
            .await
            .unwrap_or_else(|_| panic!("follow-up did not reach {boundary}"));
        let expected_calls = [("first".into(), "check".into())];
        assert_eq!(peer.calls(), expected_calls, "{boundary}");
        let stored_call = || {
            sqlx::query_as::<_, (String, String, Option<String>, Option<String>)>(
                "SELECT call_id,status,received_json,receipt_json FROM engine_flow030_calls",
            )
        };
        let calls = stored_call().fetch_all(&f.pool).await.unwrap();
        let [(_, stored_status, received, receipt)] = calls.as_slice() else {
            panic!("{boundary}: expected one stored call, got {calls:?}");
        };
        assert_eq!(stored_status, status, "{boundary}");
        assert_eq!(received.is_some(), status != "launched", "{boundary}");
        assert_eq!(receipt.is_some(), status == "terminal", "{boundary}");
        if let Some(received) = received {
            let received: Value = serde_json::from_str(received).unwrap();
            let event: crate::engine::calls::CallEvent030 =
                serde_json::from_value(received["end"]["event"].clone()).unwrap();
            let crate::engine::calls::CallEvent030::ToolReturned {
                is_error: false,
                structured_content_json: Some(content),
                ..
            } = event
            else {
                panic!("{boundary}: unexpected response {event:?}");
            };
            assert_eq!(
                serde_json::from_str::<Value>(&content).unwrap(),
                json!({"checked":"first","value":"application-42"}),
                "{boundary}"
            );
        }
        runtime
            .supervisors
            .crash_operator_fixture(&f.identity.system_start_id)
            .await;
        f.pool.close().await;

        let path = f._temp.path().join("run.db");
        for _ in 0..2 {
            let reopened = crate::sqlite::open_file(&path).await.unwrap();
            crate::api::interrupt_previous_runs(&reopened)
                .await
                .unwrap();
            let projection = HostState::new()
                .runtime_projection(
                    &reopened,
                    crate::api::RuntimeProjectionQuery030 {
                        system_start_id: f.owner.system_start_id.clone(),
                        source: serde_json::from_value(f.plan.source.clone()).unwrap(),
                        snapshot_id: Some(f.identity.snapshot_id.clone()),
                    },
                    None,
                )
                .await
                .unwrap();
            assert_eq!(projection.verdict.as_deref(), Some(verdict), "{boundary}");
            assert_eq!(
                stored_call().fetch_all(&reopened).await.unwrap(),
                calls,
                "{boundary}"
            );
            let owner_status: String =
                sqlx::query_scalar("SELECT status FROM engine_flow030_owners WHERE system_id=?")
                    .bind(&f.identity.system_start_id)
                    .fetch_one(&reopened)
                    .await
                    .unwrap();
            assert_eq!(owner_status, "revoked", "{boundary}");
            assert_eq!(peer.calls(), expected_calls, "{boundary}");
            reopened.close().await;
        }
        let replay = crate::persistence::replay_verify030::verify_path030(
            &path,
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{boundary}: {:?}", replay.divergence);
    }
}

#[cfg(unix)]
struct NoAgentActions;
#[cfg(unix)]
impl crate::host::ActionPolicySource for NoAgentActions {
    fn lock_current<'a>(
        &'a self,
        _: &'a StartCapture030,
        _: &'a Value,
    ) -> crate::host::PolicyFuture<'a, crate::host::ActionPolicyLease> {
        panic!("this run has no agent")
    }
}

#[cfg(unix)]
mod restart_reconciliation;

#[cfg(unix)]
mod private_mcp;

#[cfg(unix)]
mod exact_mcp;

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
#[ignore = "Requires Bubblewrap and Landlock"]
async fn linux_command_stop_and_deadline_join_detached_children() {
    for timeout in [false, true] {
        let mut step = json!({"type":"call","command":r#"
            setsid --wait /bin/sh -c 'exec 9>alive; flock -x 9 || exit 1; echo ready > entered; sleep 120' &
            wait"#,"onError":"after"});
        if timeout {
            step["timeoutMs"] = json!(1500);
        }
        let mut doc = document(step);
        doc["flow"]["steps"]["after"] =
            json!({"type":"call","command":"flock -n alive true && touch recovered"});
        let (f, tasks) = host_fixture(doc).await;
        let workspace = f._temp.path().join("workspace");
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !workspace.join("entered").exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let lock = std::fs::File::open(workspace.join("alive")).unwrap();
        assert!(matches!(
            lock.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        if !timeout {
            crate::engine::flow::stop::request(
                f.host.flow030(),
                &f.pool,
                &tasks,
                &crate::persistence::dto::EngineStopRequest {
                    system_start_id: f.owner.system_start_id.clone(),
                    request_id: "stop-command".into(),
                    activation_id: None,
                },
            )
            .await
            .unwrap();
        }
        let view = finish(&f).await;
        lock.try_lock().expect("descendant survived termination");
        assert_eq!(workspace.join("recovered").exists(), timeout);
        if timeout {
            assert!(
                matches!(&view.state.activations[0].result, Some(WorkResultRecord030::Failed {error}) if error.code == "TIMEOUT")
            );
        } else {
            assert_eq!(view.state.verdict.as_deref(), Some("cancelled"));
        }
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
mod linux_exact;
