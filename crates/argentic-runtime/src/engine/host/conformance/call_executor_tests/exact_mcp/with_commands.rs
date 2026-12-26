//! Exact commands and exact remote tools stay independent in one flow.
use super::*;
use crate::engine::calls::executor::{linux_command, qualify_restart};

/// Reads the workspace, and fails if it can write there.
const SCRIPT: &str = "if touch written; then exit 2; fi; printf verified";
const TOOL: &str = "docs/search";

/// The ceiling Macro derives for remote tools.
fn granted(tools: &[&str]) -> Value {
    let mut layer = rules(tools);
    layer["reviewer"] = json!("person");
    layer
}
fn same(layer: Value) -> [Value; 3] {
    [layer.clone(), layer.clone(), layer]
}
fn command() -> Value {
    json!({"type":"call","command":SCRIPT})
}
/// Runs each step even if the previous one failed.
fn chain(steps: &[Value]) -> Value {
    let mut doc = document(steps[0].clone());
    let name = |at: usize| match at {
        0 => "check".to_owned(),
        at => format!("s{at}"),
    };
    for (at, step) in steps.iter().enumerate() {
        let mut step = step.clone();
        if at + 1 < steps.len() {
            step["next"] = json!(name(at + 1));
            step["onError"] = json!(name(at + 1));
        }
        doc["flow"]["steps"][name(at)] = step;
    }
    doc
}

impl Run {
    async fn capture(&self) -> StartCapture030 {
        let raw: String = sqlx::query_scalar("SELECT capture_json FROM engine_start030_requests")
            .fetch_one(&self.fixture.pool)
            .await
            .unwrap();
        serde_json::from_str(&raw).unwrap()
    }
    /// Whether commands qualify at Start, then whether the run can restart.
    async fn qualifies(&self) -> (bool, bool) {
        let capture = self.capture().await;
        let start = linux_command::check_start(&self.config, &capture).await;
        let leases = self
            .config
            .lock_ceiling_and_project("project")
            .await
            .unwrap();
        let api = crate::api::qualify_linux_command_start(&capture, &leases.0, &leases.1);
        let restart = qualify_restart(&self.config, &capture, &leases);
        for error in [&start, &api, &restart]
            .into_iter()
            .filter_map(|result| result.as_ref().err())
        {
            assert_eq!(error.code, "PERMISSION");
        }
        // Without a list, attachment leaves the refusal to dispatch.
        let exact = capture
            .private_capture_json
            .contains("linuxReadOnlyCommands")
            || leases.0.read_only_commands.is_some()
            || leases.1.read_only_commands.is_some();
        assert_eq!(start.is_ok(), api.is_ok() || !exact);
        (api.is_ok(), restart.is_ok())
    }
}

#[tokio::test]
async fn mixed_plan_qualifies_only_with_both_exact_grants() {
    let doc = chain(&[command(), search()]);
    let commands: &[&str] = &[SCRIPT];
    let run = prepare_layers(doc.clone(), same(granted(&[TOOL])), true, Some(commands)).await;
    assert_eq!(run.qualifies().await, (true, true));

    // Withdrawing either grant refuses the restart, and leaves the other alone.
    let list = || Some(vec![SCRIPT.to_owned()]);
    run.policy.set_project(layer(&[])).await;
    assert_eq!(run.qualifies().await, (true, false));
    run.policy.set_project(layer(&[TOOL])).await;
    assert_eq!(run.qualifies().await, (true, true));
    for (host, project) in [(Some(vec![]), list()), (list(), Some(vec![])), (None, None)] {
        run.policy.set_commands(host, project);
        assert_eq!(run.qualifies().await, (false, false));
    }
    run.server.abort();

    // Neither grant stands in for the other, even when its text matches.
    for (layer, commands, expected) in [
        (granted(&[TOOL]), None, (false, false)),
        (granted(&[TOOL]), Some(&[TOOL][..]), (false, false)),
        (granted(&[]), Some(&[SCRIPT, TOOL][..]), (true, false)),
        (json!("read-only"), Some(&[SCRIPT, TOOL][..]), (true, false)),
        (json!("workspace"), Some(&[SCRIPT][..]), (true, false)),
    ] {
        let run = prepare_layers(doc.clone(), same(layer.clone()), true, commands).await;
        assert_eq!(run.qualifies().await, expected, "{layer} {commands:?}");
        run.server.abort();
    }
}

#[tokio::test]
async fn a_layer_the_mount_cannot_represent_refuses_commands_but_not_exact_tools() {
    let base = granted(&[TOOL]);
    let rule = |rule: Value| {
        let mut layer = base.clone();
        layer["rules"].as_array_mut().unwrap().push(rule);
        layer
    };
    let field = |name: &str, value: Value| {
        let mut layer = base.clone();
        layer[name] = value;
        layer
    };
    // The final flag tells whether the exact tool alone stays admitted.
    let cases = [
        (
            rule(json!({"action":"read","match":"private","effect":"deny"})),
            true,
        ),
        (
            rule(json!({"action":"write","match":"out","effect":"allow"})),
            true,
        ),
        (rule(json!({"action":"shell","effect":"ask"})), true),
        (rule(json!({"action":"network","effect":"allow"})), true),
        (
            rule(json!({"action":"mcp","match":"docs/*","effect":"allow"})),
            true,
        ),
        (
            rule(json!({"action":"mcp","match":"docs","effect":"allow"})),
            true,
        ),
        (
            rule(json!({"action":"mcp","match":"wiki/x","effect":"deny"})),
            true,
        ),
        (
            rule(json!({"action":"mcp","match":TOOL,"effect":"deny"})),
            false,
        ),
        (field("directories", json!({"/srv/data":"read"})), true),
        (field("outside", json!("read")), true),
        (field("reviewer", json!("model")), true),
        (field("preset", json!("workspace")), true),
        (field("preset", json!("full")), true),
    ];
    let commands: &[&str] = &[SCRIPT];
    futures::future::join_all((0..3).map(|at| {
        let (cases, base) = (&cases, &base);
        async move {
            for (layer, tool) in cases {
                let mut layers = same(base.clone());
                layers[at] = layer.clone();
                let doc = chain(&[command(), search()]);
                let run = prepare_layers(doc, layers.clone(), true, Some(commands)).await;
                assert_eq!(run.qualifies().await, (false, false), "{at} {layer}");
                run.server.abort();
                let run = prepare_layers(document(search()), layers, true, Some(commands)).await;
                assert_eq!(run.qualifies().await, (true, *tool), "{at} {layer}");
                run.server.abort();
            }
        }
    }))
    .await;
}

#[tokio::test]
async fn captured_workspace_ceiling_still_bounds_writable_commands() {
    // Both live layers are wider than the capture, and no list is present.
    let workspace = || json!("workspace");
    for (captured, read_only, expected) in [
        (workspace(), false, true),
        (json!("read-only"), false, false),
        (workspace(), true, false),
    ] {
        let layers = [captured.clone(), workspace(), workspace()];
        let run = prepare_layers(document(command()), layers, read_only, None).await;
        run.policy.set_project_read_only(false);
        assert_eq!(
            run.qualifies().await,
            (expected, expected),
            "{captured} {read_only}"
        );
        run.server.abort();
    }
}

#[tokio::test]
async fn attachment_accepts_plans_without_exact_commands() {
    // Earlier captures can lack a host ceiling. They still attach, and only
    // a command or call that needs the ceiling is refused.
    let agent = {
        let mut doc = document(json!({"type":"agent","agent":"worker"}));
        doc["agents"] = json!({"worker":{"harness":"codex","permissions":"read-only"}});
        doc
    };
    for (doc, qualified) in [
        (agent, true),
        (document(search()), true),
        (document(command()), false),
    ] {
        let layers = [Value::Null, json!("workspace"), json!("workspace")];
        let run = prepare_layers(doc, layers, false, None).await;
        let capture = run.capture().await;
        linux_command::check_start(&run.config, &capture)
            .await
            .unwrap();
        assert_eq!(run.qualifies().await, (qualified, false));
        run.server.abort();
    }
}

#[tokio::test]
async fn dispatch_never_transfers_an_approval_between_kinds() {
    // The command list holds the tool name, but no layer has an MCP rule.
    let listed: &[&str] = &[TOOL];
    let run = prepare_layers(document(search()), same(granted(&[])), true, Some(listed)).await;
    let (view, peer) = run.finish().await;
    assert_eq!(error_code(&view, 0), Some("CALL_FAILED"));
    assert_eq!(peer.requests(), [""; 0]);

    // The exact tool runs, but does not admit the unlisted command after it.
    let write = json!({"type":"call","command":"touch written"});
    for commands in [None, Some(&[SCRIPT][..])] {
        let doc = chain(&[search(), write.clone()]);
        let run = prepare_layers(doc, same(granted(&[TOOL])), true, commands).await;
        let workspace = run.fixture._temp.path().join("workspace");
        let tasks = start_calls(&run.fixture, run.config.clone(), run.transport());
        let view = finish(&run.fixture).await;
        drop(tasks);
        assert_eq!(error_code(&view, 0), None);
        assert_eq!(error_code(&view, 1), Some("CALL_FAILED"));
        assert_eq!(run.peer.calls(), ["call:search"]);
        assert!(!workspace.join("written").exists());
        run.server.abort();
    }
}

#[tokio::test]
#[ignore = "Requires Bubblewrap and Landlock"]
async fn exact_command_and_tool_run_together_and_are_withdrawn_separately() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Withdraw {
        Nothing,
        Commands,
        Tools,
    }
    for case in [Withdraw::Nothing, Withdraw::Commands, Withdraw::Tools] {
        let doc = chain(&[command(), search(), command(), search()]);
        let commands: &[&str] = &[SCRIPT];
        let run = prepare_layers(doc, same(granted(&[TOOL])), true, Some(commands)).await;
        let policy = run.policy.clone();
        let apply: Option<Apply> = match case {
            Withdraw::Nothing => None,
            Withdraw::Tools => Some(withdraw(&policy)),
            Withdraw::Commands => Some(Box::new(move || {
                Box::pin(async move { policy.set_commands(Some(vec![]), Some(vec![])) })
            })),
        };
        *run.peer.change.lock().unwrap() = apply.map(|apply| Change {
            method: "tools/call",
            apply,
        });
        let (fixture_root, peer) = (run.fixture._temp.path().join("workspace"), run.peer.clone());
        let _tasks = start_calls(&run.fixture, run.config.clone(), run.transport());
        let view = finish(&run.fixture).await;
        run.server.abort();
        let failed: Vec<_> = (0..4).map(|at| error_code(&view, at).is_some()).collect();
        let (expected, calls) = match case {
            Withdraw::Nothing => ([false, false, false, false], 2),
            Withdraw::Commands => ([false, false, true, false], 2),
            Withdraw::Tools => ([false, false, false, true], 1),
        };
        assert_eq!(failed, expected, "{case:?}: {:?}", view.state.activations);
        assert_eq!(peer.calls().len(), calls, "{case:?}");
        let output = serde_json::to_string(&view.state.activations[0].result).unwrap();
        assert!(output.contains("verified"), "{output}");
        assert!(!fixture_root.join("written").exists());
    }
}
