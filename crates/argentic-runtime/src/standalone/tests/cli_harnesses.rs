use super::*;
use crate::harness::{CliConfig030, CliHarness030};
use CliHarness030::{ClaudeCode, OpenCode};

#[path = "review_workflow.rs"]
mod review_workflow;

#[path = "cli_wait_recovery.rs"]
mod waits;

fn profile(kind: CliHarness030, url: &str) -> CliConfig030 {
    let (model, endpoint) = match kind {
        ClaudeCode => ("claude-sonnet-4-6", url.trim_end_matches("/v1")),
        OpenCode => ("local/fixture", url),
    };
    serde_json::from_value(json!({
        "models":[model],"maxTurns":8,"baseUrl":endpoint,
        "apiKeyEnv":"CARGO_PKG_NAME",
    }))
    .unwrap()
}

fn workflow(kind: CliHarness030) -> Value {
    let mut doc = document();
    let worker = &mut doc["agents"]["worker"];
    worker["harness"] = json!(kind.name());
    worker.as_object_mut().unwrap().remove("model");
    worker["harnessSettings"] = match kind {
        ClaudeCode => json!({"maxTurns":5}),
        OpenCode => json!({"steps":5}),
    };
    doc
}

async fn start_cli(host: &Host, kinds: &[CliHarness030]) -> RetainedStart030 {
    let allowed = kinds.iter().map(|kind| kind.name().to_owned()).collect();
    host.start_with_harnesses("start".into(), entry(), &allowed)
        .await
        .unwrap_or_else(|error| {
            if let Ok(report) = serde_json::from_str::<Value>(&error.message) {
                panic!(
                    "{} {}: static {}, runtime {}",
                    error.code,
                    error.pointer,
                    report["static"]["diagnostics"],
                    report["runtime"]["diagnostics"]
                );
            }
            panic!("{error:?}");
        })
}

fn claude_reply(step: usize, tool: Option<(&str, Value)>) -> String {
    let event = |name: &str, mut data: Value| {
        data["type"] = name.into();
        format!("event: {name}\ndata: {data}\n\n")
    };
    let message = json!({"id":format!("msg_{step}"),"type":"message","role":"assistant",
        "model":"claude-sonnet-4-6","content":[],"stop_reason":null,"stop_sequence":null,
        "usage":{"input_tokens":120,"output_tokens":0}});
    let (reason, content, delta) = match tool {
        Some((name, args)) => (
            "tool_use",
            json!({"type":"tool_use","id":format!("toolu_{step}"),"name":name,"input":{}}),
            json!({"type":"input_json_delta","partial_json":args.to_string()}),
        ),
        None => (
            "end_turn",
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":"Work complete."}),
        ),
    };
    [
        event("message_start",json!({"message":message})),
        event("content_block_start",json!({"index":0,"content_block":content})),
        event("content_block_delta",json!({"index":0,"delta":delta})),
        event("content_block_stop",json!({"index":0})),
        event("message_delta",json!({"delta":{"stop_reason":reason,"stop_sequence":null},"usage":{"output_tokens":12}})),
        event("message_stop",json!({})),
    ].concat()
}

fn opencode_reply(step: usize, tool: Option<(&str, Value)>) -> String {
    let chunk = |delta: Value, stop: Option<&str>| {
        let data = json!({"id":format!("chatcmpl-{step}"),"object":"chat.completion.chunk","created":1770000000,
            "model":"fixture","choices":[{"index":0,"delta":delta,"finish_reason":stop}]});
        format!("data: {data}\n\n")
    };
    let (content, stop) = match tool {
        Some((name, args)) => (
            json!({"tool_calls":[{"index":0,"id":format!("call_{step}"),"type":"function",
            "function":{"name":name,"arguments":args.to_string()}}]}),
            "tool_calls",
        ),
        None => (json!({"content":"Work complete."}), "stop"),
    };
    [
        chunk(json!({"role":"assistant"}), None),
        chunk(content, None),
        chunk(json!({}), Some(stop)),
        "data: [DONE]\n\n".into(),
    ]
    .concat()
}

// Exercise the installed binaries without sending a request to a remote model
// or passing credentials from an operator's CLI installation.
async fn physical(kind: CliHarness030) {
    assert_eq!(std::env::var("CARGO_PKG_NAME").unwrap(), "argentic-runtime");
    let (path, prefix) = match kind {
        ClaudeCode => ("/v1/messages", "mcp__argentic__"),
        OpenCode => ("/v1/chat/completions", "argentic_"),
    };
    let mut server = Server::start_at(path).await;
    let mut doc = workflow(kind);
    let steps = &mut doc["flow"]["steps"];
    steps["read"]["instance"] = json!("shared");
    steps["review"] = steps["read"].clone();
    steps["review"]["prompt"] = json!("Confirm the previous result.");
    steps["read"]["next"] = json!("review");
    let f = Fixture::new(&doc.to_string());
    std::fs::write(f.workspace.join("memo.txt"), "controlled-test-content").unwrap();
    let host = f
        .open()
        .await
        .unwrap()
        .with_cli(kind, profile(kind, &server.base_url))
        .unwrap();
    let run = start_cli(&host, &[kind]).await;
    let interact = async {
        let read = format!("{prefix}read");
        let submit = format!("{prefix}agsdl_submit_result");
        for (step, tool) in [
            Some((read.as_str(), json!({"path":"memo.txt"}))),
            Some((
                submit.as_str(),
                json!({"results":{"report":{"body":"received"}}}),
            )),
            None,
            Some((
                submit.as_str(),
                json!({"results":{"report":{"body":"confirmed"}}}),
            )),
            None,
        ]
        .into_iter()
        .enumerate()
        {
            let req = server.next().await;
            let tools = req.body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| {
                    t["name"]
                        .as_str()
                        .or_else(|| t["function"]["name"].as_str())
                        .unwrap()
                })
                .collect::<Vec<_>>();
            assert!(
                tools.contains(&read.as_str()) && tools.contains(&submit.as_str()),
                "{tools:?}"
            );
            assert!(
                tools.iter().all(|tool| tool.starts_with(prefix)),
                "{tools:?}"
            );
            assert!(!tools
                .iter()
                .any(|tool| tool.ends_with("_write") || tool.ends_with("_shell")));
            let messages = req.body["messages"].to_string();
            assert!(messages.contains("Read memo.txt"), "{messages}");
            if step == 1 {
                assert!(messages.contains("controlled-test-content"), "{messages}");
            }
            if step == 2 {
                assert!(messages.contains("Result received"), "{messages}");
            }
            if step == 3 {
                assert!(
                    messages.contains("Confirm the previous result."),
                    "{messages}"
                );
                assert!(messages.contains("controlled-test-content"), "{messages}");
            }
            let response = match kind {
                ClaudeCode => claude_reply(step, tool),
                OpenCode => opencode_reply(step, tool),
            };
            req.send(StatusCode::OK, response, "text/event-stream");
        }
    };
    tokio::select! {
        () = interact => {},
        state = finish(&host, &run) => panic!("CLI ended before final reply: {state}"),
    }
    let state = finish(&host, &run).await;
    assert_eq!(completed(&state)["results"]["report"]["body"], "received");
    let response = host
        .read_argentic_response(
            &run.receipt.identity.system_start_id,
            state["activations"][0]["id"].as_str().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.finished_by, ArgenticFinish::Submit);
    assert_eq!(response.text.as_deref(), Some("Work complete."));
    let next = host
        .read_argentic_response(
            &run.receipt.identity.system_start_id,
            state["activations"][1]["id"].as_str().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.results["report"].as_str(), r#"{"body":"confirmed"}"#);
    close(&host).await;
}

#[tokio::test]
#[ignore = "requires a qualified Claude Code binary on PATH"]
async fn physical_claude_code_against_local_model() {
    physical(ClaudeCode).await;
}

#[tokio::test]
#[ignore = "requires a qualified OpenCode v2 binary on PATH"]
async fn physical_opencode_against_local_model() {
    physical(OpenCode).await;
}

fn peer(f: &Fixture, kind: CliHarness030) -> CliConfig030 {
    use std::os::unix::fs::PermissionsExt;
    let path = f._temp.path().join(if kind == ClaudeCode {
        "claude"
    } else {
        "opencode"
    });
    std::fs::write(&path, include_str!("../../../tests/support/cli_peer.py")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut config = profile(kind, "http://127.0.0.1:1/v1");
    config.executable = Some(path);
    config
}

#[tokio::test]
async fn cli_delivery_refuses_steer_before_and_after_start_without_consuming_the_id() {
    for kind in [ClaudeCode, OpenCode] {
        let mut doc = workflow(kind);
        doc["flow"]["steps"]["read"]["instance"] = json!("shared");
        doc["flow"]["steps"]["read"]["delivery"] = json!("steer");
        let f = Fixture::new(&doc.to_string());
        let allowed = BTreeSet::from([kind.name().to_owned()]);
        let host = f
            .open()
            .await
            .unwrap()
            .with_cli(kind, peer(&f, kind))
            .unwrap();
        let error = host
            .preflight_with_harnesses(entry().as_ref(), &allowed)
            .await
            .unwrap_err();
        assert!(
            error.report().is_some_and(|report| {
                report
                    .static_assessment
                    .diagnostics
                    .iter()
                    .chain(&report.runtime.diagnostics)
                    .any(|d| {
                        d.code == "HARNESS_UNSUPPORTED" && d.message.contains("delivery steer")
                    })
            }),
            "{:?}",
            error
                .report()
                .map(|report| &report.static_assessment.diagnostics)
        );
        close(&host).await;

        doc.as_object_mut().unwrap().remove("flow");
        let f = Fixture::new(&doc.to_string());
        let host = f
            .open()
            .await
            .unwrap()
            .with_cli(kind, peer(&f, kind))
            .unwrap();
        let run = host
            .start_with_harnesses("start".into(), None, &allowed)
            .await
            .unwrap();
        let mut request = api::DeliveryRequest030 {
            scope: api::RuntimeProjectionScope030 {
                system_start_id: run.receipt.identity.system_start_id.clone(),
                source: run.capture.source.clone(),
                snapshot_id: run.receipt.identity.snapshot_id,
            },
            delivery_id: "one".into(),
            agent_name: "worker".into(),
            instance: None,
            delivery: "steer".into(),
            message_json: json!({"prompt":"Fresh instance"}).to_string(),
        };
        assert_eq!(
            host.deliver(request.clone()).await.unwrap_err().code,
            "HARNESS_CAPABILITY"
        );
        request.delivery = "queue".into();
        let receipt = host.deliver(request.clone()).await.unwrap();
        let replay = host.deliver(request).await.unwrap();
        assert_eq!(receipt.event_id, replay.event_id);
        assert_eq!(receipt.revision, replay.revision);
        let query = api::RuntimeProjectionQuery030 {
            system_start_id: receipt.scope.system_start_id.clone(),
            snapshot_id: Some(receipt.scope.snapshot_id.clone()),
            source: receipt.scope.source.clone(),
        };
        let mut completed_id = None;
        until(async || {
            let page = host.projection(query.clone(), None).await.unwrap();
            completed_id = page.items.into_iter().find_map(|item| match item {
                api::RuntimeProjectionItem030::Activation { value }
                    if value.phase == "done" && !value.physical =>
                {
                    Some(value.id)
                }
                _ => None,
            });
            completed_id.is_some()
        })
        .await;
        let reply = host
            .read_response(&query.system_start_id, &completed_id.unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply.text.as_deref(), Some("Ready."));
        host.shutdown(&[receipt.scope.system_start_id])
            .await
            .unwrap();
        host.close().await.unwrap();
    }
}

#[tokio::test]
async fn mixed_cli_and_codex_workflow_routes_instances_tools_and_verified_results() {
    let mut doc = workflow(ClaudeCode);
    let mut writer = workflow(OpenCode)["agents"]["worker"].clone();
    writer["permissions"] = json!({"preset":"workspace","reviewer":"person",
        "rules":[forbid_shell(),{"action":"write","effect":"ask","match":"memo.txt"}]});
    doc["agents"]["writer"] = writer;
    doc["agents"]["auditor"] = json!({"harness":"codex","permissions":"read-only"});
    doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only","rules":[{"action":"read","effect":"deny","match":"private.txt"}]});
    doc["flow"]["entry"] = json!("write");
    let steps = &mut doc["flow"]["steps"];
    steps["write"] = json!({"type":"agent","agent":"writer","prompt":"Write memo","next":"read"});
    steps["read"]["instance"] = json!("shared");
    steps["read"]["next"] = json!("audit");
    steps["audit"] =
        json!({"type":"agent","agent":"auditor","prompt":"Check the memo","next":"resume"});
    steps["resume"] = json!({"type":"agent","agent":"worker","instance":"shared","prompt":"Continue instance","next":"fresh"});
    steps["fresh"] = json!({"type":"agent","agent":"worker","instance":"new","prompt":"Fresh instance","next":[]});
    let f = Fixture::new(&doc.to_string());
    std::fs::write(f.workspace.join("private.txt"), "restricted").unwrap();
    // Keep Codex's native work admission, substituting only its observation and
    // model turn. The two CLI adapters still launch their process peers.
    let runs = Arc::new(Mutex::new(Vec::new()));
    let mut registry = crate::harness::HarnessRegistry030::default();
    registry
        .register(Arc::new(RoutingAdapter {
            id: "codex",
            adapter_id: api::CODEX_ADAPTER,
            module: api::codex_module().into_string(),
            runs: runs.clone(),
            submit: |_, _| json!({}),
        }))
        .unwrap();
    let host = f
        .open()
        .await
        .unwrap()
        .with_harnesses(registry)
        .with_cli(ClaudeCode, peer(&f, ClaudeCode))
        .unwrap()
        .with_cli(OpenCode, peer(&f, OpenCode))
        .unwrap();
    let mut allowed = BTreeSet::from(["claude-code".to_owned(), "codex".to_owned()]);
    let refusal = host
        .preflight_with_harnesses(entry().as_ref(), &allowed)
        .await
        .unwrap_err()
        .into_failure();
    assert_eq!(refusal.code, "HARNESS_OPT_IN_REQUIRED");
    assert!(refusal.message.contains("opencode"));
    allowed.insert("opencode".to_owned());
    let approval = host
        .engine
        .flow030()
        .install_operator_test_hook("argentic.approval.open");
    let run = host
        .start_with_harnesses("start".into(), entry(), &allowed)
        .await
        .unwrap();
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    tokio::time::timeout(WAIT_FOR, approval.reached())
        .await
        .unwrap();
    let request = open_approval(&host, &scope).await.unwrap();
    approval.release();
    assert!(!f.workspace.join("memo.txt").exists());
    host.submit_person(HumanSubmission {
        answer_id: None,
        scope,
        request_id: request.id,
        expected_revision: request.revision,
        answer: api::HumanAnswer030::Decision {
            decision: "yes".into(),
            comment: String::new(),
        },
    })
    .await
    .unwrap();
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "succeeded", "{state}");
    assert_eq!(
        std::fs::read_to_string(f.workspace.join("memo.txt")).unwrap(),
        "handoff text"
    );
    assert_eq!(*runs.lock().unwrap(), [("codex".into(), "auditor".into())]);
    assert_eq!(state["activations"].as_array().unwrap().len(), 5);
    close(&host).await;
    // Accepted CLI turns remain readable without registering the profiles again.
    let host = f.open().await.unwrap();
    let usage = host
        .usage(&api::RuntimeProjectionQuery030 {
            system_start_id: run.receipt.identity.system_start_id.clone(),
            source: run.capture.source.clone(),
            snapshot_id: None,
        })
        .await
        .unwrap();
    assert_eq!(usage.totals.activations, "5");
    // The routing stub admits Codex but supplies no counters.
    assert_eq!(usage.by_harness["codex"].missing, "1");
    assert_eq!(
        usage.by_harness["claude-code"]
            .metrics
            .input_tokens
            .value
            .as_deref(),
        Some("42")
    );
    let writer = &usage.by_harness["opencode"].metrics;
    assert_eq!(writer.input_tokens.value.as_deref(), Some("17"));
    assert_eq!(writer.output_tokens.value.as_deref(), Some("5"));
    assert_eq!(
        usage.totals.metrics.cost_nano_usd.value.as_deref(),
        Some("5000000")
    );
    assert_eq!(
        usage.totals.metrics.cost_nano_usd.coverage,
        usage::UsageCoverage::Partial
    );
    for activation in state["activations"].as_array().unwrap() {
        let session = host
            .session(
                &run.receipt.identity.system_start_id,
                activation["id"].as_str().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(session.response, SessionResponseStatus::Available);
        assert_eq!(session.checkpoint, SessionCheckpointStatus::Unsupported);
        if activation["agent"] == "auditor" {
            // RoutingAdapter predates session profiles. A fresh registration
            // of Codex must not replace the missing historical evidence.
            assert_eq!(session.capabilities, None);
        } else {
            let caps = session.capabilities.unwrap();
            assert!(caps.new_instance && caps.continuity && caps.queue && caps.contained_stop);
            assert!(
                !caps.steer
                    && !caps.operator_hold
                    && !caps.restart_checkpoint
                    && !caps.change_model
            );
        }
        if activation["step"] == json!(["resume"]) {
            assert_eq!(
                session.previous_activation_id.as_deref(),
                state["activations"][1]["id"].as_str()
            );
        } else {
            assert!(session.previous_activation_id.is_none());
        }
        let accepted = host
            .read_response(
                &run.receipt.identity.system_start_id,
                activation["id"].as_str().unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        let response = host
            .read_argentic_response(
                &run.receipt.identity.system_start_id,
                activation["id"].as_str().unwrap(),
            )
            .await;
        if activation["agent"] == "auditor" {
            assert_eq!(response.unwrap_err().code, "CORRELATION");
            assert_eq!(accepted.finished_by, ArgenticFinish::Submit);
            assert!(accepted.text.is_none() && accepted.results.is_empty());
            continue;
        }
        let response = response.unwrap().unwrap();
        assert_eq!(accepted, response);
        assert_eq!(response.text.as_deref(), Some("Ready."));
        assert_eq!(
            response.results["report"].as_str(),
            r#"{"body":"verified"}"#
        );
    }
    close(&host).await;
}

#[tokio::test]
async fn cli_error_routes_do_not_silently_replace_a_shared_conversation() {
    for (kind, failure, next, prompt, expected) in [
        (
            OpenCode,
            "Continue instance Late failure",
            "shared",
            "Resume after error",
            "failed",
        ),
        (
            ClaudeCode,
            "Continue instance Late failure",
            "shared",
            "Resume after error",
            "failed",
        ),
        (
            OpenCode,
            "Continue instance Late failure",
            "new",
            "Deliberately fresh",
            "succeeded",
        ),
        // The rejected input never reaches a child. The previous session
        // must still be there, with the original private home and handle.
        (
            ClaudeCode,
            "argentic-runtime",
            "shared",
            "Continue instance",
            "succeeded",
        ),
    ] {
        let mut doc = workflow(kind);
        doc["contract"] = json!("agsdl-0.7.0");
        let steps = &mut doc["flow"]["steps"];
        steps["read"]["instance"] = json!("shared");
        steps["read"]["prompt"] = json!("Remember blue");
        steps["read"]["next"] = json!("fail");
        steps["fail"] = json!({"type":"agent","agent":"worker","instance":"shared",
            "prompt":failure,"onError":"recover","next":[]});
        steps["recover"] = json!({"type":"agent","agent":"worker","instance":next,
            "prompt":prompt,"next":[]});
        // "shared" is a name. Exercise the implicit shared selector as well.
        if kind == OpenCode {
            for step in steps.as_object_mut().unwrap().values_mut() {
                if step["instance"] == "shared" {
                    step.as_object_mut().unwrap().remove("instance");
                }
            }
        }
        let f = Fixture::new(&doc.to_string());
        let host = f
            .open()
            .await
            .unwrap()
            .with_cli(kind, peer(&f, kind))
            .unwrap();
        let run = start_cli(&host, &[kind]).await;
        let state = finish(&host, &run).await;
        assert_eq!(state["activations"].as_array().unwrap().len(), 3, "{state}");
        assert_eq!(
            state["verdict"], expected,
            "{kind:?} {failure} {next} {state}"
        );
        let answer = host
            .read_response(
                &run.receipt.identity.system_start_id,
                state["activations"][2]["id"].as_str().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(answer.is_some(), expected == "succeeded");
        close(&host).await;
    }
}

#[tokio::test]
async fn cli_backoff_requires_a_retry_for_the_admitted_session() {
    for (kind, task, verdict, delayed) in [
        (ClaudeCode, "Transient retry", "succeeded", true),
        (OpenCode, "Transient retry", "succeeded", true),
        (ClaudeCode, "Foreign retry", "failed", false),
        (OpenCode, "Foreign retry", "failed", false),
        (ClaudeCode, "Say api_retry 429", "succeeded", false),
    ] {
        let mut doc = workflow(kind);
        doc["flow"]["steps"]["read"]["prompt"] = task.into();
        let f = Fixture::new(&doc.to_string());
        let host = f
            .open()
            .await
            .unwrap()
            .with_agent_limits(retry_limits())
            .unwrap()
            .with_cli(kind, peer(&f, kind))
            .unwrap();
        let run = start_cli(&host, &[kind]).await;
        let state = finish(&host, &run).await;
        assert_eq!(state["verdict"], verdict, "{kind:?} {task}");
        let capacity = host.agent_capacity();
        let team = capacity.groups["team"];
        assert_eq!(team.active, 0);
        assert_eq!(
            team.cooldown_remaining_ms.is_some(),
            delayed,
            "{kind:?} {task}"
        );
        if let Some(ms) = team.cooldown_remaining_ms {
            assert!(ms.get() <= 60_000);
        }
        close(&host).await;
    }
}

#[tokio::test]
async fn opencode_retry_preserves_session_and_discards_abandoned_output() {
    let mut doc = workflow(OpenCode);
    doc["flow"]["steps"]["read"]["prompt"] = json!("Transient retry");
    let f = Fixture::new(&doc.to_string());
    let host = f
        .open()
        .await
        .unwrap()
        .with_cli(OpenCode, peer(&f, OpenCode))
        .unwrap();
    let run = start_cli(&host, &[OpenCode]).await;
    let state = finish(&host, &run).await;
    assert_eq!(completed(&state)["text"], "Ready.");
    assert!(!state.to_string().contains("retry detail"));
    let usage = host
        .usage(&api::RuntimeProjectionQuery030 {
            system_start_id: run.receipt.identity.system_start_id.clone(),
            source: run.capture.source.clone(),
            snapshot_id: None,
        })
        .await
        .unwrap();
    assert_eq!(usage.totals.partial, "1");
    assert_eq!(
        usage.totals.metrics.input_tokens.value.as_deref(),
        Some("17")
    );
    assert_eq!(
        usage.totals.metrics.cost_nano_usd.coverage,
        usage::UsageCoverage::Partial
    );
    close(&host).await;
}

#[tokio::test]
async fn submitted_cli_results_need_correlated_success_and_screened_output() {
    for (kind, task) in [
        (OpenCode, "Wrong session"),
        (OpenCode, "Foreign retry"),
        (ClaudeCode, "Turn limit"),
        (OpenCode, "Turn limit"),
        (ClaudeCode, "Late failure"),
        (OpenCode, "Echo credential"),
    ] {
        let mut doc = workflow(kind);
        doc["flow"]["steps"]["read"]["prompt"] = task.into();
        let f = Fixture::new(&doc.to_string());
        let host = f
            .open()
            .await
            .unwrap()
            .with_cli(kind, peer(&f, kind))
            .unwrap();
        if task == "Wrong session" {
            sqlx::query(
                "CREATE TRIGGER reject_diagnostic BEFORE INSERT ON engine_executor_failures
                 BEGIN SELECT RAISE(ABORT,'diagnostic not available'); END",
            )
            .execute(&host.pool)
            .await
            .unwrap();
        }
        let run = start_cli(&host, &[kind]).await;
        let state = finish(&host, &run).await;
        assert_eq!(state["verdict"], "failed", "{state}");
        assert!(!state.to_string().contains("argentic-runtime"));
        if task == "Wrong session" {
            let session = host
                .session(
                    &run.receipt.identity.system_start_id,
                    state["activations"][0]["id"].as_str().unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(session.failure_code.as_deref(), Some("AGENT_FAILED"));
            assert!(session.executor_failure_code.is_none());
            sqlx::query("DROP TRIGGER reject_diagnostic")
                .execute(&host.pool)
                .await
                .unwrap();
        }
        if matches!(task, "Turn limit" | "Late failure") {
            let report = host
                .usage(&api::RuntimeProjectionQuery030 {
                    system_start_id: run.receipt.identity.system_start_id.clone(),
                    source: run.capture.source.clone(),
                    snapshot_id: None,
                })
                .await
                .unwrap();
            assert_eq!(report.totals.partial, "1");
            let tokens = report.totals.metrics.input_tokens;
            assert_eq!(
                tokens.value.as_deref(),
                Some(if kind == ClaudeCode { "14" } else { "17" })
            );
            assert_eq!(tokens.coverage, usage::UsageCoverage::Partial);
        }
        let response = host
            .read_argentic_response(
                &run.receipt.identity.system_start_id,
                state["activations"][0]["id"].as_str().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response, None);
        assert!(!decisions(&host)
            .await
            .iter()
            .any(|receipt| receipt.contains("verified")));
        close(&host).await;
        if task == "Late failure" {
            // Stderr and the CLI processes are gone. Only a fixed category
            // should survive, separately from the work's terminal outcome.
            let reopened = f.open().await.unwrap();
            let system = &run.receipt.identity.system_start_id;
            let activation = state["activations"][0]["id"].as_str().unwrap();
            let session = reopened.session(system, activation).await.unwrap();
            assert_eq!(session.failure_code.as_deref(), Some("AGENT_FAILED"));
            assert_eq!(
                session.executor_failure_code.as_deref(),
                Some("CLI_HARNESS_FAILED")
            );
            let changes: Vec<String> = sqlx::query_scalar(
                "SELECT activation_id FROM engine_run_changes WHERE system_id=? AND kind='diagnostic'",
            )
            .bind(system)
            .fetch_all(&reopened.pool)
            .await
            .unwrap();
            assert_eq!(changes, [activation]);
            sqlx::query("UPDATE engine_executor_failures SET code='SYNTHETIC_PRIVATE'")
                .execute(&reopened.pool)
                .await
                .unwrap();
            let unknown = reopened.session(system, activation).await.unwrap();
            assert!(unknown.executor_failure_code.is_none());
            assert_eq!(unknown.failure_code, session.failure_code);
            close(&reopened).await;
        }
    }
}

#[tokio::test]
async fn stopping_a_cli_agent_joins_the_process_and_retires_its_tool_server() {
    for kind in [ClaudeCode, OpenCode] {
        stop_cli_agent(kind).await;
    }
}

async fn stop_cli_agent(kind: CliHarness030) {
    let mut doc = workflow(kind);
    doc["flow"]["steps"]["read"]["prompt"] = json!("Wait here");
    let f = Fixture::new(&doc.to_string());
    let config = peer(&f, kind);
    let ready = config.executable.as_ref().unwrap().with_extension("ready");
    let host = f.open().await.unwrap().with_cli(kind, config).unwrap();
    let run = start_cli(&host, &[kind]).await;
    until(async || {
        std::fs::read(&ready)
            .ok()
            .is_some_and(|s| serde_json::from_slice::<Value>(&s).is_ok())
    })
    .await;
    let (pid, home, url): (u32, PathBuf, String) =
        serde_json::from_slice(&std::fs::read(&ready).unwrap()).unwrap();
    host.stop(EngineStopRequest {
        request_id: "stop".into(),
        system_start_id: run.receipt.identity.system_start_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "cancelled", "{state}");
    let report = host
        .usage(&api::RuntimeProjectionQuery030 {
            system_start_id: run.receipt.identity.system_start_id.clone(),
            source: run.capture.source.clone(),
            snapshot_id: None,
        })
        .await
        .unwrap();
    assert_eq!(report.totals.partial, "1");
    let m = &report.totals.metrics;
    assert!(m.elapsed_ms.value.is_some());
    if kind == OpenCode {
        assert_eq!(m.input_tokens.value.as_deref(), Some("14"));
        assert_eq!(m.output_tokens.value.as_deref(), Some("9"));
        assert_eq!(m.input_tokens.coverage, usage::UsageCoverage::Partial);
    } else {
        assert_eq!(m.input_tokens.coverage, usage::UsageCoverage::Unknown);
    }
    assert!(!std::process::Command::new("/bin/kill")
        .arg("-0")
        .arg(pid.to_string())
        .output()
        .unwrap()
        .status
        .success());
    assert!(!home.exists());
    assert!(tokio::net::TcpStream::connect((
        "127.0.0.1",
        url::Url::parse(&url).unwrap().port().unwrap()
    ))
    .await
    .is_err());
    close(&host).await;
}

#[cfg(any(
    all(target_os = "macos", target_arch = "aarch64"),
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    )
))]
#[tokio::test]
async fn cli_shell_publication_invalidates_an_earlier_file_read() {
    #[cfg(target_os = "linux")]
    if argentic_harness::tools::shell_preflight().is_err() {
        assert_ne!(std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(), Ok("1"));
        return;
    }
    let mut doc = workflow(OpenCode);
    doc["agents"]["worker"]["permissions"] = json!("workspace");
    doc["flow"]["steps"]["read"]["prompt"] = json!("Run command");
    let f = Fixture::new(&doc.to_string());
    std::fs::write(f.workspace.join("shell.txt"), "before").unwrap();
    let host = f
        .open()
        .await
        .unwrap()
        .with_cli(OpenCode, peer(&f, OpenCode))
        .unwrap();
    let run = start_cli(&host, &[OpenCode]).await;
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "succeeded", "{state}");
    assert_eq!(
        std::fs::read_to_string(f.workspace.join("shell.txt")).unwrap(),
        "checked"
    );
    close(&host).await;
}

#[tokio::test]
async fn cli_mcp_exposes_only_permitted_tools_and_keeps_server_credentials_in_the_host() {
    use crate::test_context::mcp::{Peer, REQUIREMENTS};
    let upstream = Peer::start().await;
    let mut doc = workflow(OpenCode);
    doc["projectFormat"] = json!("agsdl-project-1");
    doc["mcpServers"] = upstream.servers();
    doc["secrets"] = json!({"file":"requirements.json"});
    doc["agents"]["worker"]["mcpServers"] = json!(["first"]);
    doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only","rules":[
        {"action":"mcp","match":"first/*","effect":"allow"},
        {"action":"mcp","match":"first/approve","effect":"ask"},
        {"action":"mcp","match":"first/echo","effect":"deny"}
    ]});
    doc["flow"]["steps"]["read"]["prompt"] = json!("Use equipment");
    let mut f = Fixture::new("");
    f.source = f.workspace.with_file_name("project");
    std::fs::create_dir(&f.source).unwrap();
    std::fs::write(f.source.join("agsdl.json"), doc.to_string()).unwrap();
    std::fs::write(f.source.join("requirements.json"), REQUIREMENTS).unwrap();
    let mut host = f
        .open()
        .await
        .unwrap()
        .with_cli(OpenCode, peer(&f, OpenCode))
        .unwrap();
    host.context = upstream.configure(host.context);
    let run = start_cli(&host, &[OpenCode]).await;
    completed(&finish(&host, &run).await);
    assert_eq!(upstream.calls(), [("first".into(), "check".into())]);
    close(&host).await;
}

#[tokio::test]
async fn a_missing_submission_is_corrected_in_the_same_cli_session() {
    let mut doc = workflow(OpenCode);
    doc["agents"]["worker"]["maxCorrections"] = json!(1);
    doc["flow"]["steps"]["read"]["prompt"] = json!("Omit submission");
    let f = Fixture::new(&doc.to_string());
    let host = f
        .open()
        .await
        .unwrap()
        .with_cli(OpenCode, peer(&f, OpenCode))
        .unwrap();
    let run = start_cli(&host, &[OpenCode]).await;
    let state = finish(&host, &run).await;
    assert_eq!(completed(&state)["text"], "Incomplete.\nReady.");
    let usage = host
        .usage(&api::RuntimeProjectionQuery030 {
            system_start_id: run.receipt.identity.system_start_id.clone(),
            source: run.capture.source.clone(),
            snapshot_id: None,
        })
        .await
        .unwrap();
    assert_eq!(usage.totals.activations, "1");
    assert_eq!(
        usage.totals.metrics.input_tokens.value.as_deref(),
        Some("34")
    );
    assert_eq!(
        usage.totals.metrics.cost_nano_usd.value.as_deref(),
        Some("4000000")
    );
    assert_eq!(
        usage.totals.metrics.cost_nano_usd.coverage,
        usage::UsageCoverage::Complete
    );
    let reply = host
        .read_argentic_response(
            &run.receipt.identity.system_start_id,
            state["activations"][0]["id"].as_str().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.text.as_deref(), Some("Ready."));
    assert_eq!(reply.finished_by, ArgenticFinish::Submit);
    close(&host).await;
}

#[tokio::test]
async fn binary_replacement_after_start_is_refused_before_cli_launch() {
    let mut doc = workflow(ClaudeCode);
    doc["flow"]["entry"] = json!("review");
    doc["flow"]["steps"]["review"] = json!({"type":"approval","title":"Proceed?","timeoutMs":60000,"next":{"yes":"read","no":[]}});
    let f = Fixture::new(&doc.to_string());
    let config = peer(&f, ClaudeCode);
    let path = config.executable.clone().unwrap();
    let host = f
        .open()
        .await
        .unwrap()
        .with_cli(ClaudeCode, config)
        .unwrap();
    let run = start_cli(&host, &[ClaudeCode]).await;
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    let request = pending_ask(&host, &scope).await;
    std::fs::write(&path,"#!/usr/bin/python3 -I\nfrom pathlib import Path\nPath(__file__).with_suffix('.launched').touch()\n").unwrap();
    host.submit_person(HumanSubmission {
        answer_id: Some("proceed".into()),
        scope,
        request_id: request.id,
        expected_revision: request.revision,
        answer: api::HumanAnswer030::Approval {
            choice: "yes".into(),
            comment: String::new(),
        },
    })
    .await
    .unwrap();
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "failed", "{state}");
    assert!(!path.with_extension("launched").exists());
    close(&host).await;
}
