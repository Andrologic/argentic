//! Full dispatch, native admission, Codex adapter and production controller.
//! Only the observed installation and JSON-RPC peer are synthetic.
use super::*;
use crate::persistence::Result as HostResult;
use crate::{
    agsdl_host_action_approval030::CommandApprovals030,
    agsdl_host_codex030::{protocol_tests::SERVER, CodexExecutor030},
};
use futures::future::BoxFuture;
use std::{os::unix::fs::PermissionsExt, path::Path};

fn envelope(submission: Value) -> Value {
    json!({"text":"Completed work", "submissionJson":submission.to_string()})
}

async fn approve_fixture_workspace(f: &Fixture) {
    f.policy.workspace().await;
}

fn requests(trace: &Path, method: &str) -> Vec<Value> {
    std::fs::read_to_string(trace)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|request| request["method"] == method)
        .map(|request| request["params"].clone())
        .collect()
}

#[tokio::test]
async fn codex_only_delays_matching_admissions_for_a_correlated_retry() {
    for mode in ["current", "foreign", "terminal"] {
        let doc = json!({"contract":"agsdl-0.3.0","id":"retry","agents":{
            "worker":{"harness":"codex","permissions":"read-only"}},
            "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}});
        let mut f = Fixture::with_document(doc).await;
        f.config = f
            .config
            .with_agent_limits(
                serde_json::from_value(json!({"groups":{
                    "team":{"limit":1,"harnesses":["codex"],"retryCooldownMs":60000}
                }}))
                .unwrap(),
            )
            .unwrap();
        let temp = tempfile::tempdir().unwrap();
        let trace = temp.path().join("trace.jsonl");
        let mut result = envelope(json!({"results":{}}));
        result["_retry"] = json!(mode);
        std::fs::write(
            trace.with_extension("jsonl.script"),
            serde_json::to_vec(&vec![result]).unwrap(),
        )
        .unwrap();
        let view = run(&f, Arc::new(executor(&f, &trace, None))).await;
        assert_eq!(
            view.state.verdict.as_deref(),
            Some(if mode == "foreign" {
                "failed"
            } else {
                "succeeded"
            })
        );
        let group = f.config.agent_capacity().groups["team"];
        assert_eq!(group.active, 0);
        assert_eq!(group.cooldown_remaining_ms.is_some(), mode == "current");
    }
}

#[tokio::test]
async fn automatic_plan_uses_the_native_event_for_each_admitted_work() {
    for native_plan in ["current", "missing", "foreign"] {
        let document = json!({"contract":"agsdl-0.3.0","id":"automatic-plan","agents":{
            "worker":{"harness":"codex","permissions":"read-only","planFirst":"auto"}},
            "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}});
        let f = Fixture::with_document(document).await;
        let temp = tempfile::tempdir().unwrap();
        let trace = temp.path().join("trace.jsonl");
        let mut result = envelope(json!({"results":{}}));
        if native_plan != "missing" {
            result["_plan"] = json!(native_plan);
        }
        std::fs::write(
            trace.with_extension("jsonl.script"),
            serde_json::to_vec(&vec![result]).unwrap(),
        )
        .unwrap();
        let executor = executor(&f, &trace, None);
        let view = run(&f, Arc::new(executor)).await;
        assert_eq!(
            view.state.verdict.as_deref(),
            Some(if native_plan == "current" {
                "succeeded"
            } else {
                "failed"
            })
        );
        let state: String =
            sqlx::query_scalar("SELECT state_json FROM engine_flow030_work_state LIMIT 1")
                .fetch_one(&f.pool)
                .await
                .unwrap();
        let state: Value = serde_json::from_str(&state).unwrap();
        let accepted = state["events"].as_array().unwrap().iter().any(|entry| {
            let receipt: Value =
                serde_json::from_str(entry["receiptJson"].as_str().unwrap()).unwrap();
            receipt["decision"]["kind"] == "planAccepted"
        });
        assert_eq!(accepted, native_plan == "current");
        assert_eq!(requests(&trace, "turn/start").len(), 1);
    }
}

struct ActionAnswer {
    yes: bool,
    fail: bool,
    calls: Arc<std::sync::atomic::AtomicUsize>,
    identity: crate::persistence::flow030::FlowIdentity030,
}
impl CommandApprovals030 for ActionAnswer {
    fn answer<'a>(
        &'a self,
        attempt: &'a crate::agsdl_host_flow030::FlowWorkAttempt030,
        _: Value,
        _: &'a CancellationToken,
        respond: crate::agsdl_host_action_approval030::Respond030<'a>,
    ) -> BoxFuture<'a, HostResult<()>> {
        Box::pin(async move {
            assert_eq!(attempt.identity(), &self.identity);
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail {
                return Err(sqlx::Error::RowNotFound.into());
            }
            respond(self.yes).await
        })
    }
}

#[tokio::test]
async fn admitted_write_ask_reaches_native_response_without_bypassing_the_host_ceiling() {
    for mode in ["yes", "no", "host-denied", "ask-failure"] {
        let document = json!({"contract":"agsdl-0.3.0","id":"action-approval","agents":{"worker":{"harness":"codex","permissions":{"preset":"workspace","reviewer":"person","rules":[{"action":"write","effect":"ask"}]}}},"flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}});
        let f = Fixture::with_document(document).await;
        if mode != "host-denied" {
            f.policy.workspace().await;
        }
        let temp = tempfile::tempdir().unwrap();
        let trace = temp.path().join("trace.jsonl");
        let root = f._temp.path().canonicalize().unwrap().join("workspace");
        let file = root.join("sentinel");
        std::fs::write(&file, "before").unwrap();
        let mut result = envelope(json!({"results":{}}));
        result["_approval"] = json!({"method":"item/commandExecution/requestApproval","id":"native-approval","params":{"threadId":"filled-by-peer","turnId":"filled-by-peer","kind":"command","environmentId":"local","itemId":"command","command":"synthetic command","cwd":root,"additionalPermissions":{"network":null,"fileSystem":{"read":null,"write":[file],"entries":[{"path":{"type":"path","path":file},"access":"write"}]}}}});
        std::fs::write(
            trace.with_extension("jsonl.script"),
            serde_json::to_vec(&vec![result]).unwrap(),
        )
        .unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let e = executor(&f, &trace, None).with_approvals(Arc::new(ActionAnswer {
            yes: mode == "yes",
            fail: mode == "ask-failure",
            calls: calls.clone(),
            identity: f.identity.clone(),
        }));
        let view = run(&f, Arc::new(e)).await;
        assert_eq!(
            view.state.verdict.as_deref(),
            Some(if mode == "ask-failure" {
                "failed"
            } else {
                "succeeded"
            })
        );
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            if mode == "yes" { "after" } else { "before" }
        );
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            usize::from(mode != "host-denied")
        );
        let response: Option<Value> = std::fs::read_to_string(&trace)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .find(|v| v["id"] == "native-approval");
        if mode == "ask-failure" {
            assert!(
                response.is_none(),
                "failed ask must not send a fabricated answer"
            );
            assert!(view
                .state
                .activations
                .iter()
                .all(|activation| !activation.physical));
            continue;
        }
        let response = response.unwrap();
        assert_eq!(
            response["result"]["decision"],
            if mode == "yes" { "accept" } else { "decline" }
        );
    }
}

#[tokio::test]
async fn codex_run_end_releases_references_after_failure_and_stop() {
    for stop in [false, true] {
        let document = json!({"contract":"agsdl-0.3.0","id":"run-end","agents":{
            "worker":{"harness":"codex","permissions":"read-only","maxCorrections":0}},
            "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}});
        let f = Fixture::with_document(document).await;
        let trace_root = tempfile::tempdir().unwrap();
        let trace = trace_root.path().join("requests.jsonl");
        let script = vec![if stop {
            Value::Null
        } else {
            envelope(json!({"instructions":"UNAUTHORIZED"}))
        }];
        std::fs::write(
            trace.with_extension("jsonl.script"),
            serde_json::to_vec(&script).unwrap(),
        )
        .unwrap();
        let executor = executor(&f, &trace, None);
        let references = executor.test_thread_references();
        let stopper = async {
            if stop {
                tokio::time::timeout(std::time::Duration::from_secs(15), async {
                    while requests(&trace, "turn/start").is_empty() {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("Codex work did not start");
                stop_fixture(&f, "stop-codex-continuity").await;
            }
        };
        let (view, ()) = tokio::join!(run(&f, Arc::new(executor)), stopper);
        assert_eq!(
            view.state.verdict.as_deref(),
            Some(if stop { "cancelled" } else { "failed" })
        );
        assert!(references.upgrade().is_none());
        if stop {
            assert_eq!(requests(&trace, "turn/interrupt").len(), 1);
        }
    }
}

fn executor(f: &Fixture, trace: &Path, previous: Option<&CodexExecutor030>) -> CodexExecutor030 {
    executor_access(f, trace, previous, true)
}

#[tokio::test]
async fn private_codex_rejects_a_changed_profile_before_spawn() {
    let document = json!({"contract":"agsdl-0.3.0","id":"profile-change","agents":{
        "worker":{"harness":"codex","permissions":"read-only"}},
        "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}});
    let f = Fixture::with_document(document).await;
    let trace = f._temp.path().join("requests.jsonl");
    std::fs::write(
        trace.with_extension("jsonl.script"),
        serde_json::to_vec(&[envelope(json!({}))]).unwrap(),
    )
    .unwrap();
    let mut executor = executor(&f, &trace, None);
    executor.test_profile.as_mut().unwrap().digest = "changed-package".into();
    let view = run(&f, Arc::new(executor)).await;
    assert_eq!(view.state.verdict.as_deref(), Some("failed"));
    assert!(!trace.exists(), "the changed package was launched");
}

fn executor_access(
    f: &Fixture,
    trace: &Path,
    previous: Option<&CodexExecutor030>,
    read_only: bool,
) -> CodexExecutor030 {
    let root = f._temp.path().canonicalize().unwrap();
    let profile = crate::agsdl_host_codex::profile::Profile {
        mcp: None,
        runtime: None,
        executable: root.join("fake-codex"),
        directory: root.join("profile"),
        home: root.join("profile/home"),
        bootstrap: root.join("bootstrap"),
        digest: "synthetic-profile".into(),
    };
    std::fs::create_dir_all(&profile.bootstrap).unwrap();
    let settings = profile
        .settings(&root.join("workspace"), read_only)
        .unwrap();
    // Reuse the existing protocol peer, including config/layer verification.
    let script = format!(
        "#!/usr/bin/env python3\nimport sys\nnative_flags=sys.argv[1:]\nsys.argv=['fake', {}, {}, 'continuity', {}]\n{SERVER}",
        serde_json::to_string(&settings.to_string()).unwrap(),
        serde_json::to_string(&profile.bootstrap).unwrap(),
        serde_json::to_string(trace).unwrap(),
    );
    std::fs::write(&profile.executable, script).unwrap();
    std::fs::set_permissions(&profile.executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut executor = previous
        .cloned()
        .unwrap_or_else(|| CodexExecutor030::new(f.config.clone()));
    executor.test_profile = Some(profile);
    executor
}

#[tokio::test]
#[cfg_attr(
    not(all(target_os = "macos", target_arch = "aarch64")),
    ignore = "Confined completion checks require macOS ARM64 Seatbelt"
)]
async fn completion_check_runs_before_acceptance_and_corrects_on_the_same_thread() {
    let document = json!({"contract":"agsdl-0.3.0","id":"check-corrections","agents":{
        "worker":{"harness":"codex","permissions":"workspace","maxCorrections":1,
            "completionCheck":{"command":"if test -f check-marker; then printf check-passed; else printf first-failure >&2; : > check-marker; exit 7; fi","maxFailures":1}}},
        "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker","next":{"done":[]}}}}});
    let f = Fixture::with_document(document).await;
    approve_fixture_workspace(&f).await;
    let trace = f._temp.path().join("checks.jsonl");
    std::fs::write(
        trace.with_extension("jsonl.script"),
        serde_json::to_vec(&vec![
            envelope(json!({"results":{}})),
            envelope(json!({"results":{},"choice":"done"})),
            envelope(json!({"results":{},"choice":"done"})),
        ])
        .unwrap(),
    )
    .unwrap();
    let executor = executor_access(&f, &trace, None, false);
    let view = run(&f, Arc::new(executor)).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    let turns = requests(&trace, "turn/start");
    assert_eq!(turns.len(), 3);
    assert!(turns
        .iter()
        .all(|turn| turn["threadId"] == turns[0]["threadId"]));
    assert!(turns[2]["input"][0]["text"]
        .as_str()
        .unwrap()
        .contains("first-failure"));
    let checks: Vec<String> =
        sqlx::query_scalar("SELECT status FROM engine_flow030_work_checks ORDER BY rowid")
            .fetch_all(&f.pool)
            .await
            .unwrap();
    assert_eq!(checks, vec!["ended", "ended"]);
    let journal: String =
        sqlx::query_scalar("SELECT state_json FROM engine_flow030_work_state LIMIT 1")
            .fetch_one(&f.pool)
            .await
            .unwrap();
    assert!(journal.contains("check-passed"));
    assert!(journal.contains("first-failure"));
}

#[tokio::test]
#[cfg_attr(
    not(all(target_os = "macos", target_arch = "aarch64")),
    ignore = "Confined completion checks require macOS ARM64 Seatbelt"
)]
async fn completion_check_failure_budget_and_exempt_choice_are_independent() {
    for exempt in [false, true] {
        let document = json!({"contract":"agsdl-0.3.0","id":"check-budget","agents":{
            "worker":{"harness":"codex","permissions":"workspace","maxCorrections":0,
                "completionCheck":{"command":"printf failure >&2; exit 9","choices":["done"],"maxFailures":0}}},
            "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker","next":{"done":[],"blocked":[]}}}}});
        let f = Fixture::with_document(document).await;
        approve_fixture_workspace(&f).await;
        let trace = f._temp.path().join("checks.jsonl");
        std::fs::write(
            trace.with_extension("jsonl.script"),
            serde_json::to_vec(&vec![envelope(
                json!({"results":{},"choice":if exempt {"blocked"} else {"done"}}),
            )])
            .unwrap(),
        )
        .unwrap();
        let view = run(&f, Arc::new(executor_access(&f, &trace, None, false))).await;
        assert_eq!(
            view.state.verdict.as_deref(),
            Some(if exempt { "succeeded" } else { "failed" })
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_work_checks")
            .fetch_one(&f.pool)
            .await
            .unwrap();
        assert_eq!(count, if exempt { 0 } else { 1 });
        if !exempt {
            assert!(serde_json::to_string(&view.state)
                .unwrap()
                .contains("CHECK_FAILED"));
        }
        assert_eq!(requests(&trace, "turn/start").len(), 1);
    }
}

async fn run(
    f: &Fixture,
    executor: Arc<CodexExecutor030>,
) -> crate::persistence::flow_store030::FlowView030 {
    run_with_clock(f, executor, None).await
}

async fn run_with_clock(
    f: &Fixture,
    executor: Arc<dyn AgentExecutor030>,
    clock: Option<Arc<dyn RuntimeClock030>>,
) -> crate::persistence::flow_store030::FlowView030 {
    let capture = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
        .await
        .unwrap()
        .capture;
    assert!(crate::agsdl_host_qualification030::product_slice030(
        &capture.authored_source,
        Some(&capture.compiled_plan_json),
    )
    .is_none());
    let tasks = crate::tasks::StreamTasks::default();
    let executors: Executors030 = Executors030 {
        agents: std::collections::BTreeMap::from([(
            "codex".into(),
            executor as Arc<dyn AgentExecutor030>,
        )]),
        calls: None,
        humans: None,
        clock,
    };
    let (_wake, receiver) = watch::channel(0);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        supervise_with_emitter030(
            None,
            &f.host,
            &f.pool,
            &f.config.clone(),
            &tasks,
            &f.owner,
            &executors,
            receiver,
            &CancellationToken::new(),
            f.emitter(&tasks),
        ),
    )
    .await;

    result.expect("Codex supervisor timed out").unwrap();
    let view = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
        .await
        .unwrap()
        .flow;
    assert!(view.state.activations.iter().all(|work| !work.physical));
    view
}

struct CheckClock {
    host: Arc<HostState>,
    pool: sqlx::SqlitePool,
    identity: FlowIdentity030,
}

#[tokio::test]
async fn accepted_040_result_survives_deadline_during_physical_cleanup() {
    accepted_result_survives_deadline_during_physical_cleanup(argentic_core::AGSDL_040).await;
}

#[tokio::test]
async fn accepted_050_result_survives_deadline_during_physical_cleanup() {
    accepted_result_survives_deadline_during_physical_cleanup(argentic_core::AGSDL_050).await;
}

async fn accepted_result_survives_deadline_during_physical_cleanup(contract: &str) {
    struct PendingCleanup {
        host: Arc<HostState>,
        committed: tokio::sync::mpsc::Sender<Arc<flow::CommitTestHook030>>,
        accepted: Arc<Notify>,
        finish: Arc<Notify>,
    }
    impl AgentExecutor030 for PendingCleanup {
        fn prepare(
            &self,
            work: PreparedEffectiveAgentWork030,
        ) -> HostResult<AttestedWorkPolicy030> {
            AttestedWorkPolicy030::from_codex(work)
        }

        fn run(
            &self,
            work: AgentWork030,
            events: WorkEventSink030,
            cancel: CancellationToken,
        ) -> BoxFuture<'static, HostResult<()>> {
            let host = self.host.clone();
            let committed = self.committed.clone();
            let accepted = self.accepted.clone();
            let finish = self.finish.clone();
            Box::pin(async move {
                let hook = host.flow030().install_work_commit_hook(
                    work.attempt.identity(),
                    &format!("work:{}:event-0", work.attempt.provider_attempt_id()),
                );
                committed.send(hook).await.unwrap();
                let decision = events
                    .emit(json!({"kind":"submit","callId":"submit","argumentsJson":"{\"results\":{}}"}), &cancel)
                    .await?;
                assert_eq!(
                    serde_json::from_str::<Value>(&decision.receipt_json)?["decision"]["kind"],
                    "accepted"
                );
                let parent = format!(
                    "flow030:{}:{}",
                    work.attempt.identity().system_start_id,
                    work.attempt.start_effect_id()
                );
                work.tasks
                    .attach_cleanup030(
                        &parent,
                        tokio::spawn(async move {
                            finish.notified().await;
                            Ok(())
                        }),
                    )
                    .unwrap();
                accepted.notify_one();
                Ok(())
            })
        }
    }

    let f = Fixture::with_document(json!({
        "contract": contract, "id":"clock-after-result",
        "agents":{"worker":{"harness":"codex","permissions":"read-only"}},
        "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker","timeoutMs":1}}}
    }))
    .await;
    let clock = f.host.flow030().humans.virtual_clock().await.unwrap();
    let (committed, mut commit_hooks) = tokio::sync::mpsc::channel(1);
    let accepted = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let tasks = StreamTasks::default();
    let runtime_clock = Arc::new(CheckClock {
        host: f.host.clone(),
        pool: f.pool.clone(),
        identity: f.identity.clone(),
    });
    let executors = Executors030 {
        agents: std::collections::BTreeMap::from([(
            "codex".into(),
            Arc::new(PendingCleanup {
                host: f.host.clone(),
                committed,
                accepted: accepted.clone(),
                finish: finish.clone(),
            }) as Arc<dyn AgentExecutor030>,
        )]),
        humans: None,
        calls: None,
        clock: Some(runtime_clock.clone()),
    };
    let (_wake, receiver) = watch::channel(0);
    let cancel = CancellationToken::new();
    let run = supervise_with_emitter030(
        None,
        &f.host,
        &f.pool,
        &f.config,
        &tasks,
        &f.owner,
        &executors,
        receiver,
        &cancel,
        f.emitter(&tasks),
    );
    let expire_after_result = async {
        let hook = commit_hooks.recv().await.unwrap();
        hook.reached().await;
        let retirement: String = query_scalar(
            "SELECT ticket_json ->> '$.eventJson' FROM engine_flow030_clock_events WHERE output_json IS NULL",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        let retirement: Value = serde_json::from_str(&retirement).unwrap();
        assert_eq!(retirement["event"]["kind"], "retire");
        assert_eq!(retirement["nowMs"], "0");
        clock.advance_to(1).unwrap();
        hook.release();
        accepted.notified().await;
        let broker = f
            .host
            .flow030()
            .humans
            .broker(&f.host, &f.pool, &f.identity)
            .await
            .unwrap();
        let clock_events = || async {
            query_scalar::<_, i64>("SELECT count(*) FROM engine_flow030_clock_events")
                .fetch_one(&f.pool)
                .await
                .unwrap()
        };
        let count = clock_events().await;
        for time in [1, 2, 10] {
            clock.advance_to(time).unwrap();
            runtime_clock.tick().await.unwrap();
            assert_eq!(broker.next_wake_ms().await.unwrap(), None);
            assert_eq!(clock_events().await, count);
            assert!(broker.timeout_controls().await.unwrap().is_empty());
        }
        let elapsed: String = query_scalar(
            "SELECT snapshot_json ->> '$.elapsedMachineMs' FROM engine_flow030_clock_works WHERE retired=1",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert_eq!(elapsed, "0");
        finish.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(run, expire_after_result)
    })
    .await
    .unwrap();
    result.unwrap();
    let view = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
        .await
        .unwrap();
    assert_eq!(view.flow.state.verdict.as_deref(), Some("succeeded"));
}

impl RuntimeClock030 for CheckClock {
    fn tracks_humans(&self) -> bool {
        true
    }
    fn tick(&self) -> BoxFuture<'_, HostResult<()>> {
        Box::pin(async move {
            let broker = self
                .host
                .flow030()
                .humans
                .broker(&self.host, &self.pool, &self.identity)
                .await?;
            let _operation = broker.operation.lock().await;
            broker.pump(&self.host, &CancellationToken::new()).await?;
            if broker.next_wake_ms().await? == Some(0) {
                broker.tick(&self.host).await?;
                broker.pump(&self.host, &CancellationToken::new()).await?;
            }
            Ok(())
        })
    }
    fn next_wake(&self) -> BoxFuture<'_, HostResult<Option<std::time::Duration>>> {
        Box::pin(async move {
            let broker = self
                .host
                .flow030()
                .humans
                .broker(&self.host, &self.pool, &self.identity)
                .await?;
            Ok(broker
                .next_wake_ms()
                .await?
                .map(std::time::Duration::from_millis))
        })
    }
}

#[tokio::test]
#[cfg_attr(
    not(all(target_os = "macos", target_arch = "aarch64")),
    ignore = "Confined completion checks require macOS ARM64 Seatbelt"
)]
async fn completion_check_stop_and_machine_deadline_join_the_actual_command() {
    for timeout in [false, true] {
        let document = json!({"contract":"agsdl-0.3.0","id":"check-cancel","agents":{"worker":{"harness":"codex","permissions":"workspace",
            "completionCheck":{"command":"sleep 30 & printf '%s' \"$!\" > check-child; wait","maxFailures":0}}},
            "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker","timeoutMs":if timeout {1500} else {10000}}}}});
        let f = Fixture::with_document(document).await;
        approve_fixture_workspace(&f).await;
        let trace = f._temp.path().join("checks.jsonl");
        std::fs::write(
            trace.with_extension("jsonl.script"),
            serde_json::to_vec(&vec![envelope(json!({"results":{}}))]).unwrap(),
        )
        .unwrap();
        let executor = executor_access(&f, &trace, None, false);
        let pidfile = f._temp.path().join("workspace/check-child");
        // This case proves physical cancellation of an already running check.
        // Advance the existing test clock only once that resource actually exists.
        let deadline_clock = if timeout {
            Some(f.host.flow030().humans.virtual_clock().await.unwrap())
        } else {
            None
        };
        let stop = async {
            while !pidfile.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            if let Some(clock) = &deadline_clock {
                clock.advance_to(1500).unwrap();
                f.host
                    .flow030()
                    .supervisors
                    .wake(&f.identity.system_start_id);
            } else {
                stop_fixture(&f, "stop-active-check").await;
            }
        };
        let clock = timeout.then(|| {
            Arc::new(CheckClock {
                host: f.host.clone(),
                pool: f.pool.clone(),
                identity: f.identity.clone(),
            }) as Arc<dyn RuntimeClock030>
        });
        let (view, ()) = tokio::time::timeout(std::time::Duration::from_secs(12), async {
            tokio::join!(run_with_clock(&f, Arc::new(executor), clock), stop)
        })
        .await
        .expect("Stop or machine deadline blocked on the active check");
        assert_eq!(
            view.state.verdict.as_deref(),
            Some(if timeout { "failed" } else { "cancelled" })
        );
        let pid: i32 = std::fs::read_to_string(pidfile)
            .unwrap_or_else(|error| {
                panic!(
                    "the real check never started; timeout={timeout}; error={error}; state={:?}",
                    view.state
                )
            })
            .parse()
            .unwrap();
        assert_ne!(
            // SAFETY: Signal zero checks the fixture PID without delivering a signal.
            unsafe { libc::kill(pid, 0) },
            0,
            "check descendant survived physical completion"
        );
        if timeout {
            assert!(serde_json::to_string(&view.state)
                .unwrap()
                .contains("TIMEOUT"));
        }
        assert!(view
            .state
            .activations
            .iter()
            .all(|activation| !activation.physical));
    }
}

fn assert_policy(params: &Value) {
    assert_eq!(params["approvalPolicy"], "never");
    assert_eq!(params["permissions"], "macro-agsdl");
}

#[tokio::test]
async fn codex_shared_named_new_and_runs_use_the_reducer_instances() {
    let document = json!({"contract":"agsdl-0.3.0","id":"continuity", "agents":{
        "worker":{"harness":"codex","permissions":"read-only","instructions":"PERMANENT_WORKER", "resources":{"note":{"value":"UNTRUSTED_WORKER_DATA"}}},
        "other":{"harness":"codex","permissions":"read-only","instructions":"PERMANENT_OTHER"}
    },"flow":{"entry":"shared","steps":{
        "shared":{"type":"agent","agent":"worker","prompt":"FIRST_MISSION","next":{"first":"a1"}},
        "a1":{"type":"agent","agent":"worker","instance":"alpha","prompt":"ALPHA_ONE","next":"b"},
        "b":{"type":"agent","agent":"worker","instance":"beta","prompt":"BETA","next":"a2"},
        "a2":{"type":"agent","agent":"worker","instance":"alpha","prompt":"ALPHA_TWO","next":"other"},
        "other":{"type":"agent","agent":"other","instance":"alpha","prompt":"OTHER_ALPHA","next":"new1"},
        "new1":{"type":"agent","agent":"worker","instance":"new","prompt":"NEW_ONE","next":"new2"},
        "new2":{"type":"agent","agent":"worker","instance":"new","prompt":"NEW_TWO","next":"sharedEnd"},
        "sharedEnd":{"type":"agent","agent":"worker","next":{"last":[]}}
    }}});
    let f = Fixture::with_document_in_run(document.clone(), "run-one").await;
    let trace_root = tempfile::tempdir().unwrap();
    let trace = trace_root.path().join("requests.jsonl");
    let mut script = vec![
        envelope(json!({"choice":"first"})),
        envelope(json!({})),
        envelope(json!({})),
        envelope(json!({})),
        envelope(json!({})),
        envelope(json!({})),
        envelope(json!({})),
        envelope(json!({"choice":"last"})),
        envelope(json!({})),
    ];
    script[0]["_usage"] =
        json!({"inputTokens":9,"outputTokens":3,"cachedInputTokens":1,"reasoningOutputTokens":1});
    script[7]["_usage"] =
        json!({"inputTokens":22,"outputTokens":8,"cachedInputTokens":3,"reasoningOutputTokens":1});
    std::fs::write(
        trace.with_extension("jsonl.script"),
        serde_json::to_vec(&script).unwrap(),
    )
    .unwrap();
    let first = executor(&f, &trace, None);
    let references = first.test_thread_references();
    let view = run(&f, Arc::new(first.clone())).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    let starts = requests(&trace, "thread/start");
    let resumes = requests(&trace, "thread/resume");
    let updates = requests(&trace, "thread/inject_items");
    let turns = requests(&trace, "turn/start");
    assert_eq!((starts.len(), resumes.len(), turns.len()), (6, 2, 8));
    let input: Vec<i64> = sqlx::query_scalar(
        "SELECT entry_json ->> '$.usage.inputTokens' FROM engine_argentic_usage
         WHERE entry_json ->> '$.usage.inputTokens' IS NOT NULL ORDER BY rowid",
    )
    .fetch_all(&f.pool)
    .await
    .unwrap();
    assert_eq!(
        input,
        [9, 13],
        "charge only new tokens in a resumed Codex thread"
    );
    assert_eq!(updates.len(), 2);
    assert_eq!(updates[1]["threadId"], turns[0]["threadId"]);
    let current = updates[1]["items"][0]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(current.contains("\"choices\":[\"last\"]"));
    assert!(!current.contains("\"first\""));
    let threads: Vec<_> = turns.iter().map(|turn| turn["threadId"].clone()).collect();
    assert_eq!(threads[1], threads[3], "same named instance must resume");
    assert_eq!(threads[0], threads[7], "shared instance must resume");
    let distinct: std::collections::BTreeSet<_> = [0, 1, 2, 4, 5, 6]
        .map(|i| threads[i].as_str().unwrap())
        .into_iter()
        .collect();
    assert_eq!(
        distinct.len(),
        6,
        "names, definitions and new works must be isolated"
    );
    assert!(resumes[1]["developerInstructions"]
        .as_str()
        .unwrap()
        .contains("\"choices\":[\"last\"]"));
    assert!(!resumes[1]["developerInstructions"]
        .as_str()
        .unwrap()
        .contains("\"first\""));
    assert_eq!(resumes[1]["threadId"], threads[0]);
    assert!(!turns[7]["input"].to_string().contains("FIRST_MISSION"));
    assert!(!turns[7]["input"].to_string().contains("Start"));
    for params in starts.iter().chain(&resumes) {
        assert_policy(params);
        assert!(!params["developerInstructions"]
            .as_str()
            .unwrap()
            .contains("UNTRUSTED_WORKER_DATA"));
    }
    for (index, turn) in turns.iter().enumerate() {
        assert_policy(turn);
        assert!(!turn["input"].to_string().contains("UNTRUSTED_WORKER_DATA"));
        if index != 4 {
            assert!(turn["additionalContext"]
                .as_object()
                .unwrap()
                .values()
                .any(|entry| entry["kind"] == "untrusted"
                    && entry["value"]
                        .as_str()
                        .unwrap()
                        .contains("UNTRUSTED_WORKER_DATA")));
        }
    }
    // Deliberately retain the same map across two supervisors: the run key must
    // still prevent reuse even if a caller holds an executor clone longer.
    let second_doc = json!({"contract":"agsdl-0.3.0","id":"next-run","agents":document["agents"],
        "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker","prompt":"NEXT_RUN"}}}});
    let second_f = Fixture::with_document_in_run(second_doc, "run-two").await;
    let second = executor(&second_f, &trace, Some(&first));
    assert_eq!(
        run(&second_f, Arc::new(second.clone()))
            .await
            .state
            .verdict
            .as_deref(),
        Some("succeeded")
    );
    let all_turns = requests(&trace, "turn/start");
    assert!(threads
        .iter()
        .all(|thread| thread != &all_turns[8]["threadId"]));
    drop(second);
    drop(first);
    assert!(
        references.upgrade().is_none(),
        "completed work must not retain conversation references"
    );
}

#[tokio::test]
async fn codex_authorized_missions_keep_permanent_instructions_permissions_and_data_separate() {
    let document = json!({"contract":"agsdl-0.3.0","id":"missions","agents":{
        "lead":{"harness":"codex","permissions":"read-only","instructs":true,"instructions":"PERMANENT_LEAD"},
        "worker":{"harness":"codex","permissions":"read-only","instructions":"PERMANENT_WORKER"}
    },"flow":{"entry":"lead","steps":{
        "lead":{"type":"agent","agent":"lead","prompt":"LEAD_FALLBACK","maxVisits":4,"next":{
            "default":"work",
            "explicit":{"step":"work","message":{"prompt":"EXPLICIT_MISSION"}},
            "data":{"step":"work","message":{"resources":{"note":{"from":["instructions"]}}}},
            "done":[]}},
        "work":{"type":"agent","agent":"worker","prompt":"WORKER_FALLBACK","next":"lead"}
    }}});
    let f = Fixture::with_document(document).await;
    let trace_root = tempfile::tempdir().unwrap();
    let trace = trace_root.path().join("requests.jsonl");
    let script = vec![
        envelope(json!({"choice":"default","instructions":"AUTHORIZED_MISSION"})),
        envelope(json!({"instructions":"UNAUTHORIZED_MISSION"})),
        envelope(json!({})),
        envelope(json!({"choice":"explicit","instructions":"OVERRIDDEN_MISSION"})),
        envelope(json!({})),
        envelope(json!({"choice":"data","instructions":"DATA_ONLY_MISSION"})),
        envelope(json!({})),
        envelope(json!({"choice":"done"})),
    ];
    std::fs::write(
        trace.with_extension("jsonl.script"),
        serde_json::to_vec(&script).unwrap(),
    )
    .unwrap();
    let executor = executor(&f, &trace, None);
    let references = executor.test_thread_references();
    let view = run(&f, Arc::new(executor)).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert_eq!(
        view.state
            .activations
            .iter()
            .filter(|work| work.agent.is_some())
            .count(),
        7
    );
    let turns = requests(&trace, "turn/start");
    assert_eq!(
        turns.len(),
        8,
        "unauthorized instructions require correction in the same work"
    );
    assert_eq!(turns[1]["threadId"], turns[2]["threadId"]);
    assert!(turns[2]["input"].to_string().contains("INSTRUCTS"));
    assert!(turns[1]["input"].to_string().contains("AUTHORIZED_MISSION"));
    assert!(turns[4]["input"].to_string().contains("EXPLICIT_MISSION"));
    assert!(!turns[4]["input"].to_string().contains("OVERRIDDEN_MISSION"));
    assert!(turns[6]["input"].to_string().contains("WORKER_FALLBACK"));
    assert!(!turns[6]["input"].to_string().contains("DATA_ONLY_MISSION"));
    assert!(turns[6]["additionalContext"]
        .as_object()
        .unwrap()
        .values()
        .any(|entry| entry["kind"] == "untrusted"
            && entry["value"]
                .as_str()
                .unwrap()
                .contains("DATA_ONLY_MISSION")));
    for method in ["thread/start", "thread/resume"] {
        for params in requests(&trace, method) {
            assert_policy(&params);
            let instructions = params["developerInstructions"].as_str().unwrap();
            assert!(instructions.contains("PERMANENT_"));
            for mission in [
                "AUTHORIZED_MISSION",
                "UNAUTHORIZED_MISSION",
                "OVERRIDDEN_MISSION",
                "DATA_ONLY_MISSION",
                "EXPLICIT_MISSION",
            ] {
                assert!(!instructions.contains(mission));
            }
        }
    }
    for update in requests(&trace, "thread/inject_items") {
        assert_eq!(update["items"][0]["role"], "developer");
        let instructions = update["items"][0]["content"][0]["text"].as_str().unwrap();
        assert!(instructions.contains("PERMANENT_"));
        for mission in [
            "AUTHORIZED_MISSION",
            "UNAUTHORIZED_MISSION",
            "OVERRIDDEN_MISSION",
            "DATA_ONLY_MISSION",
            "EXPLICIT_MISSION",
        ] {
            assert!(!instructions.contains(mission));
        }
    }
    assert!(references.upgrade().is_none());
    assert!(!view.state.activations.iter().any(|work| work
        .message_json
        .as_deref()
        .is_some_and(|message| message.contains("UNAUTHORIZED_MISSION"))));
}

mod operator;

struct ScriptedReviewer;

impl AgentExecutor030 for ScriptedReviewer {
    fn prepare(&self, work: PreparedEffectiveAgentWork030) -> HostResult<AttestedWorkPolicy030> {
        AttestedWorkPolicy030::from_codex(work)
    }

    fn run(
        &self,
        work: AgentWork030,
        events: WorkEventSink030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, HostResult<()>> {
        Box::pin(async move {
            assert_eq!(work.attempt.agent(), "reviewer");
            assert!(!crate::permissions::may_equip_mcp(&work.policy, "issues").unwrap());
            let document: Value = serde_json::from_str(&work.capture.authored_source)?;
            assert_eq!(
                document["agents"]["reviewer"]["harnessSettings"]["webSearch"],
                "disabled"
            );
            assert_eq!(
                document["agents"]["reviewer"]["instructions"][0]["uri"],
                "agents/reviewer/instructions.md"
            );
            events
                .emit(
                    json!({"kind":"submit","callId":"review-1","argumentsJson":"{\"results\":{}}"}),
                    &cancel,
                )
                .await?;
            Ok(())
        })
    }
}

#[tokio::test]
async fn official_review_project_runs_with_a_scripted_reviewer_without_granting_issues() {
    let project = std::env::var_os("AGSDL_REFERENCE_CHECKOUT").map_or_else(
        || {
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/conformance-050/review-project")
        },
        |path| std::path::PathBuf::from(path).join("examples/review-project"),
    );
    let f = Fixture::from_project(&project).await;
    let view = run_with_clock(&f, Arc::new(ScriptedReviewer), None).await;
    assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
    assert_eq!(view.state.activations.len(), 1);
}

struct ApproveMcp;

impl crate::host::ActionPolicySource for ApproveMcp {
    fn lock_current<'a>(
        &'a self,
        _: &'a StartCapture030,
        payload: &'a Value,
    ) -> crate::host::PolicyFuture<'a, crate::host::ActionPolicyLease> {
        Box::pin(async move {
            assert_eq!(
                payload["nativeRequest"]["method"],
                "mcp/tool/requestApproval"
            );
            let call = &payload["nativeRequest"]["params"];
            assert_eq!(call["server"], "first");
            assert_eq!(call["tool"], "approve");
            assert_eq!(call["arguments"]["value"], json!(9007199254740993u64));
            Ok(crate::host::ActionPolicyLease::new(true, ()))
        })
    }
}

#[tokio::test]
async fn codex_mcp_enforces_tool_grants_and_routes_ask_through_the_human_broker() {
    use crate::test_context::mcp::*;
    let peer = Peer::start().await;
    let project = tempfile::tempdir().unwrap();
    let mut servers = peer.servers();
    servers["issues"] = json!({"url":format!("http://{}/issues", peer.addr)});
    let document = json!({"projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"agent-mcp",
        "mcpServers":servers,"secrets":{"file":"requirements.json"},
        "agents":{"worker":{"harness":"codex","permissions":{"preset":"read-only","reviewer":"person","rules":[
            {"action":"mcp","match":"*/check","effect":"allow"},
            {"action":"mcp","match":"first/approve","effect":"ask"},
            {"action":"mcp","match":"second/blocked","effect":"deny"},
            {"action":"mcp","match":"issues/*","effect":"deny"}
        ]},"mcpServers":["first","issues","second"]}},
        "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}});
    std::fs::write(project.path().join("agsdl.json"), document.to_string()).unwrap();
    std::fs::write(project.path().join("requirements.json"), REQUIREMENTS).unwrap();
    {
        struct WithoutBroker(CodexExecutor030);
        impl AgentExecutor030 for WithoutBroker {
            fn prepare(
                &self,
                work: crate::agsdl_host_work_admission030::PreparedEffectiveAgentWork030,
            ) -> HostResult<crate::agsdl_host_work_admission030::AttestedWorkPolicy030>
            {
                self.0.prepare(work)
            }

            fn run(
                &self,
                work: AgentWork030,
                events: WorkEventSink030,
                cancel: CancellationToken,
            ) -> BoxFuture<'static, HostResult<()>> {
                let result = self.0.run(work, events, cancel);
                Box::pin(async move {
                    let error = result.await.unwrap_err();
                    assert_eq!(error.code, "MCP_APPROVAL_UNAVAILABLE", "{error:?}");
                    Err(error)
                })
            }
        }

        let mut f = Fixture::from_project(project.path()).await;
        f.config = peer.configure(f.config.clone());
        f.policy.workspace().await;
        let trace = f._temp.path().join("mcp-no-broker.jsonl");
        let executor = WithoutBroker(executor(&f, &trace, None));
        let view = run_with_clock(&f, Arc::new(executor), None).await;
        assert_eq!(view.state.verdict.as_deref(), Some("failed"));
        assert!(!trace.exists());
        assert!(peer.calls().is_empty());
        f.pool.close().await;
    }
    for yes in [false, true] {
        let mut f = Fixture::from_project(project.path()).await;
        f.config = peer.configure(f.config.clone());
        f.policy.workspace().await;
        let trace = f._temp.path().join("mcp.jsonl");
        let mut scripted = envelope(json!({"results":{}}));
        scripted["_mcp"] = json!({
            "first":{"tools":["approve","check"],"calls":{"approve":if yes { Some("first") } else { None },"check":"first","blocked":null}},
            "second":{"tools":["check"],"calls":{"check":"second","approve":null,"blocked":null}}
        });
        std::fs::write(
            trace.with_extension("jsonl.script"),
            json!([scripted]).to_string(),
        )
        .unwrap();
        let agent = executor(&f, &trace, None).with_approvals(Arc::new(
            crate::agsdl_host_action_approval030::AgentActionHumans030 {
                host: f.host.as_ref().clone(),
                pool: f.pool.clone(),
                policy: Arc::new(ApproveMcp),
            },
        ));
        let clock = Arc::new(crate::agsdl_host_human_executor030::HumanClockRuntime030 {
            app: f.host.as_ref().clone(),
            pool: f.pool.clone(),
            tasks: StreamTasks::default(),
            identity: f.identity.clone(),
        });
        let answer = async {
            let request = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    if let Some(id) = sqlx::query_scalar::<_, String>(
                        "SELECT request_id FROM engine_flow030_human_requests WHERE kind='ask'",
                    )
                    .fetch_optional(&f.pool)
                    .await
                    .unwrap()
                    {
                        break id;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("MCP approval was not exposed");
            assert!(!peer.calls().iter().any(|(_, tool)| tool == "approve"));
            let capture = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
                .await
                .unwrap()
                .capture;
            f.host
                .submit_person(
                    &f.pool,
                    crate::api::HumanSubmission {
                        answer_id: None,
                        scope: crate::persistence::public030::HumanScope030 {
                            system_start_id: f.identity.system_start_id.clone(),
                            source: capture.source,
                        },
                        request_id: request,
                        expected_revision: "0".into(),
                        answer: crate::api::HumanAnswer030::Decision {
                            decision: if yes { "yes" } else { "no" }.into(),
                            comment: String::new(),
                        },
                    },
                )
                .await
                .unwrap();
        };
        let (view, ()) = tokio::join!(run_with_clock(&f, Arc::new(agent), Some(clock)), answer);
        assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
        f.pool.close().await;
        assert_no_secrets(&f._temp.path().join("run.db"));
        assert_no_secrets(&trace);
    }
    assert_eq!(
        peer.calls(),
        [
            ("first".into(), "check".into()),
            ("second".into(), "check".into()),
            ("first".into(), "approve".into()),
            ("first".into(), "check".into()),
            ("second".into(), "check".into())
        ]
    );
}
