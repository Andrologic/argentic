//! AgSDL 0.7 conformance profile. The clock and executors are scripted.
//! The dispatcher, journal, owner transfer, replay and routing are native.
use super::*;
use crate::{
    engine::{
        calls::{
            executor::CallRecovery, native::raw_mcp::HttpToolIdentity, CallAttempt030,
            PreparedCall030,
        },
        runtime::clock::{Clock030, VirtualClock030},
    },
    persistence::flow_store030::FlowView030,
};

#[derive(Default)]
struct Observations {
    origin: u64,
    stop_at: Option<u64>,
    race_at: Option<u64>,
    calls: Vec<Value>,
    decisions: BTreeMap<String, u64>,
}

#[derive(Clone, Default)]
pub(super) struct Trace(Arc<Mutex<Observations>>);

impl Trace {
    pub(super) fn origin(&self) -> u64 {
        self.0.lock().unwrap().origin
    }

    pub(super) fn decision_time(&self, id: &str) -> Option<u64> {
        self.0.lock().unwrap().decisions.get(id).copied()
    }

    pub(super) fn observe(&self, view: &FlowView030, now: u64) {
        let mut trace = self.0.lock().unwrap();
        for group in view.state.groups.iter().filter(|g| g.decision.is_some()) {
            trace.decisions.entry(group.id.clone()).or_insert(now);
        }
    }

    pub(super) async fn transport(
        &self,
        clock: &VirtualClock030,
        attempt: &CallAttempt030,
        prepared: PreparedCall030,
        recovery: CallRecovery,
    ) -> Result<()> {
        if let PreparedCall030::Mcp {
            server,
            arguments_json,
            ..
        } = prepared
        {
            let identity = HttpToolIdentity {
                server,
                request_id: format!("{}:2", attempt.call_id()),
                session_id: None,
                protocol_version: None,
            };
            let _guard = (recovery.admit_tool)(Some(identity))
                .await
                .map_err(|_| failure("CONFORMANCE", "call", "Scripted tool admission failed"))?;
            let args = argentic_core::durable_json::value(&arguments_json)?;
            self.0.lock().unwrap().calls.push(json!({
                "step":attempt.address().join("/"),"atMs":clock.now_ms(),"arguments":args
            }));
        }
        Ok(())
    }

    pub(super) async fn endpoint(
        &self,
        f: &Fixture,
        clock: &VirtualClock030,
        whole_stop: &CancellationToken,
    ) -> Result<()> {
        let now = clock.now_ms();
        let (stop, race) = {
            let mut trace = self.0.lock().unwrap();
            let stop = trace.stop_at.take_if(|at| *at == now).is_some();
            let race = trace.race_at.take_if(|at| *at == now).is_some();
            (stop, race)
        };
        if stop {
            whole_stop.cancel();
            flow::request_system_stop030(
                f.host.flow030(),
                &f.pool,
                &EngineStopRequest {
                    system_start_id: f.identity.system_start_id.clone(),
                    request_id: "timeline-stop".into(),
                    activation_id: None,
                },
            )
            .await?;
        }
        if race {
            let attempt = || flow::wait::wake_due(&f.host, &f.pool, &f.owner, &f.identity);
            let (a, b) = tokio::join!(attempt(), attempt());
            assert_ne!(a?, b?, "Exactly one wake must commit");
        }
        Ok(())
    }
}

pub(super) fn item_index(state: &FlowState030, a: &Activation030) -> Option<String> {
    if let Some(occurrence) = a.occurrence.as_ref().filter(|_| a.item_json.is_some()) {
        return Some(occurrence.item_index.clone());
    }
    if a.phase != "waiting" {
        return None;
    }
    a.context.iter().rev().find_map(|frame| {
        let Frame030::Path { path_id, .. } = frame else {
            return None;
        };
        state.batches.iter().find_map(|batch| {
            let index = batch.path_ids.iter().position(|id| id == path_id)?;
            batch.items[index]
                .item_json
                .as_ref()
                .map(|_| index.to_string())
        })
    })
}

fn timeline_event(mut event: Value) -> TimelineEvent030 {
    if event["fails"] == "CALL_FAILED" {
        return TimelineEvent030::Command {
            key: WorkKey030 {
                step: vec![event["work"].as_str().unwrap().into()],
                item: None,
            },
            receipt: crate::engine::calls::CallEvent030::StartFailed,
        };
    }
    if let Some(tool) = event.get_mut("tool") {
        tool.as_object_mut()
            .unwrap()
            .entry("isError")
            .or_insert(json!(false));
    }
    let raw = serde_json::value::to_raw_value(&event).unwrap();
    scenarios::parse_timeline(&raw).unwrap()
}

async fn segment(
    fixture: &Fixture,
    name: &'static str,
    timeline: Vec<TimelineEvent030>,
    digest: &str,
) -> FlowView030 {
    let (wake, receiver) = watch::channel(0);
    native_timeline(
        fixture,
        scenarios::PinnedScenario030 {
            name,
            fixture_sha256: digest.into(),
            timeline,
        },
        wake,
        receiver,
    )
    .await
    .unwrap()
}

async fn restored_page(f: &Fixture) -> crate::api::RuntimeProjectionPage030 {
    let page = f
        .host
        .runtime_projection(
            &f.pool,
            crate::api::RuntimeProjectionQuery030 {
                system_start_id: f.identity.system_start_id.clone(),
                source: serde_json::from_value(f.plan.source.clone()).unwrap(),
                snapshot_id: Some(f.identity.snapshot_id.clone()),
            },
            None,
        )
        .await
        .unwrap();
    assert!(page.next_page.is_none());
    page
}

async fn resume(f: &mut Fixture, before: &FlowView030) {
    // Drop every dispatch handle. The new host reads the closed database
    // and takes ownership only after replaying the settled prefix.
    f.pool.close().await;
    f.host = HostState::new();
    f.pool = crate::sqlite::open_file(&f._temp.path().join("run.db"))
        .await
        .unwrap();
    let raw: String =
        sqlx::query_scalar("SELECT state_json FROM engine_flow030_runs WHERE system_id=?")
            .bind(&f.identity.system_start_id)
            .fetch_one(&f.pool)
            .await
            .unwrap();
    let retained: FlowState030 = serde_json::from_str(&raw).unwrap();
    assert_eq!(before.state, retained);
    if before.state.verdict.is_some() {
        let page = restored_page(f).await;
        assert_eq!(page.verdict, before.state.verdict);
        return;
    }
    assert!(!retained.waits.is_empty() || before.effects.iter().any(|e| e["status"] == "pending"));
    let raw: String =
        sqlx::query_scalar("SELECT capture_json FROM engine_start030_requests WHERE system_id=?")
            .bind(&f.identity.system_start_id)
            .fetch_one(&f.pool)
            .await
            .unwrap();
    let capture: StartCapture030 = serde_json::from_str(&raw).unwrap();
    let lease = f.host.start_lease().await.unwrap();
    let (adoption, ()) = flow::recovery::adopt(
        &f.host,
        &lease,
        &f.pool,
        &capture,
        flow::recovery::Profile::Standalone(None),
        async |db, _, state, _| {
            let verified =
                crate::persistence::replay_verify030::restart_history_matches(db, &state.identity)
                    .await?;
            Ok(verified.then_some(()))
        },
    )
    .await
    .unwrap()
    .expect("waiting state must be recoverable");
    assert_ne!(adoption.owner.owner_epoch, f.owner.owner_epoch);
    f.owner = adoption.owner;
    flow::recover_pending_stops030(&f.host, &f.pool)
        .await
        .unwrap();
}

async fn scenario(name: &'static str, raw: &'static str) {
    let run: Value = serde_json::from_str(raw).unwrap();
    assert!(run.get("requires").is_none());
    let filename = run["document"]
        .as_str()
        .unwrap()
        .strip_prefix("0.7.0/cases/")
        .unwrap();
    let (_, doc) = scenarios::WAIT_DOCUMENTS
        .iter()
        .find(|(file, _)| *file == filename)
        .unwrap();
    let mut entry = json!({});
    if let Some(input) = run.get("input") {
        entry["resources"] = json!({"input":{"mediaType":"application/json","value":input}});
    }
    // Keep the exact pinned document bytes and source location order.
    let mut f = Fixture::new(&format!(
        r#"{{"document":{doc},"nativeCalls":true,"entry":{entry},"timeline":[]}}"#
    ))
    .await;
    // The pinned service can keep a request open for five virtual hours.
    // Configure its independent transport budget without editing the graph.
    f.config = f
        .config
        .with_remote_mcp_tool_budget_ms(std::num::NonZeroU64::new(24 * 60 * 60 * 1000).unwrap());
    let digest = crate::source::sha256(raw.as_bytes());
    let mut pending = Vec::new();
    let mut terminal = None;
    let mut now = 0;
    let mut finished = false;
    let mut uncertain = Vec::new();
    for mut event in run["timeline"].as_array().unwrap().clone() {
        if let Some(mode) = event["hostRestart"].as_str() {
            if !finished {
                pending.push(TimelineEvent030::HostRestart(mode.to_owned()));
            }
            let view = segment(&f, name, std::mem::take(&mut pending), &digest).await;
            if mode == "interrupt" {
                assert_eq!(event["lostReceipt"], "followUp");
                let interrupted = replay_after_restart(
                    &mut f,
                    vec![TimelineEvent030::HostRestart("interrupt".into())],
                    view,
                )
                .await
                .unwrap();
                assert_eq!(interrupted.state.verdict.as_deref(), Some("interrupted"));
                let page = restored_page(&f).await;
                assert!(page.termination_uncertain);
                for item in page.items {
                    if let crate::api::RuntimeProjectionItem030::Activation { value } = item {
                        if value.physical {
                            uncertain.push(json!({"step":value.step.unwrap().join("/")}));
                        }
                    }
                }
                terminal = Some(interrupted);
            } else {
                assert_eq!(mode, "resume");
                now += event["offlineMs"].as_u64().unwrap_or_default();
                f.waits.0.lock().unwrap().origin = now;
                resume(&mut f, &view).await;
                if view.state.verdict.is_some() {
                    terminal = Some(view);
                }
            }
            continue;
        }
        if let Some(view) = &terminal {
            if event.get("running").is_some() {
                assert_eq!(event["running"], json!([]));
                assert!(
                    view.state.waits.is_empty()
                        && view.state.activations.iter().all(|a| !a.physical)
                );
            } else {
                assert_eq!(event["runState"], json!(view.state.verdict));
            }
            continue;
        }
        if let Some(ms) = event["elapse"].as_u64() {
            now += ms;
            if let Some(action) = event.as_object_mut().unwrap().remove("beforeWake") {
                assert_eq!(action, "stopRun");
                f.waits.0.lock().unwrap().stop_at = Some(now);
                finished = true;
            }
            if let Some(attempts) = event.as_object_mut().unwrap().remove("wakeAttempts") {
                assert_eq!(attempts, 2);
                f.waits.0.lock().unwrap().race_at = Some(now);
            }
        }
        finished |= event["stopRun"] == true || event["runState"] == "succeeded";
        pending.push(timeline_event(event));
    }
    let view = match terminal {
        Some(view) => view,
        None => segment(&f, name, pending, &digest).await,
    };
    let mut observed = projection::project(&f, &view).await;
    {
        let trace = f.waits.0.lock().unwrap();
        assert!(trace.stop_at.is_none() && trace.race_at.is_none());
        observed["calls"] = json!(trace.calls);
        observed["uncertain"] = json!(uncertain);
    }
    let differences = projection::compare(&run["expect"], &observed);
    assert!(
        differences.is_empty(),
        "{name}: {differences:?}; got {observed}"
    );
    f.pool.close().await;
}

// The native timeline owns large provider futures in debug builds.
fn run<F: std::future::Future<Output = ()>>(test: impl FnOnce() -> F + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(test());
        })
        .unwrap()
        .join()
        .unwrap();
}

macro_rules! required {
    ($($test:ident = $name:literal),+ $(,)?) => {$(
        #[test]
        fn $test() {
            run(|| scenario($name, include_str!(concat!(
                "../../../../tests/fixtures/conformance-070/runs/", $name, ".json"
            ))));
        }
    )+};
}

required! {
    concurrent_wakes="concurrent-wakes",
    error_delay="error-delay",
    fanout_bounded="fanout-bounded",
    late_review="late-review",
    lost_receipt="lost-receipt",
    offline_overdue="offline-overdue",
    quorum_finish="quorum-finish",
    quorum_stop="quorum-stop",
    quorum_wait="quorum-wait",
    receipt_at_five="receipt-at-five",
    restart_before_deadline="restart-before-deadline",
    review_failure="review-failure",
    shared_stop="shared-stop",
    stop_at_deadline="stop-at-deadline",
    stop_offline="stop-offline",
    wait_composition="wait-composition",
    wait_input="wait-input",
    wait_loop="wait-loop",
}

#[test]
fn crash_between_wake_source_attestation_preparation_and_recipient_admission() {
    run(crash_windows);
}

async fn crash_windows() {
    use crate::engine::{
        route::attestations::RouteAttestor030,
        runtime::dispatch::{dispatch_source_route030, SourceOwnership030},
    };
    let mut f = Fixture::new(
        &json!({
            "document":{"contract":"agsdl-0.7.0","id":"wake-handoff","agents":{},"flow":{
                "entry":"first","steps":{
                    "first":{"type":"approval","title":"Review","next":{"yes":"delay","no":[]}},
                    "delay":{"type":"wait","durationMs":10,"next":"second"},
                    "second":{"type":"approval","title":"Confirm","next":{"yes":[],"no":[]}}
                }
            }},
            "timeline":[]
        })
        .to_string(),
    )
    .await;
    let events = vec![
        timeline_event(json!({"work":"first","returns":{"choice":"yes"}})),
        TimelineEvent030::HostRestart("resume".into()),
    ];
    let waiting = segment(&f, "wake-restart", events, "").await;
    assert_eq!(waiting.state.waits.len(), 1);
    resume(&mut f, &waiting).await;

    // The replacement owner sees an expired deadline but has no supervisor
    // running yet, so the exact crash windows are deterministic.
    assert!(
        flow::wait::wake_due(&f.host, &f.pool, &f.owner, &f.identity)
            .await
            .unwrap()
    );
    let after_wake = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
        .await
        .unwrap();
    let reference = after_wake
        .flow
        .state
        .preparations
        .iter()
        .find(|p| p.status == "pending")
        .unwrap()
        .reference
        .clone();
    resume(&mut f, &after_wake.flow).await;

    {
        let lease = f.host.start_lease().await.unwrap();
        let writer = RouteAttestor030::capture(&f.host, &f.owner).await.unwrap();
        let mut tx = f.pool.begin().await.unwrap();
        writer
            .attest_source_tx(
                &mut tx,
                &lease,
                f.host.flow030(),
                &after_wake.capture,
                &reference,
            )
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    resume(&mut f, &after_wake.flow).await;
    dispatch_source_route030(
        &f.host,
        &f.pool,
        &f.owner,
        &reference,
        SourceOwnership030::Host,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    let prepared = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
        .await
        .unwrap();
    assert!(prepared
        .flow
        .effects
        .iter()
        .any(|row| row["status"] == "pending" && row["effect"]["kind"]["kind"] == "start"));
    resume(&mut f, &prepared.flow).await;
    let done = segment(
        &f,
        "wake-restart",
        vec![timeline_event(
            json!({"work":"second","returns":{"choice":"yes"}}),
        )],
        "",
    )
    .await;
    assert_eq!(done.state.verdict.as_deref(), Some("succeeded"));
    let observation = projection::project(&f, &done).await;
    assert_eq!(
        observation["starts"],
        json!({"first":1,"delay":1,"second":1})
    );
    f.pool.close().await;
}

#[test]
fn handled_visit_limit_crosses_a_second_wait_and_an_offline_interval() {
    run(|| async {
        let mut f = Fixture::new(&json!({
            "document":{"contract":"agsdl-0.7.0","id":"retry","agents":{},"flow":{
                "entry":"first","steps":{
                    "first":{"type":"approval","title":"Review","next":{"yes":"repeat","no":[]}},
                    "repeat":{"type":"wait","durationMs":1,"next":"repeat","maxVisits":1,"onError":"later"},
                    "later":{"type":"wait","durationMs":10,"next":"second"},
                    "second":{"type":"approval","title":"Check","next":{"yes":[],"no":[]}}
                }
            }},
            "timeline":[]
        }).to_string()).await;
        let waiting = segment(
            &f,
            "delayed-error",
            vec![
                timeline_event(json!({"work":"first","returns":{"choice":"yes"}})),
                timeline_event(json!({"elapse":1})),
                timeline_event(json!({"running":[{"step":"later"}]})),
                TimelineEvent030::HostRestart("resume".into()),
            ],
            "",
        )
        .await;
        f.waits.0.lock().unwrap().origin = 11;
        resume(&mut f, &waiting).await;
        let done = segment(
            &f,
            "delayed-error",
            vec![timeline_event(
                json!({"work":"second","returns":{"choice":"yes"}}),
            )],
            "",
        )
        .await;
        assert_eq!(done.state.verdict.as_deref(), Some("succeeded"));
        let observation = projection::project(&f, &done).await;
        assert_eq!(
            observation["failures"],
            json!([{"step":"repeat","code":"VISIT_LIMIT"}])
        );
        let recipient = done
            .state
            .activations
            .iter()
            .find(|a| a.step.as_ref().is_some_and(|s| s == &["second"]))
            .unwrap();
        let data =
            argentic_core::durable_json::value(&recipient.producer.as_ref().unwrap().output_json)
                .unwrap();
        assert_eq!(data["error"]["code"], "VISIT_LIMIT");
        f.pool.close().await;
    });
}

#[test]
fn queued_fanout_member_retains_its_original_preparation_across_two_restarts() {
    run(|| async {
        let document = scenarios::WAIT_DOCUMENTS
            .iter()
            .find(|(file, _)| *file == "fanout-bounded.json")
            .unwrap()
            .1;
        let mut f = Fixture::new(&format!(
            r#"{{"document":{document},"entry":{{}},"timeline":[]}}"#
        ))
        .await;
        let waiting = segment(
            &f,
            "fanout-restart",
            vec![
                timeline_event(json!({"work":"start","returns":{"results":{"items":["A","B"]}}})),
                timeline_event(json!({"work":"review","item":0,"returns":{"text":"first"}})),
                TimelineEvent030::HostRestart("resume".into()),
            ],
            "",
        )
        .await;
        assert_eq!(waiting.state.waits.len(), 1);
        let receipt = &waiting.state.batches[0].items[1].occurrence;
        let original: (String, String, String) = sqlx::query_as(
            "SELECT owner_epoch,generation,result_json FROM engine_flow030_preparations WHERE native_receipt_id=?",
        ).bind(&receipt.native_receipt_id).fetch_one(&f.pool).await.unwrap();
        resume(&mut f, &waiting).await;
        assert!(
            flow::wait::wake_due(&f.host, &f.pool, &f.owner, &f.identity)
                .await
                .unwrap()
        );
        let next = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
            .await
            .unwrap();
        let pending = next
            .flow
            .state
            .activations
            .iter()
            .find(|a| a.physical)
            .unwrap();
        assert_eq!(pending.occurrence.as_ref(), Some(receipt));
        assert_eq!(pending.item_json.as_deref(), Some("\"B\""));

        // A crash after Wake and before the next physical claim still
        // requires the original producer, even when the item index is valid.
        let mut connection = f.pool.acquire().await.unwrap();
        let mut other = pending.producer.clone().unwrap();
        other.activation_id.push_str("different");
        let unauthorized = flow::route_preparation::check_persisted_occurrence(
            &mut connection,
            &f.identity,
            receipt,
            &Some(other),
            &f.owner.owner_epoch,
            &next.generation,
        )
        .await;
        assert!(matches!(
            unauthorized,
            Err(crate::persistence::flow_store030::StoreError030::Authority)
        ));
        drop(connection);
        resume(&mut f, &next.flow).await;
        let done = segment(
            &f,
            "fanout-restart",
            vec![
                timeline_event(json!({"work":"review","item":1,"returns":{"text":"second"}})),
                timeline_event(json!({"elapse":10})),
            ],
            "",
        )
        .await;
        assert_eq!(done.state.verdict.as_deref(), Some("succeeded"));
        let observed = projection::project(&f, &done).await;
        assert_eq!(observed["starts"], json!({"start":1,"review":2,"delay":2}));
        assert_eq!(
            observed["joins"][0]["branches"]["review"],
            json!([{"item":"A","text":"first","results":{}},{"item":"B","text":"second","results":{}}])
        );
        let retained: (String, String, String) = sqlx::query_as(
            "SELECT owner_epoch,generation,result_json FROM engine_flow030_preparations WHERE native_receipt_id=?",
        ).bind(&receipt.native_receipt_id).fetch_one(&f.pool).await.unwrap();
        assert_eq!(retained, original);
        f.pool.close().await;
    });
}
