//! Distinct SQLite runs share the same admission queue. Only the provider
//! futures are controlled here. Outbox claims, handoff and Stop are native.

use super::*;
use crate::{host::AgentLimits, persistence::Result};
use std::time::Duration;

fn graph(fork: bool) -> Value {
    let mut doc = json!({
        "contract":"agsdl-0.3.0","id":"limits",
        "agents":{"worker":{"harness":"codex","permissions":"read-only"}},
        "flow":{"entry":"lead","steps":{"lead":{"type":"agent","agent":"worker","instance":"new"}}}
    });
    if fork {
        let steps = &mut doc["flow"]["steps"];
        steps["lead"]["next"] = json!(["left", "right"]);
        steps["left"] = json!({"type":"agent","agent":"worker","instance":"new"});
        steps["right"] = steps["left"].clone();
    }
    doc
}

async fn fixture(system: &str, fork: bool) -> Fixture {
    let mut f = Fixture::with_document_in_run(graph(fork), system).await;
    let limits: AgentLimits = serde_json::from_value(json!({
        "global": 3,
        "harnesses": {"codex": 2},
        "groups": {
            "shared": {"limit": 1, "harnesses":["codex","argentic"], "models":["fixture"]},
            "other": {"limit": 1, "harnesses":["codex"], "models":["unrelated"]}
        }
    }))
    .unwrap();
    f.config = f.config.with_agent_limits(limits).unwrap();
    f
}

async fn sibling(f: &Fixture, system: &str) -> Fixture {
    let mut other = Fixture::with_document_in_run(graph(false), system).await;
    other.config.agent_admission = f.config.agent_admission.clone();
    other
}

async fn supervise(f: &Fixture, executor: Arc<dyn AgentExecutor030>) -> Result<()> {
    let tasks = StreamTasks::default();
    let executors = Executors030 {
        agents: BTreeMap::from([("codex".into(), executor)]),
        calls: None,
        humans: None,
        clock: None,
    };
    let (_wake, rx) = watch::channel(0);
    supervise_with_emitter030(
        None,
        &f.host,
        &f.pool,
        &f.config,
        &tasks,
        &f.owner,
        &executors,
        rx,
        &CancellationToken::new(),
        f.emitter(&tasks),
    )
    .await
}

fn held(submit: bool) -> Arc<FakeExecutor> {
    Arc::new(FakeExecutor {
        cleanup: Some(Arc::new(Notify::new())),
        independent_finish: submit,
        submitted: submit.then(Default::default),
        ..Default::default()
    })
}

async fn waiting(f: &Fixture, count: u32) {
    tokio::time::timeout(Duration::from_secs(12), async {
        while f.config.agent_capacity().global.waiting != count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected {count} waiting, got {:?}",
            f.config.agent_capacity()
        )
    });
}

#[tokio::test]
async fn another_run_precedes_the_next_branch_and_stop_withdraws_a_waiter() {
    let a = fixture("fanout", true).await;
    let b = sibling(&a, "next").await;
    let c = sibling(&a, "withdrawn").await;
    let first = held(true);
    let next = held(true);
    let withdrawn = held(true);
    let start_b = Notify::new();
    let start_c = Notify::new();
    let script = async {
        let submitted = first.submitted.as_ref().unwrap();
        let release = first.cleanup.as_ref().unwrap();
        submitted.notified().await;
        release.notify_one();
        submitted.notified().await; // The first branch still owns its physical slot.
        waiting(&a, 1).await;
        start_b.notify_one();
        waiting(&a, 2).await;
        start_c.notify_one();
        waiting(&a, 3).await;
        let capacity = a.config.agent_capacity();
        assert_eq!(capacity.global.active, 1);
        assert_eq!(
            capacity.groups["shared"],
            crate::host::AgentCapacityCount {
                limit: std::num::NonZeroU32::new(1),
                active: 1,
                waiting: 3,
                uncertain: 0,
                cooldown_remaining_ms: None,
            }
        );
        assert_eq!(capacity.groups["other"].waiting, 0);
        assert_eq!(capacity.harnesses["codex"].waiting, 3);
        assert_eq!(capacity.runs["fanout"].waiting, 1);
        assert_eq!(capacity.runs["next"].waiting, 1);
        stop_fixture(&c, "stop-waiter").await;
        waiting(&a, 2).await;
        assert!(!a.config.agent_capacity().runs.contains_key("withdrawn"));
        assert_eq!(next.starts.load(Ordering::SeqCst), 0);
        release.notify_one();
        next.submitted.as_ref().unwrap().notified().await;
        assert_eq!(first.starts.load(Ordering::SeqCst), 2);
        assert_eq!(a.config.agent_capacity().runs["next"].active, 1);
        next.cleanup.as_ref().unwrap().notify_one();
        submitted.notified().await;
        release.notify_one();
    };
    tokio::time::timeout(Duration::from_secs(45), async {
        tokio::try_join!(
            supervise(&a, first.clone()),
            async {
                start_b.notified().await;
                supervise(&b, next.clone()).await
            },
            async {
                start_c.notified().await;
                supervise(&c, withdrawn.clone()).await
            },
            async {
                script.await;
                Ok(())
            },
        )
    })
    .await
    .expect("run admission stalled")
    .unwrap();
    assert_eq!(first.starts.load(Ordering::SeqCst), 3);
    assert_eq!(withdrawn.starts.load(Ordering::SeqCst), 0);
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM engine_flow030_no_admissions")
            .fetch_one(&c.pool)
            .await
            .unwrap(),
        1
    );
    let report = a.config.agent_capacity();
    assert_eq!(report.global.active, 0);
    assert!(report.runs.is_empty());
}

#[tokio::test]
async fn stop_does_not_transfer_a_slot_before_physical_cleanup() {
    let a = fixture("stopping", false).await;
    let b = sibling(&a, "waiting").await;
    let running = held(false);
    let waiting_agent = Arc::new(FakeExecutor::default());
    let control = async {
        waiting(&a, 1).await;
        stop_fixture(&a, "stop-running").await;
        running.cancelled.notified().await;
        let report = a.config.agent_capacity();
        assert_eq!(report.runs["stopping"].active, 1);
        assert_eq!(report.runs["waiting"].waiting, 1);
        assert_eq!(waiting_agent.starts.load(Ordering::SeqCst), 0);
        running.cleanup.as_ref().unwrap().notify_one();
        Ok(())
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::try_join!(
            supervise(&a, running.clone()),
            async {
                running.started.notified().await;
                supervise(&b, waiting_agent.clone()).await
            },
            control,
        )
    })
    .await
    .expect("physical cleanup stalled")
    .unwrap();
    assert_eq!(waiting_agent.starts.load(Ordering::SeqCst), 1);
    assert!(a.config.agent_capacity().runs.is_empty());
}

struct Uncertain(&'static str);

impl AgentExecutor030 for Uncertain {
    fn prepare(&self, work: PreparedEffectiveAgentWork030) -> Result<AttestedWorkPolicy030> {
        if self.0 == "HOST_CAPABILITY" {
            return Err(failure(self.0, "test", "No provider"));
        }
        AttestedWorkPolicy030::from_codex(work)
    }

    fn run(
        &self,
        _: AgentWork030,
        _: WorkEventSink030,
        _: CancellationToken,
    ) -> futures::future::BoxFuture<'static, Result<()>> {
        let code = self.0;
        Box::pin(async move { Err(failure(code, "test", "No termination evidence")) })
    }
}

#[tokio::test]
async fn refusal_returns_the_reservation_but_uncertain_termination_fences_it() {
    for code in [
        "HOST_CAPABILITY",
        ARGENTIC_STOP_CLEANUP_UNCERTAIN,
        "MCP_TERMINATION_UNCERTAIN",
    ] {
        let f = fixture("failed", false).await;
        let error = supervise(&f, Arc::new(Uncertain(code))).await.unwrap_err();
        assert_eq!(error.code, code);
        let capacity = f.config.agent_capacity();
        let uncertain = u32::from(code != "HOST_CAPABILITY");
        assert_eq!(capacity.global.active, uncertain);
        assert_eq!(capacity.global.waiting, 0);
        assert_eq!(capacity.groups["shared"].uncertain, uncertain);
        assert_eq!(capacity.groups["other"].active, 0);
        assert_eq!(capacity.harnesses["codex"].uncertain, uncertain);
        if uncertain == 0 {
            let b = sibling(&f, "retry").await;
            supervise(&b, Arc::new(FakeExecutor::default()))
                .await
                .unwrap();
            assert!(b.config.agent_capacity().runs.is_empty());
        }
    }
}

#[tokio::test]
async fn stop_after_selection_returns_the_reserved_slot_without_starting_work() {
    let a = fixture("selected", false).await;
    let b = sibling(&a, "next").await;
    let selected = a
        .host
        .flow030()
        .install_operator_test_hook("supervisor.agent.selected");
    let withdrawn = Arc::new(FakeExecutor::default());
    let next = Arc::new(FakeExecutor::default());
    let control = async {
        selected.reached().await;
        assert_eq!(a.config.agent_capacity().global.active, 1);
        stop_fixture(&a, "before-claim").await;
        selected.release();
        Ok(())
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::try_join!(supervise(&a, withdrawn.clone()), control,)
    })
    .await
    .expect("withdrawn reservation stalled")
    .unwrap();
    assert_eq!(withdrawn.starts.load(Ordering::SeqCst), 0);
    assert_eq!(a.config.agent_capacity().global.active, 0);
    supervise(&b, next.clone()).await.unwrap();
    assert_eq!(next.starts.load(Ordering::SeqCst), 1);
}
