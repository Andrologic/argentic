use super::*;
use crate::{
    engine::flow::recovery::Adoption,
    engine::runtime::{spawn_recovered_supervisors030, Executors030},
    persistence::dto::EngineOwner,
};

fn recovered(system: &str) -> (Adoption, Executors030) {
    (
        Adoption {
            owner: EngineOwner {
                system_start_id: system.into(),
                owner_epoch: "epoch".into(),
            },
            approvals: Default::default(),
            call_route: None,
        },
        Executors030 {
            agents: Default::default(),
            calls: None,
            humans: None,
            clock: None,
        },
    )
}

async fn crashed_approval(f: &Fixture) -> (Host, String) {
    let mut host = f.open().await.unwrap();
    let runtime = host.engine.flow030();
    let pass = runtime.install_operator_test_hook("supervisor.pass");
    let started = host.start("start".into(), entry(), false).await.unwrap();
    let system = &started.receipt.identity.system_start_id;
    tokio::time::timeout(std::time::Duration::from_secs(5), pass.reached())
        .await
        .unwrap();
    runtime.supervisors.crash_operator_fixture(system).await;
    host.engine = Engine::new_wal();
    (host, system.clone())
}

#[tokio::test]
async fn restart_allows_writes_during_preparation_but_cannot_adopt_a_stale_snapshot() {
    use crate::engine::flow::recovery;
    let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", argentic_core::AGSDL_040));
    let (host, system) = crashed_approval(&f).await;
    let rowid = recovery::candidate_rowids(&host.pool).await.unwrap()[0];
    let capture = recovery::candidate(&host.pool, rowid)
        .await
        .unwrap()
        .unwrap();
    let lease = host.engine.start_lease().await.unwrap();
    let mut writer = host.pool.acquire().await.unwrap();
    sqlx::query("PRAGMA busy_timeout=0")
        .execute(&mut *writer)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE concurrent_write (value INTEGER)")
        .execute(&mut *writer)
        .await
        .unwrap();
    let error = recovery::adopt(
        &host.engine,
        &lease,
        &host.pool,
        &capture,
        recovery::Profile::Standalone(None),
        async |_, _, _, _| {
            // A second connection can commit while the first is replaying.
            sqlx::query("INSERT INTO concurrent_write VALUES (1)")
                .execute(&mut *writer)
                .await
                .unwrap();
            Ok(Some(()))
        },
    )
    .await
    .err()
    .unwrap();
    assert_eq!(error.code, "STORAGE");
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM concurrent_write),
                (SELECT count(*) FROM engine_flow030_previous_owners)",
    )
    .fetch_one(&mut *writer)
    .await
    .unwrap();
    assert_eq!(counts, (1, 0));
    assert!(!host
        .engine
        .flow030()
        .supervisors
        .is_registered(&system)
        .unwrap());
}

#[tokio::test]
async fn failed_clock_preparation_fences_adoption_and_removes_reservation() {
    let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", argentic_core::AGSDL_040));
    let (host, system) = crashed_approval(&f).await;
    let system = &system;

    // Broker attachment writes the clock after the owner transfer committed.
    sqlx::query("CREATE TRIGGER reject_clock BEFORE INSERT ON engine_flow030_clock BEGIN SELECT RAISE(ABORT, 'clock write refused'); END")
        .execute(&host.pool).await.unwrap();
    let error = host.prepare_recovery(&BTreeSet::new()).await.err().unwrap();
    assert_eq!(error.code, "STORAGE");
    let (status, interrupted, adopted): (String, bool, bool) = sqlx::query_as(
        "SELECT status, EXISTS(SELECT 1 FROM engine_flow030_interruptions WHERE system_id=o.system_id),
            EXISTS(SELECT 1 FROM engine_flow030_previous_owners WHERE system_id=o.system_id)
         FROM engine_flow030_owners o WHERE system_id=?",
    ).bind(system).fetch_one(&host.pool).await.unwrap();
    assert_eq!(status, "revoked");
    assert!(interrupted && adopted);
    let flow = host.engine.flow030();
    assert!(!flow.supervisors.is_registered(system).unwrap());
    let lease = host.engine.start_lease().await.unwrap();
    assert!(flow
        .retiring_controls(lease.generation())
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn missing_second_reservation_leaves_first_supervisor_unstarted() {
    let f = Fixture::new(WAIT);
    let host = f.open().await.unwrap();
    let registry = &host.engine.flow030().supervisors;
    registry.reserve("first").unwrap();
    let error = spawn_recovered_supervisors030(
        &host.engine,
        &host.pool,
        &host.context,
        &host.tasks,
        vec![recovered("first"), recovered("missing")],
    )
    .unwrap_err();
    assert_eq!(error.code, "RUNTIME_UNAVAILABLE");
    assert!(!registry.has_task("first").unwrap());
}

#[tokio::test]
async fn failed_second_approval_joins_only_the_waiter_it_installed() {
    let f = Fixture::new(WAIT);
    let host = f.open().await.unwrap();
    let (mut adoption, executors) = recovered("run");
    let lease = host.engine.start_lease().await.unwrap();
    lease
        .retain_committed_owner(adoption.owner.clone())
        .unwrap();
    lease
        .admit_owned_stream(
            &adoption.owner,
            &host.tasks,
            "flow030:run:busy".into(),
            std::future::pending(),
        )
        .unwrap();
    drop(lease);
    adoption.approvals = [("a".into(), "first".into()), ("b".into(), "busy".into())].into();
    let registry = &host.engine.flow030().supervisors;
    registry.reserve("run").unwrap();
    spawn_recovered_supervisors030(
        &host.engine,
        &host.pool,
        &host.context,
        &host.tasks,
        vec![(adoption, executors)],
    )
    .unwrap();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), registry.wait("run"))
        .await
        .unwrap();
    assert_eq!(outcome.unwrap_err().code, "CORRELATION");
    assert!(!host.tasks.has_active_task("flow030:run:first"));
    assert!(host.tasks.has_active_task("flow030:run:busy"));
    assert_eq!(host.tasks.unjoined_flow_effects("run").unwrap(), ["busy"]);
    assert!(host.tasks.cancel_owned("flow030:run:first").await.unwrap());
    host.tasks.cancel_owned("flow030:run:busy").await.unwrap();
}

#[tokio::test]
async fn completed_codex_work_fences_its_named_instance_at_restart() {
    let source = json!({
        "contract":"agsdl-0.4.0","id":"codex-restart",
        "agents":{"worker":{"harness":"codex","permissions":"workspace"}},
        "flow":{"entry":"first","steps":{
            "first":{"type":"agent","agent":"worker","instance":"editor","next":"review"},
            "review":{"type":"approval","title":"Continue?","timeoutMs":86400000,"next":{"yes":"second","no":[]}},
            "second":{"type":"agent","agent":"worker","instance":"editor","next":[]}
        }}
    });
    let fixture = Fixture::new(&source.to_string());
    let mut registry = crate::harness::HarnessRegistry030::default();
    let runs = Arc::new(Mutex::new(Vec::new()));
    registry
        .register(Arc::new(RoutingAdapter {
            id: "codex",
            adapter_id: api::CODEX_ADAPTER,
            module: api::codex_module().into_string(),
            runs: runs.clone(),
            submit: |_, _| json!({}),
        }))
        .unwrap();
    let mut host = fixture.open().await.unwrap().with_harnesses(registry);
    let allowed = BTreeSet::from(["codex".into()]);
    let runtime = host.engine.flow030();
    let selected = runtime.install_operator_test_hook("supervisor.host.selected");
    let start = host
        .start_with_harnesses("original".into(), entry(), &allowed)
        .await
        .unwrap();
    let system = &start.receipt.identity.system_start_id;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        selected.reached().await;
        let committed = runtime.install_operator_test_hook("approval.clock.ack");
        selected.release();
        committed.reached().await;
    })
    .await
    .expect("Codex work must finish and the native approval must commit");
    assert_eq!(
        runs.lock().unwrap().as_slice(),
        [("codex".into(), "worker".into())]
    );
    host.engine
        .flow030()
        .supervisors
        .crash_operator_fixture(system)
        .await;
    host.engine = Engine::new_wal();

    assert!(host.prepare_recovery(&allowed).await.unwrap().is_empty());
    assert!(host.runs().await.unwrap()[0].interrupted);
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
}
