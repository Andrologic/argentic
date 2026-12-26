//! A new compilation cannot reproduce the legacy Stop rule. Seed only the
//! old Start capture, then commit Stops and reopen through the real store.
use super::*;
use crate::engine::flow::stop::receipt::{request_shutdown_stop030, request_system_stop030};
use crate::persistence::{
    dto::EngineStartRequest,
    flow030::{FlowIdentity030, Instance030},
    public::PublicStopState,
};
use crate::tasks::StreamTasks;

fn stop(key: &str) -> EngineStopRequest {
    EngineStopRequest {
        system_start_id: "system".into(),
        request_id: key.into(),
        activation_id: None,
    }
}

async fn legacy_start(contract: &str) -> (HostState, SqlitePool, FlowIdentity030) {
    let pool = crate::sqlite::memory().await.unwrap();
    let host = HostState::new();
    let id = FlowIdentity030 {
        system_start_id: "system".into(),
        flow_invocation_id: "flow".into(),
        snapshot_id: "snapshot".into(),
        epoch: "capture".into(),
    };
    let document = json!({"contract":contract,"id":"idle","agents":{"worker":{"harness":"codex"}}});
    let source = json!({
        "owner":{"projectId":"project","planId":"plan","branch":"main"},
        "revision":"1","sourceSha256":crate::source::sha256(document.to_string().as_bytes())
    });
    let plan = json!({
        "format":"macro-agsdl-compiled-plan/2","documentJson":document.to_string(),"source":source,
        "versions":{"snapshot":"2","contract":contract,"compiler":"test","registry":"test",
            "runtime":"macro-agsdl-runtime/030","profile":"macro-agsdl-030-v1"},
        "agents":[],"entry":null,"scopes":[],"steps":[],"routes":[],"joins":[],"handlers":[],
        "graphlessSubmissionContracts":{"worker":"{}"}
    });
    let capture = StartCapture030 {
        identity: id.clone(),
        source: serde_json::from_value(source.clone()).unwrap(),
        versions: serde_json::from_value(plan["versions"].clone()).unwrap(),
        authored_source: document.to_string(),
        compiled_plan_json: plan.to_string(),
        registry_json: "{}".into(),
        private_capture_json: "{}".into(),
    };
    let request = EngineStartRequest {
        request_id: "start".into(),
        source: capture.source.clone(),
        profile: capture.versions.profile.clone(),
        entry: None,
        associations: Default::default(),
    };
    let start = host.begin_start().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    start.bind_capture_tx(&mut tx, &capture).await.unwrap();
    start.begin_commit(&request, &id, false).unwrap();
    let control = host.flow030().controls.lock().unwrap()["system"].clone();
    flow_store030::initialize_tx(
        &mut tx,
        control.as_ref(),
        &id,
        &source.to_string(),
        &capture.compiled_plan_json,
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO engine_start030_requests VALUES('start',?,'system','flow','snapshot','capture',?,?)")
        .bind(serde_json::to_string(&request).unwrap())
        .bind(serde_json::to_string(&capture).unwrap())
        .bind(json!({"identity":id,"enter":null}).to_string())
        .execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    start.commit_acknowledged(&request, &id);
    drop(start);
    (host, pool, id)
}

async fn reopen(pool: &SqlitePool) -> HostState {
    let host = HostState::new();
    crate::api::interrupt_previous_runs(pool).await.unwrap();
    host.recover_pending_stops(pool).await.unwrap();
    host
}

#[tokio::test]
async fn interrupted_empty_stop_confirms_original_and_alias() {
    for contract in ["agsdl-0.3.0", "agsdl-0.4.0"] {
        let (old, pool, _) = legacy_start(contract).await;
        for key in ["original", "alias"] {
            let ack = request_system_stop030(old.flow030(), &pool, &stop(key))
                .await
                .unwrap();
            assert!(ack.receipt().stopping && ack.receipt().verdict.is_none());
            assert_eq!(ack.receipt().flow_event_id.is_some(), key == "original");
        }
        drop(old);
        let tasks = StreamTasks::default();
        let host = reopen(&pool).await;
        for key in ["alias", "original"] {
            let retry = host.request_stop(&pool, &tasks, &stop(key)).await.unwrap();
            assert!(
                matches!(retry, PublicStopState::Confirmed { request_id } if request_id == key)
            );
        }
        assert!(
            matches!(host.ensure_stop(&pool, &tasks, "system").await.unwrap(),
            PublicStopState::Confirmed { request_id } if request_id == "alias")
        );
    }
}

#[tokio::test]
async fn interrupted_empty_stop_cannot_acquire_a_new_alias_after_recovery() {
    let (old, pool, _) = legacy_start("agsdl-0.4.0").await;
    request_system_stop030(old.flow030(), &pool, &stop("original"))
        .await
        .unwrap();
    drop(old);
    let host = reopen(&pool).await;
    let error = host
        .request_stop(&pool, &StreamTasks::default(), &stop("new"))
        .await
        .unwrap_err();
    assert_eq!(error.code, "RUNTIME_UNAVAILABLE");
    let retained: Vec<String> =
        sqlx::query_scalar("SELECT request_id FROM engine_flow030_system_stop_requests")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(retained, ["original"]);
}

#[tokio::test]
async fn interrupted_shutdown_after_delivery_still_requires_physical_evidence() {
    let (old, pool, id) = legacy_start("agsdl-0.4.0").await;
    let control = old.flow030().controls.lock().unwrap()["system"].clone();
    let delivery = FlowEvent030 {
        identity: id.clone(),
        event_id: "delivery".into(),
        expected_revision: "0".into(),
        kind: FlowEventKind030::Deliver {
            agent: "worker".into(),
            instance: Instance030::Shared,
            delivery: "queue".into(),
            message_json: "{}".into(),
            sender: "parent".into(),
        },
    };
    let mut tx = pool.begin().await.unwrap();
    flow_store030::apply_tx(&mut tx, control.as_ref(), &delivery)
        .await
        .unwrap();
    // The effect was claimed but no handoff or non-admission proof survived.
    let claim = sqlx::query("UPDATE engine_flow030_outbox SET status='uncertain'")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(claim.rows_affected(), 1);
    tx.commit().await.unwrap();
    let ack = request_shutdown_stop030(old.flow030(), &pool, &id)
        .await
        .unwrap();
    let request = stop(&ack.receipt().request_id);
    drop(old);
    let host = reopen(&pool).await;
    let result = host
        .request_stop(&pool, &StreamTasks::default(), &request)
        .await
        .unwrap();
    assert!(matches!(result, PublicStopState::Uncertain { .. }));
    assert!(host
        .flow030()
        .controls
        .lock()
        .unwrap()
        .contains_key("system"));
}
