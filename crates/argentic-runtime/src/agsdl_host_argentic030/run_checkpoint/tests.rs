use super::*;
use serde_json::json;

#[test]
fn only_resolved_native_conversations_in_a_wait_graph_need_a_shared_checkpoint() {
    let mut plan: FlowPlan030 = serde_json::from_str(include_str!(
        "../../../tests/fixtures/agsdl030_compiled_plan.json"
    ))
    .unwrap();
    plan.versions.contract = argentic_core::AGSDL_070.into();
    plan.agents = vec![
        json!({"agentName":"worker","harness":"argentic"}),
        json!({"agentName":"other","harness":"codex"}),
    ];
    let mut work = plan
        .steps
        .iter()
        .find(|s| s.r#type == "agent")
        .unwrap()
        .clone();
    work.instance = Some(Instance030::New);
    plan.steps = vec![work.clone()];
    assert!(!required(&plan));
    let mut wait = plan.steps[0].clone();
    wait.r#type = "wait".into();
    plan.steps.push(wait);
    assert!(required(&plan));
    plan.steps[0].instance = Some(Instance030::Shared);
    plan.steps.push(plan.steps[0].clone());
    work.agent = Some("other".into());
    plan.steps.push(work);
    assert!(!required(&plan));
    plan.steps[2].instance = Some(Instance030::Named {
        name: "second".into(),
    });
    assert!(required(&plan));
    plan.steps[2].instance = Some(Instance030::Shared);
    plan.steps[3].instance = Some(Instance030::Shared);
    plan.agents[1]["harness"] = json!("argentic");
    assert!(required(&plan));
    plan.versions.contract = argentic_core::AGSDL_040.into();
    assert!(!required(&plan));
}

async fn fixture() -> SqlitePool {
    let pool = crate::sqlite::memory().await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO engine_flow030_runs VALUES(
           'registry-system','registry-flow','registry-snapshot','registry-capture','{}','{}','{}');
         INSERT INTO engine_flow030_owners SELECT system_id,invocation_id,snapshot_id,epoch,
           'registry-owner','registry-generation','live',hex(zeroblob(32)) FROM engine_flow030_runs;
         INSERT INTO engine_flow030_events SELECT system_id,invocation_id,'seed','{}','{}',NULL FROM engine_flow030_runs;
         INSERT INTO engine_flow030_outbox SELECT system_id,invocation_id,'registry-start','seed','{}',
           owner_epoch,'settled','{}' FROM engine_flow030_owners;
         INSERT INTO engine_flow030_outbox SELECT system_id,invocation_id,'old-start','seed','{}',
           'old-owner','settled','{}' FROM engine_flow030_owners;
         INSERT INTO engine_flow030_work_admissions SELECT system_id,invocation_id,'registry-work',
           'registry-start',owner_epoch,generation,capture_sha256,'{}','{}','{}','{}' FROM engine_flow030_owners;
         INSERT INTO engine_flow030_work_admissions SELECT system_id,invocation_id,'old-work',
           'old-start','old-owner','old-generation',capture_sha256,'{}','{}','{}','{}' FROM engine_flow030_owners;",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool
}

#[tokio::test]
async fn the_last_writer_must_cover_every_admission_even_across_an_owner_change() {
    let pool = fixture().await;
    let work = FlowWorkAttempt030::registry_fixture030("current-attempt");
    let id = work.identity();
    let mut db = pool.acquire().await.unwrap();
    let mut attempts = BTreeMap::new();
    assert!(verified(&mut db, id, &attempts).await.unwrap().is_none());
    let old = Binding {
        identity: id,
        activation: "old-work",
        owner: "old-owner",
        generation: "old-generation",
        start: "old-start",
        attempt: "old-attempt",
    };
    // Another native work held a reservation when the older work finished.
    sqlx::query("INSERT INTO engine_argentic_run_checkpoints VALUES(?,?,?,1,NULL,?)")
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(old.activation)
        .bind(old.digest(1, None).unwrap())
        .execute(&mut *db)
        .await
        .unwrap();
    assert!(verified(&mut db, id, &attempts).await.is_err());
    attempts.insert(old.activation.into(), old.attempt.into());
    assert!(verified(&mut db, id, &attempts).await.is_err());
    attempts.insert(
        work.work().activation_id.clone(),
        work.provider_attempt_id().into(),
    );
    let budget = serde_json::from_value::<RunRequestCheckpoint>(json!({
        "limit":7,"remaining":0,"chargedTokens":u64::MAX
    }))
    .unwrap()
    .restore(7)
    .unwrap();
    stage(&pool, &work, &budget).await.unwrap();
    assert!(stage(&pool, &work, &budget).await.is_err());
    let recovered = verified(&mut db, id, &attempts)
        .await
        .unwrap()
        .unwrap()
        .restore(7)
        .unwrap();
    assert_eq!(recovered.remaining(), 0);
    assert_eq!(recovered.charged_tokens(), u64::MAX);
    let mut other_capture = id.clone();
    other_capture.epoch.push('2');
    assert!(verified(&mut db, &other_capture, &attempts).await.is_err());
    attempts.insert(old.activation.into(), "wrong-attempt".into());
    assert!(verified(&mut db, id, &attempts).await.is_err());
    attempts.insert(old.activation.into(), old.attempt.into());
    sqlx::raw_sql(
        "DROP TRIGGER engine_argentic_run_checkpoints_immutable;
         UPDATE engine_argentic_run_checkpoints SET budget_json=(
           SELECT budget_json FROM engine_argentic_run_checkpoints WHERE ordinal=2
         ) WHERE ordinal=1;",
    )
    .execute(&mut *db)
    .await
    .unwrap();
    assert!(verified(&mut db, id, &attempts).await.is_err());
    // Even a valid final receipt cannot cover a gap in the ordinals.
    sqlx::raw_sql(
        "DROP TRIGGER engine_argentic_run_checkpoints_retained;
         DELETE FROM engine_argentic_run_checkpoints WHERE ordinal=1;",
    )
    .execute(&mut *db)
    .await
    .unwrap();
    attempts.remove(old.activation);
    assert!(verified(&mut db, id, &attempts).await.is_err());
}

#[tokio::test]
async fn a_revoked_writer_cannot_leave_a_balance() {
    let pool = fixture().await;
    let work = FlowWorkAttempt030::registry_fixture030("revoked");
    sqlx::query("UPDATE engine_flow030_owners SET status='revoked'")
        .execute(&pool)
        .await
        .unwrap();
    assert!(stage(&pool, &work, &RunRequestBudget::default())
        .await
        .is_err());
    let mut db = pool.acquire().await.unwrap();
    assert!(verified(&mut db, work.identity(), &BTreeMap::new())
        .await
        .unwrap()
        .is_none());
}
