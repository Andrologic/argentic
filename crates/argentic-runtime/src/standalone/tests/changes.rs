use super::{
    observation_benchmark::{await_verdict, next_approval},
    *,
};
use std::time::Duration;

async fn waiting(f: &Fixture) -> (Host, api::RuntimeProjectionQuery030, HumanSubmission) {
    let host = f.open().await.unwrap();
    let started = host.start("start".into(), entry(), false).await.unwrap();
    let query = api::RuntimeProjectionQuery030 {
        system_start_id: started.receipt.identity.system_start_id,
        source: started.capture.source,
        snapshot_id: None,
    };
    let (request_id, expected_revision) = next_approval(&host.pool, &query.system_start_id).await;
    let input = HumanSubmission {
        answer_id: Some("review".into()),
        scope: persistence::public030::HumanScope030 {
            system_start_id: query.system_start_id.clone(),
            source: query.source.clone(),
        },
        request_id,
        expected_revision,
        answer: api::HumanAnswer030::Approval {
            choice: "yes".into(),
            comment: "Never send this content in a delta".into(),
        },
    };
    (host, query, input)
}

#[tokio::test]
async fn answering_requires_the_captured_source_and_verified_plan() {
    let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", "agsdl-0.7.0"));
    let (host, query, input) = waiting(&f).await;
    let mut foreign = input.clone();
    foreign.scope.source.owner.project_id = "foreign".into();
    let error = host.submit_person(foreign).await.unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.pointer.as_str()),
        ("CORRELATION", "humanClock")
    );

    // Keep the supervisor from observing the temporary change and retiring the run.
    let runtime = host.engine.flow030();
    let pass = runtime.install_operator_test_hook("supervisor.pass");
    runtime.supervisors.wake(&query.system_start_id);
    tokio::time::timeout(Duration::from_secs(5), pass.reached())
        .await
        .unwrap();

    // The broker checks the capture, but only the admission read also checks
    // the separately retained plan. Change its bytes without changing the JSON.
    sqlx::raw_sql(
        "DROP TRIGGER engine_flow030_capture_immutable;
         UPDATE engine_flow030_runs SET plan_json=plan_json || ' '",
    )
    .execute(&host.pool)
    .await
    .unwrap();
    let error = host.submit_person(input.clone()).await.unwrap_err();
    assert_eq!(error.code, "AUTHORITY");
    let submissions: i64 =
        sqlx::query_scalar("SELECT count(*) FROM engine_flow030_human_submissions")
            .fetch_one(&host.pool)
            .await
            .unwrap();
    assert_eq!(submissions, 0);

    sqlx::query("UPDATE engine_flow030_runs SET plan_json=substr(plan_json,1,length(plan_json)-1)")
        .execute(&host.pool)
        .await
        .unwrap();
    pass.release();
    host.submit_person(input).await.unwrap();
    await_verdict(&host.pool, &query.system_start_id).await;
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn replay_backpressure_keeps_observation_and_answers_available() {
    let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", "agsdl-0.7.0"));
    let (host, query, input) = waiting(&f).await;
    let slot = host.replay_slot.try_acquire().unwrap();
    assert_eq!(
        host.verify(&query).await.unwrap_err().kind(),
        api::HostErrorCode::ReplayBusy
    );
    let before = host.changes(&query, None).await.unwrap();
    host.submit_person(input).await.unwrap();
    await_verdict(&host.pool, &query.system_start_id).await;
    drop(slot);
    host.engine
        .flow030()
        .supervisors
        .wait(&query.system_start_id)
        .await
        .unwrap();
    let report = host.verify(&query).await.unwrap();
    assert_eq!(report.scope, before.cursor.scope);
    assert_eq!(report.status, ReplayStatus::Consistent);
    assert_eq!(report.verdict.as_deref(), Some("succeeded"));
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn observes_committed_decisions_once_across_clients_and_restart() {
    let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", "agsdl-0.4.0"));
    let (host, query, input) = waiting(&f).await;
    let mut observer = host.subscribe(query.clone(), None);
    let initial = observer.next(Duration::ZERO).await.unwrap();
    let snapshot = initial.snapshot.unwrap();
    assert_eq!(snapshot.reason, SnapshotReason::Initial);
    assert_eq!(initial.cursor.scope, snapshot.projection.scope);
    assert_eq!(snapshot.humans.requests[0].id, input.request_id);
    assert!(snapshot.projection.verdict.is_none());
    assert!(initial.changes.is_empty());
    assert!(!initial.has_more);
    let (next, answer) = tokio::join!(
        observer.next(Duration::from_secs(8)),
        host.submit_person(input.clone())
    );
    let receipt = answer.unwrap();
    let next = next.unwrap();
    assert!(!next.changes.is_empty());
    assert!(next.snapshot.is_none());
    await_verdict(&host.pool, &query.system_start_id).await;
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
    drop(host);

    let host = f.open().await.unwrap();
    assert_eq!(host.submit_person(input.clone()).await.unwrap(), receipt);
    let replay = host.changes(&query, Some(&initial.cursor)).await.unwrap();
    assert!(replay.snapshot.is_none());
    assert!(replay.changes.starts_with(&next.changes));
    assert!(!replay.has_more);
    assert!(!serde_json::to_string(&replay)
        .unwrap()
        .contains("Never send"));
    for kind in [ChangeKind::AnswerSubmitted, ChangeKind::AnswerDecided] {
        let changes: Vec<_> = replay.changes.iter().filter(|c| c.kind == kind).collect();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].request_id.as_ref(), Some(&input.request_id));
    }
    assert!(replay
        .changes
        .iter()
        .any(|c| c.kind == ChangeKind::Completed && c.activation_id.is_some()));
    let final_snapshot = host.changes(&query, None).await.unwrap();
    assert_eq!(final_snapshot.cursor, replay.cursor);
    let final_snapshot = final_snapshot.snapshot.unwrap();
    assert_eq!(
        final_snapshot.projection,
        host.projection(query.clone(), None).await.unwrap()
    );
    assert_eq!(
        final_snapshot.humans,
        host.humans(input.scope, None).await.unwrap()
    );
    assert!(final_snapshot.projection.verdict.is_some());
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn bounded_backlog_resets_old_or_replaced_positions_and_rejects_another_scope() {
    let f = Fixture::new(WAIT);
    let (host, query, _) = waiting(&f).await;
    host.shutdown(std::slice::from_ref(&query.system_start_id))
        .await
        .unwrap();
    let initial = host.changes(&query, None).await.unwrap().cursor;
    let append = |count: i64| {
        sqlx::query(
            "WITH RECURSIVE ticks(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ticks WHERE n<?)
         INSERT INTO engine_run_change_input(system_id,kind) SELECT ?, 'work' FROM ticks",
        )
        .bind(count)
        .bind(&query.system_start_id)
    };
    append(257).execute(&host.pool).await.unwrap();
    let mut cursor = initial.clone();
    for size in [128, 128, 1] {
        let page = host.changes(&query, Some(&cursor)).await.unwrap();
        assert_eq!(page.has_more, size != 1);
        assert_eq!(page.changes.len(), size);
        let seq: u64 = cursor.sequence.parse().unwrap();
        for (i, c) in page.changes.iter().enumerate() {
            assert_eq!(c.sequence, (seq + i as u64 + 1).to_string());
            assert!(c.recorded_at_ms.parse::<u64>().unwrap() > 0);
        }
        assert_eq!(page.cursor.sequence, page.changes.last().unwrap().sequence);
        cursor = page.cursor;
    }
    let mut invalid = cursor.clone();
    invalid.scope.system_start_id = "another".into();
    assert_eq!(
        host.changes(&query, Some(&invalid)).await.unwrap_err().code,
        "CORRELATION"
    );
    invalid = cursor.clone();
    invalid.sequence.insert(0, '0');
    assert_eq!(
        host.changes(&query, Some(&invalid)).await.unwrap_err().code,
        "CONFLICT"
    );
    let mut foreign = query.clone();
    foreign.snapshot_id = Some("another".into());
    assert_eq!(
        host.changes(&foreign, None).await.unwrap_err().code,
        "CORRELATION"
    );
    invalid = cursor.clone();
    invalid.stamp = "other-branch".into();
    let reset = host.changes(&query, Some(&invalid)).await.unwrap();
    assert_eq!(reset.snapshot.unwrap().reason, SnapshotReason::Replaced);
    assert_eq!(reset.cursor, cursor);
    append(4095).execute(&host.pool).await.unwrap();
    let reset = host.changes(&query, Some(&initial)).await.unwrap();
    assert_eq!(reset.snapshot.unwrap().reason, SnapshotReason::Expired);
    assert!(reset.changes.is_empty());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM engine_run_changes")
            .fetch_one(&host.pool)
            .await
            .unwrap(),
        4096
    );
    assert!(host.changes(&query, Some(&cursor)).await.unwrap().has_more);
    host.close().await.unwrap();
}

#[tokio::test]
async fn rollback_heartbeat_and_cancelled_wait_keep_the_previous_cursor() {
    let f = Fixture::new(WAIT);
    let (host, query, _) = waiting(&f).await;
    host.shutdown(std::slice::from_ref(&query.system_start_id))
        .await
        .unwrap();
    let cursor = host.changes(&query, None).await.unwrap().cursor;
    let mut observer = host.subscribe(query.clone(), Some(cursor.clone()));
    let mut tx = host.pool.begin().await.unwrap();
    let change = "INSERT INTO engine_run_change_input(system_id,kind) VALUES (?, 'diagnostic')";
    sqlx::query(change)
        .bind(&query.system_start_id)
        .execute(&mut *tx)
        .await
        .unwrap();
    let heartbeat = observer.next(Duration::from_millis(20)).await.unwrap();
    assert_eq!(heartbeat.cursor, cursor);
    assert!(heartbeat.changes.is_empty());
    tx.rollback().await.unwrap();
    assert_eq!(
        observer
            .next(Duration::from_secs(31))
            .await
            .unwrap_err()
            .code,
        "INPUT_LIMIT"
    );
    assert!(tokio::time::timeout(
        Duration::from_millis(30),
        observer.next(Duration::from_secs(10))
    )
    .await
    .is_err());
    sqlx::query(change)
        .bind(&query.system_start_id)
        .execute(&host.pool)
        .await
        .unwrap();
    let next = observer.next(Duration::ZERO).await.unwrap();
    assert_eq!(next.changes.len(), 1);
    assert_eq!(next.changes[0].kind, ChangeKind::Diagnostic);
    assert_eq!(
        next.cursor.sequence,
        (cursor.sequence.parse::<u64>().unwrap() + 1).to_string()
    );
    host.close().await.unwrap();
}
