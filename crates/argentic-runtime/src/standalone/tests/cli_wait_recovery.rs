//! Exact recovery boundaries without a timing race or a real provider.
use super::*;

async fn resumable(f: &Fixture) -> Host {
    let allowed = BTreeSet::from(["claude-code".to_owned()]);
    let config = peer(f, ClaudeCode);
    Host::open_resuming(
        HostOptions::new(&f.data, &f.workspace, &f.source, &f.policy, &f.digest),
        &allowed,
        |host| host.with_cli(ClaudeCode, config),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn only_an_unclaimed_route_can_continue_the_same_completed_cli_work() {
    for (attested, fault) in [
        (false, None),
        (true, None),
        (false, Some("uncertain")),
        (true, Some("source")),
        (true, Some("terminal")),
    ] {
        let mut doc = workflow(ClaudeCode);
        doc["contract"] = json!("agsdl-0.7.0");
        let steps = &mut doc["flow"]["steps"];
        steps["read"]["prompt"] = json!("Draft");
        steps["read"]["next"] = json!("delay");
        steps["delay"] = json!({"type":"wait","durationMs":1200,"next":"again"});
        steps["again"] = json!({"type":"agent","agent":"worker","instance":"new","prompt":"Fresh instance","next":[]});
        let f = Fixture::new(&doc.to_string());
        let before = resumable(&f).await;
        let runtime = before.engine.flow030();
        let gap = runtime.install_operator_test_hook(if attested {
            "route.source.committed"
        } else {
            "route.source.selected"
        });
        let run = start_cli(&before, &[ClaudeCode]).await;
        tokio::time::timeout(WAIT_FOR, gap.reached()).await.unwrap();
        runtime
            .supervisors
            .crash_operator_fixture(&run.receipt.identity.system_start_id)
            .await;
        let (sources, pending): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM engine_flow030_route_source_attestations),
             (SELECT count(*) FROM engine_flow030_outbox o JOIN engine_flow030_events e USING(system_id,invocation_id,event_id)
               WHERE o.status='pending' AND o.effect_json ->> '$.kind.kind'='prepareRoute'
               AND e.event_id LIKE 'work030:terminal:%')",
        ).fetch_one(&before.pool).await.unwrap();
        assert_eq!((sources, pending), (i64::from(attested), 1));
        if let Some(fault) = fault {
            let mut db = before.pool.acquire().await.unwrap();
            let sql = match fault {
                "uncertain" => "UPDATE engine_flow030_outbox SET status='uncertain' WHERE status='pending'",
                "source" => {
                    sqlx::query("DROP TRIGGER engine_flow030_route_source_immutable").execute(&mut *db).await.unwrap();
                    "UPDATE engine_flow030_route_source_attestations SET source_json='{}'"
                }
                "terminal" => "UPDATE engine_flow030_events SET receipt_json=json_set(receipt_json,'$.revision','99') WHERE event_id LIKE 'work030:terminal:%'",
                _ => unreachable!(),
            };
            let changed = sqlx::query(sql).execute(&mut *db).await.unwrap();
            assert_eq!(changed.rows_affected(), 1);
            if fault == "source" {
                sqlx::query("CREATE TRIGGER engine_flow030_route_source_immutable BEFORE UPDATE ON engine_flow030_route_source_attestations BEGIN SELECT RAISE(ABORT,'immutable native route source'); END")
                    .execute(&mut *db).await.unwrap();
            }
        }
        before.pool.close().await;
        drop(before);
        let mut after = resumable(&f).await;
        assert_eq!(
            after.runs().await.unwrap()[0].interrupted,
            fault.is_some(),
            "{attested}, {fault:?}"
        );
        if fault.is_none() {
            // The original agent and the wait now belong to two previous
            // owners. A third must wake the wait with the original output.
            until(async || {
                sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS(SELECT 1 FROM engine_flow030_runs r, json_each(r.state_json,'$.waits'))",
                )
                .fetch_one(&after.pool)
                .await
                .unwrap()
            }).await;
            after
                .engine
                .flow030()
                .supervisors
                .crash_operator_fixture(&run.receipt.identity.system_start_id)
                .await;
            after.pool.close().await;
            drop(after);
            after = resumable(&f).await;
            let state = finish(&after, &run).await;
            assert_eq!(state["verdict"], "succeeded", "{state}");
        }
        let (owners, works): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM engine_flow030_previous_owners),
                    (SELECT count(*) FROM engine_flow030_work_admissions)",
        )
        .fetch_one(&after.pool)
        .await
        .unwrap();
        assert_eq!(
            (owners, works),
            if fault.is_some() { (0, 1) } else { (2, 2) }
        );
        close(&after).await;
    }
}

async fn answer_for(host: &Host, run: &RetainedStart030) -> HumanSubmission {
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    until(async || open_approval(host, &scope).await.is_some()).await;
    let request = open_approval(host, &scope).await.unwrap();
    HumanSubmission {
        answer_id: Some("review".into()),
        scope,
        request_id: request.id,
        expected_revision: request.revision,
        answer: api::HumanAnswer030::Approval {
            choice: "yes".into(),
            comment: "Approved".into(),
        },
    }
}

async fn corrupt_approval(host: &Host, fault: &str) {
    let (trigger,sql) = match fault {
        "receipt" => (Some("engine_flow030_clock_ticket_immutable"), "UPDATE engine_flow030_clock_events SET ticket_json=json_set(ticket_json,'$.eventJson',json_set(ticket_json ->> '$.eventJson','$.event.extra',1)) WHERE output_json IS NULL"),
        "payload" => (Some("engine_flow030_human_payload_immutable"), "UPDATE engine_flow030_human_requests SET payload_json=json_set(payload_json,'$.title','Unrelated')"),
        "legacy" => (Some("engine_flow030_handoff_immutable"),
            "UPDATE engine_flow030_handoffs SET receipt_json=json_remove(receipt_json,'$.approvalStartedAtMs')
             WHERE json_type(receipt_json,'$.approvalStartedAtMs')='text'"),
        "receipt_time" => (Some("engine_flow030_handoff_immutable"),
            "UPDATE engine_flow030_handoffs SET receipt_json=json_set(receipt_json,'$.approvalStartedAtMs','1')
             WHERE json_type(receipt_json,'$.approvalStartedAtMs')='text'"),
        "shifted" => (Some("engine_flow030_handoff_clock_immutable"),
            "UPDATE engine_flow030_handoff_clock SET started_ms=started_ms-1
             WHERE start_effect_id=(SELECT effect_id FROM engine_flow030_outbox WHERE effect_json ->> '$.kind.step[0]'='gate')"),
        "backdated" => (Some("engine_flow030_handoff_clock_immutable"),
            "UPDATE engine_flow030_handoff_clock SET started_ms='1'
             WHERE start_effect_id=(SELECT effect_id FROM engine_flow030_outbox WHERE effect_json ->> '$.kind.step[0]'='gate')"),
        "attempt" => (Some("engine_flow030_clock_work_immutable"), "UPDATE engine_flow030_clock_works SET work_json=json_set(work_json,'$.providerAttemptId','unrelated') WHERE kind='agent'"),
        "origin" => (Some("engine_flow030_human_submission_immutable"), "UPDATE engine_flow030_human_submissions SET origin='synthetic-person'"),
        "submission" => (Some("engine_flow030_human_submission_immutable"), "UPDATE engine_flow030_human_submissions SET answer_json=json_set(answer_json,'$.comment','Different')"),
        "reserved" => (None, "UPDATE engine_flow030_human_requests SET delivery='reserved'"),
        "uncertain" => (None, "UPDATE engine_flow030_outbox SET status='uncertain' WHERE status='pending'"),
        _ => unreachable!(),
    };
    let mut tx = host.pool.begin().await.unwrap();
    let restore = if let Some(name) = trigger {
        let ddl: String =
            sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?")
                .bind(name)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TRIGGER {name}")))
            .execute(&mut *tx)
            .await
            .unwrap();
        Some(ddl)
    } else {
        None
    };
    let changed = sqlx::query(sql).execute(&mut *tx).await.unwrap();
    assert_eq!(changed.rows_affected(), 1);
    if matches!(fault, "legacy" | "receipt_time") {
        let changed = sqlx::query(
            "UPDATE engine_flow030_outbox AS o SET settlement_json=(
                SELECT receipt_json FROM engine_flow030_handoffs h WHERE h.effect_id=o.effect_id)
             WHERE json_type(settlement_json,'$.approvalStartedAtMs')='text'",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        assert_eq!(changed.rows_affected(), 1);
    }
    if let Some(ddl) = restore {
        sqlx::query(sqlx::AssertSqlSafe(ddl))
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
}

async fn approval_boundary(point: &'static str, fault: Option<&str>) {
    let legacy = point == "approval.legacy";
    let point = if legacy { "approval.admission" } else { point };
    let mut doc = workflow(ClaudeCode);
    doc["contract"] = json!("agsdl-0.7.0");
    let prior = matches!(point, "approval.admission" | "clock.reserved" | "clock.ack");
    doc["flow"]["entry"] = json!(if prior { "first" } else { "gate" });
    let steps = &mut doc["flow"]["steps"];
    steps["read"]["prompt"] = json!("Draft");
    if prior {
        steps["first"] = steps["read"].clone();
        steps["first"]["next"] = json!("gate");
    }
    steps["gate"] = json!({"type":"approval","title":"Review","description":"Draft","timeoutMs":86400000,"next":{"yes":"delay","no":[]}});
    steps["delay"] = json!({"type":"wait","durationMs":20,"next":"read"});
    let f = Fixture::new(&doc.to_string());
    let before = resumable(&f).await;
    let runtime = before.engine.flow030();
    let answered = point.starts_with("clock.");
    let mut gap = (!answered).then(|| runtime.install_operator_test_hook(point));
    let run = start_cli(&before, &[ClaudeCode]).await;
    let system = &run.receipt.identity.system_start_id;
    let mut pending = None;
    if answered {
        let answer = answer_for(&before, &run).await;
        // A request row becomes visible before its first pure calculation
        // ends. Wait for that writer before observing the answer transaction.
        let broker = runtime
            .humans
            .existing_broker(&run.receipt.identity)
            .await
            .unwrap();
        let _operation = broker.operation.lock().await;
        runtime.supervisors.crash_operator_fixture(system).await;
        gap = Some(runtime.install_operator_test_hook(point));
        pending = Some(Box::pin(before.submit_person(answer)));
    }
    let gap = gap.unwrap();
    tokio::time::timeout(WAIT_FOR, async {
        if let Some(answer) = pending.as_mut() {
            tokio::select! {
                _=gap.reached()=>(),
                r=answer=>panic!("expected a pending {point}, got {r:?}"),
            }
        } else {
            gap.reached().await;
        }
    })
    .await
    .unwrap();
    if !answered {
        runtime.supervisors.crash_operator_fixture(system).await;
    }
    drop(pending);
    let status:(Option<String>,Option<String>,Option<String>,i64)=sqlx::query_as(
        "SELECT (SELECT request_id FROM engine_flow030_human_requests),
                (SELECT ticket_json ->> '$.eventJson' ->> '$.event.kind' FROM engine_flow030_clock_events WHERE output_json IS NULL),
                (SELECT delivery FROM engine_flow030_human_requests),
                (SELECT count(*) FROM engine_flow030_human_resolution_proofs)"
    ).fetch_one(&before.pool).await.unwrap();
    assert_eq!(
        status.0.is_some(),
        !matches!(point, "approval.claim" | "approval.admission")
    );
    assert_eq!(
        status.1.as_deref(),
        match point {
            "clock.reserved" => Some("approvalAnswer"),
            "approval.clock.ack" => Some("approval"),
            _ => None,
        }
    );
    assert_eq!(status.2.as_deref(), status.0.as_ref().map(|_| "pending"));
    assert_eq!(status.3, i64::from(point == "clock.ack"));
    if point != "approval.claim" {
        let effect:String=sqlx::query_scalar("SELECT effect_id FROM engine_flow030_outbox WHERE effect_json ->> '$.kind.step[0]'='gate'").fetch_one(&before.pool).await.unwrap();
        before
            .tasks
            .cancel_owned(&format!("flow030:{system}:{effect}"))
            .await
            .unwrap();
    }
    if point == "approval.admission" {
        let (receipt, origin): (String, String) = sqlx::query_as(
            "SELECT h.receipt_json ->> '$.approvalStartedAtMs', c.started_ms
             FROM engine_flow030_handoffs h JOIN engine_flow030_handoff_clock c
               ON c.start_effect_id=h.effect_id WHERE h.receipt_json ->> '$.workAttempt' IS NULL",
        )
        .fetch_one(&before.pool)
        .await
        .unwrap();
        assert_eq!(receipt, origin);
        if legacy {
            corrupt_approval(&before, "legacy").await;
        }
    }
    if let Some(fault) = fault {
        corrupt_approval(&before, fault).await;
    }
    before.pool.close().await;
    drop(before);
    let after = resumable(&f).await;
    assert_eq!(
        after.runs().await.unwrap()[0].interrupted,
        fault.is_some(),
        "{point} {fault:?}"
    );
    if fault.is_none() {
        if !answered {
            let answer = answer_for(&after, &run).await;
            if let Some(expected) = &status.0 {
                assert_eq!(&answer.request_id, expected);
            }
            after.submit_person(answer).await.unwrap();
        }
        let state = finish(&after, &run).await;
        assert_eq!(state["verdict"], "succeeded", "{state}");
        let query = api::RuntimeProjectionQuery030 {
            system_start_id: system.clone(),
            source: run.capture.source.clone(),
            snapshot_id: None,
        };
        assert_eq!(
            after.verify(&query).await.unwrap().status,
            crate::standalone::ReplayStatus::Consistent
        );
    }
    let counts: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM engine_flow030_previous_owners),
                (SELECT count(*) FROM engine_flow030_work_admissions),
                (SELECT count(*) FROM engine_flow030_human_requests),
                (SELECT count(*) FROM engine_flow030_human_submissions)",
    )
    .fetch_one(&after.pool)
    .await
    .unwrap();
    assert_eq!(
        counts,
        if fault.is_some() {
            (
                0,
                i64::from(prior),
                i64::from(status.0.is_some()),
                i64::from(answered),
            )
        } else {
            (1, i64::from(prior) + 1, 1, 1)
        }
    );
    close(&after).await;
}

#[tokio::test]
async fn recover_an_external_graph_before_publishing_its_first_approval() {
    for point in ["approval.claim", "approval.admission", "approval.clock.ack"] {
        approval_boundary(point, None).await;
    }
}

#[tokio::test]
async fn an_unpublished_approval_needs_its_original_handoff_time() {
    approval_boundary("approval.admission", Some("shifted")).await;
    approval_boundary("approval.legacy", None).await;
    approval_boundary("approval.legacy", Some("backdated")).await;
}

#[tokio::test]
async fn recover_an_approval_answer_only_while_it_has_not_been_delivered() {
    for point in ["clock.reserved", "clock.ack"] {
        approval_boundary(point, None).await;
    }
}

#[tokio::test]
async fn reject_an_inconsistent_or_already_reserved_approval_before_adopting() {
    for (point, fault) in [
        ("approval.claim", "uncertain"),
        ("approval.clock.ack", "payload"),
        ("approval.clock.ack", "receipt"),
        ("clock.reserved", "receipt"),
        ("clock.reserved", "submission"),
        ("clock.ack", "attempt"),
        ("clock.ack", "origin"),
        ("clock.ack", "payload"),
        ("clock.ack", "reserved"),
    ] {
        approval_boundary(point, Some(fault)).await;
    }
}

#[tokio::test]
async fn the_clock_of_a_consumed_approval_still_has_to_match_its_receipt() {
    let mut doc = workflow(ClaudeCode);
    doc["contract"] = json!("agsdl-0.7.0");
    doc["flow"]["entry"] = json!("gate");
    let steps = &mut doc["flow"]["steps"];
    steps["gate"] = json!({"type":"approval","title":"Review","timeoutMs":86400000,"next":{"yes":"delay","no":[]}});
    steps["delay"] = json!({"type":"wait","durationMs":86400000,"next":"read"});
    let f = Fixture::new(&doc.to_string());
    let before = resumable(&f).await;
    let run = start_cli(&before, &[ClaudeCode]).await;
    before
        .submit_person(answer_for(&before, &run).await)
        .await
        .unwrap();
    until(async || {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM engine_flow030_runs r, json_each(r.state_json,'$.waits'))",
        )
        .fetch_one(&before.pool)
        .await
        .unwrap()
    })
    .await;
    before
        .engine
        .flow030()
        .supervisors
        .crash_operator_fixture(&run.receipt.identity.system_start_id)
        .await;
    // The outbox and the handoff agree with one another but disagree
    // with the independent native clock and its approved decision.
    corrupt_approval(&before, "receipt_time").await;
    before.pool.close().await;
    drop(before);
    let after = resumable(&f).await;
    assert!(after.runs().await.unwrap()[0].interrupted);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_previous_owners")
        .fetch_one(&after.pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    close(&after).await;
}
