//! Exercise both sides of the route source transaction with a real executor.
use super::*;

async fn reopen(f: &Fixture, url: &str) -> Host {
    Host::open_resuming(
        HostOptions::new(&f.data, &f.workspace, &f.source, &f.policy, &f.digest),
        &opt_in(),
        |host| host.with_argentic(serde_json::from_value(config(url, None)).unwrap()),
    )
    .await
    .unwrap()
}

fn conversation(named: bool, nested: bool) -> Value {
    let mut doc = document();
    doc["contract"] = json!("agsdl-0.7.0");
    doc["flow"]["steps"] = json!({
        "read":{"type":"agent","agent":"worker","prompt":"First request","next":"delay"},
        "delay":{"type":"wait","durationMs":1200,"next":"again"},
        "again":{"type":"agent","agent":"worker","prompt":"Second request","next":[]}
    });
    if named {
        for step in ["read", "again"] {
            doc["flow"]["steps"][step]["instance"] = json!("alpha");
        }
    }
    if nested {
        let mut read = doc["flow"]["steps"]["read"].take();
        read["next"] = json!({"output":"ready"});
        doc["flow"]["steps"]["read"] =
            json!({"type":"compose","composition":"outer","next":{"done":"delay"}});
        doc["compositions"] = json!({
            "outer":{"entry":"collect","outputs":["done"],"steps":{
                "collect":{"type":"compose","composition":"inner","next":{"ready":{"output":"done"}}}
            }},
            "inner":{"entry":"read","outputs":["ready"],"steps":{"read":read}}
        });
    }
    doc
}

#[tokio::test]
async fn recover_only_an_unclaimed_continuous_result_with_matching_history_and_source() {
    for (attested, named, nested, fault) in [
        (false, false, false, None),
        (true, true, false, None),
        (true, true, true, None),
        (true, false, false, Some("source")),
        (false, true, false, Some("uncertain")),
        (true, true, true, Some("terminal")),
    ] {
        let mut server = Server::start().await;
        let url = server.base_url.clone();
        exercise(
            &conversation(named, nested),
            &opt_in(),
            async |f: &Fixture| reopen(f, &url).await,
            Some(&mut server),
            attested,
            fault,
        )
        .await;
    }
}

#[tokio::test]
async fn a_deferred_result_leaving_nested_compositions_keeps_its_provenance_at_wake() {
    for fault in [None, Some("pending"), Some("consumed")] {
        let mut doc = conversation(true, true);
        doc["flow"]["steps"]["delay"]["durationMs"] = json!(1);
        let f = Fixture::new(&doc.to_string());
        let mut server = Server::start().await;
        let before = reopen(&f, &server.base_url).await;
        let run = start(&before).await;
        let id = &run.receipt.identity;
        let control = |action, key: &str| api::OperatorRequest {
            scope: api::RuntimeProjectionScope030 {
                system_start_id: id.system_start_id.clone(),
                snapshot_id: id.snapshot_id.clone(),
                source: run.capture.source.clone(),
            },
            request_id: key.into(),
            action,
        };
        let request = server.next().await;
        before
            .control_run(control(api::OperatorAction::PauseRun, "pause"))
            .await
            .unwrap();
        submit_done(request);
        until(async || {
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM engine_flow030_runs r, json_each(r.state_json,'$.activations') a
                       WHERE a.value ->> '$.phase'='deferred')
                  AND NOT EXISTS(SELECT 1 FROM engine_flow030_clock_controls WHERE joined=0)",
            ).fetch_one(&before.pool).await.unwrap()
        }).await;
        let crash = async |host: Host| {
            host.engine
                .flow030()
                .supervisors
                .crash_operator_fixture(&id.system_start_id)
                .await;
            host.pool.close().await;
        };
        crash(before).await;

        let resumed = reopen(&f, &server.base_url).await;
        let wake = resumed
            .engine
            .flow030()
            .install_nth_operator_test_hook("route.source.committed", 2);
        resumed
            .control_run(control(api::OperatorAction::ResumeRun, "resume"))
            .await
            .unwrap();
        tokio::time::timeout(WAIT_FOR, wake.reached())
            .await
            .unwrap();
        if let Some(status) = fault {
            let mut db = resumed.pool.acquire().await.unwrap();
            sqlx::query("DROP TRIGGER engine_flow030_route_source_immutable")
                .execute(&mut *db)
                .await
                .unwrap();
            // Use another real event of this work, preserving the foreign key.
            let changed = sqlx::query(
                "UPDATE engine_flow030_route_source_attestations AS s SET work_event_id=(
                    SELECT event_id FROM engine_flow030_work_events w
                     WHERE w.system_id=s.system_id AND w.invocation_id=s.invocation_id
                       AND w.event_id<>s.work_event_id ORDER BY w.rowid LIMIT 1)
                 WHERE preparation_effect_id IN (SELECT effect_id FROM engine_flow030_outbox
                     WHERE status=? AND effect_json ->> '$.kind.kind'='prepareRoute')",
            )
            .bind(if status == "pending" {
                "pending"
            } else {
                "settled"
            })
            .execute(&mut *db)
            .await
            .unwrap();
            assert_eq!(changed.rows_affected(), 1);
            sqlx::query("CREATE TRIGGER engine_flow030_route_source_immutable BEFORE UPDATE ON engine_flow030_route_source_attestations BEGIN SELECT RAISE(ABORT,'immutable native route source'); END")
                .execute(&mut *db).await.unwrap();
        }
        crash(resumed).await;
        let after = reopen(&f, &server.base_url).await;
        assert_eq!(
            after.runs().await.unwrap()[0].interrupted,
            fault.is_some(),
            "{fault:?}"
        );
        if fault.is_none() {
            submit_done(server.next().await);
            assert_eq!(finish(&after, &run).await["verdict"], "succeeded");
        }
        let count =
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM engine_flow030_previous_owners")
                .fetch_one(&after.pool)
                .await
                .unwrap();
        assert_eq!(count, if fault.is_none() { 2 } else { 1 });
        close(&after).await;
        assert!(!server.has_pending_request());
    }
}

pub(super) async fn exercise(
    doc: &Value,
    allowed: &BTreeSet<String>,
    resumable: impl AsyncFn(&Fixture) -> Host,
    mut server: Option<&mut Server>,
    attested: bool,
    fault: Option<&str>,
) {
    let f = Fixture::new(&doc.to_string());
    let before = resumable(&f).await;
    let runtime = before.engine.flow030();
    let gap = runtime.install_operator_test_hook(if attested {
        "route.source.committed"
    } else {
        "route.source.selected"
    });
    let run = before
        .start_with_harnesses("start".into(), entry(), allowed)
        .await
        .unwrap();
    if let Some(server) = &mut server {
        submit_done(server.next().await);
    }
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
        if let Some(server) = &mut server {
            let second = server
                .next_for("next step of the restored conversation")
                .await;
            let messages = second.body["messages"].to_string();
            for marker in ["First request", "Result accepted.", "Second request"] {
                assert_eq!(messages.matches(marker).count(), 1, "{messages}");
            }
            submit_done(second);
        }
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
    assert!(!server.is_some_and(|server| server.has_pending_request()));
}
