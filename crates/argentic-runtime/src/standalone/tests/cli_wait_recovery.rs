//! Two exact process boundaries without a timing race or a real provider.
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
