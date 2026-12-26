use super::*;
use crate::engine::host::HostState;

async fn pending_fixture() -> (SqlitePool, HumanScope030) {
    let pool = crate::sqlite::memory().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let scope = HumanScope030 {
        system_start_id: "run".into(),
        source: serde_json::from_value(json!({
            "owner":{"projectId":"project","planId":"plan","branch":"main"},
            "revision":"1","sourceSha256":"sha"
        }))
        .unwrap(),
    };
    sqlx::query("INSERT INTO engine_flow030_runs VALUES('run','flow','snapshot','epoch',?,'{}','{\"stopping\":false}')")
        .bind(serde_json::to_string(&scope.source).unwrap()).execute(&mut *tx).await.unwrap();
    sqlx::raw_sql(r#"
        INSERT INTO engine_start030_requests VALUES('start','{}','run','flow','snapshot','epoch','{}','{}');
        INSERT INTO engine_flow030_clock(system_id,invocation_id,owner_epoch,generation,observed_ms)
          VALUES('run','flow','owner','generation','1');
        INSERT INTO engine_flow030_events VALUES('run','flow','admit','{}','{}',NULL);
        INSERT INTO engine_flow030_outbox VALUES('run','flow','start','admit','{}','owner','uncertain',NULL);
        INSERT INTO engine_flow030_handoffs VALUES('run','flow','start','owner','generation','{}');
        INSERT INTO engine_flow030_clock_works(system_id,invocation_id,activation_id,start_effect_id,
            owner_epoch,generation,kind,work_json,admitted_ms,answer_timeout_json)
          VALUES('run','flow','work','start','owner','generation','agent','{}','0','60e3');
        WITH items(id,kind,resolution,delivery) AS (VALUES
            ('z','plan',NULL,'pending'),
            ('b','question','{"resolvedAtMs":"1"}','pending'),
            ('a','ask',NULL,'pending'),
            ('d','plan',NULL,'pending'),
            ('c','ask',NULL,'pending'),
            ('e','question','{"resolvedAtMs":"1"}','acknowledged'),
            ('f','question',NULL,'pending'))
        INSERT INTO engine_flow030_human_requests(
            system_id,invocation_id,request_id,kind,work_ids_json,payload_json,opened_ms,
            deadline_json,resolution_json,delivery)
        SELECT 'run','flow',id,kind,'["work"]','{"title":"Act","text":"Plan","question":"Which?"}',
            '0','{"openedAtMs":"0","timeoutMs":"60e3"}',resolution,delivery FROM items;
        INSERT INTO engine_flow030_human_submissions
            VALUES('run','flow','submission','d','1','person','{"kind":"plan","accept":true}',NULL);
        "#).execute(&mut *tx).await.unwrap();
    // Leave c without its opening ticket. Its unavailable slot still counts
    // towards the offset for the next window.
    for (id, kind) in [
        ("a", "ask"),
        ("b", "question"),
        ("d", "plan"),
        ("e", "question"),
        ("f", "question"),
        ("z", "plan"),
    ] {
        let open = json!({"eventId":id,"nowMs":"0","event":{
            "kind":"open","requestId":id,"requestKind":kind,"reviewer":"person","workIds":["work"]
        }});
        sqlx::query("INSERT INTO engine_flow030_clock_events VALUES('run','flow',?,?,'{}')")
            .bind(id)
            .bind(json!({"eventId":id,"eventJson":open.to_string()}).to_string())
            .execute(&mut *tx)
            .await
            .unwrap();
    }

    tx.commit().await.unwrap();
    (pool, scope)
}

#[tokio::test]
async fn a_reserved_withdrawal_only_withholds_its_target_until_clock_arbitration() {
    let (pool, scope) = pending_fixture().await;
    let host = HostState::default();
    let before = read(&host, &pool, scope.clone(), None).await.unwrap();
    for (event, target) in [
        (
            json!({"kind":"operatorHold","held":["work"],"released":[],"cancelAsks":["a"]}),
            "a",
        ),
        (
            json!({"kind":"withdrawAsk","requestId":"a","workId":"work"}),
            "a",
        ),
        (
            json!({"kind":"withdrawQuestion","requestId":"f","workId":"work"}),
            "f",
        ),
    ] {
        let mut tx = pool.begin().await.unwrap();
        let envelope = json!({"eventId":"reserved","event":event});
        sqlx::query(
            "INSERT INTO engine_flow030_clock_events VALUES('run','flow','reserved',?,NULL)",
        )
        .bind(json!({"eventId":"reserved","eventJson":envelope.to_string()}).to_string())
        .execute(&mut *tx)
        .await
        .unwrap();
        let page = read_on(&host, &mut tx, scope.clone(), None).await.unwrap();
        assert_ne!(before.cursor, page.cursor);
        let pending = pending_on(&host, &mut tx, scope.clone(), 0, 64)
            .await
            .unwrap();
        for (old, new) in before.requests.iter().zip(&page.requests) {
            if old.id == target {
                assert_eq!(new.status, "unavailable");
                assert!(new.flow_json.is_none());
                assert!(pending.contains(new));
            } else {
                assert_eq!(new, old);
            }
        }
        tx.rollback().await.unwrap();
    }
}

#[tokio::test]
async fn retired_binary_invitations_require_the_original_stopped_work() {
    let (pool, scope) = pending_fixture().await;
    let host = HostState::default();
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql(
        r#"
        UPDATE engine_flow030_human_requests SET work_ids_json='[]',
            deadline_json='{"openedAtMs":"0","timeoutMs":null}' WHERE request_id IN ('a','c','z');
        UPDATE engine_flow030_runs SET state_json=
            '{"stopping":false,"activations":[{"id":"work","stopEffectId":"stop","result":null}]}';
    "#,
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    for retired in [false, true] {
        sqlx::query("UPDATE engine_flow030_clock_works SET retired=?")
            .bind(retired)
            .execute(&mut *tx)
            .await
            .unwrap();
        let rows = pending_on(&host, &mut tx, scope.clone(), 0, 64)
            .await
            .unwrap();
        let status = |key| {
            if retired && key != "c" {
                "cancelled"
            } else {
                "unavailable"
            }
        };
        assert_eq!(rows[0].status, status("a"));
        assert_eq!(rows[1].status, status("c")); // No opening ticket.
        assert_eq!(rows[3].status, status("z"));
    }
}

#[tokio::test]
async fn pending_windows_select_keys_before_projecting_evidence_in_the_callers_snapshot() {
    let (pool, scope) = pending_fixture().await;
    let host = HostState::default();
    let mut tx = pool.begin().await.unwrap();
    let all = read_on(&host, &mut tx, scope.clone(), None)
        .await
        .unwrap()
        .requests;
    let keys = all
        .iter()
        .map(|r| (r.id.as_str(), r.status.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        keys,
        [
            ("z", "open"),
            ("b", "resolved"),
            ("a", "open"),
            ("d", "submitted"),
            ("c", "unavailable"),
            ("e", "consumed"),
            ("f", "open"),
        ]
    );
    for (offset, expected) in [
        (0, vec![&all[2], &all[4]]),
        (2, vec![&all[6], &all[0]]),
        (4, vec![]),
    ] {
        let page = pending_on(&host, &mut tx, scope.clone(), offset, 2)
            .await
            .unwrap();
        assert_eq!(page.iter().collect::<Vec<_>>(), expected);
    }
    // Both openings are attested, but one associated work lacks a clock.
    // Keep the following plan readable in both projections.
    let mut broken = tx.begin().await.unwrap();
    sqlx::raw_sql(r#"
        UPDATE engine_flow030_human_requests SET work_ids_json='["work","missing"]' WHERE request_id='f';
        INSERT INTO engine_flow030_human_requests(
            system_id,invocation_id,request_id,kind,work_ids_json,payload_json,opened_ms,deadline_json)
        VALUES('run','flow','m','ask','["missing"]','{"title":"Unavailable action"}','0','{"openedAtMs":"0"}');
        INSERT INTO engine_flow030_clock_events VALUES('run','flow','m',
            json_object('eventId','m','eventJson',
            '{"eventId":"m","nowMs":"0","event":{"kind":"open","requestId":"m","requestKind":"ask","reviewer":"person","workIds":["missing"]}}'),'{}');
        "#).execute(&mut *broken).await.unwrap();
    let window = pending_on(&host, &mut broken, scope.clone(), 2, 3)
        .await
        .unwrap();
    let visible = read_on(&host, &mut broken, scope.clone(), None)
        .await
        .unwrap()
        .requests;
    for (index, id) in ["f", "m"].into_iter().enumerate() {
        assert_eq!(window[index].id, id);
        assert_eq!(window[index].status, "unavailable");
        assert!(window[index].flow_json.is_none());
        assert!(visible.contains(&window[index]));
    }
    assert_eq!(window[2], all[0]);
    assert!(visible.contains(&all[0]));
    broken.rollback().await.unwrap();
    // Unverified opening times, answer limits, revisions and unreadable
    // deadlines with duplicate fields must not affect the adjacent plan.
    for (revision, deadline) in [
        ("0", r#"{"openedAtMs":"1","timeoutMs":"60e3"}"#),
        ("0", r#"{"openedAtMs":"0","timeoutMs":"500"}"#),
        ("0", r#"{"openedAtMs":"0"}"#),
        ("0", r#"{"openedAtMs":"0","timeoutMs":"-3"}"#),
        (
            "0",
            r#"{"openedAtMs":"0","openedAtMs":"0","timeoutMs":"60e3"}"#,
        ),
        ("1", r#"{"openedAtMs":"0","timeoutMs":"60e3"}"#),
    ] {
        let mut damaged = tx.begin().await.unwrap();
        sqlx::query("UPDATE engine_flow030_human_requests SET revision=?,deadline_json=? WHERE request_id='f'")
            .bind(revision).bind(deadline).execute(&mut *damaged).await.unwrap();
        let window = pending_on(&host, &mut damaged, scope.clone(), 2, 2)
            .await
            .unwrap();
        let visible = read_on(&host, &mut damaged, scope.clone(), None)
            .await
            .unwrap()
            .requests;
        assert_eq!(window[0].status, "unavailable");
        assert!(window[0].flow_json.is_none());
        assert_eq!(window[1], all[0]);
        assert_eq!(visible[6], window[0]);
        assert_eq!(visible[0], window[1]);
        damaged.rollback().await.unwrap();
    }
    sqlx::query("UPDATE engine_flow030_runs SET state_json='{\"stopping\":true}'")
        .execute(&mut *tx)
        .await
        .unwrap();
    let after_stop = pending_on(&host, &mut tx, scope, 2, 2).await.unwrap();
    assert_eq!(after_stop.len(), 2);
    assert!(after_stop.iter().all(|r| r.status == "cancelled"));
    tx.rollback().await.unwrap();
}
