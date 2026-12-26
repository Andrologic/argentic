use super::{
    argentic_tests::mock_chat::{document, Request, Server},
    observation_benchmark::await_verdict,
    usage::{UsageCoverage, UsageStatus},
    *,
};
use axum::http::StatusCode;

async fn completed_run() -> (Fixture, Host, api::RuntimeProjectionQuery030) {
    let mut server = Server::start().await;
    let f = Fixture::new(&document().to_string());
    let host = f
        .open()
        .await
        .unwrap()
        .with_argentic(server.config(None))
        .unwrap();
    let run = host
        .start_with_harnesses(
            "start".into(),
            entry(),
            &BTreeSet::from(["argentic".into()]),
        )
        .await
        .unwrap();
    let mut query = api::RuntimeProjectionQuery030 {
        system_start_id: run.receipt.identity.system_start_id,
        source: run.capture.source,
        snapshot_id: None,
    };
    let request = server.next().await;
    let pending = host.usage(&query).await.unwrap();
    assert_eq!(pending.totals.activations, "1");
    assert_eq!(pending.totals.missing, "1");
    assert_eq!(pending.activations[0].status, UsageStatus::Missing);
    assert_eq!(
        pending.totals.metrics.input_tokens.coverage,
        UsageCoverage::Unknown
    );
    let response = Request::tool_response(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"Private result from the mock provider"}}}),
    );
    let usage = json!({"choices":[],"usage":{"prompt_tokens":35,"completion_tokens":8,
        "prompt_tokens_details":{"cached_tokens":7},"completion_tokens_details":{"reasoning_tokens":2}}});
    request.send(
        StatusCode::OK,
        response.replace("data: [DONE]", &format!("data: {usage}\n\ndata: [DONE]")),
        "text/event-stream",
    );
    await_verdict(&host.pool, &query.system_start_id).await;
    query.snapshot_id = Some(pending.scope.snapshot_id);
    (f, host, query)
}

#[tokio::test]
async fn usage_tracks_admission_reopens_without_a_provider_and_rejects_another_scope() {
    let (f, host, query) = completed_run().await;
    let report = host.usage(&query).await.unwrap();
    assert_eq!(report.activations[0].status, UsageStatus::Complete);
    assert_eq!(report.totals, report.by_agent["worker"]);
    assert_eq!(report.totals, report.by_harness["argentic"]);
    assert_eq!(report.totals, report.by_model["local/gpt-5.5#fixture"]);
    let m = &report.totals.metrics;
    assert_eq!(m.input_tokens.value.as_deref(), Some("35"));
    assert_eq!(m.output_tokens.value.as_deref(), Some("8"));
    assert_eq!(m.cache_read_tokens.value.as_deref(), Some("7"));
    assert_eq!(m.reasoning_tokens.value.as_deref(), Some("2"));
    assert_eq!(m.charged_tokens.value.as_deref(), Some("43"));
    assert_eq!(m.wire_attempts.value.as_deref(), Some("1"));
    assert_eq!(m.cost_nano_usd.coverage, UsageCoverage::Unknown);
    assert_eq!(m.provider_latency_ms.coverage, UsageCoverage::Complete);
    let json = serde_json::to_string(&report).unwrap();
    assert!(!json.contains("Private result") && !json.contains("memo.txt"));
    assert_eq!(serde_json::from_str::<UsageReport>(&json).unwrap(), report);
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
    drop(host);

    let host = f.open().await.unwrap();
    assert_eq!(host.usage(&query).await.unwrap(), report);
    let mut other = query.clone();
    other.source.revision.push('1');
    assert_eq!(host.usage(&other).await.unwrap_err().code, "CORRELATION");
    other = query.clone();
    other.snapshot_id = Some("foreign".into());
    assert_eq!(host.usage(&other).await.unwrap_err().code, "CORRELATION");
    for copies in [1, 64] {
        sqlx::query("UPDATE engine_argentic_usage SET attempt_id=? WHERE sequence=0")
            .bind("foreign-private-id".repeat(copies))
            .execute(&host.pool)
            .await
            .unwrap();
        let damaged = host.usage(&query).await.unwrap();
        assert_eq!(damaged.totals.inconsistent, "1");
        assert!(damaged.totals.metrics.input_tokens.value.is_none());
        assert!(!serde_json::to_string(&damaged)
            .unwrap()
            .contains("foreign-private-id"));
    }
    // A changed settlement must still agree with the immutable handoff.
    sqlx::query(
        "UPDATE engine_flow030_outbox SET settlement_json =
            json_set(settlement_json,'$.workAttempt.providerAttemptId','foreign-private-id')
         WHERE settlement_json ->> '$.workAttempt.providerAttemptId' IS NOT NULL",
    )
    .execute(&host.pool)
    .await
    .unwrap();
    assert_eq!(host.usage(&query).await.unwrap_err().code, "CORRELATION");
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn contradictory_provider_usage_preserves_work_debit_and_replay_after_reopen() {
    let (f, host, query) = completed_run().await;
    host.shutdown(&[]).await.unwrap();
    let changed = sqlx::query(
        "UPDATE engine_argentic_usage
         SET entry_json=json_set(entry_json,'$.usage.usage.promptTokens',1000000000)
         WHERE sequence=0",
    )
    .execute(&host.pool)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    host.close().await.unwrap();
    drop(host);

    let host = f.open().await.unwrap();
    let report = host.usage(&query).await.unwrap();
    assert_eq!(report.activations[0].status, UsageStatus::Inconsistent);
    assert_eq!(report.totals.inconsistent, "1");
    let metrics = &report.totals.metrics;
    assert_eq!(metrics.input_tokens.coverage, UsageCoverage::Unknown);
    assert_eq!(metrics.output_tokens.coverage, UsageCoverage::Unknown);
    assert_eq!(metrics.charged_tokens.value.as_deref(), Some("43"));
    assert_eq!(metrics.charged_tokens.coverage, UsageCoverage::Partial);
    assert_eq!(metrics.wire_attempts.value.as_deref(), Some("1"));
    assert_eq!(metrics.wire_attempts.coverage, UsageCoverage::Partial);
    assert_eq!(
        host.verify(&query).await.unwrap().status,
        ReplayStatus::Consistent
    );
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn usage_pages_reopen_and_reject_late_measurements_without_a_flow_transition() {
    let (f, host, query) = completed_run().await;
    host.shutdown(&[]).await.unwrap();
    // Populate the read model from one completed admission, without starting
    // another hundred provider conversations. The extra rows lack telemetry.
    let mut tx = host.pool.begin().await.unwrap();
    sqlx::raw_sql(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<100),
         ids(id) AS (SELECT printf('page-%03d',i) FROM n)
         INSERT INTO engine_flow030_outbox
         SELECT o.system_id,o.invocation_id,id,o.event_id,
                json_set(o.effect_json,'$.id',id,'$.kind.work.activationId',id),
                o.owner_epoch,o.status,
                json_set(o.settlement_json,'$.effectId',id,'$.workAttempt.startEffectId',id,
                         '$.workAttempt.work.activationId',id,'$.workAttempt.providerAttemptId',id)
         FROM engine_flow030_outbox o CROSS JOIN ids
         WHERE o.effect_json ->> '$.kind.kind'='start';
         INSERT INTO engine_flow030_handoffs
         SELECT system_id,invocation_id,effect_id,owner_epoch,
                settlement_json ->> '$.generation',settlement_json
         FROM engine_flow030_outbox WHERE effect_id LIKE 'page-%';
         INSERT INTO engine_flow030_work_admissions
         SELECT h.system_id,h.invocation_id,h.effect_id,h.effect_id,h.owner_epoch,h.generation,
                a.capture_sha256,a.context_json,a.contract_json,a.options_json,a.policy_evidence_json
         FROM engine_flow030_handoffs h JOIN engine_flow030_work_admissions a USING(system_id,invocation_id)
         WHERE h.effect_id LIKE 'page-%';",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let first = host.usage(&query).await.unwrap();
    assert_eq!(first, host.usage_page(&query, None).await.unwrap());
    assert_eq!(first.totals.activations, "101");
    assert_eq!(first.totals.missing, "100");
    assert_eq!(first.activations.len(), 100);
    let next = first.next_page.as_ref().unwrap();
    assert_eq!(next.scope, first.scope);
    assert_eq!(next.offset, 100);
    host.close().await.unwrap();
    drop(host);

    let host = f.open().await.unwrap();
    let last = host.usage_page(&query, Some(next)).await.unwrap();
    assert_eq!(last.totals, first.totals);
    assert_eq!(last.by_agent, first.by_agent);
    assert_eq!(last.by_model, first.by_model);
    assert_eq!(last.by_harness, first.by_harness);
    assert_eq!(last.activations.len(), 1);
    assert_eq!(last.activations[0].activation_id, "page-100");
    assert!(!last.details_truncated);
    assert!(last.next_page.is_none());
    assert!(serde_json::to_value(&last)
        .unwrap()
        .get("nextPage")
        .is_none());
    // Insert an observation after the first page. Even when it belongs
    // to a later page, the original cursor can no longer be used.
    sqlx::query(
        "INSERT INTO engine_argentic_usage
         SELECT system_id,invocation_id,'page-100','page-100',sequence,entry_json
         FROM engine_argentic_usage WHERE sequence=0",
    )
    .execute(&host.pool)
    .await
    .unwrap();
    let stale = host.usage_page(&query, Some(next)).await.unwrap_err();
    assert_eq!(stale.code, "CONFLICT");
    assert_eq!(stale.pointer, "continuation");
    let refreshed = host.usage(&query).await.unwrap();
    assert_eq!(first.revision, refreshed.revision);
    assert_eq!(
        refreshed.totals.metrics.input_tokens.value.as_deref(),
        Some("70")
    );
    let last = host
        .usage_page(&query, refreshed.next_page.as_ref())
        .await
        .unwrap();
    assert_eq!(last.activations[0].status, UsageStatus::Partial);
    // Move input and output tokens in opposite directions between pages.
    // Each debit and every group total stay unchanged, but reusing the
    // cursor would mix a 35-input-token row with a 36-input-token row.
    sqlx::query(
        "UPDATE engine_argentic_usage SET entry_json=json_set(
            entry_json,
            '$.usage.usage.promptTokens',CASE WHEN activation_id='page-100' THEN 36 ELSE 34 END,
            '$.usage.usage.completionTokens',CASE WHEN activation_id='page-100' THEN 7 ELSE 9 END)
         WHERE sequence=0",
    )
    .execute(&host.pool)
    .await
    .unwrap();
    assert_eq!(host.usage(&query).await.unwrap().totals, refreshed.totals);
    let stale = host
        .usage_page(&query, refreshed.next_page.as_ref())
        .await
        .unwrap_err();
    assert_eq!(stale.code, "CONFLICT");
    // A valid but oversized entry cannot contribute counters or expose
    // its extra fields, even when the identity and sequence match.
    sqlx::query(
        "UPDATE engine_argentic_usage
         SET entry_json=json_set(entry_json,'$.private','private-' || hex(zeroblob(32768)))
         WHERE activation_id='page-100'",
    )
    .execute(&host.pool)
    .await
    .unwrap();
    let damaged = host.usage(&query).await.unwrap();
    assert_eq!(damaged.totals.inconsistent, "1");
    assert_eq!(
        damaged.totals.metrics.input_tokens.value.as_deref(),
        Some("34")
    );
    let last = host
        .usage_page(&query, damaged.next_page.as_ref())
        .await
        .unwrap();
    assert_eq!(last.activations[0].status, UsageStatus::Inconsistent);
    assert!(!serde_json::to_string(&last).unwrap().contains("private-"));
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
}
