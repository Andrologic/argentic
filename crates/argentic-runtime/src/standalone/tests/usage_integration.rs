use super::{
    argentic_tests::mock_chat::{document, Request, Server},
    observation_benchmark::await_verdict,
    usage::{UsageCoverage, UsageStatus},
    *,
};
use axum::http::StatusCode;

#[tokio::test]
async fn usage_tracks_admission_reopens_without_a_provider_and_rejects_another_scope() {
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
    drop(server);

    let host = f.open().await.unwrap();
    assert_eq!(host.usage(&query).await.unwrap(), report);
    let mut other = query.clone();
    other.source.revision.push('1');
    assert_eq!(host.usage(&other).await.unwrap_err().code, "CORRELATION");
    other = query.clone();
    other.snapshot_id = Some("foreign".into());
    assert_eq!(host.usage(&other).await.unwrap_err().code, "CORRELATION");
    sqlx::query(
        "UPDATE engine_argentic_usage SET attempt_id='foreign-private-id' WHERE sequence=0",
    )
    .execute(&host.pool)
    .await
    .unwrap();
    let damaged = host.usage(&query).await.unwrap();
    assert_eq!(damaged.totals.inconsistent, "1");
    assert!(damaged.totals.metrics.input_tokens.value.is_none());
    assert!(!serde_json::to_string(&damaged)
        .unwrap()
        .contains("foreign-private-id"));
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
