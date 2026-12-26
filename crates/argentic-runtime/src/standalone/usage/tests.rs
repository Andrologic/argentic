use super::*;
use serde_json::json;
use UsageCoverage::{Complete, Partial, Unknown};

fn provider() -> Value {
    json!({"v":1,"kind":"argentic.providerUsage","usage":{
        "usage":{"promptTokens":12,"completionTokens":7,"cacheReadTokens":3,
                 "cacheCreationTokens":4,"reasoningTokens":2},
        "chargedTokens":19,"latencyMs":24,"wireAttempts":2,"retries":1
    }})
}

fn work() -> Value {
    json!({"v":1,"kind":"argentic.workUsage","usage":{
        "chargedTokens":19,"wireAttempts":2,"cacheReadTokens":3,"cacheCreationTokens":4,
        "runWireAttempts":180,"runChargedTokens":2506
    }})
}

fn external() -> Value {
    let mut usage = crate::engine::usage::ReportedUsage::default();
    usage.claude(
        &json!({"usage":{"input_tokens":5,"output_tokens":7,
        "cache_read_input_tokens":3,"cache_creation_input_tokens":4},"total_cost_usd":0}),
        &mut Some(0),
    );
    usage.entry(std::time::Duration::from_millis(75), false)
}

fn read(harness: &str, entries: &[(i64, Value)]) -> (UsageStatus, Sums) {
    let mut journal = Journal::default();
    for (n, entry) in entries {
        journal.record(harness, *n, &entry.to_string());
    }
    journal.finish(harness == "argentic")
}

fn verify(sum: Sum, expected: Option<&str>, coverage: UsageCoverage) {
    let metric = sum.publish();
    assert_eq!(metric.value.as_deref(), expected);
    assert_eq!(metric.coverage, coverage);
}

#[test]
fn budget_estimates_and_missing_provider_usage_stay_separate() {
    let mut unreported = provider();
    unreported["usage"]["usage"] = Value::Null;
    unreported["usage"]["chargedTokens"] = json!(30);
    let mut budget = work();
    budget["usage"]["chargedTokens"] = json!(49);
    budget["usage"]["wireAttempts"] = json!(4);
    let (status, m) = read("argentic", &[(0, provider()), (1, unreported), (2, budget)]);
    assert_eq!(status, UsageStatus::Partial);
    verify(m.input_tokens, Some("12"), Partial);
    verify(m.output_tokens, Some("7"), Partial);
    verify(m.cache_read_tokens, Some("3"), Partial);
    verify(m.cache_creation_tokens, Some("4"), Partial);
    verify(m.reasoning_tokens, Some("2"), Partial);
    verify(m.charged_tokens, Some("49"), Complete);
    verify(m.wire_attempts, Some("4"), Complete);
    verify(m.retries, Some("2"), Complete);
    verify(m.provider_latency_ms, Some("48"), Complete);
    verify(m.samples, Some("2"), Complete);
    verify(m.cost_nano_usd, None, Unknown);
}

#[test]
fn native_provider_debit_matches_the_saturated_sum_of_reported_tokens() {
    let mut stream = provider();
    stream["usage"]["usage"]["promptTokens"] = json!(u64::MAX);
    stream["usage"]["chargedTokens"] = json!(u64::MAX);
    let mut budget = work();
    budget["usage"]["chargedTokens"] = json!(u64::MAX);
    let (status, metrics) = read("argentic", &[(0, stream.clone()), (1, budget)]);
    assert_eq!(status, UsageStatus::Complete);
    verify(metrics.input_tokens, Some(&u64::MAX.to_string()), Complete);
    verify(metrics.output_tokens, Some("7"), Complete);
    verify(
        metrics.charged_tokens,
        Some(&u64::MAX.to_string()),
        Complete,
    );

    // A bad stream cannot inflate an open journal or erase earlier samples.
    stream["usage"]["chargedTokens"] = json!(u64::MAX - 1);
    let (status, metrics) = read("argentic", &[(0, provider()), (1, stream)]);
    assert_eq!(status, UsageStatus::Inconsistent);
    verify(metrics.input_tokens, Some("12"), Partial);
    verify(metrics.output_tokens, Some("7"), Partial);
    verify(metrics.charged_tokens, Some("19"), Partial);
    verify(metrics.samples, Some("1"), Partial);
}

#[test]
fn gaps_and_open_journals_preserve_known_partial_sums() {
    let (status, open) = read("argentic", &[(0, provider())]);
    assert_eq!(status, UsageStatus::Partial);
    verify(open.input_tokens, Some("12"), Partial);
    verify(open.charged_tokens, Some("19"), Partial);
    verify(open.wire_attempts, Some("2"), Partial);
    let mut budget = work();
    budget["usage"]["chargedTokens"] = json!(157);
    budget["usage"]["wireAttempts"] = json!(12);
    let (status, gap) = read("argentic", &[(1, provider()), (2, budget)]);
    assert_eq!(status, UsageStatus::Partial);
    verify(gap.charged_tokens, Some("157"), Complete);
    verify(gap.wire_attempts, Some("12"), Complete);
    verify(gap.retries, Some("1"), Partial);
    verify(gap.input_tokens, Some("12"), Partial);
    let (status, only_budget) = read("argentic", &[(1, work())]);
    assert_eq!(status, UsageStatus::Partial);
    verify(only_budget.charged_tokens, Some("19"), Complete);
    verify(only_budget.input_tokens, None, Unknown);
    verify(only_budget.cache_creation_tokens, None, Unknown);
}

#[test]
fn inconsistent_sequences_and_malformed_observations_cannot_inflate_totals() {
    for invalid in [
        json!({"v":2,"kind":"argentic.providerUsage","usage":{}}),
        json!({"v":1,"kind":"argentic.providerUsage","usage":{"wireAttempts":-1}}),
        external(),
    ] {
        let (status, m) = read("argentic", &[(0, invalid), (1, provider())]);
        assert_eq!(status, UsageStatus::Inconsistent);
        verify(m.input_tokens, Some("12"), Partial);
    }
    let (status, m) = read("argentic", &[(0, json!({})), (1, work())]);
    assert_eq!(status, UsageStatus::Inconsistent);
    verify(m.input_tokens, None, Unknown);
    verify(m.charged_tokens, Some("19"), Partial);
    let mut conflicting = work();
    conflicting["usage"]["chargedTokens"] = json!(1000);
    let (status, m) = read("argentic", &[(0, provider()), (1, conflicting)]);
    assert_eq!(status, UsageStatus::Inconsistent);
    verify(m.charged_tokens, Some("19"), Partial);
    let (status, m) = read("argentic", &[(0, provider()), (1, work()), (2, provider())]);
    assert_eq!(status, UsageStatus::Inconsistent);
    verify(m.input_tokens, Some("12"), Partial);
    let (status, m) = read("codex", &[(0, external()), (1, external())]);
    assert_eq!(status, UsageStatus::Inconsistent);
    verify(m.elapsed_ms, Some("75"), Partial);
    for (field, invalid) in [
        ("cacheReadTokens", json!(10)),
        ("reasoningTokens", json!(8)),
        ("inputTokens", json!(1.5)),
        ("outputTokens", json!(null)),
        ("samples", json!(0)),
        ("costNanoUsd", json!(-1)),
    ] {
        let mut row = external();
        row["usage"][field] = invalid;
        let (status, m) = read("claude-code", &[(0, row)]);
        assert_eq!(status, UsageStatus::Inconsistent, "{field}");
        verify(m.input_tokens, None, Unknown);
        verify(m.cost_nano_usd, None, Unknown);
    }
}

#[test]
fn independent_counter_coverage_across_harnesses_and_missing_admissions() {
    let mut group = Group::default();
    let (status, m) = read("claude-code", &[(0, external())]);
    assert_eq!(status, UsageStatus::Complete);
    verify(m.input_tokens, Some("12"), Complete);
    verify(m.output_tokens, Some("7"), Complete);
    verify(m.reasoning_tokens, None, Unknown);
    verify(m.cost_nano_usd, Some("0"), Complete);
    group.observe(status, &m);
    let mut second = external();
    second["usage"]["reasoningTokens"] = json!(3);
    second["usage"]["costNanoUsd"] = json!(326);
    second["usage"]["costPartial"] = json!(true);
    let (status, m) = read("opencode", &[(0, second)]);
    assert_eq!(status, UsageStatus::Complete);
    group.observe(status, &m);
    verify(group.metrics.cost_nano_usd, Some("326"), Partial);
    let (status, m) = read("argentic", &[(0, provider()), (1, work())]);
    group.observe(status, &m);
    verify(group.metrics.input_tokens, Some("36"), Complete);
    verify(group.metrics.output_tokens, Some("21"), Complete);
    verify(group.metrics.reasoning_tokens, Some("5"), Partial);
    verify(group.metrics.elapsed_ms, Some("150"), Complete);
    verify(group.metrics.provider_latency_ms, Some("24"), Complete);
    let (status, m) = read("codex", &[]);
    assert_eq!(status, UsageStatus::Missing);
    group.observe(status, &m);
    verify(group.metrics.input_tokens, Some("36"), Partial);
    verify(group.metrics.elapsed_ms, Some("150"), Partial);
    verify(group.metrics.charged_tokens, Some("19"), Complete);
    assert_eq!(group.activations, 4);
    assert_eq!(group.missing, 1);
}

#[test]
fn cli_zero_fallbacks_and_omitted_breakdowns_keep_independent_coverage() {
    use crate::engine::usage::ReportedUsage;
    use std::time::Duration;

    let mut usage = ReportedUsage::default();
    usage.opencode(&json!({"tokens":{
        "input":0, "output":9, "reasoning":0, "cache":{"read":0, "write":0}
    }}));
    let (status, m) = read("opencode", &[(0, usage.entry(Duration::ZERO, false))]);
    assert_eq!(status, UsageStatus::Partial);
    verify(m.input_tokens, None, Unknown);
    verify(m.cache_read_tokens, None, Unknown);
    verify(m.output_tokens, Some("9"), Complete);
    usage.opencode(&json!({"tokens":{
        "input":12, "output":0, "reasoning":0, "cache":{"read":2, "write":1}
    }}));
    let (status, m) = read("opencode", &[(0, usage.entry(Duration::ZERO, false))]);
    assert_eq!(status, UsageStatus::Partial);
    verify(m.input_tokens, Some("15"), Partial);
    verify(m.cache_read_tokens, Some("2"), Partial);
    verify(m.output_tokens, Some("9"), Partial);

    let mut usage = ReportedUsage::default();
    let mut cost = Some(0);
    let mut step = json!({"usage":{"input_tokens":3,"output_tokens":5,
        "output_tokens_details":{"thinking_tokens":2},
        "cache_read_input_tokens":0,"cache_creation_input_tokens":0},"total_cost_usd":0.001});
    usage.claude(&step, &mut cost);
    step["usage"]["output_tokens_details"] = Value::Null;
    usage.claude(&step, &mut cost);
    let (status, m) = read("claude-code", &[(0, usage.entry(Duration::ZERO, false))]);
    assert_eq!(status, UsageStatus::Complete);
    verify(m.reasoning_tokens, Some("2"), Partial);
    verify(m.output_tokens, Some("10"), Complete);
    usage.claude_message(&json!({"type":"message","id":"missing"}));
    let (status, m) = read("claude-code", &[(0, usage.entry(Duration::ZERO, false))]);
    assert_eq!(status, UsageStatus::Partial);
    verify(m.input_tokens, Some("6"), Partial);
    verify(m.cost_nano_usd, Some("1000000"), Partial);

    // Older rows had no tokenGaps. Codex deltas can legitimately be zero.
    let mut old = external();
    old["usage"].as_object_mut().unwrap().remove("tokenGaps");
    old["usage"]["outputTokens"] = json!(0);
    let (status, m) = read("claude-code", &[(0, old.clone())]);
    assert_eq!(status, UsageStatus::Partial);
    verify(m.input_tokens, Some("12"), Complete);
    verify(m.output_tokens, None, Unknown);
    let (status, m) = read("codex", &[(0, old)]);
    assert_eq!(status, UsageStatus::Complete);
    verify(m.output_tokens, Some("0"), Complete);
}

#[test]
fn external_interruption_retains_elapsed_time_and_distinguishes_zero_from_unknown() {
    let mut row = external();
    row["usage"]["costNanoUsd"] = Value::Null;
    row["usage"]["partial"] = json!(true);
    row["usage"]["costPartial"] = json!(true);
    let (status, m) = read("codex", &[(0, row.clone())]);
    assert_eq!(status, UsageStatus::Partial);
    verify(m.cost_nano_usd, None, Unknown);
    verify(m.input_tokens, Some("12"), Partial);
    verify(m.elapsed_ms, Some("75"), Complete);
    for key in [
        "inputTokens",
        "outputTokens",
        "cacheReadTokens",
        "cacheCreationTokens",
    ] {
        row["usage"][key] = Value::Null;
    }
    row["usage"]["samples"] = json!(0);
    let (status, m) = read("codex", &[(0, row)]);
    assert_eq!(status, UsageStatus::Partial);
    verify(m.samples, Some("0"), Complete);
    verify(m.input_tokens, None, Unknown);
    verify(m.elapsed_ms, Some("75"), Complete);
}

fn detail_page(count: usize, continuation: Option<&UsageContinuation>) -> Result<UsageReport> {
    let mut report = Report {
        continuation,
        ..Default::default()
    };
    let mut row = external();
    row["usage"]["inputTokens"] = json!(u64::MAX);
    let agent = Agent {
        agent_name: "a".into(),
        harness: "opencode".into(),
        model_name: "m".into(),
    };
    let last = Agent {
        agent_name: "b".into(),
        harness: "claude-code".into(),
        model_name: "m".into(),
    };
    for index in 0..count {
        let agent = if index == DETAIL_LIMIT { &last } else { &agent };
        let mut journal = Journal::default();
        journal.record(&agent.harness, 0, &row.to_string());
        report.include(Admission {
            id: format!("{index:03}"),
            agent,
            attempt: "private".into(),
            journal,
        })?;
    }
    report.publish(
        serde_json::from_value(json!({
            "systemStartId":"run", "snapshotId":"s",
            "source":{"owner":{"projectId":"p","planId":"f","branch":"b"},
                "revision":"1","sourceSha256":"sha"}
        }))
        .unwrap(),
        "1".into(),
    )
}

#[test]
fn detail_cap_does_not_limit_exact_totals_or_groups() {
    let full = detail_page(100, None).unwrap();
    assert_eq!(full.activations.len(), 100);
    assert!(!full.details_truncated);
    assert!(full.next_page.is_none());
    let report = detail_page(101, None).unwrap();
    assert_eq!(report.activations.len(), DETAIL_LIMIT);
    assert!(report.details_truncated);
    assert_eq!(report.by_agent["b"].activations, "1");
    assert_eq!(report.by_harness["opencode"].activations, "100");
    assert_eq!(report.by_model["m"], report.totals);
    assert_eq!(report.totals.activations, "101");
    let json = serde_json::to_value(&report).unwrap();
    assert!(!json.to_string().contains("private"));
    let next: UsageContinuation = serde_json::from_value(json["nextPage"].clone()).unwrap();
    let last = detail_page(101, Some(&next)).unwrap();
    assert_eq!(last.totals, report.totals);
    assert_eq!(last.activations[0].agent, "b");
    assert_eq!(
        json["totals"]["metrics"]["inputTokens"]["value"],
        (u128::from(u64::MAX) * 101).to_string()
    );
}

#[test]
fn continuation_is_bound_to_all_admissions_scope_and_exact_position() {
    let first = detail_page(201, None).unwrap();
    let next = first.next_page.clone().unwrap();
    let second = detail_page(201, Some(&next)).unwrap();
    let third = detail_page(201, second.next_page.as_ref()).unwrap();
    assert!(second.details_truncated);
    assert!(third.next_page.is_none());
    assert_eq!(first.totals, third.totals);
    assert!(first
        .activations
        .iter()
        .chain(&second.activations)
        .chain(&third.activations)
        .map(|a| a.activation_id.as_str())
        .eq((0..201).map(|i| format!("{i:03}"))));

    // The full first page is unchanged by a new admission at the end.
    assert_eq!(detail_page(202, Some(&next)).unwrap_err().code, "CONFLICT");
    for offset in [0, 1, 200, u32::MAX] {
        let changed = UsageContinuation {
            offset,
            ..next.clone()
        };
        assert_eq!(
            detail_page(201, Some(&changed)).unwrap_err().code,
            "CONFLICT"
        );
    }
    let mut foreign = next.clone();
    foreign.scope.snapshot_id.push('x');
    assert_eq!(
        detail_page(201, Some(&foreign)).unwrap_err().code,
        "CONFLICT"
    );
    let mut stale = next;
    stale.cursor.clear();
    assert_eq!(detail_page(201, Some(&stale)).unwrap_err().code, "CONFLICT");
}
