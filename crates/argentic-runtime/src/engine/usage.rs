//! Best-effort measurements for adapters with a native provider loop.
//! The journal is observational. Its availability never decides a turn.
use super::runtime::AgentWork030;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub(crate) struct Counts {
    pub input: u64,
    pub output: u64,
    pub read: Option<u64>,
    pub write: Option<u64>,
    pub reasoning: Option<u64>,
}

impl Counts {
    pub fn checked(self) -> Option<Self> {
        (self
            .read
            .unwrap_or(0)
            .checked_add(self.write.unwrap_or(0))?
            <= self.input
            && self.reasoning.unwrap_or(0) <= self.output)
            .then_some(self)
    }

    fn add(self, sample: Self) -> Option<Self> {
        // A missing breakdown on a later step must not erase a known subtotal.
        // The enclosing input and output sums also bound these components.
        fn subtotal(a: Option<u64>, b: Option<u64>) -> Option<u64> {
            match (a, b) {
                (Some(a), Some(b)) => a.checked_add(b),
                _ => a.or(b),
            }
        }
        Some(Self {
            input: self.input.checked_add(sample.input)?,
            output: self.output.checked_add(sample.output)?,
            read: subtotal(self.read, sample.read),
            write: subtotal(self.write, sample.write),
            reasoning: subtotal(self.reasoning, sample.reasoning),
        })
    }

    fn cli(tokens: &Value, read: &Value, write: &Value, claude: bool) -> Option<Self> {
        let read = read.as_u64()?;
        let write = write.as_u64()?;
        let (input, output, reasoning) = if claude {
            let output = tokens["output_tokens"].as_u64()?;
            (
                tokens["input_tokens"].as_u64()?,
                output,
                tokens["output_tokens_details"]["thinking_tokens"]
                    .as_u64()
                    .filter(|&n| n <= output),
            )
        } else {
            let reasoning = tokens["reasoning"].as_u64()?;
            (
                tokens["input"].as_u64()?,
                tokens["output"].as_u64()?.checked_add(reasoning)?,
                Some(reasoning),
            )
        };
        let counts = Counts {
            input: input.checked_add(read)?.checked_add(write)?,
            output,
            read: Some(read),
            write: Some(write),
            reasoning,
        };
        // Both CLIs manufacture zeroes when a successful model response
        // contains no usage. A generated answer cannot establish a free turn.
        (counts.input != 0 || counts.output != 0).then_some(counts)
    }
}

/// Per-counter gaps inside a single work's collected samples. Older rows
/// only carried the overall partial flag.
#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct TokenGaps {
    pub input: bool,
    pub output: bool,
    pub read: bool,
    pub write: bool,
    pub reasoning: bool,
}

/// A host duration, optional exact token counters and costs reported by
/// the harness. A missing measurement must never turn into a reported zero.
#[derive(Default, Debug)]
pub(crate) struct ReportedUsage {
    totals: Option<Counts>,
    gaps: TokenGaps,
    cost_nano_usd: Option<u64>,
    samples: u64,
    pub partial: bool,
    cost_partial: bool,
}

impl ReportedUsage {
    pub fn record(&mut self, counts: Option<Counts>, cost: Option<u64>) {
        self.samples = self.samples.saturating_add(1);
        if let Some(sample) = counts {
            self.gaps.read |= sample.read.is_none();
            self.gaps.write |= sample.write.is_none();
            self.gaps.reasoning |= sample.reasoning.is_none();
        }
        let next = counts.and_then(|sample| match self.totals {
            Some(totals) => totals.add(sample),
            None => Some(sample),
        });
        if next.is_none() {
            self.partial = true;
        }
        self.totals = next.or(self.totals);
        let total_cost = cost.and_then(|cost| self.cost_nano_usd.unwrap_or(0).checked_add(cost));
        if total_cost.is_none() {
            self.cost_partial = true;
        }
        self.cost_nano_usd = total_cost.or(self.cost_nano_usd);
    }

    fn record_cli(&mut self, counts: Option<Counts>, cost: Option<u64>) {
        // Both CLIs fill an absent primary counter with zero. This also
        // happens for just one side of an otherwise measured response.
        // Keep the other side and any nonzero observations from prior steps.
        if let Some(sample) = counts {
            self.gaps.input |= sample.input == 0;
            self.gaps.output |= sample.output == 0;
            self.cost_partial |= sample.input == 0 || sample.output == 0;
        }
        self.record(counts, cost);
    }

    pub fn claude_message(&mut self, message: &Value) {
        // The terminal summary can silently omit an internal call. Look
        // for its input evidence without adding intermediate counts. Output
        // can still be zero at this point, even when reported at the end.
        if message["type"] == "message" && message["usage"]["input_tokens"].as_u64().is_none() {
            if message["usage"].is_object() {
                self.gaps.input = true;
                self.cost_partial = true;
            } else {
                self.missed_attempt();
            }
        }
    }

    pub fn claude(&mut self, result: &Value, previous_cost: &mut Option<u64>) {
        let usage = &result["usage"];
        let counts = Counts::cli(
            usage,
            &usage["cache_read_input_tokens"],
            &usage["cache_creation_input_tokens"],
            true,
        );
        // Unlike its token counts, Claude Code's cost includes earlier
        // invocations of --resume, even across consecutive workflow steps.
        let total = nano_usd(&result["total_cost_usd"]);
        let change = total
            .zip(*previous_cost)
            .and_then(|(now, then)| now.checked_sub(then))
            .filter(|&amount| amount > 0 || counts.is_some());
        // A missing/regressing sample breaks the baseline. The next valid
        // total reestablishes it without billing the gap to a later work.
        *previous_cost = match (total, *previous_cost) {
            (Some(now), Some(then)) if now < then => None,
            _ => total,
        };
        self.record_cli(counts, change);
    }

    pub fn missed_attempt(&mut self) {
        self.partial = true;
        self.cost_partial = true;
    }

    pub fn opencode(&mut self, step: &Value) {
        let tokens = &step["tokens"];
        self.record_cli(
            Counts::cli(
                tokens,
                &tokens["cache"]["read"],
                &tokens["cache"]["write"],
                false,
            ),
            // The default for an unpriced model is also zero.
            nano_usd(&step["cost"]).filter(|n| *n != 0),
        );
    }

    pub(crate) fn entry(&self, elapsed: Duration, interrupted: bool) -> Value {
        let partial = interrupted || self.samples == 0;
        json!({"v":1, "kind":"harness.workUsage", "usage":{
            "inputTokens":self.totals.map(|c| c.input),
            "outputTokens":self.totals.map(|c| c.output),
            "cacheReadTokens":self.totals.and_then(|c| c.read),
            "cacheCreationTokens":self.totals.and_then(|c| c.write),
            "reasoningTokens":self.totals.and_then(|c| c.reasoning),
            "costNanoUsd":self.cost_nano_usd,
            "elapsedMs":u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            "samples":self.samples,
            "tokenGaps":self.gaps,
            "partial":partial || self.partial,
            "costPartial":partial || self.cost_partial,
        }})
    }
}

/// Capture immutable correlation before the executor consumes the work.
pub(crate) struct Measurement {
    started: Instant,
    pool: sqlx::SqlitePool,
    attempt: super::flow::FlowWorkAttempt030,
}

impl Measurement {
    pub fn start(work: &AgentWork030) -> Self {
        Self {
            started: Instant::now(),
            pool: work.operator.work_store(),
            attempt: work.attempt.clone(),
        }
    }

    pub async fn finish(self, usage: ReportedUsage, cancel: &CancellationToken, failed: bool) {
        let id = self.attempt.identity();
        let entry = usage.entry(self.started.elapsed(), failed || cancel.is_cancelled());
        let write = sqlx::query(
            "INSERT INTO engine_argentic_usage
             (system_id,invocation_id,activation_id,attempt_id,sequence,entry_json)
             VALUES(?,?,?,?,0,?)",
        )
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&self.attempt.work().activation_id)
        .bind(self.attempt.provider_attempt_id())
        .bind(entry.to_string())
        .execute(&self.pool);
        let failure = tokio::select! {
            biased;
            result = write => match result { Ok(_) => return, Err(_) => "writeFailed" },
            // Stop can arrive after a completed provider step. Let this same
            // insert finish, with a short bound even for a locked database.
            _ = async {
                cancel.cancelled().await;
                tokio::time::sleep(Duration::from_millis(100)).await;
            } => "cancelled",
            _ = tokio::time::sleep(Duration::from_secs(1)) => "writeTimeout",
        };
        super::diagnostics::report(json!({
            "kind":"argentic.usageJournalUnavailable", "identity":id,
            "activationId":self.attempt.work().activation_id,
            "attemptId":self.attempt.provider_attempt_id(), "sequence":0, "reason":failure,
        }));
    }
}

/// Round a nonnegative JSON dollar amount to the nearest billionth (ties
/// upward), without converting through a binary float or expanding exponents.
fn nano_usd(value: &Value) -> Option<u64> {
    let literal = value.as_number()?.as_str();
    if literal.starts_with('-') || literal.len() > 128 {
        return None;
    }
    let (mantissa, exponent) = match literal.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().ok()?),
        None => (literal, 0),
    };
    let decimals = mantissa.split_once('.').map_or(0, |(_, d)| d.len());
    let digits = mantissa.replace('.', "");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    let keep = (digits.len() as i64) + i64::from(exponent) + 9 - decimals as i64;
    if keep < 0 {
        return Some(0);
    }
    if keep > 20 {
        return None;
    }
    let keep = keep as usize;
    let significant = keep.min(digits.len());
    let mut total = 0u64;
    for digit in digits.bytes().take(significant) {
        total = total
            .checked_mul(10)?
            .checked_add(u64::from(digit - b'0'))?;
    }
    for _ in significant..keep {
        total = total.checked_mul(10)?;
    }
    total.checked_add(u64::from(
        digits.as_bytes().get(keep).is_some_and(|&n| n >= b'5'),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_prices_round_once_and_reject_negative_or_unbounded_values() {
        for (raw, expected) in [
            ("0", Some(0)),
            ("0.1", Some(100_000_000)),
            ("2.5098e-6", Some(2510)),
            ("0.00000000049", Some(0)),
            ("5e-10", Some(1)),
            ("18446744073.709551615", Some(u64::MAX)),
            ("18446744073.7095516155", None),
            ("1e99999", None),
            ("-1", None),
        ] {
            assert_eq!(
                nano_usd(&serde_json::from_str(raw).unwrap()),
                expected,
                "{raw}"
            );
        }
    }

    #[test]
    fn cli_usage_covers_corrections_and_keeps_unreported_counts_unknown() {
        let mut usage = ReportedUsage::default();
        let mut cost = Some(0);
        usage.claude(
            &json!({"usage":{"input_tokens":10,"output_tokens":4,
            "cache_read_input_tokens":3,"cache_creation_input_tokens":1},"total_cost_usd":0.0004}),
            &mut cost,
        );
        usage.claude(
            &json!({"usage":{"input_tokens":2,"output_tokens":3,
            "cache_read_input_tokens":2,"cache_creation_input_tokens":0},"total_cost_usd":0.001}),
            &mut cost,
        );
        let entry = usage.entry(Duration::from_millis(100), false);
        assert_eq!(entry["usage"]["inputTokens"], 18);
        assert_eq!(entry["usage"]["outputTokens"], 7);
        assert!(entry["usage"]["reasoningTokens"].is_null());
        assert_eq!(entry["usage"]["costNanoUsd"], 1_000_000);
        assert_eq!(entry["usage"]["costPartial"], false);
        let mut usage = ReportedUsage::default();
        usage.opencode(&json!({"tokens":{"input":10,"output":2,"reasoning":3,"cache":{"read":6,"write":1}},"cost":0.001}));
        usage.opencode(&json!({"tokens":{"input":u64::MAX,"output":1,"reasoning":0,"cache":{"read":1,"write":0}}}));
        let entry = usage.entry(Duration::ZERO, false);
        assert_eq!(entry["usage"]["inputTokens"], 17);
        assert_eq!(entry["usage"]["outputTokens"], 5);
        assert_eq!(entry["usage"]["partial"], true);
        assert_eq!(entry["usage"]["costPartial"], true);
        assert_eq!(entry["usage"]["costNanoUsd"], 1_000_000);
    }

    #[test]
    fn resumed_claude_costs_use_a_session_baseline_and_zero_fallbacks_are_unknown() {
        let mut baseline = Some(0);
        let mut turn = |cost: Value| {
            let mut usage = ReportedUsage::default();
            usage.claude(&json!({"usage":{"input_tokens":10,"output_tokens":4,
                "output_tokens_details":{"thinking_tokens":2},
                "cache_read_input_tokens":0,"cache_creation_input_tokens":0},"total_cost_usd":cost}), &mut baseline);
            let entry = usage.entry(Duration::ZERO, false);
            assert_eq!(entry["usage"]["reasoningTokens"], 2);
            entry["usage"]["costNanoUsd"].as_u64()
        };
        assert_eq!(turn(json!(0.0005586)), Some(558600));
        assert_eq!(turn(json!(0.0016572)), Some(1098600));
        assert_eq!(turn(json!(0.0032958)), Some(1638600));
        assert_eq!(turn(Value::Null), None);
        assert_eq!(turn(json!(0.005)), None);
        assert_eq!(turn(json!(0.006)), Some(1000000));
        assert_eq!(turn(json!(0.002)), None);
        assert_eq!(turn(json!(0.006)), None);
        let mut usage = ReportedUsage::default();
        usage.claude(
            &json!({"usage":{"input_tokens":0,"output_tokens":0,
            "cache_read_input_tokens":0,"cache_creation_input_tokens":0},"total_cost_usd":0}),
            &mut Some(0),
        );
        usage.opencode(&json!({"tokens":{"input":0,"output":0,"reasoning":0,"cache":{"read":0,"write":0}},"cost":0}));
        let entry = usage.entry(Duration::ZERO, false);
        assert!(entry["usage"]["inputTokens"].is_null());
        assert!(entry["usage"]["costNanoUsd"].is_null());
        assert_eq!(entry["usage"]["partial"], true);
        assert_eq!(entry["usage"]["costPartial"], true);
    }
}
