//! Read-only measurements of admitted work in one captured flow.
use super::{api, digest, failure, Host, Result, StartCapture030};
use crate::engine::usage::{Counts, TokenGaps};
use futures::TryStreamExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::collections::BTreeMap;

// Keep the same detail bound as a runtime projection page. All admissions
// contribute to the totals, including admissions with no telemetry.
const DETAIL_LIMIT: usize = 100;

#[cfg(test)]
mod tests;

/// Whether a counter covers all applicable observations in this snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum UsageCoverage {
    /// Every applicable observation supplied this value.
    Complete,
    /// Some observations were lost, incomplete or inconsistent.
    Partial,
    /// No usable value was reported, or this counter does not apply.
    Unknown,
}

/// An exact sum of the available observations, with independent coverage.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UsageMetric {
    /// Unsigned decimal string, or null when no value is known.
    pub value: Option<String>,
    /// Completeness of this specific sum.
    pub coverage: UsageCoverage,
}

/// Quality of an activation's journal and primary token counts. Optional
/// counters such as reasoning and cost always have their own coverage.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum UsageStatus {
    /// Closed journal with continuous token observations.
    Complete,
    /// The journal lacks a final row, a sequence or a primary measurement.
    Partial,
    /// No row was retained for this admission.
    Missing,
    /// At least one row was malformed, unrelated or contradictory.
    Inconsistent,
}

/// Captured measurements for one invocation. No provider, session or
/// transport identifiers are returned.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UsageReport {
    /// Run, source revision and snapshot checked against Start.
    pub scope: api::RuntimeProjectionScope030,
    /// Flow revision at read time. Telemetry can advance independently.
    pub revision: String,
    /// All admitted agent activations.
    pub totals: UsageTotals,
    /// Totals keyed by captured harness.
    pub by_harness: BTreeMap<String, UsageTotals>,
    /// Totals keyed by captured agent name.
    pub by_agent: BTreeMap<String, UsageTotals>,
    /// Totals keyed by the model assigned to each activation at Start.
    pub by_model: BTreeMap<String, UsageTotals>,
    /// Up to 100 admissions in ascending activation ID order.
    pub activations: Vec<ActivationUsage>,
    /// Further admissions contribute to the totals beyond this page.
    pub details_truncated: bool,
    /// Pass this value unchanged to `Host::usage_page` for the next details.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_page: Option<UsageContinuation>,
}

/// A position in one run's complete usage report. Restart at page one on
/// `CONFLICT`, including when telemetry advanced without a flow transition.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UsageContinuation {
    /// Captured run, source and snapshot.
    pub scope: api::RuntimeProjectionScope030,
    /// Opaque fingerprint of the ordered details, flow revision and position.
    pub cursor: String,
    /// Number of admissions already returned.
    pub offset: u32,
}

/// Totals for one group, including disjoint counts of degraded activations.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UsageTotals {
    /// Number of admissions.
    pub activations: String,
    /// Admissions without any retained measurement.
    pub missing: String,
    /// Admissions with incomplete coverage of the journal or primary tokens.
    pub partial: String,
    /// Admissions with a malformed, unrelated or contradictory observation.
    pub inconsistent: String,
    /// Independent sums over the applicable admissions.
    pub metrics: UsageMetrics,
}

/// Measurements of one admitted activation.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActivationUsage {
    /// Flow-local activation.
    pub activation_id: String,
    /// Captured agent name.
    pub agent: String,
    /// Captured harness.
    pub harness: String,
    /// Captured model name, including any Start override.
    pub model: String,
    /// Overall journal and primary token quality.
    pub status: UsageStatus,
    /// Counters for this activation only.
    pub metrics: UsageMetrics,
}

// Declare each counter once so aggregation and publication stay in sync.
macro_rules! metrics {
    ($($(#[$attr:meta])* $name:ident),* $(,)?) => {
        /// Token, cost and timing measurements. Never add cache or reasoning
        /// subsets to input or output. Durations can overlap across work.
        #[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        pub struct UsageMetrics {
            $($(#[$attr])* pub $name: UsageMetric,)*
        }

        #[derive(Default)]
        struct Sums {
            $($name: Sum,)*
        }

        impl Sums {
            fn merge(&mut self, other: &Self) {
                $(self.$name.merge(other.$name);)*
            }

            fn publish(&self) -> UsageMetrics {
                UsageMetrics { $($name: self.$name.publish(),)* }
            }
        }
    };
}

metrics! {
    /// Reported input tokens, including cache.
    input_tokens,
    /// Reported output tokens, including reasoning.
    output_tokens,
    /// Input tokens read from cache.
    cache_read_tokens,
    /// Input tokens written to cache.
    cache_creation_tokens,
    /// Reasoning tokens included in output.
    reasoning_tokens,
    /// Argentic work-budget debit, which may include estimated usage.
    charged_tokens,
    /// Reported cost in billionths of a US dollar.
    cost_nano_usd,
    /// Provider streams for Argentic and usage samples for other harnesses.
    samples,
    /// Argentic transport attempts, including retries.
    wire_attempts,
    /// Argentic retries within provider streams.
    retries,
    /// Sum of Argentic provider stream latencies in milliseconds.
    provider_latency_ms,
    /// Sum of executor durations for external harnesses in milliseconds.
    elapsed_ms,
}

// Each journal row contributes at most one u64 to each sum. SQLite's
// signed 64-bit row bound keeps even a full database within u128.
#[derive(Clone, Copy, Default)]
struct Sum {
    value: Option<u128>,
    incomplete: bool,
}

impl Sum {
    fn add(&mut self, value: Option<u64>) {
        match value {
            Some(n) => self.value = Some(self.value.unwrap_or(0) + u128::from(n)),
            None => self.incomplete = true,
        }
    }

    fn merge(&mut self, other: Self) {
        if let Some(n) = other.value {
            self.value = Some(self.value.unwrap_or(0) + n);
        }
        self.incomplete |= other.incomplete;
    }

    fn publish(self) -> UsageMetric {
        UsageMetric {
            value: self.value.map(|n| n.to_string()),
            coverage: match (self.value, self.incomplete) {
                (None, _) => UsageCoverage::Unknown,
                (Some(_), true) => UsageCoverage::Partial,
                (Some(_), false) => UsageCoverage::Complete,
            },
        }
    }
}

impl Sums {
    fn tokens(&mut self, counts: Option<Counts>) {
        self.input_tokens.add(counts.map(|c| c.input));
        self.output_tokens.add(counts.map(|c| c.output));
        self.cache_read_tokens.add(counts.and_then(|c| c.read));
        self.cache_creation_tokens.add(counts.and_then(|c| c.write));
        self.reasoning_tokens.add(counts.and_then(|c| c.reasoning));
    }
}

#[derive(Default)]
struct Group {
    activations: u64,
    missing: u64,
    partial: u64,
    inconsistent: u64,
    metrics: Sums,
}

impl Group {
    fn observe(&mut self, status: UsageStatus, metrics: &Sums) {
        self.activations += 1;
        match status {
            UsageStatus::Missing => self.missing += 1,
            UsageStatus::Partial => self.partial += 1,
            UsageStatus::Inconsistent => self.inconsistent += 1,
            UsageStatus::Complete => {}
        }
        self.metrics.merge(metrics);
    }

    fn publish(self) -> UsageTotals {
        UsageTotals {
            activations: self.activations.to_string(),
            missing: self.missing.to_string(),
            partial: self.partial.to_string(),
            inconsistent: self.inconsistent.to_string(),
            metrics: self.metrics.publish(),
        }
    }
}

#[derive(Deserialize)]
struct Envelope<'a> {
    v: u8,
    kind: &'a str,
    #[serde(borrow)]
    usage: &'a RawValue,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Provider {
    usage: Option<argentic_harness::providers::Usage>,
    charged_tokens: u64,
    wire_attempts: u32,
    retries: u32,
    latency_ms: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Budget {
    charged_tokens: u64,
    cache_read_tokens: u64,
    cache_creation_tokens: u64,
    wire_attempts: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct External {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_tokens: Option<u64>,
    cache_creation_tokens: Option<u64>,
    reasoning_tokens: Option<u64>,
    cost_nano_usd: Option<u64>,
    samples: u64,
    elapsed_ms: u64,
    partial: bool,
    cost_partial: bool,
    #[serde(default)]
    token_gaps: TokenGaps,
}

#[derive(Default)]
struct Journal {
    next: u64,
    gap: bool,
    inconsistent: bool,
    closed: bool,
    budget: Option<Budget>,
    metrics: Sums,
}

impl Journal {
    fn record(&mut self, harness: &str, sequence: i64, raw: &str) {
        // A bad observation cannot break a flow or expose the raw payload.
        if self.accept(harness, sequence, raw).is_none() {
            self.gap |= !self.closed;
            self.inconsistent = true;
        }
    }

    fn accept(&mut self, harness: &str, sequence: i64, raw: &str) -> Option<()> {
        let sequence = u64::try_from(sequence).ok()?;
        if self.closed || sequence < self.next {
            return None;
        }
        self.gap |= sequence != self.next;
        self.next = sequence + 1;
        let entry: Envelope<'_> = serde_json::from_str(raw).ok()?;
        match (harness, entry.v, entry.kind) {
            ("argentic", 1, "argentic.providerUsage") => {
                self.provider(serde_json::from_str(entry.usage.get()).ok()?)?;
            }
            ("argentic", 1, "argentic.workUsage") => {
                self.budget = Some(serde_json::from_str(entry.usage.get()).ok()?);
                self.closed = true;
            }
            ("claude-code" | "opencode" | "codex", 1, "harness.workUsage") if sequence == 0 => {
                self.external(
                    serde_json::from_str(entry.usage.get()).ok()?,
                    harness != "codex",
                )?;
                self.closed = true;
            }
            _ => return None,
        }
        Some(())
    }

    fn provider(&mut self, row: Provider) -> Option<()> {
        if row.retries != row.wire_attempts.saturating_sub(1) {
            return None;
        }
        let counts = match row.usage {
            Some(u) => Some(
                Counts {
                    input: u.prompt_tokens,
                    output: u.completion_tokens,
                    read: Some(u.cache_read_tokens),
                    write: Some(u.cache_creation_tokens),
                    reasoning: u.reasoning_tokens,
                }
                .checked()?,
            ),
            None => None,
        };
        // Every measured stream debits the work budget by this saturated
        // sum. Only a stream without reported usage can carry an estimate.
        if counts.is_some_and(|c| c.input.saturating_add(c.output) != row.charged_tokens) {
            return None;
        }
        let m = &mut self.metrics;
        m.tokens(counts);
        m.samples.add(Some(1));
        m.charged_tokens.add(Some(row.charged_tokens));
        m.wire_attempts.add(Some(row.wire_attempts.into()));
        m.retries.add(Some(row.retries.into()));
        m.provider_latency_ms.add(Some(row.latency_ms));
        Some(())
    }

    fn external(&mut self, row: External, cli: bool) -> Option<()> {
        let counts = match (row.input_tokens, row.output_tokens) {
            (Some(input), Some(output)) if row.samples > 0 => Some(
                Counts {
                    input,
                    output,
                    read: row.cache_read_tokens,
                    write: row.cache_creation_tokens,
                    reasoning: row.reasoning_tokens,
                }
                .checked()?,
            ),
            (None, None)
                if row.partial
                    && row.cache_read_tokens.is_none()
                    && row.cache_creation_tokens.is_none()
                    && row.reasoning_tokens.is_none() =>
            {
                None
            }
            _ => return None,
        };
        if row.cost_nano_usd.is_none() && !row.cost_partial
            || row.samples == 0 && row.cost_nano_usd.is_some()
        {
            return None;
        }
        let m = &mut self.metrics;
        // Older CLI journals can contain a synthetic zero on one side of
        // a real response. Preserve the measured side independently. Codex
        // records deltas where zero is meaningful.
        let input = counts.filter(|c| !cli || c.input != 0);
        let output = counts.filter(|c| !cli || c.output != 0);
        m.input_tokens.add(input.map(|c| c.input));
        m.output_tokens.add(output.map(|c| c.output));
        m.cache_read_tokens.add(input.and_then(|c| c.read));
        m.cache_creation_tokens.add(input.and_then(|c| c.write));
        m.reasoning_tokens.add(output.and_then(|c| c.reasoning));
        let gaps = row.token_gaps;
        m.input_tokens.incomplete |= gaps.input;
        m.output_tokens.incomplete |= gaps.output;
        m.cache_read_tokens.incomplete |= gaps.input || gaps.read;
        m.cache_creation_tokens.incomplete |= gaps.input || gaps.write;
        m.reasoning_tokens.incomplete |= gaps.output || gaps.reasoning;
        if row.partial {
            m.tokens(None);
        }
        m.samples.add(Some(row.samples));
        m.elapsed_ms.add(Some(row.elapsed_ms));
        m.cost_nano_usd.add(row.cost_nano_usd);
        m.cost_nano_usd.incomplete |=
            row.cost_partial || (cli && (input.is_none() || output.is_none()));
        Some(())
    }

    fn finish(mut self, native: bool) -> (UsageStatus, Sums) {
        let m = &mut self.metrics;
        if let Some(budget) = self.budget {
            // A work row summarizes the very same streams. A gap can hide
            // streams, but can never make their observed sums larger.
            let agrees = |sum: Sum, total: u64| {
                let observed = sum.value.unwrap_or(0);
                observed == u128::from(total) || (self.gap && observed < u128::from(total))
            };
            if agrees(m.charged_tokens, budget.charged_tokens)
                && agrees(m.wire_attempts, budget.wire_attempts.into())
                && agrees(m.cache_read_tokens, budget.cache_read_tokens)
                && agrees(m.cache_creation_tokens, budget.cache_creation_tokens)
            {
                m.charged_tokens.value = Some(budget.charged_tokens.into());
                m.wire_attempts.value = Some(budget.wire_attempts.into());
                if self.next == 1 {
                    m.samples.add(Some(0));
                    m.retries.add(Some(0));
                }
            } else {
                self.inconsistent = true;
            }
        }
        let incomplete = !self.closed || self.gap || self.inconsistent;
        if incomplete || (native && m.input_tokens.value.is_none()) {
            m.tokens(None);
        }
        m.samples.incomplete |= incomplete;
        m.cost_nano_usd.incomplete |= native || incomplete;
        if native {
            m.charged_tokens.incomplete |= !self.closed || self.inconsistent;
            m.wire_attempts.incomplete |= !self.closed || self.inconsistent;
            m.retries.incomplete |= incomplete;
            m.provider_latency_ms.incomplete |= incomplete || m.provider_latency_ms.value.is_none();
        } else {
            m.elapsed_ms.incomplete |= incomplete;
        }
        let status = if self.inconsistent {
            UsageStatus::Inconsistent
        } else if self.next == 0 {
            UsageStatus::Missing
        } else if incomplete || m.input_tokens.incomplete || m.output_tokens.incomplete {
            UsageStatus::Partial
        } else {
            UsageStatus::Complete
        };
        (status, self.metrics)
    }
}

#[derive(Deserialize)]
struct Plan {
    agents: Vec<Agent>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Agent {
    agent_name: String,
    harness: String,
    model_name: String,
}

struct Admission<'a> {
    id: String,
    agent: &'a Agent,
    attempt: String,
    journal: Journal,
}

fn unrelated() -> crate::persistence::dto::EngineFailure {
    failure(
        "CORRELATION",
        "usage",
        "Work admission differs from the captured run",
    )
}

impl<'a> Admission<'a> {
    fn start(
        row: &sqlx::sqlite::SqliteRow,
        identity: &Value,
        capture_digest: &str,
        agents: &'a BTreeMap<String, Agent>,
    ) -> Result<Self> {
        let id: String = row.try_get("activation_id")?;
        let effect: &str = row.try_get("start_effect_id")?;
        let receipt: Value = serde_json::from_str(
            row.try_get::<Option<&str>, _>("receipt_json")?
                .ok_or_else(unrelated)?,
        )?;
        let attempt = &receipt["workAttempt"];
        if row.try_get::<&str, _>("capture_sha256")? != capture_digest
            || receipt["kind"] != "nativeOwnedHandoff030"
            || &receipt["identity"] != identity
            || receipt["effectId"] != effect
            || &attempt["identity"] != identity
            || attempt["startEffectId"] != effect
            || attempt["work"]["activationId"] != id
            || attempt["work"]["systemStartId"] != identity["systemStartId"]
            || attempt["work"]["flowInvocationId"] != identity["flowInvocationId"]
        {
            return Err(unrelated());
        }
        let agent = attempt["agent"]
            .as_str()
            .and_then(|name| agents.get(name))
            .ok_or_else(unrelated)?;
        let attempt = attempt["providerAttemptId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(unrelated)?
            .to_owned();
        Ok(Self {
            id,
            agent,
            attempt,
            journal: Journal::default(),
        })
    }

    fn observe(&mut self, row: &sqlx::sqlite::SqliteRow) {
        match row.try_get::<Option<&str>, _>("attempt_id") {
            Ok(None) => return, // Left join for an admission without a journal.
            Ok(Some(id)) if id == self.attempt => {
                if let (Ok(sequence), Ok(Some(raw))) = (
                    row.try_get::<i64, _>("sequence"),
                    row.try_get::<Option<&str>, _>("entry_json"),
                ) {
                    self.journal.record(&self.agent.harness, sequence, raw);
                    return;
                }
            }
            _ => {}
        }
        self.journal.inconsistent = true;
    }
}

#[derive(Default)]
struct Report<'a> {
    all: Group,
    harness: BTreeMap<String, Group>,
    agent: BTreeMap<String, Group>,
    model: BTreeMap<String, Group>,
    details: Vec<ActivationUsage>,
    continuation: Option<&'a UsageContinuation>,
    snapshot: Sha256,
}

impl Report<'_> {
    fn offset(&self) -> u32 {
        self.continuation.map_or(0, |next| next.offset)
    }

    fn include(&mut self, admission: Admission<'_>) -> Result<()> {
        let agent = admission.agent;
        let (status, metrics) = admission.journal.finish(agent.harness == "argentic");
        self.all.observe(status, &metrics);
        for (map, key) in [
            (&mut self.harness, &agent.harness),
            (&mut self.agent, &agent.agent_name),
            (&mut self.model, &agent.model_name),
        ] {
            map.entry(key.clone())
                .or_default()
                .observe(status, &metrics);
        }
        let detail = ActivationUsage {
            activation_id: admission.id,
            agent: agent.agent_name.clone(),
            harness: agent.harness.clone(),
            model: agent.model_name.clone(),
            status,
            metrics: metrics.publish(),
        };
        // Telemetry can change independently of the flow revision. Bind the
        // cursor to the ordered public rows, including those outside the page.
        // Hashing just the totals would miss redistribution between agents.
        serde_json::to_writer(&mut self.snapshot, &detail)?;
        if self.all.activations > u64::from(self.offset()) && self.details.len() < DETAIL_LIMIT {
            self.details.push(detail);
        }
        Ok(())
    }

    fn publish(
        mut self,
        scope: api::RuntimeProjectionScope030,
        revision: String,
    ) -> Result<UsageReport> {
        serde_json::to_writer(&mut self.snapshot, &(&scope, &revision))?;
        let cursor = |offset: u32| {
            let hash = self
                .snapshot
                .clone()
                .chain_update(offset.to_be_bytes())
                .finalize();
            format!("{hash:x}")
        };
        if let Some(next) = self.continuation {
            if next.scope != scope
                || next.offset == 0
                || !next.offset.is_multiple_of(DETAIL_LIMIT as u32)
                || u64::from(next.offset) >= self.all.activations
                || next.cursor != cursor(next.offset)
            {
                return Err(failure(
                    "CONFLICT",
                    "continuation",
                    "Usage snapshot or position changed",
                ));
            }
        }
        let end = u64::from(self.offset()) + self.details.len() as u64;
        let next_page = if end < self.all.activations {
            let offset = u32::try_from(end)
                .map_err(|_| failure("INPUT_LIMIT", "continuation", "Usage report is too large"))?;
            Some(UsageContinuation {
                scope: scope.clone(),
                cursor: cursor(offset),
                offset,
            })
        } else {
            None
        };
        let groups = |map: BTreeMap<String, Group>| {
            map.into_iter()
                .map(|(key, group)| (key, group.publish()))
                .collect()
        };
        Ok(UsageReport {
            scope,
            revision,
            details_truncated: next_page.is_some(),
            next_page,
            totals: self.all.publish(),
            by_harness: groups(self.harness),
            by_agent: groups(self.agent),
            by_model: groups(self.model),
            activations: self.details,
        })
    }
}

impl Host {
    /// Read one consistent snapshot of retained usage, also after restart.
    /// No provider is contacted. This does not start, resume or settle work.
    pub async fn usage(&self, query: &api::RuntimeProjectionQuery030) -> Result<UsageReport> {
        self.usage_page(query, None).await
    }

    /// Read up to 100 admission details and the full totals. Pass the last
    /// response's `next_page` unchanged. On `CONFLICT`, discard previous pages
    /// and restart with `None` to avoid mixing different snapshots.
    pub async fn usage_page(
        &self,
        query: &api::RuntimeProjectionQuery030,
        continuation: Option<&UsageContinuation>,
    ) -> Result<UsageReport> {
        let mut tx = self.pool.begin().await?;
        let page =
            crate::engine::projection::read_on(&self.engine, &mut tx, query.clone(), None).await?;
        let raw: String = sqlx::query_scalar(
            "SELECT capture_json FROM engine_start030_requests
             WHERE system_id=? AND invocation_id=? AND snapshot_id=?",
        )
        .bind(&page.scope.system_start_id)
        .bind(&page.flow_invocation_id)
        .bind(&page.scope.snapshot_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(unrelated)?;
        let capture: StartCapture030 = serde_json::from_str(&raw)?;
        let capture_digest = digest(serde_json::to_vec(&capture)?);
        let identity = serde_json::to_value(&capture.identity)?;
        let plan: Plan = serde_json::from_str(&capture.compiled_plan_json)?;
        let agents = plan
            .agents
            .into_iter()
            .map(|a| (a.agent_name.clone(), a))
            .collect();
        drop(capture);
        drop(raw);

        // The journal is optional. Stream by the admission and journal keys,
        // keeping only the current activation, fixed-size details and groups.
        // The native handoff contains the admitted work identity and bounded
        // envelope metadata. Never decode a receipt larger than a complete
        // work transition. Journal entries normally fit in 1 KiB and attempt
        // IDs are UUIDs. An oversized ID cannot match a nonempty native ID.
        let mut rows = sqlx::query(
            "SELECT a.activation_id,a.start_effect_id,a.capture_sha256,
                    CASE WHEN length(CAST(o.settlement_json AS BLOB)) <= ?3
                         THEN o.settlement_json END AS receipt_json,
                    CASE WHEN length(CAST(u.attempt_id AS BLOB)) > 512
                         THEN '' ELSE u.attempt_id END AS attempt_id,
                    u.sequence,
                    CASE WHEN length(CAST(u.entry_json AS BLOB)) <= 65536
                         THEN u.entry_json END AS entry_json
             FROM engine_flow030_work_admissions a
             LEFT JOIN engine_flow030_handoffs h
               ON h.system_id=a.system_id AND h.invocation_id=a.invocation_id
              AND h.effect_id=a.start_effect_id AND h.owner_epoch=a.owner_epoch
              AND h.generation=a.generation
             LEFT JOIN engine_flow030_outbox o
               ON o.system_id=a.system_id AND o.invocation_id=a.invocation_id
              AND o.effect_id=a.start_effect_id AND o.status='settled'
              AND o.settlement_json=h.receipt_json
              AND o.effect_json ->> '$.kind.kind'='start'
              AND o.effect_json ->> '$.kind.work.activationId'=a.activation_id
              AND o.effect_json ->> '$.kind.agent'=h.receipt_json ->> '$.workAttempt.agent'
             LEFT JOIN engine_argentic_usage u USING(system_id,invocation_id,activation_id)
             WHERE a.system_id=?1 AND a.invocation_id=?2
             ORDER BY a.activation_id,u.attempt_id,u.sequence",
        )
        .bind(&page.scope.system_start_id)
        .bind(&page.flow_invocation_id)
        .bind(argentic_core::MAX_WORK_TRANSITION_BYTES as i64)
        .fetch(&mut *tx);
        let mut report = Report {
            continuation,
            ..Default::default()
        };
        let mut current: Option<Admission<'_>> = None;
        while let Some(row) = rows.try_next().await? {
            let id: &str = row.try_get("activation_id")?;
            if current.as_ref().is_none_or(|a| a.id != id) {
                if let Some(admission) = current.take() {
                    report.include(admission)?;
                }
                current = Some(Admission::start(&row, &identity, &capture_digest, &agents)?);
            }
            if let Some(admission) = &mut current {
                admission.observe(&row);
            }
        }
        drop(rows);
        if let Some(admission) = current {
            report.include(admission)?;
        }
        tx.commit().await?;
        report.publish(page.scope, page.revision)
    }
}
