//! Cross-run decision metadata. Only a scoped human projection can invite an
//! answer. The inbox carries no prompt, plan, options, response or authority.
use super::{failure, inventory, Host, Result};
use crate::{
    engine::human::projection::{closing_facts, pending_filter, pending_on, Closures},
    persistence::public030::{HumanScope030, PublicHumanRequest030},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection};

const PAGE_SIZE: u32 = 64;

/// Kind of interaction required from an operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum DecisionKind {
    /// Select a declared outcome of a workflow approval.
    FlowChoice,
    /// Accept or decline the plan proposed by an agent.
    Plan,
    /// Authorize or refuse a specific agent action.
    ActionApproval,
    /// Supply a requested answer through the agent's question broker.
    Question,
}

/// One open decision. Re-read the scoped human request before presenting or
/// answering it. A deadline alone cannot establish that an answer has expired.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PendingDecision {
    /// Idempotency key of the Start that owns this request.
    pub start_request_id: String,
    /// Unique run in this data directory.
    pub system_start_id: String,
    /// Original human request identifier.
    pub request_id: String,
    /// Human request revision, distinct from the flow revision.
    pub revision: String,
    /// Interaction category, without its content.
    pub kind: DecisionKind,
    /// Exact time of opening in milliseconds since the Unix epoch.
    pub opened_at_ms: String,
    /// Authored duration in milliseconds, preserving the original number.
    pub timeout_ms: Option<String>,
    /// A run pause defers progress and leaves the human clock running.
    pub paused: bool,
}

/// Opaque continuation. Restart at page one on a CONFLICT.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InboxContinuation {
    /// Number of candidate records already inspected.
    pub offset: u32,
    /// Binds the position to the observed set of decisions.
    pub cursor: String,
}

/// A page covers up to 64 candidates, including withheld ones.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InboxPage {
    /// Verified open decisions, ordered by run then by request ID.
    pub requests: Vec<PendingDecision>,
    /// Number of candidates on this page whose evidence is unavailable.
    #[serde(default, skip_serializing_if = "super::stdio::is_zero")]
    pub unavailable_requests: u32,
    /// Use the entire value even if this page contained no readable requests.
    pub next_page: Option<InboxContinuation>,
}

// The partial clock index excludes settled history. Materialize one compact
// row per affected run before checking its state. Clock heartbeats alone do
// not change a request's deadline and must not starve a long page traversal.
const WAITING: &str = concat!(
    "WITH waiting AS MATERIALIZED (
        SELECT r.system_id,r.invocation_id,count(*) AS candidates
        FROM engine_flow030_human_requests r INDEXED BY engine_flow030_live_clock_requests_v1
        WHERE ",
    pending_filter!(),
    "
        GROUP BY r.system_id,r.invocation_id
     )
     SELECT w.system_id,w.invocation_id,w.candidates,o.owner_epoch,h.revision,
            coalesce(f.state_json ->> '$.paused',0) AS paused,",
    closing_facts!(),
    " FROM waiting w
     JOIN engine_flow030_owners o USING(system_id,invocation_id)
     JOIN engine_flow030_runs f USING(system_id,invocation_id)
     LEFT JOIN engine_human_observation h USING(system_id,invocation_id)
     WHERE o.status='live' AND f.state_json ->> '$.verdict' IS NULL
       AND NOT (f.state_json ->> '$.stopping')
       AND NOT EXISTS(SELECT 1 FROM engine_flow030_interruptions i WHERE i.system_id=w.system_id)
     ORDER BY w.system_id,w.invocation_id"
);

#[derive(Serialize)]
struct Waiting {
    closures: Closures,
    system: String,
    invocation: String,
    owner: String,
    version: Option<i64>,
    candidates: u32,
    paused: bool,
}

impl Host {
    /// Read open decisions across runs in a single transaction. No approval
    /// is claimed or answered, even when a deadline has passed.
    pub async fn inbox_page(&self, continuation: Option<&InboxContinuation>) -> Result<InboxPage> {
        let mut tx = self.pool.begin().await?;
        let mut groups = Vec::new();
        let mut total = 0u32;
        for row in sqlx::query(WAITING).fetch_all(&mut *tx).await? {
            let group = Waiting {
                closures: Closures::read(&row)?,
                system: row.try_get("system_id")?,
                invocation: row.try_get("invocation_id")?,
                owner: row.try_get("owner_epoch")?,
                version: row.try_get("revision")?,
                candidates: row.try_get("candidates")?,
                paused: row.try_get("paused")?,
            };
            total = total.checked_add(group.candidates).ok_or_else(|| {
                failure("INPUT_LIMIT", "inbox", "Too many pending human requests")
            })?;
            groups.push(group);
        }
        let cursor = |offset: u32| -> Result<InboxContinuation> {
            let input = serde_json::to_vec(&("inbox-v1", offset, &groups))?;
            Ok(InboxContinuation {
                offset,
                cursor: format!("{:x}", Sha256::digest(input)),
            })
        };
        let offset = match continuation {
            None => 0,
            Some(c)
                if c.offset > 0
                    && c.offset < total
                    && c.offset.is_multiple_of(PAGE_SIZE)
                    && cursor(c.offset)? == *c =>
            {
                c.offset
            }
            Some(_) => {
                return Err(failure(
                    "CONFLICT",
                    "continuation",
                    "Pending decisions changed",
                ))
            }
        };
        let end = offset.saturating_add(PAGE_SIZE).min(total);
        let mut page = InboxPage {
            requests: Vec::new(),
            unavailable_requests: 0,
            next_page: (end < total).then(|| cursor(end)).transpose()?,
        };
        let mut skip = offset;
        let mut remaining = end - offset;
        for group in &groups {
            if remaining == 0 {
                break;
            }
            if skip >= group.candidates {
                skip -= group.candidates;
                continue;
            }
            let take = remaining.min(group.candidates - skip);
            self.inbox_window(&mut tx, &mut page, group, skip, take)
                .await?;
            remaining -= take;
            skip = 0;
        }
        tx.commit().await?;
        Ok(page)
    }

    async fn inbox_window(
        &self,
        db: &mut SqliteConnection,
        page: &mut InboxPage,
        group: &Waiting,
        skip: u32,
        take: u32,
    ) -> Result<()> {
        let Some(start) = inventory::system_on(db, &group.system).await?.filter(|s| {
            group.version.is_some()
                && s.run.receipt.identity.flow_invocation_id == group.invocation
                && !s.run.interrupted
                && !s.run.stop_recovery_quarantined
        }) else {
            page.unavailable_requests += take;
            return Ok(());
        };
        let scope = HumanScope030 {
            system_start_id: group.system.clone(),
            source: start.run.source,
        };
        let candidates = pending_on(&self.engine, db, scope, i64::from(skip), take).await?;
        if candidates.len() != take as usize {
            return Err(failure(
                "CORRELATION",
                "inbox",
                "Inconsistent pending request inventory",
            ));
        }
        for request in candidates {
            if request.status == "cancelled" {
                continue;
            }
            if let Some(item) = summarize(group, &start.request_id, request) {
                page.requests.push(item);
            } else {
                page.unavailable_requests += 1;
            }
        }
        Ok(())
    }
}

fn summarize(
    group: &Waiting,
    start: &str,
    request: PublicHumanRequest030,
) -> Option<PendingDecision> {
    use crate::api::{HumanFact, HumanFlowContent, HumanFlowState, HumanTimeout};

    let facts = request.flow_facts().ok()??;
    if request.status != "open" || !matches!(facts.state, HumanFlowState::Open) {
        return None;
    }
    let kind = match facts.content {
        HumanFlowContent::FlowChoice { choices, .. } if !choices.is_empty() => {
            DecisionKind::FlowChoice
        }
        HumanFlowContent::ActionApproval { .. } => DecisionKind::ActionApproval,
        HumanFlowContent::Plan { .. } => DecisionKind::Plan,
        HumanFlowContent::Question {
            answer_contract: HumanFact::Available { .. },
            ..
        } => DecisionKind::Question,
        _ => return None,
    };
    let HumanFact::Available { value: clock } = facts.clock else {
        return None;
    };
    let opened = clock.opened_at_ms?;
    opened.parse::<u64>().ok()?;
    let timeout_ms = match clock.timeout_ms {
        None => None,
        Some(HumanTimeout::Number(n)) => Some(n.to_string()),
        Some(HumanTimeout::Text(text))
            if argentic_core::durable_json::value(text.as_str())
                .ok()?
                .is_number() =>
        {
            Some(text.into_string())
        }
        _ => return None,
    };
    Some(PendingDecision {
        start_request_id: start.into(),
        system_start_id: group.system.clone(),
        request_id: request.id,
        revision: request.revision,
        kind,
        opened_at_ms: opened,
        timeout_ms,
        paused: group.paused,
    })
}
