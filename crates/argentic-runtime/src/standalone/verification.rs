//! Read-only replay inside a single SQLite snapshot. Never copy a live WAL
//! or return the verifier's private comparison values to the operator.
use super::{api, failure, Host, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Outcome for the exact snapshot and revision returned by the host.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum ReplayStatus {
    /// Flow, agent work and human/clock histories agree with retained state.
    Consistent,
    /// A mismatch was observed while work or settlement could still be in progress.
    Unsettled,
    /// A mismatch was observed for a terminal run after supervision ended.
    Diverged,
}

/// Which part of the journal first failed comparison. All labels are local
/// constants. Raw messages, paths, comparison values and event IDs stay private.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum ReplayArea {
    /// Start capture, compiled plan or source identity.
    Capture,
    /// Flow transition, event or state.
    Flow,
    /// Agent admission, decision or work journal.
    Work,
    /// Effect, settlement, handoff or physical evidence.
    Effect,
    /// Human request and durable clock arbitration.
    Human,
}

/// A read-only comparison. It does not certify external side effects,
/// authenticate provider responses or grant permission to restart a run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReplayReport {
    /// Source and run from the checked snapshot.
    pub scope: api::RuntimeProjectionScope030,
    /// Flow revision at the start of the read transaction.
    pub revision: String,
    /// Workflow verdict in the same snapshot, independent of consistency.
    pub verdict: Option<String>,
    /// Result of replaying the retained flow, agent work and clock journals.
    pub status: ReplayStatus,
    /// First category that could not be matched, if any.
    pub difference: Option<ReplayArea>,
}

impl Host {
    /// Replay one run without starting a harness, sending messages, changing
    /// ownership or reissuing effects. Limit full replays to one per host so
    /// other clients can continue to use the database for control and Stop.
    pub async fn verify(&self, query: &api::RuntimeProjectionQuery030) -> Result<ReplayReport> {
        let _slot = self
            .replay_slot
            .try_acquire()
            .map_err(|_| failure("REPLAY_BUSY", "verify", "A replay is already in progress"))?;
        // A terminal flow verdict can precede the human acknowledgement or
        // physical retirement by one transaction. Sample supervision before
        // taking the snapshot so a concurrent finish cannot convert a
        // transient mismatch into a definitive report of corruption.
        let supervising = self
            .engine
            .flow030()
            .supervisors
            .has_task(&query.system_start_id)?;
        let mut tx = self.pool.begin().await?;
        let page =
            crate::engine::projection::read_on(&self.engine, &mut tx, query.clone(), None).await?;
        let replay = crate::persistence::replay_verify030::compare_snapshot(
            &mut tx,
            &page.scope.system_start_id,
            &page.flow_invocation_id,
        )
        .await;
        tx.rollback().await?;
        let difference = match replay {
            Ok(()) => None,
            Err(field) => Some(match field.split('.').next() {
                Some("database") => {
                    return Err(failure(
                        "STORAGE",
                        "verify",
                        "Cannot read the retained journal",
                    ));
                }
                Some("run") if field == "run.state" || field.starts_with("run.state.") => {
                    ReplayArea::Flow
                }
                Some("capture" | "start" | "run") => ReplayArea::Capture,
                Some("work") => ReplayArea::Work,
                Some(
                    "effect" | "outbox" | "settlement" | "physicalEnded" | "handoff"
                    | "noAdmission" | "joinedStop" | "steer",
                ) => ReplayArea::Effect,
                Some("human") => ReplayArea::Human,
                _ => ReplayArea::Flow,
            }),
        };
        let status = match difference {
            None => ReplayStatus::Consistent,
            Some(_) if supervising || page.verdict.is_none() => ReplayStatus::Unsettled,
            Some(_) => ReplayStatus::Diverged,
        };
        Ok(ReplayReport {
            scope: page.scope,
            revision: page.revision,
            verdict: page.verdict,
            status,
            difference,
        })
    }
}
