//! A single allowance covers all native missions in one execution. Session
//! histories alone cannot order concurrent works or cover a fresh instance.

use super::session::unavailable;
use crate::{
    harness::FlowWorkAttempt030,
    persistence::{
        flow030::{FlowIdentity030, FlowPlan030, Instance030, Step030},
        Result,
    },
};
use argentic_harness::providers::{RunRequestBudget, RunRequestCheckpoint};
use futures::TryStreamExt;
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection, SqlitePool};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
mod tests;

/// Called on the resolved, qualified standalone plan. A single continuous
/// conversation keeps its existing restart format, including on older runs.
pub(crate) fn required(plan: &FlowPlan030) -> bool {
    if plan.versions.contract != argentic_core::AGSDL_070
        || !plan.steps.iter().any(|step| step.r#type == "wait")
    {
        return false;
    }
    let native: BTreeSet<_> = plan
        .agents
        .iter()
        .filter(|entry| entry["harness"] == "argentic")
        .filter_map(|entry| entry["agentName"].as_str())
        .collect();
    independent_instances(&plan.steps, |name| native.contains(name))
}

/// Use the same rule for preflight and for the captured plan used by workers.
pub(crate) fn independent_instances(steps: &[Step030], native: impl Fn(&str) -> bool) -> bool {
    let mut conversation = None;
    for step in steps.iter().filter(|step| step.r#type == "agent") {
        let (Some(name), Some(selector)) = (step.agent.as_deref(), step.instance.as_ref()) else {
            continue;
        };
        if !native(name) {
            continue;
        }
        if selector == &Instance030::New
            || conversation.is_some_and(|previous| previous != (name, selector))
        {
            return true;
        }
        conversation = Some((name, selector));
    }
    false
}

// Keep the provider attempt out of the private journal. Verification gets it
// from the authenticated handoff, along with the original admission owner.
#[derive(serde::Serialize)]
struct Binding<'a> {
    identity: &'a FlowIdentity030,
    activation: &'a str,
    owner: &'a str,
    generation: &'a str,
    start: &'a str,
    attempt: &'a str,
}

impl Binding<'_> {
    fn digest(&self, ordinal: i64, budget: Option<&str>) -> Result<String> {
        let mut hash = Sha256::new();
        serde_json::to_writer(
            &mut hash,
            &("argentic.run-budget/v1", self, ordinal, budget),
        )?;
        Ok(format!("{:x}", hash.finalize()))
    }
}

/// Each successful native work stages once after joining its own workers.
/// Sample *under* the writer lock so a previously suspended writer cannot
/// overwrite a newer balance with an older one. This is no proof of work end.
pub(super) async fn stage(
    pool: &SqlitePool,
    attempt: &FlowWorkAttempt030,
    requests: &RunRequestBudget,
) -> Result<()> {
    let identity = attempt.identity();
    let binding = Binding {
        identity,
        activation: &attempt.work().activation_id,
        owner: &attempt.owner().owner_epoch,
        generation: attempt.generation(),
        start: attempt.start_effect_id(),
        attempt: attempt.provider_attempt_id(),
    };
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
    let previous: i64 = sqlx::query_scalar(
        "SELECT coalesce(max(ordinal),0) FROM engine_argentic_run_checkpoints
         WHERE system_id=? AND invocation_id=?",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .fetch_one(&mut *tx)
    .await?;
    let ordinal = previous.checked_add(1).ok_or_else(unavailable)?;
    let budget = requests
        .idle_checkpoint()
        .map(|value| serde_json::to_string(&value))
        .transpose()?;
    let digest = binding.digest(ordinal, budget.as_deref())?;
    let staged = sqlx::query(
        "INSERT INTO engine_argentic_run_checkpoints
            (system_id,invocation_id,activation_id,ordinal,budget_json,digest)
         SELECT a.system_id,a.invocation_id,a.activation_id,?,?,?
         FROM engine_flow030_work_admissions a
         JOIN engine_flow030_owners o USING(system_id,invocation_id,owner_epoch,generation,capture_sha256)
         WHERE a.system_id=? AND a.invocation_id=? AND a.activation_id=?
           AND a.owner_epoch=? AND a.generation=? AND a.start_effect_id=?
           AND o.snapshot_id=? AND o.capture_epoch=? AND o.status='live'",
    )
    .bind(ordinal)
    .bind(budget)
    .bind(digest)
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .bind(binding.activation)
    .bind(binding.owner)
    .bind(binding.generation)
    .bind(binding.start)
    .bind(&identity.snapshot_id)
    .bind(&identity.epoch)
    .execute(&mut *tx)
    .await?;
    if staged.rows_affected() != 1 {
        return Err(unavailable());
    }
    tx.commit().await?;
    Ok(())
}

/// The caller checks all native admissions and physical ends in the same
/// transaction. Only then is the last sample known to cover every worker.
pub(crate) async fn verified(
    db: &mut SqliteConnection,
    identity: &FlowIdentity030,
    attempts: &BTreeMap<String, String>,
) -> Result<Option<RunRequestCheckpoint>> {
    let mut rows = sqlx::query(
        "SELECT c.activation_id,c.ordinal,c.budget_json,c.digest,
                a.owner_epoch,a.generation,a.start_effect_id
         FROM engine_argentic_run_checkpoints c
         LEFT JOIN engine_flow030_work_admissions a USING(system_id,invocation_id,activation_id)
         WHERE c.system_id=? AND c.invocation_id=? ORDER BY c.ordinal",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .fetch(db);
    let mut seen = BTreeSet::new();
    let mut last = None;
    while let Some(row) = rows.try_next().await? {
        // A missing joined admission or a malformed field disqualifies this
        // run. I/O errors from the query itself still propagate as STORAGE.
        let text = |name: &str| row.try_get::<&str, _>(name).map_err(|_| unavailable());
        let (activation, attempt) = attempts
            .get_key_value(text("activation_id")?)
            .ok_or_else(unavailable)?;
        let binding = Binding {
            identity,
            activation,
            owner: text("owner_epoch")?,
            generation: text("generation")?,
            start: text("start_effect_id")?,
            attempt,
        };
        let ordinal = row.try_get("ordinal").map_err(|_| unavailable())?;
        let budget = row
            .try_get::<Option<&str>, _>("budget_json")
            .map_err(|_| unavailable())?;
        if !seen.insert(activation)
            || usize::try_from(ordinal).ok() != Some(seen.len())
            || binding.digest(ordinal, budget)? != text("digest")?
        {
            return Err(unavailable());
        }
        last = budget
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| unavailable())?;
    }
    if seen.len() != attempts.len() || (!seen.is_empty() && last.is_none()) {
        return Err(unavailable());
    }
    Ok(last)
}
