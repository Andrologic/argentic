//! Restart fencing and recovery of pending durable Stops.

use super::super::{refused, store_error, unavailable, uncertain, FlowControl030};
use super::receipt::stored_system_stop;
use super::receipt::SupersededClockTicket030;
use crate::engine::host::HostState;
use crate::persistence::{
    dto::{EngineOwner, EngineStopRequest},
    flow030::{
        FlowEffect030, FlowEffectKind030, FlowEvent030, FlowEventKind030, FlowPlan030,
        FlowState030, PhysicalEvidence030, WorkRef030,
    },
    flow_store030::{self, Apply030},
    start030::StartCapture030,
    Result,
};
use serde_json::{json, Value};
use sqlx::{sqlite::SqliteRow, Connection, Row, SqliteConnection, SqlitePool};
use std::sync::Arc;

#[cfg(test)]
#[path = "legacy_empty_tests.rs"]
mod legacy_empty_tests;

// The same lifecycle rule protects pending Stops from interruption and
// selects the runs whose cleanup can be recovered.
pub(crate) fn flow040_contracts_json() -> Result<String> {
    let contracts: Vec<_> = argentic_core::SUPPORTED_CONTRACTS
        .iter()
        .copied()
        .filter(|contract| argentic_core::uses_040_flow(contract))
        .collect();
    Ok(serde_json::to_string(&contracts)?)
}

/// Called by the native retirement supervisor, after synchronous revocation.
/// It fences ordinary operations without making uncertain effects pending again.
pub(crate) async fn revoke_generation(pool: &SqlitePool, generation: &str) -> Result<()> {
    let mut db = pool.acquire().await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    mark_interrupted_tx(&mut tx, Some(generation), None).await?;
    sqlx::query(
        "UPDATE engine_flow030_owners SET status='revoked' WHERE generation=? AND status='live'",
    )
    .bind(generation)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

pub(super) async fn pending_clock_ticket(
    db: &mut SqliteConnection,
    system_id: &str,
) -> Result<Option<SupersededClockTicket030>> {
    let pending = sqlx::query(
        "SELECT event_id,ticket_json
         FROM engine_flow030_clock_events
         JOIN engine_flow030_owners USING(system_id,invocation_id)
         WHERE system_id=? AND output_json IS NULL",
    )
    .bind(system_id)
    .fetch_optional(db)
    .await?;
    pending
        .map(|ticket| {
            Ok(SupersededClockTicket030::new(
                ticket.try_get("event_id")?,
                ticket.try_get("ticket_json")?,
            ))
        })
        .transpose()
}

pub(super) async fn mark_interrupted_tx(
    db: &mut SqliteConnection,
    generation: Option<&str>,
    system: Option<&str>,
) -> Result<()> {
    mark_interrupted_except_tx(db, generation, system, None).await
}

// A legacy Stop before the first graphless delivery emitted no RunEnded.
// The same absence of work must hold when fencing, recovering and retrying it.
const EMPTY_GRAPHLESS_RUN: &str = "json_type(r.plan_json,'$.entry') IS 'null'
    AND json_extract(r.state_json,'$.entered') IS 0
    AND json_array_length(r.state_json,'$.activations') IS 0
    AND NOT EXISTS(SELECT 1 FROM engine_flow030_outbox e
        WHERE e.system_id=r.system_id AND e.invocation_id=r.invocation_id)";

pub(super) async fn interrupted_before_delivery(
    db: &mut SqliteConnection,
    state: &FlowState030,
) -> Result<bool> {
    if !state.stopping || state.entered || !state.activations.is_empty() || state.verdict.is_some()
    {
        return Ok(false);
    }
    // An interruption alone is not proof of physical termination. An alias
    // also needs the original durable Stop for this exact invocation.
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS(SELECT 1 FROM engine_flow030_runs r
         JOIN engine_flow030_interruptions i USING(system_id)
         JOIN engine_flow030_system_stop_requests s USING(system_id,invocation_id)
         WHERE r.system_id=? AND r.invocation_id=? AND s.event_id IS NOT NULL
         AND {EMPTY_GRAPHLESS_RUN})"
    )))
    .bind(&state.identity.system_start_id)
    .bind(&state.identity.flow_invocation_id)
    .fetch_one(db)
    .await?)
}

async fn mark_interrupted_except_tx(
    db: &mut SqliteConnection,
    generation: Option<&str>,
    system: Option<&str>,
    adopted_generation: Option<&str>,
) -> Result<()> {
    crate::engine::mcp_private::interrupt_cards(db, generation, system, adopted_generation).await?;
    let interrupted = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        "INSERT OR IGNORE INTO engine_flow030_interruptions(system_id)
         SELECT o.system_id FROM engine_flow030_owners o
         JOIN engine_flow030_runs r USING(system_id,invocation_id)
         WHERE (? IS NULL OR o.generation=?) AND (? IS NULL OR o.system_id=?)
         AND (? IS NULL OR o.generation<>?)
         AND json_extract(r.state_json,'$.verdict') IS NULL
         AND NOT (json_extract(r.plan_json,'$.versions.contract') IN (SELECT value FROM json_each(?))
             AND json_extract(r.state_json,'$.stopping')
             AND NOT ({EMPTY_GRAPHLESS_RUN})
             AND EXISTS(SELECT 1 FROM engine_flow030_system_stop_requests s
                 WHERE s.system_id=r.system_id AND s.invocation_id=r.invocation_id AND s.event_id IS NOT NULL))
         RETURNING system_id"
    )))
    .bind(generation)
    .bind(generation)
    .bind(system)
    .bind(system)
    .bind(adopted_generation)
    .bind(adopted_generation)
    .bind(flow040_contracts_json()?)
    .fetch_all(&mut *db)
    .await?;
    if !interrupted.is_empty() {
        sqlx::query(crate::sqlite::INTERRUPTION_CLOCK_SCHEMA)
            .execute(&mut *db)
            .await?;
    }
    for system_id in interrupted {
        let pending = pending_clock_ticket(db, &system_id)
            .await?
            .map(|ticket| serde_json::to_string(&ticket))
            .transpose()?;
        sqlx::query(
            "INSERT INTO engine_flow030_interruption_clock(system_id,ticket_json) VALUES(?,?)",
        )
        .bind(system_id)
        .bind(pending)
        .execute(&mut *db)
        .await?;
    }
    Ok(())
}

pub(crate) async fn interrupt_run030(
    pool: &SqlitePool,
    system: &str,
    quarantine: bool,
) -> Result<()> {
    let mut db = pool.acquire().await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    mark_interrupted_tx(&mut tx, None, Some(system)).await?;
    sqlx::query(
        "UPDATE engine_flow030_owners SET status='revoked' WHERE system_id=? AND status='live'",
    )
    .bind(system)
    .execute(&mut *tx)
    .await?;
    if quarantine {
        sqlx::query(
            "INSERT INTO engine_stop_quarantine
             SELECT system_id, invocation_id FROM engine_flow030_owners WHERE system_id=?
             ON CONFLICT DO NOTHING",
        )
        .bind(system)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static RECOVERY_TEST_HOST030: HostState;
}

/// Fence unfinished runs left by an earlier application process.
pub(crate) async fn interrupt_previous_runs030(pool: &SqlitePool) -> Result<()> {
    interrupt_previous_runs_except030(pool, None).await
}

pub(crate) async fn interrupt_previous_runs_except030(
    pool: &SqlitePool,
    adopted_generation: Option<&str>,
) -> Result<()> {
    #[cfg(test)]
    let host = RECOVERY_TEST_HOST030.try_with(HostState::clone).ok();
    let mut db = pool.acquire().await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    mark_interrupted_except_tx(&mut tx, None, None, adopted_generation).await?;
    sqlx::query(
        "UPDATE engine_flow030_owners SET status='revoked' WHERE status='live'
                 AND (? IS NULL OR generation<>?)",
    )
    .bind(adopted_generation)
    .bind(adopted_generation)
    .execute(&mut *tx)
    .await?;
    #[cfg(test)]
    if let Some(host) = &host {
        host.flow030().operator_test_yield("recovery.commit").await;
    }
    tx.commit().await?;
    #[cfg(test)]
    if let Some(host) = &host {
        host.flow030().operator_test_yield("recovery.ack").await;
    }
    Ok(())
}

const STOP_RECOVERY_CANDIDATES: &str = "FROM engine_flow030_owners o
         JOIN engine_flow030_runs r USING(system_id,invocation_id)
         JOIN engine_flow030_system_stop_requests s USING(system_id,invocation_id)
         WHERE o.status='revoked' AND json_extract(r.plan_json,'$.versions.contract') IN (SELECT value FROM json_each(?))
         AND json_extract(r.state_json,'$.stopping') AND json_extract(r.state_json,'$.verdict') IS NULL
         AND s.event_id IS NOT NULL
         AND NOT EXISTS(SELECT 1 FROM engine_stop_quarantine q WHERE q.system_id=o.system_id)
         AND NOT EXISTS(SELECT 1 FROM engine_flow030_stop_resolutions a WHERE a.system_id=o.system_id)";

/// Recover cleanup authority after exclusive reopening. The scan lists run IDs
/// only. Each run's recovery reads its Stop under that run's admission lock.
pub(crate) async fn recover_pending_stops030(host: &HostState, pool: &SqlitePool) -> Result<()> {
    let systems: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT o.system_id {STOP_RECOVERY_CANDIDATES}"
    )))
    .bind(flow040_contracts_json()?)
    .fetch_all(pool)
    .await?;
    for system in systems {
        recover_stop030(host, pool, &system).await?;
    }
    // A previous host may have exited after committing proof and before unlinking.
    #[cfg(target_os = "linux")]
    for (system, executor) in
        crate::persistence::call_protocol030::committed_reap_witnesses(pool, None).await?
    {
        let _guard = host.run_admission_lock(&system).lock_owned().await;
        crate::persistence::call_protocol030::clean_reap_witness(&executor);
    }
    Ok(())
}

pub(crate) async fn recover_stop030(
    host: &HostState,
    pool: &SqlitePool,
    system: &str,
) -> Result<()> {
    let admission = host.run_admission_lock(system);
    let _guard = admission.lock().await;
    recover_stop_locked(host, pool, system, admission.clone()).await
}

pub(super) async fn recover_stop_locked(
    host: &HostState,
    pool: &SqlitePool,
    system: &str,
    admission: Arc<tokio::sync::Mutex<()>>,
) -> Result<()> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT o.invocation_id,o.owner_epoch,o.generation,s.request_json,
                (SELECT c.capture_json FROM engine_start030_requests c
                 WHERE c.system_id=o.system_id AND c.invocation_id=o.invocation_id) AS capture_json,
                count(*) OVER() AS stop_count
         {STOP_RECOVERY_CANDIDATES} AND o.system_id=?2 LIMIT 1"
    )))
    .bind(flow040_contracts_json()?)
    .bind(system)
    .fetch_optional(pool)
    .await?;
    if let Some(row) = row {
        if let Err(error) = recover_candidate_locked(host, pool, &row, system, admission).await {
            if !matches!(error.code.as_str(), "CORRELATION" | "AUTHORITY") {
                return Err(error);
            }
            host.flow030()
                .controls
                .lock()
                .map_err(|_| unavailable())?
                .remove(system);
            sqlx::query("INSERT INTO engine_stop_quarantine VALUES(?,?) ON CONFLICT DO NOTHING")
                .bind(system)
                .bind(row.try_get::<&str, _>("invocation_id")?)
                .execute(pool)
                .await?;
        }
    }
    #[cfg(target_os = "linux")]
    for (_, executor) in
        crate::persistence::call_protocol030::committed_reap_witnesses(pool, Some(system)).await?
    {
        crate::persistence::call_protocol030::clean_reap_witness(&executor);
    }
    Ok(())
}

fn stop_column<'a, T>(row: &'a SqliteRow, name: &str) -> Result<T>
where
    T: sqlx::Decode<'a, sqlx::Sqlite> + sqlx::Type<sqlx::Sqlite>,
{
    row.try_get(name).map_err(|error| match error {
        sqlx::Error::ColumnDecode { .. } => refused(),
        other => other.into(),
    })
}

async fn recover_candidate_locked(
    host: &HostState,
    pool: &SqlitePool,
    row: &SqliteRow,
    system_id: &str,
    admission: Arc<tokio::sync::Mutex<()>>,
) -> Result<()> {
    // The originating Stop has a flow event; later aliases do not. Multiple
    // originating Stops leave cleanup authority ambiguous for the whole run.
    if row.try_get::<i64, _>("stop_count")? != 1 {
        return Err(refused());
    }
    let capture: StartCapture030 = serde_json::from_str(
        stop_column::<Option<&str>>(row, "capture_json")?.ok_or_else(refused)?,
    )?;
    if capture.identity.system_start_id != system_id
        || capture.identity.flow_invocation_id != stop_column::<&str>(row, "invocation_id")?
    {
        return Err(refused());
    }
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    let owner = EngineOwner {
        system_start_id: system_id.to_owned(),
        owner_epoch: stop_column(row, "owner_epoch")?,
    };
    let control = Arc::new(FlowControl030 {
        identity: capture.identity,
        owner,
        generation: stop_column(row, "generation")?,
        admission,
    });
    let request: EngineStopRequest = serde_json::from_str(stop_column(row, "request_json")?)?;
    if request.system_start_id != system_id {
        return Err(refused());
    }
    let mut tx = pool.begin().await?;
    stored_system_stop(&mut tx, &control, &request)
        .await?
        .ok_or_else(refused)?;
    let state = flow_store030::read_state_tx(&mut tx, control.as_ref(), &control.identity)
        .await
        .map_err(store_error)?;
    let retired = interrupted_before_delivery(&mut tx, &state).await?;
    tx.commit().await?;
    if retired {
        // Keep the receipt readable without granting new Stop aliases to a
        // revoked owner that has no cleanup left to perform.
        return Ok(());
    }
    host.flow030()
        .controls
        .lock()
        .map_err(|_| unavailable())?
        .insert(control.identity.system_start_id.clone(), control.clone());
    for activation in state.activations.iter().filter(|a| a.physical) {
        if let Some(start_effect_id) = &activation.start_effect_id {
            let work = WorkRef030 {
                activation_id: activation.id.clone(),
                start_effect_id: start_effect_id.clone(),
                agent_instance_id: activation.instance_id.clone(),
            };
            if control
                .settle_unadmitted_locked(host.flow030(), pool, &work)
                .await?
                .is_some()
            {
                continue;
            }
            if let Some(stop) = activation
                .stop_effect_id
                .as_ref()
                .filter(|_| activation.agent.is_none() && activation.instance_id.is_none())
            {
                let step = plan
                    .steps
                    .iter()
                    .find(|step| Some(&step.address) == activation.step.as_ref());
                match step.map(|step| step.r#type.as_str()) {
                    // The in-memory approval waiter cannot outlive the previous host.
                    Some("approval") => {
                        control
                            .settle_reopened_work_locked(host.flow030(), pool, work, stop, false)
                            .await?
                    }
                    Some("call") => {
                        control
                            .settle_reopened_work_locked(host.flow030(), pool, work, stop, true)
                            .await?
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

impl FlowControl030 {
    async fn settle_reopened_work_locked(
        &self,
        _runtime: &super::super::FlowHost030,
        pool: &SqlitePool,
        work: WorkRef030,
        stop: &str,
        is_call: bool,
    ) -> Result<()> {
        let mut db = pool.acquire().await?;
        if is_call {
            sqlx::query("PRAGMA synchronous=FULL")
                .execute(&mut *db)
                .await?;
        }
        let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
        let state = flow_store030::read_state_tx(&mut tx, self, &self.identity)
            .await
            .map_err(store_error)?;
        if !state.activations.iter().any(|a| {
            a.id == work.activation_id && a.physical && a.stop_effect_id.as_deref() == Some(stop)
        }) || super::resolution::read(&mut tx, &self.identity.system_start_id)
            .await?
            .is_some()
        {
            return Ok(());
        }
        let start: Option<(String, String, String)> = sqlx::query_as(
            "SELECT receipt_json,owner_epoch,generation FROM engine_flow030_handoffs
             WHERE system_id=? AND invocation_id=? AND effect_id=?",
        )
        .bind(&self.identity.system_start_id)
        .bind(&self.identity.flow_invocation_id)
        .bind(&work.start_effect_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((start, epoch, generation)) = start else {
            return Ok(());
        };
        if (epoch != self.owner.owner_epoch || generation != self.generation)
            && (is_call
                || !super::super::recovery::previous_owner(
                    &mut tx,
                    &self.identity,
                    &epoch,
                    Some(&generation),
                )
                .await?)
        {
            return Ok(());
        }
        let start: Value = serde_json::from_str(&start)?;
        let expected_start = format!(
            "flow030:{}:{}",
            self.identity.system_start_id, work.start_effect_id
        );
        if start["kind"] != "nativeOwnedHandoff030"
            || start["requestId"] != expected_start
            || start["identity"] != serde_json::to_value(&self.identity)?
            || start["effectId"] != work.start_effect_id
            || start["ownerEpoch"] != epoch
            || start["generation"] != generation
            || start.get("workAttempt").is_some()
            || !state.stopping
        {
            return Err(refused());
        }
        let row = sqlx::query(
            "SELECT status,effect_json FROM engine_flow030_outbox
             WHERE system_id=? AND invocation_id=? AND effect_id=? AND owner_epoch=?",
        )
        .bind(&self.identity.system_start_id)
        .bind(&self.identity.flow_invocation_id)
        .bind(stop)
        .bind(&self.owner.owner_epoch)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(refused)?;
        let effect: FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
        if effect.id != stop
            || effect.identity != self.identity
            || !matches!(&effect.kind, FlowEffectKind030::StopWork { work: target, include_descendants: true } if target == &work)
        {
            return Err(refused());
        }
        let (kind, event_id, native_receipt_id) = if is_call {
            let Some(call_id) = crate::persistence::call_protocol030::recovered_call_end(
                &mut tx,
                &self.identity,
                &work,
                &self.owner.owner_epoch,
                &self.generation,
                true,
            )
            .await?
            else {
                return Ok(());
            };
            (
                "nativeReopenedCallStop030",
                format!("reopened-call-stop:{stop}"),
                format!("recovered-call:{call_id}"),
            )
        } else {
            (
                "nativeReopenedApprovalStop030",
                format!("reopened-approval-stop:{stop}"),
                expected_start,
            )
        };
        let event = FlowEvent030 {
            identity: self.identity.clone(),
            event_id,
            expected_revision: state.revision,
            kind: FlowEventKind030::PhysicalEnded {
                work: work.clone(),
                stop_effect_id: Some(stop.into()),
                evidence: PhysicalEvidence030 {
                    native_receipt_id,
                    descendants_joined: true,
                },
            },
        };
        let result = flow_store030::apply_tx(&mut tx, self, &event)
            .await
            .map_err(store_error)?;
        if !matches!(result, Apply030::Applied(_)) {
            return Err(refused());
        }
        super::receipt::settle_stopped_timeout_tx(&mut tx, &self.identity, &work.activation_id)
            .await?;
        if row.try_get::<&str, _>("status")? != "settled" {
            let receipt = json!({
                "kind":kind, "eventId":event.event_id,
                "startEffectId":work.start_effect_id, "stopEffectId":stop,
                "requestId":start["requestId"], "ownerEpoch":epoch,
                "generation":generation
            });
            let changed = sqlx::query(
                "UPDATE engine_flow030_outbox SET status='settled',settlement_json=?
                 WHERE system_id=? AND invocation_id=? AND effect_id=? AND owner_epoch=?
                 AND status IN ('pending','uncertain')",
            )
            .bind(receipt.to_string())
            .bind(&self.identity.system_start_id)
            .bind(&self.identity.flow_invocation_id)
            .bind(stop)
            .bind(&self.owner.owner_epoch)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if changed != 1 {
                return Err(refused());
            }
        }
        #[cfg(test)]
        _runtime.operator_test_yield("stop.recovery.commit").await;
        tx.commit().await.map_err(|_| uncertain())?;
        Ok(())
    }
}
