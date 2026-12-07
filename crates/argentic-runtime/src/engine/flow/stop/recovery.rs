//! Restart fencing and recovery of pending durable Stops.

use super::super::{refused, store_error, unavailable, uncertain, FlowControl030};
use super::receipt::stored_system_stop;
use super::receipt::SupersededClockTicket030;
use crate::engine::host::HostState;
use crate::persistence::{
    dto::{EngineOwner, EngineStopRequest},
    flow030::{
        FlowEffect030, FlowEffectKind030, FlowEvent030, FlowEventKind030, FlowPlan030,
        PhysicalEvidence030, WorkRef030,
    },
    flow_store030::{self, Apply030},
    start030::StartCapture030,
    Result,
};
use serde_json::{json, Value};
use sqlx::{sqlite::SqliteRow, Connection, Row, SqliteConnection, SqlitePool};
use std::sync::Arc;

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
    let interrupted = sqlx::query_scalar::<_, String>(
        "INSERT OR IGNORE INTO engine_flow030_interruptions(system_id)
         SELECT o.system_id FROM engine_flow030_owners o
         JOIN engine_flow030_runs r USING(system_id,invocation_id)
         WHERE (? IS NULL OR o.generation=?) AND (? IS NULL OR o.system_id=?)
         AND json_extract(r.state_json,'$.verdict') IS NULL
         AND NOT (json_extract(r.plan_json,'$.versions.contract') IN (SELECT value FROM json_each(?))
             AND json_extract(r.state_json,'$.stopping')
             AND EXISTS(SELECT 1 FROM engine_flow030_system_stop_requests s
                 WHERE s.system_id=r.system_id AND s.invocation_id=r.invocation_id AND s.event_id IS NOT NULL))
         RETURNING system_id"
    ).bind(generation).bind(generation).bind(system).bind(system).bind(flow040_contracts_json()?).fetch_all(&mut *db).await?;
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
    #[cfg(test)]
    let host = RECOVERY_TEST_HOST030.try_with(HostState::clone).ok();
    let mut db = pool.acquire().await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    mark_interrupted_tx(&mut tx, None, None).await?;
    sqlx::query("UPDATE engine_flow030_owners SET status='revoked' WHERE status='live'")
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

/// Recover cleanup authority after exclusive reopening of a stopped 0.4 run.
///
/// Runs only at open, before any dispatcher exists: candidate rows are read
/// before each run's shard is taken. A runtime caller must re-read them under
/// the shard.
pub(crate) async fn recover_pending_stops030(host: &HostState, pool: &SqlitePool) -> Result<()> {
    let rows = sqlx::query(
        "SELECT o.system_id,o.invocation_id,o.owner_epoch,o.generation,c.capture_json,s.request_json,
                count(*) OVER(PARTITION BY o.system_id) AS stop_count
         FROM engine_flow030_owners o
         JOIN engine_flow030_runs r USING(system_id,invocation_id)
         LEFT JOIN engine_start030_requests c USING(system_id,invocation_id)
         JOIN engine_flow030_system_stop_requests s USING(system_id,invocation_id)
         WHERE o.status='revoked' AND json_extract(r.plan_json,'$.versions.contract') IN (SELECT value FROM json_each(?))
         AND json_extract(r.state_json,'$.stopping') AND json_extract(r.state_json,'$.verdict') IS NULL
         AND s.event_id IS NOT NULL
         AND NOT EXISTS(SELECT 1 FROM engine_stop_quarantine q WHERE q.system_id=o.system_id)"
    ).bind(flow040_contracts_json()?).fetch_all(pool).await?;
    for row in rows {
        let system_id: &str = row.try_get("system_id")?;
        let admission = host.run_admission_lock(system_id);
        let _guard = admission.lock().await;
        if let Err(error) = recover_stop(host, pool, &row, system_id, admission.clone()).await {
            if !matches!(error.code.as_str(), "CORRELATION" | "AUTHORITY") {
                return Err(error);
            }
            host.flow030()
                .controls
                .lock()
                .map_err(|_| unavailable())?
                .remove(system_id);
            sqlx::query("INSERT INTO engine_stop_quarantine VALUES(?,?) ON CONFLICT DO NOTHING")
                .bind(system_id)
                .bind(row.try_get::<&str, _>("invocation_id")?)
                .execute(pool)
                .await?;
        }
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

async fn recover_stop(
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
        system_start_id: row.try_get("system_id")?,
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
    let mut db = pool.acquire().await?;
    stored_system_stop(&mut db, &control, &request)
        .await?
        .ok_or_else(refused)?;
    drop(db);
    let state = control.read_state(pool).await?;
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
            // The autonomous approval executor only owns an in-memory
            // wait. It cannot outlive the previous exclusive host.
            if let Some(stop) = activation.stop_effect_id.as_ref().filter(|_| {
                activation.agent.is_none()
                    && activation.instance_id.is_none()
                    && plan.steps.iter().any(|step| {
                        step.r#type == "approval" && Some(&step.address) == activation.step.as_ref()
                    })
            }) {
                control
                    .settle_reopened_approval_locked(pool, work, stop)
                    .await?;
            }
        }
    }
    Ok(())
}

impl FlowControl030 {
    async fn settle_reopened_approval_locked(
        &self,
        pool: &SqlitePool,
        work: WorkRef030,
        stop: &str,
    ) -> Result<()> {
        let mut db = pool.acquire().await?;
        sqlx::query("PRAGMA synchronous=FULL")
            .execute(&mut *db)
            .await?;
        let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
        let state = flow_store030::read_state_tx(&mut tx, self, &self.identity)
            .await
            .map_err(store_error)?;
        let start: Option<String> = sqlx::query_scalar(
            "SELECT receipt_json FROM engine_flow030_handoffs
             WHERE system_id=? AND invocation_id=? AND effect_id=? AND owner_epoch=? AND generation=?",
        )
        .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id)
        .bind(&work.start_effect_id).bind(&self.owner.owner_epoch).bind(&self.generation)
        .fetch_optional(&mut *tx).await?;
        let Some(start) = start else {
            return Ok(());
        };
        let start: Value = serde_json::from_str(&start)?;
        let expected_start = format!(
            "flow030:{}:{}",
            self.identity.system_start_id, work.start_effect_id
        );
        if start["kind"] != "nativeOwnedHandoff030"
            || start["requestId"] != expected_start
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
        let event = FlowEvent030 {
            identity: self.identity.clone(),
            event_id: format!("reopened-approval-stop:{stop}"),
            expected_revision: state.revision,
            kind: FlowEventKind030::PhysicalEnded {
                work: work.clone(),
                stop_effect_id: Some(stop.into()),
                evidence: PhysicalEvidence030 {
                    native_receipt_id: expected_start,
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
        if row.try_get::<&str, _>("status")? != "settled" {
            let receipt = json!({
                "kind":"nativeReopenedApprovalStop030", "eventId":event.event_id,
                "startEffectId":work.start_effect_id, "stopEffectId":stop,
                "requestId":start["requestId"], "ownerEpoch":self.owner.owner_epoch,
                "generation":self.generation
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
        tx.commit().await.map_err(|_| uncertain())?;
        Ok(())
    }
}
