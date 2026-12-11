//! Native stop supervision. A joined task is not, by itself, proof that its
//! physical descendants ended; the reducer keeps such work pending until the
//! owning executor supplies its physical receipt.
use super::{FlowControl030, FlowHost030};
use crate::persistence::{
    dto::EngineStopRequest,
    failure,
    flow030::{FlowEffectKind030, WorkRef030},
    public::PublicStopState,
    Result,
};
use crate::tasks::StreamTasks;
use sqlx::SqlitePool;

/// Persist the exact system Stop before attempting any cancellation. A logical
/// receipt is not physical completion; completion remains pending until the
/// native executor and its descendants have supplied their actual receipts.
pub(crate) async fn request(
    runtime: &FlowHost030,
    pool: &SqlitePool,
    tasks: &StreamTasks,
    request: &EngineStopRequest,
) -> Result<PublicStopState> {
    let admitted = receipt::request_system_stop030(runtime, pool, request).await?;
    runtime.supervisors.wake(&request.system_start_id);
    let _physical_pending = reconcile(runtime, pool, tasks, admitted.control()).await?;
    Ok(PublicStopState::Requested {
        request_id: admitted.receipt().request_id.clone(),
    })
}

pub(crate) async fn require_unquarantined(pool: &SqlitePool, system: &str) -> Result<()> {
    let quarantined =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM engine_stop_quarantine WHERE system_id=?)")
            .bind(system)
            .fetch_one(pool)
            .await?;
    if quarantined {
        return Err(failure(
            "STOP_RECOVERY_QUARANTINED",
            "systemStartId",
            "Retained Stop failed recovery checks and needs operator attention",
        ));
    }
    Ok(())
}

/// Resume observation of a durable Stop without creating a new request or
/// treating an absent row as evidence that an uncertain commit rolled back.
pub(crate) async fn ensure(
    runtime: &FlowHost030,
    pool: &SqlitePool,
    tasks: &StreamTasks,
    system_start_id: &str,
    current_generation: &str,
) -> Result<PublicStopState> {
    if !runtime.supervisors.has_task(system_start_id)? {
        require_unquarantined(pool, system_start_id).await?;
    }
    let raw: Option<String> = sqlx::query_scalar(
        "SELECT request_json FROM engine_flow030_system_stop_requests WHERE system_id=? ORDER BY rowid DESC LIMIT 1",
    )
    .bind(system_start_id)
    .fetch_optional(pool)
    .await?;
    let Some(raw) = raw else {
        return Err(failure(
            "UNCERTAIN",
            "stop",
            "No durable Stop receipt can establish the outcome",
        ));
    };
    let request: EngineStopRequest = serde_json::from_str(&raw)?;
    if request.system_start_id != system_start_id || request.activation_id.is_some() {
        return Err(failure("CORRELATION", "stop", "Stored Stop scope differs"));
    }
    let unavailable = || failure("UNCERTAIN", "stop", "Stop receipt is unavailable");
    if !runtime.supervisors.has_task(system_start_id)? {
        if let Some(receipt) =
            receipt::read_retained_stop(pool, &request, current_generation).await?
        {
            return Ok(receipt);
        }
    }
    let admitted = receipt::inspect_system_stop_request030(runtime, pool, &request)
        .await?
        .ok_or_else(unavailable)?;
    let _physical_pending = reconcile(runtime, pool, tasks, admitted.control()).await?;
    Ok(PublicStopState::Requested {
        request_id: admitted.receipt().request_id.clone(),
    })
}

/// Reconcile one already-stopping flow under its opaque native control.
/// Admission is never held while awaiting a task join. `true` means physical
/// termination remains unproven, not that an absent task was safely stopped.
pub(crate) async fn reconcile(
    runtime: &FlowHost030,
    pool: &SqlitePool,
    tasks: &StreamTasks,
    control: &FlowControl030,
) -> Result<bool> {
    #[cfg(test)]
    runtime.operator_test_yield("stop.reconcile").await;
    let identity = control.identity();
    let state = control.read_state(pool).await?;
    if !state.stopping && state.verdict.is_none() {
        return Err(failure("CORRELATION", "stop", "Flow is not stopping"));
    }
    if state.stopping {
        for activation in state.activations.iter().filter(|work| work.physical) {
            if let Some(start_effect_id) = &activation.start_effect_id {
                let work = WorkRef030 {
                    activation_id: activation.id.clone(),
                    start_effect_id: start_effect_id.clone(),
                    agent_instance_id: activation.instance_id.clone(),
                };
                if control
                    .settle_unadmitted(runtime, pool, &work)
                    .await?
                    .is_none()
                {
                    if let Some(joined) = runtime.diagnostic_join(identity, &work.activation_id)? {
                        control
                            .settle_joined_diagnostic(runtime, pool, &joined, None, None)
                            .await?;
                    }
                }
            }
        }
    }
    #[cfg(test)]
    runtime.operator_test_yield("stop.reconcile.settled").await;
    let system = &identity.system_start_id;
    // The live supervisor cooperatively cancels and joins physical work. It
    // also owns the empty notification handoffs through release and join.
    // Neither path needs the historical effects in this reconciliation.
    if !runtime.supervisors.has_task(system)? {
        for effect in control.read_stop_candidates(pool, tasks).await? {
            // A reservation can attach while SQL is being read. Cancel only
            // effects without a supervising owner. A premature tombstone
            // can prevent the admission or release of a committed handoff.
            let managed = if matches!(effect.kind, FlowEffectKind030::Start { .. }) {
                runtime.supervisors.is_registered(system)?
            } else {
                runtime.supervisors.has_task(system)?
            };
            if managed {
                continue;
            }
            let request_id = format!("flow030:{system}:{}", effect.id);
            tasks
                .cancel_owned(&request_id)
                .await
                .map_err(|_| failure("STOP_PENDING", "", "Native flow task did not join"))?;
        }
    }
    let state = control.read_state(pool).await?;
    #[cfg(test)]
    runtime.operator_test_yield("stop.reconciled").await;
    Ok(state.activations.iter().any(|work| work.physical))
}

pub(super) mod receipt;
mod recovery;
pub(crate) mod resolution;

#[cfg(test)]
pub(crate) use receipt::{inspect_system_stop_request030, request_system_stop030};
pub(crate) use receipt::{
    read_retained_stop, request_shutdown_stop030, settle_stopped_timeout_tx,
    NativeSystemStopReceipt030, SupersededClockTicket030,
};
#[cfg(test)]
pub(crate) use recovery::RECOVERY_TEST_HOST030;
pub(crate) use recovery::{
    flow040_contracts_json, interrupt_previous_runs030, interrupt_previous_runs_except030,
    interrupt_run030, recover_pending_stops030, recover_stop030, revoke_generation,
};
