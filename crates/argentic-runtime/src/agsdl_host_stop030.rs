//! Native stop supervision. A joined task is not, by itself, proof that its
//! physical descendants ended; the reducer keeps such work pending until the
//! owning executor supplies its physical receipt.
use crate::agsdl_host_flow030::{self as flow, FlowControl030, FlowHost030};
use crate::persistence::{
    dto::EngineStopRequest,
    failure,
    flow030::{FlowEffect030, FlowEffectKind030, WorkRef030},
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
    let admitted = flow::request_system_stop030(runtime, pool, request).await?;
    runtime.supervisors.wake(&request.system_start_id);
    let _physical_pending = reconcile(runtime, pool, tasks, admitted.control()).await?;
    Ok(PublicStopState::Requested {
        request_id: admitted.receipt().request_id.clone(),
    })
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
        if let Some(receipt) = flow::read_retained_stop(pool, &request, current_generation).await? {
            return Ok(receipt);
        }
    }
    let admitted = flow::inspect_system_stop_request030(runtime, pool, &request)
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
    let view = control.read(pool).await?;
    if !view.state.stopping && view.state.verdict.is_none() {
        return Err(failure("CORRELATION", "stop", "Flow is not stopping"));
    }
    if view.state.stopping {
        for activation in view.state.activations.iter().filter(|work| work.physical) {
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
    let view = control.read(pool).await?;
    for row in view.effects {
        if !matches!(
            row.get("status").and_then(serde_json::Value::as_str),
            Some("uncertain" | "settled")
        ) {
            continue;
        }
        let effect: FlowEffect030 = serde_json::from_value(row["effect"].clone())?;
        if matches!(effect.kind, FlowEffectKind030::Start { .. })
            && runtime
                .supervisors
                .is_registered(&identity.system_start_id)?
        {
            // The supervisor cancels agents and calls cooperatively and joins their resources.
            // Aborting this parent would destroy the executor before physical cleanup.
            continue;
        }
        if !matches!(effect.kind, FlowEffectKind030::Start { .. })
            && runtime.supervisors.has_task(&identity.system_start_id)?
        {
            // Only a Start owns physical work under its effect request id.
            // Every other owned handoff (StopWork of a call or an approval,
            // Failure, Return, RunEnded) is empty and claimed, committed,
            // released and joined by the live supervisor itself. Its claim
            // commits before admission and its handoff commits before release,
            // and this read is not serialised with either, so a cancel here
            // could leave a tombstone that refuses admission or abort the
            // committed future before its release: the supervisor would fail
            // UNCERTAIN and the run could not finish in this process. Effects
            // without an owned task have nothing to cancel. Once the
            // supervisor task is gone, the cleanup below still runs.
            continue;
        }
        let request_id = format!("flow030:{}:{}", identity.system_start_id, effect.id);
        tasks
            .cancel_owned(&request_id)
            .await
            .map_err(|_| failure("STOP_PENDING", "", "Native flow task did not join"))?;
    }
    let view = control.read(pool).await?;
    #[cfg(test)]
    runtime.operator_test_yield("stop.reconciled").await;
    Ok(view.state.activations.iter().any(|work| work.physical))
}
