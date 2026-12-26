//! AgSDL 0.7 waits belong to the run. There is no physical job, timer queue
//! or independently acknowledged send to recover after a process restart.
use super::{
    commit::apply_native_event_transaction030, refused, repository, store_error, Authority,
    FlowHost030, HostState,
};
use crate::persistence::{
    dto::EngineOwner,
    flow030::{FlowEvent030, FlowEventKind030, FlowIdentity030, FlowState030},
    flow_store030::{self, Apply030},
    Result,
};
use sqlx::SqlitePool;
use std::time::Duration;

fn next(state: &FlowState030) -> Option<(&str, u64)> {
    if state.stopping || state.paused || state.verdict.is_some() {
        return None;
    }
    // The map orders equal deadlines by activation identity.
    state
        .waits
        .iter()
        .map(|(id, wait)| (id.as_str(), wait.deadline_ms))
        .min_by_key(|(_, deadline)| *deadline)
}

pub(crate) fn remaining(runtime: &FlowHost030, state: &FlowState030) -> Option<Duration> {
    let (_, deadline) = next(state)?;
    let now = runtime.humans.clock().wall_now_ms()?;
    Some(Duration::from_millis(deadline.saturating_sub(now)))
}

/// A timer firing is only a hint. Order the wake with Stop, pause,
/// cancellations and other wakes under the same gate and writer transaction.
pub(crate) async fn wake_due(
    host: &HostState,
    pool: &SqlitePool,
    owner: &EngineOwner,
    identity: &FlowIdentity030,
) -> Result<bool> {
    let lease = host.start_lease().await?;
    if owner.system_start_id != identity.system_start_id
        || lease.owner(&identity.system_start_id)? != *owner
    {
        return Err(refused());
    }
    let _admission = host
        .run_admission_lock(&identity.system_start_id)
        .lock_owned()
        .await;
    let runtime = host.flow030();
    runtime.available(identity)?;
    let authority = Authority {
        runtime,
        lease: &lease,
        owner: owner.clone(),
    };
    let mut db = pool.acquire().await?;
    let mut tx = repository::durable(&mut db).await?;
    let state = flow_store030::read_state_tx(&mut tx, &authority, identity)
        .await
        .map_err(store_error)?;
    let Some((activation, deadline)) = next(&state) else {
        tx.commit().await?;
        return Ok(false);
    };
    let Some(now_ms) = runtime
        .humans
        .clock()
        .wall_now_ms()
        .filter(|now| *now >= deadline)
    else {
        tx.commit().await?;
        return Ok(false);
    };
    let event = FlowEvent030 {
        identity: identity.clone(),
        event_id: format!("wake:{activation}"),
        expected_revision: state.revision.clone(),
        kind: FlowEventKind030::Wake {
            activation_id: activation.to_owned(),
            now_ms,
        },
    };
    match apply_native_event_transaction030(runtime, &lease, tx, &event, None).await? {
        Apply030::Applied(_) | Apply030::Replayed(_) => Ok(true),
        Apply030::Diagnostic(_) => Err(refused()),
    }
}

/// Only the exact pure continuation emitted by an accepted Wake may
/// outlive its writer. An unrelated pending effect is never a retry token.
pub(crate) async fn emitted_by_wake(
    db: &mut sqlx::SqliteConnection,
    reference: &super::PrepareRef030,
    producer: &super::Producer030,
) -> flow_store030::StoreResult<bool> {
    let id = &reference.identity;
    let rows: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT o.effect_json, e.event_id, e.event_json, e.receipt_json
         FROM engine_flow030_outbox o JOIN engine_flow030_events e USING(system_id,invocation_id,event_id)
         WHERE o.system_id=? AND o.invocation_id=? AND e.receipt_json IS NOT NULL
           AND e.event_id LIKE 'wake:%' AND e.diagnostic_json IS NULL
           AND o.effect_json ->> '$.kind.reference.prepareId'=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&reference.prepare_id)
    .fetch_all(&mut *db)
    .await?;
    let [(effect, event_id, raw, receipt)] = rows.as_slice() else {
        return Ok(false);
    };
    let effect: super::FlowEffect030 = serde_json::from_str(effect)?;
    let receipt: super::FlowReceipt030 = serde_json::from_str(receipt)?;
    let event = argentic_core::durable_json::value(raw)?;
    let Some(activation) = event
        .pointer("/kind/Wake/activation_id")
        .and_then(serde_json::Value::as_str)
    else {
        return Ok(false);
    };
    Ok(event_id == &format!("wake:{activation}")
        && event["identity"] == serde_json::to_value(id)?
        && event["eventId"] == *event_id
        && receipt.event_id == *event_id
        && receipt.effect_ids.contains(&effect.id)
        && receipt.revision == effect.revision
        && effect.identity == *id
        && matches!(effect.kind, super::FlowEffectKind030::PrepareRoute {reference: r, producer: p}
                    if r == *reference && p == *producer))
}

/// A process can die between attesting, preparing and claiming the next
/// occurrence. Keep those rows immutable and check their actual writers.
pub(crate) async fn route_owner_matches(
    db: &mut sqlx::SqliteConnection,
    reference: &super::PrepareRef030,
    producer: &super::Producer030,
    recorded: (&str, &str),
    current: (&str, &str),
) -> flow_store030::StoreResult<bool> {
    Ok(recorded == current
        || (super::recovery::previous_owner(db, &reference.identity, recorded.0, Some(recorded.1))
            .await?
            && emitted_by_wake(db, reference, producer).await?))
}
