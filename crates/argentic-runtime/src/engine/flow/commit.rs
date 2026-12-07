//! Native event commits and readback after an uncertain acknowledgment.

use super::stop::receipt::{stop_marker, stored_system_stop, system_stop_control};
use super::{
    refused, store_error, unavailable, uncertain, work_terminal_event_id030, Authority,
    EventCommit030, FlowHost030,
};
use crate::engine::{
    host::{HostStartLease, HostState},
    runtime::dispatch::JoinedOwnedAgent030,
};
use crate::persistence::{
    self as repository,
    dto::{EngineOwner, EngineStopRequest},
    flow030::{FlowEvent030, FlowEventKind030, FlowIdentity030, FlowState030, PhysicalEvidence030},
    flow_store030::{self, Apply030, Authority030},
    flow_work_protocol030::AcceptedWorkTerminal030,
    Result,
};
use serde_json::Value;
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};

/// Only native controllers, receipt resolvers and supervisors construct events.
/// This is deliberately not a command accepting deserialized model events.
/// Called by native work persistence in its immediate transaction, before the
/// shared work COMMIT marker is installed. This never acknowledges a commit.
/// Physical termination derives only from the registry-owned join witness.
pub(crate) async fn apply_work_terminal_tx(
    runtime: &FlowHost030,
    db: &mut SqliteConnection,
    lease: &HostStartLease,
    terminal: &AcceptedWorkTerminal030,
    joined: &JoinedOwnedAgent030,
) -> Result<Apply030> {
    let identity = terminal.identity();
    let attempt = terminal.attempt();
    let work = terminal.work();
    runtime.available(identity)?;
    lease.ensure_live()?;
    let owner = lease.owner(&identity.system_start_id)?;
    if identity != attempt.identity()
        || owner != *attempt.owner()
        || lease.generation() != attempt.generation()
        || work.activation_id != attempt.work().activation_id
        || work.start_effect_id != attempt.start_effect_id()
        || work.agent_instance_id != attempt.work().agent_instance_id
        || serde_json::to_value(joined.attempt())? != serde_json::to_value(attempt)?
        || joined.request_id()
            != format!(
                "flow030:{}:{}",
                identity.system_start_id,
                attempt.start_effect_id()
            )
        || terminal.protocol_event_id() != format!("physical:{}", attempt.provider_attempt_id())
    {
        return Err(refused());
    }
    let authority = Authority {
        runtime,
        owner,
        lease,
    };
    let state = flow_store030::read_state_tx(db, &authority, identity)
        .await
        .map_err(store_error)?;
    let event_id = work_terminal_event_id030(identity, terminal.protocol_event_id())?;
    let recorded: Option<String> = sqlx::query_scalar(
        "SELECT event_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND event_id=?",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .bind(&event_id)
    .fetch_optional(&mut *db)
    .await?;
    let expected_revision = match recorded {
        Some(raw) => serde_json::from_str::<Value>(&raw)?
            .get("expectedRevision")
            .and_then(Value::as_str)
            .ok_or_else(refused)?
            .to_owned(),
        None => state.revision,
    };
    let event = FlowEvent030 {
        identity: identity.clone(),
        event_id,
        expected_revision,
        kind: FlowEventKind030::WorkResult {
            work: work.clone(),
            result: terminal.result().clone(),
            // The sealed witness already proves the future and its cleanups
            // ended. Apply that fact before the reducer routes this result,
            // so closing a group does not cancel its completed last branch.
            physical: Some(PhysicalEvidence030 {
                native_receipt_id: terminal.protocol_event_id().to_owned(),
                descendants_joined: true,
            }),
        },
    };
    let controls: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_clock_controls WHERE system_id=? AND invocation_id=? AND activation_id=? AND joined=0")
        .bind(&identity.system_start_id).bind(&identity.flow_invocation_id).bind(&work.activation_id).fetch_one(&mut *db).await?;
    if controls > 0 {
        if !matches!(terminal.result(), repository::flow030::WorkResult030::Failed {error} if error.code == "TIMEOUT")
        {
            return Err(refused());
        }
        sqlx::query("UPDATE engine_flow030_clock_controls SET joined=1 WHERE system_id=? AND invocation_id=? AND activation_id=?")
            .bind(&identity.system_start_id).bind(&identity.flow_invocation_id).bind(&work.activation_id).execute(&mut *db).await?;
    }
    // A diagnostic is persisted for the caller's transaction to commit. Its
    // later Stop cleanup still requires the native control path.
    let applied = flow_store030::apply_tx(db, &authority, &event)
        .await
        .map_err(store_error)?;
    if matches!(applied, Apply030::Diagnostic(_)) {
        // Retention happens before the work COMMIT; it grants nothing unless
        // the diagnostic and the exact native handoff are durable in SQL.
        runtime.retain_diagnostic_join(joined)?;
    }
    lease.ensure_live()?;
    Ok(applied)
}

#[cfg(test)]
pub(crate) async fn apply_native_event(
    runtime: &FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    event: &FlowEvent030,
) -> Result<Apply030> {
    // Prepared has a dedicated atomic path with its occurrence witnesses.
    if matches!(
        &event.kind,
        FlowEventKind030::Prepared { .. }
            | FlowEventKind030::SteerConsumed { .. }
            | FlowEventKind030::SteerFailed { .. }
    ) {
        return Err(refused());
    }
    let lease = host.start_lease().await?;
    let _admission = host
        .run_admission_lock(&event.identity.system_start_id)
        .lock_owned()
        .await;
    // Cleanup under an unknown commit requires the retained opaque FlowControl.
    // A generic event cannot turn its variant into retirement authority.
    let mut db = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous=FULL")
        .execute(&mut *db)
        .await?;
    let tx = db.begin_with("BEGIN IMMEDIATE").await?;
    apply_native_event_transaction030(runtime, &lease, tx, event, None).await
}

/// The caller retains the admission gate from revision read through COMMIT.
pub(crate) async fn apply_native_event_transaction030(
    runtime: &FlowHost030,
    lease: &HostStartLease,
    mut tx: sqlx::Transaction<'_, sqlx::Sqlite>,
    event: &FlowEvent030,
    clock: Option<(&crate::engine::human::HumanBroker030, &FlowState030)>,
) -> Result<Apply030> {
    let authority = Authority {
        runtime,
        owner: lease.owner(&event.identity.system_start_id)?,
        lease,
    };
    if let Some(marker) = runtime.pending_event_commit(&event.identity, &event.event_id)? {
        authority
            .owner(&mut tx, &event.identity)
            .await
            .map_err(store_error)?;
        let result = read_event_commit_tx(&mut tx, &marker.event).await?;
        if result.is_some() || !marker.rollback_readback {
            if marker.event != *event {
                return Err(refused());
            }
            tx.commit().await?;
            lease.ensure_live()?;
            if let Some(result) = result {
                runtime.acknowledge_event_commit(event);
                return Ok(result);
            }
            return Err(uncertain());
        }
    }
    reconcile_events_tx(runtime, &authority, &mut tx, &event.identity, false).await?;
    let result = flow_store030::apply_tx(&mut tx, &authority, event)
        .await
        .map_err(store_error)?;
    if let Some((broker, before)) = clock.filter(|_| matches!(result, Apply030::Applied(_))) {
        broker
            .reserve_operator_clock(&mut tx, before, &event.event_id)
            .await?;
    }
    lease.ensure_live()?;
    runtime.record_event_commit(event, true)?;
    #[cfg(test)]
    let point = match &event.kind {
        FlowEventKind030::Operator(crate::persistence::flow030::OperatorEvent030::Held {
            ..
        }) => ["operator.held.commit", "operator.held.ack"],
        FlowEventKind030::Operator(_) => ["operator.commit", "operator.ack"],
        FlowEventKind030::Deliver { .. } => ["delivery.commit", "delivery.ack"],
        _ => ["flow.commit", "flow.ack"],
    };
    #[cfg(test)]
    runtime.operator_test_yield(point[0]).await;
    tx.commit().await.map_err(|_| uncertain())?;
    #[cfg(test)]
    runtime.operator_test_yield(point[1]).await;
    lease.ensure_live().map_err(|_| uncertain())?;
    runtime.acknowledge_event_commit(event);
    Ok(result)
}

pub(super) async fn resolve_native_event_commit_tx(
    runtime: &FlowHost030,
    lease: &HostStartLease,
    mut tx: sqlx::Transaction<'_, sqlx::Sqlite>,
    event: &FlowEvent030,
) -> Result<Option<Apply030>> {
    let result = read_event_commit_tx(&mut tx, event).await?;
    tx.commit().await?;
    lease.ensure_live()?;
    if result.is_some() {
        runtime.acknowledge_event_commit(event);
    }
    Ok(result)
}

async fn read_event_commit_tx(
    db: &mut SqliteConnection,
    event: &FlowEvent030,
) -> Result<Option<Apply030>> {
    let row = sqlx::query("SELECT event_json,receipt_json,diagnostic_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND event_id=?")
        .bind(&event.identity.system_start_id).bind(&event.identity.flow_invocation_id).bind(&event.event_id).fetch_optional(&mut *db).await?;
    Ok(match row {
        None => None,
        Some(row) => {
            let raw: &str = row.try_get("event_json")?;
            if raw != serde_json::to_string(event)? {
                return Err(refused());
            }
            Some(
                if let Some(receipt) = row.try_get::<Option<&str>, _>("receipt_json")? {
                    let receipt = serde_json::from_str(receipt)?;
                    flow_store030::verify_input_readback_tx(db, event, raw, &receipt)
                        .await
                        .map_err(store_error)?;
                    Apply030::Replayed(receipt)
                } else {
                    Apply030::Diagnostic(serde_json::from_str(
                        row.try_get::<&str, _>("diagnostic_json")?,
                    )?)
                },
            )
        }
    })
}

/// Resolve durable event commits before clock processing or effect dispatch.
pub(crate) async fn reconcile_dispatch_events030(
    host: &HostState,
    pool: &SqlitePool,
    owner: &EngineOwner,
) -> Result<bool> {
    let lease = host.start_lease().await?;
    let _admission = host
        .run_admission_lock(&owner.system_start_id)
        .lock_owned()
        .await;
    reconcile_event_commits_locked030(host.flow030(), pool, &lease, owner).await
}

// The caller holds the admission gate across readback and its next mutation.
pub(crate) async fn reconcile_admission030(
    runtime: &FlowHost030,
    pool: &SqlitePool,
    lease: &HostStartLease,
    identity: &FlowIdentity030,
) -> Result<()> {
    let owner = lease.owner(&identity.system_start_id)?;
    if !reconcile_event_commits_locked030(runtime, pool, lease, &owner).await? {
        return Err(uncertain());
    }
    runtime.available(identity)
}

async fn reconcile_event_commits_locked030(
    runtime: &FlowHost030,
    pool: &SqlitePool,
    lease: &HostStartLease,
    owner: &EngineOwner,
) -> Result<bool> {
    let pending = pending_flow_events(runtime, &owner.system_start_id)?;
    if pending.is_empty() {
        return Ok(true);
    }
    let authority = Authority {
        runtime,
        lease,
        owner: owner.clone(),
    };
    let mut db = pool.acquire().await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    if !read_pending_events_tx(runtime, &authority, &mut tx, &pending, false).await? {
        return Ok(false);
    }
    tx.commit().await?;
    lease.ensure_live()?;
    for marker in &pending {
        runtime.acknowledge_event_commit(&marker.event);
    }
    Ok(true)
}

fn pending_flow_events(runtime: &FlowHost030, system_id: &str) -> Result<Vec<EventCommit030>> {
    Ok(runtime
        .event_committing
        .lock()
        .map_err(|_| unavailable())?
        .values()
        .filter(|marker| marker.event.identity.system_start_id == system_id)
        .cloned()
        .collect())
}

async fn read_pending_events_tx<A: Authority030>(
    runtime: &FlowHost030,
    authority: &A,
    tx: &mut SqliteConnection,
    pending: &[EventCommit030],
    new_stop: bool,
) -> Result<bool> {
    for marker in pending {
        let event = &marker.event;
        authority
            .owner(tx, &event.identity)
            .await
            .map_err(store_error)?;
        let committed = if let Some(request_id) = event.event_id.strip_prefix("system-stop:") {
            let request = EngineStopRequest {
                system_start_id: event.identity.system_start_id.clone(),
                request_id: request_id.into(),
                activation_id: None,
            };
            let control = system_stop_control(runtime, &request)?;
            match stored_system_stop(tx, &control, &request).await? {
                Some(receipt) if stop_marker(&receipt) != *event => return Err(refused()),
                // Another Stop request must wait for the exact request or
                // supervisor to acknowledge a previously committed Stop.
                Some(_) if new_stop => return Ok(false),
                Some(_) => true,
                None => false,
            }
        } else {
            read_event_commit_tx(tx, event).await?.is_some()
        };
        // BEGIN IMMEDIATE under admission waits out the prior writer,
        // including SQLite's rollback after cancellation. An absent row
        // for these inputs proves rollback even if COMMIT was in flight.
        if !committed && !marker.rollback_readback {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Read an already-durable commit under the same gate as a new mutation.
pub(super) async fn reconcile_events_tx<A: Authority030>(
    runtime: &FlowHost030,
    authority: &A,
    db: &mut SqliteConnection,
    identity: &FlowIdentity030,
    new_stop: bool,
) -> Result<()> {
    let pending = pending_flow_events(runtime, &identity.system_start_id)?;
    if !read_pending_events_tx(runtime, authority, db, &pending, new_stop).await? {
        return Err(uncertain());
    }
    for marker in &pending {
        runtime.acknowledge_event_commit(&marker.event);
    }
    runtime.available(identity)
}
