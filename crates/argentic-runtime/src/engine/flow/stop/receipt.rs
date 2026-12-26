//! Persist a whole-run Stop, and authenticate its retained receipt.

use super::super::{
    reconcile_events_tx, refused, store_error, unavailable, uncertain, FlowControl030, FlowHost030,
};
use super::recovery::{interrupted_before_delivery, mark_interrupted_tx, pending_clock_ticket};
use crate::persistence::{
    self as repository,
    dto::EngineStopRequest,
    failure,
    flow030::{FlowEvent030, FlowEventKind030, FlowIdentity030, FlowState030},
    flow_store030::{self, Apply030, Authority030},
    Result,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct NativeSystemStopReceipt030 {
    pub request_id: String,
    pub identity: FlowIdentity030,
    pub owner_epoch: String,
    pub generation: String,
    pub before_revision: String,
    pub revision: String,
    pub stopping: bool,
    pub verdict: Option<String>,
    pub flow_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_clock_ticket: Option<SupersededClockTicket030>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub superseded_timeout_controls: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SupersededClockTicket030 {
    event_id: String,
    ticket_sha256: String,
}

impl SupersededClockTicket030 {
    pub(crate) fn new(event_id: &str, ticket_json: &str) -> Self {
        Self {
            event_id: event_id.into(),
            ticket_sha256: format!("{:x}", Sha256::digest(ticket_json.as_bytes())),
        }
    }
}

/// Logical acknowledgement plus a genuine cleanup capability. This wrapper is
/// not serializable and its receipt alone is not a physical termination proof.
pub(crate) struct NativeSystemStop030 {
    receipt: NativeSystemStopReceipt030,
    control: Arc<FlowControl030>,
}
impl NativeSystemStop030 {
    pub(crate) fn receipt(&self) -> &NativeSystemStopReceipt030 {
        &self.receipt
    }
    pub(crate) fn control(&self) -> &Arc<FlowControl030> {
        &self.control
    }
}

pub(in crate::engine::flow) fn stop_marker(receipt: &NativeSystemStopReceipt030) -> FlowEvent030 {
    FlowEvent030 {
        identity: receipt.identity.clone(),
        event_id: format!("system-stop:{}", receipt.request_id),
        expected_revision: receipt.before_revision.clone(),
        kind: FlowEventKind030::Stop,
    }
}

fn validate_system_stop_request(request: &EngineStopRequest) -> Result<()> {
    // A legacy activation-specific request must never acquire a broader scope.
    if request.activation_id.is_some() {
        return Err(failure(
            "PARTIAL_STOP_UNAVAILABLE",
            "activationId",
            "Native 0.3 activation Stop requires a separate scoped operation",
        ));
    }
    if request.request_id.trim().is_empty()
        || request.request_id.len() > 512
        || request.request_id.chars().any(char::is_control)
    {
        return Err(refused());
    }
    Ok(())
}

pub(in crate::engine::flow) fn system_stop_control(
    runtime: &FlowHost030,
    request: &EngineStopRequest,
) -> Result<Arc<FlowControl030>> {
    validate_system_stop_request(request)?;
    runtime
        .controls
        .lock()
        .map_err(|_| unavailable())?
        .get(&request.system_start_id)
        .cloned()
        .ok_or_else(|| {
            failure(
                "RUNTIME_UNAVAILABLE",
                "systemStartId",
                "Native 0.3 cleanup capability is unavailable",
            )
        })
}

pub(in crate::engine::flow) async fn stored_system_stop(
    db: &mut SqliteConnection,
    control: &FlowControl030,
    request: &EngineStopRequest,
) -> Result<Option<NativeSystemStopReceipt030>> {
    control
        .owner(db, &control.identity)
        .await
        .map_err(store_error)?;
    let Some((receipt, _)) = read_system_stop_tx(db, request, None).await? else {
        return Ok(None);
    };
    if receipt.identity != control.identity
        || receipt.owner_epoch != control.owner.owner_epoch
        || receipt.generation != control.generation
    {
        return Err(refused());
    }
    Ok(Some(receipt))
}

pub(super) async fn read_system_stop_tx(
    db: &mut SqliteConnection,
    request: &EngineStopRequest,
    current_generation: Option<&str>,
) -> Result<Option<(NativeSystemStopReceipt030, FlowState030)>> {
    let row = sqlx::query(
        "SELECT s.system_id,s.invocation_id,s.owner_epoch,s.generation,s.request_json,s.receipt_json,s.event_id,
                o.snapshot_id,o.capture_epoch,o.owner_epoch AS retained_owner_epoch,
                o.generation AS retained_generation,r.state_json,e.event_json
         FROM engine_flow030_system_stop_requests s
         JOIN engine_flow030_owners o USING(system_id,invocation_id)
         JOIN engine_flow030_runs r USING(system_id,invocation_id)
         LEFT JOIN engine_flow030_events e
           ON e.system_id=s.system_id AND e.invocation_id=s.invocation_id AND e.event_id=s.event_id
         WHERE s.request_id=?1 AND (?2 IS NULL OR (o.status='revoked' AND o.generation<>?2))",
    )
    .bind(&request.request_id)
    .bind(current_generation)
    .fetch_optional(&mut *db)
    .await?;
    let Some(row) = row else { return Ok(None) };
    // Stop keys, unlike controlRun IDs, are unique across the data store.
    // A caller can retry an old key after a restart on a different run.
    if row.try_get::<&str, _>("system_id")? != request.system_start_id {
        return Err(failure(
            "CORRELATION",
            "requestId",
            "This Stop request ID belongs to another run. Choose a new ID unique to this data directory",
        ));
    }
    let receipt: NativeSystemStopReceipt030 = serde_json::from_str(row.try_get("receipt_json")?)?;
    let state: FlowState030 = serde_json::from_str(row.try_get("state_json")?)?;
    let identity = &receipt.identity;
    if row.try_get::<String, _>("request_json")? != serde_json::to_string(request)?
        || receipt.request_id != request.request_id
        || identity.system_start_id != request.system_start_id
        || identity.flow_invocation_id != row.try_get::<&str, _>("invocation_id")?
        || identity.snapshot_id != row.try_get::<&str, _>("snapshot_id")?
        || identity.epoch != row.try_get::<&str, _>("capture_epoch")?
        || *identity != state.identity
        || receipt.owner_epoch != row.try_get::<&str, _>("owner_epoch")?
        || receipt.owner_epoch != row.try_get::<&str, _>("retained_owner_epoch")?
        || receipt.generation != row.try_get::<&str, _>("generation")?
        || receipt.generation != row.try_get::<&str, _>("retained_generation")?
        || receipt.flow_event_id != row.try_get::<Option<String>, _>("event_id")?
    {
        return Err(refused());
    }
    if let Some(event_id) = &receipt.flow_event_id {
        let marker = stop_marker(&receipt);
        if *event_id != marker.event_id
            || row.try_get::<Option<String>, _>("event_json")?.as_deref()
                != Some(serde_json::to_string(&marker)?.as_str())
        {
            return Err(refused());
        }
    }
    Ok(Some((receipt, state)))
}

/// Observe a committed Stop from a retired incarnation without cleanup authority.
pub(crate) async fn read_retained_stop(
    pool: &SqlitePool,
    request: &EngineStopRequest,
    current_generation: &str,
) -> Result<Option<repository::public::PublicStopState>> {
    use repository::public::PublicStopState;
    validate_system_stop_request(request)?;
    let mut db = pool.acquire().await?;
    let Some((receipt, state)) =
        read_system_stop_tx(&mut db, request, Some(current_generation)).await?
    else {
        return Ok(None);
    };
    let request_id = receipt.request_id;
    let resolution = super::resolution::read(&mut db, &request.system_start_id).await?;
    let status = if resolution.is_some() {
        PublicStopState::OperatorAttested { request_id }
    } else if (state.verdict.is_some() && !state.activations.iter().any(|work| work.physical))
        || interrupted_before_delivery(&mut db, &state).await?
    {
        PublicStopState::Confirmed { request_id }
    } else {
        PublicStopState::Uncertain { request_id }
    };
    Ok(Some(status))
}

/// Product request identity is durable and idempotent. A second request on an
/// already-stopping/terminal run records an alias without reapplying Stop.
/// This method releases the exclusion before the caller cancels/joins tasks.
pub(crate) async fn request_system_stop030(
    runtime: &FlowHost030,
    pool: &SqlitePool,
    request: &EngineStopRequest,
) -> Result<NativeSystemStop030> {
    commit_system_stop030(runtime, pool, request, false).await
}

pub(crate) async fn request_shutdown_stop030(
    runtime: &FlowHost030,
    pool: &SqlitePool,
    identity: &FlowIdentity030,
) -> Result<NativeSystemStop030> {
    let request = EngineStopRequest {
        system_start_id: identity.system_start_id.clone(),
        activation_id: None,
        request_id: format!("retire:{:x}", Sha256::digest(serde_json::to_vec(identity)?)),
    };
    commit_system_stop030(runtime, pool, &request, true).await
}

async fn commit_system_stop030(
    runtime: &FlowHost030,
    pool: &SqlitePool,
    request: &EngineStopRequest,
    interrupted: bool,
) -> Result<NativeSystemStop030> {
    let control = system_stop_control(runtime, request)?;
    #[cfg(test)]
    runtime.operator_test_yield("stop.admission").await;
    let _admission = control.admission.clone().lock_owned().await;
    let mut db = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous=FULL")
        .execute(&mut *db)
        .await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    if let Some(receipt) = stored_system_stop(&mut tx, &control, request).await? {
        tx.commit().await?;
        runtime.acknowledge_event_commit(&stop_marker(&receipt));
        return Ok(NativeSystemStop030 { receipt, control });
    }
    reconcile_events_tx(runtime, control.as_ref(), &mut tx, &control.identity, true).await?;
    let state = flow_store030::read_state_tx(&mut tx, control.as_ref(), &control.identity)
        .await
        .map_err(store_error)?;
    let mut receipt = NativeSystemStopReceipt030 {
        request_id: request.request_id.clone(),
        identity: control.identity.clone(),
        owner_epoch: control.owner.owner_epoch.clone(),
        generation: control.generation.clone(),
        before_revision: state.revision.clone(),
        revision: state.revision,
        stopping: state.stopping,
        verdict: state.verdict,
        flow_event_id: None,
        superseded_clock_ticket: None,
        superseded_timeout_controls: BTreeMap::new(),
    };
    let marker = stop_marker(&receipt);
    if !receipt.stopping && receipt.verdict.is_none() {
        if interrupted {
            mark_interrupted_tx(
                &mut tx,
                Some(&control.generation),
                Some(&control.identity.system_start_id),
            )
            .await?;
        }
        let outcome = flow_store030::apply_tx(&mut tx, control.as_ref(), &marker)
            .await
            .map_err(store_error)?;
        match outcome {
            Apply030::Applied(value) | Apply030::Replayed(value) => {
                receipt.revision = value.revision
            }
            Apply030::Diagnostic(_) => return Err(refused()),
        }
        let after = flow_store030::read_state_tx(&mut tx, control.as_ref(), &control.identity)
            .await
            .map_err(store_error)?;
        if after.revision != receipt.revision {
            return Err(refused());
        }
        receipt.stopping = after.stopping;
        receipt.verdict = after.verdict;
        receipt.flow_event_id = Some(marker.event_id.clone());
        receipt.superseded_clock_ticket =
            pending_clock_ticket(&mut tx, &control.identity.system_start_id).await?;
        receipt.superseded_timeout_controls = sqlx::query_as::<_, (String, String)>(
            "SELECT activation_id,receipt_id FROM engine_flow030_clock_controls
             WHERE system_id=? AND invocation_id=? AND joined=0",
        )
        .bind(&control.identity.system_start_id)
        .bind(&control.identity.flow_invocation_id)
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .collect();
    }
    sqlx::query("INSERT INTO engine_flow030_system_stop_requests(request_id,system_id,invocation_id,owner_epoch,generation,request_json,receipt_json,event_id) VALUES(?,?,?,?,?,?,?,?)")
        .bind(&request.request_id).bind(&control.identity.system_start_id).bind(&control.identity.flow_invocation_id).bind(&control.owner.owner_epoch).bind(&control.generation)
        .bind(serde_json::to_string(request)?).bind(serde_json::to_string(&receipt)?).bind(&receipt.flow_event_id).execute(&mut *tx).await?;
    runtime.record_event_commit(&marker, true)?;
    #[cfg(test)]
    runtime.operator_test_yield("stop.commit").await;
    tx.commit().await.map_err(|_| uncertain())?;
    #[cfg(test)]
    runtime.operator_test_yield("stop.ack").await;
    #[cfg(test)]
    runtime
        .pause_after_system_stop_commit(&request.request_id)
        .await;
    runtime.acknowledge_event_commit(&marker);
    Ok(NativeSystemStop030 { receipt, control })
}

/// The caller has already validated a joined native PhysicalEnded for this
/// activation. A previously committed machine deadline remains in history.
pub(crate) async fn settle_stopped_timeout_tx(
    db: &mut SqliteConnection,
    identity: &FlowIdentity030,
    activation_id: &str,
) -> Result<()> {
    let receipt_id: Option<String> = sqlx::query_scalar(
        "SELECT receipt_id FROM engine_flow030_clock_controls
         WHERE system_id=? AND invocation_id=? AND activation_id=? AND joined=0",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .bind(activation_id)
    .fetch_optional(&mut *db)
    .await?;
    let Some(receipt_id) = receipt_id else {
        return Ok(());
    };
    let raw: Option<String> = sqlx::query_scalar(
        "SELECT receipt_json FROM engine_flow030_system_stop_requests
         WHERE system_id=? AND invocation_id=? AND event_id IS NOT NULL",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .fetch_optional(&mut *db)
    .await?;
    if let Some(raw) = raw {
        let stop: NativeSystemStopReceipt030 = serde_json::from_str(&raw)?;
        if stop.identity != *identity
            || stop.superseded_timeout_controls.get(activation_id) != Some(&receipt_id)
        {
            return Err(refused());
        }
        sqlx::query(
            "UPDATE engine_flow030_clock_controls SET joined=1 WHERE receipt_id=? AND joined=0",
        )
        .bind(&receipt_id)
        .execute(db)
        .await?;
    }
    Ok(())
}

/// Only a matching committed request resolves an unknown Stop COMMIT. None
/// leaves its barrier in place; this read never requests or retries a Stop.
pub(crate) async fn inspect_system_stop_request030(
    runtime: &FlowHost030,
    pool: &SqlitePool,
    request: &EngineStopRequest,
) -> Result<Option<NativeSystemStop030>> {
    let control = system_stop_control(runtime, request)?;
    let _admission = control.admission.clone().lock_owned().await;
    let mut db = pool.acquire().await?;
    let mut tx = db.begin().await?;
    let receipt = stored_system_stop(&mut tx, &control, request).await?;
    tx.commit().await?;
    Ok(receipt.map(|receipt| {
        runtime.acknowledge_event_commit(&stop_marker(&receipt));
        NativeSystemStop030 { receipt, control }
    }))
}
