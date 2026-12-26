//! Durable reducer boundary. Only the native host may construct events or implement
//! authority checks. Every entry point requires an existing BEGIN IMMEDIATE transaction.
use super::flow030::{
    number, reduce_owned_detached, reduce_owned_detached_at, EventRecord030, FlowEffect030,
    FlowEffectKind030, FlowEvent030, FlowEventKind030, FlowIdentity030, FlowInputError030,
    FlowPlan030, FlowReceipt030, FlowState030,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{sqlite::SqliteRow, Row, SqliteConnection};
use std::{collections::BTreeMap, future::Future, pin::Pin};

pub type StoreResult<T> = Result<T, StoreError030>;
pub type CheckFuture<'a> = Pin<Box<dyn Future<Output = StoreResult<()>> + Send + 'a>>;

#[derive(Debug)]
pub enum StoreError030 {
    Sql(sqlx::Error),
    Json(serde_json::Error),
    Reducer(FlowInputError030),
    Authority,
    Missing,
    Conflict,
    Blocked,
    NotClaimable,
}
impl From<sqlx::Error> for StoreError030 {
    fn from(e: sqlx::Error) -> Self {
        Self::Sql(e)
    }
}
impl From<serde_json::Error> for StoreError030 {
    fn from(e: serde_json::Error) -> Self {
        Self::Json(e)
    }
}

/// Implemented by the 0.3 native owner, not by an IPC caller. Both checks must
/// read their authoritative rows on `db`, in the caller's immediate transaction.
/// `effect` verifies receipt, full occurrence, recipient, digest and provenance.
pub trait Authority030 {
    /// Only native event writers can admit a new durable wait. Stop and
    /// cleanup authorities can still finish a run without a working clock.
    fn wait_wall_time_ms(&self) -> Option<u64> {
        None
    }

    fn owner<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        identity: &'a FlowIdentity030,
    ) -> CheckFuture<'a>;
    fn effect<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        effect: &'a FlowEffect030,
    ) -> CheckFuture<'a>;
    fn settlement<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        effect: &'a FlowEffect030,
        receipt: &'a Value,
    ) -> CheckFuture<'a>;
    fn owner_epoch(&self) -> &str;
}

#[derive(Debug)]
pub(crate) enum Apply030 {
    Applied(FlowReceipt030),
    Replayed(FlowReceipt030),
    Diagnostic(Value),
}
#[derive(Debug)]
pub struct FlowView030 {
    pub state: FlowState030,
    pub events: Vec<Value>,
    pub effects: Vec<Value>,
}

pub(crate) struct DispatchView030 {
    pub state: FlowState030,
    pub effects: Vec<Value>,
}

/// Match the storage layout while keeping the recomputed plan binding
/// independent of both persisted state fields.
pub(crate) fn bind_recomputed_plan(
    recomputed: &mut FlowState030,
    retained: &FlowState030,
    plan_json: &str,
) {
    if retained.plan_sha256.is_some() {
        recomputed.plan_json = None;
        recomputed.plan_sha256 = Some(crate::source::sha256(plan_json.as_bytes()));
    }
}

// Large input events keep their complete body in the accepted event journal.
// The state keeps the receipt and independently binds the original JSON bytes.
const INPUT_EVENT_FINGERPRINT_MIN_BYTES: usize = 1024;
// Keep short runs in the original layout. Longer runs put immutable event
// records next to the journal and retain only reducer state in the run row.
pub(crate) const INLINE_EVENT_RECORDS: usize = 64;
const INPUT_EVENT_FINGERPRINT_PREFIX: &str = "\"sha256:";

pub(crate) fn is_input_event_fingerprint(event_json: &str) -> bool {
    event_json.starts_with(INPUT_EVENT_FINGERPRINT_PREFIX)
}

pub(crate) fn input_event_fingerprint(event: &FlowEvent030, raw: &str) -> Option<String> {
    (raw.len() >= INPUT_EVENT_FINGERPRINT_MIN_BYTES
        && matches!(
            event.kind,
            FlowEventKind030::Enter { .. } | FlowEventKind030::Deliver { .. }
        ))
    .then(|| fingerprint(raw))
}

fn fingerprint(raw: &str) -> String {
    format!(
        "{INPUT_EVENT_FINGERPRINT_PREFIX}{:x}\"",
        Sha256::digest(raw.as_bytes())
    )
}

fn event_digest(raw: &str) -> String {
    crate::source::sha256(raw.as_bytes())
}

pub(crate) async fn hydrate_event_records(
    db: &mut SqliteConnection,
    state: &mut FlowState030,
) -> StoreResult<()> {
    if !state.events.is_empty() || !crate::sqlite::has_flow_event_records(db).await? {
        return Ok(());
    }
    let id = &state.identity;
    let rows = sqlx::query(
        "SELECT r.event_id,e.event_json,r.event_sha256,r.receipt_json,e.receipt_json AS journal_receipt
         FROM engine_flow030_event_records_v1 r JOIN engine_flow030_events e
         USING(system_id,invocation_id,event_id) WHERE system_id=? AND invocation_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_all(db)
    .await?;
    for row in rows {
        let record = verified_delta(&row)?;
        state.events.insert(row.try_get("event_id")?, record);
    }
    Ok(())
}

pub(crate) fn steer_event_id(effect: &str, current: bool) -> String {
    format!(
        "steer030:{}:{:x}",
        if current { "resolved" } else { "consumed" },
        Sha256::digest(effect.as_bytes())
    )
}

pub(crate) enum SteerResolution<'a> {
    Consumed,
    Refused(&'a str),
}

/// A late receipt does not change the reducer's original withdrawal.
/// Bind every displayed confirmation or failure to that precise offer.
pub(crate) fn steer_resolution<'a>(
    delivery: &super::flow030::SteerRecord030,
    kind: &'a Value,
) -> StoreResult<SteerResolution<'a>> {
    let mut expected = json!({
        "effect_id":delivery.effect_id, "work":delivery.work,
        "delivery_activation_id":delivery.delivery_activation_id,
    });
    if kind == &json!({"SteerConsumed":expected}) {
        return Ok(SteerResolution::Consumed);
    }
    let code = kind["SteerFailed"]["code"]
        .as_str()
        .ok_or(StoreError030::Conflict)?;
    expected["code"] = json!(code);
    if !matches!(
        code,
        "not-received" | "STEER_UNCERTAIN" | "CONTENT_UNAVAILABLE" | "HARNESS_REFUSED"
    ) || kind != &json!({"SteerFailed":expected})
    {
        return Err(StoreError030::Conflict);
    }
    Ok(SteerResolution::Refused(code))
}

/// Only withdrawn steers can have a late receipt outside their settlement.
/// Check the journal even when the reducer's copy is still inline. Keep a
/// detached state empty during every lookup so later keys remain accessible.
pub(crate) async fn hydrate_steer_resolutions(
    db: &mut SqliteConnection,
    state: &mut FlowState030,
) -> StoreResult<()> {
    let mut late = BTreeMap::new();
    for delivery in state
        .steer_deliveries
        .iter()
        .filter(|d| d.status == "withdrawn")
    {
        let key = steer_event_id(&delivery.effect_id, true);
        if let Some((record, _)) = accepted_record_tx(db, state, &key).await? {
            if state.events.is_empty() {
                late.insert(key, record);
            }
        }
    }
    state.events.extend(late);
    Ok(())
}

/// Read a committed event together with its independent reducer record.
/// A missing journal entry alone cannot establish that the key is unused.
pub(crate) async fn accepted_event_tx(
    db: &mut SqliteConnection,
    state: &FlowState030,
    event: &str,
) -> StoreResult<Option<(FlowReceipt030, Value)>> {
    Ok(accepted_record_tx(db, state, event)
        .await?
        .map(|(record, body)| (record.receipt, body)))
}

pub(crate) async fn accepted_record_tx(
    db: &mut SqliteConnection,
    state: &FlowState030,
    event: &str,
) -> StoreResult<Option<(EventRecord030, Value)>> {
    let id = &state.identity;
    let journal: Option<(String, String, bool)> = sqlx::query_as(
        "SELECT event_json,receipt_json,json_valid(event_json) AND json_valid(receipt_json)
         FROM engine_flow030_events
         WHERE system_id=? AND invocation_id=? AND event_id=? AND receipt_json IS NOT NULL",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(event)
    .fetch_optional(&mut *db)
    .await?;
    // Both columns have a json_valid constraint. Distinguish unreadable
    // storage from conflicting evidence before checking the detached digest.
    // Recovery may fence a conflicting run but must leave a failed read retryable.
    if matches!(journal, Some((_, _, false))) {
        return Err(sqlx::Error::Decode("Unreadable committed flow event".into()).into());
    }
    let (raw, receipt, record) = match (journal, event_record_tx(db, state, event).await?) {
        (None, None) => return Ok(None),
        (Some((raw, receipt, true)), Some(record)) => (raw, receipt, record),
        _ => return Err(StoreError030::Conflict),
    };
    let receipt: FlowReceipt030 = serde_json::from_str(&receipt)?;
    let body = argentic_core::durable_json::value(&raw)?;
    let expected = body["expectedRevision"]
        .as_str()
        .filter(|r| number::canonical(r))
        .ok_or(StoreError030::Conflict)?;
    if !retained_event_matches(&record, &raw, &receipt)?
        || body["identity"] != json!(id)
        || body["eventId"] != event
        || receipt.event_id != event
        || number::increment(expected) != receipt.revision
        || number::cmp(&receipt.revision, &state.revision).is_gt()
    {
        return Err(StoreError030::Conflict);
    }
    Ok(Some((record, body)))
}

pub(crate) async fn event_record_tx(
    db: &mut SqliteConnection,
    state: &FlowState030,
    event_id: &str,
) -> StoreResult<Option<EventRecord030>> {
    if let Some(record) = state.events.get(event_id) {
        return Ok(Some(record.clone()));
    }
    if !state.events.is_empty() || !crate::sqlite::has_flow_event_records(db).await? {
        return Ok(None);
    }
    let id = &state.identity;
    let row = sqlx::query(
        "SELECT e.event_json,r.event_sha256,r.receipt_json,e.receipt_json AS journal_receipt
         FROM engine_flow030_event_records_v1 r JOIN engine_flow030_events e
         USING(system_id,invocation_id,event_id)
         WHERE system_id=? AND invocation_id=? AND event_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(event_id)
    .fetch_optional(db)
    .await?;
    row.as_ref().map(verified_delta).transpose()
}

fn verified_delta(row: &SqliteRow) -> StoreResult<EventRecord030> {
    let raw: String = row.try_get("event_json")?;
    let receipt: &str = row.try_get("receipt_json")?;
    let journal = row.try_get::<Option<&str>, _>("journal_receipt")?;
    if event_digest(&raw) != row.try_get::<&str, _>("event_sha256")? || Some(receipt) != journal {
        // Check syntax only on a mismatch. A broken storage constraint
        // on either copy must not look like two readable conflicting proofs.
        for value in [Some(raw.as_str()), Some(receipt), journal]
            .into_iter()
            .flatten()
        {
            serde_json::from_str::<serde::de::IgnoredAny>(value)
                .map_err(|error| sqlx::Error::Decode(error.into()))?;
        }
        return Err(StoreError030::Conflict);
    }
    Ok(EventRecord030 {
        event_json: raw,
        receipt: serde_json::from_str(receipt)?,
    })
}

// Each write here follows a successful read or a fresh reduction under
// the same writer transaction. A skipped row is an incomplete write,
// not a disagreement with a previously committed event.
fn require_written(result: sqlx::sqlite::SqliteQueryResult, expected: u64) -> StoreResult<()> {
    if result.rows_affected() != expected {
        return Err(StoreError030::Sql(sqlx::Error::Protocol(
            "Incomplete flow journal write".into(),
        )));
    }
    Ok(())
}

pub(crate) async fn externalize_records(
    db: &mut SqliteConnection,
    state: &FlowState030,
) -> StoreResult<()> {
    let id = &state.identity;
    let rows = sqlx::query(
        "SELECT event_id,event_json,receipt_json FROM engine_flow030_events
         WHERE system_id=? AND invocation_id=? AND receipt_json IS NOT NULL",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_all(&mut *db)
    .await?;
    if rows.len() != state.events.len() {
        return Err(StoreError030::Conflict);
    }
    let mut records = Vec::with_capacity(rows.len());
    for row in rows {
        let event_id: &str = row.try_get("event_id")?;
        let raw: &str = row.try_get("event_json")?;
        let receipt: &str = row.try_get("receipt_json")?;
        let retained = state.events.get(event_id).ok_or(StoreError030::Conflict)?;
        if !retained_event_matches(retained, raw, &serde_json::from_str(receipt)?)? {
            return Err(StoreError030::Conflict);
        }
        records.push((event_id.to_owned(), event_digest(raw), receipt.to_owned()));
    }
    let inserted = sqlx::query(
        "INSERT INTO engine_flow030_event_records_v1
         SELECT ?,?,value ->> 0,value ->> 1,value ->> 2 FROM json_each(?)",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(serde_json::to_string(&records)?)
    .execute(db)
    .await?;
    require_written(inserted, records.len() as u64)
}

pub(crate) fn retained_event_matches(
    record: &EventRecord030,
    raw: &str,
    receipt: &FlowReceipt030,
) -> StoreResult<bool> {
    if record.receipt != *receipt {
        return Ok(false);
    }
    if is_input_event_fingerprint(&record.event_json) {
        let event: Value = argentic_core::durable_json::value(raw)?;
        return Ok(raw.len() >= INPUT_EVENT_FINGERPRINT_MIN_BYTES
            && (event["kind"]["Enter"].is_object() || event["kind"]["Deliver"].is_object())
            && record.event_json == fingerprint(raw));
    }
    Ok(record.event_json == raw)
}

pub(crate) async fn verify_input_readback_tx(
    db: &mut SqliteConnection,
    event: &FlowEvent030,
    raw: &str,
    receipt: &FlowReceipt030,
) -> StoreResult<()> {
    // Replayed Starts also bind short entries to the reducer's independent
    // record so replacing both journal copies cannot substitute a receipt.
    if matches!(event.kind, FlowEventKind030::Enter { .. })
        || (raw.len() >= INPUT_EVENT_FINGERPRINT_MIN_BYTES
            && matches!(event.kind, FlowEventKind030::Deliver { .. }))
    {
        let (state, _) = load(db, &event.identity, false).await?;
        let record = event_record_tx(db, &state, &event.event_id)
            .await?
            .ok_or(StoreError030::Missing)?;
        if !retained_event_matches(&record, raw, receipt)? {
            return Err(StoreError030::Conflict);
        }
    }
    Ok(())
}

async fn load(
    db: &mut SqliteConnection,
    identity: &FlowIdentity030,
    with_plan: bool,
) -> StoreResult<(FlowState030, Option<String>)> {
    let row = sqlx::query(
        "SELECT snapshot_id,epoch,state_json,CASE WHEN ? THEN plan_json END AS plan_json
         FROM engine_flow030_runs
         WHERE system_id=? AND invocation_id=?",
    )
    .bind(with_plan)
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .fetch_optional(db)
    .await?
    .ok_or(StoreError030::Missing)?;
    if row.try_get::<&str, _>("snapshot_id")? != identity.snapshot_id
        || row.try_get::<&str, _>("epoch")? != identity.epoch
    {
        return Err(StoreError030::Authority);
    }
    let state: FlowState030 = serde_json::from_str(row.try_get("state_json")?)?;
    if state.identity != *identity {
        return Err(StoreError030::Authority);
    }
    Ok((state, row.try_get("plan_json")?))
}

pub(crate) async fn initialize_tx<A: Authority030>(
    db: &mut SqliteConnection,
    authority: &A,
    identity: &FlowIdentity030,
    source_json: &str,
    plan_json: &str,
) -> StoreResult<()> {
    authority.owner(db, identity).await?;
    if identity.system_start_id.is_empty()
        || identity.flow_invocation_id.is_empty()
        || identity.snapshot_id.is_empty()
        || identity.epoch.is_empty()
    {
        return Err(StoreError030::Authority);
    }
    let source: Value = argentic_core::durable_json::value(source_json)?;
    let plan: FlowPlan030 = serde_json::from_str(plan_json)?;
    if source != plan.source {
        return Err(StoreError030::Conflict);
    }
    let state = serde_json::to_string(&FlowState030::new(identity.clone()))?;
    sqlx::query("INSERT INTO engine_flow030_runs(system_id,invocation_id,snapshot_id,epoch,source_json,plan_json,state_json) VALUES(?,?,?,?,?,?,?)")
        .bind(&identity.system_start_id).bind(&identity.flow_invocation_id).bind(&identity.snapshot_id).bind(&identity.epoch)
        .bind(source_json).bind(plan_json).bind(state).execute(&mut *db).await?;
    Ok(())
}

pub(crate) async fn apply_tx<A: Authority030>(
    db: &mut SqliteConnection,
    authority: &A,
    event: &FlowEvent030,
) -> StoreResult<Apply030> {
    let id = &event.identity;
    authority.owner(db, id).await?;
    let (state, plan_json) = load(db, id, true).await?;
    let encoded = serde_json::to_string(event)?;
    if let Some(row) = sqlx::query("SELECT event_json,receipt_json,diagnostic_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND event_id=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&event.event_id).fetch_optional(&mut *db).await? {
        if row.try_get::<String,_>("event_json")? != encoded { return Err(StoreError030::Conflict); }
        if let Some(receipt) = row.try_get::<Option<String>,_>("receipt_json")? {
            let receipt = serde_json::from_str(&receipt)?;
            let record = event_record_tx(db, &state, &event.event_id)
                .await?
                .ok_or(StoreError030::Conflict)?;
            if receipt != record.receipt
                || (record.event_json != encoded
                    && input_event_fingerprint(event, &encoded).as_ref() != Some(&record.event_json))
            {
                return Err(StoreError030::Conflict);
            }
            return Ok(Apply030::Replayed(receipt));
        }
        return Ok(Apply030::Diagnostic(serde_json::from_str(row.try_get::<&str,_>("diagnostic_json")?)?));
    }
    // A diagnostic is durable and non-retriable. Stop and its physical proofs
    // remain available; neither manufactures a verdict for the rejected event.
    let blocked: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND diagnostic_json IS NOT NULL)")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_one(&mut *db).await?;
    if blocked != 0
        && !matches!(&event.kind, FlowEventKind030::Stop)
        && !(state.stopping && matches!(&event.kind, FlowEventKind030::PhysicalEnded { .. }))
    {
        return Err(StoreError030::Blocked);
    }
    let was_inline = !state.events.is_empty();
    let compact = (state.events.len() >= INLINE_EVENT_RECORDS
        || (state.events.is_empty() && state.last_event_id.is_some()))
        && crate::sqlite::has_flow_event_records(db).await?;
    let plan_json = plan_json.ok_or(StoreError030::Missing)?;
    let plan_sha256 = crate::source::sha256(plan_json.as_bytes());
    let bound = match (&state.plan_json, &state.plan_sha256) {
        (None, Some(sha)) => sha == &plan_sha256,
        // The reducer verifies a legacy inline plan before accepting the event.
        (Some(_), None) => true,
        (None, None) => state.revision == "0",
        (Some(_), Some(_)) => false,
    };
    if !bound {
        return Err(StoreError030::Authority);
    }
    let plan: FlowPlan030 = serde_json::from_str(&plan_json)?;
    let at = (plan.versions.contract == argentic_core::AGSDL_070)
        .then(|| authority.wait_wall_time_ms())
        .flatten();
    let reduced = match at {
        Some(at) => reduce_owned_detached_at(&plan, state, event, at),
        None => reduce_owned_detached(&plan, state, event),
    };
    let mut transition = match reduced {
        Ok(t) => t,
        Err(FlowInputError030::UnspecifiedSharedCancellation {
            closing_join,
            affected_joins,
        }) => {
            let diagnostic = json!({"code":"UNSPECIFIED_SHARED_CANCELLATION","closingJoin":closing_join,"affectedJoins":affected_joins,"retryable":false});
            sqlx::query("INSERT INTO engine_flow030_events(system_id,invocation_id,event_id,event_json,diagnostic_json) VALUES(?,?,?,?,?)")
                .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&event.event_id).bind(&encoded).bind(diagnostic.to_string()).execute(&mut *db).await?;
            return Ok(Apply030::Diagnostic(diagnostic));
        }
        Err(e) => return Err(StoreError030::Reducer(e)),
    };
    transition.state.plan_sha256 = Some(plan_sha256);
    let receipt = serde_json::to_string(&transition.receipt)?;
    let inserted = sqlx::query("INSERT INTO engine_flow030_events(system_id,invocation_id,event_id,event_json,receipt_json) VALUES(?,?,?,?,?)")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&event.event_id).bind(&encoded).bind(&receipt).execute(&mut *db).await?;
    require_written(inserted, 1)?;
    for effect in &transition.effects {
        let inserted = sqlx::query("INSERT INTO engine_flow030_outbox(system_id,invocation_id,effect_id,event_id,effect_json,status,owner_epoch) VALUES(?,?,?,?,?,'pending',?)")
            .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&effect.id).bind(&event.event_id)
            .bind(serde_json::to_string(effect)?).bind(authority.owner_epoch()).execute(&mut *db).await?;
        require_written(inserted, 1)?;
    }
    for delivery in &transition.state.steer_deliveries {
        if delivery.resolved_event_id.as_deref() != Some(event.event_id.as_str())
            || !matches!(
                delivery.status.as_str(),
                "fallback" | "withdrawn" | "failed"
            )
        {
            continue;
        }
        let receipt = json!({"kind":"nativeSteerSuperseded030", "effectId":delivery.effect_id,
            "deliveryActivationId":delivery.delivery_activation_id, "work":delivery.work,
            "eventId":event.event_id, "resolution":delivery.status, "reason":delivery.reason});
        let changed = sqlx::query("UPDATE engine_flow030_outbox SET status='settled',settlement_json=? WHERE system_id=? AND invocation_id=? AND effect_id=? AND (status='pending' OR (? AND status='uncertain'))")
            .bind(receipt.to_string()).bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&delivery.effect_id)
            .bind(argentic_core::uses_040_flow(&plan.versions.contract))
            .execute(&mut *db).await?.rows_affected();
        if changed != 1 {
            if delivery.status == "withdrawn" {
                let status: String = sqlx::query_scalar("SELECT status FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND effect_id=?")
                    .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&delivery.effect_id).fetch_one(&mut *db).await?;
                // Stop may withdraw a message with unknown physical consumption.
                // Retain the uncertain receipt instead of obstructing cleanup or
                // asserting that the message was never delivered.
                if status == "uncertain" {
                    continue;
                }
            }
            // A lost consumption acknowledgment is not proof of non-delivery.
            // Never replay that message as a fresh work after an uncertain claim.
            return Err(StoreError030::Blocked);
        }
    }
    if let Some(fingerprint) = input_event_fingerprint(event, &encoded) {
        transition
            .state
            .events
            .get_mut(&event.event_id)
            .expect("accepted reducer event")
            .event_json = fingerprint;
    }
    if compact {
        if !was_inline {
            let inserted =
                sqlx::query("INSERT INTO engine_flow030_event_records_v1 VALUES(?,?,?,?,?)")
                    .bind(&id.system_start_id)
                    .bind(&id.flow_invocation_id)
                    .bind(&event.event_id)
                    .bind(event_digest(&encoded))
                    .bind(&receipt)
                    .execute(&mut *db)
                    .await?;
            require_written(inserted, 1)?;
        } else {
            externalize_records(db, &transition.state).await?;
        }
        transition.state.events.clear();
    }
    // Both the read and update are under the caller's immediate transaction.
    let changed = sqlx::query(
        "UPDATE engine_flow030_runs SET state_json=? WHERE system_id=? AND invocation_id=?",
    )
    .bind(serde_json::to_string(&transition.state)?)
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .execute(&mut *db)
    .await?;
    require_written(changed, 1)?;
    Ok(Apply030::Applied(transition.receipt))
}

// Files written before the checkpoint was stored can still derive it from
// their journal until the next flow transition populates the run row.
pub(crate) const RUN_HEAD030: &str = "SELECT coalesce(state_json ->> '$.lastEventId', (
        SELECT event_id FROM engine_flow030_events e
        WHERE e.rowid=(
            SELECT max(head.rowid) FROM engine_flow030_events head
            WHERE head.system_id=r.system_id AND head.invocation_id=r.invocation_id
              AND head.receipt_json IS NOT NULL
        )
    )) FROM engine_flow030_runs r WHERE system_id=? AND invocation_id=?";

pub fn eligible(state: &FlowState030, effect: &FlowEffect030) -> bool {
    if effect.identity != state.identity
        || (state.paused && !matches!(effect.kind, FlowEffectKind030::StopWork { .. }))
    {
        return false;
    }
    match &effect.kind {
        FlowEffectKind030::Start { work, .. } => {
            !state.stopping
                && state.verdict.is_none()
                && state.activations.iter().any(|a| {
                    a.id == work.activation_id
                        && a.phase == "running"
                        && a.start_effect_id.as_deref() == Some(effect.id.as_str())
                        && a.stop_effect_id.is_none()
                })
        }
        FlowEffectKind030::Steer { .. } => super::flow030::steer_effect_eligible030(state, effect),
        FlowEffectKind030::PrepareRoute { reference, .. } => {
            !state.stopping
                && state.verdict.is_none()
                && state
                    .preparations
                    .iter()
                    .any(|p| p.status == "pending" && p.reference == *reference)
        }
        FlowEffectKind030::StopWork { work, .. } => state.activations.iter().any(|a| {
            a.id == work.activation_id
                && a.physical
                && a.stop_effect_id.as_deref() == Some(effect.id.as_str())
        }),
        _ => true,
    }
}

pub(crate) async fn pending_effect_tx(
    db: &mut SqliteConnection,
    state: &FlowState030,
    effect_id: &str,
    owner_epoch: &str,
) -> StoreResult<FlowEffect030> {
    let id = &state.identity;
    let row = sqlx::query("SELECT effect_json,status,owner_epoch FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND effect_id=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(effect_id).fetch_optional(&mut *db).await?.ok_or(StoreError030::Missing)?;
    if row.try_get::<String, _>("status")? != "pending"
        || row.try_get::<String, _>("owner_epoch")? != owner_epoch
    {
        return Err(StoreError030::NotClaimable);
    }
    let effect: FlowEffect030 = serde_json::from_str(row.try_get::<&str, _>("effect_json")?)?;
    if effect.id != effect_id || !eligible(state, &effect) {
        return Err(StoreError030::NotClaimable);
    }
    Ok(effect)
}

/// Native host calls the verifier while holding the same immediate transaction.
/// After this returns, the claim is durable only once the caller commits. It is
/// deliberately recorded as uncertain before any external IO and never retried.
/// The returned value is not authority to dispatch: the native owner must hold
/// its admission exclusion across all eligibility changes, this transaction's
/// acknowledged commit, and synchronous transfer to a cancellable, joinable
/// owner. A failed or unknown commit must not result in any external IO.
pub(crate) async fn claim_tx<A: Authority030>(
    db: &mut SqliteConnection,
    authority: &A,
    id: &FlowIdentity030,
    effect_id: &str,
) -> StoreResult<FlowEffect030> {
    authority.owner(db, id).await?;
    let (state, _) = load(db, id, false).await?;
    let effect = pending_effect_tx(db, &state, effect_id, authority.owner_epoch()).await?;
    let blocked: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND diagnostic_json IS NOT NULL)")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_one(&mut *db).await?;
    if blocked != 0
        && !matches!(
            &effect.kind,
            FlowEffectKind030::StopWork { .. } | FlowEffectKind030::RunEnded { .. }
        )
    {
        return Err(StoreError030::Blocked);
    }
    authority.effect(db, &effect).await?;
    let changed = sqlx::query("UPDATE engine_flow030_outbox SET status='uncertain' WHERE system_id=? AND invocation_id=? AND effect_id=? AND status='pending' AND owner_epoch=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(effect_id).bind(authority.owner_epoch()).execute(&mut *db).await?.rows_affected();
    if changed != 1 {
        return Err(StoreError030::NotClaimable);
    }
    Ok(effect)
}

pub(crate) async fn settle_tx<A: Authority030>(
    db: &mut SqliteConnection,
    authority: &A,
    id: &FlowIdentity030,
    effect_id: &str,
    receipt: &Value,
) -> StoreResult<()> {
    authority.owner(db, id).await?;
    load(db, id, false).await?;
    let row = sqlx::query("SELECT effect_json,status,settlement_json FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND effect_id=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(effect_id).fetch_optional(&mut *db).await?.ok_or(StoreError030::Missing)?;
    let effect: FlowEffect030 = serde_json::from_str(row.try_get::<&str, _>("effect_json")?)?;
    if effect.id != effect_id || effect.identity != *id {
        return Err(StoreError030::Authority);
    }
    authority.settlement(db, &effect, receipt).await?;
    let raw = serde_json::to_string(receipt)?;
    let status: String = row.try_get("status")?;
    if status == "settled" {
        return if row
            .try_get::<Option<String>, _>("settlement_json")?
            .as_deref()
            == Some(raw.as_str())
        {
            Ok(())
        } else {
            Err(StoreError030::Conflict)
        };
    }
    if status != "uncertain" {
        return Err(StoreError030::NotClaimable);
    }
    sqlx::query("UPDATE engine_flow030_outbox SET status='settled',settlement_json=? WHERE system_id=? AND invocation_id=? AND effect_id=? AND status='uncertain'")
        .bind(raw).bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(effect_id).execute(&mut *db).await?;
    Ok(())
}

pub(crate) async fn read_state_tx<A: Authority030>(
    db: &mut SqliteConnection,
    authority: &A,
    id: &FlowIdentity030,
) -> StoreResult<FlowState030> {
    authority.owner(db, id).await?;
    Ok(load(db, id, false).await?.0)
}

/// Dispatcher reads keep unresolved effects and the Start of each work still
/// marked physical. The latter is required to detect a missing process owner.
pub(crate) async fn read_dispatch_tx<A: Authority030>(
    db: &mut SqliteConnection,
    authority: &A,
    id: &FlowIdentity030,
) -> StoreResult<DispatchView030> {
    let state = read_state_tx(db, authority, id).await?;
    let mut physical = BTreeMap::new();
    for work in state.activations.iter().filter(|work| work.physical) {
        let start = work
            .start_effect_id
            .as_deref()
            .ok_or(StoreError030::Conflict)?;
        if physical.insert(start, work).is_some() {
            return Err(StoreError030::Conflict);
        }
    }
    let starts = serde_json::to_string(&physical.keys().collect::<Vec<_>>())?;
    let rows = sqlx::query(
        "SELECT effect_id,effect_json,status,settlement_json FROM (
            SELECT rowid AS position,effect_id,effect_json,status,settlement_json
            FROM engine_flow030_outbox WHERE system_id=?1 AND invocation_id=?2
            AND status IN ('pending','uncertain')
            UNION ALL
            SELECT o.rowid AS position,o.effect_id,o.effect_json,o.status,o.settlement_json
            FROM json_each(?3) AS live
            CROSS JOIN engine_flow030_outbox AS o
              ON o.system_id=?1 AND o.invocation_id=?2 AND o.effect_id=live.value
            WHERE o.status='settled'
        ) ORDER BY position",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(starts)
    .fetch_all(db)
    .await?;
    let expected_identity = serde_json::to_value(id)?;
    let mut effects = Vec::with_capacity(rows.len());
    for row in rows {
        let effect = decode_effect(&row)?;
        let effect_id: &str = row.try_get("effect_id")?;
        if let Some(work) = physical.remove(effect_id) {
            let expected = serde_json::to_value(super::flow030::WorkRef030 {
                activation_id: work.id.clone(),
                start_effect_id: effect_id.into(),
                agent_instance_id: work.instance_id.clone(),
            })?;
            if effect["effect"]["id"] != effect_id
                || effect["effect"]["identity"] != expected_identity
                || effect["effect"]["kind"]["kind"] != "start"
                || effect["effect"]["kind"]["work"] != expected
            {
                return Err(StoreError030::Conflict);
            }
        }
        effects.push(effect);
    }
    if !physical.is_empty() {
        return Err(StoreError030::Missing);
    }
    Ok(DispatchView030 { state, effects })
}

fn decode_effect(row: &SqliteRow) -> StoreResult<Value> {
    Ok(json!({
        "effect": argentic_core::durable_json::value(row.try_get("effect_json")?)?,
        "status": row.try_get::<&str, _>("status")?,
        "settlement": row.try_get::<Option<&str>, _>("settlement_json")?
            .map(argentic_core::durable_json::value).transpose()?,
    }))
}

pub async fn read_tx<A: Authority030>(
    db: &mut SqliteConnection,
    authority: &A,
    id: &FlowIdentity030,
) -> StoreResult<FlowView030> {
    let mut state = read_state_tx(db, authority, id).await?;
    hydrate_event_records(db, &mut state).await?;
    let mut remaining = state
        .events
        .values()
        .filter(|record| is_input_event_fingerprint(&record.event_json))
        .count();
    let rows = sqlx::query("SELECT event_id,event_json,receipt_json,diagnostic_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? ORDER BY rowid")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_all(&mut *db).await?;
    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let raw: &str = row.try_get("event_json")?;
        let receipt: Option<&str> = row.try_get("receipt_json")?;
        if let Some(record) = state
            .events
            .get_mut(row.try_get::<&str, _>("event_id")?)
            .filter(|record| is_input_event_fingerprint(&record.event_json))
        {
            let receipt = serde_json::from_str(receipt.ok_or(StoreError030::Conflict)?)?;
            if !retained_event_matches(record, raw, &receipt)? {
                return Err(StoreError030::Conflict);
            }
            record.event_json = raw.into();
            remaining -= 1;
        }
        events.push(json!({"event":argentic_core::durable_json::value(raw)?,"receipt":receipt.map(argentic_core::durable_json::value).transpose()?,"diagnostic":row.try_get::<Option<&str>,_>("diagnostic_json")?.map(argentic_core::durable_json::value).transpose()?}));
    }
    if remaining != 0 {
        return Err(StoreError030::Missing);
    }
    let effects = read_effects_tx(db, id).await?;
    Ok(FlowView030 {
        state,
        events,
        effects,
    })
}

/// Read under the same transaction as the caller's authenticated state.
async fn read_effects_tx(
    db: &mut SqliteConnection,
    id: &FlowIdentity030,
) -> StoreResult<Vec<Value>> {
    let rows = sqlx::query("SELECT effect_json,status,settlement_json FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? ORDER BY rowid")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_all(&mut *db).await?;
    rows.iter().map(decode_effect).collect()
}

#[cfg(test)]
#[path = "flow_store030_tests.rs"]
mod tests;
