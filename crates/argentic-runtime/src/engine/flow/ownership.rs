//! Authority checks run inside the transition or outbox transaction.

use super::{digest, route_preparation::check_persisted_occurrence, FlowHost030};
use crate::engine::host::HostStartLease;
use crate::persistence::{
    dto::EngineOwner,
    flow030::{
        DeliveryOccurrence030, FlowEffect030, FlowEffectKind030, FlowIdentity030, FlowState030,
        PreparedBatch030, Producer030,
    },
    flow_store030::{self, Authority030, CheckFuture, StoreError030},
    start030::StartCapture030,
};
use serde_json::{json, Value};
use sqlx::{Row, SqliteConnection};

pub(crate) struct VerifiedCapture {
    pub(crate) raw: String,
    pub(crate) sha256: String,
    pub(crate) plan: String,
}

pub(crate) async fn check_owner(
    db: &mut SqliteConnection,
    lease: &HostStartLease,
    identity: &FlowIdentity030,
    creating: Option<&StartCapture030>,
) -> std::result::Result<EngineOwner, StoreError030> {
    lease.ensure_live().map_err(|_| StoreError030::Authority)?;
    if creating.is_none() {
        if let Some(verified) = lease.verified_capture(&identity.system_start_id) {
            let owner = lease
                .owner(&identity.system_start_id)
                .map_err(|_| StoreError030::Authority)?;
            // Compare the exact verified bytes in SQLite. An owner row alone
            // cannot prove that the capture or the separately stored plan
            // still matches what this generation verified.
            let matches: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM engine_flow030_owners o
                 JOIN engine_start030_requests s USING(system_id,invocation_id)
                 JOIN engine_flow030_runs r USING(system_id,invocation_id)
                 WHERE o.system_id=? AND o.invocation_id=? AND o.snapshot_id=?
                 AND o.capture_epoch=? AND o.owner_epoch=? AND o.generation=? AND o.status='live'
                 AND o.capture_sha256=? AND s.capture_json=? AND r.plan_json=?
                 AND r.snapshot_id=o.snapshot_id AND r.epoch=o.capture_epoch)",
            )
            .bind(&identity.system_start_id)
            .bind(&identity.flow_invocation_id)
            .bind(&identity.snapshot_id)
            .bind(&identity.epoch)
            .bind(&owner.owner_epoch)
            .bind(lease.generation())
            .bind(&verified.sha256)
            .bind(&verified.raw)
            .bind(&verified.plan)
            .fetch_one(&mut *db)
            .await?;
            if !matches {
                return Err(StoreError030::Authority);
            }
            lease.ensure_live().map_err(|_| StoreError030::Authority)?;
            return Ok(owner);
        }
    }
    let row = sqlx::query("SELECT invocation_id,snapshot_id,capture_epoch,owner_epoch,generation,status,capture_sha256 FROM engine_flow030_owners WHERE system_id=?")
        .bind(&identity.system_start_id).fetch_optional(&mut *db).await?
        .ok_or(StoreError030::Missing)?;
    if row.try_get::<String, _>("invocation_id")? != identity.flow_invocation_id
        || row.try_get::<String, _>("snapshot_id")? != identity.snapshot_id
        || row.try_get::<String, _>("capture_epoch")? != identity.epoch
        || row.try_get::<String, _>("generation")? != lease.generation()
        || row.try_get::<String, _>("status")? != "live"
    {
        return Err(StoreError030::Authority);
    }
    let owner = EngineOwner {
        system_start_id: identity.system_start_id.clone(),
        owner_epoch: row.try_get("owner_epoch")?,
    };
    let retained: Option<String> = sqlx::query_scalar(
        "SELECT capture_json FROM engine_start030_requests WHERE system_id=? AND invocation_id=?",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .fetch_optional(&mut *db)
    .await?;
    let capture: StartCapture030 = match retained.as_deref() {
        Some(raw) => {
            // The final Start check runs after INSERT but before begin_commit
            // retains its owner in memory. Only this exact native capture may
            // bridge that interval. Replays have no matching creating capture.
            let current_start = match creating {
                Some(expected) if expected.identity == *identity && owner.owner_epoch == "0" => {
                    serde_json::to_string(expected)? == raw
                }
                _ => false,
            };
            if !current_start {
                if lease
                    .owner(&identity.system_start_id)
                    .map_err(|_| StoreError030::Authority)?
                    != owner
                {
                    return Err(StoreError030::Authority);
                }
            } else if let Ok(existing) = lease.owner(&identity.system_start_id) {
                if existing != owner {
                    return Err(StoreError030::Authority);
                }
            }
            serde_json::from_str(raw)?
        }
        None => creating
            .filter(|c| c.identity == *identity)
            .cloned()
            .ok_or(StoreError030::Authority)?,
    };
    let sha256: String = row.try_get("capture_sha256")?;
    if capture.identity != *identity
        || digest(&capture).map_err(|_| StoreError030::Authority)? != sha256
    {
        return Err(StoreError030::Authority);
    }
    if let Some(raw) = retained {
        let matches: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM engine_flow030_runs
             WHERE system_id=? AND invocation_id=? AND snapshot_id=? AND epoch=? AND plan_json=?)",
        )
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .bind(&identity.snapshot_id)
        .bind(&identity.epoch)
        .bind(&capture.compiled_plan_json)
        .fetch_one(&mut *db)
        .await?;
        if !matches {
            return Err(StoreError030::Authority);
        }
        if creating.is_none() {
            lease.cache_verified_capture(
                &identity.system_start_id,
                VerifiedCapture {
                    raw,
                    sha256,
                    plan: capture.compiled_plan_json,
                },
            );
        }
    }
    lease.ensure_live().map_err(|_| StoreError030::Authority)?;
    Ok(owner)
}

pub(crate) struct Authority<'a> {
    pub(crate) runtime: &'a FlowHost030,
    pub(crate) lease: &'a HostStartLease,
    pub(crate) owner: EngineOwner,
}

/// Resolve the occurrence against the committed native Prepared event, including
/// its producer and batch position. Equal payloads at different indices stay distinct.
async fn check_occurrence(
    db: &mut SqliteConnection,
    state: &FlowState030,
    occurrence: &DeliveryOccurrence030,
    message: &Option<String>,
    item: &Option<String>,
    producer: &Option<Producer030>,
) -> std::result::Result<(), StoreError030> {
    let preparation_id = state
        .preparation_receipts
        .get(&occurrence.native_receipt_id)
        .ok_or(StoreError030::Authority)?;
    let preparation = state
        .preparations
        .iter()
        .find(|p| p.reference.prepare_id == *preparation_id && p.status == "consumed")
        .ok_or(StoreError030::Authority)?;
    if producer.as_ref() != Some(&preparation.producer) {
        return Err(StoreError030::Authority);
    }
    let mut matching = Vec::new();
    let records = if state.events.is_empty() {
        let id = &state.identity;
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT event_id FROM engine_flow030_events WHERE system_id=? AND invocation_id=?
             AND receipt_json IS NOT NULL AND event_json ->> '$.kind.Prepared.native_receipt_id'=?",
        )
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&occurrence.native_receipt_id)
        .fetch_all(&mut *db)
        .await?;
        let mut records = Vec::new();
        for id in ids {
            records.push(
                flow_store030::event_record_tx(db, state, &id)
                    .await?
                    .ok_or(StoreError030::Authority)?,
            );
        }
        records
    } else {
        state.events.values().cloned().collect()
    };
    for record in records {
        let event: Value = serde_json::from_str(&record.event_json)?;
        if let Some(prepared) = event.pointer("/kind/Prepared") {
            if prepared.get("native_receipt_id").and_then(Value::as_str)
                == Some(&occurrence.native_receipt_id)
                && prepared.get("reference") == Some(&serde_json::to_value(&preparation.reference)?)
            {
                matching.push(
                    prepared
                        .get("result")
                        .and_then(|r| r.pointer("/Ready/batches"))
                        .cloned()
                        .ok_or(StoreError030::Authority)?,
                );
            }
        }
    }
    if matching.len() != 1 {
        return Err(StoreError030::Authority);
    }
    let batches: Vec<PreparedBatch030> = serde_json::from_value(matching.remove(0))?;
    let batch = batches
        .get(occurrence.target_ordinal)
        .ok_or(StoreError030::Authority)?;
    let index: usize = occurrence
        .item_index
        .parse()
        .map_err(|_| StoreError030::Authority)?;
    let entry = batch.items.get(index).ok_or(StoreError030::Authority)?;
    if index.to_string() != occurrence.item_index
        || batch.target_ordinal != occurrence.target_ordinal
        || entry.occurrence != *occurrence
        || entry.message_json != *message
        || entry.item_json != *item
    {
        return Err(StoreError030::Authority);
    }
    Ok(())
}

impl Authority030 for Authority<'_> {
    fn wait_wall_time_ms(&self) -> Option<u64> {
        self.runtime.humans.clock().wall_now_ms()
    }

    fn owner<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        id: &'a FlowIdentity030,
    ) -> CheckFuture<'a> {
        Box::pin(async move {
            if check_owner(db, self.lease, id, None).await? != self.owner {
                return Err(StoreError030::Authority);
            }
            Ok(())
        })
    }
    fn effect<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        effect: &'a FlowEffect030,
    ) -> CheckFuture<'a> {
        Box::pin(async move {
            self.owner(db, &effect.identity).await?;
            self.runtime
                .available(&effect.identity)
                .map_err(|_| StoreError030::Blocked)?;
            let raw: String = sqlx::query_scalar(
                "SELECT state_json FROM engine_flow030_runs WHERE system_id=? AND invocation_id=?",
            )
            .bind(&effect.identity.system_start_id)
            .bind(&effect.identity.flow_invocation_id)
            .fetch_one(&mut *db)
            .await?;
            let state: FlowState030 = serde_json::from_str(&raw)?;
            match &effect.kind {
                FlowEffectKind030::Start {
                    work,
                    step,
                    agent,
                    input_json,
                    message_json,
                    item_json,
                    occurrence,
                    sender,
                } => {
                    let activation = state
                        .activations
                        .iter()
                        .find(|a| a.id == work.activation_id)
                        .ok_or(StoreError030::Authority)?;
                    if activation.start_effect_id.as_deref() != Some(&work.start_effect_id)
                        || work.start_effect_id != effect.id
                        || activation.instance_id != work.agent_instance_id
                        || activation.step != *step
                        || activation.agent != *agent
                        || activation.input_json != *input_json
                        || activation.message_json != *message_json
                        || activation.item_json != *item_json
                        || activation.occurrence != *occurrence
                        || activation.producer != *sender
                    {
                        return Err(StoreError030::Authority);
                    }
                    if let Some(occurrence) = occurrence {
                        check_occurrence(db, &state, occurrence, message_json, item_json, sender)
                            .await?;
                        check_persisted_occurrence(
                            db,
                            &effect.identity,
                            occurrence,
                            sender,
                            &self.owner.owner_epoch,
                            self.lease.generation(),
                        )
                        .await?;
                    }
                }
                FlowEffectKind030::Steer {
                    work,
                    delivery_activation_id,
                    message_json,
                    occurrence,
                    sender,
                } => {
                    let active = state
                        .activations
                        .iter()
                        .find(|a| a.id == work.activation_id)
                        .ok_or(StoreError030::Authority)?;
                    let delivery = state
                        .activations
                        .iter()
                        .find(|a| a.id == *delivery_activation_id)
                        .ok_or(StoreError030::Authority)?;
                    if active.start_effect_id.as_deref() != Some(&work.start_effect_id)
                        || !crate::persistence::flow030::steer_effect_eligible030(&state, effect)
                        || active.instance_id != work.agent_instance_id
                        || active.instance_id != delivery.instance_id
                        || active.agent != delivery.agent
                        || delivery.message_json.as_deref().unwrap_or("{}") != message_json
                        || delivery.occurrence != *occurrence
                        || delivery.producer != *sender
                    {
                        return Err(StoreError030::Authority);
                    }
                    if let Some(occurrence) = occurrence {
                        check_occurrence(
                            db,
                            &state,
                            occurrence,
                            &delivery.message_json,
                            &delivery.item_json,
                            sender,
                        )
                        .await?;
                        check_persisted_occurrence(
                            db,
                            &effect.identity,
                            occurrence,
                            sender,
                            &self.owner.owner_epoch,
                            self.lease.generation(),
                        )
                        .await?;
                    }
                }
                FlowEffectKind030::PrepareRoute {
                    reference,
                    producer,
                } => {
                    if !state.preparations.iter().any(|p| {
                        p.reference == *reference
                            && p.producer == *producer
                            && p.status == "pending"
                    }) {
                        return Err(StoreError030::Authority);
                    }
                }
                FlowEffectKind030::StopWork { work, .. }
                    if !state.activations.iter().any(|a| {
                        a.id == work.activation_id
                            && a.start_effect_id.as_deref() == Some(&work.start_effect_id)
                            && a.instance_id == work.agent_instance_id
                            && a.physical
                    }) =>
                {
                    return Err(StoreError030::Authority);
                }
                _ => {}
            }
            Ok(())
        })
    }
    fn settlement<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        effect: &'a FlowEffect030,
        receipt: &'a Value,
    ) -> CheckFuture<'a> {
        Box::pin(async move {
            self.owner(db, &effect.identity).await?;
            if let FlowEffectKind030::PrepareRoute {
                reference,
                producer,
            } = &effect.kind
            {
                let row = sqlx::query(
                    "SELECT p.native_receipt_id,p.reference_json,s.preparation_effect_id,s.owner_epoch,s.generation
                     FROM engine_flow030_preparations p JOIN engine_flow030_route_source_attestations s
                       USING(system_id,invocation_id,prepare_id,producer_json,source_json)
                     WHERE p.system_id=? AND p.invocation_id=? AND p.prepare_id=? AND p.owner_epoch=? AND p.generation=?")
                    .bind(&effect.identity.system_start_id).bind(&effect.identity.flow_invocation_id)
                    .bind(&reference.prepare_id).bind(&self.owner.owner_epoch).bind(self.lease.generation())
                    .fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
                let expected = json!({"kind":"nativeRoutePrepared030", "prepareId":reference.prepare_id,
                    "nativeReceiptId":row.try_get::<&str,_>("native_receipt_id")?});
                if row.try_get::<&str, _>("preparation_effect_id")? != effect.id
                    || row.try_get::<&str, _>("reference_json")?
                        != serde_json::to_string(reference)?
                    || receipt != &expected
                    || !super::wait::route_owner_matches(
                        db,
                        reference,
                        producer,
                        (row.try_get("owner_epoch")?, row.try_get("generation")?),
                        (&self.owner.owner_epoch, self.lease.generation()),
                    )
                    .await?
                {
                    return Err(StoreError030::Authority);
                }
                return Ok(());
            }
            let raw: Option<String> = sqlx::query_scalar("SELECT receipt_json FROM engine_flow030_handoffs WHERE system_id=? AND invocation_id=? AND effect_id=? AND owner_epoch=? AND generation=?")
                .bind(&effect.identity.system_start_id).bind(&effect.identity.flow_invocation_id).bind(&effect.id)
                .bind(&self.owner.owner_epoch).bind(self.lease.generation()).fetch_optional(db).await?;
            if raw.as_deref() != Some(serde_json::to_string(receipt)?.as_str()) {
                return Err(StoreError030::Authority);
            }
            Ok(())
        })
    }
    fn owner_epoch(&self) -> &str {
        &self.owner.owner_epoch
    }
}
