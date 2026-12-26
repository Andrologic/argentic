//! Capture and commit route preparation with its native source and occurrence proofs.

use super::{
    digest, reconcile_admission030, refused, store_error, uncertain, Authority, FlowHost030,
    OccurrenceProvenance030,
};
use crate::engine::host::HostState;
use crate::persistence::{
    self as repository,
    dto::EngineOwner,
    failure,
    flow030::{
        DeliveryOccurrence030, Failure030, FlowEffectKind030, FlowEvent030, FlowEventKind030,
        FlowIdentity030, PrepareRef030, PreparedBatch030, PreparedResult030, Producer030,
    },
    flow_store030::{self, Apply030, Authority030, CheckFuture, StoreError030},
    start030::StartCapture030,
    Result,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
use std::collections::BTreeMap;

/// Supplied only by the native receipt resolver. JSON fields are data, never grants.
pub(crate) struct NativeRouteMaterial030 {
    pub source_json: String,
    pub content_receipts_json: String,
}

/// The receipt resolver must re-read immutable work/content receipts and effective
/// permissions on this transaction. No I/O or caller-provided permission flag.
pub(crate) trait RouteMaterialVerifier030: Sync {
    fn attest_tx<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        capture: &'a StartCapture030,
        reference: &'a PrepareRef030,
        producer: &'a Producer030,
        material: &'a NativeRouteMaterial030,
    ) -> CheckFuture<'a>;
}

/// Private native capability, not Clone/Deserialize/IPC. The broker may serialize
/// its input, but cannot create another capture by returning those bytes.
pub(crate) struct CapturedRoutePreparation030 {
    owner: EngineOwner,
    generation: String,
    capture: StartCapture030,
    reference: PrepareRef030,
    producer: Producer030,
    material: NativeRouteMaterial030,
    receipt_id: String,
    /// The pure helper's input, measured natively when the preparation is
    /// captured. `None` when it exceeds the route transport: the route then
    /// fails with [`route_input_limit`], and the commit accepts that refusal
    /// for this preparation only (see [`route_prepared_result`]).
    input: Option<String>,
}
impl CapturedRoutePreparation030 {
    fn new(
        owner: EngineOwner,
        generation: String,
        capture: StartCapture030,
        reference: PrepareRef030,
        producer: Producer030,
        material: NativeRouteMaterial030,
    ) -> Result<Self> {
        let mut job = Self {
            owner,
            generation,
            capture,
            reference,
            producer,
            material,
            receipt_id: uuid::Uuid::new_v4().to_string(),
            input: None,
        };
        job.input = route_input(
            &job.capture,
            &job.reference,
            &job.producer,
            &job.material,
            &job.receipt_id,
        )?;
        Ok(job)
    }
}

// Historical verification must use the exact same pure input and byte limits,
// without constructing a live preparation capability.
pub(super) fn route_input(
    capture: &StartCapture030,
    reference: &PrepareRef030,
    producer: &Producer030,
    material: &NativeRouteMaterial030,
    receipt_id: &str,
) -> Result<Option<String>> {
    if route_input_floor(capture, producer) > MAX_ROUTE_INPUT_BYTES {
        return Ok(None);
    }
    let input = serde_json::to_string(&json!({
        "planJson": capture.compiled_plan_json,
        "reference": reference,
        "producer": producer,
        "source": argentic_core::durable_json::value(&material.source_json)?,
        "nativeReceiptId": receipt_id,
        "contentReceipts": argentic_core::durable_json::value(&material.content_receipts_json)?,
        "deferPromptUris":true,
    }))?;
    Ok((input.len() <= MAX_ROUTE_INPUT_BYTES).then_some(input))
}

/// Bytes the preparation input takes at least, known before the native
/// material is validated, copied or serialized: the input carries the
/// producer's output twice (in the producer and as the attested source's
/// `outputJson`, which must equal it) and the compiled plan once. A join's
/// output is the sum of its branch outputs with their envelopes, so a large
/// join is refused here without building its input.
fn route_input_floor(capture: &StartCapture030, producer: &Producer030) -> usize {
    2 * argentic_core::json_string_bytes(&producer.output_json)
        + argentic_core::json_string_bytes(&capture.compiled_plan_json)
}

/// A wait or a capacity limit can leave batch members queued across generations.
/// The previous writer's preparation is evidence for one position, never a
/// claim on a Start. Reproduce the pure calculation from the retained native
/// material and bind it to both the settled effect and the accepted event.
pub(super) async fn retained_occurrence(
    db: &mut SqliteConnection,
    reference: &PrepareRef030,
    producer: &Producer030,
    occurrence: &DeliveryOccurrence030,
) -> flow_store030::StoreResult<bool> {
    let Some(provenance) =
        retained_preparation(db, reference, producer, &occurrence.native_receipt_id, None).await?
    else {
        return Ok(false);
    };
    let Some(proof) = provenance.iter().find(|p| p.occurrence == *occurrence) else {
        return Ok(false);
    };
    let id = &reference.identity;
    let stored: Option<String> = sqlx::query_scalar(
        "SELECT provenance_json FROM engine_flow030_occurrence_provenance
         WHERE system_id=? AND invocation_id=? AND native_receipt_id=? AND target_ordinal=? AND item_index=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&occurrence.native_receipt_id)
    .bind(i64::try_from(occurrence.target_ordinal).map_err(|_| StoreError030::Authority)?)
    .bind(&occurrence.item_index)
    .fetch_optional(&mut *db)
    .await?;
    Ok(stored == Some(serde_json::to_string(proof)?))
}

/// A conversation checkpoint does not attest its outgoing routes. Verify
/// pending sources and each consumed preparation, including all fan-out
/// positions, before allowing another owner to use the graph.
pub(crate) async fn verify_retained_routes(
    db: &mut SqliteConnection,
    state: &crate::persistence::flow030::FlowState030,
    finished: &BTreeMap<&str, String>,
) -> flow_store030::StoreResult<()> {
    let receipts: BTreeMap<_, _> = state
        .preparation_receipts
        .iter()
        .map(|(receipt, prepare)| (prepare, receipt))
        .collect();
    if receipts.len() != state.preparation_receipts.len() {
        return Err(StoreError030::Authority);
    }
    let id = &state.identity;
    for preparation in &state.preparations {
        let reference = &preparation.reference;
        let producer = &preparation.producer;
        let expected = finished
            .get(producer.activation_id.as_str())
            .map(String::as_str);
        if preparation.status == "pending" {
            if let Some(work) = expected {
                verify_pending_source(db, reference, producer, work).await?;
            }
            continue;
        }
        if preparation.status != "consumed" {
            continue;
        }
        let receipt = receipts
            .get(&reference.prepare_id)
            .ok_or(StoreError030::Authority)?;
        let proofs = retained_preparation(db, reference, producer, receipt, expected)
            .await?
            .ok_or(StoreError030::Authority)?;
        let rows: Vec<(i64,String,String)> = sqlx::query_as(
            "SELECT target_ordinal,item_index,provenance_json FROM engine_flow030_occurrence_provenance
             WHERE system_id=? AND invocation_id=? AND native_receipt_id=?",
        )
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(*receipt)
        .fetch_all(&mut *db).await?;
        if rows.len() != proofs.len() {
            return Err(StoreError030::Authority);
        }
        let mut stored: BTreeMap<_, _> = rows
            .into_iter()
            .map(|(ordinal, index, raw)| ((ordinal, index), raw))
            .collect();
        for proof in proofs {
            let item = &proof.occurrence;
            let ordinal =
                i64::try_from(item.target_ordinal).map_err(|_| StoreError030::Authority)?;
            if item.native_receipt_id != **receipt
                || stored.remove(&(ordinal, item.item_index.clone()))
                    != Some(serde_json::to_string(&proof)?)
            {
                return Err(StoreError030::Authority);
            }
        }
    }
    Ok(())
}

/// The dispatcher can persist its source before preparing any recipient.
/// Reuse an exact source only. Never recalculate after a prior content read
/// or rely on an incomplete or misbound attestation.
async fn verify_pending_source(
    db: &mut SqliteConnection,
    reference: &PrepareRef030,
    producer: &Producer030,
    work: &str,
) -> flow_store030::StoreResult<()> {
    let id = &reference.identity;
    let rows = sqlx::query(
        "SELECT o.effect_id,a.owner_epoch,a.generation,a.capture_sha256,c.capture_json,
                s.prepare_id,s.preparation_effect_id,s.owner_epoch AS source_epoch,
                s.generation AS source_generation,s.capture_sha256 AS source_capture,
                s.native_receipt_id AS source_receipt,s.receipt_kind,s.work_event_id,s.source_json,s.producer_json
         FROM engine_flow030_outbox o JOIN engine_flow030_owners a USING(system_id,invocation_id,owner_epoch)
         JOIN engine_start030_requests c USING(system_id,invocation_id)
         LEFT JOIN engine_flow030_route_source_attestations s
            ON s.system_id=o.system_id AND s.invocation_id=o.invocation_id
            AND (s.prepare_id=?3 OR s.preparation_effect_id=o.effect_id)
         WHERE o.system_id=?1 AND o.invocation_id=?2 AND o.status='pending'
           AND o.effect_json ->> '$.kind.reference.prepareId'=?3
           AND NOT EXISTS(SELECT 1 FROM engine_flow030_route_content_contexts
             WHERE system_id=?1 AND invocation_id=?2 AND prepare_id=?3)",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&reference.prepare_id)
    .fetch_all(&mut *db)
    .await?;
    let [row] = rows.as_slice() else {
        return Err(StoreError030::Authority);
    };
    let Some(prepare_id) = row.try_get::<Option<&str>, _>("prepare_id")? else {
        return Ok(());
    };
    if prepare_id != reference.prepare_id
        || row.try_get::<&str, _>("effect_id")?
            != row.try_get::<&str, _>("preparation_effect_id")?
        || row.try_get::<&str, _>("source_capture")? != row.try_get::<&str, _>("capture_sha256")?
        || row.try_get::<&str, _>("producer_json")? != serde_json::to_string(producer)?
        || !super::wait::route_owner_matches(
            db,
            reference,
            producer,
            (
                row.try_get("source_epoch")?,
                row.try_get("source_generation")?,
            ),
            (row.try_get("owner_epoch")?, row.try_get("generation")?),
        )
        .await?
    {
        return Err(StoreError030::Authority);
    }
    let capture = serde_json::from_str(row.try_get("capture_json")?)?;
    verify_agent_source(db, &capture, producer, row, work).await
}

async fn verify_agent_source(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    producer: &Producer030,
    row: &sqlx::sqlite::SqliteRow,
    work: &str,
) -> flow_store030::StoreResult<()> {
    let id = &capture.identity;
    let raw: &str = row.try_get("source_json")?;
    let source = argentic_core::durable_json::value(raw)?;
    let source_receipt: &str = row.try_get("source_receipt")?;
    let canonical = json!({
        "kind":"agent","terminalId":producer.activation_id,"producerStep":producer.step,
        "outputJson":producer.output_json,"producerAgent":source["producerAgent"],
        "provenance":{"instructions":source["provenance"]["instructions"]},
    })
    .to_string();
    if raw != canonical
        || row.try_get::<&str, _>("receipt_kind")? != "agentWork"
        || row.try_get::<Option<&str>, _>("work_event_id")? != Some(work)
        || !uuid::Uuid::try_parse(source_receipt).is_ok_and(|id| {
            id.get_version_num() == 4
                && id.get_variant() == uuid::Variant::RFC4122
                && id.to_string() == source_receipt
        })
    {
        return Err(StoreError030::Authority);
    }
    let (epoch, generation): (String, String) = sqlx::query_as(
        "SELECT owner_epoch,generation FROM engine_flow030_work_admissions
         WHERE system_id=? AND invocation_id=? AND activation_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&producer.activation_id)
    .fetch_optional(&mut *db)
    .await?
    .ok_or(StoreError030::Authority)?;
    let owner = EngineOwner {
        system_start_id: id.system_start_id.clone(),
        owner_epoch: epoch,
    };
    crate::engine::route::verifier::verify_accepted_work(
        db,
        capture,
        producer,
        &source,
        work,
        &owner,
        &generation,
    )
    .await
}

async fn retained_preparation(
    db: &mut SqliteConnection,
    reference: &PrepareRef030,
    producer: &Producer030,
    receipt: &str,
    expected_work: Option<&str>,
) -> flow_store030::StoreResult<Option<Vec<OccurrenceProvenance030>>> {
    let id = &reference.identity;
    let row = sqlx::query(
        "SELECT p.result_json,p.source_json,p.content_receipts_json,p.owner_epoch,p.generation,
                s.owner_epoch AS source_epoch,s.generation AS source_generation,
                a.owner_epoch AS current_epoch,a.generation AS current_generation,
                a.capture_sha256,c.capture_json,o.effect_id,o.effect_json,o.settlement_json,
                e.event_json,s.native_receipt_id AS source_receipt,s.receipt_kind,s.work_event_id
         FROM engine_flow030_preparations p
         JOIN engine_flow030_route_source_attestations s USING(system_id,invocation_id,prepare_id,producer_json,source_json)
         JOIN engine_flow030_owners a USING(system_id,invocation_id,capture_sha256)
         JOIN engine_start030_requests c USING(system_id,invocation_id)
         JOIN engine_flow030_outbox o ON o.system_id=p.system_id AND o.invocation_id=p.invocation_id
             AND o.effect_id=s.preparation_effect_id AND o.owner_epoch=p.owner_epoch
         JOIN engine_flow030_events e ON e.system_id=p.system_id AND e.invocation_id=p.invocation_id
             AND e.event_id='prepared:' || p.native_receipt_id
         WHERE p.system_id=?1 AND p.invocation_id=?2 AND p.prepare_id=?3 AND p.native_receipt_id=?4
           AND p.reference_json=?5 AND p.producer_json=?6
           AND o.status='settled' AND o.settlement_json IS NOT NULL AND s.native_receipt_id<>''
           AND e.receipt_json IS NOT NULL AND e.diagnostic_json IS NULL",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&reference.prepare_id)
    .bind(receipt)
    .bind(serde_json::to_string(reference)?)
    .bind(serde_json::to_string(producer)?)
    .fetch_optional(&mut *db)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let writer = (row.try_get("owner_epoch")?, row.try_get("generation")?);
    let current = (
        row.try_get("current_epoch")?,
        row.try_get("current_generation")?,
    );
    if writer != current
        && !super::recovery::previous_owner(db, id, writer.0, Some(writer.1)).await?
    {
        return Ok(None);
    }
    let source = (
        row.try_get("source_epoch")?,
        row.try_get("source_generation")?,
    );
    if !super::wait::route_owner_matches(db, reference, producer, source, writer).await? {
        return Ok(None);
    }
    let capture_json: &str = row.try_get("capture_json")?;
    let capture: StartCapture030 = serde_json::from_str(capture_json)?;
    let effect: super::FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
    let settlement: Value = serde_json::from_str(row.try_get("settlement_json")?)?;
    if capture.identity != *id
        || capture.versions.contract != argentic_core::AGSDL_070
        || crate::source::sha256(capture_json.as_bytes())
            != row.try_get::<&str, _>("capture_sha256")?
        || effect.identity != *id
        || effect.id != row.try_get::<&str, _>("effect_id")?
        || !matches!(effect.kind, FlowEffectKind030::PrepareRoute {reference: r, producer: p}
                     if r == *reference && p == *producer)
        || settlement
            != json!({"kind":"nativeRoutePrepared030","prepareId":reference.prepare_id,
                                 "nativeReceiptId":receipt})
    {
        return Ok(None);
    }
    let material = NativeRouteMaterial030 {
        source_json: row.try_get("source_json")?,
        content_receipts_json: row.try_get("content_receipts_json")?,
    };
    if let Some(work) = expected_work {
        verify_agent_source(db, &capture, producer, &row, work).await?;
    }
    let Some(input) = route_input(&capture, reference, producer, &material, receipt)
        .map_err(|_| StoreError030::Authority)?
    else {
        return Ok(None);
    };
    let reply = crate::calculation::route(&input).map_err(|_| StoreError030::Authority)?;
    let crate::engine::route::HostRouteOutput030::Ready { result_json } =
        serde_json::from_str(&reply)?
    else {
        return Ok(None);
    };
    if result_json != row.try_get::<&str, _>("result_json")? {
        return Ok(None);
    }
    let RoutePreparationOutput030::Ready {
        batches,
        provenance,
    } = serde_json::from_str(&result_json)?
    else {
        return Ok(None);
    };
    let event: Value = argentic_core::durable_json::value(row.try_get("event_json")?)?;
    let expected = FlowEventKind030::Prepared {
        reference: reference.clone(),
        native_receipt_id: receipt.to_owned(),
        result: PreparedResult030::Ready { batches },
    };
    Ok((event["kind"] == serde_json::to_value(expected)?).then_some(provenance))
}

pub(crate) async fn check_persisted_occurrence(
    db: &mut SqliteConnection,
    id: &FlowIdentity030,
    occurrence: &DeliveryOccurrence030,
    sender: &Option<Producer030>,
    owner_epoch: &str,
    generation: &str,
) -> std::result::Result<String, StoreError030> {
    let ordinal = i64::try_from(occurrence.target_ordinal).map_err(|_| StoreError030::Authority)?;
    let row = sqlx::query("SELECT p.provenance_json,r.source_json,r.producer_json,r.owner_epoch,r.generation,r.reference_json FROM engine_flow030_occurrence_provenance p JOIN engine_flow030_preparations r USING(system_id,invocation_id,native_receipt_id) WHERE p.system_id=? AND p.invocation_id=? AND p.native_receipt_id=? AND p.target_ordinal=? AND p.item_index=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&occurrence.native_receipt_id).bind(ordinal).bind(&occurrence.item_index).fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
    let raw: String = row.try_get("provenance_json")?;
    let proof: OccurrenceProvenance030 = serde_json::from_str(&raw)?;
    let producer: Producer030 = serde_json::from_str(row.try_get::<&str, _>("producer_json")?)?;
    let source: Value = argentic_core::durable_json::value(row.try_get::<&str, _>("source_json")?)?;
    let recorded = (
        row.try_get::<&str, _>("owner_epoch")?,
        row.try_get::<&str, _>("generation")?,
    );
    if recorded != (owner_epoch, generation) {
        let reference: PrepareRef030 = serde_json::from_str(row.try_get("reference_json")?)?;
        if reference.identity != *id
            || !super::recovery::previous_owner(db, id, recorded.0, Some(recorded.1)).await?
            || !retained_occurrence(db, &reference, &producer, occurrence).await?
        {
            return Err(StoreError030::Authority);
        }
    }
    if proof.occurrence != *occurrence
        || proof.producer != producer
        || sender.as_ref() != Some(&producer)
        || proof.source != source
    {
        return Err(StoreError030::Authority);
    }
    Ok(raw)
}

#[derive(Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum RoutePreparationOutput030 {
    Ready {
        batches: Vec<PreparedBatch030>,
        provenance: Vec<OccurrenceProvenance030>,
    },
    Failed {
        target_ordinal: usize,
        error: Failure030,
    },
}

fn route_material_source(
    material: &NativeRouteMaterial030,
    producer: &Producer030,
) -> Result<Value> {
    // No size limit here: a source too large for the route transport fails
    // its route's target in `prepare_route`, after this check.
    for raw in [&material.source_json, &material.content_receipts_json] {
        repository::validate_json(raw)?;
    }
    let source: Value = argentic_core::durable_json::value(&material.source_json)?;
    if !source.is_object()
        || source.get("terminalId").and_then(Value::as_str) != Some(producer.activation_id.as_str())
        || source.get("producerStep") != Some(&serde_json::to_value(&producer.step)?)
        || source.get("outputJson").and_then(Value::as_str) != Some(producer.output_json.as_str())
    {
        return Err(refused());
    }
    let content: Value = argentic_core::durable_json::value(&material.content_receipts_json)?;
    let valid_content = match content.get("format").and_then(Value::as_str) {
        Some("macro-agsdl-route-content/1") => {
            content.get("occurrences").is_some_and(Value::is_array)
                && content.as_object().is_some_and(|fields| fields.len() == 2)
        }
        _ => false,
    };
    if !valid_content {
        return Err(refused());
    }
    Ok(source)
}

async fn route_capture_tx(
    db: &mut SqliteConnection,
    authority: &Authority<'_>,
    identity: &FlowIdentity030,
) -> Result<StartCapture030> {
    authority.owner(db, identity).await.map_err(store_error)?;
    let raw: String = sqlx::query_scalar(
        "SELECT capture_json FROM engine_start030_requests WHERE system_id=? AND invocation_id=?",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .fetch_one(&mut *db)
    .await?;
    let capture: StartCapture030 = serde_json::from_str(&raw)?;
    if capture.identity != *identity {
        return Err(refused());
    }
    Ok(capture)
}

pub(crate) async fn capture_route_preparation<V: RouteMaterialVerifier030>(
    runtime: &FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    owner: &EngineOwner,
    reference: &PrepareRef030,
    material: NativeRouteMaterial030,
    verifier: &V,
) -> Result<CapturedRoutePreparation030> {
    let lease = host.start_lease().await?;
    let _admission = host
        .run_admission_lock(&owner.system_start_id)
        .lock_owned()
        .await;
    if lease.owner(&owner.system_start_id)? != *owner
        || reference.identity.system_start_id != owner.system_start_id
    {
        return Err(refused());
    }
    reconcile_admission030(runtime, pool, &lease, &reference.identity).await?;
    let authority = Authority {
        runtime,
        lease: &lease,
        owner: owner.clone(),
    };
    let mut db = pool.acquire().await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    let capture = route_capture_tx(&mut tx, &authority, &reference.identity).await?;
    let state = flow_store030::read_state_tx(&mut tx, &authority, &reference.identity)
        .await
        .map_err(store_error)?;
    if state.stopping || state.verdict.is_some() {
        return Err(refused());
    }
    let preparation = state
        .preparations
        .iter()
        .find(|p| p.reference == *reference && p.status == "pending")
        .ok_or_else(refused)?;
    let producer = preparation.producer.clone();
    // An input already too large from the producer's output is refused
    // without the material's own checks: no input is built from it. The
    // native verifier still attests that material, here and at commit.
    if route_input_floor(&capture, &producer) <= MAX_ROUTE_INPUT_BYTES {
        route_material_source(&material, &producer)?;
    }
    verifier
        .attest_tx(&mut tx, &capture, reference, &producer, &material)
        .await
        .map_err(store_error)?;
    tx.commit().await?;
    lease.ensure_live()?;
    CapturedRoutePreparation030::new(
        owner.clone(),
        lease.generation().into(),
        capture,
        reference.clone(),
        producer,
        material,
    )
}

/// Native end-to-end path through the resident pure helper. This evaluates no
/// model and performs no content I/O; material contains previously attested receipts.
#[allow(
    clippy::too_many_arguments,
    reason = "The route commit binds separate native authority and input values"
)]
pub(crate) async fn prepare_route<V: RouteMaterialVerifier030>(
    runtime: &FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    owner: &EngineOwner,
    reference: &PrepareRef030,
    material: NativeRouteMaterial030,
    verifier: &V,
    cancelled: &tokio_util::sync::CancellationToken,
) -> Result<Apply030> {
    let job = capture_route_preparation(runtime, host, pool, owner, reference, material, verifier)
        .await?;
    let lease = host.start_lease().await?;
    if lease.generation() != job.generation {
        return Err(refused());
    }
    let result = match &job.input {
        None => route_input_limit(),
        Some(input) => lease.prepare_route030(input.clone(), cancelled).await?,
    };
    lease.ensure_live()?;
    // Do not recursively acquire a lifecycle read lease behind a queued writer.
    drop(lease);
    if cancelled.is_cancelled() {
        return Err(failure(
            "INTERRUPTED",
            "route",
            "Route preparation was cancelled",
        ));
    }
    apply_route_preparation(runtime, host, pool, &job, &result, verifier).await
}

/// Bytes the route transport accepts as one preparation input.
const MAX_ROUTE_INPUT_BYTES: usize = 8_000_000;

/// The preparation result of a route whose input exceeds the transport. The
/// input carries the source output twice (as the route source and the
/// producer), so outputs every earlier step accepted can still exceed it in
/// combination, as a join aggregating several large branch outputs. Like a
/// prepared result too large for the transport (`MAX_ROUTE_RESULT_BYTES`),
/// the route fails at its first target with `OUTPUT_LIMIT` and that target's
/// error handling applies; no target is admitted. If that target opens a
/// join, the join fails and applies its own error handling. The commit
/// accepts this result only for an input measured natively above the limit,
/// and refuses any other result for such an input. The flow replay
/// (`verify_path030`) replays the committed `Prepared` event like an engine
/// result; like call receipts, native preparations are verified at commit
/// and readback, not by that replay.
fn route_input_limit() -> String {
    json!({
        "kind": "failed",
        "targetOrdinal": 0,
        "error": {
            "code": "OUTPUT_LIMIT",
            "message": format!(
                "Route preparation input exceeds the limit of {MAX_ROUTE_INPUT_BYTES} bytes."
            ),
            "details": [],
        },
    })
    .to_string()
}

fn route_prepared_result(
    job: &CapturedRoutePreparation030,
    result_json: &str,
) -> Result<(PreparedResult030, Vec<OccurrenceProvenance030>)> {
    if result_json.len() > 8_000_000 {
        return Err(failure(
            "INPUT_LIMIT",
            "route",
            "Route preparation exceeds the transport limit",
        ));
    }
    // The input-limit refusal is native: bind it to the input measured when
    // this preparation was captured, in both directions.
    if job.input.is_none() != (result_json == route_input_limit()) {
        return Err(refused());
    }
    repository::validate_json(result_json)?;
    match serde_json::from_str::<RoutePreparationOutput030>(result_json)? {
        RoutePreparationOutput030::Failed {
            target_ordinal,
            error,
        } => Ok((
            PreparedResult030::Failed {
                target_ordinal,
                error,
            },
            vec![],
        )),
        RoutePreparationOutput030::Ready {
            batches,
            provenance,
        } => {
            let source = route_material_source(&job.material, &job.producer)?;
            let mut expected = BTreeMap::new();
            for (ordinal, batch) in batches.iter().enumerate() {
                if batch.target_ordinal != ordinal {
                    return Err(refused());
                }
                for (index, item) in batch.items.iter().enumerate() {
                    let occurrence = &item.occurrence;
                    if occurrence.native_receipt_id != job.receipt_id
                        || occurrence.target_ordinal != ordinal
                        || occurrence.item_index != index.to_string()
                    {
                        return Err(refused());
                    }
                    expected.insert((ordinal, index.to_string()), false);
                }
            }
            if provenance.len() != expected.len() {
                return Err(refused());
            }
            for proof in &provenance {
                let occurrence = &proof.occurrence;
                let seen = expected
                    .get_mut(&(occurrence.target_ordinal, occurrence.item_index.clone()))
                    .ok_or_else(refused)?;
                if *seen
                    || occurrence.native_receipt_id != job.receipt_id
                    || proof.producer != job.producer
                    || proof.source != source
                    || !proof.prompt.is_object()
                {
                    return Err(refused());
                }
                *seen = true;
            }
            Ok((PreparedResult030::Ready { batches }, provenance))
        }
    }
}

/// The pure broker result, its native source proof and every occurrence commit
/// atomically with the reducer transition. A stale preparation leaves no rows.
pub(crate) async fn apply_route_preparation<V: RouteMaterialVerifier030>(
    runtime: &FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    job: &CapturedRoutePreparation030,
    result_json: &str,
    verifier: &V,
) -> Result<Apply030> {
    let (prepared, provenance) = route_prepared_result(job, result_json)?;
    let lease = host.start_lease().await?;
    let _admission = host
        .run_admission_lock(&job.owner.system_start_id)
        .lock_owned()
        .await;
    if lease.generation() != job.generation || lease.owner(&job.owner.system_start_id)? != job.owner
    {
        return Err(refused());
    }
    reconcile_admission030(runtime, pool, &lease, &job.reference.identity).await?;
    let authority = Authority {
        runtime,
        lease: &lease,
        owner: job.owner.clone(),
    };
    let mut db = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous=FULL")
        .execute(&mut *db)
        .await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    let capture = route_capture_tx(&mut tx, &authority, &job.reference.identity).await?;
    if digest(&capture)? != digest(&job.capture)? {
        return Err(refused());
    }
    let id = &job.reference.identity;
    let event_id = format!("prepared:{}", job.receipt_id);
    let source = sqlx::query("SELECT preparation_effect_id,owner_epoch,generation FROM engine_flow030_route_source_attestations WHERE system_id=? AND invocation_id=? AND prepare_id=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&job.reference.prepare_id)
        .fetch_optional(&mut *tx).await?.ok_or_else(refused)?;
    if !super::wait::route_owner_matches(
        &mut tx,
        &job.reference,
        &job.producer,
        (
            source.try_get("owner_epoch")?,
            source.try_get("generation")?,
        ),
        (&job.owner.owner_epoch, &job.generation),
    )
    .await
    .map_err(store_error)?
    {
        return Err(refused());
    }
    let preparation_effect_id: String = source.try_get("preparation_effect_id")?;
    let existing = sqlx::query("SELECT native_receipt_id,owner_epoch,generation,reference_json,producer_json,source_json,content_receipts_json,result_json FROM engine_flow030_preparations WHERE system_id=? AND invocation_id=? AND prepare_id=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&job.reference.prepare_id).fetch_optional(&mut *tx).await?;
    let expected_revision;
    if let Some(row) = existing.as_ref() {
        let expected = [
            job.receipt_id.clone(),
            job.owner.owner_epoch.clone(),
            job.generation.clone(),
            serde_json::to_string(&job.reference)?,
            serde_json::to_string(&job.producer)?,
            job.material.source_json.clone(),
            job.material.content_receipts_json.clone(),
            result_json.to_owned(),
        ];
        for (field, value) in [
            "native_receipt_id",
            "owner_epoch",
            "generation",
            "reference_json",
            "producer_json",
            "source_json",
            "content_receipts_json",
            "result_json",
        ]
        .iter()
        .zip(expected)
        {
            if row.try_get::<String, _>(*field)? != value {
                return Err(refused());
            }
        }
        let encoded: String = sqlx::query_scalar("SELECT event_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND event_id=?")
            .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&event_id).fetch_one(&mut *tx).await?;
        expected_revision = serde_json::from_str::<Value>(&encoded)?
            .get("expectedRevision")
            .and_then(Value::as_str)
            .ok_or_else(refused)?
            .to_owned();
    } else {
        let state = flow_store030::read_state_tx(&mut tx, &authority, id)
            .await
            .map_err(store_error)?;
        if state.stopping
            || state.verdict.is_some()
            || !state.preparations.iter().any(|p| {
                p.reference == job.reference && p.producer == job.producer && p.status == "pending"
            })
        {
            return Err(refused());
        }
        verifier
            .attest_tx(
                &mut tx,
                &capture,
                &job.reference,
                &job.producer,
                &job.material,
            )
            .await
            .map_err(store_error)?;
        let claimed = flow_store030::claim_tx(&mut tx, &authority, id, &preparation_effect_id)
            .await
            .map_err(store_error)?;
        if !matches!(&claimed.kind, FlowEffectKind030::PrepareRoute { reference, producer }
            if reference == &job.reference && producer == &job.producer)
        {
            return Err(refused());
        }
        expected_revision = state.revision;
        sqlx::query("INSERT INTO engine_flow030_preparations(system_id,invocation_id,prepare_id,native_receipt_id,owner_epoch,generation,reference_json,producer_json,source_json,content_receipts_json,result_json) VALUES(?,?,?,?,?,?,?,?,?,?,?)")
            .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&job.reference.prepare_id).bind(&job.receipt_id).bind(&job.owner.owner_epoch).bind(&job.generation)
            .bind(serde_json::to_string(&job.reference)?).bind(serde_json::to_string(&job.producer)?).bind(&job.material.source_json).bind(&job.material.content_receipts_json).bind(result_json).execute(&mut *tx).await?;
        for proof in &provenance {
            let ordinal = i64::try_from(proof.occurrence.target_ordinal).map_err(|_| refused())?;
            sqlx::query("INSERT INTO engine_flow030_occurrence_provenance(system_id,invocation_id,native_receipt_id,target_ordinal,item_index,provenance_json) VALUES(?,?,?,?,?,?)")
                .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&job.receipt_id).bind(ordinal).bind(&proof.occurrence.item_index).bind(serde_json::to_string(proof)?).execute(&mut *tx).await?;
        }
    }
    let event = FlowEvent030 {
        identity: id.clone(),
        event_id,
        expected_revision,
        kind: FlowEventKind030::Prepared {
            reference: job.reference.clone(),
            native_receipt_id: job.receipt_id.clone(),
            result: prepared,
        },
    };
    let result = flow_store030::apply_tx(&mut tx, &authority, &event)
        .await
        .map_err(store_error)?;
    let settlement = json!({"kind":"nativeRoutePrepared030", "prepareId":job.reference.prepare_id,
        "nativeReceiptId":job.receipt_id});
    flow_store030::settle_tx(&mut tx, &authority, id, &preparation_effect_id, &settlement)
        .await
        .map_err(store_error)?;
    lease.ensure_live()?;
    runtime.begin_event_commit(&event)?;
    tx.commit().await.map_err(|_| uncertain())?;
    lease.ensure_live().map_err(|_| uncertain())?;
    runtime.acknowledge_event_commit(&event);
    Ok(result)
}

#[cfg(test)]
mod route_input_limit_tests {
    use super::*;

    fn job(output_json: String) -> CapturedRoutePreparation030 {
        let capture: StartCapture030 = serde_json::from_value(json!({
            "identity":{"systemStartId":"system","flowInvocationId":"run","snapshotId":"snapshot","epoch":"epoch"},
            "source":{"owner":{"projectId":"project","planId":"plan","branch":"main"},"revision":"1","sourceSha256":"source"},
            "versions":{"snapshot":"snapshot","contract":"contract","compiler":"compiler","runtime":"runtime","registry":"registry","profile":"profile"},
            "authoredSource":"{}","compiledPlanJson":"{}","registryJson":"{}","privateCaptureJson":"{}"
        }))
        .unwrap();
        let reference: PrepareRef030 = serde_json::from_value(json!({"identity":capture.identity,
            "prepareId":"prepare","activationId":"producer","revision":"1",
            "route":{"source":["origin"],"kind":"normal","key":null},"context":[]}))
        .unwrap();
        let producer = Producer030 {
            activation_id: "producer".into(),
            step: Some(vec!["origin".into()]),
            kind: "join".into(),
            input_json: "{}".into(),
            message_json: None,
            item_json: None,
            output_json,
        };
        let material = NativeRouteMaterial030 {
            source_json: json!({"terminalId":"producer","producerStep":["origin"],
                "kind":"join","outputJson":producer.output_json})
            .to_string(),
            content_receipts_json: json!({"format":"macro-agsdl-route-content/1","occurrences":[]})
                .to_string(),
        };
        CapturedRoutePreparation030::new(
            EngineOwner {
                system_start_id: "system".into(),
                owner_epoch: "owner".into(),
            },
            "generation".into(),
            capture,
            reference,
            producer,
            material,
        )
        .unwrap()
    }

    /// The input-limit refusal is accepted at commit exactly when the input
    /// measured natively exceeds the route transport. A small route cannot
    /// carry it, and an oversized one carries nothing else.
    #[test]
    fn the_input_limit_refusal_is_bound_to_the_measured_input() {
        let small = job(r#"{"text":"ok"}"#.into());
        assert!(route_prepared_result(&small, &route_input_limit()).is_err());
        let failed = json!({"kind":"failed","targetOrdinal":0,"error":{"code":"OUTPUT_LIMIT",
            "message":"Prepared route result exceeds the limit of 8000000 bytes.","details":[]}})
        .to_string();
        assert!(route_prepared_result(&small, &failed).is_ok());

        // Twice this output alone exceeds the transport: no input is built.
        let large = job(json!({"text":"x".repeat(4_000_000)}).to_string());
        assert!(route_input_floor(&large.capture, &large.producer) > MAX_ROUTE_INPUT_BYTES);
        assert!(large.input.is_none());
        assert!(route_prepared_result(&large, &route_input_limit()).is_ok());
        assert!(route_prepared_result(&large, &failed).is_err());
        // Just below that bound, the exact input decides.
        let near = job(json!({"text":"x".repeat(3_999_800)}).to_string());
        assert!(route_input_floor(&near.capture, &near.producer) <= MAX_ROUTE_INPUT_BYTES);
        assert!(near.input.is_none());
        assert!(route_prepared_result(&near, &route_input_limit()).is_ok());
        let fits = job(json!({"text":"x".repeat(3_000_000)}).to_string());
        assert!(fits
            .input
            .as_ref()
            .is_some_and(|input| input.len() <= MAX_ROUTE_INPUT_BYTES));
        assert!(route_prepared_result(&fits, &route_input_limit()).is_err());
    }
}
