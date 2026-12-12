//! Admission proofs for a linear prefix of joined, direct Calls.
use super::{digest, refused, CallRoute};
use crate::{
    engine::{
        flow::{route_preparation::route_input, store_error, FlowControl030},
        host::{HostStartLease, HostState},
        human::HumanBroker030,
        route::{attestations::call_material, verifier::verify_call_source_tx, HostRouteOutput030},
    },
    persistence::{
        call_protocol030,
        dto::EngineOwner,
        flow030::{
            Activation030, FlowEffect030, FlowEffectKind030, FlowEventKind030, FlowIdentity030,
            FlowPlan030, FlowState030, Preparation030, PreparedResult030, Target030, WorkRef030,
        },
        replay_verify030::{restart_history_matches, verify_recovered_call},
        start030::StartCapture030,
        Result,
    },
};
use serde_json::Value;
use sqlx::{Row, SqliteConnection};
use std::collections::BTreeSet;

pub(super) async fn complete_received(
    db: &mut SqliteConnection,
    host: &HostState,
    lease: &HostStartLease,
    control: &FlowControl030,
    capture: &StartCapture030,
    state: &FlowState030,
) -> Result<FlowState030> {
    let id = &state.identity;
    let last = state.activations.last().ok_or_else(refused)?;
    let n = state.activations.len();
    if state.preparations.len() != n - 1
        || state.preparation_receipts.len() != n - 1
        || last.result.is_some()
        || !last.context.is_empty()
        || !closed_prefix(db, id, n, true).await?
    {
        return Err(refused());
    }
    let work = WorkRef030 {
        activation_id: last.id.clone(),
        start_effect_id: last.start_effect_id.clone().ok_or_else(refused)?,
        agent_instance_id: None,
    };
    verify_recovered_call(db, id).await?;
    let after =
        call_protocol030::apply_received_tx(db, lease, control, capture, state, &work).await?;
    HumanBroker030::reserve_recovered_call_tx(
        db,
        id,
        &last.id,
        host.flow030().humans.clock().now_ms(),
    )
    .await?;
    Ok(after)
}

pub(super) async fn restartable_route(
    db: &mut SqliteConnection,
    state: &FlowState030,
    plan: &FlowPlan030,
    capture: &StartCapture030,
    epoch: &str,
    generation: &str,
) -> Result<Option<CallRoute>> {
    let id = &state.identity;
    let n = state.activations.len();
    if n == 0
        || state.preparations.len() != n
        || state.preparation_receipts.len() != n - 1
        || state.activations[0].step != plan.entry
        || state.activations[0].occurrence.is_some()
        || state.activations[0].producer.is_some()
        || !closed_prefix(db, id, n, false).await?
        || !restart_history_matches(db, id).await?
    {
        return Ok(None);
    }

    // Transfers append owners. A crash before route dispatch can leave an
    // intermediate owner with no effects. No later Start may go backwards.
    let mut owners: Vec<(String, String)> = sqlx::query_as(
        "SELECT owner_epoch,generation FROM engine_flow030_previous_owners
         WHERE system_id=? AND invocation_id=? ORDER BY rowid",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_all(&mut *db)
    .await?;
    owners.push((epoch.into(), generation.into()));
    let mut generations = BTreeSet::new();
    if owners
        .iter()
        .any(|(e, g)| e.is_empty() || g.is_empty() || !generations.insert(g))
        || owners[..owners.len() - 1].iter().any(|(e, _)| e == epoch)
    {
        return Ok(None);
    }
    let owner = EngineOwner {
        system_start_id: id.system_start_id.clone(),
        owner_epoch: epoch.into(),
    };
    let mut rank = 0;
    let mut physical = BTreeSet::new();
    for (index, (activation, prep)) in state
        .activations
        .iter()
        .zip(&state.preparations)
        .enumerate()
    {
        let next = state.activations.get(index + 1);
        if !linear_step(plan, activation, prep, next) {
            return Ok(None);
        }
        let start: Option<(String, String)> = sqlx::query_as(
            "SELECT h.owner_epoch,h.generation FROM engine_flow030_handoffs h
             JOIN engine_flow030_clock_works w ON w.system_id=h.system_id AND w.invocation_id=h.invocation_id
               AND w.start_effect_id=h.effect_id AND w.owner_epoch=h.owner_epoch AND w.generation=h.generation
             WHERE h.system_id=? AND h.invocation_id=? AND h.effect_id=?
               AND w.activation_id=? AND w.kind='call' AND (w.retired=1 OR ?)",
        )
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&activation.start_effect_id)
        .bind(&activation.id)
        .bind(next.is_none())
        .fetch_optional(&mut *db)
        .await?;
        let Some(start) = start else { return Ok(None) };
        let Some(offset) = owners[rank..].iter().position(|pair| *pair == start) else {
            return Ok(None);
        };
        if index == 0 && offset != 0 {
            return Ok(None);
        }
        rank += offset;
        let receipt = verify_call_source_tx(db, capture, &prep.producer, &owner, generation)
            .await
            .map_err(store_error)?;
        // The sealed reader already requires restart evidence for old owners.
        if start.0 == epoch {
            receipt.verify_restart_tx(db, capture).await?;
        }
        if !physical.insert(receipt.physical().native_receipt_id) {
            return Ok(None);
        }
        // Strict replay has matched every effect to its emitting event.
        let route = sqlx::query(
            "SELECT effect_json,status FROM engine_flow030_outbox
             WHERE system_id=? AND invocation_id=? AND event_id=?",
        )
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(receipt.event_id())
        .fetch_optional(&mut *db)
        .await?
        .ok_or_else(refused)?;
        let effect: FlowEffect030 = serde_json::from_str(route.try_get("effect_json")?)?;
        if !matches!(&effect.kind, FlowEffectKind030::PrepareRoute { reference, producer }
            if reference == &prep.reference && producer == &prep.producer)
        {
            return Ok(None);
        }
        let status: &str = route.try_get("status")?;
        if let Some(next) = next {
            if status != "settled" || !consumed_route(db, capture, prep, &effect.id, next).await? {
                return Ok(None);
            }
        } else if status == "pending" {
            return Ok(Some(CallRoute {
                reference: prep.reference.clone(),
                receipt_sha256: digest(&receipt)?,
            }));
        }
    }
    Ok(None)
}

// Every accepted event emits exactly one effect: Enter or Prepared emits
// Start, WorkResult emits PrepareRoute. Count both sides of the native joins
// so orphan rows, extra work and an already attested final route fail closed.
// At received, the last WorkResult and its PrepareRoute are both absent.
async fn closed_prefix(
    db: &mut SqliteConnection,
    id: &FlowIdentity030,
    n: usize,
    received: bool,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM engine_flow030_system_stop_requests WHERE system_id=?1)
         AND NOT EXISTS(SELECT 1 FROM engine_flow030_clock_controls WHERE system_id=?1 AND invocation_id=?2)
         AND NOT EXISTS(SELECT 1 FROM engine_flow030_human_requests WHERE system_id=?1 AND invocation_id=?2)
         AND NOT EXISTS(SELECT 1 FROM engine_flow030_human_submissions WHERE system_id=?1 AND invocation_id=?2)
         AND NOT EXISTS(SELECT 1 FROM engine_flow030_human_resolution_proofs WHERE system_id=?1 AND invocation_id=?2)
         AND NOT EXISTS(SELECT 1 FROM engine_flow030_route_content_contexts WHERE system_id=?1 AND invocation_id=?2)
         AND NOT EXISTS(SELECT 1 FROM engine_flow030_route_content_receipts WHERE system_id=?1 AND invocation_id=?2)
         AND (SELECT count(*) FROM engine_flow030_calls WHERE system_id=?1 AND invocation_id=?2)=?3
         AND (SELECT count(*) FROM engine_flow030_calls WHERE system_id=?1 AND invocation_id=?2 AND status='received')=?4
         AND (SELECT count(*) FROM engine_flow030_clock_works WHERE system_id=?1 AND invocation_id=?2)=?3
         AND (SELECT count(*) FROM engine_flow030_handoff_clock WHERE system_id=?1 AND invocation_id=?2)=?3
         AND (SELECT count(*) FROM engine_flow030_handoffs WHERE system_id=?1 AND invocation_id=?2)=?3
         AND (SELECT count(*) FROM engine_flow030_events WHERE system_id=?1 AND invocation_id=?2)=2*?3-?4
         AND (SELECT count(*) FROM engine_flow030_outbox WHERE system_id=?1 AND invocation_id=?2)=2*?3-?4
         AND (SELECT count(*) FROM engine_flow030_route_source_attestations WHERE system_id=?1 AND invocation_id=?2)=?3-1
         AND (SELECT count(*) FROM engine_flow030_preparations WHERE system_id=?1 AND invocation_id=?2)=?3-1
         AND (SELECT count(*) FROM engine_flow030_occurrence_provenance WHERE system_id=?1 AND invocation_id=?2)=?3-1",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(i64::try_from(n).map_err(|_| refused())?)
    .bind(received)
    .fetch_one(db)
    .await?)
}

fn linear_step(
    plan: &FlowPlan030,
    a: &Activation030,
    prep: &Preparation030,
    next: Option<&Activation030>,
) -> bool {
    let reference = &prep.reference;
    let selected = &reference.route;
    if a.physical
        || a.stop_effect_id.is_some()
        || !a.context.is_empty()
        || a.id != prep.producer.activation_id
        || a.id != reference.activation_id
        || prep.producer.kind != "call"
        || selected.kind != "normal"
        || a.step.as_ref() != Some(&selected.source)
        || prep.status
            != if next.is_some() {
                "consumed"
            } else {
                "pending"
            }
    {
        return false;
    }
    let mut routes = plan.routes.iter().filter(|r| {
        r.source == selected.source && r.kind == selected.kind && r.key == selected.key
    });
    let Some(route) = routes.next() else {
        return false;
    };
    let [Target030::Step {
        address,
        each_path_json: None,
        ..
    }] = route.targets.as_slice()
    else {
        return false;
    };
    routes.next().is_none()
        && !plan
            .joins
            .iter()
            .any(|j| j.origin == selected.source && j.branches.iter().any(|b| b.target == *address))
        && next.is_none_or(|a| {
            a.step.as_ref() == Some(address) && a.producer.as_ref() == Some(&prep.producer)
        })
}

// The owner that prepared a route also admitted the next Call. It need not
// be the owner that ran the producer. Neither historical owner can dispatch.
async fn consumed_route(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    prep: &Preparation030,
    effect_id: &str,
    next: &Activation030,
) -> Result<bool> {
    let id = &capture.identity;
    let occurrence = next.occurrence.as_ref().ok_or_else(refused)?;
    let receipt_id = &occurrence.native_receipt_id;
    let row = sqlx::query(
        "SELECT p.result_json, v.provenance_json, e.event_json
         FROM engine_flow030_preparations p
         JOIN engine_flow030_route_source_attestations s USING(system_id,invocation_id,prepare_id,owner_epoch,generation,producer_json,source_json)
         JOIN engine_flow030_outbox o ON o.system_id=p.system_id AND o.invocation_id=p.invocation_id
            AND o.effect_id=s.preparation_effect_id AND o.owner_epoch=p.owner_epoch
         JOIN engine_flow030_handoffs h ON h.system_id=p.system_id AND h.invocation_id=p.invocation_id
            AND h.owner_epoch=p.owner_epoch AND h.generation=p.generation
         JOIN engine_flow030_occurrence_provenance v ON v.system_id=p.system_id AND v.invocation_id=p.invocation_id
            AND v.native_receipt_id=p.native_receipt_id AND v.target_ordinal=0 AND v.item_index='0'
         JOIN engine_flow030_events e ON e.system_id=p.system_id AND e.invocation_id=p.invocation_id
            AND e.event_id='prepared:' || p.native_receipt_id
         WHERE p.system_id=? AND p.invocation_id=? AND p.prepare_id=? AND p.native_receipt_id=?
           AND s.receipt_kind='call' AND s.work_event_id IS NULL AND s.native_receipt_id<>''
           AND s.preparation_effect_id=? AND s.capture_sha256=? AND h.effect_id=?
           AND p.reference_json=? AND p.producer_json=? AND p.source_json=? AND p.content_receipts_json=?",
    );
    let material = call_material(&prep.producer);
    let row = row
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&prep.reference.prepare_id)
        .bind(receipt_id)
        .bind(effect_id)
        .bind(digest(capture)?)
        .bind(&next.start_effect_id)
        .bind(serde_json::to_string(&prep.reference)?)
        .bind(serde_json::to_string(&prep.producer)?)
        .bind(&material.source_json)
        .bind(&material.content_receipts_json)
        .fetch_optional(db)
        .await?;
    let Some(row) = row else { return Ok(false) };

    // Recompute only the deterministic preparation. No content resolution,
    // command, network access or live route capability is involved.
    let input = route_input(
        capture,
        &prep.reference,
        &prep.producer,
        &material,
        receipt_id,
    )?
    .ok_or_else(refused)?;
    let reply = crate::calculation::route(&input).map_err(|_| refused())?;
    let HostRouteOutput030::Ready { result_json } = serde_json::from_str(&reply)? else {
        return Ok(false);
    };
    if result_json != row.try_get::<&str, _>("result_json")? {
        return Ok(false);
    }
    let result: Value = serde_json::from_str(&result_json)?;
    let event = argentic_core::durable_json::value(row.try_get("event_json")?)?;
    let proof = argentic_core::durable_json::value(row.try_get("provenance_json")?)?;
    let expected = FlowEventKind030::Prepared {
        reference: prep.reference.clone(),
        native_receipt_id: receipt_id.clone(),
        result: PreparedResult030::Ready {
            batches: serde_json::from_value(result["batches"].clone())?,
        },
    };
    Ok(result["kind"] == "ready"
        && result["provenance"] == serde_json::json!([proof])
        && event["kind"] == serde_json::to_value(expected)?)
}
