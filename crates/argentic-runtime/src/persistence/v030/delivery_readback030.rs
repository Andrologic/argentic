//! Read the proof of one external message within the projection transaction.
//! Full replay remains a separate operation. In particular a queued message
//! has no dependence on the previous recipient's entire work history.
use super::{verify_settlement, *};
use crate::persistence::{
    dto::EngineFailure,
    failure,
    flow_store030::{
        accepted_event_tx, accepted_record_tx, steer_event_id, steer_resolution, SteerResolution,
        StoreError030,
    },
    Result as EngineResult,
};

pub(crate) fn delivery_mismatch() -> EngineFailure {
    failure(
        "CORRELATION",
        "deliveryId",
        "The retained delivery and its evidence differ",
    )
}

fn store_error(error: StoreError030) -> EngineFailure {
    match error {
        StoreError030::Sql(error) => error.into(),
        _ => delivery_mismatch(),
    }
}

pub(crate) async fn delivery_receipt(
    db: &mut SqliteConnection,
    state: &FlowState030,
    event_id: &str,
) -> EngineResult<Option<(FlowReceipt030, bool)>> {
    let Some((receipt, body)) = accepted_event_tx(db, state, event_id)
        .await
        .map_err(store_error)?
    else {
        return Ok(None);
    };
    let id = state.identity.delivery_activation_id(event_id);
    let a = state
        .activations
        .iter()
        .find(|a| a.id == id)
        .ok_or_else(delivery_mismatch)?;
    if body["kind"]
        != json!({"Deliver":{
            "agent":a.agent, "instance":a.selector, "delivery":a.delivery,
            "message_json":a.message_json, "sender":"host"
        }})
    {
        return Err(delivery_mismatch());
    }
    if let Some(steer) = state
        .steer_deliveries
        .iter()
        .find(|d| d.delivery_activation_id == id)
    {
        let target = state
            .activations
            .iter()
            .find(|t| t.id == steer.work.activation_id)
            .ok_or_else(delivery_mismatch)?;
        if a.delivery != "steer"
            || target.agent != a.agent
            || target.instance_id != a.instance_id
            || steer.work.agent_instance_id != target.instance_id
            || target.start_effect_id.as_ref() != Some(&steer.work.start_effect_id)
            || (a.start_effect_id.is_some() && steer.status != "fallback")
        {
            return Err(delivery_mismatch());
        }
        let expected = FlowEffectKind030::Steer {
            work: steer.work.clone(),
            delivery_activation_id: id,
            message_json: a.message_json.clone().ok_or_else(delivery_mismatch)?,
            occurrence: None,
            sender: None,
        };
        settlement(
            db,
            state,
            &receipt,
            &steer.effect_id,
            &expected,
            Some(steer),
        )
        .await?;
    }
    let admitted = admission(db, state, a, &receipt).await?;
    Ok(Some((receipt, admitted)))
}

async fn admission(
    db: &mut SqliteConnection,
    state: &FlowState030,
    a: &Activation030,
    receipt: &FlowReceipt030,
) -> EngineResult<bool> {
    let id = &state.identity;
    let admission: Option<(String, String, String)> = sqlx::query_as(
        "SELECT start_effect_id,owner_epoch,generation FROM engine_flow030_work_admissions
         WHERE system_id=? AND invocation_id=? AND activation_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&a.id)
    .fetch_optional(&mut *db)
    .await?;
    let Some(start) = &a.start_effect_id else {
        return if admission.is_none() && a.result.is_none() {
            Ok(false)
        } else {
            Err(delivery_mismatch())
        };
    };
    let work = WorkRef030 {
        activation_id: a.id.clone(),
        start_effect_id: start.clone(),
        agent_instance_id: a.instance_id.clone(),
    };
    let expected = FlowEffectKind030::Start {
        work: work.clone(),
        step: None,
        agent: a.agent.clone(),
        input_json: a.input_json.clone(),
        message_json: a.message_json.clone(),
        item_json: None,
        occurrence: None,
        sender: None,
    };
    let proof = settlement(db, state, receipt, start, &expected, None).await?;
    if proof["kind"] != "nativeOwnedHandoff030" {
        return if admission.is_none() && a.result.is_none() {
            Ok(false)
        } else {
            Err(delivery_mismatch())
        };
    }
    let Some((effect, owner, generation)) = admission else {
        return Err(delivery_mismatch());
    };
    if effect != *start || proof["ownerEpoch"] != owner || proof["generation"] != generation {
        return Err(delivery_mismatch());
    }
    let attempt = proof["workAttempt"]["providerAttemptId"]
        .as_str()
        .ok_or_else(delivery_mismatch)?;
    let physical = format!("physical:{attempt}");
    let terminal = crate::engine::flow::work_terminal_event_id030(id, &physical)?;
    let end = accepted_event_tx(db, state, &terminal)
        .await
        .map_err(store_error)?;
    let (result, event) = match (&a.result, end) {
        (None, None) => return Ok(true),
        (Some(result), Some((_, event))) => (result, event),
        _ => return Err(delivery_mismatch()),
    };
    let result = match result {
        WorkResultRecord030::Completed {
            output_json,
            route_key,
        } => json!({"Completed":{"output_json":output_json,"route_key":route_key}}),
        WorkResultRecord030::Failed { error } => json!({"Failed":{"error":error}}),
    };
    if event["kind"]
        != json!({"WorkResult":{"work":work,"result":result,
        "physical":{"native_receipt_id":physical,"descendants_joined":true}}})
    {
        return Err(delivery_mismatch());
    }
    Ok(true)
}

async fn settlement(
    db: &mut SqliteConnection,
    state: &FlowState030,
    delivery: &FlowReceipt030,
    key: &str,
    expected: &FlowEffectKind030,
    steer: Option<&SteerRecord030>,
) -> EngineResult<Value> {
    let id = &state.identity;
    let row = sqlx::query(
        "SELECT event_id,effect_json,owner_epoch,status,settlement_json FROM engine_flow030_outbox
         WHERE system_id=? AND invocation_id=? AND effect_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(key)
    .fetch_optional(&mut *db)
    .await?
    .ok_or_else(delivery_mismatch)?;
    let effect: FlowEffect030 =
        serde_json::from_str(row.try_get("effect_json")?).map_err(|_| delivery_mismatch())?;
    // A resume, a queue release or a refused steer can emit Start later.
    let origin: &str = row.try_get("event_id")?;
    let later;
    let cause = if origin == delivery.event_id {
        delivery
    } else {
        later = accepted_event_tx(db, state, origin)
            .await
            .map_err(store_error)?
            .ok_or_else(delivery_mismatch)?
            .0;
        &later
    };
    if effect.identity != *id
        || effect.id != key
        || &effect.kind != expected
        || !cause.effect_ids.contains(&effect.id)
        || cause.revision != effect.revision
        || number::cmp(&effect.revision, &delivery.revision).is_lt()
    {
        return Err(delivery_mismatch());
    }
    let proof = row
        .try_get::<Option<&str>, _>("settlement_json")?
        .map(argentic_core::durable_json::value)
        .transpose()
        .map_err(|_| delivery_mismatch())?
        .unwrap_or(Value::Null);
    // Reuse the replay verifier with just this steer and its three references.
    // The full journal may be detached from the reducer state.
    let mut evidence = FlowState030::new(id.clone());
    if let Some(steer) = steer {
        // An older queue fallback can be emitted by the recipient's own
        // terminal event, without a separate SteerFailed event.
        if steer.status == "failed" || steer.reason.as_deref() == Some("not-received") {
            let key = steer_event_id(&steer.effect_id, true);
            let (_, body) = accepted_event_tx(db, state, &key)
                .await
                .map_err(store_error)?
                .ok_or_else(delivery_mismatch)?;
            let SteerResolution::Refused(code) =
                steer_resolution(steer, &body["kind"]).map_err(store_error)?
            else {
                return Err(delivery_mismatch());
            };
            if steer.resolved_event_id.as_ref() != Some(&key)
                || steer.reason.as_deref() != Some(code)
                || (steer.status == "failed") == (code == "not-received")
            {
                return Err(delivery_mismatch());
            }
        }
        evidence.steer_deliveries.push(steer.clone());
        for field in [
            "consumedEventId",
            "consumedAfterEventId",
            "wireAdmissionEventId",
        ] {
            if let Some(key) = proof[field].as_str() {
                if field == "consumedEventId"
                    && key != steer_event_id(&steer.effect_id, true)
                    && key != steer_event_id(&steer.effect_id, false)
                {
                    return Err(delivery_mismatch());
                }
                let (record, _) = accepted_record_tx(db, state, key)
                    .await
                    .map_err(store_error)?
                    .ok_or_else(delivery_mismatch)?;
                evidence.events.insert(key.into(), record);
            }
        }
    }
    verify_settlement(db, &evidence, &BTreeSet::new(), &effect, &row)
        .await
        .map_err(|error| {
            if error.field == "database" {
                failure("STORAGE", "deliveryId", "Unable to read delivery evidence")
            } else {
                delivery_mismatch()
            }
        })?;
    Ok(proof)
}
