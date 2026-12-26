//! A flow approval presents a captured Start. Check that same Start when
//! showing the request, accepting a decision or replaying an unfinished run.
use super::{
    require, tickets, FlowEffect030, FlowEffectKind030, FlowPlan030, HumanAnswer030, Result,
};
use crate::persistence::flow030::Step030;
use futures::TryStreamExt;
use serde_json::{json, Value};
use sqlx::{sqlite::SqliteRow, Row, SqliteConnection};
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn payload(effect: &FlowEffect030, declaration: &Value) -> Result<Value> {
    let FlowEffectKind030::Start {
        work,
        step: Some(step),
        agent: None,
        message_json,
        ..
    } = &effect.kind
    else {
        return Err(super::failure(
            "CORRELATION",
            "humanClock",
            "Missing approval Start",
        ));
    };
    let choices = declaration["next"]
        .as_object()
        .map(|m| m.keys().collect::<Vec<_>>())
        .unwrap_or_default();
    require(!choices.is_empty(), "Approval choices absent")?;
    let message = message_json
        .as_deref()
        .map(argentic_core::durable_json::value)
        .transpose()?
        .unwrap_or(json!({}));
    Ok(json!({
        "choices":choices,"message":message,"title":declaration["title"],
        "description":declaration["description"],"step":step,"work":work
    }))
}

pub(crate) fn native_id(value: &str) -> bool {
    uuid::Uuid::try_parse(value).is_ok_and(|id| {
        id.get_version_num() == 4
            && id.get_variant() == uuid::Variant::RFC4122
            && id.to_string() == value
    })
}

fn matches(row: &SqliteRow, steps: &BTreeMap<&[String], &Step030>) -> Result<bool> {
    let Some(raw) = row.try_get::<Option<&str>, _>("effect_json")? else {
        return Ok(false);
    };
    let effect: FlowEffect030 = serde_json::from_str(raw)?;
    let FlowEffectKind030::Start {
        work,
        step: Some(address),
        ..
    } = &effect.kind
    else {
        return Ok(false);
    };
    let Some(step) = steps.get(address.as_slice()) else {
        return Ok(false);
    };
    let Some(opening) = row.try_get::<Option<&str>, _>("opening")? else {
        return Ok(false);
    };
    let request: &str = row.try_get("request_id")?;
    let opened: &str = row.try_get("opened_ms")?;
    let deadline = json!({"openedAtMs":opened,"timeoutMs":step.timeout_ms_json});
    let declaration = argentic_core::durable_json::value(&step.declaration_json)?;
    let payload = payload(&effect, &declaration)?;
    let expected = json!({"kind":"approval","requestId":request,"workId":work.activation_id,
        "startedAtMs":opened,"timeoutMs":step.timeout_ms_json,"choices":payload["choices"]});
    // Compare the same encodings used on admission, including exact JSON
    // numbers in the message and the ordered list of choices.
    Ok(native_id(request)
        && argentic_core::durable_json::value(opening)?["event"] == expected
        && row.try_get::<&str, _>("system_id")? == effect.identity.system_start_id
        && row.try_get::<&str, _>("invocation_id")? == effect.identity.flow_invocation_id
        && row.try_get::<&str, _>("work_ids_json")?
            == serde_json::to_string(&[&work.activation_id])?
        && work.agent_instance_id.is_none()
        && effect.id == work.start_effect_id
        && row.try_get::<&str, _>("start_effect_id")? == effect.id
        && row.try_get::<&str, _>("admitted_ms")? == opened
        && row.try_get::<Option<&str>, _>("timeout_json")? == step.timeout_ms_json.as_deref()
        && row.try_get::<&str, _>("deadline_json")? == serde_json::to_string(&deadline)?
        && row.try_get::<&str, _>("payload_json")? == serde_json::to_string(&payload)?
        && decision_matches(row, request)?)
}

fn decision_matches(row: &SqliteRow, request: &str) -> Result<bool> {
    let answer = match row.try_get::<Option<&str>, _>("receipt_id")? {
        None => None,
        Some(receipt) => {
            let answer: HumanAnswer030 = serde_json::from_str(row.try_get("answer_json")?)?;
            if !matches!(answer, HumanAnswer030::Approval { .. })
                || !tickets::matches_answer(row, request, receipt, &answer)?
            {
                return Ok(false);
            }
            Some(answer)
        }
    };
    let resolution: Option<&str> = row.try_get("resolution_json")?;
    if row.try_get::<Option<&str>, _>("proof_resolution")? != resolution {
        return Ok(false);
    }
    let accepted: Option<i64> = row.try_get("accepted")?;
    let revision: &str = row.try_get("revision")?;
    let Some(raw) = resolution else {
        return Ok(revision == "0"
            && accepted.is_none()
            && row.try_get::<&str, _>("delivery")? == "pending");
    };
    // Both stored snapshots must agree with the decision in the clock
    // receipt. Only the local reason was added when storing it.
    let Some(recorded) = row.try_get::<Option<&str>, _>("clock_resolution")? else {
        return Ok(false);
    };
    let mut resolution = argentic_core::durable_json::value(raw)?;
    let Some(reason) = resolution
        .as_object_mut()
        .and_then(|object| object.remove("reason"))
    else {
        return Ok(false);
    };
    if resolution != argentic_core::durable_json::value(recorded)? {
        return Ok(false);
    }
    if revision != "1" || resolution["requestId"] != request {
        return Ok(false);
    }
    if resolution["expired"] == true {
        return Ok(reason == "approvalTimeout" && accepted != Some(1));
    }
    Ok(accepted == Some(1)
        && row.try_get::<Option<&str>, _>("proof_receipt_id")?
            == row.try_get::<Option<&str>, _>("receipt_id")?
        && reason == "answer"
        && resolution["answer"] == serde_json::to_value(answer)?
        && resolution["resolvedAtMs"] == row.try_get::<&str, _>("received_ms")?)
}

/// Page reads seek by the selected IDs and never replay the entire run.
/// Replay checks every approval, including those with a pending clock ticket.
const APPROVALS: &str = concat!("SELECT r.system_id,r.invocation_id,r.request_id,r.work_ids_json,
            r.payload_json,r.opened_ms,r.deadline_json,r.revision,r.delivery,r.resolution_json,
            p.resolution_json AS proof_resolution,
            CASE WHEN json_valid(pe.ticket_json ->> '$.eventJson')
              THEN json_extract(pe.ticket_json ->> '$.eventJson','$.event.nativeReceiptId')
            END AS proof_receipt_id,
            (SELECT CASE count(*) WHEN 1 THEN j.value END
             FROM json_each(CASE WHEN json_valid(pe.output_json ->> '$.receiptJson')
                 THEN pe.output_json ->> '$.receiptJson' END,'$.pendingResolutions') j
             WHERE CASE WHEN j.type='object' THEN j.value ->> '$.requestId' END=r.request_id) AS clock_resolution,
            w.admitted_ms,w.timeout_json,w.start_effect_id,o.effect_json,
            s.receipt_id,s.received_ms,s.accepted,s.answer_json,",
     tickets::event!("e.ticket_json ->> '$.eventJson'",
         "json_extract(e.ticket_json ->> '$.eventJson', '$.event.kind')='approval'"),
     " AS opening, CASE WHEN s.receipt_id IS NOT NULL THEN ",
     tickets::answer_proof!(),
     " END AS answer_event
     FROM engine_flow030_human_requests r
     LEFT JOIN engine_flow030_clock_works w ON w.system_id=r.system_id AND w.invocation_id=r.invocation_id
        AND w.activation_id=(r.work_ids_json ->> '$[0]') AND w.kind='approval'
     LEFT JOIN engine_flow030_outbox o ON o.system_id=w.system_id AND o.invocation_id=w.invocation_id
        AND o.effect_id=w.start_effect_id
     LEFT JOIN engine_flow030_human_resolution_proofs p USING(system_id,invocation_id,request_id)
     LEFT JOIN engine_flow030_clock_events pe ON pe.system_id=p.system_id
        AND pe.invocation_id=p.invocation_id AND pe.event_id=p.event_id
     LEFT JOIN engine_flow030_human_submissions s ON s.rowid=(
        SELECT rowid FROM engine_flow030_human_submissions
        WHERE system_id=r.system_id AND invocation_id=r.invocation_id AND request_id=r.request_id
        ORDER BY (accepted IS 1) DESC,rowid DESC LIMIT 1)
     WHERE r.system_id=? AND r.invocation_id=? AND r.kind='approval'");

async fn check(
    db: &mut SqliteConnection,
    system: &str,
    invocation: &str,
    steps: &[Step030],
    selected: Option<&[&str]>,
) -> Result<BTreeSet<String>> {
    let steps = steps
        .iter()
        .filter(|s| s.r#type == "approval")
        .map(|s| (s.address.as_slice(), s))
        .collect();
    let mut verified = BTreeSet::new();
    let mut rows = match selected {
        None => sqlx::query(APPROVALS).bind(system).bind(invocation),
        Some(ids) => {
            let query = format!("{APPROVALS} AND r.request_id IN (SELECT value FROM json_each(?))");
            sqlx::query(sqlx::AssertSqlSafe(query))
                .bind(system)
                .bind(invocation)
                .bind(serde_json::to_string(ids)?)
        }
    }
    .fetch(db);
    while let Some(row) = rows.try_next().await? {
        let valid = match matches(&row, &steps) {
            Ok(valid) => valid,
            Err(error) if error.code == "CORRELATION" => false,
            Err(error) => return Err(error),
        };
        if selected.is_none() {
            require(valid, "Approval presentation differs from the capture")?;
        } else if valid {
            verified.insert(row.try_get("request_id")?);
        }
    }
    Ok(verified)
}

pub(crate) async fn verify(
    db: &mut SqliteConnection,
    system: &str,
    invocation: &str,
    plan: &FlowPlan030,
) -> Result<()> {
    // Some historical embedded captures predate the native clock schema.
    // Full clock replay checks whether that schema was required by a handoff.
    if plan.steps.iter().any(|s| s.r#type == "approval")
        && sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_flow030_clock')",
        )
        .fetch_one(&mut *db)
        .await?
    {
        check(db, system, invocation, &plan.steps, None).await?;
    }
    Ok(())
}

pub(super) async fn for_answer(
    db: &mut SqliteConnection,
    identity: &super::FlowIdentity030,
    plan_json: &str,
    id: &str,
) -> Result<()> {
    let plan: FlowPlan030 = serde_json::from_str(plan_json)?;
    let valid = check(
        db,
        &identity.system_start_id,
        &identity.flow_invocation_id,
        &plan.steps,
        Some(&[id]),
    )
    .await?;
    require(
        valid.contains(id),
        "Approval presentation differs from the capture",
    )
}

pub(super) async fn for_page(
    db: &mut SqliteConnection,
    system: &str,
    invocation: &str,
    rows: &[SqliteRow],
) -> Result<BTreeSet<String>> {
    let mut ids = Vec::new();
    for row in rows {
        if row.try_get::<&str, _>("kind")? == "approval" {
            ids.push(row.try_get::<&str, _>("request_id")?);
        }
    }
    if ids.is_empty() {
        return Ok(BTreeSet::new());
    }
    let steps = sqlx::query_scalar::<_, String>(
        "SELECT s.value FROM engine_flow030_runs r, json_each(r.plan_json,'$.steps') s
         WHERE r.system_id=? AND r.invocation_id=? AND s.value ->> '$.type'='approval'",
    )
    .bind(system)
    .bind(invocation)
    .fetch_all(&mut *db)
    .await?
    .into_iter()
    .map(|step| serde_json::from_str(&step))
    .collect::<serde_json::Result<Vec<Step030>>>()?;
    check(db, system, invocation, &steps, Some(&ids)).await
}
