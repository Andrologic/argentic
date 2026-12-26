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
use sqlx::{Row, SqlitePool};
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

/// An accepted event must have emitted this specific preparation
/// in the same revision as the accepted event and its receipt.
fn prepare_receipt(
    row: &sqlx::sqlite::SqliteRow,
    reference: &super::PrepareRef030,
    producer: &super::Producer030,
) -> flow_store030::StoreResult<Option<(serde_json::Value, super::FlowReceipt030)>> {
    let effect: super::FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
    let receipt: super::FlowReceipt030 = serde_json::from_str(row.try_get("receipt_json")?)?;
    let event = argentic_core::durable_json::value(row.try_get("event_json")?)?;
    let valid = event["identity"] == serde_json::to_value(&reference.identity)?
        && event["eventId"] == receipt.event_id
        && receipt.event_id == row.try_get::<&str, _>("event_id")?
        && receipt.effect_ids.contains(&effect.id)
        && effect.id == row.try_get::<&str, _>("effect_id")?
        && receipt.revision == effect.revision
        && reference.revision == effect.revision
        && effect.identity == reference.identity
        && matches!(effect.kind, super::FlowEffectKind030::PrepareRoute {reference: r, producer: p}
                    if r == *reference && p == *producer);
    Ok(valid.then_some((event, receipt)))
}

/// Only the exact pure continuation emitted by an accepted Wake may
/// outlive its writer. An unrelated pending effect is never a retry token.
pub(crate) async fn emitted_by_wake(
    db: &mut sqlx::SqliteConnection,
    reference: &super::PrepareRef030,
    producer: &super::Producer030,
) -> flow_store030::StoreResult<bool> {
    let id = &reference.identity;
    let rows = sqlx::query(
        "SELECT o.effect_id, o.effect_json, e.event_id, e.event_json, e.receipt_json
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
    let [row] = rows.as_slice() else {
        return Ok(false);
    };
    let Some((event, receipt)) = prepare_receipt(row, reference, producer)? else {
        return Ok(false);
    };
    let Some(activation) = event
        .pointer("/kind/Wake/activation_id")
        .and_then(serde_json::Value::as_str)
    else {
        return Ok(false);
    };
    Ok(receipt.event_id == format!("wake:{activation}"))
}

/// An output can immediately leave one or more compositions. The reducer
/// selects a named route on the enclosing compose while preserving the
/// original producer. The receipt and replay prove the exact selected effect.
fn result_route(reference: &super::PrepareRef030, producer: &super::Producer030) -> bool {
    let Some(step) = &producer.step else {
        return false;
    };
    let source = &reference.route.source;
    if reference.activation_id == producer.activation_id {
        return source == step;
    }
    reference.route.kind == "normal"
        && reference.route.key.is_some()
        && !source.is_empty()
        && source.len() < step.len()
        && step.starts_with(source)
}

/// A result delivered during Pause has no route until ResumeRun. Correlate
/// that exact continuation with the preceding completed, joined work and
/// the accepted operator receipt. The adoption replay also rebuilds the
/// deferred action and route from the original Pause and WorkResult.
pub(crate) async fn emitted_by_resume(
    db: &mut sqlx::SqliteConnection,
    reference: &super::PrepareRef030,
    producer: &super::Producer030,
) -> flow_store030::StoreResult<bool> {
    if !matches!(producer.kind.as_str(), "agent" | "approval") || !result_route(reference, producer)
    {
        return Ok(false);
    }
    let id = &reference.identity;
    let rows = sqlx::query(
        "SELECT o.effect_id,o.effect_json,e.event_id,e.event_json,e.receipt_json,
                t.event_id AS origin,t.event_json AS terminal,f.effect_json AS failure
         FROM engine_flow030_outbox o JOIN engine_flow030_events e USING(system_id,invocation_id,event_id)
         JOIN engine_flow030_runs run USING(system_id,invocation_id)
         JOIN engine_flow030_events t ON t.system_id=e.system_id AND t.invocation_id=e.invocation_id
           AND t.rowid < e.rowid AND t.receipt_json IS NOT NULL AND t.diagnostic_json IS NULL
           AND t.event_json ->> '$.kind.WorkResult.work.activationId'=?4
           AND t.event_json ->> '$.kind.WorkResult.physical.descendants_joined'=1
           AND t.event_json ->> '$.kind.WorkResult.physical.native_receipt_id'<>''
         LEFT JOIN engine_flow030_outbox f ON f.system_id=e.system_id AND f.invocation_id=e.invocation_id
           AND f.event_id=e.event_id AND f.effect_json ->> '$.kind.kind'='failure'
           AND f.effect_json ->> '$.kind.originEventId'=t.event_id
           AND f.effect_json ->> '$.kind.activationId'=?4 AND f.status IN ('pending','settled')
         WHERE o.system_id=?1 AND o.invocation_id=?2 AND e.receipt_json IS NOT NULL
           AND e.event_id LIKE 'operator:%' AND e.diagnostic_json IS NULL
           AND run.plan_json ->> '$.versions.contract'=?5
           AND o.effect_json ->> '$.kind.reference.prepareId'=?3
           AND EXISTS(SELECT 1 FROM engine_flow030_events p WHERE p.system_id=?1 AND p.invocation_id=?2
               AND p.rowid<t.rowid AND p.receipt_json IS NOT NULL AND p.diagnostic_json IS NULL
               AND p.event_id LIKE 'operator:%'
               AND json_type(p.event_json,'$.kind.Operator.Pause')='object'
               AND NOT EXISTS(SELECT 1 FROM engine_flow030_events r WHERE r.system_id=?1 AND r.invocation_id=?2
                   AND r.rowid>p.rowid AND r.rowid<e.rowid AND r.receipt_json IS NOT NULL
                   AND r.event_json ->> '$.kind.Operator'='ResumeRun'))",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&reference.prepare_id)
    .bind(&producer.activation_id)
    .bind(argentic_core::AGSDL_070)
    .fetch_all(&mut *db)
    .await?;
    let [row] = rows.as_slice() else {
        return Ok(false);
    };
    let Some((event, receipt)) = prepare_receipt(row, reference, producer)? else {
        return Ok(false);
    };
    let terminal = argentic_core::durable_json::value(row.try_get("terminal")?)?;
    let origin: &str = row.try_get("origin")?;
    if terminal["identity"] != serde_json::to_value(id)? || terminal["eventId"] != origin {
        return Ok(false);
    }
    let result = &terminal["kind"]["WorkResult"]["result"];
    let failure = row.try_get::<Option<&str>, _>("failure")?;
    let matches_result = match (reference.route.kind.as_str(), failure) {
        ("normal", None) => result["Completed"]["output_json"] == producer.output_json,
        ("error", Some(raw)) if producer.kind == "approval" && reference.route.key.is_none() => {
            // The broker's only failed approval is an expired deadline.
            // Its native resolution and the owner clock are also replayed
            // by the host. The error notification may already be settled.
            let error = crate::persistence::flow030::Failure030::new("APPROVAL_TIMEOUT");
            let failure: super::FlowEffect030 = serde_json::from_str(raw)?;
            result == &serde_json::json!({"Failed":{"error":error}})
                && argentic_core::durable_json::value(&producer.output_json)?
                    == serde_json::json!({"error":error})
                && failure.identity == *id
                && failure.revision == receipt.revision
                && receipt.effect_ids.contains(&failure.id)
                && matches!(failure.kind, super::FlowEffectKind030::Failure {
                    activation_id,step,error: recorded,origin_event_id:Some(source),..
                } if source == origin && activation_id == producer.activation_id
                    && step == producer.step && recorded == error)
        }
        _ => false,
    };
    Ok(matches_result
        && receipt
            .event_id
            .strip_prefix("operator:")
            .is_some_and(|digest| {
                digest.len() == 64
                    && digest
                        .bytes()
                        .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            })
        && event["kind"] == serde_json::json!({"Operator":"ResumeRun"}))
}

/// An agent can finish just before its first route is prepared.
/// Its physical result and that pure preparation are committed together. An
/// unrelated notification, start or previous session never grants this right.
pub(crate) async fn emitted_by_agent_result(
    db: &mut sqlx::SqliteConnection,
    reference: &super::PrepareRef030,
    producer: &super::Producer030,
) -> flow_store030::StoreResult<bool> {
    use crate::persistence::flow030::{FlowPlan030, Instance030};
    if producer.kind != "agent"
        || reference.route.kind != "normal"
        || !result_route(reference, producer)
    {
        return Ok(false);
    }
    let id = &reference.identity;
    let rows = sqlx::query(
        "SELECT o.effect_id,o.effect_json,e.event_id,e.event_json,e.receipt_json,
                r.plan_json,h.receipt_json AS handoff,a.start_effect_id
         FROM engine_flow030_outbox o JOIN engine_flow030_events e USING(system_id,invocation_id,event_id)
         JOIN engine_flow030_runs r USING(system_id,invocation_id)
         JOIN engine_flow030_work_admissions a USING(system_id,invocation_id)
         JOIN engine_flow030_handoffs h ON h.system_id=a.system_id AND h.invocation_id=a.invocation_id
            AND h.effect_id=a.start_effect_id AND h.owner_epoch=a.owner_epoch AND h.generation=a.generation
         WHERE o.system_id=? AND o.invocation_id=? AND o.effect_json ->> '$.kind.reference.prepareId'=?
           AND a.activation_id=? AND e.event_id LIKE 'work030:terminal:%'
           AND e.receipt_json IS NOT NULL AND e.diagnostic_json IS NULL",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&reference.prepare_id)
    .bind(&producer.activation_id)
    .fetch_all(&mut *db)
    .await?;
    let [row] = rows.as_slice() else {
        return Ok(false);
    };
    let Some((event, receipt)) = prepare_receipt(row, reference, producer)? else {
        return Ok(false);
    };
    let plan: FlowPlan030 = serde_json::from_str(row.try_get("plan_json")?)?;
    let handoff = argentic_core::durable_json::value(row.try_get("handoff")?)?;
    let attempt = &handoff["workAttempt"];
    let Some(attempt_id) = attempt["providerAttemptId"]
        .as_str()
        .filter(|s| !s.is_empty())
    else {
        return Ok(false);
    };
    let Some(agent) = attempt["agent"].as_str() else {
        return Ok(false);
    };
    let physical = format!("physical:{attempt_id}");
    let terminal = super::work_terminal_event_id030(id, &physical)
        .map_err(|_| flow_store030::StoreError030::Authority)?;
    let start: &str = row.try_get("start_effect_id")?;
    let work = &event["kind"]["WorkResult"];
    let Some(frozen) = plan.agents.iter().find(|a| a["agentName"] == agent) else {
        return Ok(false);
    };
    Ok(plan.versions.contract == argentic_core::AGSDL_070
        && plan.steps.iter().any(|s| s.r#type == "wait")
        && plan.steps.iter().any(|s| {
            s.r#type == "agent"
                && Some(&s.address) == producer.step.as_ref()
                && s.agent.as_deref() == Some(agent)
                && match frozen["harness"].as_str() {
                    // Continuous histories are independently authenticated
                    // against this work and its instance before adoption.
                    Some("argentic") => s.instance.is_some(),
                    Some("codex" | "claude-code" | "opencode") => {
                        s.instance == Some(Instance030::New)
                    }
                    _ => false,
                }
        })
        && receipt.event_id == terminal
        && work["work"]["activationId"] == producer.activation_id
        && work["work"]["startEffectId"] == start
        && work["work"]["agentInstanceId"].as_str().is_some()
        && work["work"]["agentInstanceId"] == attempt["work"]["agentInstanceId"]
        && work["result"]["Completed"]["output_json"] == producer.output_json
        && work["physical"]
            == serde_json::json!({"native_receipt_id":physical,"descendants_joined":true}))
}

/// Preparing a route is local. Its claim, receipt and admission of the
/// resulting effects commit together. Never reuse a pending row if a
/// preparation receipt already exists or its originating event is unknown.
pub(crate) async fn unclaimed_continuation(
    db: &mut sqlx::SqliteConnection,
    reference: &super::PrepareRef030,
    producer: &super::Producer030,
) -> flow_store030::StoreResult<bool> {
    let absent: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM engine_flow030_preparations
         WHERE system_id=? AND invocation_id=? AND prepare_id=?)",
    )
    .bind(&reference.identity.system_start_id)
    .bind(&reference.identity.flow_invocation_id)
    .bind(&reference.prepare_id)
    .fetch_one(&mut *db)
    .await?;
    Ok(absent
        && (emitted_by_wake(db, reference, producer).await?
            || emitted_by_resume(db, reference, producer).await?
            || emitted_by_agent_result(db, reference, producer).await?))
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
            && (emitted_by_wake(db, reference, producer).await?
                || emitted_by_resume(db, reference, producer).await?
                || emitted_by_agent_result(db, reference, producer).await?)))
}
