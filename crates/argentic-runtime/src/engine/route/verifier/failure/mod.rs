//! Verify route sources derived from joins and native path failures.

use super::path_failure::{
    verify_preparation_origin_tx, verify_reduced_failure_tx, PathFailureOrigin030,
};
use super::{
    exact, failure_output, require, same_flow_plan030, string, verify_call_source_tx,
    verify_human_compose_source_tx, Verified,
};
use crate::persistence::{
    dto::EngineOwner,
    flow030::{
        Continuation030, FlowEffect030, FlowEffectKind030, FlowPlan030, FlowState030,
        PrepareRef030, Producer030, Target030,
    },
    flow_store030::{event_record_tx, StoreError030},
    start030::StartCapture030,
};
use serde_json::{json, Value};
use sqlx::{Row, SqliteConnection};

/// Re-read the accepted native preparation and its reducer effects. A join
/// allocated for a failed opening has no group and no agent-owned future.
pub(crate) async fn verify_join_error_source_tx(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    reference: &PrepareRef030,
    producer: &Producer030,
    owner: &EngineOwner,
    generation: &str,
) -> Verified<()> {
    let id = &capture.identity;
    require(
        reference.identity == *id && reference.route.kind == "error" && producer.kind == "join",
    )?;
    let address = producer.step.as_ref().ok_or(StoreError030::Authority)?;
    require(
        reference.activation_id == producer.activation_id && reference.route.source == *address,
    )?;
    let raw: String = sqlx::query_scalar("SELECT state_json FROM engine_flow030_runs WHERE system_id=? AND invocation_id=? AND snapshot_id=? AND epoch=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&id.snapshot_id).bind(&id.epoch)
        .fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
    let state: FlowState030 = serde_json::from_str(&raw)?;
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    require(state.identity == *id)?;
    let retained = state.plan_json.as_deref().ok_or(StoreError030::Authority)?;
    require(same_flow_plan030(retained, &capture.compiled_plan_json)?)?;
    if state
        .groups
        .iter()
        .any(|group| group.activation_id == producer.activation_id)
    {
        return verify_failed_group_source_tx(
            db, capture, reference, producer, owner, generation, &state, &plan,
        )
        .await;
    }
    let activations = state
        .activations
        .iter()
        .filter(|a| a.id == producer.activation_id)
        .collect::<Vec<_>>();
    require(
        activations.len() == 1
            && activations[0].step.as_ref() == Some(address)
            && activations[0].phase == "preparing"
            && !activations[0].physical
            && activations[0].context == reference.context
            && state
                .groups
                .iter()
                .all(|g| g.activation_id != producer.activation_id),
    )?;
    require(
        plan.steps
            .iter()
            .filter(|s| s.address == *address && s.r#type == "join")
            .count()
            == 1
            && plan.steps.iter().filter(|s| s.address == *address).count() == 1,
    )?;
    let joins = plan
        .joins
        .iter()
        .filter(|j| j.address == *address)
        .collect::<Vec<_>>();
    require(joins.len() == 1)?;
    let output_error = failure_output(&producer.output_json)?;
    let pending = sqlx::query("SELECT event_id,effect_id,effect_json FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND owner_epoch=? AND status='pending'")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&owner.owner_epoch).fetch_all(&mut *db).await?;
    let mut effects = Vec::new();
    for row in pending {
        let effect: FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
        if effect.identity == *id
            && matches!(&effect.kind, FlowEffectKind030::PrepareRoute { reference:r, producer:p } if r == reference && p == producer)
        {
            require(effect.id == row.try_get::<&str, _>("effect_id")?)?;
            effects.push((row.try_get::<String, _>("event_id")?, effect.id));
        }
    }
    require(effects.len() == 1)?;
    let (source_event, effect_id) = &effects[0];
    let rows = sqlx::query("SELECT event_id,event_json,receipt_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND receipt_json IS NOT NULL AND diagnostic_json IS NULL")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_all(&mut *db).await?;
    let mut matches = Vec::new();
    for row in rows {
        let event_json: &str = row.try_get("event_json")?;
        let Some(error) = argentic_core::durable_json::at_path(
            event_json,
            &["kind", "Prepared", "result", "Failed", "error"],
        )?
        else {
            continue;
        };
        if !exact(error.get(), output_error)? {
            continue;
        }
        let event: Value = argentic_core::durable_json::value(event_json)?;
        if event.get("identity") != Some(&serde_json::to_value(id)?) {
            continue;
        }
        matches.push((
            row.try_get::<String, _>("event_id")?,
            event_json.to_owned(),
            row.try_get::<String, _>("receipt_json")?,
            event,
        ));
    }
    require(matches.len() == 1)?;
    let (event_id, event_json, receipt_json, event) = &matches[0];
    let receipt: crate::persistence::flow030::FlowReceipt030 = serde_json::from_str(receipt_json)?;
    require(
        event_id == source_event
            && event.get("eventId").and_then(Value::as_str) == Some(event_id)
            && receipt.event_id == *event_id
            && receipt.revision == reference.revision
            && receipt
                .effect_ids
                .iter()
                .filter(|v| *v == effect_id)
                .count()
                == 1,
    )?;
    let record = event_record_tx(db, &state, event_id)
        .await?
        .ok_or(StoreError030::Authority)?;
    require(record.event_json == *event_json && record.receipt == receipt)?;
    let prepared = event
        .pointer("/kind/Prepared")
        .ok_or(StoreError030::Authority)?;
    let previous: PrepareRef030 = serde_json::from_value(
        prepared
            .get("reference")
            .cloned()
            .ok_or(StoreError030::Authority)?,
    )?;
    let native_receipt = string(prepared, "native_receipt_id")?;
    let failed = prepared
        .pointer("/result/Failed")
        .ok_or(StoreError030::Authority)?;
    let ordinal = usize::try_from(
        failed
            .get("target_ordinal")
            .and_then(Value::as_u64)
            .ok_or(StoreError030::Authority)?,
    )
    .map_err(|_| StoreError030::Authority)?;
    require(
        previous.identity == *id
            && !native_receipt.is_empty()
            && state.preparation_receipts.get(native_receipt) == Some(&previous.prepare_id)
            && state
                .preparations
                .iter()
                .filter(|p| p.reference == previous && p.status == "consumed")
                .count()
                == 1,
    )?;
    let routes = plan
        .routes
        .iter()
        .filter(|r| {
            r.source == previous.route.source
                && r.kind == previous.route.kind
                && r.key == previous.route.key
        })
        .collect::<Vec<_>>();
    require(routes.len() == 1 && joins[0].origin == previous.route.source)?;
    let target = routes[0]
        .targets
        .get(ordinal)
        .ok_or(StoreError030::Authority)?;
    require(
        matches!(target, Target030::Step {address, ..} if joins[0].branches.iter().any(|b| b.target == *address)),
    )?;
    let prep = sqlx::query("SELECT reference_json,result_json FROM engine_flow030_preparations WHERE system_id=? AND invocation_id=? AND prepare_id=? AND native_receipt_id=? AND owner_epoch=? AND generation=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&previous.prepare_id).bind(native_receipt).bind(&owner.owner_epoch).bind(generation)
        .fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
    require(serde_json::from_str::<PrepareRef030>(prep.try_get("reference_json")?)? == previous)?;
    let result_json: &str = prep.try_get("result_json")?;
    let result: Value = argentic_core::durable_json::value(result_json)?;
    let result_error = argentic_core::durable_json::at_path(result_json, &["error"])?
        .ok_or(StoreError030::Authority)?;
    require(
        result.get("kind").and_then(Value::as_str) == Some("failed")
            && result.get("targetOrdinal").and_then(Value::as_u64) == Some(ordinal as u64)
            && exact(result_error.get(), output_error)?,
    )?;
    let rows = sqlx::query("SELECT effect_id,effect_json FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND event_id=? AND owner_epoch=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(event_id).bind(&owner.owner_epoch).fetch_all(&mut *db).await?;
    let mut failures = 0;
    for row in rows {
        let effect_json: &str = row.try_get("effect_json")?;
        let effect: FlowEffect030 = serde_json::from_str(effect_json)?;
        if let FlowEffectKind030::Failure {
            activation_id,
            step,
            counted,
            ..
        } = &effect.kind
        {
            if activation_id == &producer.activation_id && step == &producer.step && *counted {
                let error = argentic_core::durable_json::at_path(effect_json, &["kind", "error"])?
                    .ok_or(StoreError030::Authority)?;
                require(
                    effect.identity == *id
                        && effect.id == row.try_get::<&str, _>("effect_id")?
                        && receipt
                            .effect_ids
                            .iter()
                            .filter(|v| *v == &effect.id)
                            .count()
                            == 1
                        && exact(error.get(), output_error)?,
                )?;
                failures += 1;
            }
        }
    }
    require(failures == 1)
}

/// Use the existing native failure effect and accepted event, including
/// failures before a provider start. No authority is inferred from the code
/// or activation phase alone.
pub(crate) async fn verify_native_failure_source_tx(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    producer: &Producer030,
    owner: &EngineOwner,
) -> Verified<bool> {
    let id = &capture.identity;
    require(owner.system_start_id == id.system_start_id)?;
    let raw: String = sqlx::query_scalar("SELECT state_json FROM engine_flow030_runs WHERE system_id=? AND invocation_id=? AND snapshot_id=? AND epoch=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&id.snapshot_id).bind(&id.epoch)
        .fetch_one(&mut *db).await?;
    let state: FlowState030 = serde_json::from_str(&raw)?;
    require(
        state.identity == *id
            && same_flow_plan030(
                state.plan_json.as_deref().ok_or(StoreError030::Authority)?,
                &capture.compiled_plan_json,
            )?,
    )?;
    let activations = state
        .activations
        .iter()
        .filter(|a| a.id == producer.activation_id)
        .collect::<Vec<_>>();
    require(activations.len() == 1)?;
    let activation = activations[0];
    require(
        activation.step == producer.step
            && activation.input_json == producer.input_json
            && activation.message_json == producer.message_json
            && activation.item_json == producer.item_json
            && !activation.physical,
    )?;
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    let steps = plan
        .steps
        .iter()
        .filter(|s| Some(&s.address) == producer.step.as_ref())
        .collect::<Vec<_>>();
    require(steps.len() == 1 && steps[0].r#type == producer.kind)?;
    let raw = failure_output(&producer.output_json)?;
    let error = argentic_core::durable_json::value(raw)?;
    require(error.as_object().is_some_and(|fields| fields.len() == 3))?;
    let error = crate::persistence::flow030::Failure030 {
        code: string(&error, "code")?.into(),
        message: string(&error, "message")?.into(),
        details: error
            .get("details")
            .ok_or(StoreError030::Authority)?
            .clone(),
    };
    verify_failure_effect_tx(db, id, owner, producer, &error, &state).await?;
    Ok(activation.start_effect_id.is_none())
}

async fn verify_failure_effect_tx(
    db: &mut SqliteConnection,
    id: &crate::persistence::flow030::FlowIdentity030,
    owner: &EngineOwner,
    producer: &Producer030,
    error: &crate::persistence::flow030::Failure030,
    state: &FlowState030,
) -> Verified<i64> {
    // Failure is a native reducer effect with one accepted event receipt.
    // It may precede a group's physical release or have no provider start.
    let rows = sqlx::query("SELECT o.effect_id,o.effect_json,o.event_id,e.rowid AS event_rowid,e.event_json,e.receipt_json,e.diagnostic_json FROM engine_flow030_outbox o LEFT JOIN engine_flow030_events e ON e.system_id=o.system_id AND e.invocation_id=o.invocation_id AND e.event_id=o.event_id WHERE o.system_id=? AND o.invocation_id=? AND o.owner_epoch=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&owner.owner_epoch).fetch_all(&mut *db).await?;
    let mut join_failures = 0;
    let mut join_failure_rowid = None;
    for row in rows {
        let effect: FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
        if let FlowEffectKind030::Failure {
            activation_id,
            step,
            error: effect_error,
            counted,
            ..
        } = &effect.kind
        {
            if activation_id == &producer.activation_id && step == &producer.step {
                join_failures += 1;
                let event_id: &str = row.try_get("event_id")?;
                let event_json: &str = row
                    .try_get::<Option<&str>, _>("event_json")?
                    .ok_or(StoreError030::Authority)?;
                let receipt_json: &str = row
                    .try_get::<Option<&str>, _>("receipt_json")?
                    .ok_or(StoreError030::Authority)?;
                let receipt: crate::persistence::flow030::FlowReceipt030 =
                    serde_json::from_str(receipt_json)?;
                let event: Value = argentic_core::durable_json::value(event_json)?;
                let record = event_record_tx(db, state, event_id)
                    .await?
                    .ok_or(StoreError030::Authority)?;
                require(
                    *counted
                        && effect.identity == *id
                        && effect.id == row.try_get::<&str, _>("effect_id")?
                        && effect_error == error
                        && row.try_get::<Option<&str>, _>("diagnostic_json")?.is_none()
                        && event.get("identity") == Some(&serde_json::to_value(id)?)
                        && event.get("eventId").and_then(Value::as_str) == Some(event_id)
                        && receipt.event_id == event_id
                        && receipt
                            .effect_ids
                            .iter()
                            .filter(|v| *v == &effect.id)
                            .count()
                            == 1
                        && record.event_json == event_json
                        && record.receipt == receipt,
                )?;
                join_failure_rowid = row.try_get::<Option<i64>, _>("event_rowid")?;
            }
        }
    }
    require(join_failures == 1)?;
    join_failure_rowid.ok_or(StoreError030::Authority)
}

fn failed_group_paths<'a>(
    group: &'a crate::persistence::flow030::Group030,
    state: &'a FlowState030,
) -> Verified<
    Vec<(
        &'a crate::persistence::flow030::Path030,
        &'a crate::persistence::flow030::Membership030,
    )>,
> {
    let mut failed_paths = Vec::new();
    let mut failed_path_ids = std::collections::HashSet::new();
    for branch_state in &group.branches {
        for path_id in &branch_state.path_ids {
            let paths = state
                .paths
                .iter()
                .filter(|p| p.id == *path_id)
                .collect::<Vec<_>>();
            require(paths.len() == 1)?;
            let members = paths[0]
                .memberships
                .iter()
                .filter(|m| m.group_id == group.id && m.branch == branch_state.name)
                .collect::<Vec<_>>();
            require(members.len() == 1)?;
            if members[0].failed {
                require(failed_path_ids.insert(path_id))?;
                failed_paths.push((paths[0], members[0]));
            }
        }
    }
    Ok(failed_paths)
}

/// A local error route handles the failure before it can end a branch.
fn has_local_error_handler(plan: &FlowPlan030, step: &Option<Vec<String>>) -> bool {
    step.as_ref().is_some_and(|address| {
        plan.routes
            .iter()
            .any(|route| route.source == *address && route.kind == "error" && !route.inherited)
    })
}

/// An already-opened join failure is anchored to its immutable group and to the
/// accepted branch failure that crossed its configured threshold. The later
/// release event may be a different physical-end event.
#[allow(
    clippy::too_many_arguments,
    reason = "The proof correlates separate owner, capture and flow facts"
)]
async fn verify_failed_group_source_tx(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    reference: &PrepareRef030,
    producer: &Producer030,
    owner: &EngineOwner,
    generation: &str,
    state: &FlowState030,
    plan: &FlowPlan030,
) -> Verified<()> {
    require(
        state
            .activations
            .iter()
            .filter(|a| {
                a.id == producer.activation_id
                    && a.phase == "preparing"
                    && a.context == reference.context
            })
            .count()
            == 1,
    )?;
    let id = &capture.identity;
    let pending = sqlx::query("SELECT effect_id,event_id,effect_json FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND owner_epoch=? AND status='pending'")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&owner.owner_epoch).fetch_all(&mut *db).await?;
    let mut source_effects = Vec::new();
    for row in pending {
        let effect: FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
        if effect.identity == *id
            && matches!(&effect.kind, FlowEffectKind030::PrepareRoute {reference:r,producer:p} if r == reference && p == producer)
        {
            require(effect.id == row.try_get::<&str, _>("effect_id")?)?;
            source_effects.push((row.try_get::<String, _>("event_id")?, effect.id));
        }
    }
    require(source_effects.len() == 1)?;
    let release = sqlx::query("SELECT rowid,event_json,receipt_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND event_id=? AND receipt_json IS NOT NULL AND diagnostic_json IS NULL")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&source_effects[0].0).fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
    let release_event: Value = argentic_core::durable_json::value(release.try_get("event_json")?)?;
    let release_receipt: crate::persistence::flow030::FlowReceipt030 =
        serde_json::from_str(release.try_get("receipt_json")?)?;
    require(
        release_event.get("identity") == Some(&serde_json::to_value(id)?)
            && release_receipt.event_id == source_effects[0].0
            && release_receipt.revision == reference.revision
            && release_receipt
                .effect_ids
                .iter()
                .filter(|v| *v == &source_effects[0].1)
                .count()
                == 1,
    )?;
    let release_record = event_record_tx(db, state, &source_effects[0].0)
        .await?
        .ok_or(StoreError030::Authority)?;
    require(
        release_record.event_json == release.try_get::<&str, _>("event_json")?
            && release_record.receipt == release_receipt,
    )?;
    let rowid =
        verify_failed_group_tx(db, capture, producer, owner, generation, state, plan, 0).await?;
    require(rowid == release.try_get::<i64, _>("rowid")?)
}

// Bound native proof recursion independently of authored nesting and SQL data.
pub(super) const MAX_FAILURE_PROOF_DEPTH030: usize = 16;

#[allow(
    clippy::too_many_arguments,
    reason = "Recursive proof checks retain the original owner, capture and flow facts"
)]
fn verify_failed_group_tx<'a>(
    db: &'a mut SqliteConnection,
    capture: &'a StartCapture030,
    producer: &'a Producer030,
    owner: &'a EngineOwner,
    generation: &'a str,
    state: &'a FlowState030,
    plan: &'a FlowPlan030,
    depth: usize,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Verified<i64>> + Send + 'a>> {
    Box::pin(async move {
        require(depth < MAX_FAILURE_PROOF_DEPTH030)?;
        let id = &capture.identity;
        let groups = state
            .groups
            .iter()
            .filter(|g| g.activation_id == producer.activation_id)
            .collect::<Vec<_>>();
        require(groups.len() == 1)?;
        let group = groups[0];
        let address = producer.step.as_ref().ok_or(StoreError030::Authority)?;
        require(
            group.join == *address
                && group.released
                && group.decision.as_deref() == Some("failed")
                && matches!(group.continuation, Some(Continuation030::Join))
                && group.output_json.is_none(),
        )?;
        let activations = state
            .activations
            .iter()
            .filter(|a| a.id == group.activation_id)
            .collect::<Vec<_>>();
        require(
            activations.len() == 1
                && activations[0].step.as_ref() == Some(address)
                && matches!(activations[0].phase.as_str(), "preparing" | "done")
                && !activations[0].physical
                && activations[0].context == group.context,
        )?;
        require(
            plan.steps.iter().filter(|s| s.address == *address).count() == 1
                && plan
                    .steps
                    .iter()
                    .filter(|s| s.address == *address && s.r#type == "join")
                    .count()
                    == 1,
        )?;
        let joins = plan
            .joins
            .iter()
            .filter(|j| j.address == *address)
            .collect::<Vec<_>>();
        require(joins.len() == 1 && joins[0].mode == "all")?;
        let error = group.error.as_ref().ok_or(StoreError030::Authority)?;
        require(error.code == "BRANCH_FAILED" && error.message == "BRANCH_FAILED")?;
        let output = json!({"error":error});
        require(exact(
            &producer.output_json,
            &serde_json::to_string(&output)?,
        )?)?;
        let details = error.details.as_array().ok_or(StoreError030::Authority)?;
        require(details.len() == 1 && details[0].as_object().is_some_and(|m| m.len() == 2))?;
        let branch = string(&details[0], "branch")?;
        let cause = details[0].get("error").ok_or(StoreError030::Authority)?;
        let failed_paths = failed_group_paths(group, state)?;
        require(
            !failed_paths.is_empty()
                && (joins[0].failures == "fail"
                    || joins[0].max_failures_json.as_ref().is_some_and(|raw| {
                        crate::persistence::flow030::number::Limit::parse(raw).is_some()
                            && crate::persistence::flow030::number::exceeds(
                                &failed_paths.len().to_string(),
                                &joins[0].max_failures_json,
                            )
                    })),
        )?;
        let join_failure_rowid =
            verify_failure_effect_tx(db, id, owner, producer, error, state).await?;
        let mut trigger: Option<(i64, usize, String, Value)> = None;
        for (path, membership) in failed_paths {
            let expected = membership
                .result_json
                .as_ref()
                .ok_or(StoreError030::Authority)?;
            let result: Value = argentic_core::durable_json::value(expected)?;
            require(result.get("ended").and_then(Value::as_str) == Some("failed"))?;
            let path_error = result.get("error").ok_or(StoreError030::Authority)?;
            let rows = sqlx::query("SELECT o.effect_id,o.effect_json,e.rowid,e.event_json,e.receipt_json FROM engine_flow030_outbox o JOIN engine_flow030_events e ON e.system_id=o.system_id AND e.invocation_id=o.invocation_id AND e.event_id=o.event_id WHERE o.system_id=? AND o.invocation_id=? AND o.owner_epoch=? AND e.receipt_json IS NOT NULL AND e.diagnostic_json IS NULL")
            .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&owner.owner_epoch).fetch_all(&mut *db).await?;
            let mut found = Vec::new();
            for row in rows {
                let effect: FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
                let FlowEffectKind030::Failure {
                    activation_id,
                    step,
                    error,
                    counted: true,
                    origin_event_id,
                } = &effect.kind
                else {
                    continue;
                };
                if has_local_error_handler(plan, step) {
                    continue;
                }
                let acts = state.activations.iter().filter(|a| a.id == *activation_id && a.step == *step && a.context.iter().any(|f| matches!(f, crate::persistence::flow030::Frame030::Path {path_id,..} if path_id == &path.id))).collect::<Vec<_>>();
                if acts.len() != 1 || serde_json::to_value(error)? != *path_error {
                    continue;
                }
                // A body failure belongs to its nearest compose first. Only
                // the wrapper's propagated failure can fail this outer path.
                if matches!(
                    acts[0].context.last(),
                    Some(crate::persistence::flow030::Frame030::Compose { .. })
                ) {
                    continue;
                }
                let event: Value = argentic_core::durable_json::value(row.try_get("event_json")?)?;
                let receipt: crate::persistence::flow030::FlowReceipt030 =
                    serde_json::from_str(row.try_get("receipt_json")?)?;
                let event_id = event
                    .get("eventId")
                    .and_then(Value::as_str)
                    .ok_or(StoreError030::Authority)?;
                require(
                    event.get("identity") == Some(&serde_json::to_value(id)?)
                        && effect.identity == *id
                        && effect.id == row.try_get::<&str, _>("effect_id")?
                        && receipt.event_id == event_id
                        && receipt
                            .effect_ids
                            .iter()
                            .filter(|v| *v == &effect.id)
                            .count()
                            == 1,
                )?;
                let record = event_record_tx(db, state, event_id)
                    .await?
                    .ok_or(StoreError030::Authority)?;
                require(
                    record.event_json == row.try_get::<&str, _>("event_json")?
                        && record.receipt == receipt,
                )?;
                // Only the nearest path may consume this failure. A nested branch's
                // failure must first be attested through its own join.
                require(
                    acts[0].context.iter().rev().find_map(|frame| match frame {
                        crate::persistence::flow030::Frame030::Path { path_id, .. } => {
                            Some(path_id)
                        }
                        _ => None,
                    }) == Some(&path.id),
                )?;
                let original = match origin_event_id {
                    Some(origin_id) => {
                        require(
                            event.pointer("/kind/Operator") == Some(&json!("ResumeRun"))
                                && origin_id != event_id,
                        )?;
                        let original = event_record_tx(db, state, origin_id)
                            .await?
                            .ok_or(StoreError030::Authority)?;
                        let value: Value =
                            argentic_core::durable_json::value(&original.event_json)?;
                        require(
                            value["eventId"] == *origin_id
                                && value["identity"] == event["identity"],
                        )?;
                        Some(value)
                    }
                    None => None,
                };
                let origin_event = original.as_ref().unwrap_or(&event);
                let origin = PathFailureOrigin030::derive(origin_event, acts[0], state, error)?;
                let address = step.as_ref().ok_or(StoreError030::Authority)?;
                let declarations = plan
                    .steps
                    .iter()
                    .filter(|s| &s.address == address)
                    .collect::<Vec<_>>();
                require(
                    declarations.len() == 1
                        && (declarations[0].r#type != "call"
                            || matches!(origin, PathFailureOrigin030::Call)),
                )?;
                match origin {
                    PathFailureOrigin030::Call => {
                        let producer = Producer030 {
                            activation_id: activation_id.clone(),
                            step: step.clone(),
                            kind: "call".into(),
                            input_json: acts[0].input_json.clone(),
                            message_json: acts[0].message_json.clone(),
                            item_json: acts[0].item_json.clone(),
                            output_json: json!({"error":error}).to_string(),
                        };
                        let call = verify_call_source_tx(db, capture, &producer, owner, generation)
                            .await?;
                        require(call.event_id() == origin_event_id.as_deref().unwrap_or(event_id))?;
                    }
                    PathFailureOrigin030::Approval | PathFailureOrigin030::Compose => {
                        let is_approval = matches!(origin, PathFailureOrigin030::Approval);
                        let source = Producer030 {
                            activation_id: activation_id.clone(),
                            step: step.clone(),
                            kind: if is_approval { "approval" } else { "compose" }.into(),
                            input_json: acts[0].input_json.clone(),
                            message_json: acts[0].message_json.clone(),
                            item_json: acts[0].item_json.clone(),
                            output_json: json!({"error":error}).to_string(),
                        };
                        if is_approval {
                            require(
                                origin_event.pointer("/kind/WorkResult/result/Failed/error")
                                    == Some(path_error),
                            )?;
                            verify_human_compose_source_tx(db, capture, &source, owner, generation)
                                .await?;
                        } else {
                            verify_native_failure_source_tx(db, capture, &source, owner).await?;
                        }
                    }
                    PathFailureOrigin030::AgentWork => {
                        require(
                            origin_event.pointer("/kind/WorkResult/result/Failed/error")
                                == Some(path_error),
                        )?;
                        verify_preparation_origin_tx(
                            db,
                            capture,
                            owner,
                            generation,
                            origin_event,
                            state,
                        )
                        .await?;
                    }
                    PathFailureOrigin030::FailedJoin => {
                        let nested = Producer030 {
                            activation_id: activation_id.clone(),
                            step: step.clone(),
                            kind: "join".into(),
                            input_json: acts[0].input_json.clone(),
                            message_json: acts[0].message_json.clone(),
                            item_json: acts[0].item_json.clone(),
                            output_json: json!({"error":error}).to_string(),
                        };
                        let nested_rowid = verify_failed_group_tx(
                            db,
                            capture,
                            &nested,
                            owner,
                            generation,
                            state,
                            plan,
                            depth + 1,
                        )
                        .await?;
                        require(nested_rowid == row.try_get::<i64, _>("rowid")?)?;
                    }
                    // If resume itself admits queued work, the exact reducer replay
                    // below proves that admission reached its visit limit.
                    PathFailureOrigin030::AdmissionLimit
                        if origin_event_id.is_none()
                            && event.pointer("/kind/Operator") == Some(&json!("ResumeRun")) => {}
                    PathFailureOrigin030::Steer
                    | PathFailureOrigin030::PreparedFailure
                    | PathFailureOrigin030::AdmissionLimit => {
                        verify_preparation_origin_tx(
                            db,
                            capture,
                            owner,
                            generation,
                            origin_event,
                            state,
                        )
                        .await?;
                    }
                }
                verify_reduced_failure_tx(db, capture, state, &effect).await?;
                found.push((
                    row.try_get::<i64, _>("rowid")?,
                    receipt
                        .effect_ids
                        .iter()
                        .position(|id| id == &effect.id)
                        .ok_or(StoreError030::Authority)?,
                    membership.branch.clone(),
                    path_error.clone(),
                ));
            }
            require(found.len() == 1)?;
            let candidate = found.remove(0);
            if trigger
                .as_ref()
                .is_none_or(|t| (candidate.0, candidate.1) > (t.0, t.1))
            {
                trigger = Some(candidate);
            }
        }
        let trigger = trigger.ok_or(StoreError030::Authority)?;
        require(trigger.0 <= join_failure_rowid && trigger.2 == branch && trigger.3 == *cause)?;
        Ok(join_failure_rowid)
    })
}

pub(super) async fn verify_join_source(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    producer: &Producer030,
) -> Verified<()> {
    let raw: String = sqlx::query_scalar("SELECT state_json FROM engine_flow030_runs WHERE system_id=? AND invocation_id=? AND snapshot_id=? AND epoch=?")
        .bind(&capture.identity.system_start_id)
        .bind(&capture.identity.flow_invocation_id)
        .bind(&capture.identity.snapshot_id)
        .bind(&capture.identity.epoch)
        .fetch_optional(&mut *db)
        .await?
        .ok_or(StoreError030::Authority)?;
    let state: FlowState030 = serde_json::from_str(&raw)?;
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    require(state.identity == capture.identity && producer.kind == "join")?;
    let groups = state
        .groups
        .iter()
        .filter(|group| group.activation_id == producer.activation_id)
        .collect::<Vec<_>>();
    require(groups.len() == 1)?;
    let group = groups[0];
    require(
        group.released
            && plan
                .steps
                .iter()
                .filter(|step| step.address == group.join && step.r#type == "join")
                .count()
                == 1
            && plan
                .joins
                .iter()
                .filter(|join| join.address == group.join)
                .count()
                == 1
            && producer.step.as_ref() == Some(&group.join)
            && matches!(
                group.decision.as_deref(),
                Some("done" | "incomplete" | "reached" | "missed")
            )
            && matches!(group.continuation, Some(Continuation030::Join))
            && group.output_json.as_deref() == Some(producer.output_json.as_str()),
    )
}

#[cfg(test)]
mod tests;
