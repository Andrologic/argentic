//! Owner transfer at exclusive host startup.

use super::{digest, refused, unavailable, FlowControl030};
use crate::{
    engine::host::{HostStartLease, HostState},
    persistence::{
        dto::EngineOwner,
        failure,
        flow030::{
            Activation030, DeliveryOccurrence030, FlowEffect030, FlowEffectKind030,
            FlowIdentity030, FlowPlan030, FlowState030, InstanceState030, PrepareRef030,
        },
        start030::StartCapture030,
        Result,
    },
};
use serde_json::{json, Value};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
use std::{collections::BTreeMap, num::NonZeroU32, sync::Arc};

const CANDIDATES: &str = "FROM engine_flow030_owners o
    JOIN engine_flow030_runs r USING(system_id,invocation_id)
    JOIN engine_start030_requests c USING(system_id,invocation_id)
    WHERE o.status='live' AND NOT json_extract(r.state_json,'$.stopping')
      AND json_extract(r.state_json,'$.verdict') IS NULL
      AND NOT EXISTS(SELECT 1 FROM engine_flow030_interruptions i WHERE i.system_id=o.system_id)
      AND NOT EXISTS(SELECT 1 FROM engine_stop_quarantine q WHERE q.system_id=o.system_id)
      AND NOT EXISTS(SELECT 1 FROM engine_flow030_outbox e
        WHERE e.system_id=o.system_id AND e.invocation_id=o.invocation_id AND e.status='uncertain')
      AND NOT EXISTS(SELECT 1 FROM engine_flow030_human_requests h
        WHERE h.system_id=o.system_id AND h.invocation_id=o.invocation_id AND h.delivery!='acknowledged'
          AND (h.kind!='approval' OR h.delivery='reserved'))";

// Snapshot only the order of the immutable Starts. A stream of captures would
// keep a read transaction open across the per-run ownership transfers.
pub(crate) async fn candidate_rowids(pool: &SqlitePool) -> Result<Vec<i64>> {
    let rows = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT c.rowid {CANDIDATES} ORDER BY c.rowid"
    )))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub(crate) async fn candidate(pool: &SqlitePool, rowid: i64) -> Result<Option<StartCapture030>> {
    // The rowid is only a locator. adopt() rechecks eligibility, the exact
    // capture and its digest in the transaction changing the owner.
    let raw: Option<String> =
        sqlx::query_scalar("SELECT capture_json FROM engine_start030_requests WHERE rowid=?")
            .bind(rowid)
            .fetch_optional(pool)
            .await?;
    Ok(raw.and_then(|json| serde_json::from_str(&json).ok()))
}

/// Keep immutable native receipts and clock tickets attributed to the owner
/// that wrote them. Only a current owner can act on that history.
pub(crate) async fn previous_owner(
    db: &mut SqliteConnection,
    id: &FlowIdentity030,
    epoch: &str,
    generation: Option<&str>,
) -> std::result::Result<bool, sqlx::Error> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_flow030_previous_owners')",
    )
    .fetch_one(&mut *db)
    .await?;
    if !exists {
        return Ok(false);
    }
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM engine_flow030_previous_owners
         WHERE system_id=? AND invocation_id=? AND owner_epoch=? AND (? IS NULL OR generation=?))",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(epoch)
    .bind(generation)
    .bind(generation)
    .fetch_one(db)
    .await
}

pub(crate) struct Adoption {
    pub owner: EngineOwner,
    pub approvals: BTreeMap<String, String>,
    pub call_route: Option<CallRoute>,
}

// Only adoption can issue this proof, for one still-unclaimed route. It
// authenticates the terminal receipt, never an executor or an IO capability.
pub(crate) struct CallRoute {
    reference: PrepareRef030,
    receipt_sha256: String,
}

impl CallRoute {
    pub fn reference(&self) -> &PrepareRef030 {
        &self.reference
    }
    pub fn matches(
        &self,
        reference: &PrepareRef030,
        receipt: &crate::engine::calls::CallReceipt030,
    ) -> Result<bool> {
        Ok(self.reference == *reference && self.receipt_sha256 == digest(receipt)?)
    }
}

pub(crate) enum Profile {
    Standalone(Option<NonZeroU32>),
    EngineCall,
}

pub(crate) async fn adopt<T>(
    host: &HostState,
    lease: &HostStartLease,
    pool: &SqlitePool,
    capture: &StartCapture030,
    profile: Profile,
    prepare: impl AsyncFnOnce(
        &mut SqliteConnection,
        &EngineOwner,
        &FlowState030,
        &BTreeMap<String, String>,
    ) -> Result<Option<T>>,
) -> Result<Option<(Adoption, T)>> {
    let id = &capture.identity;
    let admission = host.run_admission_lock(&id.system_start_id);
    let _gate = admission.lock().await;
    lease.ensure_live()?;
    // Both comparisons use the same bytes in the ownership transaction.
    let capture_json = serde_json::to_string(capture)?;
    let capture_sha256 = crate::source::sha256(capture_json.as_bytes());
    let mut db = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous=FULL")
        .execute(&mut *db)
        .await?;
    let mut tx = match profile {
        // Standalone startup holds engine.lock and uses WAL. If another
        // connection commits during replay, upgrading the stale snapshot
        // fails before any owner changes.
        Profile::Standalone(_) => db.begin().await?,
        // Embedded engines supply their own pools and journal modes.
        Profile::EngineCall => db.begin_with("BEGIN IMMEDIATE").await?,
    };
    let old: Option<(String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT o.owner_epoch,o.generation,r.state_json {CANDIDATES}
             AND o.system_id=? AND o.invocation_id=? AND o.snapshot_id=? AND o.capture_epoch=?
             AND o.generation<>? AND o.capture_sha256=? AND c.capture_json=? AND r.plan_json=?"
    )))
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&id.snapshot_id)
    .bind(&id.epoch)
    .bind(lease.generation())
    .bind(capture_sha256)
    .bind(capture_json)
    .bind(&capture.compiled_plan_json)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((epoch, generation, raw)) = old else {
        return Ok(None);
    };
    let mut state: FlowState030 = serde_json::from_str(&raw)?;
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    if state.identity != *id || !argentic_core::uses_040_flow(&plan.versions.contract) {
        return Ok(None);
    }
    let (approvals, call_route) = match profile {
        Profile::Standalone(limit) => {
            let Some(approvals) = restartable_effects(
                &mut tx,
                &state,
                &plan,
                &epoch,
                host.flow030().humans.clock().now_ms(),
            )
            .await?
            else {
                return Ok(None);
            };
            if limit.is_some_and(|limit| approvals.len() > limit.get() as usize) {
                return Ok(None);
            }
            (approvals, None)
        }
        Profile::EngineCall => {
            if state.activations.last().is_some_and(|a| a.physical) {
                // SQL-only authority inside this transaction. Never install
                // the previous generation or let it claim a single effect.
                let control = FlowControl030 {
                    owner: EngineOwner {
                        system_start_id: id.system_start_id.clone(),
                        owner_epoch: epoch.clone(),
                    },
                    identity: id.clone(),
                    generation: generation.clone(),
                    admission: admission.clone(),
                };
                state = calls::complete_received(&mut tx, host, lease, &control, capture, &state)
                    .await?;
            }
            // Even a newly normalized result must prove the whole prefix.
            // Any refusal rolls back the result together with the transfer.
            let Some(route) =
                calls::restartable_route(&mut tx, &state, &plan, capture, &epoch, &generation)
                    .await?
            else {
                return Ok(None);
            };
            (BTreeMap::new(), Some(route))
        }
    };
    if host.flow030().supervisors.check_active_capacity().is_err() {
        return Ok(None);
    }
    let owner = EngineOwner {
        system_start_id: id.system_start_id.clone(),
        owner_epoch: uuid::Uuid::new_v4().to_string(),
    };
    // The host must prepare the run against this same transaction before transfer.
    let Some(executors) = prepare(&mut tx, &owner, &state, &approvals).await? else {
        return Ok(None);
    };
    let history = sqlx::query("INSERT INTO engine_flow030_previous_owners VALUES(?,?,?,?)")
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&epoch)
        .bind(&generation)
        .execute(&mut *tx)
        .await?;
    if history.rows_affected() != 1 {
        return Err(failure(
            "STORAGE",
            "owner",
            "Previous owner was not recorded",
        ));
    }
    sqlx::query("UPDATE engine_flow030_outbox SET owner_epoch=? WHERE system_id=? AND invocation_id=? AND status='pending'")
        .bind(&owner.owner_epoch).bind(&id.system_start_id).bind(&id.flow_invocation_id)
        .execute(&mut *tx).await?;
    // There may be no pending effects. Require all that do exist to have
    // moved before committing the new owner, even if a trigger skipped a write.
    let transfer = sqlx::query(
        "UPDATE engine_flow030_owners SET owner_epoch=?1,generation=?2
         WHERE system_id=?3 AND invocation_id=?4 AND NOT EXISTS (
           SELECT 1 FROM engine_flow030_outbox WHERE system_id=?3 AND invocation_id=?4
             AND status='pending' AND owner_epoch IS NOT ?1)",
    )
    .bind(&owner.owner_epoch)
    .bind(lease.generation())
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .execute(&mut *tx)
    .await?;
    if transfer.rows_affected() != 1 {
        return Err(failure("STORAGE", "owner", "Owner transfer was incomplete"));
    }
    tx.commit().await?;
    host.flow030()
        .supervisors
        .reserve(&id.system_start_id)
        .map_err(|_| unavailable())?;
    lease
        .retain_committed_owner(owner.clone())
        .map_err(|_| unavailable())?;
    host.flow030()
        .controls
        .lock()
        .map_err(|_| unavailable())?
        .insert(
            id.system_start_id.clone(),
            Arc::new(FlowControl030 {
                owner: owner.clone(),
                identity: id.clone(),
                generation: lease.generation().into(),
                admission: admission.clone(),
            }),
        );
    Ok(Some((
        Adoption {
            owner,
            approvals,
            call_route,
        },
        executors,
    )))
}

mod calls;

async fn restartable_effects(
    db: &mut SqliteConnection,
    state: &FlowState030,
    plan: &FlowPlan030,
    epoch: &str,
    now: u64,
) -> Result<Option<BTreeMap<String, String>>> {
    // Replaying older graphless plans intentionally preserves their original
    // Stop rule. Never adopt an idle one that this host cannot retire.
    if plan.entry.is_none() && !state.entered && !plan.can_stop_before_delivery() {
        return Ok(None);
    }
    let id = &state.identity;
    let rows = sqlx::query(
            "SELECT e.effect_id,e.effect_json,e.status,e.owner_epoch,e.settlement_json,
                    h.receipt_json,h.owner_epoch AS handoff_epoch,h.generation,
                    EXISTS(SELECT 1 FROM engine_flow030_calls c
                           WHERE c.system_id=e.system_id AND c.invocation_id=e.invocation_id
                           AND c.start_effect_id=e.effect_id) AS call_reserved
             FROM engine_flow030_outbox e LEFT JOIN engine_flow030_handoffs h USING(system_id,invocation_id,effect_id)
             WHERE e.system_id=? AND e.invocation_id=? AND (e.status='pending' OR EXISTS(
               SELECT 1 FROM json_each(?) a WHERE a.value ->> '$.physical'=1 AND a.value ->> '$.startEffectId'=e.effect_id))",
        )
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(serde_json::to_string(&state.activations)?)
        .fetch_all(&mut *db).await?;
    let mut approvals = BTreeMap::new();
    let mut recipients = BTreeMap::new();
    let mut steers = Vec::new();
    let mut outstanding = state.activations.iter().filter(|a| a.physical).count();
    for row in rows {
        let effect_id: &str = row.try_get("effect_id")?;
        let status: &str = row.try_get("status")?;
        let effect_epoch: &str = row.try_get("owner_epoch")?;
        let handoff: Option<&str> = row.try_get("receipt_json")?;
        let effect: FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
        if effect.id != effect_id || effect.identity != *id {
            return Err(refused());
        }
        if status == "pending" && row.try_get::<Option<&str>, _>("settlement_json")?.is_some() {
            return Ok(None);
        }
        if matches!(effect.kind, FlowEffectKind030::Steer { .. }) {
            if status != "pending"
                || effect_epoch != epoch
                || handoff.is_some()
                || row.try_get::<bool, _>("call_reserved")?
                || plan.versions.contract != argentic_core::AGSDL_070
            {
                return Ok(None);
            }
            // Row order is not authority. Match the exact recipient after
            // all of its native Start and non-admission proofs have passed.
            steers.push(effect);
            continue;
        }
        let FlowEffectKind030::Start {
            work,
            step,
            agent,
            occurrence,
            sender,
            message_json,
            item_json,
            input_json,
        } = &effect.kind
        else {
            if let FlowEffectKind030::PrepareRoute {
                reference,
                producer,
            } = &effect.kind
            {
                if status == "pending"
                    && effect_epoch == epoch
                    && handoff.is_none()
                    && plan.versions.contract == argentic_core::AGSDL_070
                    && state.preparations.iter().any(|entry| {
                        entry.reference == *reference
                            && entry.producer == *producer
                            && entry.status == "pending"
                    })
                    && !row.try_get::<bool, _>("call_reserved")?
                    && super::wait::unclaimed_continuation(db, reference, producer)
                        .await
                        .map_err(super::store_error)?
                {
                    continue;
                }
            }
            if status == "pending"
                && effect_epoch == epoch
                && handoff.is_none()
                && matches!(
                    effect.kind,
                    FlowEffectKind030::Failure { .. }
                        | FlowEffectKind030::Return { .. }
                        | FlowEffectKind030::RunEnded { .. }
                )
            {
                continue;
            }
            return Ok(None);
        };
        let Some(activation) = state.activations.iter().find(|a| {
            a.id == work.activation_id && a.start_effect_id.as_deref() == Some(effect_id)
        }) else {
            return Ok(None);
        };
        if !activation.physical
            || activation.phase != "running"
            || activation.stop_effect_id.is_some()
            || activation.step != *step
            || activation.agent != *agent
            || activation.result.is_some()
            || activation.occurrence != *occurrence
            || activation.producer != *sender
            || activation.message_json != *message_json
            || activation.item_json != *item_json
            || activation.input_json != *input_json
            || activation.instance_id != work.agent_instance_id
            || work.start_effect_id != effect_id
        {
            return Ok(None);
        }
        outstanding -= 1;
        // Call reservation precedes the outbox claim and binds the attempt to
        // its original owner. Pending alone cannot attest an unused Start.
        if status == "pending"
            && effect_epoch == epoch
            && handoff.is_none()
            && !row.try_get::<bool, _>("call_reserved")?
        {
            if let Some(occurrence) = occurrence {
                if plan.versions.contract != argentic_core::AGSDL_070
                    || !prepared_recipient(db, state, activation, occurrence).await?
                {
                    return Ok(None);
                }
            }
            // The initial Start has no upstream preparation. Its lack of
            // any admission or handoff evidence is equally important.
            if plan.versions.contract == argentic_core::AGSDL_070 {
                let admitted: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM engine_flow030_work_admissions
                     WHERE system_id=?1 AND invocation_id=?2 AND (start_effect_id=?3 OR activation_id=?4))
                     OR EXISTS(SELECT 1 FROM engine_flow030_clock_works
                     WHERE system_id=?1 AND invocation_id=?2 AND (start_effect_id=?3 OR activation_id=?4))
                     OR EXISTS(SELECT 1 FROM engine_flow030_handoff_clock
                     WHERE system_id=?1 AND invocation_id=?2 AND start_effect_id=?3)
                     OR EXISTS(SELECT 1 FROM engine_flow030_no_admissions
                     WHERE system_id=?1 AND invocation_id=?2 AND start_effect_id=?3)",
                )
                .bind(&id.system_start_id)
                .bind(&id.flow_invocation_id)
                .bind(effect_id)
                .bind(&work.activation_id)
                .fetch_one(&mut *db)
                .await?;
                if admitted {
                    return Ok(None);
                }
                if occurrence.is_some() && agent.is_some() {
                    recipients.insert(effect_id.to_owned(), activation);
                }
            }
            continue;
        }
        // The reducer tracks approval waiters as physical for Stop. The native
        // approval executor registers only a cancellable, IO-free future.
        let Some(declaration) = plan
            .steps
            .iter()
            .find(|entry| Some(&entry.address) == step.as_ref() && entry.r#type == "approval")
        else {
            return Ok(None);
        };
        if status != "settled"
            || agent.is_some()
            || work.agent_instance_id.is_some()
            || row.try_get::<bool, _>("call_reserved")?
        {
            return Ok(None);
        }
        let (Some(handoff), Some(generation)) =
            (handoff, row.try_get::<Option<&str>, _>("generation")?)
        else {
            return Ok(None);
        };
        let recorded: Value = serde_json::from_str(handoff)?;
        let mut expected = json!({
            "kind":"nativeOwnedHandoff030", "identity":id, "effectId":effect_id,
            "ownerEpoch":effect_epoch, "generation":generation,
            "requestId":format!("flow030:{}:{effect_id}", id.system_start_id),
        });
        let mut may_publish = false;
        if plan.versions.contract == argentic_core::AGSDL_070 {
            let origin: Option<(String, String)> = sqlx::query_as(
                "SELECT h.started_ms,c.observed_ms FROM engine_flow030_handoff_clock h
                 JOIN engine_flow030_clock c USING(system_id,invocation_id)
                 WHERE h.system_id=? AND h.invocation_id=? AND h.start_effect_id=?
                   AND h.owner_epoch=? AND h.generation=?",
            )
            .bind(&id.system_start_id)
            .bind(&id.flow_invocation_id)
            .bind(effect_id)
            .bind(effect_epoch)
            .bind(generation)
            .fetch_optional(&mut *db)
            .await?;
            let Some((started, observed)) = origin else {
                return Ok(None);
            };
            if recorded.get("approvalStartedAtMs").is_some() {
                expected["approvalStartedAtMs"] = json!(started);
                may_publish = true;
            } else {
                // Older 0.7 receipts predate the timestamp. If no admission
                // already corroborates it, refuse a handoff that predates
                // the last committed observation of this run's clock.
                may_publish = started
                    .parse::<u64>()
                    .ok()
                    .zip(observed.parse::<u64>().ok())
                    .is_some_and(|(start, prior)| start >= prior);
            }
        }
        if row.try_get::<Option<&str>, _>("settlement_json")? != Some(handoff)
            || row.try_get::<Option<&str>, _>("handoff_epoch")? != Some(effect_epoch)
            || recorded != expected
        {
            return Ok(None);
        }
        let request_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM engine_flow030_human_requests r
             JOIN engine_flow030_clock_works w USING(system_id,invocation_id)
             JOIN engine_flow030_handoff_clock h USING(system_id,invocation_id,start_effect_id)
             WHERE r.system_id=? AND r.invocation_id=? AND r.work_ids_json=? AND r.kind='approval'
               AND r.delivery='pending' AND w.kind='approval' AND w.activation_id=? AND w.start_effect_id=?
               AND w.retired=0 AND w.owner_epoch=? AND w.generation=?
               AND h.owner_epoch=w.owner_epoch AND h.generation=w.generation
               AND w.admitted_ms=h.started_ms AND r.opened_ms=h.started_ms",
        )
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(json!([work.activation_id]).to_string())
        .bind(&work.activation_id).bind(effect_id).bind(effect_epoch).bind(generation)
        .fetch_one(&mut *db).await?;
        if request_count != 1 {
            // The native approval task is inert. A crash can land after
            // handoff but before the clock transaction publishes the request.
            // Keep the original deadline and commit the missing reservation
            // atomically with adoption. Never reissue the Start.
            if request_count != 0
                || !may_publish
                || !crate::engine::human::HumanBroker030::reserve_recovered_approval_tx(
                    db,
                    &effect,
                    declaration,
                    (effect_epoch, generation),
                    now,
                )
                .await?
            {
                return Ok(None);
            }
        }
        approvals.insert(work.activation_id.clone(), effect_id.to_owned());
    }
    for steer in steers {
        if !unsent_steer(db, state, &recipients, &steer).await? {
            return Ok(None);
        }
    }
    Ok((outstanding == 0).then_some(approvals))
}

/// The old owner may have prepared a whole batch while some members are
/// still waiting for capacity. Bind each to the exact consumed preparation.
async fn prepared_recipient(
    db: &mut SqliteConnection,
    state: &FlowState030,
    activation: &Activation030,
    occurrence: &DeliveryOccurrence030,
) -> Result<bool> {
    let Some(prepare_id) = state
        .preparation_receipts
        .get(&occurrence.native_receipt_id)
    else {
        return Ok(false);
    };
    let Some(preparation) = state.preparations.iter().find(|p| {
        p.reference.prepare_id == *prepare_id
            && p.status == "consumed"
            && Some(&p.producer) == activation.producer.as_ref()
    }) else {
        return Ok(false);
    };
    Ok(activation.occurrence.as_ref() == Some(occurrence)
        && super::route_preparation::retained_occurrence(
            db,
            &preparation.reference,
            &preparation.producer,
            occurrence,
        )
        .await
        .map_err(super::store_error)?)
}

/// A queue normally follows a current, never-admitted Start. Pause can
/// instead leave it behind the last completed, checkpointed agent while
/// routing that result is deferred. Journal replay binds the queue order.
/// No Start, steer or previous admission may belong to a queued activation.
pub(crate) async fn prepared_queue(
    db: &mut SqliteConnection,
    state: &FlowState030,
    session: &InstanceState030,
    deferred_result: Option<&str>,
) -> Result<bool> {
    let Some(head) = state
        .activations
        .iter()
        .find(|a| match session.current.as_deref() {
            Some(current) => a.id == current,
            None => {
                state.paused
                    && deferred_result == Some(a.id.as_str())
                    && a.phase == "deferred"
                    && !a.physical
                    && a.stop_effect_id.is_none()
                    && matches!(
                        a.result,
                        Some(crate::persistence::flow030::WorkResultRecord030::Completed { .. })
                    )
            }
        })
    else {
        return Ok(false);
    };
    if head.instance_id.as_ref() != Some(&session.id)
        || head.agent.as_ref() != Some(&session.agent)
        || head.selector.as_ref() != Some(&session.selector)
    {
        return Ok(false);
    }
    for id in &session.queue {
        let Some(a) = state.activations.iter().find(|a| &a.id == id) else {
            return Ok(false);
        };
        let Some(occurrence) = a.occurrence.as_ref() else {
            return Ok(false);
        };
        if a.phase != "queued"
            || a.delivery != "queue"
            || a.physical
            || a.start_effect_id.is_some()
            || a.stop_effect_id.is_some()
            || a.result.is_some()
            || a.instance_id != head.instance_id
            || a.agent != head.agent
            || a.selector != head.selector
            || !prepared_recipient(db, state, a, occurrence).await?
        {
            return Ok(false);
        }
    }
    let used: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM engine_flow030_work_admissions
            WHERE system_id=?1 AND invocation_id=?2 AND activation_id IN (SELECT value FROM json_each(?3)))
          OR EXISTS(SELECT 1 FROM engine_flow030_outbox WHERE system_id=?1 AND invocation_id=?2
            AND (effect_json ->> '$.kind.work.activationId' IN (SELECT value FROM json_each(?3))
              OR effect_json ->> '$.kind.deliveryActivationId' IN (SELECT value FROM json_each(?3))))",
    )
    .bind(&state.identity.system_start_id)
    .bind(&state.identity.flow_invocation_id)
    .bind(serde_json::to_string(&session.queue)?)
    .fetch_one(&mut *db)
    .await?;
    Ok(!used)
}

/// A steer can stay queued across restart only when the recipient itself
/// passed all pending Start checks. Ownership replay also verifies the exact
/// effect bytes, work journal, absence of settlements and delivery records.
/// Pause and operator holds still apply at dispatch under the new owner.
async fn unsent_steer(
    db: &mut SqliteConnection,
    state: &FlowState030,
    recipients: &BTreeMap<String, &Activation030>,
    effect: &FlowEffect030,
) -> Result<bool> {
    let FlowEffectKind030::Steer {
        work,
        delivery_activation_id,
        message_json,
        occurrence: Some(occurrence),
        sender,
    } = &effect.kind
    else {
        return Ok(false);
    };
    let Some(recipient) = recipients.get(&work.start_effect_id) else {
        return Ok(false);
    };
    let Some(delivery) = state
        .activations
        .iter()
        .find(|a| a.id == *delivery_activation_id)
    else {
        return Ok(false);
    };
    if recipient.id != work.activation_id
        || recipient.instance_id != work.agent_instance_id
        || !crate::persistence::flow030::accepts_steer030(state, work)
        || !state.instances.iter().any(|session| {
            Some(&session.id) == work.agent_instance_id.as_ref()
                && Some(&session.agent) == recipient.agent.as_ref()
                && session.current.as_ref() == Some(&work.activation_id)
                && !session.discarded
        })
        || !state.steer_deliveries.iter().any(|record| {
            record.effect_id == effect.id
                && record.work == *work
                && record.delivery_activation_id == *delivery_activation_id
                && record.status == "pending"
                && record.resolved_event_id.is_none()
                && record.reason.is_none()
        })
        || delivery.phase != "steering"
        || delivery.delivery != "steer"
        || delivery.selector != recipient.selector
        || delivery.physical
        || delivery.start_effect_id.is_some()
        || delivery.stop_effect_id.is_some()
        || delivery.result.is_some()
        || delivery.instance_id != recipient.instance_id
        || delivery.agent != recipient.agent
        || delivery.producer != *sender
        || delivery.message_json.as_deref().unwrap_or("{}") != message_json
        || !prepared_recipient(db, state, delivery, occurrence).await?
    {
        return Ok(false);
    }
    let evidence: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM engine_flow030_events
          WHERE system_id=?1 AND invocation_id=?2 AND
            (event_json ->> '$.kind.SteerConsumed.effect_id'=?3 OR event_json ->> '$.kind.SteerFailed.effect_id'=?3))
          OR EXISTS(SELECT 1 FROM engine_flow030_work_admissions
            WHERE system_id=?1 AND invocation_id=?2 AND (activation_id=?4 OR start_effect_id=?3))",
    )
    .bind(&state.identity.system_start_id)
    .bind(&state.identity.flow_invocation_id)
    .bind(&effect.id)
    .bind(delivery_activation_id)
    .fetch_one(&mut *db)
    .await?;
    Ok(!evidence)
}
