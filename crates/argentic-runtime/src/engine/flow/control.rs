//! Cleanup authority retained from Start and used after ordinary ownership is revoked.

use super::stop::settle_stopped_timeout_tx;
use super::{
    refused, store_error, unavailable, uncertain, work_terminal_event_id030, ClaimedStopWork030,
    FlowControl030, FlowHost030, NoAdmissionReceipt030,
};
use crate::engine::runtime::dispatch::JoinedOwnedAgent030;
use crate::persistence::{
    self as repository,
    flow030::{
        Failure030, FlowEffect030, FlowEffectKind030, FlowEvent030, FlowEventKind030,
        FlowIdentity030, FlowState030, PhysicalEvidence030, WorkRef030,
    },
    flow_store030::{self, Apply030, Authority030, CheckFuture, StoreError030},
    Result,
};
use serde_json::{json, Value};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};

impl FlowControl030 {
    pub(crate) fn identity(&self) -> &FlowIdentity030 {
        &self.identity
    }

    /// Settle only an already-stopping work item whose joined owner previously
    /// produced a durable terminal diagnostic. No witness is reconstructed.
    pub(crate) async fn settle_joined_diagnostic(
        &self,
        runtime: &FlowHost030,
        pool: &SqlitePool,
        joined: &JoinedOwnedAgent030,
        claim: Option<&ClaimedStopWork030>,
        clock: Option<&crate::engine::human::HumanBroker030>,
    ) -> Result<Apply030> {
        let attempt = joined.attempt();
        if attempt.identity() != &self.identity
            || attempt.owner() != &self.owner
            || attempt.generation() != self.generation
            || joined.request_id()
                != format!(
                    "flow030:{}:{}",
                    self.identity.system_start_id,
                    attempt.start_effect_id()
                )
            || !runtime
                .controls
                .lock()
                .map_err(|_| unavailable())?
                .get(&self.identity.system_start_id)
                .is_some_and(|c| std::ptr::eq(c.as_ref(), self))
        {
            return Err(refused());
        }
        let _admission = self.admission.clone().lock_owned().await;
        let mut db = pool.acquire().await?;
        sqlx::query("PRAGMA synchronous=FULL")
            .execute(&mut *db)
            .await?;
        let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
        let state = flow_store030::read_state_tx(&mut tx, self, &self.identity)
            .await
            .map_err(store_error)?;
        // A revoked generation may record cleanup after the global Stop has
        // fenced routing. Before that Stop, a group claim must not release a
        // fresh continuation through the cleanup-only control authority.
        if claim.is_some() && !state.stopping {
            let live: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM engine_flow030_owners WHERE system_id=? AND invocation_id=? AND owner_epoch=? AND generation=? AND status='live')")
                .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id)
                .bind(&self.owner.owner_epoch).bind(&self.generation).fetch_one(&mut *tx).await?;
            if !live {
                return Err(refused());
            }
        }
        let activation = state
            .activations
            .iter()
            .find(|a| a.id == attempt.work().activation_id)
            .ok_or_else(refused)?;
        if activation.step != attempt.work().step
            || activation.instance_id != attempt.work().agent_instance_id
            || activation.start_effect_id.as_deref() != Some(attempt.start_effect_id())
        {
            return Err(refused());
        }
        let stop_effect_id = activation.stop_effect_id.as_ref().ok_or_else(refused)?;
        let work = WorkRef030 {
            activation_id: attempt.work().activation_id.clone(),
            start_effect_id: attempt.start_effect_id().to_owned(),
            agent_instance_id: attempt.work().agent_instance_id.clone(),
        };
        let handoff: String = sqlx::query_scalar("SELECT receipt_json FROM engine_flow030_handoffs WHERE system_id=? AND invocation_id=? AND effect_id=? AND owner_epoch=? AND generation=?")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(attempt.start_effect_id()).bind(&self.owner.owner_epoch).bind(&self.generation)
            .fetch_optional(&mut *tx).await?.ok_or_else(refused)?;
        let handoff: Value = serde_json::from_str(&handoff)?;
        if handoff.get("kind").and_then(Value::as_str) != Some("nativeOwnedHandoff030")
            || handoff.get("identity") != Some(&serde_json::to_value(&self.identity)?)
            || handoff.get("effectId").and_then(Value::as_str) != Some(attempt.start_effect_id())
            || handoff.get("ownerEpoch").and_then(Value::as_str)
                != Some(self.owner.owner_epoch.as_str())
            || handoff.get("generation").and_then(Value::as_str) != Some(self.generation.as_str())
            || handoff.get("requestId").and_then(Value::as_str) != Some(joined.request_id())
            || handoff.get("workAttempt") != Some(&serde_json::to_value(attempt)?)
        {
            return Err(refused());
        }
        let protocol_id = format!("physical:{}", attempt.provider_attempt_id());
        if let Some(claim) = claim {
            if !std::ptr::eq(claim.control.as_ref(), self)
                || claim.owner != self.owner
                || claim.generation != self.generation
                || claim.effect.identity != self.identity
                || claim.effect.id != *stop_effect_id
                || !matches!(&claim.effect.kind, FlowEffectKind030::StopWork { work: w, include_descendants: true } if w == &work)
            {
                return Err(refused());
            }
        } else {
            if !state.stopping {
                return Err(refused());
            }
            let terminal_id = work_terminal_event_id030(&self.identity, &protocol_id)?;
            let terminal = sqlx::query("SELECT event_json,diagnostic_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND event_id=? AND receipt_json IS NULL AND diagnostic_json IS NOT NULL")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&terminal_id).fetch_optional(&mut *tx).await?.ok_or_else(refused)?;
            let terminal_event: Value = serde_json::from_str(terminal.try_get("event_json")?)?;
            if terminal_event.get("identity") != Some(&serde_json::to_value(&self.identity)?)
                || terminal_event.get("eventId").and_then(Value::as_str)
                    != Some(terminal_id.as_str())
                || terminal_event.pointer("/kind/WorkResult/work")
                    != Some(&serde_json::to_value(&work)?)
                || terminal_event
                    .pointer("/kind/WorkResult/physical/native_receipt_id")
                    .and_then(Value::as_str)
                    != Some(protocol_id.as_str())
                || terminal_event
                    .pointer("/kind/WorkResult/physical/descendants_joined")
                    .and_then(Value::as_bool)
                    != Some(true)
            {
                return Err(refused());
            }
            let work_event = sqlx::query("SELECT ticket_json,decision_json FROM engine_flow030_work_events WHERE system_id=? AND invocation_id=? AND activation_id=? AND event_id=? AND decision_json IS NOT NULL")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&work.activation_id).bind(&protocol_id).fetch_optional(&mut *tx).await?.ok_or_else(refused)?;
            let ticket: Value = serde_json::from_str(work_event.try_get("ticket_json")?)?;
            let decision: Value =
                serde_json::from_str(work_event.try_get::<&str, _>("decision_json")?)?;
            let input: repository::work_dto030::ProtocolEvent030 =
                serde_json::from_value(ticket.get("input").cloned().ok_or_else(refused)?)?;
            let authorization = sqlx::query("SELECT input_json,provider_attempt_id,native_call_id FROM engine_flow030_work_authorizations WHERE system_id=? AND invocation_id=? AND activation_id=? AND event_id=?")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&work.activation_id).bind(&protocol_id).fetch_optional(&mut *tx).await?.ok_or_else(refused)?;
            let authorized: repository::work_dto030::ProtocolEvent030 =
                serde_json::from_str(authorization.try_get("input_json")?)?;
            let physical_event: Value = serde_json::from_str(&input.event_json)?;
            if input != authorized
                || !input.control
                || input.native_call.is_some()
                || authorization
                    .try_get::<Option<&str>, _>("provider_attempt_id")?
                    .is_some()
                || authorization
                    .try_get::<Option<&str>, _>("native_call_id")?
                    .is_some()
                || physical_event.get("eventId").and_then(Value::as_str)
                    != Some(protocol_id.as_str())
                || physical_event
                    .pointer("/event/kind")
                    .and_then(Value::as_str)
                    != Some("physicalEnded")
                || physical_event
                    .pointer("/event/providerEnded")
                    .and_then(Value::as_bool)
                    != Some(true)
                || physical_event
                    .pointer("/event/effectsEnded")
                    .and_then(Value::as_bool)
                    != Some(true)
            {
                return Err(refused());
            }
            let context: repository::dto::EngineContext = serde_json::from_value(
                ticket
                    .pointer("/input/context")
                    .cloned()
                    .ok_or_else(refused)?,
            )?;
            let receipt_raw = decision
                .get("receiptJson")
                .and_then(Value::as_str)
                .ok_or_else(refused)?;
            let receipt: Value = argentic_core::durable_json::value(receipt_raw)?;
            if context.owner != self.owner
                || context.work != *attempt.work()
                || ticket.get("identity") != Some(&serde_json::to_value(&self.identity)?)
                || ticket.get("generation").and_then(Value::as_str)
                    != Some(self.generation.as_str())
                || ticket.pointer("/input/eventId").and_then(Value::as_str)
                    != Some(protocol_id.as_str())
                || physical_event.get("owner") != receipt.get("owner")
                || receipt.pointer("/decision/kind").and_then(Value::as_str) != Some("finished")
            {
                return Err(refused());
            }
            crate::engine::work::reserved_check030(&context, receipt_raw)?;
            let finished = receipt.get("decision").ok_or_else(refused)?;
            let expected_result = match finished.get("outcome").and_then(Value::as_str) {
                Some("success") => {
                    let output = finished.get("output").ok_or_else(refused)?;
                    let output_json = crate::engine::route::verifier::accepted_output_json(output)
                        .map_err(store_error)?;
                    let route_key = match output.get("choice") {
                        None | Some(Value::Null) => None,
                        Some(Value::String(choice)) => Some(choice.clone()),
                        _ => return Err(refused()),
                    };
                    repository::flow030::WorkResult030::Completed {
                        output_json,
                        route_key,
                    }
                }
                Some("failure") => {
                    let code = finished
                        .get("code")
                        .and_then(Value::as_str)
                        .filter(|code| {
                            matches!(
                                *code,
                                "OUTPUT_INVALID"
                                    | "CHECK_FAILED"
                                    | "PLAN_REJECTED"
                                    | "TIMEOUT"
                                    | "STOPPED"
                                    | "REVOKED"
                                    | "AGENT_FAILED"
                                    | "HARNESS_REFUSED"
                                    | "INTERRUPTED"
                                    | "OUTPUT_LIMIT"
                            )
                        })
                        .ok_or_else(refused)?;
                    repository::flow030::WorkResult030::Failed {
                        error: Failure030::new(code),
                    }
                }
                _ => return Err(refused()),
            };
            if terminal_event.pointer("/kind/WorkResult/result")
                != Some(&serde_json::to_value(expected_result)?)
            {
                return Err(refused());
            }
        }
        let row = sqlx::query("SELECT effect_json,status,settlement_json,owner_epoch FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND effect_id=?")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(stop_effect_id).fetch_optional(&mut *tx).await?.ok_or_else(refused)?;
        let effect: FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
        if effect.id != *stop_effect_id
            || effect.identity != self.identity
            || row.try_get::<&str, _>("owner_epoch")? != self.owner.owner_epoch
            || !matches!(&effect.kind, FlowEffectKind030::StopWork {work: w, include_descendants: true} if w == &work)
        {
            return Err(refused());
        }
        let event_id = work_terminal_event_id030(
            &self.identity,
            &format!("joined-stop:{}", attempt.provider_attempt_id()),
        )?;
        let stored: Option<String> = sqlx::query_scalar("SELECT event_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND event_id=?")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&event_id).fetch_optional(&mut *tx).await?;
        let expected_revision = match &stored {
            Some(raw) => serde_json::from_str::<Value>(raw)?
                .get("expectedRevision")
                .and_then(Value::as_str)
                .ok_or_else(refused)?
                .to_owned(),
            None => state.revision.clone(),
        };
        let event = FlowEvent030 {
            identity: self.identity.clone(),
            event_id,
            expected_revision,
            kind: FlowEventKind030::PhysicalEnded {
                work,
                stop_effect_id: Some(stop_effect_id.clone()),
                evidence: PhysicalEvidence030 {
                    native_receipt_id: protocol_id,
                    descendants_joined: true,
                },
            },
        };
        if runtime
            .event_committing
            .lock()
            .map_err(|_| unavailable())?
            .get(&(
                self.identity.system_start_id.clone(),
                event.event_id.clone(),
            ))
            .is_some_and(|marker| marker.event != event)
        {
            return Err(refused());
        }
        let settlement_kind = if claim.is_some() {
            "nativeJoinedGroupStop030"
        } else {
            "nativeJoinedDiagnosticStop030"
        };
        let mut receipt = json!({"kind":settlement_kind, "eventId":event.event_id, "startEffectId":attempt.start_effect_id(),"stopEffectId":stop_effect_id,"requestId":joined.request_id(),"ownerEpoch":self.owner.owner_epoch,"generation":self.generation,"workAttempt":attempt});
        // Stop fences the agent mailbox before the check can report its exit.
        // The sealed parent join covers the owned check too. Record only its
        // physical end, never an exit code or a new controller decision.
        if claim.is_some() {
            if stored.is_some() {
                let old: Value = serde_json::from_str(row.try_get("settlement_json")?)?;
                if let Some(id) = old.get("joinedCheckId") {
                    let ended: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM engine_flow030_work_checks WHERE system_id=? AND invocation_id=? AND activation_id=? AND check_id=? AND status='ended')")
                        .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id)
                        .bind(&activation.id).bind(id.as_str().ok_or_else(refused)?)
                        .fetch_one(&mut *tx).await?;
                    if !ended {
                        return Err(refused());
                    }
                    receipt["joinedCheckId"] = id.clone();
                }
            } else {
                let ids: Vec<String> = sqlx::query_scalar("UPDATE engine_flow030_work_checks SET status='ended' WHERE system_id=? AND invocation_id=? AND activation_id=? AND status='uncertain' RETURNING check_id")
                    .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id)
                    .bind(&activation.id).fetch_all(&mut *tx).await?;
                match ids.as_slice() {
                    [] => {}
                    [id] => receipt["joinedCheckId"] = json!(id),
                    _ => return Err(refused()),
                }
            }
        }
        let settlement = serde_json::to_string(&receipt)?;
        if stored.is_some() {
            if row.try_get::<&str, _>("status")? != "settled"
                || row.try_get::<Option<&str>, _>("settlement_json")? != Some(settlement.as_str())
            {
                return Err(refused());
            }
            let result = flow_store030::apply_tx(&mut tx, self, &event)
                .await
                .map_err(store_error)?;
            if !matches!(result, Apply030::Replayed(_)) {
                return Err(refused());
            }
            tx.commit().await?;
            runtime.acknowledge_event_commit(&event);
            runtime.forget_diagnostic_join(joined);
            return Ok(result);
        }
        #[cfg(test)]
        runtime.operator_test_yield("stopWork.commit").await;
        let expected_status = if claim.is_some() {
            "uncertain"
        } else {
            "pending"
        };
        if !activation.physical || row.try_get::<&str, _>("status")? != expected_status {
            return Err(uncertain());
        }
        let result = flow_store030::apply_tx(&mut tx, self, &event)
            .await
            .map_err(store_error)?;
        if !matches!(result, Apply030::Applied(_)) {
            return Err(refused());
        }
        let changed = sqlx::query("UPDATE engine_flow030_outbox SET status='settled',settlement_json=? WHERE system_id=? AND invocation_id=? AND effect_id=? AND owner_epoch=? AND status=?")
            .bind(&settlement).bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(stop_effect_id).bind(&self.owner.owner_epoch).bind(expected_status).execute(&mut *tx).await?.rows_affected();
        if changed != 1 {
            return Err(refused());
        }
        if state.stopping {
            settle_stopped_timeout_tx(&mut tx, &self.identity, &attempt.work().activation_id)
                .await?;
        } else {
            // A deadline committed before this branch Stop won. The physical
            // end now settles that control; the work keeps no TIMEOUT result.
            sqlx::query("UPDATE engine_flow030_clock_controls SET joined=1 WHERE system_id=? AND invocation_id=? AND activation_id=? AND joined=0")
                .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id)
                .bind(&attempt.work().activation_id).execute(&mut *tx).await?;
        }
        if let Some(clock) = clock.filter(|_| !state.stopping) {
            // The run continues past this branch Stop. Retire the work clock in
            // the same commit so a later deadline cannot time out joined work.
            clock
                .reserve_stopped_retirement_tx(&mut tx, &attempt.work().activation_id, "agent")
                .await?;
        }
        runtime.begin_event_commit(&event)?;
        tx.commit().await.map_err(|_| uncertain())?;
        #[cfg(test)]
        runtime.operator_test_yield("stopWork.ack").await;
        runtime.acknowledge_event_commit(&event);
        runtime.forget_diagnostic_join(joined);
        Ok(result)
    }

    /// Prove that this exact Start never crossed the owned executor's release
    /// boundary. None means unproven: an ordinary supervisor proof is required.
    /// A persisted handoff always excludes this path, even if it was unreleased.
    pub(crate) async fn settle_unadmitted(
        &self,
        runtime: &FlowHost030,
        pool: &SqlitePool,
        work: &WorkRef030,
    ) -> Result<Option<Apply030>> {
        let _admission = self.admission.clone().lock_owned().await;
        self.settle_unadmitted_locked(runtime, pool, work).await
    }

    /// The caller holds this run's admission lock through settlement.
    pub(super) async fn settle_unadmitted_locked(
        &self,
        runtime: &FlowHost030,
        pool: &SqlitePool,
        work: &WorkRef030,
    ) -> Result<Option<Apply030>> {
        if !runtime
            .controls
            .lock()
            .map_err(|_| unavailable())?
            .get(&self.identity.system_start_id)
            .is_some_and(|control| std::ptr::eq(control.as_ref(), self))
        {
            return Err(refused());
        }
        let mut db = pool.acquire().await?;
        sqlx::query("PRAGMA synchronous=FULL")
            .execute(&mut *db)
            .await?;
        let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
        let state = flow_store030::read_state_tx(&mut tx, self, &self.identity)
            .await
            .map_err(store_error)?;
        let activation = state
            .activations
            .iter()
            .find(|a| a.id == work.activation_id)
            .ok_or_else(refused)?;
        if activation.start_effect_id.as_deref() != Some(work.start_effect_id.as_str())
            || activation.instance_id != work.agent_instance_id
        {
            return Err(refused());
        }
        // Group Stop can release a continuation. Only the live owner may
        // settle it; cleanup after revocation requires a whole-run Stop.
        if !state.stopping {
            let live: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM engine_flow030_owners WHERE system_id=? AND invocation_id=? AND owner_epoch=? AND generation=? AND status='live')")
                .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id)
                .bind(&self.owner.owner_epoch).bind(&self.generation).fetch_one(&mut *tx).await?;
            if !live {
                return Err(refused());
            }
        }
        let row = sqlx::query("SELECT effect_json,status,owner_epoch FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND effect_id=?")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&work.start_effect_id).fetch_one(&mut *tx).await?;
        let effect: FlowEffect030 = serde_json::from_str(row.try_get::<&str, _>("effect_json")?)?;
        if effect.identity != self.identity
            || effect.id != work.start_effect_id
            || !matches!(&effect.kind, FlowEffectKind030::Start { work: started, .. } if started == work)
        {
            return Err(refused());
        }
        let epoch: &str = row.try_get("owner_epoch")?;
        let handoff: Option<(String, String)> = sqlx::query_as(
            "SELECT owner_epoch,generation FROM engine_flow030_handoffs WHERE system_id=? AND invocation_id=? AND effect_id=?",
        )
        .bind(&self.identity.system_start_id)
        .bind(&self.identity.flow_invocation_id)
        .bind(&work.start_effect_id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((handoff_epoch, generation)) = handoff {
            // An adopted approval already crossed its original Start handoff.
            // Its restored waiter must be joined by the supervisor.
            if handoff_epoch == epoch
                && ((epoch == self.owner.owner_epoch && generation == self.generation)
                    || (row.try_get::<&str, _>("status")? == "settled"
                        && super::recovery::previous_owner(
                            &mut tx,
                            &self.identity,
                            epoch,
                            Some(&generation),
                        )
                        .await?))
            {
                return Ok(None);
            }
            return Err(refused());
        }
        if epoch != self.owner.owner_epoch {
            return Err(refused());
        }
        let stored = sqlx::query("SELECT owner_epoch,generation,proof_json FROM engine_flow030_no_admissions WHERE system_id=? AND invocation_id=? AND start_effect_id=?")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&work.start_effect_id).fetch_optional(&mut *tx).await?;
        let event_id = format!("no-admission:{}", work.start_effect_id);
        let proof;
        let expected_revision;
        if let Some(stored) = stored {
            proof = serde_json::from_str::<NoAdmissionReceipt030>(stored.try_get("proof_json")?)?;
            if stored.try_get::<String, _>("owner_epoch")? != self.owner.owner_epoch
                || stored.try_get::<String, _>("generation")? != self.generation
                || proof.identity != self.identity
                || proof.work != *work
                || proof.owner_epoch != self.owner.owner_epoch
                || proof.generation != self.generation
                || proof.native_receipt_id.is_empty()
                || !matches!(proof.reason.as_str(), "unclaimed" | "unreleasedNativeClaim")
            {
                return Err(refused());
            }
            let original = flow_store030::event_record_tx(&mut tx, &state, &event_id)
                .await
                .map_err(store_error)?
                .ok_or_else(refused)?;
            expected_revision = serde_json::from_str::<Value>(&original.event_json)?
                .get("expectedRevision")
                .and_then(Value::as_str)
                .ok_or_else(refused)?
                .to_owned();
        } else {
            if !activation.physical || activation.stop_effect_id.is_none() {
                return Ok(None);
            }
            let status: &str = row.try_get("status")?;
            let reason = match status {
                "pending" => "unclaimed",
                "uncertain" => {
                    let retained = runtime.unadmitted.lock().map_err(|_| unavailable())?;
                    if !retained
                        .get(&(
                            self.identity.system_start_id.clone(),
                            work.start_effect_id.clone(),
                        ))
                        .is_some_and(|p| {
                            p.owner == self.owner
                                && p.generation == self.generation
                                && p.effect == effect
                        })
                    {
                        return Ok(None);
                    }
                    "unreleasedNativeClaim"
                }
                _ => return Ok(None),
            };
            proof = NoAdmissionReceipt030 {
                identity: self.identity.clone(),
                work: work.clone(),
                owner_epoch: self.owner.owner_epoch.clone(),
                generation: self.generation.clone(),
                native_receipt_id: format!("no-admission:{}", uuid::Uuid::new_v4()),
                reason: reason.into(),
            };
            let raw = serde_json::to_string(&proof)?;
            sqlx::query("INSERT INTO engine_flow030_no_admissions(system_id,invocation_id,start_effect_id,owner_epoch,generation,proof_json) VALUES(?,?,?,?,?,?)")
                .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&work.start_effect_id).bind(&self.owner.owner_epoch).bind(&self.generation).bind(&raw).execute(&mut *tx).await?;
            let changed = sqlx::query("UPDATE engine_flow030_outbox SET status='settled',settlement_json=? WHERE system_id=? AND invocation_id=? AND effect_id=? AND status=? AND owner_epoch=?")
                .bind(&raw).bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&work.start_effect_id).bind(status).bind(&self.owner.owner_epoch).execute(&mut *tx).await?.rows_affected();
            if changed != 1 {
                return Err(refused());
            }
            expected_revision = state.revision;
        }
        let event = FlowEvent030 {
            identity: self.identity.clone(),
            event_id,
            expected_revision,
            kind: FlowEventKind030::PhysicalEnded {
                work: work.clone(),
                stop_effect_id: activation.stop_effect_id.clone(),
                evidence: PhysicalEvidence030 {
                    native_receipt_id: proof.native_receipt_id,
                    descendants_joined: true,
                },
            },
        };
        let result = flow_store030::apply_tx(&mut tx, self, &event)
            .await
            .map_err(store_error)?;
        if matches!(result, Apply030::Diagnostic(_)) {
            return Err(refused());
        }
        tx.commit().await.map_err(|_| uncertain())?;
        // Keep the positive witness through cancellation or unknown COMMIT.
        if let Ok(mut retained) = runtime.unadmitted.lock() {
            retained.remove(&(
                self.identity.system_start_id.clone(),
                work.start_effect_id.clone(),
            ));
        }
        Ok(Some(result))
    }

    /// Cleanup is allowed after live=false; re-admission is not. The caller
    /// constructs physical evidence from the native supervisor, never model IPC.
    pub(crate) async fn apply(&self, pool: &SqlitePool, event: &FlowEvent030) -> Result<Apply030> {
        if event.identity != self.identity
            || !matches!(
                &event.kind,
                FlowEventKind030::Stop | FlowEventKind030::PhysicalEnded { .. }
            )
        {
            return Err(refused());
        }
        let _admission = self.admission.clone().lock_owned().await;
        let mut db = pool.acquire().await?;
        sqlx::query("PRAGMA synchronous=FULL")
            .execute(&mut *db)
            .await?;
        let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
        let result = flow_store030::apply_tx(&mut tx, self, event)
            .await
            .map_err(store_error)?;
        tx.commit().await.map_err(|_| uncertain())?;
        Ok(result)
    }

    #[cfg(test)]
    pub(crate) async fn read(&self, pool: &SqlitePool) -> Result<flow_store030::FlowView030> {
        let mut db = pool.acquire().await?;
        let mut tx = db.begin().await?;
        let view = flow_store030::read_tx(&mut tx, self, &self.identity)
            .await
            .map_err(store_error)?;
        tx.commit().await?;
        Ok(view)
    }

    pub(crate) async fn read_stop_candidates(
        &self,
        pool: &SqlitePool,
        tasks: &crate::tasks::StreamTasks,
    ) -> Result<Vec<FlowEffect030>> {
        let mut tx = pool.begin().await?;
        self.owner(&mut tx, &self.identity)
            .await
            .map_err(store_error)?;
        // Pin the SQL snapshot before inspecting the registry. A native handoff
        // installs its task before settling the effect. A handoff concurrent
        // with this read is therefore seen either as uncertain in SQL or as a
        // registered task that may still need a join.
        let unjoined = tasks
            .unjoined_flow_effects(&self.identity.system_start_id)
            .map_err(|_| unavailable())?;
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT effect_id,effect_json FROM (
                SELECT rowid AS position,effect_id,effect_json FROM engine_flow030_outbox
                  WHERE system_id=?1 AND invocation_id=?2 AND status='uncertain'
                UNION ALL
                SELECT o.rowid,o.effect_id,o.effect_json FROM json_each(?3) AS task
                  CROSS JOIN engine_flow030_outbox AS o
                    ON o.system_id=?1 AND o.invocation_id=?2 AND o.effect_id=task.value
                  WHERE o.status='settled'
             ) ORDER BY position",
        )
        .bind(&self.identity.system_start_id)
        .bind(&self.identity.flow_invocation_id)
        .bind(serde_json::to_string(&unjoined)?)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        rows.into_iter()
            .map(|(id, raw)| {
                let effect: FlowEffect030 = serde_json::from_str(&raw)?;
                if effect.id != id || effect.identity != self.identity {
                    return Err(refused());
                }
                Ok(effect)
            })
            .collect()
    }

    pub(crate) async fn read_state(&self, pool: &SqlitePool) -> Result<FlowState030> {
        let mut db = pool.acquire().await?;
        let mut tx = db.begin().await?;
        let state = flow_store030::read_state_tx(&mut tx, self, &self.identity)
            .await
            .map_err(store_error)?;
        tx.commit().await?;
        Ok(state)
    }
}
impl Authority030 for FlowControl030 {
    fn owner<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        identity: &'a FlowIdentity030,
    ) -> CheckFuture<'a> {
        Box::pin(async move {
            if *identity != self.identity {
                return Err(StoreError030::Authority);
            }
            let row = sqlx::query("SELECT invocation_id,snapshot_id,capture_epoch,owner_epoch,generation,status FROM engine_flow030_owners WHERE system_id=?")
                .bind(&identity.system_start_id).fetch_optional(db).await?.ok_or(StoreError030::Missing)?;
            if row.try_get::<String, _>("invocation_id")? != identity.flow_invocation_id
                || row.try_get::<String, _>("snapshot_id")? != identity.snapshot_id
                || row.try_get::<String, _>("capture_epoch")? != identity.epoch
                || row.try_get::<String, _>("owner_epoch")? != self.owner.owner_epoch
                || row.try_get::<String, _>("generation")? != self.generation
                || !matches!(row.try_get::<&str, _>("status")?, "live" | "revoked")
            {
                return Err(StoreError030::Authority);
            }
            Ok(())
        })
    }
    fn effect<'a>(
        &'a self,
        _db: &'a mut SqliteConnection,
        _effect: &'a FlowEffect030,
    ) -> CheckFuture<'a> {
        Box::pin(async { Err(StoreError030::Authority) })
    }
    fn settlement<'a>(
        &'a self,
        _db: &'a mut SqliteConnection,
        _effect: &'a FlowEffect030,
        _receipt: &'a Value,
    ) -> CheckFuture<'a> {
        Box::pin(async { Err(StoreError030::Authority) })
    }
    fn owner_epoch(&self) -> &str {
        &self.owner.owner_epoch
    }
}
