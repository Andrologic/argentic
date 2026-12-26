//! Outbox claims and handoff to registry-owned native work.

use super::{
    reconcile_admission030, refused, store_error, unavailable, uncertain, Authority,
    ClaimedStopWork030, FlowHost030, FlowWorkAttempt030, Unadmitted030, UnadmittedClaimGuard030,
};
use crate::engine::{
    host::{HostStartLease, HostState},
    work::admission::{self as work_admission, AttestedWorkPolicy030},
};
use crate::persistence::{
    self as repository,
    dto::EngineOwner,
    flow030::{
        FlowEffect030, FlowEffectKind030, FlowEvent030, FlowEventKind030, FlowIdentity030,
        FlowState030,
    },
    flow_store030::{self, Apply030, Authority030, DispatchView030, StoreError030},
    Result,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{Connection, Row, SqlStr, Sqlite, SqlitePool, Transaction};
use std::{collections::BTreeSet, future::Future, sync::Arc};
use tokio::sync::OwnedMutexGuard;

/// Not Clone/Deserialize. Dropping it after COMMIT leaves the claim uncertain;
/// it never becomes a fresh pending effect. The gate spans COMMIT to handoff.
pub(crate) struct DispatchLease030<'a> {
    // Drop this witness before releasing the admission exclusion or lifecycle lease.
    unadmitted: UnadmittedClaimGuard030<'a>,
    runtime: &'a FlowHost030,
    lease: HostStartLease,
    _admission: OwnedMutexGuard<()>,
    pool: SqlitePool,
    owner: EngineOwner,
    effect: FlowEffect030,
}

enum Handoff030 {
    Host,
    Agent {
        attempt: Box<FlowWorkAttempt030>,
        policy: Box<AttestedWorkPolicy030>,
    },
}
impl DispatchLease030<'_> {
    pub(crate) fn effect(&self) -> &FlowEffect030 {
        &self.effect
    }
    pub(crate) fn request_id(&self) -> String {
        format!(
            "flow030:{}:{}",
            self.effect.identity.system_start_id, self.effect.id
        )
    }
    /// Retain the exact claimed cancellation while releasing admission before
    /// waiting for the already-owned agent. SQL remains uncertain on drop.
    pub(crate) fn into_stop_work(self, attempt: &FlowWorkAttempt030) -> Result<ClaimedStopWork030> {
        self.runtime.available(&self.effect.identity)?;
        self.lease.ensure_live()?;
        let FlowEffectKind030::StopWork {
            work,
            include_descendants: true,
        } = &self.effect.kind
        else {
            return Err(refused());
        };
        if attempt.identity() != &self.effect.identity
            || attempt.owner() != &self.owner
            || attempt.generation() != self.lease.generation()
            || work.activation_id != attempt.work().activation_id
            || work.start_effect_id != attempt.start_effect_id()
            || work.agent_instance_id != attempt.work().agent_instance_id
        {
            return Err(refused());
        }
        let control = self
            .runtime
            .controls
            .lock()
            .map_err(|_| unavailable())?
            .get(&self.effect.identity.system_start_id)
            .cloned()
            .ok_or_else(refused)?;
        if control.identity != self.effect.identity
            || control.owner != self.owner
            || control.generation != self.lease.generation()
        {
            return Err(refused());
        }
        Ok(ClaimedStopWork030 {
            control,
            effect: self.effect.clone(),
            owner: self.owner.clone(),
            generation: self.lease.generation().into(),
        })
    }

    /// The future must perform no physical work until polled. A constructor
    /// which already spawned a process cannot use this admission boundary.
    pub(crate) async fn handoff_host<F>(
        self,
        tasks: &crate::tasks::StreamTasks,
        work: F,
    ) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if matches!(
            &self.effect.kind,
            FlowEffectKind030::Start { agent: Some(_), .. } | FlowEffectKind030::Steer { .. }
        ) {
            return Err(refused());
        }
        self.handoff_inner(tasks, work, Handoff030::Host, None)
            .await
    }

    /// Hold native admission through consumption and its durable acknowledgment.
    /// A lost consumer or COMMIT leaves the claim uncertain, never redeliverable.
    pub(crate) async fn deliver_steer030(
        self,
        attempt: &FlowWorkAttempt030,
        sender: &crate::engine::steer::SteerSender030,
    ) -> Result<bool> {
        self.resolve_steer030(Some((attempt, sender))).await
    }

    pub(crate) async fn resolve_steer030(
        self,
        recipient: Option<(&FlowWorkAttempt030, &crate::engine::steer::SteerSender030)>,
    ) -> Result<bool> {
        self.runtime.available(&self.effect.identity)?;
        self.lease.ensure_live()?;
        let FlowEffectKind030::Steer {
            work,
            delivery_activation_id,
            message_json,
            ..
        } = &self.effect.kind
        else {
            return Err(refused());
        };
        let (raw, current): (String, bool) = sqlx::query_as(
            "SELECT state_json, json_extract(plan_json,'$.versions.contract') IN (SELECT value FROM json_each(?)) FROM engine_flow030_runs WHERE system_id=? AND invocation_id=?"
        ).bind(super::flow040_contracts_json()?).bind(&self.effect.identity.system_start_id).bind(&self.effect.identity.flow_invocation_id)
            .fetch_one(&self.pool).await?;
        let state: FlowState030 = serde_json::from_str(&raw)?;
        if let Some((attempt, _)) = recipient {
            if attempt.identity() != &self.effect.identity
                || attempt.owner() != &self.owner
                || attempt.generation() != self.lease.generation()
            {
                return Err(refused());
            }
            let handoff: String = sqlx::query_scalar("SELECT receipt_json FROM engine_flow030_handoffs WHERE system_id=? AND invocation_id=? AND effect_id=? AND owner_epoch=? AND generation=?")
                .bind(&self.effect.identity.system_start_id).bind(&self.effect.identity.flow_invocation_id)
                .bind(&work.start_effect_id).bind(&self.owner.owner_epoch).bind(self.lease.generation())
                .fetch_optional(&self.pool).await?.ok_or_else(refused)?;
            let handoff: Value = serde_json::from_str(&handoff)?;
            if handoff.get("workAttempt") != Some(&serde_json::to_value(attempt)?) {
                return Err(refused());
            }
        }
        let gate = current.then(|| {
            crate::engine::steer::SteerGate030::new(
                OwnedMutexGuard::mutex(&self._admission).clone(),
                self.pool.clone(),
                tokio::time::Instant::now() + std::time::Duration::from_secs(30),
            )
        });
        let _admission = if current {
            drop(self._admission);
            None
        } else {
            Some(self._admission)
        };
        let withdrawing = current
            && state.activations.iter().any(|activation| {
                activation.id == *delivery_activation_id && activation.phase == "withdrawingSteer"
            });
        let (consumed, mut code) = match recipient
            .filter(|_| !withdrawing && crate::persistence::flow030::accepts_steer030(&state, work))
        {
            Some((attempt, sender)) => {
                let delivery = sender.deliver_with_gate(&self.effect, attempt, gate.clone());
                let receipt = if current {
                    delivery.await
                } else {
                    tokio::time::timeout(std::time::Duration::from_secs(30), delivery)
                        .await
                        .map_err(|_| uncertain())?
                };
                match receipt {
                    Ok(receipt) if receipt.verifies(&self.effect, attempt) => {
                        (receipt.consumed(), "not-received")
                    }
                    Err(error) if !current => return Err(error),
                    Err(error) if error.code == "CORRELATION" => (false, "HARNESS_REFUSED"),
                    Err(error) if error.code == "CONTENT_UNAVAILABLE" => {
                        (false, "CONTENT_UNAVAILABLE")
                    }
                    Err(error) if error.code == "STEER_NOT_SENT" => (false, "unsent-at-deadline"),
                    _ => (false, "STEER_UNCERTAIN"),
                }
            }
            None if !withdrawing
                && recipient.is_none()
                && crate::persistence::flow030::accepts_steer030(&state, work) =>
            {
                (false, "STEER_UNCERTAIN")
            }
            None => (false, "not-received"),
        };
        #[cfg(test)]
        self.runtime.operator_test_yield("steer.receipt").await;
        let _resolution_admission = match &gate {
            Some(gate) => Some(gate.admission.clone().lock_owned().await),
            None => None,
        };
        reconcile_admission030(self.runtime, &self.pool, &self.lease, &self.effect.identity)
            .await?;
        self.lease.ensure_live().map_err(|_| uncertain())?;
        let authority = Authority {
            runtime: self.runtime,
            owner: self.owner.clone(),
            lease: &self.lease,
        };
        let mut db = self.pool.acquire().await?;
        sqlx::query("PRAGMA synchronous=FULL")
            .execute(&mut *db)
            .await?;
        let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
        let withdrawn = if current {
            let state: String = sqlx::query_scalar(
                "SELECT state_json FROM engine_flow030_runs WHERE system_id=? AND invocation_id=?",
            )
            .bind(&self.effect.identity.system_start_id)
            .bind(&self.effect.identity.flow_invocation_id)
            .fetch_one(&mut *tx)
            .await?;
            let state: FlowState030 = serde_json::from_str(&state)?;
            if code == "unsent-at-deadline" {
                code = if !state.paused
                    && !state.operator_holds.contains_key(&work.activation_id)
                    && crate::persistence::flow030::accepts_steer030(&state, work)
                {
                    "HARNESS_REFUSED"
                } else {
                    "not-received"
                };
            }
            let closed = state.steer_deliveries.iter().any(|delivery| {
                delivery.effect_id == self.effect.id && delivery.status == "withdrawn"
            });
            if closed && !state.stopping {
                return Ok(true);
            }
            closed
        } else {
            authority
                .effect(&mut tx, &self.effect)
                .await
                .map_err(store_error)?;
            false
        };
        if !current && !consumed {
            // The owned adapter established that no provider input was accepted.
            // Release only this claim so the recipient's pending terminal event
            // can perform the reducer's ordinary queue fallback. Never retry it.
            let changed = sqlx::query("UPDATE engine_flow030_outbox SET status='pending' WHERE system_id=? AND invocation_id=? AND effect_id=? AND status='uncertain'")
                .bind(&self.effect.identity.system_start_id).bind(&self.effect.identity.flow_invocation_id).bind(&self.effect.id).execute(&mut *tx).await?.rows_affected();
            if changed != 1 {
                return Err(uncertain());
            }
            tx.commit().await.map_err(|_| uncertain())?;
            return Ok(false);
        }
        let head: String = sqlx::query_scalar(flow_store030::RUN_HEAD030)
            .bind(&self.effect.identity.system_start_id)
            .bind(&self.effect.identity.flow_invocation_id)
            .fetch_one(&mut *tx)
            .await?;
        let revision: String = sqlx::query_scalar("SELECT state_json ->> '$.revision' FROM engine_flow030_runs WHERE system_id=? AND invocation_id=?")
            .bind(&self.effect.identity.system_start_id).bind(&self.effect.identity.flow_invocation_id).fetch_one(&mut *tx).await?;
        let wire_checkpoint = gate.as_ref().and_then(|gate| gate.wire_checkpoint());
        if current && consumed && wire_checkpoint.is_none() {
            return Err(refused());
        }
        let event = FlowEvent030 {
            identity: self.effect.identity.clone(),
            event_id: format!(
                "steer030:{}:{:x}",
                if current { "resolved" } else { "consumed" },
                Sha256::digest(self.effect.id.as_bytes())
            ),
            expected_revision: revision,
            kind: if consumed {
                FlowEventKind030::SteerConsumed {
                    effect_id: self.effect.id.clone(),
                    work: work.clone(),
                    delivery_activation_id: delivery_activation_id.clone(),
                }
            } else {
                FlowEventKind030::SteerFailed {
                    effect_id: self.effect.id.clone(),
                    work: work.clone(),
                    delivery_activation_id: delivery_activation_id.clone(),
                    code: code.into(),
                }
            },
        };
        let applied = flow_store030::apply_tx(&mut tx, &authority, &event)
            .await
            .map_err(store_error)?;
        if !matches!(applied, Apply030::Applied(_)) {
            return Err(uncertain());
        }
        if consumed && !withdrawn {
            let mut receipt = json!({"kind":"nativeSteerConsumed030", "effectId":self.effect.id,
            "identity":self.effect.identity, "ownerEpoch":self.owner.owner_epoch, "generation":self.lease.generation(),
            "work":work, "deliveryActivationId":delivery_activation_id, "messageJson":message_json,
            "consumedAfterEventId":head, "consumedEventId":event.event_id});
            if let Some(checkpoint) = wire_checkpoint {
                receipt["wireAdmissionEventId"] = json!(checkpoint);
            }
            sqlx::query("INSERT INTO engine_flow030_handoffs(system_id,invocation_id,effect_id,owner_epoch,generation,receipt_json) VALUES(?,?,?,?,?,?)")
            .bind(&self.effect.identity.system_start_id).bind(&self.effect.identity.flow_invocation_id).bind(&self.effect.id)
            .bind(&self.owner.owner_epoch).bind(self.lease.generation()).bind(receipt.to_string()).execute(&mut *tx).await?;
            flow_store030::settle_tx(
                &mut tx,
                &authority,
                &self.effect.identity,
                &self.effect.id,
                &receipt,
            )
            .await
            .map_err(store_error)?;
        }
        self.runtime.begin_event_commit(&event)?;
        tx.commit().await.map_err(|_| uncertain())?;
        self.lease.ensure_live().map_err(|_| uncertain())?;
        self.runtime.acknowledge_event_commit(&event);
        Ok(true)
    }

    /// The factory must only build a future; no IO or spawn may occur until it
    /// is polled after the acknowledged handoff commit. The native host must
    /// separately authorize policy and each exact provider operation via 036.
    pub(crate) async fn handoff_agent<C, F>(
        self,
        tasks: &crate::tasks::StreamTasks,
        policy: AttestedWorkPolicy030,
        make_work: C,
    ) -> Result<()>
    where
        C: FnOnce(FlowWorkAttempt030) -> F,
        F: Future<Output = ()> + Send + 'static,
    {
        self.runtime.available(&self.effect.identity)?;
        self.lease.ensure_live()?;
        let FlowEffectKind030::Start {
            work,
            step,
            agent: Some(agent),
            ..
        } = &self.effect.kind
        else {
            return Err(refused());
        };
        if work.start_effect_id != self.effect.id
            || work.activation_id.is_empty()
            || work.agent_instance_id.as_ref().is_none_or(String::is_empty)
            || agent.is_empty()
            || self.owner.system_start_id != self.effect.identity.system_start_id
        {
            return Err(refused());
        }
        let attempt = FlowWorkAttempt030 {
            journal: Default::default(),
            identity: self.effect.identity.clone(),
            owner: self.owner.clone(),
            generation: self.lease.generation().into(),
            work: repository::dto::EngineWork {
                system_start_id: self.effect.identity.system_start_id.clone(),
                flow_invocation_id: self.effect.identity.flow_invocation_id.clone(),
                activation_id: work.activation_id.clone(),
                step: step.clone(),
                agent_instance_id: work.agent_instance_id.clone(),
            },
            start_effect_id: self.effect.id.clone(),
            agent: agent.clone(),
            provider_attempt_id: uuid::Uuid::new_v4().to_string(),
        };
        let work = make_work(attempt.clone());
        self.handoff_inner(
            tasks,
            work,
            Handoff030::Agent {
                attempt: Box::new(attempt),
                policy: Box::new(policy),
            },
            None,
        )
        .await
    }

    async fn handoff_inner<F>(
        mut self,
        tasks: &crate::tasks::StreamTasks,
        work: F,
        handoff: Handoff030,
        claim_tx: Option<ClaimTransaction>,
    ) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.runtime.available(&self.effect.identity)?;
        let attempt = match &handoff {
            Handoff030::Host => None,
            Handoff030::Agent { attempt, .. } => Some(attempt),
        };
        let request_id = self.request_id();
        let (release, ready) = tokio::sync::oneshot::channel();
        let owned = async move {
            // The registry owns the future before its first poll. Effect IO
            // waits for an acknowledged commit of the handoff receipt.
            if ready.await.is_ok() {
                work.await;
            }
        };
        if let Some(attempt) = attempt {
            self.lease
                .admit_owned_agent_stream030(attempt, tasks, request_id.clone(), owned)?;
        } else {
            self.lease
                .admit_owned_stream(&self.owner, tasks, request_id.clone(), owned)?;
        }
        let mut receipt = json!({"kind":"nativeOwnedHandoff030", "identity":self.effect.identity,
            "effectId":self.effect.id, "ownerEpoch":self.owner.owner_epoch,
            "generation":self.lease.generation(), "requestId":request_id});
        if let Some(attempt) = attempt {
            receipt["workAttempt"] = serde_json::to_value(attempt)?;
        }
        let authority = Authority {
            runtime: self.runtime,
            owner: self.owner.clone(),
            lease: &self.lease,
        };
        let atomic_claim = claim_tx.is_some();
        let mut tx = match claim_tx {
            Some(tx) => tx,
            None => begin_claim(&self.pool).await.map_err(|_| uncertain())?,
        };
        authority
            .owner(&mut tx, &self.effect.identity)
            .await
            .map_err(|_| uncertain())?;
        if atomic_claim {
            // Only 0.7 approval claims keep this transaction through handoff.
            // Retain the same instant in the immutable receipt and the clock
            // in case the host dies before publishing the human request.
            receipt["approvalStartedAtMs"] =
                json!(self.runtime.humans.clock().now_ms().to_string());
        }
        sqlx::query("INSERT INTO engine_flow030_handoffs(system_id,invocation_id,effect_id,owner_epoch,generation,receipt_json) VALUES(?,?,?,?,?,?)")
            .bind(&self.effect.identity.system_start_id).bind(&self.effect.identity.flow_invocation_id).bind(&self.effect.id)
            .bind(&self.owner.owner_epoch).bind(self.lease.generation()).bind(receipt.to_string()).execute(&mut *tx).await.map_err(|_| uncertain())?;
        if matches!(self.effect.kind, FlowEffectKind030::Start { .. }) {
            crate::engine::runtime::clock::record_handoff_clock_tx(
                &mut tx,
                &self.lease,
                &self.effect,
                self.runtime.humans.clock().as_ref(),
            )
            .await?;
        }
        if let Handoff030::Agent { attempt, policy } = &handoff {
            work_admission::admit_agent_work_tx(&mut tx, &self.lease, attempt, policy)
                .await
                .map_err(|_| uncertain())?;
        }
        flow_store030::settle_tx(
            &mut tx,
            &authority,
            &self.effect.identity,
            &self.effect.id,
            &receipt,
        )
        .await
        .map_err(|_| uncertain())?;
        #[cfg(test)]
        self.runtime
            .operator_test_yield("effect.handoff.commit")
            .await;
        tx.commit().await.map_err(|_| uncertain())?;
        #[cfg(test)]
        if atomic_claim {
            self.runtime.operator_test_yield("effect.claim.ack").await;
        }
        #[cfg(test)]
        self.runtime.pause_after_handoff_commit(&self.effect).await;
        #[cfg(test)]
        match self.effect.kind {
            FlowEffectKind030::RunEnded { .. } => {
                self.runtime
                    .operator_test_yield("run_ended.handoff.ack")
                    .await;
            }
            FlowEffectKind030::Failure { .. } => {
                self.runtime
                    .operator_test_yield("failure.handoff.ack")
                    .await;
            }
            FlowEffectKind030::Return { .. } => {
                self.runtime.operator_test_yield("return.handoff.ack").await;
            }
            _ => {}
        }
        #[cfg(test)]
        if matches!(self.effect.kind, FlowEffectKind030::StopWork { .. }) {
            self.runtime
                .operator_test_yield("stop_work.handoff.ack")
                .await;
        }
        #[cfg(test)]
        self.runtime.operator_test_yield("effect.handoff.ack").await;
        // Revocation and release share one synchronous boundary. The owner
        // removes its no-admission witness only after life/ownership validation
        // under that guard, before the future can perform any IO.
        self.lease
            .release_owned_stream030(&self.owner, release, || {
                self.unadmitted.witness = None;
            })
            .map_err(|_| uncertain())?;
        Ok(())
    }
}

#[cfg(test)]
pub(crate) async fn claim_next<'a>(
    runtime: &'a FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    id: &FlowIdentity030,
) -> Result<Option<DispatchLease030<'a>>> {
    claim_selected(
        runtime,
        host,
        pool,
        id,
        None,
        None,
        &DispatchCapacity030::default(),
    )
    .await
}

/// Frozen for one dispatch decision and its transactional recheck. Deferred
/// IDs come from that exact outbox inspection. No later grant or unrelated
/// supervisor can change which earlier Starts this decision may bypass.
#[derive(Clone, Default)]
pub(crate) struct DispatchCapacity030 {
    block_starts: bool,
    deferred_agents: Arc<BTreeSet<String>>,
}

impl DispatchCapacity030 {
    pub(crate) fn new(starts_allowed: bool, deferred: BTreeSet<String>) -> Self {
        Self {
            block_starts: !starts_allowed,
            deferred_agents: Arc::new(deferred),
        }
    }

    pub(crate) fn permits(&self, view: &DispatchView030, effect: &FlowEffect030) -> bool {
        match &effect.kind {
            FlowEffectKind030::Start { .. } => {
                !self.block_starts && !self.deferred_agents.contains(&effect.id)
            }
            // Preserve a steer for its exact recipient until that Start is admitted.
            FlowEffectKind030::Steer { work, .. }
                if self.block_starts || self.deferred_agents.contains(&work.start_effect_id) =>
            {
                !view.effects.iter().any(|row| {
                    row["status"] == "pending"
                        && row["effect"]["id"].as_str() == Some(work.start_effect_id.as_str())
                })
            }
            _ => true,
        }
    }
}

/// A prepared policy cannot choose a different effect when the queue changes.
/// Inspect the first eligible effect in the claim's own SQL snapshot before
/// any mutation. Route preparation always uses its dedicated atomic path.
#[cfg(test)]
pub(crate) async fn claim_expected<'a>(
    runtime: &'a FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    id: &FlowIdentity030,
    expected_effect_id: &str,
) -> Result<Option<DispatchLease030<'a>>> {
    claim_expected_with_start_capacity(
        runtime,
        host,
        pool,
        id,
        expected_effect_id,
        &DispatchCapacity030::default(),
    )
    .await
}

pub(crate) async fn claim_expected_with_start_capacity<'a>(
    runtime: &'a FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    id: &FlowIdentity030,
    expected_effect_id: &str,
    capacity: &DispatchCapacity030,
) -> Result<Option<DispatchLease030<'a>>> {
    if expected_effect_id.is_empty() {
        return Err(refused());
    }
    claim_selected(
        runtime,
        host,
        pool,
        id,
        Some(expected_effect_id),
        None,
        capacity,
    )
    .await
}

/// Validate the exact stopped work and incarnation in the claim transaction,
/// before changing the outbox status to uncertain.
pub(crate) async fn claim_expected_stop_work<'a>(
    runtime: &'a FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    effect: &FlowEffect030,
    attempt: &FlowWorkAttempt030,
    capacity: &DispatchCapacity030,
) -> Result<Option<DispatchLease030<'a>>> {
    if effect.id.is_empty() {
        return Err(refused());
    }
    claim_selected(
        runtime,
        host,
        pool,
        &effect.identity,
        Some(&effect.id),
        Some((effect, attempt)),
        capacity,
    )
    .await
}

type ClaimTransaction = Transaction<'static, Sqlite>;

async fn begin_claim(pool: &SqlitePool) -> Result<ClaimTransaction> {
    let mut db = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous=FULL")
        .execute(&mut *db)
        .await?;
    Ok(Transaction::begin(db, Some(SqlStr::from_static("BEGIN IMMEDIATE"))).await?)
}

/// An approval has no external executor. Keep its exact claim, inert task
/// registration, native receipt and clock origin in one commit. Before that
/// commit a crash leaves a pending Start, afterwards it leaves a settled
/// handoff. Never turn an existing uncertain effect back into a pending one.
pub(crate) async fn handoff_approval(
    host: &HostState,
    pool: &SqlitePool,
    tasks: &crate::tasks::StreamTasks,
    effect: &FlowEffect030,
    capacity: &DispatchCapacity030,
) -> Result<Option<String>> {
    let FlowEffectKind030::Start {
        agent: None,
        step: Some(address),
        ..
    } = &effect.kind
    else {
        return Err(refused());
    };
    let id = &effect.identity;
    let Some((claim, mut tx)) = prepare_claim(
        host.flow030(),
        host,
        pool,
        id,
        Some(&effect.id),
        None,
        capacity,
    )
    .await?
    else {
        return Ok(None);
    };
    let approval: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM engine_flow030_runs r, json_each(r.plan_json,'$.steps') s
         WHERE r.system_id=? AND r.invocation_id=? AND r.plan_json ->> '$.versions.contract'=?
           AND s.value ->> '$.type'='approval' AND s.value ->> '$.address'=?)",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(argentic_core::AGSDL_070)
    .bind(serde_json::to_string(address)?)
    .fetch_one(&mut *tx)
    .await?;
    if !approval || claim.effect() != effect {
        return Err(refused());
    }
    let request = claim.request_id();
    claim
        .handoff_inner(tasks, std::future::pending(), Handoff030::Host, Some(tx))
        .await?;
    Ok(Some(request))
}

async fn claim_selected<'a>(
    runtime: &'a FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    id: &FlowIdentity030,
    expected_effect_id: Option<&str>,
    expected_stop: Option<(&FlowEffect030, &FlowWorkAttempt030)>,
    capacity: &DispatchCapacity030,
) -> Result<Option<DispatchLease030<'a>>> {
    let Some((claim, tx)) = prepare_claim(
        runtime,
        host,
        pool,
        id,
        expected_effect_id,
        expected_stop,
        capacity,
    )
    .await?
    else {
        return Ok(None);
    };
    tx.commit().await.map_err(|_| uncertain())?;
    #[cfg(test)]
    runtime.operator_test_yield("effect.claim.ack").await;
    claim.lease.ensure_live().map_err(|_| uncertain())?;
    Ok(Some(claim))
}

async fn prepare_claim<'a>(
    runtime: &'a FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    id: &FlowIdentity030,
    expected_effect_id: Option<&str>,
    expected_stop: Option<(&FlowEffect030, &FlowWorkAttempt030)>,
    capacity: &DispatchCapacity030,
) -> Result<Option<(DispatchLease030<'a>, ClaimTransaction)>> {
    #[cfg(test)]
    runtime
        .operator_test_yield(if expected_stop.is_some() {
            "stopWork.admission"
        } else {
            "effect.admission"
        })
        .await;
    let lease = host.start_lease().await?;
    let admission = host
        .run_admission_lock(&id.system_start_id)
        .lock_owned()
        .await;
    // Even an empty queue is not a successful claim while a commit is unknown.
    // Retirement uses its separate opaque FlowControl, never this dispatcher.
    let owner = lease.owner(&id.system_start_id)?;
    reconcile_admission030(runtime, pool, &lease, id).await?;
    let authority = Authority {
        runtime,
        lease: &lease,
        owner: owner.clone(),
    };
    let mut tx = begin_claim(pool).await?;
    authority.owner(&mut tx, id).await.map_err(store_error)?;
    let mut effects: Vec<String> = sqlx::query_scalar("SELECT effect_id FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND status='pending' ORDER BY rowid")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_all(&mut *tx).await?;
    if let Some(expected) = expected_effect_id {
        let view = flow_store030::read_dispatch_tx(&mut tx, &authority, id)
            .await
            .map_err(store_error)?;
        let mut first = None;
        for effect_id in &effects {
            let row = sqlx::query("SELECT effect_json,owner_epoch FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND effect_id=?")
                .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(effect_id)
                .fetch_one(&mut *tx).await?;
            if row.try_get::<&str, _>("owner_epoch")? != owner.owner_epoch {
                continue;
            }
            let effect: FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
            if effect.id == *effect_id
                && capacity.permits(&view, &effect)
                && flow_store030::eligible(&view.state, &effect)
            {
                first = Some(effect);
                break;
            }
        }
        let Some(effect) = first else {
            tx.rollback().await?;
            return Ok(None);
        };
        if effect.id != expected || matches!(&effect.kind, FlowEffectKind030::PrepareRoute { .. }) {
            tx.rollback().await?;
            return Ok(None);
        }
        if let Some((expected_effect, attempt)) = expected_stop {
            let matching_work = matches!(&effect.kind,
                FlowEffectKind030::StopWork { work, include_descendants: true }
                    if work.activation_id == attempt.work().activation_id
                        && work.start_effect_id == attempt.start_effect_id()
                        && work.agent_instance_id == attempt.work().agent_instance_id);
            let matching_control = runtime
                .controls
                .lock()
                .map_err(|_| unavailable())?
                .get(&id.system_start_id)
                .is_some_and(|control| {
                    control.identity == *id
                        && control.owner == owner
                        && control.generation == lease.generation()
                });
            if &effect != expected_effect
                || attempt.identity() != id
                || attempt.owner() != &owner
                || attempt.generation() != lease.generation()
                || !matching_work
                || !matching_control
            {
                tx.rollback().await?;
                return Err(refused());
            }
            let matching_activation = view
                .state
                .activations
                .iter()
                .filter(|activation| {
                    activation.id == attempt.work().activation_id
                        && activation.step == attempt.work().step
                        && activation.instance_id == attempt.work().agent_instance_id
                        && activation.start_effect_id.as_deref() == Some(attempt.start_effect_id())
                        && activation.agent.as_deref() == Some(attempt.agent())
                })
                .count()
                == 1;
            let raw: Option<String> = sqlx::query_scalar("SELECT receipt_json FROM engine_flow030_handoffs WHERE system_id=? AND invocation_id=? AND effect_id=? AND owner_epoch=? AND generation=?")
                .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(attempt.start_effect_id())
                .bind(&owner.owner_epoch).bind(lease.generation()).fetch_optional(&mut *tx).await?;
            let handoff: Option<Value> = raw.as_deref().map(serde_json::from_str).transpose()?;
            let request_id = format!(
                "flow030:{}:{}",
                id.system_start_id,
                attempt.start_effect_id()
            );
            let expected_identity = serde_json::to_value(id)?;
            let expected_attempt = serde_json::to_value(attempt)?;
            let matching_handoff = handoff.as_ref().is_some_and(|value| {
                value.get("kind").and_then(Value::as_str) == Some("nativeOwnedHandoff030")
                    && value.get("identity") == Some(&expected_identity)
                    && value.get("effectId").and_then(Value::as_str)
                        == Some(attempt.start_effect_id())
                    && value.get("ownerEpoch").and_then(Value::as_str)
                        == Some(owner.owner_epoch.as_str())
                    && value.get("generation").and_then(Value::as_str) == Some(lease.generation())
                    && value.get("requestId").and_then(Value::as_str) == Some(request_id.as_str())
                    && value.get("workAttempt") == Some(&expected_attempt)
            });
            if !matching_activation || !matching_handoff {
                tx.rollback().await?;
                return Err(refused());
            }
        }
        // Never fall back to another effect after inspecting the expected one.
        effects = vec![effect.id];
    }
    for effect_id in effects {
        match flow_store030::claim_tx(&mut tx, &authority, id, &effect_id).await {
            Ok(effect) => {
                let unadmitted = UnadmittedClaimGuard030 {
                    runtime,
                    witness: Some(Unadmitted030 {
                        owner: owner.clone(),
                        generation: lease.generation().into(),
                        effect: effect.clone(),
                    }),
                };
                lease.ensure_live()?;
                #[cfg(test)]
                runtime.operator_test_yield("effect.claim.commit").await;
                return Ok(Some((
                    DispatchLease030 {
                        unadmitted,
                        runtime,
                        lease,
                        _admission: admission,
                        pool: pool.clone(),
                        owner,
                        effect,
                    },
                    tx,
                )));
            }
            Err(StoreError030::NotClaimable) => continue,
            Err(error) => return Err(store_error(error)),
        }
    }
    if expected_effect_id.is_some() {
        tx.rollback().await?;
    } else {
        tx.commit().await?;
    }
    Ok(None)
}
