//! Event-driven 0.3 dispatch. Provider futures and physical joins never run in
//! the supervisor's dispatch pass. The existing controller owns result policy.
use self::dispatch::{JoinedOwnedAgent030, SourceOwnership030};
use crate::{
    engine::flow::{self as flow, FlowWorkAttempt030, NativeDispatchInspection030},
    engine::host::HostState,
    host::HostContext,
    persistence::{
        dto::EngineOwner,
        failure,
        flow030::{FlowEffect030, FlowEffectKind030, PrepareRef030, Producer030},
        flow_store030::DispatchView030,
        flow_work_protocol030, Result,
    },
    tasks::StreamTasks,
};
use futures::{future::BoxFuture, stream::FuturesUnordered, FutureExt, StreamExt};
use serde_json::Value;
use sqlx::SqlitePool;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub(crate) const ARGENTIC_STOP_CLEANUP_UNCERTAIN: &str = "ARGENTIC_STOP_CLEANUP_UNCERTAIN";

/// Hooks for script mailboxes and optional host executors. The production
/// dispatcher retains ordering, route dispatch and final notifications.
pub(crate) trait EffectDriver030: Send {
    fn before_pass(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn unpark_pending(&self) -> bool {
        false
    }
    fn owns_effect(&self, _id: &str) -> bool {
        false
    }
    fn prepare_capacity(
        &mut self,
        _inspection: &NativeDispatchInspection030,
        _pending: &[FlowEffect030],
    ) -> Result<flow::DispatchCapacity030> {
        Ok(Default::default())
    }
    fn withdraw(&self) {}
    fn start_agent(&mut self, effect: FlowEffect030) -> BoxFuture<'_, Result<()>>;
    fn start_host(
        &mut self,
        inspection: NativeDispatchInspection030,
        effect: FlowEffect030,
    ) -> BoxFuture<'_, Result<()>>;
    fn steer(&mut self, effect: FlowEffect030) -> BoxFuture<'_, Result<()>>;
    fn stop(&mut self, effect: FlowEffect030) -> BoxFuture<'_, Result<()>>;
    fn source_owner<'a>(
        &'a self,
        reference: &PrepareRef030,
        producer: &Producer030,
    ) -> SourceOwnership030<'a>;
}

fn pending_effects030(
    inspection: &NativeDispatchInspection030,
    owns: impl Fn(&str) -> bool,
) -> Result<Vec<FlowEffect030>> {
    let mut pending = Vec::new();
    for row in &inspection.flow.effects {
        let effect: FlowEffect030 = serde_json::from_value(
            row.get("effect")
                .cloned()
                .ok_or_else(|| failure("CORRELATION", "effect", "Effect payload is absent"))?,
        )?;
        match row.get("status").and_then(Value::as_str) {
            Some("uncertain") if !owns(&effect.id) => {
                return Err(failure(
                    "INTERRUPTED",
                    "effect",
                    "Claimed effect has no known process owner; it will not be retried",
                ))
            }
            Some("pending")
                if !owns(&effect.id)
                    && crate::persistence::flow_store030::eligible(
                        &inspection.flow.state,
                        &effect,
                    ) =>
            {
                pending.push(effect);
            }
            Some("settled")
                if matches!(&effect.kind, FlowEffectKind030::Start { work, .. }
                if inspection.flow.state.activations.iter().any(|a| a.id == work.activation_id && a.physical))
                    && !owns(&effect.id) =>
            {
                return Err(failure(
                    "INTERRUPTED",
                    "work",
                    "Admitted work has no known process owner; it will not be restarted",
                ));
            }
            _ => (),
        }
    }
    Ok(pending)
}

pub(crate) struct DispatchBatch030 {
    pub(crate) view: DispatchView030,
    exhausted: bool,
}

pub(crate) async fn drain_effects030(
    host: &HostState,
    pool: &SqlitePool,
    tasks: &StreamTasks,
    owner: &EngineOwner,
    driver: &mut dyn EffectDriver030,
    cancel: &CancellationToken,
) -> Result<Option<DispatchBatch030>> {
    // Yield after a bounded batch; the supervisor immediately runs another
    // batch when effects remain, allowing Stop/completions between batches.
    let dispatcher = host
        .flow030()
        .supervisors
        .dispatcher(&owner.system_start_id)
        .and_then(|dispatch| dispatch.lock);
    for _ in 0..256 {
        #[cfg(test)]
        host.flow030().operator_test_yield("supervisor.pass").await;
        let _dispatch = match &dispatcher {
            Some(gate) => Some(gate.lock().await),
            None => None,
        };
        if cancel.is_cancelled() {
            return Err(failure(
                "INTERRUPTED",
                "runtime",
                "Supervisor was cancelled",
            ));
        }
        if !flow::reconcile_dispatch_events030(host, pool, owner).await? {
            driver.withdraw();
            return Ok(None);
        }
        driver.before_pass().await?;
        let inspection = flow::inspect_dispatch_run(host.flow030(), host, pool, owner).await?;
        if !inspection.flow.state.stopping && driver.unpark_pending() {
            driver.withdraw();
            return Ok(Some(DispatchBatch030 {
                view: inspection.flow,
                exhausted: false,
            }));
        }
        let pending = pending_effects030(&inspection, |id| driver.owns_effect(id))?;
        let capacity = driver.prepare_capacity(&inspection, &pending)?;
        let Some(effect) = pending
            .into_iter()
            .find(|e| capacity.permits(&inspection.flow, e))
        else {
            // Reconcile and dispatch existing durable effects before
            // considering an overdue timer, including on the first pass.
            if flow::wait::remaining(host.flow030(), &inspection.flow.state)
                .is_some_and(|delay| delay.is_zero())
                && flow::wait::wake_due(host, pool, owner, &inspection.capture.identity).await?
            {
                continue;
            }
            return Ok(Some(DispatchBatch030 {
                view: inspection.flow,
                exhausted: false,
            }));
        };
        match &effect.kind {
            FlowEffectKind030::Start { agent, .. } => {
                #[cfg(test)]
                host.flow030()
                    .operator_test_yield(if agent.is_some() {
                        "supervisor.agent.selected"
                    } else {
                        "supervisor.host.selected"
                    })
                    .await;
                if cancel.is_cancelled() {
                    return Err(failure(
                        "INTERRUPTED",
                        "runtime",
                        "Supervisor was cancelled",
                    ));
                }
                let result = if agent.is_some() {
                    driver.start_agent(effect.clone()).await
                } else {
                    driver.start_host(inspection, effect.clone()).await
                };
                if let Err(error) = result {
                    if error.code != "STALE_REFERENCE" {
                        return Err(error);
                    }
                    let fresh = flow::inspect_run(host.flow030(), host, pool, owner).await?;
                    if !fresh.start_withdrawn(&effect)? {
                        return Err(error);
                    }
                }
            }
            FlowEffectKind030::Steer { .. } => driver.steer(effect).await?,
            FlowEffectKind030::StopWork { .. } => driver.stop(effect).await?,
            FlowEffectKind030::PrepareRoute {
                reference,
                producer,
            } => {
                dispatch::dispatch_source_route030(
                    host,
                    pool,
                    owner,
                    reference,
                    driver.source_owner(reference, producer),
                    cancel,
                )
                .await?;
            }
            FlowEffectKind030::Failure { .. }
            | FlowEffectKind030::Return { .. }
            | FlowEffectKind030::RunEnded { .. } => {
                #[cfg(test)]
                match effect.kind {
                    FlowEffectKind030::RunEnded { .. } => {
                        host.flow030()
                            .operator_test_yield("run_ended.before_claim")
                            .await;
                    }
                    FlowEffectKind030::Failure { .. } => {
                        host.flow030()
                            .operator_test_yield("failure.before_claim")
                            .await;
                    }
                    FlowEffectKind030::Return { .. } => {
                        host.flow030()
                            .operator_test_yield("return.before_claim")
                            .await;
                    }
                    _ => {}
                }
                let claim = flow::claim_expected_with_start_capacity(
                    host.flow030(),
                    host,
                    pool,
                    &effect.identity,
                    &effect.id,
                    &capacity,
                )
                .await?
                .ok_or_else(|| {
                    failure("STALE_REFERENCE", "effect", "Expected notification changed")
                })?;
                let request = claim.request_id();
                claim.handoff_host(tasks, async {}).await?;
                if !tasks.cancel_owned(&request).await.map_err(|_| {
                    failure("UNCERTAIN", "effect", "Notification cleanup is unresolved")
                })? {
                    return Err(failure(
                        "INTERRUPTED",
                        "effect",
                        "Notification owner is absent",
                    ));
                }
            }
        }
    }
    flow::inspect_dispatch_run(host.flow030(), host, pool, owner)
        .await
        .map(|value| {
            Some(DispatchBatch030 {
                view: value.flow,
                exhausted: true,
            })
        })
}

/// Host extensions must start their work and return promptly. They own their
/// physical completion and wake the registry when native state changes.
pub(crate) trait HostExecutor030: Send + Sync {
    fn start(
        &self,
        app: HostState,
        inspection: NativeDispatchInspection030,
        effect: FlowEffect030,
        capacity: flow::DispatchCapacity030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<Option<crate::engine::calls::executor::StartedCall030>>>;
}
pub(crate) trait RuntimeClock030: Send + Sync {
    fn tracks_humans(&self) -> bool {
        false
    }
    fn tick(&self) -> BoxFuture<'_, Result<()>>;
    fn next_wake(&self) -> BoxFuture<'_, Result<Option<std::time::Duration>>>;
}
pub(crate) struct Executors030 {
    pub agents: BTreeMap<String, Arc<dyn AgentExecutor030>>,
    pub calls: Option<Arc<dyn HostExecutor030>>,
    pub humans: Option<Arc<dyn HostExecutor030>>,
    pub clock: Option<Arc<dyn RuntimeClock030>>,
}

struct LiveAgent030 {
    steer: crate::engine::steer::SteerSender030,
    timeout: CancellationToken,
    attempt: FlowWorkAttempt030,
    cancel: CancellationToken,
    stop: Option<(String, flow::ClaimedStopWork030)>,
    operator: watch::Sender<Option<String>>,
    parked: Arc<AtomicBool>,
}
struct AgentJoin030 {
    joined: JoinedOwnedAgent030,
    returned: Result<()>,
}

struct NativeDriver030<'a> {
    app: Option<&'a HostState>,
    emitter: Arc<dyn Fn(String) -> EventEmitter030 + Send + Sync>,
    host: &'a HostState,
    pool: &'a SqlitePool,
    config: &'a HostContext,
    tasks: &'a StreamTasks,
    owner: &'a EngineOwner,
    executors: &'a Executors030,
    admission: admission::RunAdmission,
    capacity: flow::DispatchCapacity030,
    active: BTreeMap<String, LiveAgent030>,
    joining: FuturesUnordered<BoxFuture<'a, (String, Result<AgentJoin030>)>>,
    joined: BTreeMap<String, JoinedOwnedAgent030>,
    ready: BTreeMap<String, JoinedOwnedAgent030>,
    approvals: BTreeMap<String, String>,
    calls: BTreeMap<String, (CancellationToken, String, CancellationToken)>,
    call_joins: FuturesUnordered<
        BoxFuture<'a, (String, Result<Option<crate::engine::calls::JoinedCall030>>)>,
    >,
    joined_calls: BTreeMap<String, crate::engine::calls::JoinedCall030>,
    call_route: Option<flow::recovery::CallRoute>,
    steer_delivery: SteerDeliveryPort030,
    steering: FuturesUnordered<BoxFuture<'a, (String, Result<bool>)>>,
    in_flight: BTreeSet<String>,
}
impl EffectDriver030 for NativeDriver030<'_> {
    fn before_pass(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let view =
                flow::inspect_dispatch_run(self.host.flow030(), self.host, self.pool, self.owner)
                    .await?;
            if view.flow.state.stopping || view.flow.state.verdict.is_some() {
                return Ok(());
            }
            if let Some(clock) = self
                .executors
                .clock
                .as_ref()
                .filter(|clock| clock.tracks_humans())
            {
                clock.tick().await?;
                #[cfg(test)]
                self.host
                    .flow030()
                    .operator_test_yield("supervisor.clock.return")
                    .await;
                let fresh = flow::inspect_dispatch_run(
                    self.host.flow030(),
                    self.host,
                    self.pool,
                    self.owner,
                )
                .await?;
                if fresh.flow.state.stopping || fresh.flow.state.verdict.is_some() {
                    return Ok(());
                }
                for (work, effect) in self.approvals.clone() {
                    if fresh
                        .flow
                        .state
                        .activations
                        .iter()
                        .any(|a| a.id == work && !a.physical)
                    {
                        self.approvals.remove(&work);
                        self.in_flight.remove(&effect);
                    }
                }
                let broker = self
                    .host
                    .flow030()
                    .humans
                    .broker(self.host, self.pool, &view.capture.identity)
                    .await?;
                for control in broker.timeout_controls().await? {
                    if let Some(live) = self.active.get(control.work_id()) {
                        live.timeout.cancel();
                    } else if let Some((_, _, timeout)) = self.calls.get(control.work_id()) {
                        timeout.cancel();
                    }
                }
            }
            if self.active.is_empty()
                || !argentic_core::uses_040_flow(&view.capture.versions.contract)
            {
                return Ok(());
            }
            let _admission = self
                .host
                .run_admission_lock(&view.capture.identity.system_start_id)
                .lock_owned()
                .await;
            let raw: String = sqlx::query_scalar(
                "SELECT state_json FROM engine_flow030_runs WHERE system_id=? AND invocation_id=?",
            )
            .bind(&view.capture.identity.system_start_id)
            .bind(&view.capture.identity.flow_invocation_id)
            .fetch_one(self.pool)
            .await?;
            let state: crate::persistence::flow030::FlowState030 = serde_json::from_str(&raw)?;
            if state.stopping || state.verdict.is_some() {
                return Ok(());
            }
            for (id, live) in &self.active {
                if state
                    .activations
                    .iter()
                    .any(|a| a.id == *id && a.stop_effect_id.is_some())
                {
                    continue;
                }
                let hold = state.operator_holds.get(id).map(|hold| hold.id.clone());
                live.operator.send_if_modified(|current| {
                    if *current == hold {
                        return false;
                    }
                    *current = hold;
                    true
                });
            }
            Ok(())
        })
    }

    fn unpark_pending(&self) -> bool {
        self.active
            .values()
            .any(|work| work.parked.load(Ordering::Acquire) && work.operator.borrow().is_none())
    }
    fn owns_effect(&self, id: &str) -> bool {
        self.in_flight.contains(id)
    }
    fn prepare_capacity(
        &mut self,
        inspection: &NativeDispatchInspection030,
        pending: &[FlowEffect030],
    ) -> Result<flow::DispatchCapacity030> {
        let local = self.config.max_active_work_per_run.is_none_or(|limit| {
            self.active.len() + self.calls.len() + self.approvals.len() < limit.get() as usize
        });
        self.capacity = self.admission.offer(inspection, pending, local)?;
        Ok(self.capacity.clone())
    }
    fn withdraw(&self) {
        self.admission.withdraw();
    }
    fn start_agent(&mut self, effect: FlowEffect030) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let inspection =
                flow::inspect_dispatch_run(self.host.flow030(), self.host, self.pool, self.owner)
                    .await?;
            let emitter = (self.emitter)(inspection.capture.source.owner.project_id);
            let tracks_humans = self
                .executors
                .clock
                .as_ref()
                .is_some_and(|clock| clock.tracks_humans());
            let (release, ready) = if tracks_humans
                && argentic_core::uses_040_flow(&inspection.capture.versions.contract)
            {
                let (release, ready) = tokio::sync::oneshot::channel();
                (Some(release), Some(ready))
            } else {
                (None, None)
            };
            let mut permit = self.admission.take(&effect.id)?;
            let mut started = start_agent_work030(
                self.host,
                self.pool,
                self.config,
                self.tasks,
                self.owner,
                &effect,
                &self.capacity,
                permit.retry_signal(),
                |prepared| {
                    if prepared.harness() != permit.harness() {
                        return Err(failure(
                            "CORRELATION",
                            "agents",
                            "Reserved harness differs from prepared agent",
                        ));
                    }
                    self.executors
                        .agents
                        .get(prepared.harness())
                        .cloned()
                        .ok_or_else(|| {
                            crate::harness::missing_executor(prepared.agent(), prepared.harness())
                        })
                },
                emitter,
                CancellationToken::new(),
                ready,
            )
            .await?;
            permit.admitted();
            // The handoff can already be running. Establish cancellation and
            // join ownership before a fallible clock/broker operation.
            let attempt = started.attempt.clone();
            let key = started.attempt.work().activation_id.clone();
            self.in_flight.insert(effect.id.clone());
            self.active.insert(
                key.clone(),
                LiveAgent030 {
                    steer: started.steer.clone(),
                    timeout: started.timeout.clone(),
                    attempt: started.attempt.clone(),
                    cancel: started.cancel.clone(),
                    stop: None,
                    operator: started.operator.clone(),
                    parked: started.parked.clone(),
                },
            );
            let tasks = self.tasks;
            self.joining.push(Box::pin(async move {
                let returned = started.returned().await;
                if matches!(&returned, Err(error) if error.code == ARGENTIC_STOP_CLEANUP_UNCERTAIN)
                {
                    return (key, Err(returned.unwrap_err()));
                }
                let joined = dispatch::join_owned_agent030(tasks, &started.attempt).await;
                if joined.is_ok()
                    && !matches!(&returned, Err(error) if error.code == "MCP_TERMINATION_UNCERTAIN")
                {
                    permit.joined();
                }
                (key, joined.map(|joined| AgentJoin030 { joined, returned }))
            }));
            if tracks_humans {
                let broker = self
                    .host
                    .flow030()
                    .humans
                    .broker(self.host, self.pool, &inspection.capture.identity)
                    .await?;
                let _operation = broker.operation.lock().await;
                let admitted = async {
                    broker.admit_agent(self.host, &attempt).await?;
                    broker.pump(self.host, &CancellationToken::new()).await?;
                    Ok::<_, crate::persistence::dto::EngineFailure>(())
                }
                .await;
                if let Err(error) = admitted {
                    let fresh = flow::inspect_dispatch_run(
                        self.host.flow030(),
                        self.host,
                        self.pool,
                        self.owner,
                    )
                    .await?;
                    if !fresh.flow.state.stopping {
                        return Err(error);
                    }
                } else if let Some(release) = release {
                    let _ = release.send(());
                }
            }
            Ok(())
        })
    }
    fn start_host(
        &mut self,
        inspection: NativeDispatchInspection030,
        effect: FlowEffect030,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let plan: crate::persistence::flow030::FlowPlan030 =
                serde_json::from_str(&inspection.capture.compiled_plan_json)?;
            let approval = matches!(&effect.kind, FlowEffectKind030::Start {step:Some(step),..} if plan.steps.iter().any(|s| s.address == *step && s.r#type == "approval"));
            let executor = if approval {
                &self.executors.humans
            } else {
                &self.executors.calls
            };
            let started = executor
                .as_ref()
                .ok_or_else(|| {
                    failure(
                        "HOST_CAPABILITY",
                        if approval { "approval" } else { "call" },
                        "This host executor is not connected",
                    )
                })?
                .start(
                    self.app
                        .ok_or_else(|| {
                            failure("HOST_CAPABILITY", "host", "Host application is absent")
                        })?
                        .clone(),
                    inspection,
                    effect.clone(),
                    self.capacity.clone(),
                    CancellationToken::new(),
                )
                .await?;
            if approval {
                if let FlowEffectKind030::Start { work, .. } = &effect.kind {
                    self.approvals
                        .insert(work.activation_id.clone(), effect.id.clone());
                    self.in_flight.insert(effect.id.clone());
                }
            }
            if let Some(started) = started {
                let key = started.attempt.work().activation_id.clone();
                self.in_flight.insert(started.attempt.effect().id.clone());
                self.calls.insert(
                    key.clone(),
                    (
                        started.cancel,
                        started.attempt.effect().id.clone(),
                        started.timeout,
                    ),
                );
                let tasks = self.tasks;
                self.call_joins.push(Box::pin(async move {
                    let result = started
                        .result
                        .await
                        .map_err(|_| {
                            failure("INTERRUPTED", "call", "Call owner ended without a result")
                        })
                        .and_then(|r| r);
                    let cleanup = tasks.cancel_owned(&started.request_id).await;
                    (
                        key,
                        match cleanup {
                            Ok(true) => result,
                            _ => Err(failure(
                                "UNCERTAIN",
                                "call",
                                "Call ownership cleanup did not complete",
                            )),
                        },
                    )
                }));
            }
            Ok(())
        })
    }
    fn steer(&mut self, effect: FlowEffect030) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let FlowEffectKind030::Steer { work, .. } = &effect.kind else {
                unreachable!()
            };
            let recipient = self
                .active
                .get(&work.activation_id)
                .map(|live| (live.attempt.clone(), live.steer.clone()));
            if recipient
                .as_ref()
                .is_none_or(|(_, sender)| sender.is_closed())
            {
                let inspection = flow::inspect_dispatch_run(
                    self.host.flow030(),
                    self.host,
                    self.pool,
                    self.owner,
                )
                .await?;
                if !argentic_core::uses_040_flow(&inspection.capture.versions.contract) {
                    if recipient.is_none() {
                        return Err(failure(
                            "INTERRUPTED",
                            "delivery",
                            "Steer recipient has no owner",
                        ));
                    }
                    self.in_flight.insert(effect.id);
                    return Ok(());
                }
            }
            let future = (self.steer_delivery)(effect.clone(), recipient, self.capacity.clone());
            let id = effect.id;
            self.in_flight.insert(id.clone());
            self.steering
                .push(Box::pin(async move { (id, future.await) }));
            Ok(())
        })
    }
    fn stop(&mut self, effect: FlowEffect030) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let FlowEffectKind030::StopWork { work, .. } = &effect.kind else {
                unreachable!()
            };
            let capacity = self.capacity.clone();
            if let Some((cancel, _, _)) = self.calls.get(&work.activation_id) {
                #[cfg(test)]
                self.host
                    .flow030()
                    .operator_test_yield("call.before_stop_claim")
                    .await;
                let Some(claim) = flow::claim_expected_with_start_capacity(
                    self.host.flow030(),
                    self.host,
                    self.pool,
                    &effect.identity,
                    &effect.id,
                    &capacity,
                )
                .await?
                else {
                    // The worker can publish NotStarted before we claim its StopWork.
                    let inspection = flow::inspect_dispatch_run(
                        self.host.flow030(),
                        self.host,
                        self.pool,
                        self.owner,
                    )
                    .await?;
                    if inspection.flow.state.activations.iter().any(|a| {
                        a.id == work.activation_id
                            && a.start_effect_id.as_ref() == Some(&work.start_effect_id)
                            && a.instance_id == work.agent_instance_id
                            && a.stop_effect_id.as_ref() == Some(&effect.id)
                            && !a.physical
                    }) {
                        return Ok(());
                    }
                    return Err(failure("STALE_REFERENCE", "call", "Call stop changed"));
                };
                let request = claim.request_id();
                claim.handoff_host(self.tasks, async {}).await?;
                self.tasks
                    .cancel_owned(&request)
                    .await
                    .map_err(|_| failure("UNCERTAIN", "call", "Call stop handoff failed"))?;
                cancel.cancel();
                #[cfg(test)]
                self.host
                    .flow030()
                    .operator_test_yield("call.stop_signalled")
                    .await;
                return Ok(());
            }
            if self.executors.humans.is_some() && work.agent_instance_id.is_none() {
                let lease = self.host.start_lease().await?;
                let control = self
                    .host
                    .flow030()
                    .retiring_controls(lease.generation())?
                    .into_iter()
                    .find(|control| control.identity() == &effect.identity)
                    .ok_or_else(|| failure("INTERRUPTED", "approval", "Flow owner absent"))?;
                drop(lease);
                if !self.approvals.contains_key(&work.activation_id)
                    && control
                        .settle_unadmitted(self.host.flow030(), self.pool, work)
                        .await?
                        .is_some()
                {
                    return Ok(());
                }
                #[cfg(test)]
                self.host
                    .flow030()
                    .operator_test_yield("approval.before_stop_claim")
                    .await;
                let Some(claim) = flow::claim_expected_with_start_capacity(
                    self.host.flow030(),
                    self.host,
                    self.pool,
                    &effect.identity,
                    &effect.id,
                    &capacity,
                )
                .await?
                else {
                    // Retirement can settle a Start that never reached the
                    // approval executor between Stop selection and claim.
                    let inspection = flow::inspect_dispatch_run(
                        self.host.flow030(),
                        self.host,
                        self.pool,
                        self.owner,
                    )
                    .await?;
                    if inspection.flow.state.activations.iter().any(|activation| {
                        activation.id == work.activation_id
                            && activation.start_effect_id.as_ref() == Some(&work.start_effect_id)
                            && activation.instance_id == work.agent_instance_id
                            && !activation.physical
                    }) {
                        return Ok(());
                    }
                    return Err(failure(
                        "STALE_REFERENCE",
                        "approval",
                        "Approval stop changed",
                    ));
                };
                let request = claim.request_id();
                claim.handoff_host(self.tasks, async {}).await?;
                self.tasks
                    .cancel_owned(&request)
                    .await
                    .map_err(|_| failure("UNCERTAIN", "approval", "Stop owner did not join"))?;
                let parent = format!(
                    "flow030:{}:{}",
                    effect.identity.system_start_id, work.start_effect_id
                );
                if !self
                    .tasks
                    .cancel_owned(&parent)
                    .await
                    .map_err(|_| failure("UNCERTAIN", "approval", "Approval owner did not join"))?
                {
                    return Err(failure("INTERRUPTED", "approval", "Approval owner absent"));
                }
                let state = control.read_state(self.pool).await?;
                control
                    .apply(
                        self.pool,
                        &crate::persistence::flow030::FlowEvent030 {
                            identity: effect.identity.clone(),
                            event_id: format!("approval-stop:{}", effect.id),
                            expected_revision: state.revision,
                            kind: crate::persistence::flow030::FlowEventKind030::PhysicalEnded {
                                work: work.clone(),
                                stop_effect_id: Some(effect.id.clone()),
                                evidence: crate::persistence::flow030::PhysicalEvidence030 {
                                    native_receipt_id: parent,
                                    descendants_joined: true,
                                },
                            },
                        },
                    )
                    .await?;
                return Ok(());
            }
            let Some(live) = self.active.get_mut(&work.activation_id) else {
                let lease = self.host.start_lease().await?;
                let control = self
                    .host
                    .flow030()
                    .retiring_controls(lease.generation())?
                    .into_iter()
                    .find(|control| control.identity() == &effect.identity)
                    .ok_or_else(|| {
                        failure("INTERRUPTED", "work", "Stopped run has no process owner")
                    })?;
                drop(lease);
                return control
                    .settle_unadmitted(self.host.flow030(), self.pool, work)
                    .await?
                    .map(|_| ())
                    .ok_or_else(|| {
                        failure(
                            "INTERRUPTED",
                            "work",
                            "Stopped work has no known owner or unadmitted start",
                        )
                    });
            };
            let claim = flow::claim_expected_stop_work(
                self.host.flow030(),
                self.host,
                self.pool,
                &effect,
                &live.attempt,
                &capacity,
            )
            .await?
            .ok_or_else(|| failure("STALE_REFERENCE", "stop", "Stop effect changed"))?;
            live.stop = Some((effect.id.clone(), claim.into_stop_work(&live.attempt)?));
            self.in_flight.insert(effect.id);
            // Cooperative cancellation keeps the resource owner alive until
            // the executor has terminated its process group and cleanups.
            live.cancel.cancel();
            Ok(())
        })
    }
    fn source_owner<'a>(
        &'a self,
        reference: &PrepareRef030,
        producer: &Producer030,
    ) -> SourceOwnership030<'a> {
        // A compose owns the selected route, but its body's actual producer
        // owns the physical work. Never substitute the wrapper's activation.
        if let Some(joined) = self.joined_calls.get(&producer.activation_id) {
            SourceOwnership030::Call(joined)
        } else if let Some(proof) = self
            .call_route
            .as_ref()
            .filter(|proof| proof.reference() == reference)
        {
            SourceOwnership030::RecoveredCall(proof)
        } else if let Some(joined) = self.joined.get(&producer.activation_id) {
            SourceOwnership030::Agent(joined)
        } else if producer.kind == "join" {
            SourceOwnership030::Join
        } else {
            // Native pre-start failures and approvals have no provider future.
            // Dispatch verifies their exact retained transition before use.
            SourceOwnership030::Host
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn supervise030(
    app: &HostState,
    host: &HostState,
    pool: &SqlitePool,
    config: &HostContext,
    tasks: &StreamTasks,
    owner: &EngineOwner,
    executors: &Executors030,
    wake: watch::Receiver<u64>,
    cancel: &CancellationToken,
    adoption: Option<flow::recovery::Adoption>,
) -> Result<()> {
    let event_app = app.clone();
    let (event_pool, event_config, event_tasks) = (pool.clone(), config.clone(), tasks.clone());
    let emitter = Arc::new(move |project| {
        native_event_emitter030(
            event_app.clone(),
            event_pool.clone(),
            event_config.clone(),
            event_tasks.clone(),
            project,
        )
    });
    supervise_with_steer_port030(
        Some(app),
        host,
        pool,
        config,
        tasks,
        owner,
        executors,
        wake,
        cancel,
        emitter,
        None,
        adoption,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(crate) async fn supervise_with_emitter030(
    app: Option<&HostState>,
    host: &HostState,
    pool: &SqlitePool,
    config: &HostContext,
    tasks: &StreamTasks,
    owner: &EngineOwner,
    executors: &Executors030,
    wake: watch::Receiver<u64>,
    cancel: &CancellationToken,
    emitter: Arc<dyn Fn(String) -> EventEmitter030 + Send + Sync>,
) -> Result<()> {
    supervise_with_steer_port030(
        app, host, pool, config, tasks, owner, executors, wake, cancel, emitter, None, None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn supervise_with_steer_port030(
    app: Option<&HostState>,
    host: &HostState,
    pool: &SqlitePool,
    config: &HostContext,
    tasks: &StreamTasks,
    owner: &EngineOwner,
    executors: &Executors030,
    mut wake: watch::Receiver<u64>,
    cancel: &CancellationToken,
    emitter: Arc<dyn Fn(String) -> EventEmitter030 + Send + Sync>,
    steer_port: Option<SteerDeliveryPort030>,
    adoption: Option<flow::recovery::Adoption>,
) -> Result<()> {
    let (approvals, call_route) = match adoption {
        Some(adoption) if adoption.owner == *owner => (adoption.approvals, adoption.call_route),
        Some(_) => return Err(failure("CORRELATION", "runtime", "Recovered owner differs")),
        None => Default::default(),
    };
    let admission = config
        .agent_admission
        .attach(&owner.system_start_id, config.max_active_work_per_run);
    let capacity_changed = admission.wake();
    let mut driver = NativeDriver030 {
        admission,
        capacity: Default::default(),
        app,
        emitter,
        host,
        pool,
        config,
        tasks,
        owner,
        executors,
        active: BTreeMap::new(),
        joining: FuturesUnordered::new(),
        joined: BTreeMap::new(),
        ready: BTreeMap::new(),
        approvals: BTreeMap::new(),
        calls: BTreeMap::new(),
        call_joins: FuturesUnordered::new(),
        joined_calls: BTreeMap::new(),
        call_route,
        steer_delivery: steer_port
            .unwrap_or_else(|| native_steer_port030(app.cloned(), pool.clone())),
        steering: FuturesUnordered::new(),
        in_flight: BTreeSet::new(),
    };
    // Keep the driver outside the unwind boundary so panic follows the same
    // cooperative cancellation and physical joins as an ordinary dispatch error.
    let outcome = std::panic::AssertUnwindSafe(async {
    if !approvals.is_empty() {
        let lease = host.start_lease().await?;
        for (work, effect) in approvals {
            lease.admit_owned_stream(
                owner,
                tasks,
                format!("flow030:{}:{effect}", owner.system_start_id),
                std::future::pending(),
            )?;
            driver.in_flight.insert(effect.clone());
            driver.approvals.insert(work, effect);
        }
    }
    loop {
        // Subscribe/mark observed BEFORE reading state. A wake during the read
        // remains unseen and changed() returns immediately on the next select.
        wake.borrow_and_update();
        let Some(batch) = drain_effects030(
            host,
            pool,
            tasks,
            owner,
            &mut driver,
            cancel,
        )
        .await? else {
            tokio::select! {
                _ = cancel.cancelled() => return Err(failure("INTERRUPTED", "runtime", "Supervisor was cancelled")),
                changed = wake.changed() => changed.map_err(|_| failure("INTERRUPTED", "runtime", "Supervisor wake channel closed"))?,
            }
            continue;
        };
        let view = batch.view;
        let mut completed = false;
        for key in driver.ready.keys().cloned().collect::<Vec<_>>() {
            let joined = driver.ready.get(&key).unwrap().clone();
            let live = driver.active.get(&key).ok_or_else(|| failure("CORRELATION", "work", "Completed owner is absent"))?;
            if let Some((_, stop)) = &live.stop {
                let clock = if executors.clock.as_ref().is_some_and(|clock| clock.tracks_humans()) {
                    Some(host.flow030().humans.broker(host, pool, joined.attempt().identity()).await?)
                } else {
                    None
                };
                // Apply any earlier clock ticket first. The StopWork commit then
                // reserves this work's retirement when the run continues.
                let operation = match &clock {
                    Some(clock) => Some(clock.lock_call_settlement(host, &CancellationToken::new()).await?),
                    None => None,
                };
                stop.control().settle_joined_diagnostic(host.flow030(), pool, &joined, Some(stop), clock.as_deref()).await?;
                #[cfg(test)]
                host.flow030().operator_test_yield("supervisor.stop_retirement").await;
                if let Some(clock) = &clock {
                    clock.pump_reserved_retirement(host).await?;
                }
                drop(operation);
            } else {
                #[cfg(test)]
                host.flow030().operator_test_yield("supervisor.joined").await;
                let result = flow_work_protocol030::finish_joined_agent030(host, pool, &joined, &CancellationToken::new()).await;
                let fresh = flow::inspect_dispatch_run(host.flow030(), host, pool, owner).await?;
                let physical = fresh.flow.state.activations.iter().any(|a| a.id == key && a.physical);
                if physical && fresh.flow.state.activations.iter().any(|a| a.id == key && a.stop_effect_id.is_some()) {
                    // Keep the exact join and owner. The next pass claims and
                    // settles StopWork even when Stop won during evaluation.
                    completed = true;
                    continue;
                }
                result?;
                if physical { return Err(failure("UNCERTAIN", "work", "Joined work has no terminal controller result")); }
            }
            if executors.clock.as_ref().is_some_and(|clock| clock.tracks_humans()) && live.stop.is_none() {
                #[cfg(test)]
                host.flow030().operator_test_yield("supervisor.retirement").await;
                let broker = host.flow030().humans.broker(host, pool, joined.attempt().identity()).await?;
                let _operation = broker.operation.lock().await;
                let fresh=flow::inspect_dispatch_run(host.flow030(),host,pool,owner).await?;
                if !fresh.flow.state.stopping {broker.retire_finished(host, &key).await?;}
            }
            let live = driver.active.remove(&key).unwrap();
            driver.in_flight.remove(live.attempt.start_effect_id());
            if let Some((effect, _)) = live.stop { driver.in_flight.remove(&effect); }
            driver.ready.remove(&key);
            driver.joined.insert(key, joined);
            completed = true;
        }
        if completed { continue; }
        if !batch.exhausted && view.state.verdict.is_some() && driver.active.is_empty() && driver.calls.is_empty() && driver.steering.is_empty() {
            return Ok(());
        }
        if cancel.is_cancelled() {
            for live in driver.active.values() {
                live.cancel.cancel();
            }
            for (cancel, _, _) in driver.calls.values() { cancel.cancel(); }
            return Err(failure(
                "INTERRUPTED",
                "runtime",
                "Supervisor was cancelled after physical cleanup",
            ));
        }
        let deadline = match &executors.clock {
            Some(clock) => clock.next_wake().await?,
            None => None,
        };
        let deadline = deadline
            .into_iter()
            .chain(flow::wait::remaining(host.flow030(), &view.state))
            .chain(driver.admission.remaining())
            .min();
        tokio::select! {
            // Only a full batch needs an immediate continuation. Poll joins
            // between batches, even with a continuous supply of new Starts.
            _ = tokio::task::yield_now(), if batch.exhausted => (),
            _ = cancel.cancelled() => (),
            _ = capacity_changed.notified() => (),
            changed = wake.changed() => { changed.map_err(|_| failure("INTERRUPTED", "runtime", "Supervisor wake channel closed"))?; },
            Some((id, result)) = driver.steering.next(), if !driver.steering.is_empty() => {
                if result? { driver.in_flight.remove(&id); }
            },
            Some((key, joined)) = driver.call_joins.next(), if !driver.call_joins.is_empty() => {
                if let Some(joined) = joined? {
                    #[cfg(test)]
                    if matches!(
                        joined.end(),
                        crate::persistence::call_protocol030::CallEnd030::Returned {
                            event: crate::engine::calls::CallEvent030::ToolReturned { is_error: false, .. }
                        }
                    ) {
                        host.flow030().operator_test_yield("call.tool_returned").await;
                    }
                    let authority = crate::engine::calls::authority::NativeCallAuthority030::capture(host, owner).await?;
                    let broker = host.start_lease().await?.call_data030()?;
                    let clock = if executors.clock.as_ref().is_some_and(|clock| clock.tracks_humans()) {
                        Some(host.flow030().humans.broker(host, pool, joined.attempt().identity()).await?)
                    } else {
                        None
                    };
                    match crate::engine::calls::finish_joined_call030(
                        pool, &authority, &broker, &joined, &CancellationToken::new(),
                        clock.as_deref().map(|clock| (host, clock)),
                    ).await? {
                        crate::engine::calls::CallSettlement030::Terminal { .. } => (),
                        _ => return Err(failure("UNCERTAIN", "call", "Call completion has a diagnostic")),
                    }
                    #[cfg(test)]
                    host.flow030().operator_test_yield("call.terminal").await;
                    if let Some(clock) = clock {
                        let _operation = clock.operation.lock().await;
                        clock.pump_reserved_retirement(host).await?;
                    }
                    driver.joined_calls.insert(key.clone(), joined);
                }
                if let Some((_, effect, _)) = driver.calls.remove(&key) { driver.in_flight.remove(&effect); }
            },
            Some((key, result)) = driver.joining.next(), if !driver.joining.is_empty() => {
                let AgentJoin030 { joined, returned } = result?;
                if let Err(error) = returned {
                    if error.code == "MCP_TERMINATION_UNCERTAIN" {
                        return Err(error);
                    }
                    // An executor can lose its last work event to Stop before
                    // it sees cancellation. Preserve the physical join for
                    // StopWork. Acquire admission only after selection, since
                    // the next dispatch pass also needs that gate.
                    let fresh = flow::inspect_dispatch_run(host.flow030(), host, pool, owner).await?;
                    if !fresh.flow.state.activations.iter().any(|a| a.id == key && a.stop_effect_id.is_some()) {
                        return Err(error);
                    }
                }
                driver.ready.insert(key, joined);
            },
            _ = async { if let Some(duration) = deadline { tokio::time::sleep(duration).await; } else { std::future::pending::<()>().await; } } => {
                // The next dispatch pass arbitrates deadlines and joins.
            },
            // Safety net for native writers not yet wired to wake in lot 1.5.
            _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => (),
        }
    }
    }).catch_unwind().await.unwrap_or_else(|_| Err(failure(
        "INTERRUPTED", "runtime", "Supervisor panicked before physical cleanup",
    )));
    driver.withdraw();
    for live in driver.active.values() {
        live.cancel.cancel();
    }
    for (cancel, _, _) in driver.calls.values() {
        cancel.cancel();
    }
    let mut cleanup_error = None;
    for effect in driver.approvals.values() {
        let parent = format!("flow030:{}:{}", owner.system_start_id, effect);
        if tasks.cancel_owned(&parent).await.is_err() {
            cleanup_error.get_or_insert(failure(
                "UNCERTAIN",
                "approval",
                "Approval cleanup failed",
            ));
        }
    }
    while let Some((_, result)) = driver.call_joins.next().await {
        if let Err(error) = result {
            cleanup_error.get_or_insert(error);
        }
    }
    while let Some((_, result)) = driver.joining.next().await {
        if let Err(error) = result.and_then(|join| join.returned) {
            if error.code == ARGENTIC_STOP_CLEANUP_UNCERTAIN {
                cleanup_error = Some(error);
            } else {
                cleanup_error.get_or_insert(error);
            }
        }
    }
    while let Some((_, result)) = driver.steering.next().await {
        if let Err(error) = result {
            cleanup_error.get_or_insert(error);
        }
    }
    if matches!(&outcome, Err(error) if error.code == ARGENTIC_STOP_CLEANUP_UNCERTAIN) {
        return outcome;
    }
    if let Some(error) = cleanup_error {
        return Err(error);
    }
    outcome
}

pub(crate) mod admission;
pub(crate) mod clock;
pub(crate) mod dispatch;

mod agent;
mod registry;

#[cfg(test)]
pub(crate) use agent::{emit_work_event030, finish_agent_work030};
pub(crate) use agent::{
    native_event_emitter030, native_steer_port030, start_agent_work030, EventEmitter030,
    SteerDeliveryPort030,
};
pub use agent::{AgentExecutor030, AgentWork030, WorkEventSink030};
pub(crate) use registry::{
    spawn_recovered_supervisors030, spawn_supervisor030, RuntimeRegistry030,
};
