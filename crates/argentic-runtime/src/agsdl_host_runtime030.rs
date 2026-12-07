//! Event-driven 0.3 dispatch. Provider futures and physical joins never run in
//! the supervisor's dispatch pass. The existing controller owns result policy.
use crate::agsdl_host_diagnostics030::{self as diagnostics, Stage};
use crate::{
    agsdl_host::HostState,
    agsdl_host_dispatch030::{self as dispatch, JoinedOwnedAgent030, SourceOwnership030},
    agsdl_host_flow030::{self as flow, FlowWorkAttempt030, NativeDispatchInspection030},
    agsdl_host_work_admission030::{
        prepare_effective_agent_work030, AttestedWorkPolicy030, PolicyLeases030,
        PreparedEffectiveAgentWork030,
    },
    host::HostContext,
    persistence::{
        dto::{EngineContext, EngineOwner},
        failure,
        flow030::{FlowEffect030, FlowEffectKind030, PrepareRef030, Producer030},
        flow_store030::DispatchView030,
        flow_work_protocol030,
        start030::StartCapture030,
        work_dto030::{NativeCall030, ProtocolDecision030, ProtocolEvent030},
        Result,
    },
    tasks::{OwnedOperation030, StreamTasks},
};
use futures::{future::BoxFuture, stream::FuturesUnordered, FutureExt, StreamExt};
use serde_json::Value;
use sqlx::{Connection, SqlitePool};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

pub trait AgentExecutor030: Send + Sync {
    fn supports_operator_hold(&self) -> bool {
        false
    }
    /// Local preparation only. No provider IO while configuration leases live.
    fn prepare(&self, work: PreparedEffectiveAgentWork030) -> Result<AttestedWorkPolicy030>;
    /// Return only after native resources have ended or have been attached to
    /// StreamTasks cleanups. turnEnded is logical, never physical evidence.
    fn run(
        &self,
        work: AgentWork030,
        events: WorkEventSink030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<()>>;
}

pub struct AgentWork030 {
    pub attempt: FlowWorkAttempt030,
    pub capture: StartCapture030,
    pub effect: FlowEffect030,
    pub policy: crate::permissions::EffectivePolicy,
    pub plan_lock: Option<Arc<crate::harness::NativePlanLock030>>,
    pub tasks: StreamTasks,
    pub steer: crate::agsdl_host_steer030::SteerInbox030,
    pub operator: flow::operator030::AgentOperator030,
}

pub(crate) type EventWriter030 = Arc<
    dyn Fn(
            FlowWorkAttempt030,
            String,
            Value,
            CancellationToken,
        ) -> BoxFuture<'static, Result<ProtocolDecision030>>
        + Send
        + Sync,
>;

pub(crate) type CompletionPort030 = Arc<
    dyn Fn(
            FlowWorkAttempt030,
            crate::persistence::work_dto030::CheckRequest030,
            CancellationToken,
        ) -> BoxFuture<'static, Result<Value>>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub(crate) struct EventEmitter030 {
    pub event: EventWriter030,
    pub check: CompletionPort030,
}

/// The host supplies admission and persistence; dispatch only owns the future.
pub(crate) type SteerDeliveryPort030 = Arc<
    dyn Fn(
            FlowEffect030,
            Option<(
                FlowWorkAttempt030,
                crate::agsdl_host_steer030::SteerSender030,
            )>,
            bool,
        ) -> BoxFuture<'static, Result<bool>>
        + Send
        + Sync,
>;

/// Bound to one admitted attempt. Adapters cannot forge a physicalEnded event;
/// finish_agent_work030 obtains that fact from the native ownership registry.
#[derive(Clone)]
pub struct WorkEventSink030 {
    attempt: FlowWorkAttempt030,
    emitter: EventEmitter030,
    sequence: Arc<AtomicU64>,
    serial: Arc<tokio::sync::Mutex<()>>,
}
impl WorkEventSink030 {
    pub async fn emit(
        &self,
        body: Value,
        cancel: &CancellationToken,
    ) -> Result<ProtocolDecision030> {
        let stage = if body.get("kind").and_then(Value::as_str) == Some("submit") {
            Stage::WorkSubmit
        } else {
            Stage::WorkEvent
        };
        if body.get("kind").and_then(Value::as_str) == Some("physicalEnded") {
            return diagnostics::at(
                &self.attempt,
                stage,
                Err(failure(
                    "AUTHORITY",
                    "work",
                    "Physical end requires a native join",
                )),
            );
        }
        let decision = {
            let _serial = self.serial.lock().await;
            let label = format!("event-{}", self.sequence.fetch_add(1, Ordering::Relaxed));
            diagnostics::at(
                &self.attempt,
                stage,
                (self.emitter.event)(self.attempt.clone(), label, body, cancel.clone()).await,
            )?
        };
        if let Some(check) = &decision.check {
            // Effect IO must not hold the event serializer. Stop and machine
            // deadlines need to commit while the owned check is still running.
            let completed = diagnostics::at(
                &self.attempt,
                Stage::WorkCheck,
                (self.emitter.check)(self.attempt.clone(), check.clone(), cancel.clone()).await,
            )?;
            return Box::pin(self.emit(completed, cancel)).await;
        }
        Ok(decision)
    }
}

pub(crate) fn native_event_emitter030(
    app: HostState,
    pool: SqlitePool,
    config: HostContext,
    tasks: StreamTasks,
    project: String,
) -> EventEmitter030 {
    let (check_app, check_pool, check_config, check_tasks, check_project) = (
        app.clone(),
        pool.clone(),
        config.clone(),
        tasks.clone(),
        project.clone(),
    );
    EventEmitter030 {
        event: Arc::new(move |attempt, label, body, cancel| {
            let (app, pool, config, tasks, project) = (
                app.clone(),
                pool.clone(),
                config.clone(),
                tasks.clone(),
                project.clone(),
            );
            Box::pin(async move {
                let host = app.clone();
                emit_work_event030(
                    &host, &pool, &config, &tasks, &attempt, &project, &label, body, &cancel,
                )
                .await
            })
        }),
        check: Arc::new(move |attempt, check, cancel| {
            let (app, pool, config, tasks, project) = (
                check_app.clone(),
                check_pool.clone(),
                check_config.clone(),
                check_tasks.clone(),
                check_project.clone(),
            );
            Box::pin(async move {
                let host = app.clone();
                crate::agsdl_host_completion030::execute(
                    &host, &pool, &config, &tasks, &attempt, &project, &check, &cancel,
                )
                .await
            })
        }),
    }
}

/// Native binding for the port, alongside the existing work-event binding.
/// Delivery must continue independently while the supervisor reads or ticks:
/// its admission lock is released only after the consumer acknowledgment.
pub(crate) fn native_steer_port030(
    app: Option<HostState>,
    pool: SqlitePool,
) -> SteerDeliveryPort030 {
    Arc::new(move |effect, recipient, starts_allowed| {
        let (app, pool) = (app.clone(), pool.clone());
        let task = tokio::spawn(async move {
            let app = app.ok_or_else(|| {
                failure("HOST_CAPABILITY", "delivery", "Host application is absent")
            })?;
            let host = app.clone();
            let Some(claim) = flow::claim_expected_with_start_capacity(
                host.flow030(),
                &host,
                &pool,
                &effect.identity,
                &effect.id,
                starts_allowed,
            )
            .await?
            else {
                return Ok(true);
            };
            match recipient.as_ref() {
                Some((attempt, sender)) => claim.deliver_steer030(attempt, sender).await,
                None => claim.resolve_steer030(None).await,
            }
        });
        Box::pin(async move {
            task.await
                .map_err(|_| failure("UNCERTAIN", "delivery", "Steer task was lost"))?
        })
    })
}

pub(crate) struct StartedAgent030 {
    pub steer: crate::agsdl_host_steer030::SteerSender030,
    pub timeout: CancellationToken,
    pub attempt: FlowWorkAttempt030,
    pub cancel: CancellationToken,
    returned: watch::Receiver<Option<Result<()>>>,
    operator: watch::Sender<Option<String>>,
    parked: Arc<AtomicBool>,
}
impl StartedAgent030 {
    async fn returned(&mut self) -> Result<()> {
        loop {
            if let Some(result) = self.returned.borrow_and_update().clone() {
                return result;
            }
            self.returned
                .changed()
                .await
                .map_err(|_| failure("INTERRUPTED", "work", "Executor completion was lost"))?;
        }
    }
}

/// Prepare outside SQL admission, then release only the acknowledged handoff.
/// The factory records the attempt synchronously; it never waits on an agent.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_agent_work030(
    host: &HostState,
    pool: &SqlitePool,
    config: &HostContext,
    tasks: &StreamTasks,
    owner: &EngineOwner,
    effect: &FlowEffect030,
    executor_for: impl FnOnce(&PreparedEffectiveAgentWork030) -> Result<Arc<dyn AgentExecutor030>>,
    emitter: EventEmitter030,
    cancel: CancellationToken,
    clock_ready: Option<tokio::sync::oneshot::Receiver<()>>,
) -> Result<StartedAgent030> {
    let inspection = flow::inspect_dispatch_run(host.flow030(), host, pool, owner).await?;
    let prepared = prepare_effective_agent_work030(config, &inspection, effect).await?;
    let executor = executor_for(&prepared)?;
    let effective = prepared.policy().clone();
    let policy = executor.prepare(prepared)?;
    let plan_lock = policy.plan_lock();
    let claim = flow::claim_expected(host.flow030(), host, pool, &effect.identity, &effect.id)
        .await?
        .ok_or_else(|| failure("STALE_REFERENCE", "work", "Expected agent start changed"))?;
    if claim.effect() != effect {
        return Err(failure(
            "CORRELATION",
            "work",
            "Claimed agent start differs",
        ));
    }
    let (steer, inbox) = crate::agsdl_host_steer030::channel030();
    let (returned, receiver) = watch::channel(None);
    let (operator, commands) = watch::channel(None);
    let parked = Arc::new(AtomicBool::new(false));
    let operator_parked = parked.clone();
    let operator_host = host.clone();
    let operator_pool = pool.clone();
    #[cfg(test)]
    let test_host = host.clone();
    let mut started = None;
    let work_cancel = cancel.clone();
    let timeout = CancellationToken::new();
    let work_timeout = timeout.clone();
    let effect = effect.clone();
    let tasks_owned = tasks.clone();
    claim
        .handoff_agent(tasks, policy, |attempt| {
            started = Some(attempt.clone());
            let events = WorkEventSink030 {
                attempt: attempt.clone(),
                emitter,
                sequence: Arc::new(AtomicU64::new(0)),
                serial: Default::default(),
            };
            let work = AgentWork030 {
                operator: flow::operator030::AgentOperator030::new(
                    operator_host, operator_pool, attempt.clone(), commands, operator_parked,
                ),
                attempt,
                capture: inspection.capture,
                effect,
                policy: effective,
                plan_lock,
                tasks: tasks_owned,
                steer: inbox,
            };
            async move {
                if let Some(ready) = clock_ready {
                    if ready.await.is_err() {
                        returned.send_replace(Some(Ok(())));
                        return;
                    }
                }
                let running = executor.run(work, events.clone(), work_cancel.clone());
                tokio::pin!(running);
                let result = tokio::select! {
                    biased;
                    _ = work_timeout.cancelled() => {
                        // This branch runs inside the native owned parent. The
                        // controller records TIMEOUT before provider cleanup.
                        let stopping = events.emit(serde_json::json!({"kind":"stop","reason":"TIMEOUT"}), &CancellationToken::new()).await;
                        work_cancel.cancel();
                        let result = running.await;
                        stopping.and(result)
                    }
                    result = &mut running => result,
                };
                if let Err(error) = &result {
                    if error.code == "MCP_TERMINATION_UNCERTAIN" {
                        returned.send_replace(Some(Err(error.clone())));
                        return;
                    }
                    if !work_cancel.is_cancelled() {
                        // A fixed diagnostic is independent of the work protocol's
                        // closed failure enum. No raw provider fields are emitted.
                        diagnostics::report(diagnostics::entry(&events.attempt, error));
                        let reason = if error.code == "TIMEOUT" && error.pointer == "clock" {
                            "TIMEOUT"
                        } else {
                            "AGENT_FAILED"
                        };
                        let failure = events
                            .emit(
                                serde_json::json!({"kind":"stop","reason":reason}),
                                &CancellationToken::new(),
                            )
                            .await;
                        if let Err(error) = diagnostics::at(&events.attempt, Stage::ExecutorStop, failure) {
                            #[cfg(test)]
                            test_host.flow030().operator_test_yield("work.failure.rejected").await;
                            returned.send_replace(Some(Err(error)));
                            return;
                        }
                    }
                }
                returned.send_replace(Some(Ok(())));
            }
        })
        .await?;
    Ok(StartedAgent030 {
        steer,
        timeout,
        attempt: started
            .ok_or_else(|| failure("INTERRUPTED", "work", "Owned attempt was not constructed"))?,
        cancel,
        returned: receiver,
        operator,
        parked,
    })
}

#[cfg(test)]
pub(crate) async fn finish_agent_work030(
    host: &HostState,
    pool: &SqlitePool,
    tasks: &StreamTasks,
    attempt: &FlowWorkAttempt030,
    cancel: &CancellationToken,
) -> Result<JoinedOwnedAgent030> {
    let joined = dispatch::join_owned_agent030(tasks, attempt).await?;
    flow_work_protocol030::finish_joined_agent030(host, pool, &joined, cancel).await?;
    Ok(joined)
}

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
    fn starts_allowed(&self) -> bool {
        true
    }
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

pub(crate) fn next_effect030(
    inspection: &NativeDispatchInspection030,
    owns: impl Fn(&str) -> bool,
    starts_allowed: bool,
) -> Result<Option<FlowEffect030>> {
    let mut next = None;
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
                    && flow::dispatch_eligible(&inspection.flow, &effect, starts_allowed) =>
            {
                if next.is_none() {
                    next = Some(effect);
                }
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
    Ok(next)
}

pub(crate) async fn drain_effects030(
    host: &HostState,
    pool: &SqlitePool,
    tasks: &StreamTasks,
    owner: &EngineOwner,
    driver: &mut dyn EffectDriver030,
    cancel: &CancellationToken,
) -> Result<Option<DispatchView030>> {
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
            return Ok(None);
        }
        driver.before_pass().await?;
        let inspection = flow::inspect_dispatch_run(host.flow030(), host, pool, owner).await?;
        if !inspection.flow.state.stopping && driver.unpark_pending() {
            return Ok(Some(inspection.flow));
        }
        let starts_allowed = driver.starts_allowed();
        let Some(effect) =
            next_effect030(&inspection, |id| driver.owns_effect(id), starts_allowed)?
        else {
            return Ok(Some(inspection.flow));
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
                    starts_allowed,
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
        .map(|value| Some(value.flow))
}

/// Host extensions must start their work and return promptly. They own their
/// physical completion and wake the registry when native state changes.
pub(crate) trait HostExecutor030: Send + Sync {
    fn start(
        &self,
        app: HostState,
        inspection: NativeDispatchInspection030,
        effect: FlowEffect030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<Option<crate::agsdl_host_call_executor030::StartedCall030>>>;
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

struct ActiveSupervisor030 {
    wake: watch::Sender<u64>,
    cancel: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
    reservation_error: Option<crate::persistence::dto::EngineFailure>,
    dispatch: Arc<tokio::sync::Mutex<()>>,
    supports_operator_hold: bool,
    capacity: Option<OwnedSemaphorePermit>,
}

enum SupervisorHandle030 {
    Active(Box<ActiveSupervisor030>),
    Finished {
        outcome: std::result::Result<(), Box<crate::persistence::dto::EngineFailure>>,
        supports_operator_hold: bool,
        _uncertain_capacity: Option<OwnedSemaphorePermit>,
    },
}

pub(crate) struct SupervisorDispatch030 {
    pub lock: Option<Arc<tokio::sync::Mutex<()>>>,
    pub supports_operator_hold: bool,
}

#[derive(Default)]
pub(crate) struct RuntimeRegistry030 {
    handles: Mutex<BTreeMap<String, SupervisorHandle030>>,
    capacity: OnceLock<Arc<Semaphore>>,
}
impl RuntimeRegistry030 {
    pub(crate) fn set_max_active_runs(&self, limit: u32) -> Result<()> {
        let slots = limit as usize;
        if slots > Semaphore::MAX_PERMITS {
            return Err(failure(
                "INPUT_LIMIT",
                "maxActiveRuns",
                "Run limit exceeds host capacity",
            ));
        }
        let handles = self.handles.lock().map_err(|_| registry_unavailable())?;
        if !handles.is_empty() || self.capacity.set(Arc::new(Semaphore::new(slots))).is_err() {
            return Err(failure(
                "CORRELATION",
                "maxActiveRuns",
                "Run limit must be configured once before the first reservation",
            ));
        }
        Ok(())
    }

    pub(crate) fn check_active_capacity(&self) -> Result<()> {
        if self
            .capacity
            .get()
            .is_some_and(|capacity| capacity.available_permits() == 0)
        {
            return Err(run_capacity_exhausted());
        }
        Ok(())
    }

    pub(crate) fn is_registered(&self, system: &str) -> Result<bool> {
        self.handles
            .lock()
            .map(|handles| handles.contains_key(system))
            .map_err(|_| registry_unavailable())
    }
    pub(crate) fn has_task(&self, system: &str) -> Result<bool> {
        let handles = self.handles.lock().map_err(|_| registry_unavailable())?;
        Ok(
            matches!(handles.get(system), Some(SupervisorHandle030::Active(handle)) if handle.task.is_some()),
        )
    }
    pub(crate) fn reserve(&self, system: &str) -> Result<()> {
        let mut handles = self.handles.lock().map_err(|_| registry_unavailable())?;
        if handles.contains_key(system) {
            return Err(failure(
                "CORRELATION",
                "runtime",
                "Run already has a supervisor",
            ));
        }
        let capacity = self
            .capacity
            .get()
            .map(|slots| {
                slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| run_capacity_exhausted())
            })
            .transpose()?;
        let (wake, _) = watch::channel(0);
        handles.insert(
            system.into(),
            SupervisorHandle030::Active(Box::new(ActiveSupervisor030 {
                wake,
                cancel: CancellationToken::new(),
                task: None,
                reservation_error: None,
                dispatch: Arc::new(tokio::sync::Mutex::new(())),
                supports_operator_hold: false,
                capacity,
            })),
        );
        Ok(())
    }
    pub(crate) fn resume_start_reservation(&self, system: &str) -> Result<()> {
        let unavailable = || {
            failure(
                "RUNTIME_UNAVAILABLE",
                "runtime",
                "Start reservation is unavailable",
            )
        };
        let mut handles = self.handles.lock().map_err(|_| unavailable())?;
        let Some(SupervisorHandle030::Active(handle)) = handles.get_mut(system) else {
            return Err(unavailable());
        };
        if handle.task.is_some() || handle.reservation_error.is_none() {
            return Err(unavailable());
        }
        handle.reservation_error = None;
        Ok(())
    }

    pub(crate) fn fail_reservation(
        &self,
        system: &str,
        error: crate::persistence::dto::EngineFailure,
    ) {
        if let Ok(mut handles) = self.handles.lock() {
            if let Some(SupervisorHandle030::Active(handle)) = handles.get_mut(system) {
                if handle.task.is_none() && handle.reservation_error.is_none() {
                    handle.reservation_error = Some(error);
                    handle
                        .wake
                        .send_modify(|revision| *revision = revision.wrapping_add(1));
                }
            }
        }
    }

    /// Only after a settled rollback or a durable interruption before attachment.
    pub(crate) fn release_unattached_capacity(&self, system: &str) {
        if let Ok(mut handles) = self.handles.lock() {
            if let Some(SupervisorHandle030::Active(handle)) = handles.get_mut(system) {
                if handle.task.is_none() && handle.reservation_error.is_some() {
                    handle.capacity = None;
                }
            }
        }
    }

    pub(crate) fn dispatcher(&self, system: &str) -> Option<SupervisorDispatch030> {
        let handles = self.handles.lock().ok()?;
        Some(match handles.get(system)? {
            SupervisorHandle030::Active(handle) => SupervisorDispatch030 {
                lock: Some(handle.dispatch.clone()),
                supports_operator_hold: handle.supports_operator_hold,
            },
            // Operator retries can still read their durable receipts after the supervisor ends.
            SupervisorHandle030::Finished {
                supports_operator_hold,
                ..
            } => SupervisorDispatch030 {
                lock: None,
                supports_operator_hold: *supports_operator_hold,
            },
        })
    }
    pub(crate) fn wake(&self, system: &str) {
        if let Ok(handles) = self.handles.lock() {
            if let Some(SupervisorHandle030::Active(handle)) = handles.get(system) {
                handle
                    .wake
                    .send_modify(|revision| *revision = revision.wrapping_add(1));
            }
        }
    }
    #[cfg(all(test, unix))]
    pub(crate) fn cancel(&self, system: &str) {
        if let Ok(handles) = self.handles.lock() {
            if let Some(SupervisorHandle030::Active(handle)) = handles.get(system) {
                handle.cancel.cancel();
            }
        }
    }
    pub(crate) async fn wait(&self, system: &str) -> Result<()> {
        let mut wake = {
            let handles = self.handles.lock().map_err(|_| registry_unavailable())?;
            match handles.get(system) {
                Some(SupervisorHandle030::Active(handle)) => handle.wake.subscribe(),
                Some(SupervisorHandle030::Finished { outcome, .. }) => {
                    return outcome.as_ref().copied().map_err(|error| (**error).clone());
                }
                None => {
                    return Err(failure(
                        "RUNTIME_UNAVAILABLE",
                        "runtime",
                        "Run supervisor is unavailable",
                    ));
                }
            }
        };
        loop {
            wake.borrow_and_update();
            if let Some(outcome) = self.outcome(system) {
                return outcome;
            }
            if wake.changed().await.is_err() {
                // Completion can close the channel just after the previous outcome read.
                return self.outcome(system).unwrap_or_else(|| {
                    Err(failure(
                        "INTERRUPTED",
                        "runtime",
                        "Supervisor wake channel closed",
                    ))
                });
            }
        }
    }
    #[cfg(test)]
    pub(crate) async fn crash_operator_fixture(&self, system: &str) {
        let task = {
            let mut handles = self.handles.lock().unwrap();
            let Some(SupervisorHandle030::Active(handle)) = handles.get_mut(system) else {
                panic!("expected an active supervisor");
            };
            handle.task.take().unwrap()
        };
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    pub(crate) fn mcp_termination_uncertain(&self, system: &str) -> bool {
        self.outcome(system).is_some_and(|outcome| {
            outcome.is_err_and(|error| error.code == "MCP_TERMINATION_UNCERTAIN")
        })
    }

    pub(crate) fn outcome(&self, system: &str) -> Option<Result<()>> {
        match self.handles.lock().ok()?.get(system)? {
            SupervisorHandle030::Active(handle) => handle.reservation_error.clone().map(Err),
            SupervisorHandle030::Finished { outcome, .. } => {
                Some(outcome.as_ref().copied().map_err(|error| (**error).clone()))
            }
        }
    }
}

fn run_capacity_exhausted() -> crate::persistence::dto::EngineFailure {
    failure("RUN_CAPACITY", "start", "Active run capacity is exhausted")
}

fn registry_unavailable() -> crate::persistence::dto::EngineFailure {
    failure(
        "RUNTIME_UNAVAILABLE",
        "runtime",
        "Supervisor registry is unavailable",
    )
}

struct LiveAgent030 {
    steer: crate::agsdl_host_steer030::SteerSender030,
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
    active: BTreeMap<String, LiveAgent030>,
    joining: FuturesUnordered<BoxFuture<'a, (String, Result<AgentJoin030>)>>,
    joined: BTreeMap<String, JoinedOwnedAgent030>,
    ready: BTreeMap<String, JoinedOwnedAgent030>,
    approvals: BTreeMap<String, String>,
    calls: BTreeMap<String, (CancellationToken, String, CancellationToken)>,
    call_joins: FuturesUnordered<
        BoxFuture<
            'a,
            (
                String,
                Result<Option<crate::agsdl_host_calls030::JoinedCall030>>,
            ),
        >,
    >,
    joined_calls: BTreeMap<String, crate::agsdl_host_calls030::JoinedCall030>,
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
            let _admission = self.host.admission_lock().lock_owned().await;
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
    fn starts_allowed(&self) -> bool {
        self.config.max_active_work_per_run.is_none_or(|limit| {
            self.active.len() + self.calls.len() + self.approvals.len() < limit.get() as usize
        })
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
            let mut started = start_agent_work030(
                self.host,
                self.pool,
                self.config,
                self.tasks,
                self.owner,
                &effect,
                |prepared| {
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
            if tracks_humans {
                let broker = self
                    .host
                    .flow030()
                    .humans
                    .broker(self.host, self.pool, &inspection.capture.identity)
                    .await?;
                let _operation = broker.operation.lock().await;
                let admitted = async {
                    broker.admit_agent(self.host, &started.attempt).await?;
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
                let joined = dispatch::join_owned_agent030(tasks, &started.attempt).await;
                (key, joined.map(|joined| AgentJoin030 { joined, returned }))
            }));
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
            let future = (self.steer_delivery)(effect.clone(), recipient, self.starts_allowed());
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
            let starts_allowed = self.starts_allowed();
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
                    starts_allowed,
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
                    starts_allowed,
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
                starts_allowed,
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
        _reference: &PrepareRef030,
        producer: &Producer030,
    ) -> SourceOwnership030<'a> {
        // A compose owns the selected route, but its body's actual producer
        // owns the physical work. Never substitute the wrapper's activation.
        if let Some(joined) = self.joined_calls.get(&producer.activation_id) {
            SourceOwnership030::Call(joined)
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

/// Called by the start integration in lot 1.5. Registration precedes both the
/// first revision read and the spawn, so concurrent validated events persist.
pub(crate) fn spawn_supervisor030(
    app: HostState,
    pool: SqlitePool,
    config: HostContext,
    tasks: StreamTasks,
    owner: EngineOwner,
    executors: Executors030,
) -> Result<()> {
    let host = app.clone();
    let mut handles = host
        .flow030()
        .supervisors
        .handles
        .lock()
        .map_err(|_| registry_unavailable())?;
    let handle = handles.get_mut(&owner.system_start_id).ok_or_else(|| {
        failure(
            "RUNTIME_UNAVAILABLE",
            "runtime",
            "Supervisor reservation is unavailable",
        )
    })?;
    let already_attached = || failure("CORRELATION", "runtime", "Run already has a supervisor");
    let SupervisorHandle030::Active(handle) = handle else {
        return Err(already_attached());
    };
    if handle.task.is_some() || handle.reservation_error.is_some() {
        return Err(already_attached());
    }
    handle.supports_operator_hold = executors
        .agents
        .values()
        .all(|executor| executor.supports_operator_hold());
    let receiver = handle.wake.subscribe();
    let supports_operator_hold = handle.supports_operator_hold;
    let (task_app, system, task_cancel) = (
        app.clone(),
        owner.system_start_id.clone(),
        handle.cancel.clone(),
    );
    let task = tokio::spawn(async move {
        let host = task_app.clone();
        let outcome = supervise030(
            &task_app,
            &host,
            &pool,
            &config,
            &tasks,
            &owner,
            &executors,
            receiver,
            &task_cancel,
        )
        .await;
        if outcome.is_err() {
            if let Err(error) = flow::interrupt_run030(&pool, &system).await {
                tracing::error!("Failed to mark interrupted execution: {}", error.message);
            }
        }
        #[cfg(test)]
        host.flow030()
            .operator_test_yield("supervisor.finish")
            .await;
        if let Ok(mut handles) = host.flow030().supervisors.handles.lock() {
            if let Some(handle) = handles.get_mut(&system) {
                let SupervisorHandle030::Active(active) = handle else {
                    return;
                };
                // An error may leave physical work unconfirmed. Keep capacity
                // charged for this host even after fencing the durable owner.
                let uncertain_capacity = if outcome.is_err() {
                    active.capacity.take()
                } else {
                    None
                };
                *handle = SupervisorHandle030::Finished {
                    outcome: outcome.map_err(Box::new),
                    supports_operator_hold,
                    _uncertain_capacity: uncertain_capacity,
                };
            }
        };
    });
    handle.task = Some(task);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn supervise030(
    app: &HostState,
    host: &HostState,
    pool: &SqlitePool,
    config: &HostContext,
    tasks: &StreamTasks,
    owner: &EngineOwner,
    executors: &Executors030,
    wake: watch::Receiver<u64>,
    cancel: &CancellationToken,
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
    supervise_with_emitter030(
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
    )
    .await
}

#[allow(clippy::too_many_arguments)]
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
        app, host, pool, config, tasks, owner, executors, wake, cancel, emitter, None,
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
) -> Result<()> {
    let mut driver = NativeDriver030 {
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
        steer_delivery: steer_port
            .unwrap_or_else(|| native_steer_port030(app.cloned(), pool.clone())),
        steering: FuturesUnordered::new(),
        in_flight: BTreeSet::new(),
    };
    // Keep the driver outside the unwind boundary so panic follows the same
    // cooperative cancellation and physical joins as an ordinary dispatch error.
    let outcome = std::panic::AssertUnwindSafe(async {
    loop {
        // Subscribe/mark observed BEFORE reading state. A wake during the read
        // remains unseen and changed() returns immediately on the next select.
        wake.borrow_and_update();
        let Some(view) = drain_effects030(
            host,
            pool,
            tasks,
            owner,
            &mut driver,
            &CancellationToken::new(),
        )
        .await? else {
            tokio::select! {
                _ = cancel.cancelled() => return Err(failure("INTERRUPTED", "runtime", "Supervisor was cancelled")),
                changed = wake.changed() => changed.map_err(|_| failure("INTERRUPTED", "runtime", "Supervisor wake channel closed"))?,
            }
            continue;
        };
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
        if view.state.verdict.is_some() && driver.active.is_empty() && driver.calls.is_empty() && driver.steering.is_empty() {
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
        if !driver.unpark_pending() && view.effects.iter().any(|row| {
            row["status"] == "pending"
                && serde_json::from_value::<FlowEffect030>(row["effect"].clone()).is_ok_and(
                    |effect| {
                        !driver.in_flight.contains(&effect.id) && flow::dispatch_eligible(&view, &effect, driver.starts_allowed())
                    },
                )
        }) {
            tokio::task::yield_now().await;
            continue;
        }
        let deadline = match &executors.clock {
            Some(clock) => clock.next_wake().await?,
            None => None,
        };
        tokio::select! {
            _ = cancel.cancelled() => (),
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
                            event: crate::agsdl_host_calls030::CallEvent030::ToolReturned { is_error: false, .. }
                        }
                    ) {
                        host.flow030().operator_test_yield("call.tool_returned").await;
                    }
                    let authority = crate::agsdl_host_call_authority030::NativeCallAuthority030::capture(host, owner).await?;
                    let broker = host.start_lease().await?.call_data030()?;
                    let clock = if executors.clock.as_ref().is_some_and(|clock| clock.tracks_humans()) {
                        Some(host.flow030().humans.broker(host, pool, joined.attempt().identity()).await?)
                    } else {
                        None
                    };
                    match crate::agsdl_host_calls030::finish_joined_call030(
                        pool, &authority, &broker, &joined, &CancellationToken::new(),
                        clock.as_deref().map(|clock| (host, clock)),
                    ).await? {
                        crate::agsdl_host_calls030::CallSettlement030::Terminal { .. } => (),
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
            cleanup_error.get_or_insert(error);
        }
    }
    while let Some((_, result)) = driver.steering.next().await {
        if let Err(error) = result {
            cleanup_error.get_or_insert(error);
        }
    }
    if let Some(error) = cleanup_error {
        return Err(error);
    }
    outcome
}

#[allow(
    clippy::too_many_arguments,
    reason = "The event binds explicit host, attempt, project and cancellation inputs"
)]
pub(crate) async fn emit_work_event030(
    host: &HostState,
    pool: &SqlitePool,
    config: &HostContext,
    tasks: &StreamTasks,
    attempt: &FlowWorkAttempt030,
    project_id: &str,
    label: &str,
    body: serde_json::Value,
    cancelled: &CancellationToken,
) -> Result<ProtocolDecision030> {
    let policies = PolicyLeases030::acquire(config, project_id).await?;
    let lease = host.start_lease().await?;
    let gate = host.admission_lock().lock_owned().await;
    flow::reconcile_admission030(host.flow030(), pool, &lease, attempt.identity()).await?;
    let parent = format!(
        "flow030:{}:{}",
        attempt.identity().system_start_id,
        attempt.start_effect_id()
    );
    tasks
        .verify_agent_scope030(&parent, attempt)
        .map_err(|_| failure("AUTHORITY", "work", "Owned agent parent is unavailable"))?;
    let mut db = pool.acquire().await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    let (raw_context, contract_json, options_json): (String, String, String) = sqlx::query_as("SELECT context_json,contract_json,options_json FROM engine_flow030_work_admissions WHERE system_id=? AND invocation_id=? AND activation_id=?")
        .bind(&attempt.identity().system_start_id).bind(&attempt.identity().flow_invocation_id)
        .bind(&attempt.work().activation_id).fetch_one(&mut *tx).await?;
    let context: EngineContext = serde_json::from_str(&raw_context)?;
    let current: Option<(String, String)> = sqlx::query_as("SELECT revision,state_json FROM engine_flow030_work_state WHERE system_id=? AND invocation_id=? AND activation_id=?")
        .bind(&attempt.identity().system_start_id).bind(&attempt.identity().flow_invocation_id)
        .bind(&attempt.work().activation_id).fetch_optional(&mut *tx).await?;
    let (revision, state_json) = current.unzip();
    let event_id = format!("work:{}:{}", attempt.provider_attempt_id(), label);
    let envelope = |body: &serde_json::Value| {
        serde_json::json!({"eventId":event_id,"owner":{
        "systemStartId":attempt.work().system_start_id,"activationId":attempt.work().activation_id,
        "agentInstanceId":attempt.work().agent_instance_id,"ownerEpoch":attempt.owner().owner_epoch},"event":body}).to_string()
    };
    let mut event_json = envelope(&body);
    // An event the work journal cannot hold without a later transition
    // exceeding the work transport (a large submission after others filled
    // the journal) is not given to the controller. The work stops with
    // OUTPUT_LIMIT instead and fails, so its step's error handling applies.
    // Every transition input also carries the admitted context, contract and
    // options.
    if !argentic_core::work_event_fits(
        state_json
            .as_deref()
            .unwrap_or(flow_work_protocol030::EMPTY_JOURNAL),
        &event_json,
        argentic_core::work_envelope_bytes(&raw_context, &contract_json, &options_json),
    ) {
        event_json = envelope(&serde_json::json!({"kind":"stop","reason":"OUTPUT_LIMIT"}));
    }
    let input = ProtocolEvent030 {
        context: context.clone(),
        event_id: event_id.clone(),
        expected_revision: revision.unwrap_or_else(|| "0".into()),
        event_json: event_json.clone(),
        native_call: Some(NativeCall030 {
            provider_attempt_id: attempt.provider_attempt_id().into(),
            native_call_id: event_id.clone(),
        }),
        control: false,
    };
    let operation = OwnedOperation030 {
        identity: attempt.identity().clone(),
        context,
        generation: attempt.generation().into(),
        agent: attempt.agent().into(),
        provider_attempt_id: attempt.provider_attempt_id().into(),
        operation_id: event_id,
        method: "agent/event".into(),
        request_json: event_json,
    };
    lease.ensure_live()?;
    tx.rollback().await?;
    let permit = lease.attach_owned_operation030(tasks, &parent, operation)?;
    drop(db);
    drop(gate);
    drop(lease);
    flow_work_protocol030::transition_owned_agent030(
        host, pool, attempt, &input, permit, policies, cancelled,
    )
    .await
}

#[cfg(test)]
mod attachment_tests {
    use super::*;

    #[tokio::test]
    async fn diagnostic_work_event_submission_and_check_keep_their_original_errors() {
        for kind in ["visibleText", "submit", "check"] {
            let sink = WorkEventSink030 {
                attempt: FlowWorkAttempt030::registry_fixture030("diagnostic-work"),
                sequence: Default::default(),
                serial: Default::default(),
                emitter: EventEmitter030 {
                    event: Arc::new(move |_, _, _, _| {
                        Box::pin(async move {
                            if kind == "check" {
                                Ok(ProtocolDecision030 {
                                    state_json: "{}".into(),
                                    receipt_json: "{}".into(),
                                    check: Some(crate::persistence::work_dto030::CheckRequest030 {
                                        check_id: "check".into(),
                                        invocation_json: "{}".into(),
                                    }),
                                })
                            } else {
                                Err(sqlx::Error::RowNotFound.into())
                            }
                        })
                    }),
                    check: Arc::new(|_, _, _| {
                        Box::pin(async { Err(sqlx::Error::RowNotFound.into()) })
                    }),
                },
            };
            let error = sink
                .emit(serde_json::json!({"kind":kind}), &CancellationToken::new())
                .await
                .unwrap_err();
            assert_eq!(error.code, "STORAGE");
            assert_eq!(diagnostics::fixed_code(&error), "ENGINE_STORAGE");
        }
    }

    #[tokio::test]
    async fn stop_waits_for_a_reserved_supervisor_and_observes_attachment_failure() {
        let registry = Arc::new(RuntimeRegistry030::default());
        registry.reserve("run").unwrap();
        let waiting = {
            let registry = registry.clone();
            tokio::spawn(async move { registry.wait("run").await })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        registry.fail_reservation(
            "run",
            failure("INTERRUPTED", "runtime", "attachment failed"),
        );
        assert_eq!(waiting.await.unwrap().unwrap_err().code, "INTERRUPTED");
    }
}
