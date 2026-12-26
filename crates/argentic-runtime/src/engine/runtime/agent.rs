//! Executor-facing work and event APIs, with native admission and event persistence.

#[cfg(test)]
use super::dispatch::{self, JoinedOwnedAgent030};
use super::flow;
use crate::engine::{
    diagnostics::{self, Stage},
    flow::FlowWorkAttempt030,
    host::HostState,
    work::admission::{
        prepare_effective_agent_work030, AttestedWorkPolicy030, PolicyLeases030,
        PreparedEffectiveAgentWork030,
    },
};
use crate::{
    host::HostContext,
    persistence::{
        dto::{EngineContext, EngineOwner},
        failure,
        flow030::FlowEffect030,
        flow_work_protocol030,
        start030::StartCapture030,
        work_dto030::{NativeCall030, ProtocolDecision030, ProtocolEvent030},
        Result,
    },
    tasks::{OwnedOperation030, StreamTasks},
};
use futures::future::BoxFuture;
use serde_json::Value;
use sqlx::{Connection, SqlitePool};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub trait AgentExecutor030: Send + Sync {
    /// Allows the host to initialize a concrete executor before attaching it.
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        None
    }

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
    pub steer: crate::engine::steer::SteerInbox030,
    pub operator: flow::operator::AgentOperator030,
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
            Option<Arc<crate::agsdl_host_argentic030::CompletionShell>>,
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
            Option<(FlowWorkAttempt030, crate::engine::steer::SteerSender030)>,
            flow::DispatchCapacity030,
        ) -> BoxFuture<'static, Result<bool>>
        + Send
        + Sync,
>;

/// Bound to one admitted attempt. Adapters cannot forge a physicalEnded event;
/// finish_agent_work030 obtains that fact from the native ownership registry.
#[derive(Clone)]
pub struct WorkEventSink030 {
    pub(crate) retry: super::admission::RetrySignal,
    pub(crate) plan_operator: Option<flow::operator::AgentOperator030>,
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
        self.emit_with_shell(body, cancel, None).await
    }

    pub(crate) async fn emit_with_shell(
        &self,
        body: Value,
        cancel: &CancellationToken,
        shell: Option<Arc<crate::agsdl_host_argentic030::CompletionShell>>,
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
                (self.emitter.check)(self.attempt.clone(), check.clone(), shell, cancel.clone())
                    .await,
            )?;
            // Stop fences ordinary events. The supervisor persists the joined
            // check with the Stop receipt even when this future is dropped.
            if cancel.is_cancelled() {
                return Err(failure(
                    "STOPPED",
                    "completionCheck",
                    "Work stopped during check",
                ));
            }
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
        check: Arc::new(move |attempt, check, shell, cancel| {
            let (app, pool, config, tasks, project) = (
                check_app.clone(),
                check_pool.clone(),
                check_config.clone(),
                check_tasks.clone(),
                check_project.clone(),
            );
            Box::pin(async move {
                let host = app.clone();
                crate::engine::work::completion::execute(
                    &host, &pool, &config, &tasks, &attempt, &project, &check, shell, &cancel,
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
    Arc::new(move |effect, recipient, capacity| {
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
                &capacity,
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
    pub steer: crate::engine::steer::SteerSender030,
    pub timeout: CancellationToken,
    pub attempt: FlowWorkAttempt030,
    pub cancel: CancellationToken,
    returned: watch::Receiver<Option<Result<()>>>,
    pub(super) operator: watch::Sender<Option<String>>,
    pub(super) parked: Arc<AtomicBool>,
}
impl StartedAgent030 {
    pub(super) async fn returned(&mut self) -> Result<()> {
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
    capacity: &flow::DispatchCapacity030,
    retry: super::admission::RetrySignal,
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
    let claim = flow::claim_expected_with_start_capacity(
        host.flow030(),
        host,
        pool,
        &effect.identity,
        &effect.id,
        capacity,
    )
    .await?
    .ok_or_else(|| failure("STALE_REFERENCE", "work", "Expected agent start changed"))?;
    if claim.effect() != effect {
        return Err(failure(
            "CORRELATION",
            "work",
            "Claimed agent start differs",
        ));
    }
    let (steer, inbox) = crate::engine::steer::channel030();
    let (returned, receiver) = watch::channel(None);
    let (operator, commands) = watch::channel(None);
    let parked = Arc::new(AtomicBool::new(false));
    let operator_parked = parked.clone();
    let operator_host = host.clone();
    let operator_pool = pool.clone();
    let diagnostic_pool = config.retain_executor_failures.then(|| pool.clone());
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
            let control = flow::operator::AgentOperator030::new(
                operator_host, operator_pool, attempt.clone(), commands, operator_parked,
            );
            let events = WorkEventSink030 {
                retry,
                plan_operator: plan_lock.as_ref().map(|_| control.clone()),
                attempt: attempt.clone(),
                emitter,
                sequence: Arc::new(AtomicU64::new(0)),
                serial: Default::default(),
            };
            let work = AgentWork030 {
                operator: control,
                attempt,
                capture: inspection.capture,
                effect,
                policy: effective,
                plan_lock,
                tasks: tasks_owned.clone(),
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
                        if matches!(&result, Err(error) if matches!(error.code.as_str(), super::ARGENTIC_STOP_CLEANUP_UNCERTAIN | "MCP_TERMINATION_UNCERTAIN")) {
                            result
                        } else {
                            stopping.and(result)
                        }
                    }
                    result = &mut running => result,
                };
                if let Err(error) = &result {
                    if error.code == super::ARGENTIC_STOP_CLEANUP_UNCERTAIN {
                        let request_id = format!("flow030:{}:{}", events.attempt.identity().system_start_id, events.attempt.start_effect_id());
                        // The executor returned, but its physical workers are
                        // still owned by the host reaper. Deny join witnesses
                        // through every registry entry point.
                        let _ = tasks_owned.attach_cleanup030(
                            &request_id,
                            tokio::spawn(async { Err(super::ARGENTIC_STOP_CLEANUP_UNCERTAIN.into()) }),
                        );
                        returned.send_replace(Some(Err(error.clone())));
                        return;
                    }
                    if error.code == "MCP_TERMINATION_UNCERTAIN" {
                        returned.send_replace(Some(Err(error.clone())));
                        return;
                    }
                    if error.code == "STORAGE" || !work_cancel.is_cancelled() {
                        // A fixed diagnostic is independent of the work protocol's
                        // closed failure enum. No raw provider fields are emitted.
                        diagnostics::report(diagnostics::entry(&events.attempt, error));
                    }
                    if !work_cancel.is_cancelled() {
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
                        if let Some(pool) = &diagnostic_pool {
                            diagnostics::record_executor_failure(pool, &events.attempt, error).await;
                        }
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
    let gate = host
        .run_admission_lock(&attempt.identity().system_start_id)
        .lock_owned()
        .await;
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
mod tests {
    use super::*;

    #[tokio::test]
    async fn diagnostic_work_event_submission_and_check_keep_their_original_errors() {
        for kind in ["visibleText", "submit", "check"] {
            let sink = WorkEventSink030 {
                retry: Default::default(),
                plan_operator: None,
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
                    check: Arc::new(|_, _, _, _| {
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
}
