//! Existing native approval/resolution/delivery, owned entirely by runtime.
use crate::{
    engine::diagnostics::{self as diagnostics, Stage},
    engine::flow,
    engine::host::HostState,
    host::{ActionPolicyLease, ActionPolicySource},
    persistence::{failure, Result},
};
use futures::future::BoxFuture;
use sqlx::SqlitePool;
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
pub(crate) struct AgentActionHumans030 {
    pub host: HostState,
    pub pool: SqlitePool,
    pub policy: Arc<dyn ActionPolicySource>,
}
pub type Respond030<'a> = Box<dyn FnOnce(bool) -> BoxFuture<'a, Result<()>> + Send + 'a>;
pub type PrepareAction030<'a> = Box<dyn FnOnce() -> BoxFuture<'a, bool> + Send + 'a>;

/// Refresh the selected tool and check the reviewer against current policy.
pub type PrepareMcp030<'a> =
    Box<dyn FnOnce(argentic_harness::tools::ApprovalSource) -> BoxFuture<'a, bool> + Send + 'a>;

pub type RespondArgentic030<'a> = Box<
    dyn FnOnce(Option<argentic_harness::tools::ApprovalSource>) -> BoxFuture<'a, Result<()>>
        + Send
        + 'a,
>;

pub(crate) fn permits_model_review(native: &serde_json::Value) -> bool {
    if native["method"] == "mcp/tool/requestApproval" {
        let params = &native["params"];
        return params["server"].as_str().is_some_and(|s| !s.is_empty())
            && params["tool"].as_str().is_some_and(|s| !s.is_empty())
            && params["arguments"].is_object();
    }
    native["method"] == "argentic/tool/requestApproval"
        && native["params"]["actions"]
            .as_array()
            .is_some_and(|actions| {
                !actions.is_empty()
                    && actions.iter().all(|action| {
                        matches!(
                            action["action"].as_str(),
                            Some("read" | "write" | "delegate" | "shell" | "network")
                        )
                    })
            })
}

/// The existing human broker owns identity, deadlines and the final send gate.
pub trait CommandApprovals030: Send + Sync {
    /// Use the same human clock as action approvals. Without a person port,
    /// resolve the plan as a refusal without comment.
    fn answer_plan<'a>(
        &'a self,
        _work: &'a flow::FlowWorkAttempt030,
        payload: serde_json::Value,
        _lock: &'a crate::harness::NativePlanLock030,
        events: &'a crate::harness::WorkEventSink030,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        Box::pin(async move {
            let receipt = events.emit(
                serde_json::json!({"kind":"planResolved","planId":payload["planId"],"decision":"reject"}),
                cancel,
            ).await?;
            Ok(serde_json::from_str(&receipt.receipt_json)?)
        })
    }

    fn answer_model<'a>(
        &'a self,
        _work: &'a flow::FlowWorkAttempt030,
        _payload: serde_json::Value,
        _operator: &'a crate::harness::AgentOperator030,
        _cancel: &'a CancellationToken,
        respond: Respond030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        respond(false)
    }

    /// Hold the live policy across Argentic file I/O or shell staging/publication.
    fn lock_argentic_dispatch<'a>(
        &'a self,
        _work: &'a flow::FlowWorkAttempt030,
        _payload: &'a serde_json::Value,
    ) -> BoxFuture<'a, Result<Option<ActionPolicyLease>>> {
        Box::pin(async { Ok(None) })
    }

    /// Check the live Argentic policy against a capture already verified by the engine.
    fn lock_argentic_policy<'a>(
        &'a self,
        _capture: &'a crate::persistence::start030::StartCapture030,
        _payload: &'a serde_json::Value,
    ) -> BoxFuture<'a, Result<Option<ActionPolicyLease>>> {
        Box::pin(async { Ok(None) })
    }

    fn answer_argentic<'a>(
        &'a self,
        work: &'a flow::FlowWorkAttempt030,
        payload: serde_json::Value,
        cancel: &'a CancellationToken,
        respond: RespondArgentic030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        self.answer(
            work,
            payload,
            cancel,
            Box::new(move |yes| {
                respond(yes.then_some(argentic_harness::tools::ApprovalSource::Person))
            }),
        )
    }

    fn answer<'a>(
        &'a self,
        work: &'a flow::FlowWorkAttempt030,
        payload: serde_json::Value,
        cancel: &'a CancellationToken,
        respond: Respond030<'a>,
    ) -> BoxFuture<'a, Result<()>>;

    /// MCP approvals default to the human broker. A model reviewer must
    /// preserve the source of the decision through catalogue preparation.
    fn answer_mcp<'a>(
        &'a self,
        work: &'a flow::FlowWorkAttempt030,
        payload: serde_json::Value,
        cancel: &'a CancellationToken,
        _person_required: bool,
        prepare: Option<PrepareMcp030<'a>>,
        respond: Respond030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        match prepare {
            Some(prepare) => self.answer_prepared(
                work,
                payload,
                cancel,
                Box::new(move || prepare(argentic_harness::tools::ApprovalSource::Person)),
                respond,
            ),
            None => self.answer(work, payload, cancel, respond),
        }
    }

    /// Run preparation after a positive human resolution and before taking
    /// the delivery guards. A failed preparation must refuse the delivery.
    fn answer_prepared<'a>(
        &'a self,
        _work: &'a flow::FlowWorkAttempt030,
        _payload: serde_json::Value,
        _cancel: &'a CancellationToken,
        _prepare: PrepareAction030<'a>,
        respond: Respond030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        respond(false)
    }
}

impl CommandApprovals030 for AgentActionHumans030 {
    fn lock_argentic_policy<'a>(
        &'a self,
        capture: &'a crate::persistence::start030::StartCapture030,
        payload: &'a serde_json::Value,
    ) -> BoxFuture<'a, Result<Option<ActionPolicyLease>>> {
        Box::pin(async move {
            let policy = self.policy.lock_current(capture, payload).await?;
            Ok(policy.allows().then_some(policy))
        })
    }

    fn lock_argentic_dispatch<'a>(
        &'a self,
        attempt: &'a flow::FlowWorkAttempt030,
        payload: &'a serde_json::Value,
    ) -> BoxFuture<'a, Result<Option<ActionPolicyLease>>> {
        Box::pin(async move {
            let view =
                flow::inspect_run(self.host.flow030(), &self.host, &self.pool, attempt.owner())
                    .await?;
            self.lock_argentic_policy(&view.capture, payload).await
        })
    }

    fn answer_model<'a>(
        &'a self,
        attempt: &'a flow::FlowWorkAttempt030,
        payload: serde_json::Value,
        operator: &'a crate::harness::AgentOperator030,
        cancel: &'a CancellationToken,
        respond: Respond030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if payload["reviewer"] != "model" || !permits_model_review(&payload["nativeRequest"]) {
                return respond(false).await;
            }
            let view =
                flow::inspect_run(self.host.flow030(), &self.host, &self.pool, attempt.owner())
                    .await?;
            let policy = self.policy.lock_current(&view.capture, &payload).await?;
            // Older embedded MCP brokers only screened requests for human
            // delivery. Require a live Argentic policy for a model verdict.
            if payload["nativeRequest"]["method"] == "mcp/tool/requestApproval" {
                use crate::permissions::{evaluate_requested, ActionRequest, Effect, Reviewer};
                let params = &payload["nativeRequest"]["params"];
                let request = ActionRequest::Mcp {
                    server: params["server"].as_str().unwrap_or_default().into(),
                    tool: params["tool"].as_str().map(str::to_owned),
                };
                if !policy.argentic.as_ref().is_some_and(|(layer, _)| {
                    layer.reviewer() != Some(Reviewer::Person)
                        && evaluate_requested(layer, &request)
                            .is_ok_and(|effect| effect != Effect::Deny)
                }) {
                    return respond(false).await;
                }
            }
            let admission = operator.admit_turn().await?;
            let allowed = policy.allows() && admission.is_some() && !cancel.is_cancelled();
            respond(allowed).await
        })
    }

    fn answer_plan<'a>(
        &'a self,
        attempt: &'a flow::FlowWorkAttempt030,
        payload: serde_json::Value,
        lock: &'a crate::harness::NativePlanLock030,
        events: &'a crate::harness::WorkEventSink030,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        Box::pin(async move {
            let host = &self.host;
            let broker = host
                .flow030()
                .human_runtime()
                .broker(host, &self.pool, attempt.identity())
                .await?;
            let ticket = {
                let _operation = broker.operation.lock().await;
                let work = broker.admit_agent(host, attempt).await?;
                broker.pump(host, cancel).await?;
                let ticket = broker.open(host, &work, "plan", payload).await?;
                broker.pump(host, cancel).await?;
                ticket
            };
            host.flow030()
                .supervisor_registry()
                .wake(&attempt.identity().system_start_id);
            // Waiting for a plan is already a safe boundary. Park only
            // outside broker transactions. The person and their deadline
            // remain live, but the decision cannot unlock work until resume.
            let wait = async {
                let mut operator = events.plan_operator.clone();
                loop {
                    if broker.resolution_ready(&ticket).await? {
                        if let Some(control) = operator.as_mut() {
                            while control.admit_turn().await?.is_none() {
                                let hold = control.requested().await;
                                control.park(hold).await?;
                            }
                        }
                        return Result::Ok(());
                    }
                    let delay = tokio::time::sleep(Duration::from_millis(25));
                    if let Some(control) = operator.as_mut() {
                        tokio::select! {
                            biased;
                            hold = control.requested() => control.park(hold).await?,
                            _ = delay => {}
                        }
                    } else {
                        delay.await;
                    }
                }
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(failure("STOP_PENDING", "plan", "Plan review was stopped")),
                result = wait => result?,
            };
            let decision = broker.take_resolution(host, &ticket).await?;
            let receipt = events.emit(decision.plan_event()?, cancel).await?;
            lock.resolve(attempt, &decision).await?;
            let _operation = broker.operation.lock().await;
            broker.acknowledge(host, &decision).await?;
            broker.pump(host, cancel).await?;
            Ok(serde_json::from_str(&receipt.receipt_json)?)
        })
    }

    fn answer<'a>(
        &'a self,
        attempt: &'a flow::FlowWorkAttempt030,
        payload: serde_json::Value,
        cancel: &'a CancellationToken,
        respond: Respond030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        self.answer_action(attempt, payload, cancel, None, respond)
    }

    fn answer_prepared<'a>(
        &'a self,
        attempt: &'a flow::FlowWorkAttempt030,
        payload: serde_json::Value,
        cancel: &'a CancellationToken,
        prepare: PrepareAction030<'a>,
        respond: Respond030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        self.answer_action(attempt, payload, cancel, Some(prepare), respond)
    }
}

impl AgentActionHumans030 {
    fn answer_action<'a>(
        &'a self,
        attempt: &'a crate::engine::flow::FlowWorkAttempt030,
        mut payload: serde_json::Value,
        cancel: &'a CancellationToken,
        prepare: Option<PrepareAction030<'a>>,
        respond: Respond030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let host = &self.host;
            let broker = diagnostics::at(
                attempt,
                Stage::BrokerAttach,
                host.flow030()
                    .human_runtime()
                    .broker(host, &self.pool, attempt.identity())
                    .await,
            )?;
            if payload.get("title").is_none() {
                // Legacy RPC payloads carry the title in the native reason field.
                payload["title"] = payload["nativeRequest"]["params"]["reason"].clone();
            }
            let withdraw_on_cancel = payload
                .pointer("/nativeRequest/method")
                .is_some_and(|method| method == "argentic/tool/requestApproval")
                && payload
                    .pointer("/nativeRequest/params/actions/0/action")
                    .is_some_and(|action| action == "network");
            let stopped = || failure("STOP_PENDING", "approval", "Native action was stopped");
            let (work, ticket) = {
                let _operation = broker.operation.lock().await;
                let work = diagnostics::at(
                    attempt,
                    Stage::BrokerAdmit,
                    broker.admit_agent(host, attempt).await,
                )?;
                if !work.belongs_to(attempt) {
                    return diagnostics::at(
                        attempt,
                        Stage::BrokerOwner,
                        Err(failure(
                            "CORRELATION",
                            "approval",
                            "Native action owner changed",
                        )),
                    );
                }
                // A first ask can admit its own work. Settle that clock
                // event before open reserves the next one.
                diagnostics::at(attempt, Stage::BrokerPump, broker.pump(host, cancel).await)?;
                if cancel.is_cancelled() {
                    return Err(stopped());
                }
                let ticket = diagnostics::at(
                    attempt,
                    Stage::BrokerOpen,
                    broker.open(host, &work, "ask", payload.clone()).await,
                )?;
                let publication = CancellationToken::new();
                let publication = if withdraw_on_cancel {
                    &publication
                } else {
                    cancel
                };
                diagnostics::at(
                    attempt,
                    Stage::BrokerPump,
                    broker.pump(host, publication).await,
                )?;
                (work, ticket)
            };
            host.flow030()
                .supervisor_registry()
                .wake(&attempt.identity().system_start_id);
            #[cfg(test)]
            host.flow030()
                .operator_test_yield("argentic.approval.open")
                .await;
            while !diagnostics::at(
                attempt,
                Stage::BrokerWait,
                broker.resolution_ready(&ticket).await,
            )? {
                tokio::select! {
                    _ = cancel.cancelled() => {
                        if withdraw_on_cancel {
                            diagnostics::at(
                                attempt, Stage::BrokerWait,
                                broker.withdraw_ask(host, &work, &ticket).await,
                            )?;
                        }
                        return diagnostics::at(attempt, Stage::BrokerWait, Err(stopped()));
                    },
                    _ = tokio::time::sleep(Duration::from_millis(25)) => {}
                }
            }
            let decision = diagnostics::at(
                attempt,
                Stage::BrokerResolution,
                broker.action_resolution(host, &ticket).await,
            )?;
            if decision.resolution()["operatorCancelled"] == true {
                return Err(failure(
                    "OPERATOR_HOLD",
                    "approval",
                    "The turn is being interrupted",
                ));
            }
            #[cfg(test)]
            if payload["nativeRequest"]["method"] == "mcp/tool/requestApproval" {
                host.flow030()
                    .operator_test_yield("mcp.approval.resolved")
                    .await;
            }
            let prepared = match prepare {
                Some(prepare) if decision.permits_delivery() => tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(stopped()),
                    ready = prepare() => ready,
                },
                Some(_) => false,
                None => true,
            };
            let view = diagnostics::at(
                attempt,
                Stage::BrokerInspect,
                flow::inspect_run(host.flow030(), host, &self.pool, attempt.owner()).await,
            )?;
            // The host's real source/configuration guards remain owned until
            // native delivery and its correlated acknowledgement have returned.
            let policy = diagnostics::at(
                attempt,
                Stage::BrokerPolicy,
                self.policy.lock_current(&view.capture, &payload).await,
            )?;
            #[cfg(test)]
            if payload["nativeRequest"]["method"] == "mcp/tool/requestApproval" {
                host.flow030()
                    .operator_test_yield("mcp.approval.policy")
                    .await;
            }
            let allowed = policy.allows();
            let _operation = broker.operation.lock().await;
            diagnostics::at(
                attempt,
                Stage::BrokerDeliver,
                broker
                    .deliver_action(host, &work, &decision, &payload, |yes| {
                        let response =
                            respond(yes && prepared && allowed && !cancel.is_cancelled());
                        async move { diagnostics::at(attempt, Stage::BrokerReply, response.await) }
                    })
                    .await,
            )?;
            diagnostics::at(attempt, Stage::BrokerPump, broker.pump(host, cancel).await)?;
            drop(policy);
            Ok(())
        })
    }
}
