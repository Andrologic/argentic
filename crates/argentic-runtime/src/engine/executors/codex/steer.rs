//! Track native steer writes and correlate the user-message consumption receipt.
use super::{missing, signals::TurnSignals};
use crate::{
    agsdl_host_action_approval030::CommandApprovals030,
    agsdl_host_codex::protocol::Client,
    agsdl_host_content030 as content,
    persistence::{failure, Result as HostResult},
};
use serde_json::Value;
use std::sync::Arc;

pub(super) struct SteerContext030 {
    pub(super) retry: crate::engine::runtime::admission::RetrySignal,
    pub(super) operator: Option<crate::agsdl_host_flow030::operator030::AgentOperator030>,
    pub(super) inbox: crate::agsdl_host_steer030::SteerInbox030,
    pub(super) tasks: crate::tasks::StreamTasks,
    pub(super) attempt: crate::agsdl_host_flow030::FlowWorkAttempt030,
    pub(super) document: Value,
    pub(super) approvals: Option<Arc<dyn CommandApprovals030>>,
    pub(super) policy: crate::permissions::EffectivePolicy,
    pub(super) root: String,
    pub(super) auto_plan: bool,
    pub(super) sources: Option<content::Sources030>,
    pub(super) skills: Vec<crate::content::SkillDescriptor>,
}
impl SteerContext030 {
    pub(super) async fn close(&mut self) -> HostResult<()> {
        self.inbox.close();
        while let Some(delivery) = self.inbox.receive().await {
            delivery.not_sent(&self.tasks, &self.attempt)?;
        }
        Ok(())
    }
}

/// The RPC response and the consumption receipt may surround a native ask.
/// Only the exact userMessage receipt acknowledges delivery; a sent message
/// never becomes an unsent queue fallback just because a person is waiting.
#[derive(Default)]
pub(super) struct PendingSteer030 {
    pub(super) request_id: Option<u64>,
    pub(super) delivery: Option<crate::agsdl_host_steer030::SteerDelivery030>,
    pub(super) write_started: bool,
    pub(super) turn_ended_while_counted: bool,
    receipt_observed: bool,
    pub(super) evidence_deadline: Option<tokio::time::Instant>,
}
impl PendingSteer030 {
    pub(super) fn is_pending(&self) -> bool {
        self.request_id.is_some() || self.delivery.is_some()
    }
    pub(super) async fn settle_observed(&mut self, context: &SteerContext030) -> HostResult<()> {
        if self.receipt_observed {
            crate::agsdl_host_steer030::SteerDelivery030::acknowledge_from_provider(
                &mut self.delivery,
                &context.tasks,
                &context.attempt,
                self.turn_ended_while_counted,
            )
            .await?;
            self.receipt_observed = false;
        }
        Ok(())
    }

    pub(super) fn handoff(
        &mut self,
        mut client: Client,
        owned: crate::tasks::OwnedProcess,
        thread: String,
        turn: String,
        context: &SteerContext030,
    ) -> HostResult<()> {
        let Some(delivery) = self.delivery.take() else {
            return Ok(());
        };
        if !self.turn_ended_while_counted {
            return Ok(());
        }
        let id = delivery.effect().id.clone();
        let request_id = self.request_id;
        delivery.handoff_observation(&context.tasks, &context.attempt, async move {
            // Keep the app-server and its registry cleanup alive until it
            // emits the remaining evidence or the observation expires.
            let _owned = owned;
            while let Ok(event) = client.notification().await {
                if request_id.is_some()
                    && event["id"].as_u64() == request_id
                    && steer_invalid_params(&event)
                {
                    return Err(failure(
                        "CORRELATION",
                        "steer",
                        "Codex refused steer parameters",
                    ));
                }
                if is_steer_message(&event, &id) {
                    client.check_auth_current().await?;
                    match steer_recipient(&event, &thread, &turn) {
                        Some(true) => return Ok(Some(true)),
                        Some(false) => {
                            return Err(failure(
                                "CORRELATION",
                                "steer",
                                "Steer reached the wrong work",
                            ));
                        }
                        None => (),
                    }
                }
            }
            Ok(None)
        })
    }

    pub(super) async fn drain(
        &mut self,
        client: &mut Client,
        thread: &str,
        turn: &str,
        steer: &mut Option<&mut SteerContext030>,
        mut stopping: Option<&mut TurnSignals<'_>>,
    ) -> HostResult<()> {
        if let Ok(result) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            let mut requests = Default::default();
            // Stop shares this bounded reader with the receipt. Either the
            // matching input or the last turn measurements can arrive first.
            while self.delivery.is_some() || stopping.is_some() {
                let Ok(event) = client.notification().await else {
                    break;
                };
                if client.handle_auth_request(&event).await? {
                    continue;
                }
                client.check_auth_current().await?;
                if self.receive(client, &event, thread, turn, steer).await? {
                    continue;
                }
                if let Some(signals) = stopping.as_deref_mut() {
                    // A bad turn frame ends best-effort observation, but the
                    // pending receipt still owns the rest of its deadline.
                    if !matches!(
                        signals.interrupted(client, &event, &mut requests).await,
                        Ok(false)
                    ) {
                        stopping = None;
                    }
                }
            }
            Ok::<_, crate::persistence::dto::EngineFailure>(())
        })
        .await
        {
            result?;
        }
        if self.receipt_observed {
            if let Some(context) = steer.as_ref() {
                self.settle_observed(context).await?;
            }
        }
        *self = Self::default();
        Ok(())
    }

    pub(super) async fn receive(
        &mut self,
        client: &mut Client,
        event: &Value,
        thread: &str,
        turn: &str,
        steer: &mut Option<&mut SteerContext030>,
    ) -> HostResult<bool> {
        let asynchronous = steer.as_ref().is_some_and(|context| {
            crate::agsdl_host_steer030::asynchronous_contract(&context.document["contract"])
        });
        if self.request_id.is_some()
            && event.get("method").is_none()
            && event.get("id").and_then(Value::as_u64) == self.request_id
        {
            self.request_id = None;
            // The RPC response has no receipt semantics in 0.4.0. Even an
            // error can precede the matching input notification.
            if asynchronous {
                if steer_invalid_params(event) {
                    if let Some(delivery) = self.delivery.take() {
                        delivery.wrong_recipient();
                    }
                }
                return Ok(true);
            }
            match client.response_value030(event) {
                Ok(response) if response["turnId"] == turn => {}
                Err(error) if error.code == "CODEX_REQUEST_FAILED" => {
                    let context = steer.as_mut().ok_or_else(|| missing("steerOwner"))?;
                    let delivery = self
                        .delivery
                        .take()
                        .ok_or_else(|| missing("steerRejectedAfterConsumption"))?;
                    delivery.not_sent(&context.tasks, &context.attempt)?;
                    context.close().await?;
                }
                Ok(_) => return Err(missing("steerTurn")),
                Err(error) => return Err(error),
            }
            return Ok(true);
        }
        if self
            .delivery
            .as_ref()
            .is_some_and(|delivery| is_steer_message(event, &delivery.effect().id))
        {
            let context = steer.as_ref().ok_or_else(|| missing("steerOwner"))?;
            match steer_recipient(event, thread, turn) {
                Some(true) => {
                    self.receipt_observed = true;
                    self.settle_observed(context).await?;
                }
                Some(false) if asynchronous => self.delivery.take().unwrap().wrong_recipient(),
                None if asynchronous => (),
                _ => return Err(missing("steerRecipient")),
            }
            return Ok(true);
        }
        Ok(false)
    }
}

// A JSON-RPC Invalid params response rejects the invocation before execution.
// Native server error codes and message text do not prove non-receipt.
fn steer_invalid_params(event: &Value) -> bool {
    event.get("method").is_none()
        && event.get("result").is_none()
        && event["error"]["code"].as_i64() == Some(-32602)
        && event["error"]["message"].is_string()
}

fn is_steer_message(event: &Value, id: &str) -> bool {
    event["method"] == "item/completed"
        && event["params"]["item"]["type"] == "userMessage"
        && event["params"]["item"]["clientId"] == id
}

fn steer_recipient(event: &Value, thread: &str, turn: &str) -> Option<bool> {
    Some(
        event["params"]["threadId"].as_str()? == thread
            && event["params"]["turnId"].as_str()? == turn,
    )
}
