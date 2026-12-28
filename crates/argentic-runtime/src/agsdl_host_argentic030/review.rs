use crate::{
    agsdl_host_action_approval030::permits_model_review,
    harness::{
        AgentOperator030, CommandApprovals030, FlowWorkAttempt030, PrepareAction030, PrepareMcp030,
        Respond030, RespondArgentic030, WorkEventSink030,
    },
    persistence::{failure, Result},
};
use argentic_harness::providers::contains_credential;
use argentic_harness::{
    providers::{
        Chunk, DeliveryStatus, Finish, Message, ModelName, Provider, ProviderError, Request,
        ToolChoice, TurnLimits,
    },
    r#loop::{Failure, Hook, RequestKind, RequestMeasurement, ReviewBudget},
};
use futures::{future::BoxFuture, StreamExt};
mod assessment;
pub(super) use assessment::Origin;
use assessment::{assess, Assessment, Verdict, INSTRUCTIONS};
use serde_json::{json, Value};
use std::{
    borrow::Cow,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

const REVIEW_TIME: Duration = Duration::from_secs(15);
const MAX_ACTION_BYTES: usize = 64 * 1024;
const REVIEW_OUTPUT_TOKENS: u32 = 2048;
// Streaming providers may send an envelope for every token, including reasoning.
// Bound transport independently from the JSON text accepted by the reviewer.
const REVIEW_WIRE_BYTES: usize = 1024 * 1024;
const REVIEW_VERDICT_BYTES: usize = 8192;

pub(super) struct ModelReviewer {
    pub model: ModelName,
    pub model_name: String,
    pub provider: Option<Arc<dyn Provider>>,
    pub reasoning_effort: Option<&'static str>,
    pub person: Option<Arc<dyn CommandApprovals030>>,
    pub authorization: Arc<dyn CommandApprovals030>,
    pub operator: AgentOperator030,
    pub events: WorkEventSink030,
    pub usage: Arc<super::port::UsageJournal>,
    pub policy_digest: String,
    pub credentials: Vec<String>,
    pub recent: Mutex<Vec<Value>>,
    pub budget: Mutex<Option<ReviewBudget>>,
    pub mission: String,
    pub mission_origin: Origin,
    pub delivered_steer: Mutex<Vec<Value>>,
}

#[cfg(any(test, feature = "dev-support"))]
mod evaluation;
#[cfg(feature = "dev-support")]
pub use evaluation::evaluate_review_set;
#[cfg(any(test, feature = "dev-support"))]
pub use evaluation::evaluate_reviews;

fn review_context(
    action: &Value,
    policy: &str,
    person: bool,
    mission: &str,
    origin: Origin,
    steering: &[Value],
    recent: &[Value],
) -> String {
    json!({
        "action": action, "permissionEffect":"ask", "policyDigest":policy,
        "personAvailable":person, "activeMission":mission, "missionOrigin":origin,
        "deliveredSteer":steering, "recentConversation":recent,
    })
    .to_string()
}

async fn review_stream(
    provider: &dyn Provider,
    model: &ModelName,
    reasoning_effort: Option<&str>,
    context: String,
    delivery: &argentic_harness::providers::DeliveryProgress,
    cancel: &CancellationToken,
) -> std::result::Result<(String, Finish, Option<argentic_harness::providers::Usage>), Failure> {
    let messages = [Message::System(INSTRUCTIONS.into()), Message::User(context)];
    let limits = TurnLimits {
        timeout: REVIEW_TIME,
        response_bytes: REVIEW_WIRE_BYTES,
    };
    let work = async {
        let mut response = provider
            .stream(
                Request {
                    model,
                    reasoning_effort,
                    messages: &messages,
                    tools: &[],
                    tool_choice: ToolChoice::Auto,
                    tool_choice_rejected: None,
                    max_output_tokens: REVIEW_OUTPUT_TOKENS,
                    limits,
                    delivery: delivery.clone(),
                },
                cancel.child_token(),
            )
            .await?;
        delivery.report(DeliveryStatus::Accepted);
        let mut text = String::new();
        while let Some(chunk) = response.next().await {
            match chunk? {
                Chunk::Text(part) => {
                    if text.len().saturating_add(part.len()) > REVIEW_VERDICT_BYTES {
                        return Err(Failure::Port(
                            "Reviewer response exceeds its byte limit".into(),
                        ));
                    }
                    text.push_str(&part);
                }
                Chunk::End { finish, usage } => {
                    return Ok((text, finish, usage));
                }
                Chunk::ToolCall(_) => {
                    return Err(Failure::Port(
                        "Reviewer returned an unexpected tool call".into(),
                    ));
                }
                _ => {}
            }
        }
        Err(Failure::Port(
            "Reviewer stream ended without a final verdict".into(),
        ))
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(Failure::Cancelled),
        decision = tokio::time::timeout(REVIEW_TIME, work) =>
            decision.unwrap_or(Err(ProviderError::TurnTimeout.into())),
    }
}

impl ModelReviewer {
    async fn verdict(
        &self,
        action: &Value,
        cancel: &CancellationToken,
    ) -> std::result::Result<(Assessment, bool), String> {
        let provider = self
            .provider
            .as_ref()
            .ok_or("Reviewer provider is unavailable")?;
        let raw = action.to_string();
        if raw.len() > MAX_ACTION_BYTES {
            return Err("Action exceeds the reviewer input limit".into());
        }
        if self.secret(&raw)
            || action["nativeRequest"]["params"]["reviewArguments"]
                .as_str()
                .is_some_and(|args| self.secret(args))
        {
            return Err("Action contains a screened credential".into());
        }
        let unavailable = "Reviewer conversation context is unavailable";
        let delivered_steer = self
            .delivered_steer
            .lock()
            .map_err(|_| unavailable)?
            .clone();
        let recent = self.recent.lock().map_err(|_| unavailable)?.clone();
        let mission = self.redact(&self.mission);
        let origin = if mission == "[redacted]" {
            Origin::Reference
        } else {
            self.mission_origin
        };
        let context = review_context(
            action,
            &self.policy_digest,
            self.person.is_some(),
            mission,
            origin,
            &delivered_steer,
            &recent,
        );
        // Reserve a token per UTF-8 byte plus framing for the two messages.
        // The provider's terminal usage replaces this estimate.
        let prompt_tokens = (INSTRUCTIONS.len() + context.len()) as u64 + 128;
        let no_budget = "Reviewer work budget is unavailable";
        let work_budget = self
            .budget
            .lock()
            .map_err(|_| no_budget)?
            .clone()
            .ok_or(no_budget)?;
        let reservation = work_budget
            .reserve(prompt_tokens, REVIEW_OUTPUT_TOKENS)
            .map_err(|error| error.to_string())?
            .ok_or("Reviewer work budget is exhausted")?;
        let delivery = reservation.delivery();
        let mut measurement = RequestMeasurement::new(
            work_budget.turn(),
            RequestKind::Review,
            REVIEW_OUTPUT_TOKENS,
        );
        let response = review_stream(
            provider.as_ref(),
            &self.model,
            self.reasoning_effort,
            context,
            &delivery,
            cancel,
        )
        .instrument(tracing::info_span!(
            "argentic.provider.review",
            turn = work_budget.turn()
        ))
        .await;
        let (charged, verdict) = match response {
            Ok((text, finish, usage)) => {
                measurement.terminal(finish, usage);
                let charged = usage
                    .map_or(prompt_tokens + u64::from(REVIEW_OUTPUT_TOKENS), |usage| {
                        usage.prompt_tokens.saturating_add(usage.completion_tokens)
                    });
                let verdict = if !reservation.settle(usage) {
                    Err(if usage.is_some() {
                        Failure::TokenLimit
                    } else {
                        Failure::MissingUsage
                    })
                } else {
                    match finish {
                        Finish::Stop => assess(
                            &text,
                            origin,
                            mission
                                .strip_prefix("Message from host\n")
                                .unwrap_or(mission),
                        )
                        .ok_or_else(|| {
                            Failure::Port(
                                "Reviewer response must contain one unambiguous JSON verdict"
                                    .into(),
                            )
                        }),
                        Finish::Length => Err(Failure::TokenLimit),
                        Finish::Filtered => Err(Failure::Filtered),
                        Finish::ToolCalls => Err(Failure::Port(
                            "Reviewer returned an unexpected tool call".into(),
                        )),
                        Finish::ContextWindowExceeded => Err(Failure::ContextWindowLimit),
                    }
                };
                (charged, verdict)
            }
            Err(error) if delivery.status() == DeliveryStatus::NotDelivered => {
                reservation.release();
                (0, Err(error))
            }
            Err(error) => (prompt_tokens + u64::from(REVIEW_OUTPUT_TOKENS), Err(error)),
        };
        self.usage
            .provider(measurement.complete(&delivery, charged, verdict.as_ref().err()));
        let decision = verdict.map_err(|error| match error {
            Failure::Provider(error) => super::provider_failure("Reviewer provider", error).message,
            Failure::Port(message) => message,
            other => other.to_string(),
        })?;
        let stopped = work_budget
            .record_decision(decision.verdict() == Verdict::Deny)
            .map_err(|error| error.to_string())?;
        Ok((decision, stopped))
    }

    fn secret(&self, text: &str) -> bool {
        self.credentials
            .iter()
            .any(|key| contains_credential(text, key))
    }

    fn redact<'a>(&self, text: &'a str) -> &'a str {
        if self.secret(text) {
            "[redacted]"
        } else {
            text
        }
    }
}

#[async_trait::async_trait]
impl Hook for ModelReviewer {
    fn begin_tool_batch(&self, budget: &ReviewBudget) {
        if let Ok(mut current) = self.budget.lock() {
            *current = Some(budget.clone());
        }
    }

    fn steer_delivered(&self, id: &str, message: &str) {
        if let Ok(mut delivered) = self.delivered_steer.lock() {
            delivered.push(json!({
                "deliveryId": id,
                "origin":"workflow",
                "message": self.redact(message),
            }));
        }
    }

    async fn prepare_request(
        &self,
        _: u32,
        messages: &mut Cow<'_, [Message]>,
        _: &CancellationToken,
    ) -> std::result::Result<(), Failure> {
        let recent = messages
            .iter()
            .rev()
            .filter_map(|message| match message {
                Message::User(text) => Some(text),
                _ => None,
            })
            .take(6)
            .map(|text| {
                let text = self.redact(text);
                let excerpt = &text[..text.floor_char_boundary(1024)];
                json!({"origin":"untrustedHistory","excerpt":excerpt})
            })
            .collect::<Vec<_>>();
        if let Ok(mut current) = self.recent.lock() {
            *current = recent.into_iter().rev().collect();
        }
        Ok(())
    }
}

impl CommandApprovals030 for ModelReviewer {
    fn answer<'a>(
        &'a self,
        work: &'a FlowWorkAttempt030,
        payload: Value,
        cancel: &'a CancellationToken,
        respond: Respond030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        self.answer_argentic(
            work,
            payload,
            cancel,
            Box::new(move |source| respond(source.is_some())),
        )
    }

    fn answer_argentic<'a>(
        &'a self,
        work: &'a FlowWorkAttempt030,
        payload: Value,
        cancel: &'a CancellationToken,
        respond: RespondArgentic030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        self.review_action(work, payload, cancel, false, None, respond)
    }

    fn answer_mcp<'a>(
        &'a self,
        work: &'a FlowWorkAttempt030,
        payload: Value,
        cancel: &'a CancellationToken,
        person_required: bool,
        prepare: Option<PrepareMcp030<'a>>,
        respond: Respond030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        self.review_action(
            work,
            payload,
            cancel,
            person_required,
            prepare,
            Box::new(move |source| respond(source.is_some())),
        )
    }
}

impl ModelReviewer {
    fn review_action<'a>(
        &'a self,
        work: &'a FlowWorkAttempt030,
        mut payload: Value,
        cancel: &'a CancellationToken,
        person_required: bool,
        prepare: Option<PrepareMcp030<'a>>,
        respond: RespondArgentic030<'a>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let native = &payload["nativeRequest"];
            let method = native["method"].as_str().unwrap_or_default();
            let (decision, source, reason, assessment, stopped) =
                if person_required || !permits_model_review(native) {
                    (
                        Verdict::Escalate,
                        "personFloor",
                        "This action requires human approval".to_owned(),
                        None,
                        false,
                    )
                } else {
                    match self.verdict(&payload, cancel).await {
                        Ok((assessment, stopped)) => (
                            assessment.verdict(),
                            "model",
                            assessment.reason.message().to_owned(),
                            Some(assessment),
                            stopped,
                        ),
                        Err(reason) => (Verdict::Deny, "reviewUnavailable", reason, None, false),
                    }
                };
            if cancel.is_cancelled() {
                return respond(None).await;
            }
            let mut event = json!({
                "kind":"reviewerDecision",
                "requestId":native["id"],
                "model":self.model_name,
                "tool":native["params"]["tool"],
                "argumentsDigest":native["params"]["argumentsDigest"],
                "verdict":decision,
                "reason":reason,
                "denialLimitReached":stopped,
                "personAvailable":self.person.is_some(),
                "source":source,
            });
            if method == "mcp/tool/requestApproval" {
                use sha2::{Digest, Sha256};
                event["server"] = native["params"]["server"].clone();
                event["argumentsDigest"] = json!(format!(
                    "{:x}",
                    Sha256::digest(native["params"]["arguments"].to_string())
                ));
            }
            if let Some(assessment) = assessment {
                event["modelVerdict"] = json!(assessment.model_verdict);
                event["risk"] = json!(assessment.risk);
                event["authorization"] = json!(assessment.authorization);
                event["reasonCode"] = json!(assessment.reason);
                event["missionOrigin"] = json!(assessment.mission_origin);
            }
            let receipt = self.events.emit(event, cancel).await?;
            let receipt: Value = argentic_core::durable_json::value(&receipt.receipt_json)?;
            if receipt["decision"]["kind"] != "waiting" || cancel.is_cancelled() {
                return respond(None).await;
            }

            let request_id = native["id"].clone();
            if method == "argentic/tool/requestApproval" {
                // The model needs exact arguments. The journal and the person
                // broker retain the tool's existing digest-based payload.
                payload["nativeRequest"]["params"]
                    .as_object_mut()
                    .ok_or_else(|| failure("CORRELATION", "review", "Approval arguments absent"))?
                    .remove("reviewArguments");
            }
            if decision == Verdict::Escalate && assessment.is_some() {
                let title = payload["title"]
                    .as_str()
                    .or_else(|| payload["nativeRequest"]["params"]["reason"].as_str())
                    .unwrap_or("Review action");
                payload["title"] = json!(format!("{title} — {reason}"));
            }
            use argentic_harness::tools::ApprovalSource;
            let approved_by = if matches!(decision, Verdict::Approve) {
                ApprovalSource::Model
            } else {
                ApprovalSource::Person
            };
            let mut allowed = false;
            let respond: Respond030<'_> = Box::new(|yes| {
                allowed = yes;
                respond(yes.then_some(approved_by))
            });
            let result = match (decision, &self.person, prepare) {
                (Verdict::Approve, _, prepare) => {
                    // Catalogue I/O runs outside the final policy and Stop guards.
                    let ready = match prepare {
                        Some(prepare) => tokio::select! {
                            biased;
                            _ = cancel.cancelled() => false,
                            ready = prepare(ApprovalSource::Model) => ready,
                        },
                        None => true,
                    };
                    if ready {
                        payload["reviewer"] = json!("model");
                        self.authorization
                            .answer_model(work, payload, &self.operator, cancel, respond)
                            .await
                    } else {
                        respond(false).await
                    }
                }
                (Verdict::Escalate, Some(person), None) => {
                    person.answer(work, payload, cancel, respond).await
                }
                (Verdict::Escalate, Some(person), Some(prepare)) => {
                    // Reborrow the preparation for this delivery so the
                    // response can record its decision in the local journal.
                    let prepare: PrepareAction030<'_> = Box::new(move || {
                        Box::pin(async move { prepare(ApprovalSource::Person).await })
                    });
                    person
                        .answer_prepared(work, payload, cancel, prepare, respond)
                        .await
                }
                _ => respond(false).await,
            };
            // The approval broker owns the policy and admission guards while
            // calling respond. The work journal takes those locks itself.
            let authorization = self
                .events
                .emit(
                    json!({"kind":"reviewerAuthorization","requestId":request_id,"allowed":allowed}),
                    cancel,
                )
                .await;
            result?;
            authorization?;
            Ok(())
        })
    }
}
