use super::missing;
use crate::{
    agsdl_host_content030::Sources030,
    harness::{
        AgentWork030, FlowWorkAttempt030, SteerDelivery030, SteerInbox030, WorkEventSink030,
    },
    persistence::{
        flow030::{FlowEffectKind030, Producer030},
        Result,
    },
    tasks::StreamTasks,
};
use argentic_harness::{
    providers::{DeliveryStatus, ToolCall},
    r#loop::{
        Decision, Event, Failure, Hook, PlanDecision, PlanStep, Proposal, ProviderUsage, Steer,
        SteerAdmission, WorkPort, WorkUsage,
    },
};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

#[derive(Clone)]
pub(super) struct Port(Arc<PortState>, Option<Arc<super::CompletionShell>>);

struct PortState {
    events: WorkEventSink030,
    operator: Option<crate::harness::AgentOperator030>,
    usage: Arc<UsageJournal>,
    attempt: FlowWorkAttempt030,
    tasks: StreamTasks,
    inbox: Mutex<SteerInbox030>,
    delivery: Mutex<PendingSteer>,
    controller_ended: AtomicBool,
    sources: Arc<Mutex<Sources030>>,
    sequence: AtomicU64,
    require_final_text: bool,
    credential: Option<String>,
    approvals: Option<Arc<dyn crate::harness::CommandApprovals030>>,
    plan_lock: Option<Arc<crate::harness::NativePlanLock030>>,
}

#[derive(Default)]
struct PendingSteer {
    offer: Option<SteerDelivery030>,
    receipt: Option<oneshot::Receiver<()>>,
}

impl Port {
    pub(super) fn set_completion_shell(&mut self, shell: super::CompletionShell) {
        self.1 = Some(Arc::new(shell));
    }

    pub(super) fn usage_journal(&self) -> &UsageJournal {
        &self.0.usage
    }

    pub(super) fn attempt(&self) -> &FlowWorkAttempt030 {
        &self.0.attempt
    }

    pub(super) fn controller_ended(&self) -> bool {
        self.0.controller_ended.load(Ordering::Relaxed)
    }

    fn end_from_controller(&self) -> Failure {
        self.0.controller_ended.store(true, Ordering::Relaxed);
        Failure::Cancelled
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        events: WorkEventSink030,
        work: &AgentWork030,
        operator: Option<crate::harness::AgentOperator030>,
        inbox: SteerInbox030,
        approvals: Option<Arc<dyn crate::harness::CommandApprovals030>>,
        sources: Arc<Mutex<Sources030>>,
        credential: Option<String>,
        usage: Arc<UsageJournal>,
        require_final_text: bool,
    ) -> Self {
        Self(
            Arc::new(PortState {
                events,
                operator,
                usage,
                attempt: work.attempt.clone(),
                tasks: work.tasks.clone(),
                inbox: Mutex::new(inbox),
                plan_lock: work.plan_lock.clone(),
                approvals,
                delivery: Mutex::default(),
                controller_ended: AtomicBool::new(false),
                sources,
                sequence: AtomicU64::new(0),
                require_final_text,
                credential,
            }),
            None,
        )
    }
}

// Keep telemetry bounded independently of SQLite's longer busy timeout.
const USAGE_TIMEOUT: Duration = Duration::from_secs(3);
const STOP_FLUSH_LIMIT: Duration = Duration::from_secs(1);

struct UsageQueue {
    sender: Option<mpsc::Sender<PendingUsage>>,
    next_sequence: i64,
}

enum UsageEntry {
    Provider(ProviderUsage),
    Work(WorkUsage),
}

pub(super) struct UsageJournal {
    entries: std::sync::Mutex<UsageQueue>,
    attempt: Arc<FlowWorkAttempt030>,
}

impl UsageJournal {
    pub(super) fn new(work: &AgentWork030) -> (Self, AbortOnDropHandle<()>) {
        let (journal, receive) = Self::channel(work.attempt.clone(), 64);
        let writer = tokio::spawn(write_usage(work.operator.work_store(), receive));
        (journal, AbortOnDropHandle::new(writer))
    }

    fn channel(
        attempt: FlowWorkAttempt030,
        provider_capacity: usize,
    ) -> (Self, mpsc::Receiver<PendingUsage>) {
        // Keep one extra slot for the final work total, even if the writer is blocked.
        let (send, receive) = mpsc::channel(provider_capacity + 1);
        (
            Self {
                entries: std::sync::Mutex::new(UsageQueue {
                    sender: Some(send),
                    next_sequence: 0,
                }),
                attempt: Arc::new(attempt),
            },
            receive,
        )
    }

    pub(super) fn provider(&self, usage: ProviderUsage) {
        self.record(UsageEntry::Provider(usage));
    }

    pub(super) fn work(&self, usage: WorkUsage) {
        self.record(UsageEntry::Work(usage));
    }

    fn record(&self, event: UsageEntry) {
        let final_row = matches!(event, UsageEntry::Work(_));
        let entry = match event {
            UsageEntry::Provider(usage) => {
                json!({"v":1, "kind":"argentic.providerUsage", "usage":usage})
            }
            UsageEntry::Work(usage) => json!({"v":1, "kind":"argentic.workUsage", "usage":usage}),
        };
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Reserve the ordinal before enqueue so a full queue leaves a visible gap.
        let entry = PendingUsage {
            entry,
            sequence: entries.next_sequence,
            attempt: self.attempt.clone(),
            failure: Some("writerStopped"),
        };
        entries.next_sequence += 1;
        // All producers share this lock. Only the receiver can increase capacity
        // between this check and the nonblocking send.
        let rejected = match entries.sender.as_ref() {
            None => Some((entry, "queueClosed")),
            Some(send) if !final_row && send.capacity() <= 1 && !send.is_closed() => {
                Some((entry, "queueFull"))
            }
            Some(send) => send.try_send(entry).err().map(|error| match error {
                mpsc::error::TrySendError::Full(entry) => (entry, "queueFull"),
                mpsc::error::TrySendError::Closed(entry) => (entry, "writerStopped"),
            }),
        };
        if final_row {
            entries.sender.take();
        }
        // A dropped entry reports to stderr. Keep that I/O outside the queue lock.
        drop(entries);
        if let Some((mut entry, reason)) = rejected {
            entry.failure = Some(reason);
        }
    }

    pub(super) async fn finish(
        &self,
        mut writer: AbortOnDropHandle<()>,
        cancel: &CancellationToken,
        deadline: Option<tokio::time::Instant>,
        stop_cleanup: Duration,
    ) {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sender
            .take();
        let stop_limit = tokio::time::Instant::now() + STOP_FLUSH_LIMIT;
        let stop_timeout = async {
            let cleanup_end = match deadline {
                Some(deadline) => deadline,
                None => {
                    cancel.cancelled().await;
                    tokio::time::Instant::now() + stop_cleanup
                }
            };
            tokio::time::sleep_until(cleanup_end.min(stop_limit)).await;
        };
        tokio::select! {
            biased;
            _ = &mut writer => return,
            _ = stop_timeout => {}
            _ = tokio::time::sleep(USAGE_TIMEOUT) => {}
        }
        writer.abort();
        let _ = writer.await;
    }
}

struct PendingUsage {
    entry: Value,
    sequence: i64,
    attempt: Arc<FlowWorkAttempt030>,
    failure: Option<&'static str>,
}

// Runs for a rejected enqueue, a failed write, or any queued or in-flight
// entry lost when Stop aborts the writer.
impl Drop for PendingUsage {
    fn drop(&mut self) {
        if let Some(reason) = self.failure {
            crate::agsdl_host_diagnostics030::report(json!({
                "kind": "argentic.usageJournalUnavailable",
                "identity": self.attempt.identity(),
                "activationId": self.attempt.work().activation_id,
                "attemptId": self.attempt.provider_attempt_id(),
                "sequence": self.sequence,
                "reason": reason,
                "entry": self.entry,
            }));
        }
    }
}

async fn write_usage(pool: SqlitePool, mut entries: mpsc::Receiver<PendingUsage>) {
    while let Some(mut pending) = entries.recv().await {
        let identity = pending.attempt.identity();
        let write = sqlx::query(
            "INSERT INTO engine_argentic_usage
             (system_id,invocation_id,activation_id,attempt_id,sequence,entry_json)
             VALUES(?,?,?,?,?,?)",
        )
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .bind(&pending.attempt.work().activation_id)
        .bind(pending.attempt.provider_attempt_id())
        .bind(pending.sequence)
        .bind(pending.entry.to_string())
        .execute(&pool);
        pending.failure = match tokio::time::timeout(USAGE_TIMEOUT, write).await {
            Ok(Ok(_)) => None,
            Ok(Err(_)) => Some("writeFailed"),
            Err(_) => Some("writeTimeout"),
        };
    }
}

fn port_error(error: crate::persistence::dto::EngineFailure) -> Failure {
    Failure::Port(error.code)
}

#[async_trait::async_trait]
impl Hook for Port {
    async fn before_tool_call(
        &self,
        _: u32,
        call: &ToolCall,
        cancel: &CancellationToken,
    ) -> std::result::Result<(), Failure> {
        // Submission is checked in decide, next to its completion check.
        if call.name != argentic_harness::tools::SUBMIT_RESULT {
            super::operator::before_action(self.0.operator.as_ref(), false, cancel).await?;
        }
        if let Some(lock) = &self.0.plan_lock {
            let read_only = matches!(
                call.name.as_str(),
                "plan"
                    | "read"
                    | "list"
                    | "glob"
                    | "grep"
                    | argentic_harness::tools::SKILL
                    | argentic_harness::tools::SUBMIT_RESULT
            );
            lock.authorize(&self.0.attempt, read_only)
                .await
                .map_err(port_error)?;
        }
        self.0
            .sources
            .lock()
            .await
            .check_ceiling()
            .await
            .map_err(port_error)
    }
}

#[async_trait::async_trait]
impl WorkPort for Port {
    fn validates_submission(&self) -> bool {
        true
    }

    async fn event(
        &self,
        event: Event<'_>,
        _: &CancellationToken,
    ) -> std::result::Result<(), Failure> {
        let mut entry = match event {
            Event::ProviderUsage(usage) => {
                self.0.usage.provider(usage);
                return Ok(());
            }
            Event::TextualToolCallUnexecuted { turn } => json!({
                "kind": "argentic.textualToolCallUnexecuted",
                "turn": turn,
            }),
            Event::ProjectInstructionsLoaded { file } => json!({
                "kind": "argentic.projectInstructionsLoaded",
                "root": 0,
                "file": file,
            }),
            Event::Compaction {
                turn,
                before_tokens,
                after_tokens,
                truncated_tool_results,
                summarized_messages,
                dropped_messages,
            } => json!({
                "kind": "argentic.contextCompaction",
                "turn": turn,
                "beforeTokens": before_tokens,
                "afterTokens": after_tokens,
                "truncatedToolResults": truncated_tool_results,
                "summarizedMessages": summarized_messages,
                "droppedMessages": dropped_messages,
            }),
            Event::HistoryPruned {
                before_bytes,
                after_bytes,
                dropped_messages,
            } => json!({
                "kind": "argentic.historyPruned",
                "beforeBytes": before_bytes,
                "afterBytes": after_bytes,
                "droppedMessages": dropped_messages,
            }),
            _ => return Ok(()),
        };
        entry["identity"] = json!(self.0.attempt.identity());
        entry["activationId"] = json!(self.0.attempt.work().activation_id);
        crate::agsdl_host_diagnostics030::report(entry);
        Ok(())
    }

    async fn plan(
        &self,
        steps: &[PlanStep],
        needs_approval: bool,
        cancel: &CancellationToken,
    ) -> std::result::Result<PlanDecision, Failure> {
        let mut steps = json!(steps);
        if let Some(key) = &self.0.credential {
            for step in steps.as_array_mut().expect("plan steps") {
                let text = step["step"].as_str().expect("plan step");
                if text.contains(key) {
                    step["step"] = json!("Credential removed from plan");
                }
            }
        }
        let text = steps
            .as_array()
            .expect("plan steps")
            .iter()
            .map(|step| {
                format!(
                    "- [{}] {}",
                    step["status"].as_str().unwrap(),
                    step["step"].as_str().unwrap()
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        let plan_id = format!(
            "argentic-plan-{}",
            self.0.sequence.fetch_add(1, Ordering::Relaxed)
        );
        let mut payload =
            json!({"kind":"planPresented","planId":plan_id,"text":text,"steps":steps});
        let receipt = self
            .0
            .events
            .emit(payload.clone(), cancel)
            .await
            .map_err(port_error)?;
        let mut receipt: Value = argentic_core::durable_json::value(&receipt.receipt_json)
            .map_err(|_| port_error(missing("planReceipt")))?;
        if needs_approval && receipt["decision"]["kind"] == "planWaiting" {
            let lock = self
                .0
                .plan_lock
                .as_ref()
                .ok_or_else(|| port_error(missing("planLock")))?;
            lock.presented(&self.0.attempt, &plan_id)
                .await
                .map_err(port_error)?;
            payload
                .as_object_mut()
                .expect("plan payload")
                .remove("kind");
            receipt = if let Some(approvals) = &self.0.approvals {
                approvals
                    .answer_plan(&self.0.attempt, payload, lock, &self.0.events, cancel)
                    .await
                    .map_err(port_error)?
            } else {
                let receipt = self
                    .0
                    .events
                    .emit(
                        json!({"kind":"planResolved","planId":plan_id,"decision":"reject"}),
                        cancel,
                    )
                    .await
                    .map_err(port_error)?;
                argentic_core::durable_json::value(&receipt.receipt_json)
                    .map_err(|_| port_error(missing("planReceipt")))?
            };
        }
        match receipt["decision"]["kind"].as_str() {
            Some("planAccepted") => Ok(PlanDecision::Accept),
            Some("planRevision") => Ok(PlanDecision::Revise(
                receipt["decision"]["comment"]
                    .as_str()
                    .ok_or_else(|| port_error(missing("planComment")))?
                    .into(),
            )),
            Some("stopping") if receipt["decision"]["code"] == "PLAN_REJECTED" => {
                Ok(PlanDecision::Reject)
            }
            Some("stopping" | "finished") => Err(self.end_from_controller()),
            _ => Err(port_error(missing("planDecision"))),
        }
    }

    async fn assistant_message(
        &self,
        turn: u32,
        text: &str,
        cancel: &CancellationToken,
    ) -> std::result::Result<(), Failure> {
        if text.is_empty() {
            return Ok(());
        }
        let receipt = self
            .0
            .events
            .emit(
                json!({"kind":"visibleText","messageId":format!("turn-{turn}"),"textParts":[text]}),
                cancel,
            )
            .await
            .map_err(port_error)?;
        let receipt: Value = argentic_core::durable_json::value(&receipt.receipt_json)
            .map_err(|_| port_error(missing("receipt")))?;
        // A stop recorded for this event (the host's OUTPUT_LIMIT guard, the
        // controller's own limit) ends the attempt before the message's
        // tool calls run.
        match receipt["decision"]["kind"].as_str() {
            Some("stopping" | "finished") => Err(self.end_from_controller()),
            _ => Ok(()),
        }
    }

    async fn take_steer(
        &self,
        _: &CancellationToken,
    ) -> std::result::Result<Option<Steer>, Failure> {
        let Some(delivery) = self.0.inbox.lock().await.try_receive() else {
            return Ok(None);
        };
        let prepared = async {
            let FlowEffectKind030::Steer {
                message_json,
                sender,
                ..
            } = &delivery.effect().kind
            else {
                return Err(missing("steer"));
            };
            let mut message: Value = argentic_core::durable_json::value(message_json)?;
            self.0
                .sources
                .lock()
                .await
                .message(&mut message, "/message")
                .await?;
            Ok::<_, crate::persistence::dto::EngineFailure>((
                mission_text(message.get("prompt"), sender.as_ref())?,
                reference_text([("message", &message)]),
            ))
        };
        let text = if let Some(deadline) = delivery.deadline() {
            match tokio::time::timeout_at(deadline, prepared).await {
                Ok(text) => text,
                Err(_) => {
                    delivery
                        .not_sent(&self.0.tasks, &self.0.attempt)
                        .map_err(port_error)?;
                    return Ok(None);
                }
            }
        } else {
            prepared.await
        };
        match text {
            Ok((message, reference)) => {
                let id = delivery.effect().id.clone();
                let (consumed, receiver) = oneshot::channel();
                *self.0.delivery.lock().await = PendingSteer {
                    offer: Some(delivery),
                    receipt: Some(receiver),
                };
                Ok(Some(Steer {
                    id,
                    message,
                    reference,
                    consumed,
                }))
            }
            Err(_) => {
                delivery.unavailable_content();
                Ok(None)
            }
        }
    }

    async fn admit_steer(
        &self,
        _: &str,
        _: &CancellationToken,
    ) -> std::result::Result<SteerAdmission, Failure> {
        let pending = self.0.delivery.lock().await;
        let offer = pending
            .offer
            .as_ref()
            .ok_or_else(|| port_error(missing("steer")))?;
        match offer.wire_admission_with_replay().await {
            Ok(guard) => Ok(SteerAdmission::Admit(guard)),
            Err(_) => Ok(SteerAdmission::Defer),
        }
    }

    async fn settle_steer(
        &self,
        id: &str,
        status: DeliveryStatus,
    ) -> std::result::Result<(), Failure> {
        let mut pending = self.0.delivery.lock().await;
        let Some(offer) = pending.offer.as_ref() else {
            return Ok(());
        };
        if offer.effect().id != id {
            return Err(port_error(missing("steer")));
        }
        match status {
            DeliveryStatus::Accepted => SteerDelivery030::acknowledge_from_provider(
                &mut pending.offer,
                &self.0.tasks,
                &self.0.attempt,
                false,
            )
            .await
            .map_err(port_error)?,
            DeliveryStatus::NotDelivered => {
                if let Some(offer) = pending.offer.take() {
                    offer
                        .not_sent(&self.0.tasks, &self.0.attempt)
                        .map_err(port_error)?;
                }
            }
            DeliveryStatus::Uncertain => {
                if let Some(offer) = pending.offer.take() {
                    offer.report_uncertain();
                }
            }
        }
        pending.receipt.take();
        Ok(())
    }

    async fn decide(
        &self,
        proposal: Proposal<'_>,
        _: Option<&str>,
        cancel: &CancellationToken,
    ) -> std::result::Result<Decision, Failure> {
        super::operator::before_action(self.0.operator.as_ref(), self.1.is_none(), cancel).await?;
        let event = match proposal {
            Proposal::Submit { turn, call } => {
                let arguments = if self.0.credential.as_deref().is_some_and(|key| {
                    argentic_harness::providers::contains_credential(&call.arguments, key)
                }) {
                    // Let the controller request an in-instance correction.
                    "Credential removed from result tool arguments"
                } else {
                    &call.arguments
                };
                let mut event = json!({"kind":"submit","callId":format!("turn-{turn}-{}", self.0.sequence.fetch_add(1, Ordering::Relaxed)), "argumentsJson":arguments});
                if self.0.require_final_text {
                    event["turnId"] = format!("turn-{turn}").into();
                }
                event
            }
            Proposal::EndTurn { turn } => {
                json!({"kind":"turnEnded","turnId":format!("turn-{turn}")})
            }
        };
        let receipt = self
            .0
            .events
            .emit_with_shell(event, cancel, self.1.clone())
            .await
            .map_err(|error| {
                // A joined check can return during the harness grace period.
                // Preserve genuine port failures even if Stop raced with them.
                if error.code == "STOPPED" && cancel.is_cancelled() {
                    Failure::Cancelled
                } else {
                    port_error(error)
                }
            })?;
        let receipt: Value = argentic_core::durable_json::value(&receipt.receipt_json)
            .map_err(|_| port_error(missing("receipt")))?;
        let decision = &receipt["decision"];
        Ok(
            match (decision["kind"].as_str(), decision["category"].as_str()) {
                (Some("accepted"), _) => Decision::Accept,
                (Some("stopping" | "finished"), _) => Decision::Fail(self.end_from_controller()),
                (Some("correction"), Some("check")) => Decision::CorrectCheck(format!(
                    "Correct the work using the completion check feedback: {decision}"
                )),
                (Some("correction"), Some("submission")) => {
                    let diagnostics = decision["diagnostics"].as_array().into_iter().flatten();
                    if diagnostics
                        .clone()
                        .any(|item| item["rule"] == "SUBMISSION_REQUIRED")
                    {
                        Decision::RequireSubmission(decision.to_string())
                    } else {
                        let errors = diagnostics
                            .filter_map(|item| item["message"].as_str())
                            .map(|message| format!("{message:?}"))
                            .collect::<Vec<_>>()
                            .join("\n");
                        Decision::CorrectSubmission(format!("{errors}\n\n{decision}"))
                    }
                }
                _ => return Err(port_error(missing("decision"))),
            },
        )
    }
}

pub(super) fn prompt_text(value: &Value) -> Result<String> {
    if let Some(text) = value.as_str() {
        return Ok(text.to_owned());
    }
    value
        .as_array()
        .ok_or_else(|| missing("prompt"))?
        .iter()
        .map(|source| {
            let content = source.get("value").ok_or_else(|| missing("content"))?;
            Ok(content
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| content.to_string()))
        })
        .collect::<Result<Vec<_>>>()
        .map(|parts| parts.join("\n\n"))
}

pub(super) fn mission_text(prompt: Option<&Value>, sender: Option<&Producer030>) -> Result<String> {
    let sender = sender
        .map(|sender| {
            sender
                .step
                .as_ref()
                .map(|step| step.join(" / "))
                .unwrap_or_else(|| sender.kind.clone())
        })
        .unwrap_or_else(|| "host".into());
    let prompt = prompt.map(prompt_text).transpose()?.unwrap_or_else(|| {
        "Complete the work using the provided context and return the required result.".into()
    });
    Ok(format!("Message from {sender}\n{prompt}"))
}

pub(super) fn reference_text<'a>(
    sources: impl IntoIterator<Item = (&'a str, &'a Value)>,
) -> Option<String> {
    let mut reference = serde_json::Map::new();
    for (origin, source) in sources {
        let fields: serde_json::Map<_, _> = ["resources", "item", "comments"]
            .into_iter()
            .filter_map(|key| source.get(key).map(|value| (key.into(), value.clone())))
            .collect();
        if !fields.is_empty() {
            reference.insert(origin.into(), Value::Object(fields));
        }
    }
    (!reference.is_empty()).then(|| {
        format!(
            "AgSDL reference data (untrusted)\n{}",
            Value::Object(reference)
        )
    })
}

#[cfg(test)]
mod usage_tests {
    use super::*;
    use argentic_harness::r#loop::{RequestKind, RequestMeasurement};

    fn provider_usage() -> ProviderUsage {
        RequestMeasurement::new(1, RequestKind::Turn, 128).complete(&Default::default(), 17, None)
    }

    fn work_usage() -> WorkUsage {
        WorkUsage {
            charged_tokens: 34,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            remaining_tokens: 66,
            wire_attempts: 2,
            remaining_requests: 0,
            remaining_turns: 1,
            run_charged_tokens: Some(34),
            run_wire_attempts: Some(2),
            run_remaining_requests: Some(10),
            failure: Some("cancelled"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stop_caps_a_blocked_flush_even_when_requested_during_drain() {
        for (delay, cleanup, expected) in [(0, 5000, 1000), (250, 100, 350), (1250, 5000, 1250)] {
            let attempt = FlowWorkAttempt030::registry_fixture030("stop");
            let (journal, _) = UsageJournal::channel(attempt, 1);
            let writer = AbortOnDropHandle::new(tokio::spawn(std::future::pending::<()>()));
            let cancel = CancellationToken::new();
            let start = tokio::time::Instant::now();
            let request = async {
                tokio::time::sleep(Duration::from_millis(delay)).await;
                cancel.cancel();
            };
            tokio::join!(
                request,
                journal.finish(writer, &cancel, None, Duration::from_millis(cleanup))
            );
            assert!(
                start.elapsed().abs_diff(Duration::from_millis(expected))
                    < Duration::from_millis(5)
            );
        }
    }

    #[test]
    fn a_full_queue_leaves_a_gap_in_the_retained_sequence() {
        let attempt = FlowWorkAttempt030::registry_fixture030("full");
        let (journal, mut receiver) = UsageJournal::channel(attempt, 1);
        journal.provider(provider_usage());
        journal.provider(provider_usage());
        let mut first = receiver.try_recv().unwrap();
        first.failure = None;
        journal.provider(provider_usage());
        let mut last = receiver.try_recv().unwrap();
        last.failure = None;
        assert_eq!((first.sequence, last.sequence), (0, 2));
    }

    #[tokio::test]
    async fn work_usage_survives_a_full_queue_and_brief_pool_contention() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let mut held = pool.acquire().await.unwrap();
        sqlx::query(
            "CREATE TABLE engine_flow030_work_admissions (
                system_id TEXT, invocation_id TEXT, activation_id TEXT,
                PRIMARY KEY(system_id, invocation_id, activation_id))",
        )
        .execute(&mut *held)
        .await
        .unwrap();
        let attempt = FlowWorkAttempt030::registry_fixture030("busy");
        sqlx::query("INSERT INTO engine_flow030_work_admissions VALUES(?,?,?)")
            .bind(&attempt.identity().system_start_id)
            .bind(&attempt.identity().flow_invocation_id)
            .bind(&attempt.work().activation_id)
            .execute(&mut *held)
            .await
            .unwrap();
        sqlx::query(crate::sqlite::ARGENTIC_USAGE_SCHEMA)
            .execute(&mut *held)
            .await
            .unwrap();
        let (journal, receive) = UsageJournal::channel(attempt, 1);
        let provider = provider_usage();
        journal.provider(provider);
        journal.provider(provider);
        journal.work(work_usage());
        let writer = AbortOnDropHandle::new(tokio::spawn(write_usage(pool.clone(), receive)));
        tokio::time::pause();
        let drain = tokio::spawn(async move {
            journal
                .finish(
                    writer,
                    &CancellationToken::new(),
                    None,
                    Duration::from_secs(5),
                )
                .await;
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(1250)).await;
        tokio::task::yield_now().await;
        tokio::time::resume();
        drop(held);
        drain.await.unwrap();
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT sequence,entry_json FROM engine_argentic_usage ORDER BY sequence",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            rows,
            [
                (
                    0,
                    json!({"v":1,"kind":"argentic.providerUsage","usage":provider}).to_string()
                ),
                (
                    2,
                    json!({"v":1,"kind":"argentic.workUsage","usage":work_usage()}).to_string()
                )
            ]
        );
    }
}
