//! Runs one AgSDL work in a fresh or continuing conversation.

mod compaction;
pub use compaction::history_bytes;
mod delegate;
mod plan;
pub use plan::{PlanDecision, PlanMode, PlanStatus, PlanStep};

use std::{
    borrow::Cow,
    collections::{HashSet, VecDeque},
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::Duration,
};

use async_trait::async_trait;
use futures::{stream, StreamExt};
use serde_json::{json, Value};
use tempfile::NamedTempFile;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot, OwnedMutexGuard};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    config::{Layer, Settings},
    providers::{
        contains_credential, credential::TextScreen, Chunk, DeliveryProgress, DeliveryStatus,
        Finish, Message, ModelName, Provider, ProviderError, Request, RunRequestBudget, ToolCall,
        ToolChoice, ToolDefinition, Usage, MIN_SCREENED_CREDENTIAL_BYTES,
    },
    tools::{Registry, ToolOutput, SUBMIT_RESULT},
};

pub struct Work {
    pub model: ModelName,
    pub reasoning_effort: Option<String>,
    pub messages: Vec<Message>,
    pub submission_required: bool,
    pub max_corrections: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Outcome {
    /// Concatenated visible text for this work, in emission order.
    pub text: String,
    pub submission: Option<Value>,
}

#[derive(Debug, Error)]
pub enum Failure {
    #[error(transparent)]
    Provider(#[from] ProviderError),
    #[error("Plan rejected")]
    PlanRejected,
    #[error("Work cancelled")]
    Cancelled,
    #[error("Turn limit reached")]
    TurnLimit,
    #[error("Token limit reached")]
    TokenLimit,
    #[error("The request does not fit the configured model context window")]
    ContextWindowLimit,
    #[error("Instance conversation exceeds the history limit")]
    HistoryLimit,
    #[error("Provider omitted usage while a total token limit was active")]
    MissingUsage,
    #[error("Provider filtered the response")]
    Filtered,
    #[error("OUTPUT_INVALID: {0}")]
    OutputInvalid(String),
    #[error("Work port: {0}")]
    Port(String),
}

#[derive(Debug)]
pub struct Artifact {
    pub turn: u32,
    pub call_id: String,
    pub file: NamedTempFile,
}

#[derive(Debug)]
pub struct RunReport {
    pub outcome: Result<Outcome, Failure>,
    pub physical_end: PhysicalEnd,
    pub artifacts: Vec<Artifact>,
    pub messages: Vec<Message>,
    publication_reports: Option<Arc<crate::tools::PublicationReportStore>>,
}

impl RunReport {
    /// Returns reports from the workers that have finished so far.
    /// Wait for physical shutdown first to collect reports after a forced Stop.
    pub fn publication_failures(&self) -> crate::tools::PublicationFailures {
        self.publication_reports
            .as_ref()
            .map(|store| store.snapshot())
            .unwrap_or_default()
    }

    /// Returns counts from completed workers without copying report details.
    pub fn publication_summary(&self) -> crate::tools::PublicationSummary {
        self.publication_reports
            .as_ref()
            .map(|store| store.summary())
            .unwrap_or_default()
    }
}

/// Local shutdown status. Only the host can turn confirmed shutdown into
/// a durable AgSDL join receipt.
#[derive(Debug)]
pub struct PhysicalEnd {
    forced: bool,
    pending_workers: Option<TaskTracker>,
}

impl PhysicalEnd {
    pub fn forced(&self) -> bool {
        self.forced
    }

    /// Whether the tracked tool workers have all stopped. A delegated run
    /// borrows its parent's tracker, which also holds the delegate's own task:
    /// its report says "not joined" until the parent run ends, and only the
    /// parent may wait for those workers.
    pub fn workers_joined(&self) -> bool {
        self.pending_workers
            .as_ref()
            .is_none_or(TaskTracker::is_empty)
    }

    /// Wait for any workers that outlasted the grace period. Blocking calls
    /// in the OS can delay this wait indefinitely. Never call it from inside
    /// the parent run on a delegated run's report: it would wait for itself.
    pub async fn wait_for_workers(&self) {
        if let Some(tracker) = &self.pending_workers {
            tracker.wait().await;
        }
    }
}

/// Queue entries are acknowledged only when appended to the conversation.
/// The sender identifies the origin in the mission itself.
pub struct Steer {
    pub id: String,
    pub message: String,
    pub reference: Option<String>,
    pub consumed: oneshot::Sender<()>,
}

#[derive(Debug)]
pub enum Event<'a> {
    VisibleText {
        turn: u32,
        text: &'a str,
    },
    Reasoning {
        turn: u32,
        text: &'a str,
    },
    ToolResult {
        turn: u32,
        call: &'a ToolCall,
        content: &'a str,
    },
    SteerConsumed {
        id: &'a str,
    },
    Compaction {
        turn: u32,
        before_tokens: usize,
        after_tokens: usize,
        truncated_tool_results: usize,
        summarized_messages: usize,
    },
    HistoryPruned {
        before_bytes: usize,
        after_bytes: usize,
        dropped_messages: usize,
    },
}

pub enum Proposal<'a> {
    Submit { turn: u32, call: &'a ToolCall },
    EndTurn { turn: u32 },
}

pub enum Decision {
    Accept,
    RequireSubmission(String),
    CorrectSubmission(String),
    CorrectCheck(String),
    Fail(Failure),
}

/// A host can serialize starting a provider request with its Stop and
/// completion decisions. The guard is released before awaiting the response.
pub enum SteerAdmission {
    Admit(Option<OwnedMutexGuard<()>>),
    Defer,
}

#[async_trait]
pub trait WorkPort: Send + Sync {
    async fn event(&self, _event: Event<'_>, _cancel: &CancellationToken) -> Result<(), Failure> {
        Ok(())
    }

    async fn plan(
        &self,
        _steps: &[PlanStep],
        needs_approval: bool,
        _cancel: &CancellationToken,
    ) -> Result<PlanDecision, Failure> {
        Ok(if needs_approval {
            PlanDecision::Reject
        } else {
            PlanDecision::Accept
        })
    }

    /// Receive the complete visible assistant message before its tools run.
    async fn assistant_message(
        &self,
        _turn: u32,
        _text: &str,
        _cancel: &CancellationToken,
    ) -> Result<(), Failure> {
        Ok(())
    }

    /// Pull at most one host delivery at the same safe point as queued steer.
    async fn take_steer(&self, _cancel: &CancellationToken) -> Result<Option<Steer>, Failure> {
        Ok(None)
    }

    /// An embedding controller may validate the exact raw submission itself.
    fn validates_submission(&self) -> bool {
        false
    }

    async fn admit_steer(
        &self,
        _id: &str,
        _cancel: &CancellationToken,
    ) -> Result<SteerAdmission, Failure> {
        Ok(SteerAdmission::Admit(None))
    }

    /// Settle the offer using transport evidence from the next request.
    async fn settle_steer(&self, _id: &str, _status: DeliveryStatus) -> Result<(), Failure> {
        Ok(())
    }

    /// The host may add validation or run a completion check. The local
    /// validator must also accept before execution can report success.
    async fn decide(
        &self,
        proposal: Proposal<'_>,
        validation_error: Option<&str>,
        _cancel: &CancellationToken,
    ) -> Result<Decision, Failure> {
        Ok(
            validation_error.map_or(Decision::Accept, |message| match proposal {
                Proposal::EndTurn { .. } => Decision::RequireSubmission(
                    json!({"kind":"correction","category":"submission","diagnostics":[{
                        "rule":"SUBMISSION_REQUIRED","pointer":"","message":message
                    }]})
                    .to_string(),
                ),
                Proposal::Submit { .. } => Decision::CorrectSubmission(format!("{message:?}")),
            }),
        )
    }
}

impl WorkPort for () {}

#[async_trait]
pub trait Hook: Send + Sync {
    async fn prepare_request(
        &self,
        _turn: u32,
        _messages: &mut Cow<'_, [Message]>,
        _cancel: &CancellationToken,
    ) -> Result<(), Failure> {
        Ok(())
    }

    /// Called after charging the agent response and before running its tools.
    fn begin_tool_batch(&self, _budget: &ReviewBudget) {}

    /// Called only when the provider accepted the request carrying the steer.
    fn steer_delivered(&self, _id: &str, _message: &str) {}

    async fn before_tool_call(
        &self,
        _turn: u32,
        _call: &ToolCall,
        _cancel: &CancellationToken,
    ) -> Result<(), Failure> {
        Ok(())
    }

    async fn after_tool_call(
        &self,
        _turn: u32,
        _call: &ToolCall,
        _content: &str,
        _cancel: &CancellationToken,
    ) -> Result<(), Failure> {
        Ok(())
    }

    async fn finish_turn(&self, _turn: u32, _cancel: &CancellationToken) -> Result<(), Failure> {
        Ok(())
    }
}

/// Extensions borrow the work's lifetime. Future drops must release their IO
/// and never leave detached work. The registry separately tracks blocking IO.
pub struct Harness {
    provider: Arc<dyn Provider>,
    registry: Arc<Registry>,
    settings: Settings,
    context_window: Option<u32>,
    mission_message_count: usize,
    provider_credential: Option<String>,
    plan: PlanMode,
    delegation: bool,
    hooks: Vec<Arc<dyn Hook>>,
    run_requests: Option<RunRequestBudget>,
}

impl Harness {
    pub fn new(provider: Arc<dyn Provider>, registry: Arc<Registry>, settings: Settings) -> Self {
        Self {
            provider,
            registry,
            settings,
            context_window: None,
            mission_message_count: 1,
            provider_credential: None,
            plan: PlanMode::Off,
            delegation: false,
            hooks: Vec::new(),
            run_requests: None,
        }
    }

    pub fn with_run_request_budget(mut self, budget: Option<RunRequestBudget>) -> Self {
        self.run_requests = budget;
        self
    }

    /// Screen model output for echoes of the configured HTTP header credential.
    pub fn with_provider_credential(mut self, credential: Option<String>) -> Self {
        self.provider_credential =
            credential.filter(|key| key.len() >= crate::providers::MIN_SCREENED_CREDENTIAL_BYTES);
        self
    }

    pub fn with_context_window(mut self, context_window: Option<u32>) -> Self {
        self.context_window = context_window;
        self
    }

    /// Protect this many trailing user messages as the current mission and
    /// its reference data during initial pruning and context compaction.
    pub fn with_mission_message_count(mut self, count: usize) -> Self {
        self.mission_message_count = count.max(1);
        self
    }

    pub fn with_plan(mut self, mode: PlanMode) -> Self {
        self.plan = mode;
        self
    }

    pub fn with_delegation(mut self) -> Self {
        self.delegation = true;
        self
    }

    pub fn with_hook(mut self, hook: Arc<dyn Hook>) -> Self {
        self.hooks.push(hook);
        self
    }

    pub async fn run(
        &self,
        work: Work,
        port: &dyn WorkPort,
        steer: mpsc::Receiver<Steer>,
        parent: CancellationToken,
    ) -> RunReport {
        let settings = &self.settings;
        let turns = settings.limit("maxTurns");
        let tokens = settings
            .get("maxTotalTokens")
            .filter(|(_, layer)| *layer != Layer::Default)
            .map(|(limit, _)| u64::from(limit));
        let budget = Arc::new(Mutex::new(Budget {
            turns,
            tokens,
            requests: settings
                .get("maxProviderRequests")
                .filter(|(_, layer)| *layer != Layer::Default)
                .map(|(limit, _)| Arc::new(std::sync::atomic::AtomicU32::new(limit))),
            run_requests: self.run_requests.clone(),
            ..Budget::default()
        }));
        let output = ToolOutput::for_work(self.provider_credential.as_deref());
        self.run_with_budget(
            work,
            port,
            steer,
            parent,
            RunResources {
                budget,
                output,
                parent_tracker: None,
            },
            turns,
        )
        .await
    }

    fn run_with_budget<'a>(
        &'a self,
        mut work: Work,
        port: &'a dyn WorkPort,
        steer: mpsc::Receiver<Steer>,
        parent: CancellationToken,
        RunResources {
            budget,
            output,
            parent_tracker,
        }: RunResources<'a>,
        turn_limit: u32,
    ) -> futures::future::BoxFuture<'a, RunReport> {
        Box::pin(async move {
            let cancel = parent.child_token();
            let _cancel_on_drop = cancel.clone().drop_guard();
            let owned_tracker = TaskTracker::new();
            let tracker = parent_tracker.unwrap_or(&owned_tracker);
            let tool_choice_rejected = AtomicU8::new(0);
            let mission_end = work.messages.len();
            let mission_count = work
                .messages
                .iter()
                .rev()
                .take(self.mission_message_count)
                .take_while(|message| matches!(message, Message::User(_)))
                .count();
            let mut instance = Instance {
                harness: self,
                port,
                steer,
                cancel: &cancel,
                tracker,
                text: String::new(),
                artifacts: Vec::new(),
                corrections: 0,
                force_submission: false,
                tool_choice_rejected: &tool_choice_rejected,
                history_end: work.messages.len(),
                protected_prefix: compaction::prefix_len(&work.messages),
                mission: (mission_count > 0).then_some((mission_end - mission_count)..mission_end),
                correction_start: None,
                response_text_start: None,
                pending_steer: VecDeque::new(),
                host_steer_pending: false,
                accepted_steer: Vec::new(),
                delivery: DeliveryProgress::default(),
                plan_locked: self.plan.locked(),
                plan_context: None,
                budget,
                output,
                turn_limit,
            };
            let grace = Duration::from_millis(u64::from(self.settings.limit("cancelGraceMs")));
            let (outcome, mut deadline, mut forced) = {
                let future = instance.execute(&mut work);
                tokio::pin!(future);
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        let deadline = tokio::time::Instant::now() + grace;
                        let forced = tokio::time::timeout_at(deadline, &mut future).await.is_err();
                        (Err(Failure::Cancelled), Some(deadline), forced)
                    }
                    outcome = &mut future => (outcome, None, false),
                }
            };
            let steer_result = {
                let settlement = instance.settle_steer();
                tokio::pin!(settlement);
                let result = match deadline {
                    Some(deadline) => tokio::time::timeout_at(deadline, &mut settlement).await,
                    None => tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            let stop_deadline = tokio::time::Instant::now() + grace;
                            deadline = Some(stop_deadline);
                            tokio::time::timeout_at(stop_deadline, &mut settlement).await
                        },
                        result = &mut settlement => Ok(result),
                    },
                };
                match result {
                    Ok(result) => result,
                    Err(_) => {
                        forced = true;
                        Err(Failure::Cancelled)
                    }
                }
            };
            // A transport acceptance is history even if Stop interrupted
            // the host callback. Dropping the sender closes its receipt.
            while let Some(steer) = instance.pending_steer.pop_front() {
                if instance.delivery.status() == DeliveryStatus::Accepted {
                    instance.record_delivered_steer(&steer.id, steer.reference, steer.message);
                }
            }
            instance.persist_steer(&mut work.messages);
            let outcome = if cancel.is_cancelled() {
                Err(Failure::Cancelled)
            } else {
                outcome.and_then(|outcome| steer_result.map(|()| outcome))
            };
            cancel.cancel();
            instance.steer.close();
            while instance.steer.try_recv().is_ok() {}
            // Delegated work borrows the parent's tracker. The parent closes
            // and joins it, including the child task itself.
            let mut pending_workers = parent_tracker.cloned();
            if parent_tracker.is_none() {
                tracker.close();
                let deadline = deadline.unwrap_or_else(|| tokio::time::Instant::now() + grace);
                if tokio::time::timeout_at(deadline, tracker.wait())
                    .await
                    .is_err()
                {
                    forced = true;
                    pending_workers = Some(tracker.clone());
                }
            }
            // Once a tool result is recorded, keep its batch paired in history.
            if matches!(outcome, Err(Failure::Cancelled))
                || work.messages.len() > instance.history_end + 1
            {
                instance.finish_interrupted_history(&mut work.messages);
            } else {
                work.messages.truncate(instance.history_end);
            }
            compaction::bound_history(&mut work.messages, instance.protected_prefix);
            RunReport {
                outcome,
                physical_end: PhysicalEnd {
                    forced,
                    pending_workers,
                },
                artifacts: instance.artifacts,
                messages: work.messages,
                publication_reports: instance.output.publication_report_store(),
            }
        })
    }
}

const PLAN_REQUIRED: &str = r#"{"error":"Present a plan using the plan tool before proceeding."}"#;

struct RunResources<'a> {
    budget: Arc<Mutex<Budget>>,
    output: ToolOutput,
    parent_tracker: Option<&'a TaskTracker>,
}

#[derive(Default)]
struct Budget {
    turns: u32,
    tokens: Option<u64>,
    requests: Option<Arc<std::sync::atomic::AtomicU32>>,
    run_requests: Option<RunRequestBudget>,
    reviews: u32,
    review_turn: u32,
    reviews_this_turn: u32,
    review_overrun: bool,
}

impl Budget {
    fn delivery(&self) -> DeliveryProgress {
        DeliveryProgress::with_attempts(self.requests.clone(), self.run_requests.clone())
    }

    fn has_turn(&self) -> bool {
        self.turns > 0 && self.tokens != Some(0)
    }

    fn charge(&mut self, tokens: u64) {
        self.tokens = self
            .tokens
            .map(|remaining| remaining.saturating_sub(tokens));
    }

    fn exhaust(&mut self) {
        self.charge(u64::MAX);
    }
}

const MAX_REVIEWS_PER_TURN: u32 = 4;
const MAX_REVIEWS_PER_WORK: u32 = 32;

/// Reserves a model review against the same token pool as the agent.
#[derive(Clone)]
pub struct ReviewBudget {
    shared: Arc<Mutex<Budget>>,
    turn: u32,
}

impl ReviewBudget {
    pub fn reserve(&self, prompt_tokens: u64, max_output: u32) -> Option<ReviewReservation> {
        let mut budget = self.shared.lock().ok()?;
        let tokens = prompt_tokens.saturating_add(u64::from(max_output));
        if budget.review_overrun
            || self.turn < budget.review_turn
            || budget.reviews >= MAX_REVIEWS_PER_WORK
            || budget.tokens.is_some_and(|remaining| remaining < tokens)
        {
            return None;
        }
        if self.turn > budget.review_turn {
            budget.review_turn = self.turn;
            budget.reviews_this_turn = 0;
        }
        if budget.reviews_this_turn >= MAX_REVIEWS_PER_TURN {
            return None;
        }
        budget.reviews_this_turn += 1;
        budget.reviews += 1;
        budget.charge(tokens);
        Some(ReviewReservation {
            delivery: budget.delivery(),
            shared: self.shared.clone(),
            tokens,
            max_output,
        })
    }
}

#[must_use]
pub struct ReviewReservation {
    delivery: DeliveryProgress,
    shared: Arc<Mutex<Budget>>,
    tokens: u64,
    max_output: u32,
}

impl ReviewReservation {
    /// Share the work's HTTP attempt allowance with the review provider.
    pub fn delivery(&self) -> DeliveryProgress {
        self.delivery.clone()
    }

    /// Keep the reservation charged if the stream fails or omits usage.
    pub fn settle(self, usage: Option<Usage>) -> bool {
        let Ok(mut budget) = self.shared.lock() else {
            return false;
        };
        let Some(remaining) = budget.tokens else {
            return true;
        };
        let Some(usage) = usage else {
            return false;
        };
        let actual = usage.prompt_tokens.saturating_add(usage.completion_tokens);
        budget.review_overrun |= actual.saturating_sub(self.tokens) > remaining;
        budget.tokens = Some(if actual <= self.tokens {
            remaining.saturating_add(self.tokens - actual)
        } else {
            remaining.saturating_sub(actual - self.tokens)
        });
        actual <= self.tokens && usage.completion_tokens <= u64::from(self.max_output)
    }
}

// Plan context and steer are request-only until the provider accepts delivery.
struct RequestMessages<'a> {
    messages: &'a mut Vec<Message>,
    original_len: usize,
}

impl<'a> RequestMessages<'a> {
    fn new(messages: &'a mut Vec<Message>) -> Self {
        Self {
            original_len: messages.len(),
            messages,
        }
    }
}

impl Drop for RequestMessages<'_> {
    fn drop(&mut self) {
        self.messages.truncate(self.original_len);
    }
}

struct Instance<'a> {
    harness: &'a Harness,
    port: &'a dyn WorkPort,
    steer: mpsc::Receiver<Steer>,
    cancel: &'a CancellationToken,
    tracker: &'a TaskTracker,
    text: String,
    artifacts: Vec<Artifact>,
    corrections: u32,
    force_submission: bool,
    tool_choice_rejected: &'a AtomicU8,
    history_end: usize,
    protected_prefix: usize,
    mission: Option<std::ops::Range<usize>>,
    correction_start: Option<usize>,
    response_text_start: Option<usize>,
    pending_steer: VecDeque<Steer>,
    host_steer_pending: bool,
    accepted_steer: Vec<Message>,
    delivery: DeliveryProgress,
    plan_locked: bool,
    plan_context: Option<String>,
    budget: Arc<Mutex<Budget>>,
    output: ToolOutput,
    turn_limit: u32,
}

impl Instance<'_> {
    async fn execute(&mut self, work: &mut Work) -> Result<Outcome, Failure> {
        let delivery = self.budget()?.delivery();
        self.delivery = delivery;
        let settings = &self.harness.settings;
        let turn_limit = self.turn_limit;
        let min_output = self.harness.provider.min_output_tokens();
        let mut definitions = Cow::Borrowed(self.harness.registry.tool_definitions());
        if self.harness.plan != PlanMode::Off {
            definitions.to_mut().push(plan::definition());
        }
        if self.harness.delegation && self.harness.registry.may_delegate() {
            definitions.to_mut().push(delegate::definition());
        }
        let dynamic_extensions = self
            .harness
            .registry
            .extension_definitions_change_between_turns();
        let mut extensions_ready = false;
        for turn in 1..=turn_limit {
            self.active()?;
            let remaining = {
                let mut budget = self.budget()?;
                budget.turns = budget.turns.checked_sub(1).ok_or(Failure::TurnLimit)?;
                budget.tokens
            };
            let max_output = u64::from(settings.limit("maxOutputTokens"))
                .min(remaining.unwrap_or(u64::MAX)) as u32;
            if max_output < min_output {
                return Err(Failure::TokenLimit);
            }
            if turn == 1 {
                self.prune_start_history(work).await?;
            }
            if !self.plan_locked && !extensions_ready {
                self.harness
                    .registry
                    .prepare_extensions(self.cancel)
                    .await
                    .map_err(Failure::Port)?;
                if !dynamic_extensions {
                    let extensions = self.harness.registry.extension_definitions();
                    if !extensions.is_empty() {
                        definitions.to_mut().extend(extensions);
                    }
                }
                extensions_ready = true;
            }
            let mut active_definitions = Cow::Borrowed(definitions.as_ref());
            if extensions_ready && dynamic_extensions {
                let extensions = self.harness.registry.extension_definitions();
                if !extensions.is_empty() {
                    active_definitions.to_mut().extend(extensions);
                }
            }
            let definitions = active_definitions;
            let tool_bytes = compaction::tool_bytes(&definitions);
            let compaction_bytes =
                tool_bytes.saturating_add(self.plan_context.as_ref().map_or(0, String::len));
            let charged = self
                .compact(turn, work, compaction_bytes, remaining, max_output, false)
                .await;
            let mut remaining = self.account(charged)?;
            if turn > 1 && compaction::history_bytes(&work.messages) > compaction::MAX_HISTORY_BYTES
            {
                return Err(Failure::HistoryLimit);
            }
            self.response_text_start = Some(self.text.len());
            let request_deadline = tokio::time::Instant::now()
                + Duration::from_millis(u64::from(settings.limit("maxTurnMs")));
            let mut response = self
                .request(turn, work, &definitions, tool_bytes, remaining)
                .await;
            if matches!(
                response,
                Err(Failure::Provider(ProviderError::ContextWindowExceeded))
            ) && self.delivery.status() == DeliveryStatus::NotDelivered
            {
                response = tokio::time::timeout_at(request_deadline, async {
                    if tokio::time::Instant::now() >= request_deadline {
                        return Err(ProviderError::TurnTimeout.into());
                    }
                    let before = compaction::history_bytes(&work.messages);
                    let charged = self
                        .compact(turn, work, compaction_bytes, remaining, max_output, true)
                        .await;
                    remaining = self.account(charged)?;
                    if compaction::history_bytes(&work.messages) < before {
                        if tokio::time::Instant::now() >= request_deadline {
                            return Err(ProviderError::TurnTimeout.into());
                        }
                        self.request(turn, work, &definitions, tool_bytes, remaining)
                            .await
                    } else {
                        response
                    }
                })
                .await
                .unwrap_or(Err(ProviderError::TurnTimeout.into()));
            }
            self.persist_steer(&mut work.messages);
            let response = match response {
                Ok(response) => response,
                Err(error) => {
                    self.budget()?.exhaust();
                    return Err(error);
                }
            };
            self.account(compaction::token_charge(
                response.usage,
                remaining,
                response.max_output_tokens,
            ))?;
            let finish = response.finish;
            let calls = response.calls;
            if !calls.is_empty() {
                let budget = ReviewBudget {
                    shared: self.budget.clone(),
                    turn,
                };
                for hook in &self.harness.hooks {
                    hook.begin_tool_batch(&budget);
                }
            }
            self.response_text_start = None;
            self.correction_start = None;
            self.force_submission = false;
            work.messages.push(Message::Assistant {
                text: response.text,
                reasoning: response.reasoning,
                replay: response.replay,
                calls: calls.clone(),
            });

            let response_index = work.messages.len() - 1;
            let mut pending = calls.as_slice();
            let mut accepted = None;
            while !pending.is_empty() {
                let read_count = pending
                    .iter()
                    .take_while(|call| call.name != SUBMIT_RESULT)
                    .count();
                let (reads, tail) = pending.split_at(read_count);
                if let Some(skipped) = self
                    .tool_batch(turn, reads, &response.refused, work)
                    .await?
                {
                    for call in skipped.iter().chain(tail) {
                        self.publish_tool(
                            turn,
                            call,
                            "Call not executed because the plan must be revised.",
                            &mut work.messages,
                        )
                        .await?;
                    }
                    break;
                }
                let Some((call, tail)) = tail.split_first() else {
                    break;
                };
                self.before(turn, call).await?;
                if self.plan_locked {
                    self.publish_tool(turn, call, PLAN_REQUIRED, &mut work.messages)
                        .await?;
                    pending = tail;
                    continue;
                }
                let validation = if response.refused.contains(&call.id) {
                    Err(CREDENTIAL_ARGUMENTS.into())
                } else if self.port.validates_submission() {
                    serde_json::from_str(&call.arguments).map_err(|e| e.to_string())
                } else {
                    self.harness.registry.validate_submission(&call.arguments)
                };
                let decision = self
                    .decide(
                        Proposal::Submit { turn, call },
                        validation.as_ref().err().map(String::as_str),
                    )
                    .await?;
                self.check_review_budget()?;
                let invalid = matches!(decision, Decision::CorrectSubmission(_));
                match self.apply(decision, work.max_corrections)? {
                    None => {
                        accepted = Some(validation.map_err(Failure::OutputInvalid)?);
                        self.publish_tool(turn, call, "Result accepted.", &mut work.messages)
                            .await?;
                        let Message::Assistant {
                            calls: reported, ..
                        } = &mut work.messages[response_index]
                        else {
                            unreachable!("response message is an assistant message");
                        };
                        reported.truncate(calls.len() - tail.len());
                        break;
                    }
                    Some(error) => {
                        self.correction_start = Some(response_index);
                        let error = if invalid {
                            format!("Correct the result arguments and call {SUBMIT_RESULT} again.\n\n{error}")
                        } else {
                            error
                        };
                        self.publish_tool(turn, call, &error, &mut work.messages)
                            .await?;
                    }
                }
                pending = tail;
            }
            self.history_end = work.messages.len();
            // With no outstanding tool messages, the next provider request
            // can include steering without breaking tool-call pairing.
            for hook in &self.harness.hooks {
                hook.finish_turn(turn, self.cancel).await?;
            }
            self.active()?;
            if let Some(submission) = accepted {
                return Ok(Outcome {
                    text: std::mem::take(&mut self.text),
                    submission: Some(submission),
                });
            }
            let can_continue = turn < turn_limit && self.budget()?.has_turn();
            if can_continue && self.collect_steer().await? {
                continue;
            }
            if calls.is_empty() && finish == Finish::Stop {
                if self.plan_locked {
                    work.messages.push(Message::User(PLAN_REQUIRED.into()));
                    self.history_end = work.messages.len();
                    continue;
                }
                // An ending work leaves any later arrivals unacknowledged.
                let validation = work
                    .submission_required
                    .then_some("Submit the required result before completing this work.");
                let decision = self.decide(Proposal::EndTurn { turn }, validation).await?;
                let missing_submission = matches!(decision, Decision::RequireSubmission(_))
                    || (work.submission_required
                        && matches!(decision, Decision::CorrectSubmission(_)));
                match self.apply(decision, work.max_corrections)? {
                    None if validation.is_none() => {
                        return Ok(Outcome {
                            text: std::mem::take(&mut self.text),
                            submission: None,
                        });
                    }
                    None => {
                        return Err(Failure::OutputInvalid(
                            "Required submission is missing".into(),
                        ))
                    }
                    Some(error) => {
                        self.correction_start = Some(response_index);
                        let error = if missing_submission {
                            self.force_submission = settings.force_submission_on_correction;
                            missing_submission_prompt(&definitions, &error)
                        } else {
                            error
                        };
                        work.messages.push(Message::User(error));
                        self.history_end = work.messages.len();
                    }
                }
            }
        }
        Err(Failure::TurnLimit)
    }

    fn budget(&self) -> Result<MutexGuard<'_, Budget>, Failure> {
        self.budget
            .lock()
            .map_err(|_| Failure::Port("Work budget unavailable".into()))
    }

    fn check_review_budget(&self) -> Result<(), Failure> {
        if self.budget()?.review_overrun {
            return Err(Failure::TokenLimit);
        }
        Ok(())
    }

    fn account(&self, charge: Result<u64, Failure>) -> Result<Option<u64>, Failure> {
        let mut budget = self.budget()?;
        match charge {
            Ok(charge) => {
                budget.charge(charge);
                Ok(budget.tokens)
            }
            Err(error) => {
                budget.exhaust();
                Err(error)
            }
        }
    }

    async fn request(
        &mut self,
        turn: u32,
        work: &mut Work,
        definitions: &[ToolDefinition],
        tool_bytes: usize,
        remaining: Option<u64>,
    ) -> Result<Response, Failure> {
        let mut messages = Cow::Borrowed(work.messages.as_slice());
        for hook in &self.harness.hooks {
            hook.prepare_request(turn, &mut messages, self.cancel)
                .await?;
        }
        let mut owned = match messages {
            Cow::Borrowed(messages) if std::ptr::eq(messages, work.messages.as_slice()) => None,
            replaced => Some(replaced.into_owned()),
        };
        let messages = RequestMessages::new(owned.as_mut().unwrap_or(&mut work.messages));
        if let Some(plan) = &self.plan_context {
            messages.messages.push(Message::User(plan.clone()));
        }
        self.active()?;
        let mut guard = None;
        let mut index = 0;
        while let Some(steer) = self.pending_steer.get(index) {
            drop(guard.take());
            match self.port.admit_steer(&steer.id, self.cancel).await? {
                SteerAdmission::Admit(admitted) => {
                    guard = admitted;
                    if let Some(reference) = &steer.reference {
                        messages.messages.push(Message::User(reference.clone()));
                    }
                    messages.messages.push(Message::User(steer.message.clone()));
                    index += 1;
                }
                SteerAdmission::Defer => {
                    self.pending_steer.remove(index);
                }
            }
        }
        self.active()?;
        // Hooks, the plan and admitted steering can add to the pruned
        // history. Bound the exact message list before transport admission.
        let message_bytes = compaction::history_bytes(messages.messages);
        if message_bytes > compaction::MAX_HISTORY_BYTES {
            return Err(Failure::HistoryLimit);
        }
        let min_output_tokens = u64::from(self.harness.provider.min_output_tokens());
        let mut output_room = u64::from(self.harness.settings.limit("maxOutputTokens"));
        let input = if self.harness.context_window.is_some() || remaining.is_some() {
            compaction::estimated_input_tokens(message_bytes, tool_bytes) as u64
        } else {
            0
        };
        if let Some(window) = self.harness.context_window {
            let room = u64::from(window).saturating_sub(input);
            if room < min_output_tokens {
                return Err(Failure::ContextWindowLimit);
            }
            output_room = output_room.min(room);
        }
        if let Some(remaining) = remaining {
            output_room = output_room.min(remaining.saturating_sub(input));
        }
        if output_room < min_output_tokens {
            return Err(Failure::TokenLimit);
        }
        let max_output_tokens = output_room as u32;
        // An admitted steer may request other tools. Otherwise, force the
        // result tool by name when armed. The HTTP layer applies the fallback
        // reached in this attempt and keeps the full tool list to restore.
        let tool_choice = if index == 0
            && self.force_submission
            && self.tool_choice_rejected.load(Ordering::Relaxed) < 2
        {
            ToolChoice::Named(SUBMIT_RESULT)
        } else {
            ToolChoice::Auto
        };
        let delivery = self.delivery.clone();
        let provider = self.harness.provider.clone();
        let request = provider.stream(
            Request {
                model: &work.model,
                reasoning_effort: work.reasoning_effort.as_deref(),
                messages: messages.messages,
                tools: definitions,
                tool_choice,
                tool_choice_rejected: Some(self.tool_choice_rejected),
                max_output_tokens,
                limits: (&self.harness.settings).into(),
                delivery: delivery.clone(),
            },
            self.cancel.child_token(),
        );
        tokio::pin!(request);
        // Start the request under admission. Waiting on HTTP while holding the
        // gate would prevent Stop and the sender's own deadline from settling.
        let first = futures::poll!(&mut request);
        drop(guard);
        let opened = match first {
            std::task::Poll::Ready(result) => result,
            std::task::Poll::Pending if self.pending_steer.is_empty() => request.await,
            std::task::Poll::Pending => {
                tokio::select! {
                    biased;
                    _ = delivery.accepted() => {
                        self.settle_steer().await?;
                        request.await
                    }
                    result = &mut request => result,
                }
            }
        };
        if opened.is_ok() {
            // Providers which return a stream directly have accepted the turn.
            delivery.report(DeliveryStatus::Accepted);
        } else if matches!(opened, Err(ProviderError::ContextWindowExceeded))
            && delivery.status() == DeliveryStatus::NotDelivered
        {
            // Keep the offer until the compacted request attempts admission
            // again or the work settles an undelivered steer.
            return Err(ProviderError::ContextWindowExceeded.into());
        }
        self.settle_steer().await?;
        let mut stream = opened?;
        let mut text = String::new();
        let mut reasoning = String::new();
        let credential = self.harness.provider_credential.as_deref();
        let mut text_screen = TextScreen::new(credential);
        let mut reasoning_screen = TextScreen::new(credential);
        let mut replay = None;
        let mut calls = Vec::new();
        let mut ids = HashSet::new();
        let mut refused = HashSet::new();
        let mut bytes = 0usize;
        while let Some(chunk) = stream.next().await {
            self.active()?;
            match chunk? {
                Chunk::Text(part) => {
                    let part = text_screen.push(part);
                    account_bytes(&mut bytes, part.len())?;
                    self.visible_text(turn, &part).await?;
                    text.push_str(&part);
                }
                Chunk::Reasoning(part) => {
                    let part = reasoning_screen.push(part);
                    account_bytes(&mut bytes, part.len())?;
                    self.reasoning_text(turn, &part).await?;
                    reasoning.push_str(&part);
                }
                Chunk::ToolCall(mut call) => {
                    if credential.is_some_and(|key| {
                        key.len() >= MIN_SCREENED_CREDENTIAL_BYTES
                            && (call.id.contains(key) || call.name.contains(key))
                    }) {
                        return Err(credential_in_response());
                    }
                    if credential.is_some_and(|key| contains_credential(&call.arguments, key)) {
                        refused.insert(call.id.clone());
                        // Invalid JSON asks the Host's submission controller for its normal
                        // correction without sending the credential to the controller.
                        call.arguments.clear();
                    }
                    account_bytes(
                        &mut bytes,
                        call.arguments
                            .len()
                            .saturating_add(call.id.len())
                            .saturating_add(call.name.len()),
                    )?;
                    if calls.len() >= 128
                        || call.id.is_empty()
                        || call.name.is_empty()
                        || !ids.insert(call.id.clone())
                    {
                        return Err(ProviderError::Invalid("Invalid tool call batch".into()).into());
                    }
                    calls.push(call);
                }
                Chunk::Replay(mut state) => {
                    if credential.is_some_and(|key| !state.screen(key)) {
                        return Err(credential_in_response());
                    }
                    replay = Some(state);
                }
                Chunk::End { finish, usage } => {
                    let tail = text_screen.finish();
                    account_bytes(&mut bytes, tail.len())?;
                    self.visible_text(turn, &tail).await?;
                    text.push_str(&tail);
                    let tail = reasoning_screen.finish();
                    account_bytes(&mut bytes, tail.len())?;
                    self.reasoning_text(turn, &tail).await?;
                    reasoning.push_str(&tail);
                    self.port
                        .assistant_message(turn, &text, self.cancel)
                        .await?;
                    match finish {
                        Finish::Length => return Err(Failure::TokenLimit),
                        Finish::Filtered => return Err(Failure::Filtered),
                        Finish::ToolCalls if calls.is_empty() => {
                            return Err(ProviderError::Invalid(
                                "Tool call finish without a tool call".into(),
                            )
                            .into())
                        }
                        _ => {
                            return Ok(Response {
                                text,
                                reasoning,
                                replay,
                                calls,
                                refused,
                                finish,
                                usage,
                                max_output_tokens,
                            })
                        }
                    }
                }
            }
        }
        Err(ProviderError::Invalid("Provider ended without a terminal chunk".into()).into())
    }

    async fn visible_text(&mut self, turn: u32, text: &str) -> Result<(), Failure> {
        if !text.is_empty() {
            self.port
                .event(Event::VisibleText { turn, text }, self.cancel)
                .await?;
            self.text.push_str(text);
        }
        Ok(())
    }

    async fn reasoning_text(&self, turn: u32, text: &str) -> Result<(), Failure> {
        if !text.is_empty() {
            self.port
                .event(Event::Reasoning { turn, text }, self.cancel)
                .await?;
        }
        Ok(())
    }

    async fn tool_batch<'a>(
        &mut self,
        turn: u32,
        calls: &'a [ToolCall],
        refused: &HashSet<String>,
        work: &mut Work,
    ) -> Result<Option<&'a [ToolCall]>, Failure> {
        let parallelism = self.harness.settings.limit("maxParallelReads") as usize;
        let mut pending = calls;
        while !pending.is_empty() {
            self.check_review_budget()?;
            if refused.contains(&pending[0].id) {
                self.publish_tool(
                    turn,
                    &pending[0],
                    &json!({"error": CREDENTIAL_ARGUMENTS}).to_string(),
                    &mut work.messages,
                )
                .await?;
                pending = &pending[1..];
                continue;
            }
            let parallel_reads = pending
                .iter()
                .take(if self.harness.registry.has_authorizer() {
                    1
                } else {
                    parallelism
                })
                .take_while(|call| {
                    !refused.contains(&call.id)
                        && matches!(call.name.as_str(), "read" | "list" | "glob" | "grep")
                })
                .count();
            let (batch, remaining) = pending.split_at(parallel_reads.max(1));
            pending = remaining;
            let call = &batch[0];
            if call.name == plan::TOOL && self.harness.plan != PlanMode::Off {
                self.before(turn, call).await?;
                let (result, revise) = self.update_plan(call).await?;
                self.publish_tool(turn, call, &result, &mut work.messages)
                    .await?;
                if revise {
                    return Ok(Some(pending));
                }
                continue;
            }
            if self.plan_locked
                && !matches!(
                    call.name.as_str(),
                    "read" | "list" | "glob" | "grep" | crate::tools::SKILL
                )
            {
                self.publish_tool(turn, call, PLAN_REQUIRED, &mut work.messages)
                    .await?;
                continue;
            }
            for call in batch {
                self.before(turn, call).await?;
            }
            let outputs = if call.name == delegate::TOOL {
                vec![match self.delegate(work, call).await {
                    Ok(page) => Ok(page),
                    Err(delegate::DelegateError::Tool(error)) => Err(error),
                    Err(delegate::DelegateError::Budget(error)) => return Err(error),
                }]
            } else {
                stream::iter(batch.iter().cloned())
                    .map(|call| {
                        self.harness.registry.execute(
                            call,
                            self.cancel.child_token(),
                            self.tracker,
                            &self.output,
                            &self.harness.settings,
                        )
                    })
                    .buffered(batch.len())
                    .collect::<Vec<_>>()
                    .await
            };
            self.active()?;
            for (call, output) in batch.iter().zip(outputs) {
                let content = match output.and_then(|mut page| {
                    if let Some(file) = self.output.accept(&mut page).map_err(|e| e.to_string())? {
                        self.artifacts.push(Artifact {
                            turn,
                            call_id: call.id.clone(),
                            file,
                        });
                    }
                    Ok(page)
                }) {
                    Ok(page) => {
                        serde_json::to_string(&page).map_err(|e| Failure::Port(e.to_string()))?
                    }
                    Err(error) => json!({"error":error}).to_string(),
                };
                self.publish_tool(turn, call, &content, &mut work.messages)
                    .await?;
            }
            self.check_review_budget()?;
        }
        Ok(None)
    }

    async fn update_plan(&mut self, call: &ToolCall) -> Result<(String, bool), Failure> {
        let steps = match plan::parse(&call.arguments) {
            Ok(steps) => steps,
            Err(error) => return Ok((json!({"error":error}).to_string(), false)),
        };
        let ask = self.plan_locked && self.harness.plan == PlanMode::Ask;
        match self.port.plan(&steps, ask, self.cancel).await? {
            PlanDecision::Accept => {
                self.plan_context = Some(plan::context(&steps)?);
                self.plan_locked = false;
                Ok((json!({"status":"accepted"}).to_string(), false))
            }
            PlanDecision::Revise(comment) => {
                self.plan_context = Some(format!(
                    "{}\nPlan review comment: {comment:?}",
                    plan::context(&steps)?
                ));
                Ok((
                    json!({"status":"revise","comment":comment}).to_string(),
                    true,
                ))
            }
            PlanDecision::Reject => Err(Failure::PlanRejected),
        }
    }

    async fn before(&self, turn: u32, call: &ToolCall) -> Result<(), Failure> {
        self.active()?;
        self.check_review_budget()?;
        for hook in &self.harness.hooks {
            hook.before_tool_call(turn, call, self.cancel).await?;
        }
        self.active()?;
        self.check_review_budget()
    }

    async fn publish_tool(
        &self,
        turn: u32,
        call: &ToolCall,
        content: &str,
        messages: &mut Vec<Message>,
    ) -> Result<(), Failure> {
        let content = if self
            .harness
            .provider_credential
            .as_deref()
            .is_some_and(|key| contains_credential(content, key))
        {
            ""
        } else {
            content
        };
        for hook in &self.harness.hooks {
            hook.after_tool_call(turn, call, content, self.cancel)
                .await?;
        }
        self.active()?;
        self.port
            .event(
                Event::ToolResult {
                    turn,
                    call,
                    content,
                },
                self.cancel,
            )
            .await?;
        messages.push(Message::Tool {
            call_id: call.id.clone(),
            content: content.into(),
        });
        Ok(())
    }

    async fn decide(
        &self,
        proposal: Proposal<'_>,
        error: Option<&str>,
    ) -> Result<Decision, Failure> {
        self.active()?;
        let decision = self.port.decide(proposal, error, self.cancel).await?;
        self.active()?;
        Ok(decision)
    }

    fn apply(&mut self, decision: Decision, limit: u32) -> Result<Option<String>, Failure> {
        match decision {
            Decision::Accept => Ok(None),
            Decision::CorrectCheck(message) => Ok(Some(message)),
            Decision::CorrectSubmission(message) | Decision::RequireSubmission(message) => {
                if self.corrections >= limit {
                    return Err(Failure::OutputInvalid(message));
                }
                self.corrections += 1;
                Ok(Some(message))
            }
            Decision::Fail(failure) => Err(failure),
        }
    }

    async fn collect_steer(&mut self) -> Result<bool, Failure> {
        self.delivery = self.delivery.fresh();
        // Take a finite snapshot. Continuous arrivals cannot hold a turn open.
        for _ in 0..self.steer.len() {
            self.active()?;
            let Ok(steer) = self.steer.try_recv() else {
                break;
            };
            if !steer.consumed.is_closed() {
                self.pending_steer.push_back(steer);
            }
        }
        // The host owns one outstanding offer until it is settled.
        if !self.host_steer_pending {
            if let Some(steer) = self.port.take_steer(self.cancel).await? {
                self.pending_steer.push_back(steer);
                self.host_steer_pending = true;
            }
        }
        Ok(!self.pending_steer.is_empty())
    }

    async fn settle_steer(&mut self) -> Result<(), Failure> {
        let status = self.delivery.status();
        while let Some(steer) = self.pending_steer.front() {
            self.port.settle_steer(&steer.id, status).await?;
            if let Some(steer) = self.pending_steer.pop_front() {
                if status == DeliveryStatus::Accepted {
                    self.record_delivered_steer(&steer.id, steer.reference, steer.message);
                    let _ = steer.consumed.send(());
                    self.port
                        .event(Event::SteerConsumed { id: &steer.id }, self.cancel)
                        .await?;
                }
            }
        }
        self.host_steer_pending = false;
        Ok(())
    }

    fn record_delivered_steer(&mut self, id: &str, reference: Option<String>, message: String) {
        for hook in &self.harness.hooks {
            hook.steer_delivered(id, &message);
        }
        if let Some(reference) = reference {
            self.accepted_steer.push(Message::User(reference));
        }
        self.accepted_steer.push(Message::User(message));
    }

    fn persist_steer(&mut self, messages: &mut Vec<Message>) {
        if !self.accepted_steer.is_empty() {
            messages.truncate(self.history_end);
            messages.append(&mut self.accepted_steer);
            self.history_end = messages.len();
        }
    }

    fn finish_interrupted_history(&self, messages: &mut Vec<Message>) {
        if let Some(Message::Assistant { calls, .. }) = messages.get(self.history_end) {
            let unanswered: Vec<_> = calls
                .iter()
                .skip(messages.len() - self.history_end - 1)
                .map(|call| Message::Tool {
                    call_id: call.id.clone(),
                    content: "Work stopped before a tool result was recorded.".into(),
                })
                .collect();
            messages.extend(unanswered);
        } else if let Some(start) = self
            .response_text_start
            .filter(|&start| start < self.text.len())
        {
            messages.push(Message::Assistant {
                text: self.text[start..].to_owned(),
                reasoning: String::new(),
                replay: None,
                calls: Vec::new(),
            });
        }
    }

    fn active(&self) -> Result<(), Failure> {
        if self.cancel.is_cancelled() {
            Err(Failure::Cancelled)
        } else {
            Ok(())
        }
    }
}

fn missing_submission_prompt(tools: &[ToolDefinition], details: &str) -> String {
    let mut prompt = format!(
        "Your previous reply did not call the {SUBMIT_RESULT} tool. Use the tool interface to call {SUBMIT_RESULT} now. Follow its argument schema and leave the assistant text empty."
    );
    if let Some(tool) = tools.iter().find(|tool| tool.name == SUBMIT_RESULT) {
        for (required, location) in [
            (&tool.parameters["required"], "argument fields"),
            (
                &tool.parameters["properties"]["results"]["required"],
                "keys in results",
            ),
        ] {
            if required.as_array().is_some_and(|fields| !fields.is_empty()) {
                prompt.push_str(&format!(" The required {location} are {required}."));
            }
        }
    }
    format!("{prompt}\n\n{details}")
}

struct Response {
    replay: Option<crate::providers::Replay>,
    text: String,
    reasoning: String,
    calls: Vec<ToolCall>,
    refused: HashSet<String>,
    finish: Finish,
    usage: Option<crate::providers::Usage>,
    max_output_tokens: u32,
}

const CREDENTIAL_ARGUMENTS: &str =
    "Tool arguments contain a configured provider credential. Remove it and retry.";

fn credential_in_response() -> Failure {
    ProviderError::Invalid("Provider response contains a configured credential".into()).into()
}

fn account_bytes(bytes: &mut usize, additional: usize) -> Result<(), Failure> {
    *bytes = bytes.saturating_add(additional);
    if *bytes > 8 * 1024 * 1024 {
        return Err(ProviderError::Invalid("Turn response exceeds 8 MiB".into()).into());
    }
    Ok(())
}

#[cfg(test)]
mod tool_schema_tests {
    use serde_json::Value;

    /// llama.cpp servers (LM Studio, Ollama) compile tool schemas into
    /// grammars and expand string lengths into bounded repetitions; a
    /// `maxLength` of 8192 made LM Studio reject every request. Lengths are
    /// checked in code instead.
    fn assert_grammar_friendly(name: &str, schema: &Value) {
        match schema {
            Value::Object(fields) => {
                for key in ["maxLength", "minLength", "pattern"] {
                    assert!(!fields.contains_key(key), "{name} schema uses {key}");
                }
                fields
                    .values()
                    .for_each(|value| assert_grammar_friendly(name, value));
            }
            Value::Array(items) => items
                .iter()
                .for_each(|value| assert_grammar_friendly(name, value)),
            _ => {}
        }
    }

    #[test]
    fn loop_tool_schemas_avoid_string_length_and_pattern_constraints() {
        for tool in [super::plan::definition(), super::delegate::definition()] {
            assert_grammar_friendly(&tool.name, &tool.parameters);
        }
    }
}
