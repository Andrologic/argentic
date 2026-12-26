//! Runs one AgSDL work in a fresh or continuing conversation.

mod compaction;
pub use compaction::history_bytes;
mod delegate;
mod output;
mod plan;
mod repetition;
mod shell_output;
mod telemetry;
pub use telemetry::{ProviderUsage, RequestKind, RequestMeasurement, WorkUsage};
#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
mod turn;
pub use plan::{PlanDecision, PlanMode, PlanStatus, PlanStep};

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicU32, AtomicU8, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::Duration,
};

use async_trait::async_trait;
use futures::{stream, StreamExt};
use serde_json::{json, Value};
use tempfile::NamedTempFile;
use thiserror::Error;
use tokio::{
    sync::{mpsc, oneshot, OwnedMutexGuard},
    time::{self, Instant},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::Instrument;

use crate::{
    config::Settings,
    providers::{
        contains_credential, credential::TextScreen, Chunk, DeliveryProgress, DeliveryStatus,
        Finish, Message, ModelName, Provider, ProviderError, Request, RunRequestBudget, SteerRetry,
        ToolCall, ToolChoice, ToolDefinition, Usage, MIN_SCREENED_CREDENTIAL_BYTES,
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
    #[error("The model kept repeating tool calls without making progress")]
    ToolLoop,
    #[error("Automatic review stopped this work after repeated policy denials")]
    ReviewDenialLimit,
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
    pub usage: Option<WorkUsage>,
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
    ProviderUsage(ProviderUsage),
    TextualToolCallUnexecuted {
        turn: u32,
    },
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
    ProjectInstructionsLoaded {
        file: &'a str,
    },
    Compaction {
        turn: u32,
        before_tokens: usize,
        after_tokens: usize,
        truncated_tool_results: usize,
        summarized_messages: usize,
        dropped_messages: usize,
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
    /// Omit the steer and settle it with the evidence from earlier attempts.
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

/// Wire-level tool choice fallbacks for one session, keyed by provider and
/// model ID. Model variants send the same ID and share the fallback.
#[derive(Clone, Default)]
pub struct ToolChoiceCache(Arc<Mutex<ToolChoiceLevels>>);

type ToolChoiceLevels = HashMap<(String, String), Arc<AtomicU8>>;

impl ToolChoiceCache {
    fn for_model(&self, model: &ModelName) -> Arc<AtomicU8> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry((model.provider().into(), model.model().into()))
            .or_default()
            .clone()
    }
}

/// Extensions borrow the work's lifetime. Future drops must release their IO
/// and never leave detached work. The registry separately tracks blocking IO.
pub struct Harness {
    provider: Arc<dyn Provider>,
    registry: Arc<Registry>,
    settings: Settings,
    context_window: Option<u32>,
    protected_prefix_len: Option<usize>,
    mission_message_count: usize,
    project_instructions: Option<(&'static str, String)>,
    provider_credential: Option<String>,
    strip_inline_think: bool,
    plan: PlanMode,
    delegation: bool,
    hooks: Vec<Arc<dyn Hook>>,
    tool_choices: ToolChoiceCache,
    run_requests: Option<Option<RunRequestBudget>>,
}

impl Harness {
    pub fn new(provider: Arc<dyn Provider>, registry: Arc<Registry>, settings: Settings) -> Self {
        Self {
            provider,
            registry,
            settings,
            context_window: None,
            protected_prefix_len: None,
            mission_message_count: 1,
            project_instructions: None,
            provider_credential: None,
            strip_inline_think: false,
            plan: PlanMode::Off,
            delegation: false,
            hooks: Vec::new(),
            tool_choices: ToolChoiceCache::default(),
            run_requests: None,
        }
    }

    /// Root instructions already supplied in the protected prefix of this work.
    pub fn with_project_instructions(
        mut self,
        instructions: Option<(&'static str, String)>,
    ) -> Self {
        self.project_instructions = instructions;
        self
    }

    /// Share a request ceiling with other runs. Passing None disables that
    /// ceiling. Without an override, each run gets a fresh default ceiling.
    pub fn with_run_request_budget(mut self, budget: Option<RunRequestBudget>) -> Self {
        self.run_requests = Some(budget);
        self
    }

    /// Reuse provider fallbacks across harnesses in the same session.
    pub fn with_tool_choice_cache(mut self, cache: ToolChoiceCache) -> Self {
        self.tool_choices = cache;
        self
    }

    /// Screen model output for echoes of the configured HTTP header credential.
    pub fn with_provider_credential(mut self, credential: Option<String>) -> Self {
        self.provider_credential =
            credential.filter(|key| key.len() >= crate::providers::MIN_SCREENED_CREDENTIAL_BYTES);
        self
    }

    pub fn with_inline_think_stripping(mut self, enabled: bool) -> Self {
        self.strip_inline_think = enabled;
        self
    }

    pub fn with_context_window(mut self, context_window: Option<u32>) -> Self {
        self.context_window = context_window;
        self
    }

    /// Protect this many leading messages, including the system instructions,
    /// from history pruning and compaction. By default, the leading system
    /// messages and the user message immediately after them are protected.
    pub fn with_protected_prefix_len(mut self, count: usize) -> Self {
        self.protected_prefix_len = Some(count);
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

    /// Estimate the bytes of tool definitions available before extension discovery.
    pub fn base_tool_bytes(registry: &Registry, plan: PlanMode, delegation: bool) -> usize {
        compaction::tool_bytes(&turn::base_tools(registry, plan, delegation))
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
        let budget = Arc::new(Mutex::new(Budget {
            turns,
            tokens: Some(u64::from(settings.limit("maxTotalTokens"))),
            require_reported_usage: settings.requires_reported_usage(),
            requests: Some(Arc::new(AtomicU32::new(
                settings.limit("maxProviderRequests"),
            ))),
            run_requests: self
                .run_requests
                .clone()
                .unwrap_or_else(|| Some(RunRequestBudget::default())),
            summary_allowance: Arc::new(AtomicU32::new(compaction::MAX_SUMMARY_REQUESTS_PER_WORK)),
            ..Budget::default()
        }));
        let output = ToolOutput::for_work(self.provider_credential.as_deref()).with_work_resources(
            self.registry
                .work_resources()
                .unwrap_or_else(|| Arc::new(crate::tools::WorkResources::new(settings))),
        );
        output.seed_guidance(self.project_instructions.clone());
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
            let tool_choice_rejected = self.tool_choices.for_model(&work.model);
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
                textual_call_nonce: NEXT_TEXTUAL_CALL_NONCE.fetch_add(1, Ordering::Relaxed),
                artifacts: Vec::new(),
                shell_outputs: Default::default(),
                corrections: 0,
                repetition: Default::default(),
                force_submission: false,
                tool_choice_rejected: &tool_choice_rejected,
                history_end: work.messages.len(),
                protected_prefix: self
                    .protected_prefix_len
                    .unwrap_or_else(|| compaction::prefix_len(&work.messages))
                    .min(mission_end),
                mission: (mission_count > 0).then_some((mission_end - mission_count)..mission_end),
                correction_start: None,
                pending_read_exchange: None,
                response_text_start: None,
                pending_steer: VecDeque::new(),
                host_steer_pending: false,
                accepted_steer: Vec::new(),
                delivery: DeliveryProgress::default(),
                uncertain_steers: 0,
                output_ceiling: turn::settings_output_ceiling(self, &work.model),
                reported_window: None,
                retry_output_cap: None,
                failed_summaries: 0,
                input_scale: 1.0,
                plan_locked: self.plan.locked(),
                plan_context: None,
                guidance_context: None,
                budget,
                output,
                turn_limit,
                request_kind: if parent_tracker.is_some() {
                    RequestKind::Delegate
                } else {
                    RequestKind::Turn
                },
            };
            let grace = Duration::from_millis(u64::from(self.settings.limit("cancelGraceMs")));
            let (outcome, mut deadline, mut forced) = {
                let future = instance.execute(&mut work);
                tokio::pin!(future);
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        let deadline = tokio::time::Instant::now() + grace;
                        let stopped = tokio::time::timeout_at(deadline, &mut future).await;
                        let forced = stopped.is_err();
                        let outcome = match stopped {
                            Ok(Err(error @ Failure::Port(_))) => Err(error),
                            _ => Err(Failure::Cancelled),
                        };
                        (outcome, Some(deadline), forced)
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
            let cancelled = cancel.is_cancelled();
            let outcome = if cancelled {
                match (outcome, steer_result) {
                    (Err(error @ Failure::Port(_)), _) | (_, Err(error @ Failure::Port(_))) => {
                        Err(error)
                    }
                    _ => Err(Failure::Cancelled),
                }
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
            if cancelled
                || matches!(outcome, Err(Failure::Cancelled))
                || work.messages.len() > instance.history_end + 1
            {
                instance.finish_interrupted_history(&mut work.messages);
            } else {
                work.messages.truncate(instance.history_end);
            }
            compaction::bound_history(&mut work.messages, instance.protected_prefix);
            let usage = instance
                .budget()
                .ok()
                .map(|budget| WorkUsage::snapshot(&budget, outcome.as_ref().err()));
            RunReport {
                outcome,
                usage,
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
static NEXT_TEXTUAL_CALL_NONCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

struct RunResources<'a> {
    budget: Arc<Mutex<Budget>>,
    output: ToolOutput,
    parent_tracker: Option<&'a TaskTracker>,
}

#[derive(Default)]
struct Budget {
    turns: u32,
    tokens: Option<u64>,
    require_reported_usage: bool,
    requests: Option<Arc<AtomicU32>>,
    // The parent already owns its delivery. New deliveries for reviews and
    // delegates must leave one work request until the parent's next turn.
    submission_reserved: bool,
    wire_attempts: Arc<AtomicU32>,
    summary_allowance: Arc<AtomicU32>,
    charged_tokens: u64,
    cache_read_tokens: u64,
    cache_creation_tokens: u64,
    run_requests: Option<RunRequestBudget>,
    reviews: u32,
    review_turn: u32,
    reviews_this_turn: u32,
    review_overrun: bool,
    consecutive_denials: u32,
    policy_denials: u32,
}

impl Budget {
    // A work is bounded to 32 reviews, including its synchronous delegates.
    fn denial_limit(&self) -> bool {
        self.consecutive_denials >= 3 || self.policy_denials >= 10
    }

    fn delivery(&self) -> DeliveryProgress {
        let mut delivery = DeliveryProgress::with_attempts(
            self.requests.clone(),
            self.run_requests.clone(),
            self.wire_attempts.clone(),
        );
        delivery.preserve_parent_attempt = self.submission_reserved;
        delivery
    }

    fn has_turn(&self) -> bool {
        self.turns > 0 && self.tokens != Some(0)
    }

    fn charge(&mut self, tokens: u64) {
        self.charged_tokens = self.charged_tokens.saturating_add(tokens);
        if let Some(run) = &self.run_requests {
            run.charge_tokens(tokens);
        }
        self.tokens = self
            .tokens
            .map(|remaining| remaining.saturating_sub(tokens));
    }

    fn record_cache_usage(&mut self, usage: Option<Usage>) {
        if let Some(usage) = usage {
            self.cache_read_tokens = self
                .cache_read_tokens
                .saturating_add(usage.cache_read_tokens);
            self.cache_creation_tokens = self
                .cache_creation_tokens
                .saturating_add(usage.cache_creation_tokens);
        }
    }

    fn refund(&mut self, tokens: u64) {
        self.charged_tokens = self.charged_tokens.saturating_sub(tokens);
        self.tokens = self
            .tokens
            .map(|remaining| remaining.saturating_add(tokens));
        if let Some(run) = &self.run_requests {
            run.refund_tokens(tokens);
        }
    }

    fn exhaust(&mut self) {
        self.tokens = self.tokens.map(|_| 0);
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
    /// Record a completed policy decision. Transport or formatting errors
    /// provide no evidence about the action and must not affect these counts.
    pub fn record_decision(&self, denied: bool) -> Result<bool, Failure> {
        let mut budget = self
            .shared
            .lock()
            .map_err(|_| Failure::Port("Work budget unavailable".into()))?;
        if budget.denial_limit() {
            return Err(Failure::ReviewDenialLimit);
        }
        if denied {
            budget.consecutive_denials += 1;
            budget.policy_denials += 1;
        } else {
            budget.consecutive_denials = 0;
        }
        Ok(budget.denial_limit())
    }

    pub fn turn(&self) -> u32 {
        self.turn
    }

    pub fn reserve(
        &self,
        prompt_tokens: u64,
        max_output: u32,
    ) -> Result<Option<ReviewReservation>, Failure> {
        let mut budget = self
            .shared
            .lock()
            .map_err(|_| Failure::Port("Work budget unavailable".into()))?;
        let tokens = prompt_tokens.saturating_add(u64::from(max_output));
        if budget.denial_limit() {
            return Err(Failure::ReviewDenialLimit);
        }
        if budget.review_overrun
            || self.turn < budget.review_turn
            || budget.reviews >= MAX_REVIEWS_PER_WORK
            || budget.tokens.is_some_and(|remaining| remaining < tokens)
        {
            return Ok(None);
        }
        if self.turn > budget.review_turn {
            budget.review_turn = self.turn;
            budget.reviews_this_turn = 0;
        }
        if budget.reviews_this_turn >= MAX_REVIEWS_PER_TURN {
            return Ok(None);
        }
        budget.reviews_this_turn += 1;
        budget.reviews += 1;
        budget.charge(tokens);
        Ok(Some(ReviewReservation {
            delivery: budget.delivery(),
            shared: self.shared.clone(),
            tokens,
            max_output,
        }))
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

    pub fn release(self) {
        if let Ok(mut budget) = self.shared.lock() {
            budget.refund(self.tokens);
        }
    }

    /// Keep the reservation charged if the stream fails or omits usage.
    pub fn settle(self, usage: Option<Usage>) -> bool {
        let Ok(mut budget) = self.shared.lock() else {
            return false;
        };
        budget.record_cache_usage(usage);
        let Some(remaining) = budget.tokens else {
            return true;
        };
        let Some(usage) = usage else {
            return !budget.require_reported_usage;
        };
        let actual = usage.prompt_tokens.saturating_add(usage.completion_tokens);
        budget.review_overrun |= actual.saturating_sub(self.tokens) > remaining;
        if actual <= self.tokens {
            budget.refund(self.tokens - actual);
        } else {
            budget.charge(actual - self.tokens);
        }
        actual <= self.tokens && usage.completion_tokens <= u64::from(self.max_output)
    }
}

enum BatchOutcome {
    Complete,
    FileChangeFailed,
    RevisePlan { remaining: usize },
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
    textual_call_nonce: u64,
    artifacts: Vec<Artifact>,
    shell_outputs: shell_output::ShellOutputs,
    corrections: u32,
    repetition: repetition::Repetition,
    force_submission: bool,
    tool_choice_rejected: &'a AtomicU8,
    history_end: usize,
    protected_prefix: usize,
    mission: Option<std::ops::Range<usize>>,
    correction_start: Option<usize>,
    // Assistant position of the batch whose reads are awaiting delivery.
    // A provider can reuse the same tool call ID in a later turn.
    pending_read_exchange: Option<usize>,
    response_text_start: Option<usize>,
    pending_steer: VecDeque<Steer>,
    host_steer_pending: bool,
    accepted_steer: Vec<Message>,
    delivery: DeliveryProgress,
    uncertain_steers: usize,
    output_ceiling: u32,
    reported_window: Option<u32>,
    // One-shot output cap for the retry after a provider reported that the
    // prompt and the requested output exceed its window.
    retry_output_cap: Option<u32>,
    // Consecutive summary requests that returned nothing usable.
    failed_summaries: u32,
    // Prompt tokens the provider last counted per estimated token, never
    // below one.
    input_scale: f64,
    plan_locked: bool,
    plan_context: Option<String>,
    guidance_context: Option<String>,
    budget: Arc<Mutex<Budget>>,
    output: ToolOutput,
    turn_limit: u32,
    request_kind: RequestKind,
}

struct TurnAttempt {
    deadline: Instant,
    retries: u32,
    reduced_output: bool,
    requested_output: u32,
}

impl Instance<'_> {
    fn budget(&self) -> Result<MutexGuard<'_, Budget>, Failure> {
        self.budget
            .lock()
            .map_err(|_| Failure::Port("Work budget unavailable".into()))
    }

    fn check_review_budget(&self) -> Result<(), Failure> {
        let budget = self.budget()?;
        if budget.denial_limit() {
            return Err(Failure::ReviewDenialLimit);
        }
        if budget.review_overrun {
            return Err(Failure::TokenLimit);
        }
        Ok(())
    }

    fn input_tokens(&self, message_bytes: usize, tool_bytes: usize) -> usize {
        compaction::estimated_input_tokens(message_bytes, tool_bytes, self.input_scale)
    }

    fn observe_input(&mut self, bytes: usize, reported: u64) {
        let estimated = compaction::estimated_input_tokens(bytes, 0, 1.0).max(1);
        self.input_scale =
            (reported as f64 / estimated as f64).clamp(1.0, compaction::MAX_INPUT_SCALE);
    }

    // Settle before publishing usage. A budget violation is fatal even when
    // the caller can otherwise recover from a failed provider request.
    async fn record_request(
        &self,
        measurement: RequestMeasurement,
        delivery: &DeliveryProgress,
        estimate: u64,
        limit: Option<u64>,
        error: Option<&Failure>,
    ) -> Result<(), Failure> {
        let usage = measurement.usage();
        let charged = match usage {
            Some(usage) => usage.prompt_tokens.saturating_add(usage.completion_tokens),
            None if delivery.status() != DeliveryStatus::NotDelivered => estimate,
            None => 0,
        };
        let token_error = {
            let mut budget = self.budget()?;
            budget.charge(charged);
            budget.record_cache_usage(usage);
            let violation = match usage {
                Some(usage)
                    if limit.is_some_and(|limit| charged > limit)
                        || usage.completion_tokens
                            > u64::from(measurement.requested_output_cap()) =>
                {
                    Some(Failure::TokenLimit)
                }
                None if error.is_none()
                    && measurement.finish_reason() != Some(Finish::Length)
                    && budget.require_reported_usage =>
                {
                    Some(Failure::MissingUsage)
                }
                _ => None,
            };
            if violation.is_some() {
                budget.exhaust();
            }
            violation
        };
        let event = measurement.complete(delivery, charged, token_error.as_ref().or(error));
        self.port
            .event(Event::ProviderUsage(event), self.cancel)
            .await?;
        token_error.map_or(Ok(()), Err)
    }

    async fn request(
        &mut self,
        turn: u32,
        work: &mut Work,
        definitions: &[ToolDefinition],
        tool_bytes: usize,
        remaining: Option<u64>,
        attempt: &mut TurnAttempt,
    ) -> Result<Option<Response>, Failure> {
        let mut messages = Cow::Borrowed(work.messages.as_slice());
        for hook in &self.harness.hooks {
            time::timeout_at(
                attempt.deadline,
                hook.prepare_request(turn, &mut messages, self.cancel),
            )
            .await
            .map_err(|_| ProviderError::TurnTimeout)??;
        }
        let mut owned = match messages {
            Cow::Borrowed(messages) if std::ptr::eq(messages, work.messages.as_slice()) => None,
            replaced => Some(replaced.into_owned()),
        };
        let messages = RequestMessages::new(owned.as_mut().unwrap_or(&mut work.messages));
        if let Some(guidance) = &self.guidance_context {
            messages.messages.push(Message::User(guidance.clone()));
        }
        if let Some(plan) = &self.plan_context {
            messages.messages.push(Message::User(plan.clone()));
        }
        // Check at dispatch because retries and summaries spend requests
        // within a single turn. Keep the reminder out of stored history.
        if self.delivery.preserve_parent_attempt
            && (turn == self.turn_limit || self.delivery.remaining_attempts() == 1)
        {
            messages
                .messages
                .push(Message::User(delegate::FINAL_TURN.into()));
        }
        self.active()?;
        let mut guard = None;
        let mut index = 0;
        while let Some(steer) = self.pending_steer.get(index) {
            drop(guard.take());
            match time::timeout_at(
                attempt.deadline,
                self.port.admit_steer(&steer.id, self.cancel),
            )
            .await
            .map_err(|_| ProviderError::TurnTimeout)??
            {
                SteerAdmission::Admit(admitted) => {
                    guard = admitted;
                    if let Some(reference) = &steer.reference {
                        messages.messages.push(Message::User(reference.clone()));
                    }
                    messages.messages.push(Message::User(steer.message.clone()));
                    index += 1;
                }
                SteerAdmission::Defer => {
                    self.defer_steer(index).await?;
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
        let min_output_tokens = self.harness.provider.min_output_tokens();
        let input = self.input_tokens(message_bytes, tool_bytes) as u64;
        let mut max_output_tokens =
            self.output_limit(remaining.map(|limit| limit.saturating_sub(input)));
        if let Some(window) = self.harness.context_window {
            let room = u64::from(window).saturating_sub(input) as u32;
            if room < min_output_tokens {
                return Err(Failure::ContextWindowLimit);
            }
            max_output_tokens = max_output_tokens.min(room);
        }
        if let Some(cap) = self.retry_output_cap.take() {
            max_output_tokens = max_output_tokens.min(cap);
        } else if let Some(window) = self.reported_window {
            // Keep later turns inside the window the provider reported, as
            // long as the remaining room is useful. Otherwise let the provider
            // reject the request so that compaction frees space.
            let room = (u64::from(window).saturating_sub(input) as u32)
                .saturating_sub(turn::CONTEXT_MARGIN_TOKENS);
            if room >= turn::useful_output(max_output_tokens) {
                max_output_tokens = max_output_tokens.min(room);
            }
        }
        if max_output_tokens < min_output_tokens {
            return Err(Failure::TokenLimit);
        }
        attempt.requested_output = max_output_tokens;
        // An admitted steer may request other tools. Otherwise, force the
        // result tool by name when armed. The HTTP layer applies the fallback
        // learned in this session and keeps the full tool list to restore.
        let final_submission = work.submission_required
            && !self.plan_locked
            && self.harness.settings.force_submission_on_correction
            && (turn == self.turn_limit
                || self.budget()?.turns == 0
                || self.delivery.remaining_attempts() == 1);
        let force_choice = index == 0 && (self.force_submission || final_submission)
            // A tool-choice rejection refunds the work cap only. Keep the
            // last shared wire attempt available for inference.
            && self.delivery.remaining_run_attempts() > 1;
        let choice_rejected = self.tool_choice_rejected.load(Ordering::Relaxed);
        let tool_choice = if force_choice && choice_rejected < 2 {
            ToolChoice::Named(SUBMIT_RESULT)
        } else {
            ToolChoice::Auto
        };
        let delivery = self.delivery.clone();
        if force_choice && choice_rejected >= 2 {
            delivery.record_tool_choice_fallback(2);
        }
        let mut measurement = RequestMeasurement::new(turn, self.request_kind, max_output_tokens);
        measurement.turn_recovery(attempt.retries, attempt.reduced_output);
        let mut bytes = 0usize;
        let mut observed_bytes = 0usize;
        let cancel = self.cancel.clone();
        let stream = delivery.within_deadline(
            &mut attempt.deadline,
            async {
                let provider = self.harness.provider.clone();
                let mut transport = delivery.clone();
                let mut renew = guard.as_ref().map(|_| {
                    let (send, receive) = mpsc::channel(1);
                    transport.renew_steer = Some(send);
                    receive
                });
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
                        delivery: transport,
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
                    std::task::Poll::Pending => loop {
                        tokio::select! {
                            biased;
                            _ = delivery.accepted() => {
                                self.settle_steer().await?;
                                break request.await
                            }
                            Some(retry) = async { renew.as_mut()?.recv().await }, if renew.is_some() => {
                                if !self.renew_steer(retry).await? {
                                    self.retry_output_cap = Some(max_output_tokens);
                                    return Ok(None);
                                }
                            }
                            result = &mut request => break result,
                        }
                    },
                };
                if opened.is_ok() {
                    // Providers which return a stream directly have accepted the turn.
                    delivery.report(DeliveryStatus::Accepted);
                }
                // Keep the same offer across recovery attempts. Acceptance can still
                // settle it immediately, including when opening the body fails.
                if delivery.status() == DeliveryStatus::Accepted {
                    self.settle_steer().await?;
                }
                let mut stream = opened?;
                let mut text = String::new();
                let mut reasoning = String::new();
                let credential = self.harness.provider_credential.as_deref();
                let mut text_screen = TextScreen::new(credential);
                let mut think = output::InlineThink::new(self.harness.strip_inline_think);
                let mut reasoning_screen = TextScreen::new(credential);
                let mut replay = None;
                let mut calls = Vec::new();
                let mut ids = HashSet::new();
                let mut refused = HashSet::new();
                while let Some(chunk) = stream.next().await {
                    self.active()?;
                    let chunk = chunk?;
                    match chunk {
                        Chunk::Text(part) => {
                            observed_bytes = observed_bytes.saturating_add(part.len());
                            let part = text_screen.push(think.push(&part));
                            account_bytes(&mut bytes, part.len())?;
                            self.visible_text(turn, &part).await?;
                            text.push_str(&part);
                        }
                        Chunk::Reasoning(part) => {
                            observed_bytes = observed_bytes.saturating_add(part.len());
                            let part = reasoning_screen.push(part);
                            account_bytes(&mut bytes, part.len())?;
                            self.reasoning_text(turn, &part).await?;
                            reasoning.push_str(&part);
                        }
                        Chunk::ToolCall(mut call) => {
                            let metadata_bytes = call.id.len().saturating_add(call.name.len());
                            observed_bytes = observed_bytes
                                .saturating_add(metadata_bytes)
                                .saturating_add(call.arguments.len());
                            if credential.is_some_and(|key| {
                                key.len() >= MIN_SCREENED_CREDENTIAL_BYTES
                                    && (call.id.contains(key) || call.name.contains(key))
                            }) {
                                return Err(credential_in_response());
                            }
                            if credential
                                .is_some_and(|key| contains_credential(&call.arguments, key))
                            {
                                refused.insert(call.id.clone());
                                // Invalid JSON asks the Host's submission controller for its normal
                                // correction without sending the credential to the controller.
                                call.arguments.clear();
                            }
                            account_bytes(
                                &mut bytes,
                                metadata_bytes.saturating_add(call.arguments.len()),
                            )?;
                            if calls.len() >= 128
                                || call.id.is_empty()
                                || call.name.is_empty()
                                || !ids.insert(call.id.clone())
                            {
                                return Err(ProviderError::Invalid(
                                    "Invalid tool call batch".into(),
                                )
                                .into());
                            }
                            calls.push(call);
                        }
                        Chunk::Replay(mut state) => {
                            if self.harness.strip_inline_think {
                                output::strip_replay(&mut state);
                            }
                            if credential.is_some_and(|key| !state.screen(key)) {
                                return Err(credential_in_response());
                            }
                            replay = Some(state);
                        }
                        Chunk::End { finish, usage } => {
                            measurement.terminal(finish, usage);
                            if finish == Finish::ContextWindowExceeded {
                                return Err(ProviderError::ContextWindowExceeded.into());
                            }
                            let mut tail = text_screen.push(think.finish());
                            tail.push_str(&text_screen.finish());
                            account_bytes(&mut bytes, tail.len())?;
                            self.visible_text(turn, &tail).await?;
                            text.push_str(&tail);
                            let tail = reasoning_screen.finish();
                            account_bytes(&mut bytes, tail.len())?;
                            self.reasoning_text(turn, &tail).await?;
                            reasoning.push_str(&tail);
                            if finish == Finish::Filtered {
                                return Err(Failure::Filtered);
                            }
                            return Ok(Some(Response {
                                free_tokens: self.remaining_context(
                                    message_bytes + tool_bytes,
                                    observed_bytes,
                                    max_output_tokens,
                                    usage,
                                ),
                                text,
                                reasoning,
                                replay,
                                calls,
                                refused,
                                finish,
                            }));
                        }
                    }
                }
                Err(ProviderError::Invalid("Provider ended without a terminal chunk".into()).into())
            }
            .instrument(tracing::info_span!(
                "argentic.provider",
                turn,
                max_output_tokens
            )),
        );
        let response = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Failure::Cancelled),
            response = stream => response.unwrap_or(Err(ProviderError::TurnTimeout.into())),
        };
        if matches!(response, Ok(None)) {
            return response;
        }
        match (&response, measurement.usage()) {
            (
                Err(Failure::Provider(ProviderError::ContextBudgetExceeded {
                    input: Some(reported),
                    ..
                })),
                _,
            ) => self.observe_input(message_bytes + tool_bytes, u64::from(*reported)),
            (Ok(_), Some(usage)) => {
                self.observe_input(message_bytes + tool_bytes, usage.prompt_tokens);
            }
            _ => {}
        }
        let estimate = if measurement.finish_reason() == Some(Finish::ContextWindowExceeded)
            || matches!(
                response,
                Err(Failure::Provider(
                    ProviderError::Interrupted { .. } | ProviderError::ContextWindowExceeded
                ))
            ) {
            (1_024 + observed_bytes as u64 / 3).min(u64::from(max_output_tokens))
        } else {
            u64::from(max_output_tokens)
        };
        self.record_request(
            measurement,
            &delivery,
            input.saturating_add(estimate),
            remaining,
            response.as_ref().err(),
        )
        .await?;
        response
    }

    fn remaining_context(
        &self,
        prompt_bytes: usize,
        observed_bytes: usize,
        max_output_tokens: u32,
        usage: Option<Usage>,
    ) -> Option<u64> {
        let window = self
            .harness
            .context_window
            .into_iter()
            .chain(self.reported_window)
            .min()?;
        let prompt = usage.map_or_else(
            || self.input_tokens(prompt_bytes, 0) as u64,
            |usage| {
                let estimated = compaction::estimated_input_tokens(prompt_bytes, 0, 1.0);
                usage.prompt_tokens.max(estimated as u64)
            },
        );
        let completion =
            (observed_bytes.div_ceil(2) as u64).max(usage.map_or(0, |u| u.completion_tokens));
        // Use the same generation reserve as compaction. The request
        // estimate already includes the tools, guidance and history.
        let reserve = max_output_tokens.min(window / 4);
        Some(
            u64::from(window - reserve)
                .saturating_sub(prompt)
                .saturating_sub(completion),
        )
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

    async fn tool_batch(
        &mut self,
        turn: u32,
        calls: &[ToolCall],
        refused: &HashSet<String>,
        work: &mut Work,
        stale_shell: &mut bool,
    ) -> Result<BatchOutcome, Failure> {
        let parallelism = self.harness.settings.limit("maxParallelReads") as usize;
        let mut outcome = BatchOutcome::Complete;
        let mut failed = |call: &ToolCall, deferred: bool| {
            if deferred || crate::tools::file_mutation(&call.name) {
                outcome = BatchOutcome::FileChangeFailed;
            }
        };
        let mut pending = calls;
        while !pending.is_empty() {
            self.check_review_budget()?;
            if refused.contains(&pending[0].id) {
                failed(&pending[0], false);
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
                .take(parallelism)
                .take_while(|call| {
                    !refused.contains(&call.id) && self.harness.registry.parallel_read(call)
                })
                .count();
            let (batch, remaining) = pending.split_at(parallel_reads.max(1));
            pending = remaining;
            let call = &batch[0];
            if call.name == plan::TOOL && self.harness.plan != PlanMode::Off {
                self.before(turn, call).await?;
                let (result, revise) = self
                    .update_plan(call)
                    .instrument(tracing::info_span!("argentic.tool.plan", turn))
                    .await?;
                self.publish_tool(turn, call, &result, &mut work.messages)
                    .await?;
                if revise {
                    return Ok(BatchOutcome::RevisePlan {
                        remaining: pending.len(),
                    });
                }
                continue;
            }
            if self.plan_locked
                && !matches!(
                    call.name.as_str(),
                    "read" | "list" | "glob" | "grep" | crate::tools::SKILL
                )
            {
                failed(call, false);
                self.publish_tool(turn, call, PLAN_REQUIRED, &mut work.messages)
                    .await?;
                continue;
            }
            for call in batch {
                self.before(turn, call).await?;
            }
            if call.name == shell_output::TOOL && self.harness.registry.shell_enabled() {
                let result = self
                    .shell_outputs
                    .read(
                        &call.arguments,
                        &self.artifacts,
                        self.output.excerpt_budget(),
                        self.tracker,
                    )
                    .await
                    .unwrap_or_else(|error| json!({"error":error}).to_string());
                self.active()?;
                self.publish_tool(turn, call, &result, &mut work.messages)
                    .await?;
                continue;
            }
            let outputs = if call.name == delegate::TOOL {
                vec![match self
                    .delegate(work, call)
                    .instrument(tracing::info_span!("argentic.tool.delegate", turn))
                    .await
                {
                    Ok(page) => Ok(page.into()),
                    Err(delegate::DelegateError::Tool(error)) => Err(error),
                    Err(delegate::DelegateError::Budget(error)) => return Err(error),
                }]
            } else if batch.len() > 1 {
                stream::iter(batch.iter().cloned())
                    .map(|call| {
                        self.harness
                            .registry
                            .execute_read(
                                call,
                                self.cancel.child_token(),
                                self.tracker,
                                &self.output,
                                false,
                            )
                            .instrument(tracing::info_span!("argentic.tool", turn))
                    })
                    .buffered(batch.len())
                    .collect::<Vec<_>>()
                    .await
            } else {
                vec![self.execute_tool(call).await]
            };
            self.active()?;
            for (call, mut output) in batch.iter().zip(outputs) {
                if batch.len() > 1
                    && output
                        .as_ref()
                        .is_err_and(|error| error == crate::tools::READ_APPROVAL_REQUIRED)
                {
                    output = self.execute_tool(call).await;
                }
                // Native shell pages carry the process status even for
                // expected failures. Do not infer success by parsing stdout.
                *stale_shell |= self
                    .output
                    .observe_publication(call.name == "shell" && output.is_ok());
                let content = match output.and_then(|mut result| {
                    let file = self
                        .output
                        .accept(&mut result.page)
                        .map_err(|e| e.to_string())?;
                    self.shell_outputs.accept(
                        work.messages.len(),
                        &mut result,
                        file.as_ref().map(|_| self.artifacts.len()),
                    );
                    if let Some(file) = file {
                        self.artifacts.push(Artifact {
                            turn,
                            call_id: call.id.clone(),
                            file,
                        });
                    }
                    self.output.observe_read(&mut result);
                    Ok(result)
                }) {
                    Ok(page) => {
                        serde_json::to_string(&page).map_err(|e| Failure::Port(e.to_string()))?
                    }
                    Err(error) => {
                        failed(
                            call,
                            call.name == "shell"
                                && error.starts_with(crate::tools::GUIDANCE_DEFERRED),
                        );
                        match crate::tools::ResourceError::from_message(&error) {
                            Some(limit) => json!({
                                "error":error,
                                "code":limit.code(),
                                "workResources":self.output.work_resource_limits()
                            })
                            .to_string(),
                            None => json!({"error":error}).to_string(),
                        }
                    }
                };
                self.publish_tool(turn, call, &content, &mut work.messages)
                    .await?;
            }
            self.check_review_budget()?;
        }
        Ok(outcome)
    }

    async fn execute_tool(&self, call: &ToolCall) -> Result<crate::tools::ModelPage, String> {
        self.harness
            .registry
            .execute_for_turn(
                call.clone(),
                self.cancel.child_token(),
                self.tracker,
                &self.output,
                &self.harness.settings,
            )
            .await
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

    async fn defer_steer(&mut self, index: usize) -> Result<(), Failure> {
        self.port
            .settle_steer(
                &self.pending_steer[index].id,
                self.steer_delivery_status(index),
            )
            .await?;
        self.pending_steer.remove(index);
        self.uncertain_steers -= usize::from(index < self.uncertain_steers);
        Ok(())
    }

    // Keep an eligible offer inside the same HTTP exchange. A withdrawal
    // invalidates its serialized body. Rebuild with the same delivery
    // evidence, retry count, and active-time deadline.
    async fn renew_steer(&mut self, retry: SteerRetry) -> Result<bool, Failure> {
        let mut guard = None;
        for (index, steer) in self.pending_steer.iter().enumerate() {
            drop(guard.take());
            match self.port.admit_steer(&steer.id, self.cancel).await? {
                SteerAdmission::Admit(admitted) => guard = admitted,
                SteerAdmission::Defer => {
                    self.defer_steer(index).await?;
                    self.delivery.retry_offset = retry.retries;
                    return Ok(false);
                }
            }
        }
        let _ = retry.permit.send(guard);
        Ok(true)
    }

    async fn settle_steer(&mut self) -> Result<(), Failure> {
        while let Some(steer) = self.pending_steer.front() {
            let status = self.steer_delivery_status(0);
            self.port.settle_steer(&steer.id, status).await?;
            if let Some(steer) = self.pending_steer.pop_front() {
                self.uncertain_steers = self.uncertain_steers.saturating_sub(1);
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

    fn steer_delivery_status(&self, index: usize) -> DeliveryStatus {
        match self.delivery.status() {
            DeliveryStatus::NotDelivered if index < self.uncertain_steers => {
                DeliveryStatus::Uncertain
            }
            status => status,
        }
    }

    fn reset_request_delivery(&mut self) {
        if self.delivery.status() == DeliveryStatus::Uncertain {
            self.uncertain_steers = self.pending_steer.len();
        }
        self.delivery = self.delivery.fresh();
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
            self.repetition = Default::default();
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

fn optional_submission_prompt(tools: &[ToolDefinition], details: &str) -> String {
    const KEY_HINT_BYTES: usize = 256;
    let mut prompt = format!(
        "You can finish with a plain text reply. Prefer this when you have no structured results. Alternatively, correct the arguments and call {SUBMIT_RESULT} again."
    );
    // Enumerate only a closed set of names. The tool schema stays authoritative
    // for open, dynamic or very large result objects.
    let properties = tools
        .iter()
        .find(|tool| tool.name == SUBMIT_RESULT)
        .map(|tool| &tool.parameters["properties"]["results"])
        .filter(|schema| {
            schema["additionalProperties"] == false && schema.get("patternProperties").is_none()
        })
        .and_then(|schema| schema["properties"].as_object());
    if let Some(fields) = properties {
        if fields.is_empty() {
            prompt.push_str(" No keys are allowed in results.");
        } else if fields.keys().map(String::len).sum::<usize>() <= KEY_HINT_BYTES {
            let names = json!(fields.keys().collect::<Vec<_>>()).to_string();
            if names.len() <= KEY_HINT_BYTES {
                prompt.push_str(&format!(" The allowed keys in results are {names}."));
            }
        }
    }
    format!("{prompt}\n\n{details}")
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
    free_tokens: Option<u64>,
    replay: Option<crate::providers::Replay>,
    text: String,
    reasoning: String,
    calls: Vec<ToolCall>,
    refused: HashSet<String>,
    finish: Finish,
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
