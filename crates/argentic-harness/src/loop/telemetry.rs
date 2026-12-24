use serde::Serialize;
use tokio::time::Instant;

use super::{Budget, Failure, ProviderError};
use crate::providers::{DeliveryProgress, DeliveryStatus, Finish, Usage};

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum RequestKind {
    Turn,
    Summary,
    Delegate,
    Review,
}

/// One provider stream, including its transport retries. A failed stream may
/// have consumed wire attempts and tokens without returning terminal usage.
#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUsage {
    pub turn: u32,
    pub request: RequestKind,
    pub usage: Option<Usage>,
    pub charged_tokens: u64,
    pub requested_output_cap: u32,
    pub latency_ms: u64,
    pub wire_attempts: u32,
    pub retries: u32,
    pub turn_retries: u32,
    pub tool_choice_fallback: u8,
    pub effort_fallback: bool,
    pub output_cap_recovery: bool,
    pub delivery: DeliveryStatus,
    pub finish_reason: Option<Finish>,
    pub failure: Option<&'static str>,
}

pub struct RequestMeasurement {
    start: Instant,
    usage: ProviderUsage,
}

impl RequestMeasurement {
    pub fn new(turn: u32, request: RequestKind, requested_output_cap: u32) -> Self {
        Self {
            start: Instant::now(),
            usage: ProviderUsage {
                turn,
                request,
                requested_output_cap,
                usage: None,
                charged_tokens: 0,
                latency_ms: 0,
                wire_attempts: 0,
                retries: 0,
                turn_retries: 0,
                tool_choice_fallback: 0,
                effort_fallback: false,
                output_cap_recovery: false,
                delivery: DeliveryStatus::NotDelivered,
                finish_reason: None,
                failure: None,
            },
        }
    }

    pub(super) fn turn_recovery(&mut self, retries: u32, reduced_output: bool) {
        self.usage.turn_retries = retries;
        self.usage.output_cap_recovery = reduced_output;
    }

    pub fn terminal(&mut self, finish: Finish, usage: Option<Usage>) {
        self.usage.finish_reason = Some(finish);
        self.usage.usage = usage;
    }

    pub(super) fn usage(&self) -> Option<Usage> {
        self.usage.usage
    }

    pub(super) fn requested_output_cap(&self) -> u32 {
        self.usage.requested_output_cap
    }

    pub(super) fn finish_reason(&self) -> Option<Finish> {
        self.usage.finish_reason
    }

    pub fn complete(
        mut self,
        delivery: &DeliveryProgress,
        charged_tokens: u64,
        error: Option<&Failure>,
    ) -> ProviderUsage {
        self.usage.charged_tokens = charged_tokens;
        self.usage.latency_ms = self.start.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        self.usage.wire_attempts = delivery.wire_attempts();
        self.usage.retries = self.usage.wire_attempts.saturating_sub(1);
        self.usage.tool_choice_fallback = delivery.tool_choice_fallback();
        self.usage.effort_fallback = delivery.effort_fallback();
        self.usage.delivery = delivery.status();
        self.usage.failure = error.map(failure_kind);
        self.usage
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkUsage {
    pub charged_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub remaining_tokens: u64,
    pub wire_attempts: u32,
    pub remaining_requests: u32,
    pub remaining_turns: u32,
    pub run_charged_tokens: Option<u64>,
    pub run_wire_attempts: Option<u32>,
    pub run_remaining_requests: Option<u32>,
    pub failure: Option<&'static str>,
}

impl WorkUsage {
    pub(super) fn snapshot(budget: &Budget, error: Option<&Failure>) -> Self {
        let delivery = budget.delivery();
        let run_remaining_requests = budget.run_requests.as_ref().map(|run| run.remaining());
        let run_wire_attempts = budget
            .run_requests
            .as_ref()
            .zip(run_remaining_requests)
            .map(|(run, remaining)| run.limit() - remaining);
        Self {
            charged_tokens: budget.charged_tokens,
            cache_read_tokens: budget.cache_read_tokens,
            cache_creation_tokens: budget.cache_creation_tokens,
            remaining_tokens: budget.tokens.unwrap_or_default(),
            wire_attempts: budget
                .wire_attempts
                .load(std::sync::atomic::Ordering::Relaxed),
            remaining_requests: delivery.remaining_work_attempts(),
            remaining_turns: budget.turns,
            run_charged_tokens: budget.run_requests.as_ref().map(|run| run.charged_tokens()),
            run_wire_attempts,
            run_remaining_requests,
            failure: error.map(failure_kind),
        }
    }
}

fn failure_kind(error: &Failure) -> &'static str {
    match error {
        Failure::Provider(ProviderError::RequestLimit) => "workRequestLimit",
        Failure::Provider(ProviderError::RunRequestLimit) => "runRequestLimit",
        Failure::Provider(ProviderError::TurnTimeout) => "timeout",
        Failure::Provider(ProviderError::Interrupted { .. }) => "interrupted",
        Failure::Provider(
            ProviderError::ContextBudgetExceeded { .. } | ProviderError::ContextWindowExceeded,
        )
        | Failure::ContextWindowLimit => "contextWindowLimit",
        Failure::Provider(ProviderError::OutputLimitExceeded { .. }) => "outputLimit",
        Failure::Provider(ProviderError::Cancelled) | Failure::Cancelled => "cancelled",
        Failure::Provider(_) => "provider",
        Failure::MissingUsage => "missingUsage",
        Failure::TokenLimit => "tokenLimit",
        Failure::TurnLimit => "turnLimit",
        Failure::HistoryLimit => "historyLimit",
        Failure::Filtered => "filtered",
        Failure::ToolLoop => "toolLoop",
        Failure::ReviewDenialLimit => "reviewDenialLimit",
        Failure::PlanRejected => "planRejected",
        Failure::OutputInvalid(_) => "outputInvalid",
        Failure::Port(_) => "port",
    }
}
