//! Provider-independent conversation and streaming response types.

pub(crate) mod credential;
pub use credential::{
    contains_credential, redact_credential_values, MIN_SCREENED_CREDENTIAL_BYTES,
};
mod admission;
pub use admission::HttpAttemptGate;
mod anthropic_messages;
mod chat_completions;
mod http;
mod openai_responses;
mod reasoning;
pub use anthropic_messages::AnthropicMessages;
pub use chat_completions::{ChatCompletions, ChatOptions, ChatOutputTokenField, ReasoningReplay};
pub use http::{validate_credential_endpoint, HttpClient};
pub use openai_responses::OpenAiResponses;
pub use reasoning::{reasoning_capability, ReasoningCapability};

use std::{
    collections::VecDeque,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, Ordering},
        Arc, Mutex,
    },
};

use async_trait::async_trait;
use futures::{stream, stream::BoxStream};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct ModelName {
    provider: String,
    model: String,
    variant: Option<String>,
}

impl ModelName {
    pub fn provider(&self) -> &str {
        &self.provider
    }
    pub fn model(&self) -> &str {
        &self.model
    }
    pub fn variant(&self) -> Option<&str> {
        self.variant.as_deref()
    }
}

impl FromStr for ModelName {
    type Err = ProviderError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        let invalid =
            || ProviderError::Invalid("Expected provider/model or provider/model#variant".into());
        let (provider, tail) = name.split_once('/').ok_or_else(invalid)?;
        let (model, variant) = tail
            .split_once('#')
            .map_or((tail, None), |(model, variant)| (model, Some(variant)));
        if provider.is_empty()
            || provider.contains('#')
            || model.split('/').any(str::is_empty)
            || variant.is_some_and(|part| part.is_empty() || part.contains(['#', '/']))
            || name.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(invalid());
        }
        Ok(Self {
            provider: provider.into(),
            model: model.into(),
            variant: variant.map(str::to_owned),
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    /// Raw provider arguments. The tool can return a correction for bad JSON.
    pub arguments: String,
}

#[derive(Clone, Debug)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

impl ToolDefinition {
    /// Estimate the bytes contributed by this definition to a provider request.
    pub fn estimated_bytes(&self) -> usize {
        64 + self.name.len() + self.description.len() + self.parameters.to_string().len()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum Message {
    System(String),
    User(String),
    Assistant {
        text: String,
        reasoning: String,
        calls: Vec<ToolCall>,
        replay: Option<Replay>,
    },
    Tool {
        call_id: String,
        content: String,
    },
}

impl Message {
    /// Decode a checkpoint message whose JSON object keys were parsed literally.
    pub fn from_checkpoint_value(mut value: Value) -> serde_json::Result<Self> {
        // Serde interprets its private token keys again when deserializing
        // generic Value fields. Move the opaque provider items directly.
        let items = value
            .pointer_mut("/Assistant/replay/items")
            .and_then(|items| items.as_array_mut())
            .map(std::mem::take);
        let mut message = serde_json::from_value(value)?;
        if let (
            Self::Assistant {
                replay: Some(replay),
                ..
            },
            Some(items),
        ) = (&mut message, items)
        {
            replay.items = items;
        }
        Ok(message)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
enum WireFormat {
    Anthropic,
    Responses,
}

/// Provider-native assistant items reserved for replay with the same model.
/// Kept out of visible events and redacted in diagnostic output.
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Replay {
    format: WireFormat,
    model: ModelName,
    items: Vec<Value>,
}

impl std::fmt::Debug for Replay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Replay([redacted])")
    }
}

impl Replay {
    /// Mask editable text and strip rejected tool inputs. An echo in
    /// opaque data rejects the reply because those fields must stay intact.
    pub(crate) fn screen(&mut self, key: &str) -> bool {
        use credential::{redact, value_contains_credential};

        fn mask_text(value: &mut Value, key: &str) {
            if let Some(text) = value.as_str() {
                if let std::borrow::Cow::Owned(text) = redact(text, key) {
                    *value = Value::String(text);
                }
            }
        }

        for item in &mut self.items {
            let Some(fields) = item.as_object_mut() else {
                if value_contains_credential(item, key) {
                    return false;
                }
                continue;
            };
            let kind = fields.get("type").and_then(Value::as_str);
            let arguments = match (self.format, kind) {
                (WireFormat::Anthropic, Some("tool_use")) => Some("input"),
                (WireFormat::Responses, Some("function_call")) => Some("arguments"),
                _ => None,
            };
            match (self.format, kind) {
                (WireFormat::Anthropic, Some("text")) => {
                    if let Some(text) = fields.get_mut("text") {
                        mask_text(text, key);
                    }
                }
                (WireFormat::Responses, Some("message"))
                    if fields.get("role").and_then(Value::as_str) == Some("assistant") =>
                {
                    if let Some(parts) = fields.get_mut("content").and_then(Value::as_array_mut) {
                        for part in parts {
                            let field = match part["type"].as_str() {
                                Some("output_text") => "text",
                                Some("refusal") => "refusal",
                                _ => continue,
                            };
                            if let Some(text) = part.get_mut(field) {
                                mask_text(text, key);
                            }
                        }
                    }
                }
                _ => {}
            }
            for (name, value) in fields {
                if name.contains(key) {
                    return false;
                }
                if Some(name.as_str()) == arguments {
                    if name == "input" && value_contains_credential(value, key) {
                        *value = serde_json::json!({});
                    } else if name == "arguments" {
                        if let Some(raw) = value.as_str() {
                            if contains_credential(raw, key) {
                                *value = Value::String("{}".into());
                            }
                        } else if value_contains_credential(value, key) {
                            return false;
                        }
                    }
                } else if value_contains_credential(value, key) {
                    return false;
                }
            }
        }
        true
    }

    pub(crate) fn visible_text_parts_mut(&mut self) -> impl Iterator<Item = &mut String> {
        let format = self.format;
        self.items.iter_mut().flat_map(move |item| {
            match (format, item["type"].as_str()) {
                (WireFormat::Anthropic, Some("text")) => std::slice::from_mut(item),
                (WireFormat::Responses, Some("message")) if item["role"] == "assistant" => item
                    .get_mut("content")
                    .and_then(Value::as_array_mut)
                    .map(Vec::as_mut_slice)
                    .unwrap_or_default(),
                _ => &mut [],
            }
            .iter_mut()
            .filter_map(|part| match part["type"].as_str() {
                Some("text" | "output_text") => part.get_mut("text"),
                Some("refusal") => part.get_mut("refusal"),
                _ => None,
            })
            .filter_map(|part| match part {
                Value::String(text) => Some(text),
                _ => None,
            })
        })
    }

    /// Approximate serialized size, for history budgets and compaction.
    pub(crate) fn byte_len(&self) -> usize {
        self.items.iter().map(|item| item.to_string().len()).sum()
    }

    fn items(
        &self,
        format: WireFormat,
        model: &ModelName,
        calls: &[ToolCall],
    ) -> Option<Vec<Value>> {
        if self.format != format || &self.model != model {
            return None;
        }
        Some(
            self.items
                .iter()
                .filter(|item| {
                    let call_id = match item["type"].as_str() {
                        Some("tool_use") => item["id"].as_str(),
                        Some("function_call") => item["call_id"].as_str(),
                        _ => return true,
                    };
                    // The loop may record a successful submission and skip later calls.
                    calls.iter().any(|call| Some(call.id.as_str()) == call_id)
                })
                .cloned()
                .collect(),
        )
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ToolChoice<'a> {
    #[default]
    Auto,
    Required,
    Named(&'a str),
}

pub struct Request<'a> {
    pub model: &'a ModelName,
    pub reasoning_effort: Option<&'a str>,
    pub messages: &'a [Message],
    pub tools: &'a [ToolDefinition],
    pub tool_choice: ToolChoice<'a>,
    /// Tool choice fallback shared by requests for this provider/model:
    /// 0 none, 1 named choice rejected, 2 every forced choice rejected.
    pub tool_choice_rejected: Option<&'a std::sync::atomic::AtomicU8>,
    pub max_output_tokens: u32,
    pub limits: TurnLimits,
    pub delivery: DeliveryProgress,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum DeliveryStatus {
    #[default]
    NotDelivered,
    Uncertain,
    Accepted,
}

/// A request allowance shared across the native works of one host run.
#[derive(Clone)]
pub struct RunRequestBudget(Arc<RunBudget>);

struct RunBudget {
    limit: u32,
    attempts: Mutex<RunAttempts>,
    charged_tokens: AtomicU64,
}

struct RunAttempts {
    available: u32,
    reserved: u32,
}

// Optional work can hold a shared wire attempt for the main request.
// Other works cannot spend that reserved attempt.
struct MainAttempt {
    run: RunRequestBudget,
    reserved: AtomicBool,
}

impl Drop for MainAttempt {
    fn drop(&mut self) {
        if *self.reserved.get_mut() {
            if let Ok(mut attempts) = self.run.0.attempts.lock() {
                attempts.available += 1;
                attempts.reserved -= 1;
            }
        }
    }
}

impl Default for RunRequestBudget {
    fn default() -> Self {
        Self::new(
            std::num::NonZeroU32::new(crate::config::DEFAULT_RUN_PROVIDER_REQUESTS)
                .unwrap_or(std::num::NonZeroU32::MIN),
        )
    }
}

impl RunRequestBudget {
    pub fn new(limit: std::num::NonZeroU32) -> Self {
        Self(Arc::new(RunBudget {
            limit: limit.get(),
            attempts: Mutex::new(RunAttempts {
                available: limit.get(),
                reserved: 0,
            }),
            charged_tokens: AtomicU64::new(0),
        }))
    }

    /// Capture the allowance after all works sharing it have joined.
    pub fn idle_checkpoint(&self) -> Option<RunRequestCheckpoint> {
        let attempts = self.0.attempts.lock().ok()?;
        (attempts.reserved == 0).then(|| RunRequestCheckpoint {
            limit: self.limit(),
            remaining: attempts.available,
            charged_tokens: self.charged_tokens(),
        })
    }

    pub fn limit(&self) -> u32 {
        self.0.limit
    }

    pub fn remaining(&self) -> u32 {
        self.0
            .attempts
            .lock()
            .map_or(0, |attempts| attempts.available + attempts.reserved)
    }

    pub(crate) fn charge_tokens(&self, tokens: u64) {
        let _ = self
            .0
            .charged_tokens
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |total| {
                Some(total.saturating_add(tokens))
            });
    }

    pub(crate) fn refund_tokens(&self, tokens: u64) {
        let _ = self
            .0
            .charged_tokens
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |total| {
                Some(total.saturating_sub(tokens))
            });
    }

    pub fn charged_tokens(&self) -> u64 {
        self.0.charged_tokens.load(Ordering::Relaxed)
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunRequestCheckpoint {
    limit: u32,
    remaining: u32,
    charged_tokens: u64,
}

impl RunRequestCheckpoint {
    /// Restore a quiescent run under its original configured request limit.
    pub fn restore(self, limit: u32) -> Option<RunRequestBudget> {
        (limit != 0 && limit == self.limit && self.remaining <= limit).then(|| {
            RunRequestBudget(Arc::new(RunBudget {
                limit,
                attempts: Mutex::new(RunAttempts {
                    available: self.remaining,
                    reserved: 0,
                }),
                charged_tokens: AtomicU64::new(self.charged_tokens),
            }))
        })
    }
}

/// Reports whether the provider received this turn, independently of whether
/// the response body succeeds. Once accepted, later errors cannot undo it.
#[derive(Clone, Default)]
pub struct DeliveryProgress {
    status: tokio::sync::watch::Sender<DeliveryStatus>,
    // The first poll already owns the steer admission. Subsequent sends
    // must renew it, even when the previous response was just a 429.
    pub(crate) renew_steer: Option<tokio::sync::mpsc::Sender<SteerRetry>>,
    pub(crate) retry_offset: u32,
    remaining_attempts: Option<Arc<AtomicU32>>,
    pub(crate) preserve_parent_attempt: bool,
    main_attempt: Option<Arc<MainAttempt>>,
    summary_allowance: Option<Arc<AtomicU32>>,
    stats: Arc<DeliveryStats>,
    work_wire_attempts: Arc<AtomicU32>,
}

pub(crate) struct SteerRetry {
    pub retries: u32,
    pub permit: tokio::sync::oneshot::Sender<Option<tokio::sync::OwnedMutexGuard<()>>>,
}

#[derive(Default)]
struct DeliveryStats {
    clock: admission::RequestClock,
    wire_attempts: AtomicU32,
    tool_choice_fallback: AtomicU8,
    effort_fallback: AtomicBool,
}

impl DeliveryProgress {
    pub(crate) fn with_attempts(
        remaining_attempts: Option<Arc<AtomicU32>>,
        run_attempts: Option<RunRequestBudget>,
        work_wire_attempts: Arc<AtomicU32>,
    ) -> Self {
        Self {
            remaining_attempts,
            main_attempt: run_attempts.map(|run| {
                Arc::new(MainAttempt {
                    run,
                    reserved: AtomicBool::new(false),
                })
            }),
            work_wire_attempts,
            ..Self::default()
        }
    }

    pub(crate) fn fresh(&self) -> Self {
        Self {
            remaining_attempts: self.remaining_attempts.clone(),
            preserve_parent_attempt: self.preserve_parent_attempt,
            main_attempt: self.main_attempt.clone(),
            work_wire_attempts: self.work_wire_attempts.clone(),
            ..Self::default()
        }
    }

    pub(crate) fn summary(&self, allowance: Arc<AtomicU32>) -> Self {
        Self {
            summary_allowance: Some(allowance),
            ..self.fresh()
        }
    }

    pub fn wire_attempts(&self) -> u32 {
        self.stats.wire_attempts.load(Ordering::Relaxed)
    }

    pub fn tool_choice_fallback(&self) -> u8 {
        self.stats.tool_choice_fallback.load(Ordering::Relaxed)
    }

    pub fn effort_fallback(&self) -> bool {
        self.stats.effort_fallback.load(Ordering::Relaxed)
    }

    pub(super) fn record_tool_choice_fallback(&self, level: u8) {
        self.stats
            .tool_choice_fallback
            .fetch_max(level, Ordering::Relaxed);
    }

    pub(super) fn record_effort_fallback(&self) {
        self.stats.effort_fallback.store(true, Ordering::Relaxed);
    }

    pub(super) fn limits_attempts(&self) -> bool {
        self.remaining_attempts.is_some() || self.main_attempt.is_some()
    }

    pub(crate) fn remaining_attempts(&self) -> u32 {
        self.remaining_work_attempts()
            .saturating_sub(u32::from(self.preserve_parent_attempt))
            .min(self.remaining_run_attempts())
    }

    // Keep the reservation across fresh deliveries, including compaction.
    // The main request spends it, or MainAttempt releases it on drop.
    pub(crate) fn reserve_main_attempt(&self) -> Result<(), ProviderError> {
        if self.remaining_work_attempts() == 0 {
            return Err(ProviderError::RequestLimit);
        }
        let Some(main) = &self.main_attempt else {
            return Ok(());
        };
        let mut attempts = main
            .run
            .0
            .attempts
            .lock()
            .map_err(|_| ProviderError::RunRequestLimit)?;
        if !main.reserved.load(Ordering::Relaxed) {
            attempts.available = attempts
                .available
                .checked_sub(1)
                .ok_or(ProviderError::RunRequestLimit)?;
            attempts.reserved += 1;
            main.reserved.store(true, Ordering::Relaxed);
        }
        Ok(())
    }

    pub(crate) fn remaining_work_attempts(&self) -> u32 {
        self.remaining_attempts
            .as_ref()
            .map_or(u32::MAX, |remaining| remaining.load(Ordering::Relaxed))
    }

    pub(crate) fn remaining_run_attempts(&self) -> u32 {
        self.main_attempt.as_ref().map_or(u32::MAX, |main| {
            main.run.0.attempts.lock().map_or(0, |attempts| {
                attempts.available + u32::from(main.reserved.load(Ordering::Relaxed))
            })
        })
    }

    pub(super) fn charge_attempt(&self) -> Result<(), ProviderError> {
        let optional = self.summary_allowance.is_some();
        let main = self.main_attempt.as_deref();
        let mut run = main
            .map(|main| {
                main.run
                    .0
                    .attempts
                    .lock()
                    .map_err(|_| ProviderError::RunRequestLimit)
            })
            .transpose()?;
        if optional && self.wire_attempts() != 0 {
            return Err(ProviderError::RequestLimit);
        }
        let reserved = main.is_some_and(|main| main.reserved.load(Ordering::Relaxed));
        let needed = u32::from(optional) + u32::from(!reserved);
        if run
            .as_deref()
            .is_some_and(|attempts| attempts.available < needed)
        {
            return Err(ProviderError::RunRequestLimit);
        }
        let floor = u32::from(optional) + u32::from(self.preserve_parent_attempt);
        if let Some(allowance) = &self.summary_allowance {
            allowance
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                    value.checked_sub(1)
                })
                .map_err(|_| ProviderError::RequestLimit)?;
        }
        if let Some(remaining) = &self.remaining_attempts {
            if remaining
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                    (value > floor).then(|| value - 1)
                })
                .is_err()
            {
                if let Some(allowance) = &self.summary_allowance {
                    allowance.fetch_add(1, Ordering::Relaxed);
                }
                return Err(ProviderError::RequestLimit);
            }
        }
        if let (Some(attempts), Some(main)) = (run.as_deref_mut(), main) {
            attempts.available -= needed;
            if optional && !reserved {
                attempts.reserved += 1;
                main.reserved.store(true, Ordering::Relaxed);
            } else if !optional && reserved {
                attempts.reserved -= 1;
                main.reserved.store(false, Ordering::Relaxed);
            }
        }
        self.stats.wire_attempts.fetch_add(1, Ordering::Relaxed);
        self.work_wire_attempts.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// A recognized tool-choice rejection did not run inference. Refund the
    /// work's reservation. The optional run cap still bounds wire attempts.
    pub(super) fn refund_work_attempt(&self) {
        if let Some(remaining) = &self.remaining_attempts {
            remaining.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn report(&self, status: DeliveryStatus) {
        self.status.send_if_modified(|current| {
            if *current == DeliveryStatus::Accepted || *current == status {
                return false;
            }
            *current = status;
            true
        });
    }

    pub fn status(&self) -> DeliveryStatus {
        *self.status.borrow()
    }

    pub(crate) async fn accepted(&self) {
        let _ = self
            .status
            .subscribe()
            .wait_for(|status| *status == DeliveryStatus::Accepted)
            .await;
    }
}

#[derive(Clone, Copy, Debug)]
pub struct TurnLimits {
    pub timeout: std::time::Duration,
    pub response_bytes: usize,
}

impl Default for TurnLimits {
    fn default() -> Self {
        Self::from(&crate::config::Settings::default())
    }
}

impl From<&crate::config::Settings> for TurnLimits {
    fn from(settings: &crate::config::Settings) -> Self {
        Self {
            timeout: std::time::Duration::from_millis(u64::from(settings.limit("maxTurnMs"))),
            response_bytes: settings.limit("maxTurnBytes") as usize,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Usage {
    #[serde(alias = "prompt_tokens")]
    pub prompt_tokens: u64,
    #[serde(alias = "completion_tokens")]
    pub completion_tokens: u64,
    /// A subset of prompt_tokens.
    #[serde(default)]
    #[serde(alias = "cache_read_tokens")]
    pub cache_read_tokens: u64,
    /// A subset of prompt_tokens.
    #[serde(default)]
    #[serde(alias = "cache_creation_tokens")]
    pub cache_creation_tokens: u64,
    /// A subset of completion_tokens when the provider reports it.
    #[serde(default)]
    #[serde(alias = "reasoning_tokens")]
    pub reasoning_tokens: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Finish {
    Stop,
    ToolCalls,
    Length,
    ContextWindowExceeded,
    Filtered,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Chunk {
    Text(String),
    Reasoning(String),
    ToolCall(ToolCall),
    Replay(Replay),
    End {
        finish: Finish,
        usage: Option<Usage>,
    },
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ProviderError {
    #[error("Provider refused the request because the context window was exceeded")]
    ContextWindowExceeded,
    #[error("Provider refused the request because the {window}-token context window was exceeded")]
    ContextBudgetExceeded {
        window: u32,
        input: Option<u32>,
        requested: u32,
    },
    #[error("Provider refused the requested output token limit")]
    OutputLimitExceeded { requested: u32, limit: Option<u32> },
    #[error("Invalid provider request or response: {0}")]
    Invalid(String),
    #[error("Provider transport: {0}")]
    Transport(String),
    #[error("Provider HTTP {status}: {message}")]
    Http { status: u16, message: String },
    #[error("Provider stream HTTP {status}: {message}")]
    Stream { status: u16, message: &'static str },
    #[error("Provider stream interrupted: {message}")]
    Interrupted {
        retryable: bool,
        message: &'static str,
    },
    #[error("Provider turn deadline exceeded")]
    TurnTimeout,
    #[error("Provider request budget exhausted")]
    RequestLimit,
    #[error("Run provider request budget exhausted")]
    RunRequestLimit,
    #[error("Provider turn response byte budget exceeded")]
    ResponseTooLarge,
    #[error("Provider request cancelled")]
    Cancelled,
}

pub(crate) const LM_STUDIO_ENGINE_INTERRUPTION: &str =
    "LM Studio reported a transient engine error";

pub type ProviderStream = BoxStream<'static, Result<Chunk, ProviderError>>;

impl ProviderError {
    fn interrupted(message: &'static str) -> Self {
        Self::Interrupted {
            retryable: true,
            message,
        }
    }
}

/// The stream and request future own their IO. Dropping either must shut down
/// local work. Implementations must not spawn detached work.
#[async_trait]
pub trait Provider: Send + Sync {
    fn min_output_tokens(&self) -> u32 {
        1
    }

    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError>;
}

/// One script per request, consumed in order. There is no timing or network IO.
#[derive(Default)]
pub struct ScriptedProvider(Mutex<VecDeque<Vec<Result<Chunk, ProviderError>>>>);

impl ScriptedProvider {
    pub fn new(turns: impl IntoIterator<Item = Vec<Result<Chunk, ProviderError>>>) -> Self {
        Self(Mutex::new(turns.into_iter().collect()))
    }
}

#[async_trait]
impl Provider for ScriptedProvider {
    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        if cancel.is_cancelled() {
            return Err(ProviderError::Cancelled);
        }
        request.delivery.charge_attempt()?;
        let turn = self
            .0
            .lock()
            .map_err(|_| ProviderError::Invalid("Script lock poisoned".into()))?
            .pop_front()
            .ok_or_else(|| ProviderError::Invalid("Script exhausted".into()))?;
        request.delivery.report(DeliveryStatus::Accepted);
        Ok(Box::pin(stream::iter(turn)))
    }
}

fn invalid(message: &'static str) -> ProviderError {
    ProviderError::Invalid(message.into())
}

fn wire_str<'a>(value: &'a Value, field: &str) -> Result<&'a str, ProviderError> {
    value[field]
        .as_str()
        .ok_or_else(|| invalid("Invalid provider event field"))
}

fn wire_index(value: &Value, field: &str) -> Result<u64, ProviderError> {
    value[field]
        .as_u64()
        .ok_or_else(|| invalid("Invalid provider event index"))
}

fn emit_items(
    output: &mut VecDeque<Chunk>,
    finish: Finish,
    usage: Option<Usage>,
    calls: Vec<ToolCall>,
    replay: Replay,
) -> Result<(), ProviderError> {
    if !matches!(finish, Finish::Length | Finish::Filtered) {
        let mut ids = std::collections::HashSet::new();
        if calls.len() > 128
            || calls
                .iter()
                .any(|call| call.id.is_empty() || call.name.is_empty() || !ids.insert(&call.id))
        {
            return Err(invalid("Invalid tool call batch"));
        }
        let call_bytes = calls.iter().fold(0usize, |total, call| {
            total
                .saturating_add(call.id.len())
                .saturating_add(call.name.len())
                .saturating_add(call.arguments.len())
        });
        if call_bytes > http::MAX_EVENT_BYTES {
            return Err(invalid("Tool call batch exceeds 1 MiB"));
        }
        output.extend(calls.into_iter().map(Chunk::ToolCall));
        output.push_back(Chunk::Replay(replay));
    }
    output.push_back(Chunk::End { finish, usage });
    Ok(())
}

#[cfg(test)]
mod request_budget_tests {
    use super::*;

    #[test]
    fn delegation_and_child_compaction_hold_distinct_attempts_against_other_works() {
        let run = RunRequestBudget::new(std::num::NonZeroU32::MIN.saturating_add(3));
        let work = Arc::new(AtomicU32::new(3));
        let delivery = || {
            DeliveryProgress::with_attempts(Some(work.clone()), Some(run.clone()), Arc::default())
        };
        let parent = delivery();
        assert_eq!(parent.reserve_main_attempt(), Ok(()));
        assert_eq!(parent.reserve_main_attempt(), Ok(()));
        let mut child = delivery();
        child.preserve_parent_attempt = true;
        let summary = child.summary(Arc::new(AtomicU32::new(1)));
        assert_eq!(summary.charge_attempt(), Ok(()));
        let concurrent = DeliveryProgress::with_attempts(None, Some(run.clone()), Arc::default());
        assert_eq!(concurrent.charge_attempt(), Ok(()));
        assert_eq!(
            concurrent.charge_attempt(),
            Err(ProviderError::RunRequestLimit)
        );
        assert_eq!(run.remaining(), 2);
        assert!(run.idle_checkpoint().is_none());
        assert_eq!(child.fresh().charge_attempt(), Ok(()));
        assert_eq!(parent.fresh().charge_attempt(), Ok(()));
        assert_eq!(work.load(Ordering::Relaxed), 0);
        assert_eq!(run.remaining(), 0);
        assert!(run.idle_checkpoint().is_some());
    }

    #[test]
    fn delegation_keeps_one_work_attempt_across_retries_even_without_a_run_limit() {
        let work = Arc::new(AtomicU32::new(2));
        let parent = DeliveryProgress::with_attempts(Some(work), None, Arc::default());
        let mut child = parent.fresh();
        child.preserve_parent_attempt = true;
        let allowance = Arc::new(AtomicU32::new(1));
        assert_eq!(
            child.summary(allowance.clone()).charge_attempt(),
            Err(ProviderError::RequestLimit)
        );
        assert_eq!(allowance.load(Ordering::Relaxed), 1);
        assert_eq!(child.charge_attempt(), Ok(()));
        assert_eq!(child.charge_attempt(), Err(ProviderError::RequestLimit));
        assert_eq!(child.fresh().remaining_attempts(), 0);
        assert_eq!(child.wire_attempts(), 1);
        assert_eq!(parent.charge_attempt(), Ok(()));
        assert_eq!(parent.remaining_attempts(), 0);
        assert_eq!(
            parent.reserve_main_attempt(),
            Err(ProviderError::RequestLimit)
        );
    }

    #[test]
    fn h14_summary_reserves_a_main_request_against_concurrent_works() {
        let run = RunRequestBudget::new(std::num::NonZeroU32::MIN.saturating_add(2));
        let delivery = DeliveryProgress::with_attempts(None, Some(run.clone()), Arc::default());
        let summary = delivery.summary(Arc::new(AtomicU32::new(2)));
        assert_eq!(summary.charge_attempt(), Ok(()));
        assert_eq!(summary.charge_attempt(), Err(ProviderError::RequestLimit));
        let concurrent = DeliveryProgress::with_attempts(None, Some(run.clone()), Arc::default());
        assert_eq!(concurrent.charge_attempt(), Ok(()));
        assert_eq!(
            concurrent.charge_attempt(),
            Err(ProviderError::RunRequestLimit)
        );
        assert_eq!(run.remaining(), 1);
        assert!(run.idle_checkpoint().is_none());
        assert_eq!(delivery.fresh().charge_attempt(), Ok(()));
        assert_eq!(run.remaining(), 0);
    }

    #[test]
    fn h14_abandoned_main_request_releases_its_reservation() {
        let run = RunRequestBudget::new(std::num::NonZeroU32::MIN.saturating_add(1));
        let delivery = DeliveryProgress::with_attempts(None, Some(run.clone()), Arc::default());
        let summary = delivery.summary(Arc::new(AtomicU32::new(1)));
        assert_eq!(summary.charge_attempt(), Ok(()));
        let concurrent = DeliveryProgress::with_attempts(None, Some(run.clone()), Arc::default());
        assert_eq!(
            concurrent.charge_attempt(),
            Err(ProviderError::RunRequestLimit)
        );
        drop(summary);
        drop(delivery);
        assert_eq!(concurrent.charge_attempt(), Ok(()));
        assert_eq!(run.remaining(), 0);
    }

    #[test]
    fn simultaneous_works_share_the_run_limit_without_spending_rejected_attempts() {
        let run = RunRequestBudget::new(std::num::NonZeroU32::MIN.saturating_add(2));
        let depleted_work = DeliveryProgress::with_attempts(
            Some(Arc::new(AtomicU32::new(0))),
            Some(run.clone()),
            Arc::default(),
        );
        assert_eq!(
            depleted_work.charge_attempt(),
            Err(ProviderError::RequestLimit)
        );

        let barrier = std::sync::Barrier::new(8);
        let accepted = AtomicU32::new(0);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let work = Arc::new(AtomicU32::new(1));
                    let delivery = DeliveryProgress::with_attempts(
                        Some(work.clone()),
                        Some(run.clone()),
                        Arc::default(),
                    );
                    barrier.wait();
                    match delivery.charge_attempt() {
                        Ok(()) => {
                            accepted.fetch_add(1, Ordering::Relaxed);
                            assert_eq!(work.load(Ordering::Relaxed), 0);
                        }
                        Err(error) => {
                            assert_eq!(error, ProviderError::RunRequestLimit);
                            assert_eq!(work.load(Ordering::Relaxed), 1);
                        }
                    }
                });
            }
        });
        assert_eq!(accepted.load(Ordering::Relaxed), 3);
    }
}
