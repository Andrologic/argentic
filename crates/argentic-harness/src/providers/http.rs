use std::{
    collections::{hash_map::RandomState, VecDeque},
    hash::BuildHasher,
    io::ErrorKind,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, OnceLock,
    },
    time::{Duration, SystemTime},
};

use futures::{stream, StreamExt};
use reqwest::{
    header::{HeaderMap, HeaderName, HeaderValue, RETRY_AFTER},
    Client, Response, Url,
};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::{
    Chunk, DeliveryProgress, DeliveryStatus, Message, ModelName, ProviderError, ProviderStream,
    Request, ToolChoice, TurnLimits, LM_STUDIO_ENGINE_INTERRUPTION,
};

pub(super) const MAX_EVENT_BYTES: usize = 1024 * 1024;
const TRUNCATED_EVENT: &str = "Response ended in the middle of an SSE event";
const MAX_RETRIES: u32 = 6;
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);
const DEFAULT_STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

pub(super) fn secret(value: &str) -> Result<HeaderValue, ProviderError> {
    let mut value = HeaderValue::from_str(value)
        .map_err(|_| ProviderError::Invalid("Invalid provider credential".into()))?;
    value.set_sensitive(true);
    Ok(value)
}

pub(super) fn bearer(api_key: Option<&str>) -> Result<Option<HeaderValue>, ProviderError> {
    api_key
        .map(|key| secret(&format!("Bearer {key}")))
        .transpose()
}

/// Check the destination before loading or attaching a provider credential.
pub fn validate_credential_endpoint(endpoint: &Url) -> Result<(), ProviderError> {
    let host = endpoint.host_str().unwrap_or_default();
    let loopback = host == "localhost"
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if endpoint.scheme() == "https" || (endpoint.scheme() == "http" && loopback) {
        Ok(())
    } else {
        Err(ProviderError::Invalid(
            "Provider credentials require HTTPS or a loopback HTTP endpoint".into(),
        ))
    }
}

/// Connection pool for providers driven by the same Tokio runtime.
///
/// Create a separate pool for each runtime driving provider requests.
#[derive(Clone)]
pub struct HttpClient {
    pools: Arc<ClientPools>,
    retry_observer: Option<Arc<dyn Fn() + Send + Sync>>,
    attempt_gate: Option<Arc<dyn super::HttpAttemptGate>>,
}

#[derive(Default)]
struct ClientPools {
    standard: OnceLock<Result<Client, ProviderError>>,
    counted: OnceLock<Result<Client, ProviderError>>,
    authenticated_loopback: OnceLock<Result<Client, ProviderError>>,
}

impl HttpClient {
    pub fn new() -> Result<Self, ProviderError> {
        Self::with_initial_pool(false)
    }

    /// Initialize the counted pool for a run that always has a request budget.
    pub fn for_counted_run() -> Result<Self, ProviderError> {
        Self::with_initial_pool(true)
    }

    fn with_initial_pool(counted: bool) -> Result<Self, ProviderError> {
        let client = Self {
            pools: Arc::default(),
            retry_observer: None,
            attempt_gate: None,
        };
        client.client(counted, false)?;
        Ok(client)
    }

    /// Observe the start of transport backoff on this handle and its future
    /// clones. Existing handles still share the connection pools only. The
    /// callback must return promptly and receives no request or response data.
    /// Compatibility fallbacks for unsupported parameters do not trigger it.
    pub fn with_retry_observer(mut self, observer: impl Fn() + Send + Sync + 'static) -> Self {
        self.retry_observer = Some(Arc::new(observer));
        self
    }

    /// Check the work's operator before every wire attempt, including HTTP
    /// retries and parameter fallbacks. A steer can supply the initial guard.
    pub fn with_attempt_gate(mut self, gate: Arc<dyn super::HttpAttemptGate>) -> Self {
        self.attempt_gate = Some(gate);
        self
    }

    async fn retry_wait(
        &self,
        budget: &mut TurnBudget,
        delivery: &DeliveryProgress,
        cancel: &CancellationToken,
        delay: Duration,
    ) -> Result<(), ProviderError> {
        budget.check(cancel)?;
        if let Some(observer) = &self.retry_observer {
            observer();
        }
        let resume_at = tokio::time::Instant::now() + delay;
        if let Some(gate) = &self.attempt_gate {
            // Retry-After is a wall-clock minimum. Time spent held can
            // satisfy it, without spending the active turn allowance.
            loop {
                let held = budget
                    .wait(cancel, async {
                        tokio::select! {
                            _ = gate.hold_requested() => true,
                            _ = tokio::time::sleep_until(resume_at) => false,
                        }
                    })
                    .await?;
                if !held {
                    return Ok(());
                }
                delivery
                    .park_transport(gate.as_ref(), &mut budget.deadline, cancel)
                    .await?;
            }
        }
        budget
            .wait(cancel, tokio::time::sleep_until(resume_at))
            .await
    }

    fn build(counted: bool, direct_loopback: bool) -> Result<Client, ProviderError> {
        let builder = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(8);
        // An environment proxy or DNS override must never receive local HTTP credentials.
        let builder = if direct_loopback {
            builder.no_proxy().resolve_to_addrs(
                "localhost",
                &[
                    SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                    SocketAddr::from((Ipv6Addr::LOCALHOST, 0)),
                ],
            )
        } else {
            builder
        };
        // A capped request can only retry through the loop that charges it.
        let builder = if counted {
            builder.retry(reqwest::retry::never())
        } else {
            builder
        };
        builder.build().map_err(transport)
    }

    fn client(&self, counted: bool, direct_loopback: bool) -> Result<&Client, ProviderError> {
        let pool = if direct_loopback {
            &self.pools.authenticated_loopback
        } else if counted {
            &self.pools.counted
        } else {
            &self.pools.standard
        };
        pool.get_or_init(|| Self::build(counted || direct_loopback, direct_loopback))
            .as_ref()
            .map_err(Clone::clone)
    }
}

pub(super) struct HttpStream {
    client: HttpClient,
    endpoint: Url,
    authenticated_loopback: bool,
    headers: HeaderMap,
    effort_rejected: Option<AtomicBool>,
    pub(super) idle_timeout: Duration,
}

impl HttpStream {
    pub(super) fn new(
        endpoint: Url,
        credential: Option<HeaderValue>,
        header: HeaderName,
        client: HttpClient,
    ) -> Result<Self, ProviderError> {
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(ProviderError::Invalid("Invalid provider endpoint".into()));
        }
        let mut headers = HeaderMap::new();
        let authenticated_loopback = credential.is_some() && endpoint.scheme() == "http";
        if let Some(value) = credential {
            validate_credential_endpoint(&endpoint)?;
            headers.insert(header, value);
        }
        Ok(Self {
            client,
            endpoint,
            authenticated_loopback,
            headers,
            effort_rejected: None,
            idle_timeout: DEFAULT_STREAM_IDLE_TIMEOUT,
        })
    }

    pub(super) fn bearer_token(&self) -> Option<&str> {
        self.headers
            .get(reqwest::header::AUTHORIZATION)?
            .to_str()
            .ok()?
            .strip_prefix("Bearer ")
    }

    pub(super) fn header(&mut self, name: &'static str, value: &'static str) {
        self.headers.insert(name, HeaderValue::from_static(value));
    }

    pub(super) fn enable_attempt_effort_fallback(&mut self) {
        self.effort_rejected = Some(AtomicBool::new(false));
    }

    pub(super) fn attempt_effort_rejected(&self) -> bool {
        self.effort_rejected
            .as_ref()
            .is_some_and(|rejected| rejected.load(Ordering::Relaxed))
    }

    fn drop_effort(&self, body: &mut Value, field: &str) -> bool {
        if body
            .as_object_mut()
            .and_then(|fields| fields.remove(field))
            .is_none()
        {
            return false;
        }
        if let Some(rejected) = &self.effort_rejected {
            rejected.store(true, Ordering::Relaxed);
        }
        true
    }

    pub(super) async fn open<E: Events>(
        &self,
        mut body: Value,
        cancel: CancellationToken,
        request: Request<'_>,
        effort_field: &str,
    ) -> Result<ProviderStream, ProviderError> {
        let delivery = request.delivery.clone();
        let mut budget = TurnBudget::new(request.limits, self.idle_timeout);
        if let Some(fields) = body.as_object_mut() {
            if request
                .tool_choice_rejected
                .is_some_and(|level| level.load(Ordering::Relaxed) >= 2)
                && (fields.remove("tool_choice").is_some()
                    || matches!(request.tool_choice, ToolChoice::Named(_)))
            {
                delivery.record_tool_choice_fallback(2);
            }
            if self.attempt_effort_rejected() && request.reasoning_effort.is_some() {
                fields.remove(effort_field);
                delivery.record_effort_fallback();
            }
        }
        let mut retries = delivery.retry_offset;
        let mut full_tools = None;
        // An earlier request in this session saw the named choice refused.
        if request
            .tool_choice_rejected
            .is_some_and(|level| level.load(Ordering::Relaxed) == 1)
        {
            if let Some(level) = downgrade_tool_choice(&mut body, &mut full_tools) {
                delivery.record_tool_choice_fallback(level);
            }
        }
        let client = self
            .client
            .client(delivery.limits_attempts(), self.authenticated_loopback)?;
        // Only a rebuilt body carries a previous send from this HTTP
        // exchange. A caller's initial status is not a wire attempt.
        let mut uncertain_attempt =
            delivery.retry_offset != 0 && delivery.status() == DeliveryStatus::Uncertain;
        let mut first_admitted = delivery.renew_steer.is_some();
        loop {
            let wire = client
                .post(self.endpoint.clone())
                .headers(self.headers.clone())
                .json(&body)
                .build()
                .map_err(transport)?;
            let first = std::mem::take(&mut first_admitted);
            let mut admission = if first {
                None
            } else if let Some(gate) = &self.client.attempt_gate {
                loop {
                    if let Some(guard) = budget.wait(&cancel, gate.admit()).await?? {
                        break Some(guard);
                    }
                    delivery
                        .park_transport(gate.as_ref(), &mut budget.deadline, &cancel)
                        .await?;
                }
            } else {
                None
            };
            // A sender can withdraw or time out during backoff as well as a
            // hold. Its offer has its own admission under the same run lock.
            if let Some(renew) = delivery
                .renew_steer
                .as_ref()
                .filter(|_| !first && delivery.status() != DeliveryStatus::Accepted)
            {
                drop(admission);
                admission = budget
                    .wait(&cancel, async {
                        let (permit, receive) = tokio::sync::oneshot::channel();
                        renew
                            .send(super::SteerRetry { retries, permit })
                            .await
                            .map_err(|_| ProviderError::Cancelled)?;
                        receive.await.map_err(|_| ProviderError::Cancelled)
                    })
                    .await??;
            }
            budget.check(&cancel)?;
            delivery.charge_attempt()?;
            delivery.report(DeliveryStatus::Uncertain);
            let send = async {
                let request = tokio::time::timeout(self.idle_timeout, client.execute(wire));
                tokio::pin!(request);
                let first = futures::poll!(&mut request);
                drop(admission);
                match first {
                    std::task::Poll::Ready(result) => result,
                    std::task::Poll::Pending => request.await,
                }
            };
            let response = budget
                .wait(&cancel, send)
                .await?
                .map_err(|_| {
                    uncertain_attempt = true;
                    (
                        true,
                        ProviderError::Transport(
                            "No response headers before the idle timeout".into(),
                        ),
                    )
                })
                .and_then(|response| {
                    response.map_err(|error| {
                        if error.is_connect() {
                            if !uncertain_attempt {
                                delivery.report(DeliveryStatus::NotDelivered);
                            }
                        } else {
                            uncertain_attempt = true;
                        }
                        let retryable = error.is_connect() || is_connection_loss(&error);
                        (retryable, transport(error))
                    })
                });
            let mut response = match response {
                Ok(response) => response,
                Err((retryable, error)) => {
                    if retryable {
                        if let Some(delay) = backoff(retries, None) {
                            self.client
                                .retry_wait(&mut budget, &delivery, &cancel, delay)
                                .await?;
                            retries += 1;
                            continue;
                        }
                    }
                    return Err(error);
                }
            };
            let status = response.status();
            let retry_after = response.headers().get(RETRY_AFTER).and_then(retry_delay);
            let retry_after_fits = || {
                retry_after
                    .is_none_or(|delay| delay <= MAX_RETRY_AFTER && delay < budget.remaining())
            };
            let retry_backoff = || {
                backoff(retries, retry_after)
                    .filter(|&delay| retry_after.is_none() || delay < budget.remaining())
            };
            if status.is_success() {
                delivery.report(DeliveryStatus::Accepted);
                let mut output = Box::pin(decode::<E>(
                    response,
                    cancel.clone(),
                    budget.clone(),
                    request.model.clone(),
                    E::for_turn(request.messages, request.max_output_tokens),
                ));
                let first = output.next().await;
                if let Some(Err(error)) = &first {
                    if matches!(
                        error,
                        DecodeError::Remote {
                            rejects_effort: true,
                            ..
                        }
                    ) && self.drop_effort(&mut body, effort_field)
                    {
                        delivery.record_effort_fallback();
                        continue;
                    }
                    if let Some(delay) =
                        retry_backoff().filter(|_| error.retry_before_first_chunk())
                    {
                        drop(output);
                        self.client
                            .retry_wait(&mut budget, &delivery, &cancel, delay)
                            .await?;
                        retries += 1;
                        continue;
                    }
                }
                let status = status.as_u16();
                return Ok(Box::pin(
                    stream::iter(
                        first.map(|result| result.map_err(|error| error.public(status, false))),
                    )
                    .chain(
                        output
                            .map(move |result| result.map_err(|error| error.public(status, true))),
                    ),
                ));
            }

            if !uncertain_attempt {
                delivery.report(DeliveryStatus::NotDelivered);
            }
            if matches!(status.as_u16(), 400 | 413 | 422)
                || (status.as_u16() == 500 && retry_after_fits())
            {
                let message = if status.as_u16() == 500 {
                    // Some local servers use 500 for overflow. Don't let a
                    // stalled error body prevent a retry for an ordinary 500.
                    match tokio::time::timeout(
                        Duration::from_millis(250),
                        error_body(&mut response, &cancel, &budget),
                    )
                    .await
                    {
                        Ok(Ok(message)) => message,
                        Ok(Err(ProviderError::Interrupted { .. })) | Err(_) => String::new(),
                        Ok(Err(error)) => return Err(error),
                    }
                } else {
                    error_body(&mut response, &cancel, &budget)
                        .await
                        .map_err(|error| DecodeError::from(error).public(status.as_u16(), false))?
                };
                let client_rejection = matches!(status.as_u16(), 400 | 422);
                match classify_rejection(&message, client_rejection) {
                    Some(Rejection::Context(Some((window, input)))) => {
                        return Err(ProviderError::ContextBudgetExceeded {
                            window,
                            input,
                            requested: request.max_output_tokens,
                        });
                    }
                    Some(Rejection::Context(None)) => {
                        return Err(ProviderError::ContextWindowExceeded)
                    }
                    Some(Rejection::Output(limit)) => {
                        return Err(ProviderError::OutputLimitExceeded {
                            requested: request.max_output_tokens,
                            limit,
                        });
                    }
                    Some(Rejection::ToolChoice) => {
                        if let Some(level) = downgrade_tool_choice(&mut body, &mut full_tools) {
                            if let Some(shared) = request.tool_choice_rejected {
                                shared.fetch_max(level, Ordering::Relaxed);
                            }
                            delivery.record_tool_choice_fallback(level);
                            delivery.refund_work_attempt();
                            continue;
                        }
                    }
                    Some(Rejection::Effort) if self.drop_effort(&mut body, effort_field) => {
                        delivery.record_effort_fallback();
                        continue;
                    }
                    _ => {}
                }
            }
            if let Some(delay) =
                retry_backoff().filter(|_| status.as_u16() == 429 || status.is_server_error())
            {
                drop(response);
                self.client
                    .retry_wait(&mut budget, &delivery, &cancel, delay)
                    .await?;
                retries += 1;
                continue;
            }
            return Err(ProviderError::Http {
                status: status.as_u16(),
                message: match retry_after {
                    Some(delay) => format!("Provider refused the request (Retry-After: {delay:?})"),
                    None => "Provider refused the request".into(),
                },
            });
        }
    }
}

fn backoff(retries: u32, retry_after: Option<Duration>) -> Option<Duration> {
    if retries >= MAX_RETRIES || retry_after.is_some_and(|delay| delay > MAX_RETRY_AFTER) {
        return None;
    }
    let base_ms = 500 * (1 << retries);
    let jitter_ms = RandomState::new().hash_one(retries) % (base_ms / 2);
    let delay = Duration::from_millis(base_ms + jitter_ms);
    Some(retry_after.map_or(delay, |retry_after| delay.max(retry_after)))
}

pub(super) trait Events: Default + Send + 'static {
    fn for_turn(_messages: &[Message], _max_output_tokens: u32) -> Self {
        Self::default()
    }

    fn frame(&mut self, data: &str, output: &mut VecDeque<Chunk>) -> Result<bool, DecodeError>;

    fn can_finish_at_eof(&self) -> bool {
        false
    }

    fn end(
        &mut self,
        output: &mut VecDeque<Chunk>,
        terminal: bool,
        model: &ModelName,
    ) -> Result<(), ProviderError>;
}

#[derive(Clone)]
struct TurnBudget {
    deadline: tokio::time::Instant,
    bytes_left: Arc<AtomicUsize>,
    idle_timeout: Duration,
}

impl TurnBudget {
    fn new(limits: TurnLimits, idle_timeout: Duration) -> Self {
        Self {
            deadline: tokio::time::Instant::now() + limits.timeout,
            bytes_left: Arc::new(AtomicUsize::new(limits.response_bytes)),
            idle_timeout,
        }
    }

    fn check(&self, cancel: &CancellationToken) -> Result<(), ProviderError> {
        if cancel.is_cancelled() {
            return Err(ProviderError::Cancelled);
        }
        if tokio::time::Instant::now() >= self.deadline {
            return Err(ProviderError::TurnTimeout);
        }
        Ok(())
    }

    async fn wait<T>(
        &self,
        cancel: &CancellationToken,
        future: impl std::future::Future<Output = T>,
    ) -> Result<T, ProviderError> {
        self.check(cancel)?;
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(ProviderError::Cancelled),
            _ = tokio::time::sleep_until(self.deadline) => Err(ProviderError::TurnTimeout),
            value = future => Ok(value),
        }
    }

    async fn chunk(
        &self,
        cancel: &CancellationToken,
        response: &mut Response,
    ) -> Result<Option<impl AsRef<[u8]>>, ProviderError> {
        let chunk = self
            .wait(
                cancel,
                tokio::time::timeout(self.idle_timeout, response.chunk()),
            )
            .await?
            .map_err(|_| ProviderError::interrupted("No response bytes before the idle timeout"))?
            .map_err(|_| {
                ProviderError::interrupted("Connection lost while reading the response")
            })?;
        if let Some(bytes) = &chunk {
            self.bytes_left
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(bytes.len())
                })
                .map_err(|_| ProviderError::ResponseTooLarge)?;
        }
        Ok(chunk)
    }

    fn remaining(&self) -> Duration {
        self.deadline
            .saturating_duration_since(tokio::time::Instant::now())
    }
}

fn is_connection_loss(error: &reqwest::Error) -> bool {
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        if cause.downcast_ref::<std::io::Error>().is_some_and(|io| {
            matches!(
                io.kind(),
                ErrorKind::ConnectionAborted
                    | ErrorKind::ConnectionReset
                    | ErrorKind::BrokenPipe
                    | ErrorKind::UnexpectedEof
            )
        }) {
            return true;
        }
        source = cause.source();
    }
    false
}

fn transport(error: reqwest::Error) -> ProviderError {
    ProviderError::Transport(
        if error.is_timeout() {
            "Network request timed out"
        } else if error.is_connect() {
            "Could not connect to provider"
        } else {
            "Network request failed"
        }
        .into(),
    )
}

fn retry_delay(value: &HeaderValue) -> Option<Duration> {
    let value = value.to_str().ok()?;
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    Some(
        httpdate::parse_http_date(value)
            .ok()?
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
    )
}

async fn error_body(
    response: &mut Response,
    cancel: &CancellationToken,
    budget: &TurnBudget,
) -> Result<String, ProviderError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = budget.chunk(cancel, response).await? {
        let chunk = chunk.as_ref();
        let take = chunk.len().min(8192 - bytes.len());
        bytes.extend_from_slice(&chunk[..take]);
        if bytes.len() == 8192 {
            break;
        }
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

#[derive(Debug, PartialEq, Eq)]
enum Rejection {
    Context(Option<(u32, Option<u32>)>),
    Output(Option<u32>),
    ToolChoice,
    Effort,
}

fn classify_rejection(body: &str, client_rejection: bool) -> Option<Rejection> {
    let parsed = serde_json::from_str::<Value>(body).unwrap_or_else(|_| Value::String(body.into()));
    let error = parsed.get("error").unwrap_or(&parsed);
    if has_context_code(error) || has_context_code(&parsed) {
        return Some(Rejection::Context(reported_context(body)));
    }
    let parameter = error["param"].as_str().or_else(|| parsed["param"].as_str());
    if client_rejection {
        if has_output_code(error) {
            return Some(Rejection::Output(output_rejection(error, body).flatten()));
        }
        match parameter {
            Some("tool_choice") => return Some(Rejection::ToolChoice),
            Some(parameter) if is_effort_parameter(parameter) => {
                return is_effort_rejection(error).then_some(Rejection::Effort);
            }
            _ => {}
        }
    }

    if let Some(budget) = reported_context(body) {
        return Some(Rejection::Context(Some(budget)));
    }
    if is_context_error(error) || is_context_error(&parsed) {
        return Some(Rejection::Context(None));
    }
    if client_rejection {
        match parameter {
            Some("max_tokens" | "max_completion_tokens" | "max_output_tokens") => {
                return output_rejection(error, body).map(Rejection::Output);
            }
            None => {
                if let Some(limit) = rejected_output_limit(body) {
                    return Some(Rejection::Output(limit));
                }
                if rejects_tool_choice(body) {
                    return Some(Rejection::ToolChoice);
                }
            }
            _ => {}
        }
        if is_effort_rejection(error) {
            return Some(Rejection::Effort);
        }
    }
    None
}

fn has_code(error: &Value, codes: &[&str]) -> bool {
    ["type", "code", "error_type"]
        .iter()
        .filter_map(|field| error[field].as_str())
        .any(|code| codes.contains(&code))
}

fn has_context_code(error: &Value) -> bool {
    error["code"].as_u64() == Some(3059)
        || has_code(
            error,
            &[
                "context_length_exceeded",
                "context_window_exceeded",
                "model_context_window_exceeded",
                "exceed_context_size_error",
                "max_context_length_exceeded",
                "invalid_request_prompt_too_long",
            ],
        )
}

fn has_output_code(error: &Value) -> bool {
    has_code(
        error,
        &["output_token_limit_exceeded", "max_tokens_exceeded"],
    )
}

fn output_rejection(error: &Value, body: &str) -> Option<Option<u32>> {
    if has_output_code(error)
        || has_code(error, &["less_than", "less_than_equal", "value_too_large"])
    {
        let limit = error["limit"]
            .as_u64()
            .or_else(|| error["ctx"]["le"].as_u64())
            .or_else(|| error["ctx"]["lt"].as_u64()?.checked_sub(1))
            .and_then(|limit| u32::try_from(limit).ok());
        return Some(limit.or_else(|| rejected_output_limit(body).flatten()));
    }
    rejected_output_limit(body)
}

fn is_context_error(error: &Value) -> bool {
    has_context_code(error)
        || (error
            .as_str()
            .or_else(|| error["message"].as_str())
            .or_else(|| error["detail"].as_str())
            .is_some_and(is_context_message))
        || error["metadata"]["raw"]
            .as_str()
            .is_some_and(is_context_message)
}

fn is_context_message(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    if [
        "rate limit",
        "too many requests",
        "max_tokens must be less than",
    ]
    .iter()
    .any(|phrase| message.contains(phrase))
        || ((message.contains("max_tokens") || message.contains("max_completion_tokens"))
            && message.contains("is too large:"))
        || (message.contains("tokens in the completion")
            && !["prompt", "messages", "input tokens"]
                .iter()
                .any(|phrase| message.contains(phrase)))
    {
        return false;
    }
    [
        "prompt is too long",
        "prompt too long",
        "exceeds the available context size",
        "context size has been exceeded",
        "cannot truncate prompt with n_keep",
        "exceeds maximum context length",
        "exceeds the maximum context length",
        "exceeds the context window",
        "context window exceeded",
        "maximum context length is",
        "exceeds the model's maximum context length",
        "exceeds this model's maximum context length",
        "too large for the model's configured input limit",
        "reduce the length of the messages",
    ]
    .iter()
    .any(|phrase| message.contains(phrase))
        || (message.contains("input token count") && message.contains("exceeds the maximum"))
        || (message.contains("input length") && message.contains("exceeds maximum input length"))
        || (message.contains("prompt")
            && message.contains("tokens")
            && message.contains("but the configured context size"))
        || (message.contains("prompt")
            && message.contains('>')
            && message.contains("maximum context length"))
}

// Keep the remote error text at the HTTP boundary. The loop only needs the
// window and the prompt size to tell output pressure from input overflow.
fn reported_context(body: &str) -> Option<(u32, Option<u32>)> {
    use std::sync::LazyLock;

    static PATTERNS: LazyLock<Vec<regex::Regex>> = LazyLock::new(|| {
        [
            // vLLM (new and old), plus the SGLang total-token diagnostic.
            r"(?i)maximum context length is [0-9]+ tokens and your request has [0-9]+ input tokens \([0-9]+ > (?P<window>[0-9]+) - (?P<input>[0-9]+)\)",
            r"(?i)maximum context length (?:is|of) (?P<window>[0-9]+) tokens[^\r\n]*?(?:\(|tokens: )(?P<input>[0-9]+)(?: in the messages| tokens from the input messages| of text input)\b",
            // Anthropic's combined limit and its prompt-only rejection.
            r"(?i)input length and `?max_tokens`? exceed context limit: (?P<input>[0-9]+) \+ [0-9]+ > (?P<window>[0-9]+)",
            r"(?i)prompt is too long: (?P<input>[0-9]+) tokens > (?P<window>[0-9]+) maximum",
            // llama.cpp can also report its limit in an unstructured error.
            r"(?i)cannot truncate prompt with n_keep \((?P<input>[0-9]+)\) >= n_ctx \((?P<window>[0-9]+)\)",
            r"(?i)maximum context length is (?P<window>[0-9]+) tokens\. However, you requested",
        ]
        .into_iter()
        .filter_map(|pattern| regex::Regex::new(pattern).ok())
        .collect()
    });

    let json = serde_json::from_str::<Value>(body).ok();
    let error = json
        .as_ref()
        .map(|value| value.get("error").unwrap_or(value));
    if let Some(error) = error.filter(|error| has_context_code(error)) {
        let number = |name: &str| u32::try_from(error[name].as_u64()?).ok();
        if let Some(window) = number("n_ctx").filter(|&window| window > 0) {
            return Some((window, number("n_prompt_tokens")));
        }
    }
    let message = error
        .and_then(|error| {
            error["message"]
                .as_str()
                .or_else(|| error["detail"].as_str())
                .or_else(|| error.as_str())
        })
        .unwrap_or(body);
    let parse = |message: &str| {
        PATTERNS.iter().find_map(|pattern| {
            let fields = pattern.captures(message)?;
            let window = fields["window"].parse::<u32>().ok().filter(|&n| n > 0)?;
            let input = match fields.name("input") {
                Some(field) => Some(field.as_str().parse::<u32>().ok()?),
                None => None,
            };
            Some((window, input))
        })
    };
    parse(message).or_else(|| {
        error
            .and_then(|error| error["metadata"]["raw"].as_str())
            .and_then(parse)
    })
}

// Only a numeric ceiling crosses into the loop for output-only refusals.
fn rejected_output_limit(body: &str) -> Option<Option<u32>> {
    use std::sync::LazyLock;

    static PARAMETER: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)\b(?:max_(?:completion_|output_)?tokens|max(?:imum)? (?:completion |output )?tokens)\b",
        )
        .ok()
    });
    static LIMIT: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?ix)
            (?:must\s+be\s+(?:at\s+most|less\s+than\s+or\s+equal\s+to|<=)|at\s+most|up\s+to|
               (?:maximum|max)\s+(?:allowed\s+)?(?:value|limit)(?:\s+for\s+`?[a-z_]+`?)?(?:\s+is)?\s*[:=]?|
               between\s+\d+\s+and|range\s+of\s+max_tokens\s+is\s+\[\d+,|
               :\s*\d+\s*>)\s*(\d+(?:,\d{3})*)
            |(?:must\s+be\s+)?less\s+than\s+(\d+(?:,\d{3})*)",
        )
        .ok()
    });

    let json = serde_json::from_str::<Value>(body).ok();
    let message = json
        .as_ref()
        .and_then(|json| {
            let error = json.get("error").unwrap_or(json);
            error["message"].as_str().or_else(|| error.as_str())
        })
        .unwrap_or(body)
        .to_ascii_lowercase();
    let names_parameter = PARAMETER.as_ref()?.is_match(&message);
    let names_completion = message.contains("tokens in the completion");
    if !names_parameter && !names_completion {
        return None;
    }
    let mentions_context = message.contains("context length") || message.contains("context window");
    if mentions_context
        && (["prompt", "messages", "input tokens"]
            .iter()
            .any(|field| message.contains(field))
            || !(names_completion || message.contains("is too large:")))
    {
        return None;
    }
    let number = |value: &str| value.replace(',', "").parse::<u32>().ok();
    if let Some(captures) = LIMIT
        .as_ref()
        .and_then(|pattern| pattern.captures(&message))
    {
        let limit = if let Some(inclusive) = captures.get(1) {
            number(inclusive.as_str())
        } else {
            number(&captures[2]).and_then(|limit| limit.checked_sub(1))
        };
        return Some(limit);
    }
    (names_completion
        || [
            "too large",
            "too high",
            "exceeds",
            "must be less than",
            "upper bound",
        ]
        .iter()
        .any(|reason| message.contains(reason)))
    .then_some(None)
}

fn is_effort_parameter(parameter: &str) -> bool {
    matches!(
        parameter,
        "reasoning_effort" | "reasoning" | "reasoning.effort" | "thinking" | "thinking.type"
    )
}

fn is_effort_rejection(error: &Value) -> bool {
    (error["param"].as_str().is_some_and(is_effort_parameter)
        && has_code(
            error,
            &[
                "unsupported_parameter",
                "unsupported_value",
                "unknown_parameter",
                "invalid_value",
                "invalid_enum_value",
            ],
        ))
        || error
            .as_str()
            .or_else(|| error["message"].as_str())
            .is_some_and(rejects_effort)
}

// Matches Macro's parameter/value fallback, scoped to this request.
fn rejects_effort(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    ["reasoning", "thinking"]
        .iter()
        .any(|name| message.contains(name))
        && [
            "unsupported",
            "not supported",
            "does not support",
            "unknown parameter",
            "unrecognized",
            "invalid value",
            "invalid enum",
            "allowed values",
            "supported values",
            "must be one of",
        ]
        .iter()
        .any(|reason| message.contains(reason))
}

/// Replaces a refused forced tool choice and returns the new fallback level.
/// A named choice becomes `required` (`any` for Messages) over that tool
/// alone; any other forced choice is removed and the full tool list restored.
fn downgrade_tool_choice(body: &mut Value, full_tools: &mut Option<Value>) -> Option<u8> {
    let fields = body.as_object_mut()?;
    let choice = fields.get("tool_choice")?;
    let named = choice["name"]
        .as_str()
        .or_else(|| choice["function"]["name"].as_str())
        .map(str::to_owned);
    if let (Some(name), Some(tools)) = (named, fields.get("tools").and_then(Value::as_array)) {
        let messages_api = choice["type"] == "tool";
        let mut only: Vec<Value> = tools
            .iter()
            .filter(|tool| {
                tool["name"]
                    .as_str()
                    .or_else(|| tool["function"]["name"].as_str())
                    == Some(name.as_str())
            })
            .cloned()
            .collect();
        if let Some(last) = only.last_mut() {
            if let (true, Some(marker)) = (
                messages_api,
                tools.last().and_then(|tool| tool.get("cache_control")),
            ) {
                // Preserve the tools breakpoint when narrowing the tool list.
                last["cache_control"] = marker.clone();
            }
            *full_tools = fields.insert("tools".into(), Value::Array(only));
            fields.insert(
                "tool_choice".into(),
                if messages_api {
                    serde_json::json!({"type": "any", "disable_parallel_tool_use": true})
                } else {
                    serde_json::json!("required")
                },
            );
            return Some(1);
        }
    }
    fields.remove("tool_choice")?;
    if let Some(tools) = full_tools.take() {
        fields.insert("tools".into(), tools);
    }
    Some(2)
}

fn rejects_tool_choice(body: &str) -> bool {
    let parsed = serde_json::from_str::<Value>(body).ok();
    let error = parsed
        .as_ref()
        .map(|value| value.get("error").unwrap_or(value));
    if let Some(param) = error.and_then(|error| error["param"].as_str()) {
        return param == "tool_choice";
    }

    let message = error
        .and_then(|error| error.as_str().or_else(|| error["message"].as_str()))
        .unwrap_or(body)
        .to_ascii_lowercase()
        .replace(['\'', '"', '`'], "")
        .replace("tool choice", "tool_choice");
    let Some((before, after)) = message.trim().split_once("tool_choice") else {
        return false;
    };
    if after.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_') {
        return false;
    }

    // For errors without a parameter, require wording that names the field
    // as the cause. Another field's rejected value can contain "tool_choice".
    matches!(
        before,
        "unsupported "
            | "unsupported parameter "
            | "unknown parameter "
            | "unrecognized parameter "
            | "invalid "
            | "invalid value for "
            | "invalid enum value for "
    ) || before.ends_with(" does not support ")
        || (before.is_empty()
            && ([
                " is not supported",
                " is unsupported",
                " is invalid",
                " must be ",
                " required is not supported",
                " any is not supported",
            ]
            .iter()
            .any(|phrase| after.starts_with(phrase))
                || (after.starts_with(": type ") && after.contains(" not supported"))))
}

// Based on Macro's SSE parser. Buffer bytes until a complete line arrives so
// network chunks can split CRLF and UTF-8 code points.
#[derive(Default)]
struct Sse {
    line: Vec<u8>,
    data: String,
    after_cr: bool,
    first_line_seen: bool,
    has_data: bool,
}

impl Sse {
    fn push(&mut self, bytes: &[u8], events: &mut Vec<String>) -> Result<(), ProviderError> {
        for &byte in bytes {
            if std::mem::take(&mut self.after_cr) && byte == b'\n' {
                continue;
            }
            if matches!(byte, b'\r' | b'\n') {
                self.after_cr = byte == b'\r';
                self.line_end(events)?;
            } else {
                self.line.push(byte);
                if self.line.len() + self.data.len() > MAX_EVENT_BYTES {
                    return Err(ProviderError::Invalid("SSE event exceeds 1 MiB".into()));
                }
            }
        }
        Ok(())
    }

    fn line_end(&mut self, events: &mut Vec<String>) -> Result<(), ProviderError> {
        let line = std::str::from_utf8(&self.line)
            .map_err(|_| ProviderError::Invalid("SSE line is not UTF-8".into()))?;
        let line = if !std::mem::replace(&mut self.first_line_seen, true) {
            line.trim_start_matches('\u{feff}')
        } else {
            line
        };
        if line.is_empty() && std::mem::take(&mut self.has_data) {
            events.push(std::mem::take(&mut self.data));
        } else if let Some(data) = line
            .strip_prefix("data:")
            .or_else(|| (line == "data").then_some(""))
        {
            if std::mem::replace(&mut self.has_data, true) {
                self.data.push('\n');
            }
            self.data.push_str(data.strip_prefix(' ').unwrap_or(data));
        }
        self.line.clear();
        Ok(())
    }

    fn finish(&mut self, events: &mut Vec<String>) -> Result<(), ProviderError> {
        if std::str::from_utf8(&self.line).is_err_and(|error| error.error_len().is_none()) {
            return Err(ProviderError::interrupted(TRUNCATED_EVENT));
        }
        self.line_end(events)?;
        self.line_end(events)
    }
}

#[derive(Debug)]
pub(super) enum DecodeError {
    OutputBudgetExceeded,
    Public(ProviderError),
    InvalidSseJson {
        truncated: bool,
    },
    Remote {
        rejects_effort: bool,
        retryable: bool,
        lm_studio_engine: bool,
    },
}

impl From<ProviderError> for DecodeError {
    fn from(error: ProviderError) -> Self {
        Self::Public(error)
    }
}

impl DecodeError {
    pub(super) fn sse_json(error: serde_json::Error) -> Self {
        Self::InvalidSseJson {
            truncated: error.is_eof(),
        }
    }

    pub(super) fn remote(error: &Value) -> Self {
        if is_context_error(error) {
            return ProviderError::ContextWindowExceeded.into();
        }
        // LM Studio can wrap an engine error in a message, leaving the
        // typed status inside an embedded JSON object.
        let engine_error = error
            .as_str()
            .or_else(|| error["message"].as_str())
            .and_then(|message| {
                message.strip_prefix("Engine protocol predict stream returned an error: ")
            })
            .and_then(|body| serde_json::from_str::<Value>(body).ok());
        let error = engine_error.as_ref().unwrap_or(error);
        let retryable = ["type", "code"].iter().any(|field| {
            matches!(
                error[field].as_str(),
                Some(
                    "overloaded_error"
                        | "rate_limit_error"
                        | "rate_limit_exceeded"
                        | "server_error"
                        | "api_error"
                        | "internal_server_error"
                        | "service_unavailable"
                )
            ) || error[field]
                .as_u64()
                .is_some_and(|code| code == 429 || (500..600).contains(&code))
        });
        Self::Remote {
            rejects_effort: is_effort_rejection(error),
            retryable,
            lm_studio_engine: engine_error.is_some(),
        }
    }

    fn retry_before_first_chunk(&self) -> bool {
        // A wrapped LM Studio failure uses the harness replay even if it is
        // the first frame, so the two retry policies cannot stack.
        matches!(
            self,
            Self::Remote {
                retryable: true,
                lm_studio_engine: false,
                ..
            } | Self::Public(ProviderError::Interrupted {
                retryable: true,
                ..
            })
        )
    }

    fn public(self, status: u16, started: bool) -> ProviderError {
        match self {
            Self::Public(ProviderError::Interrupted { message, .. }) if !started => {
                ProviderError::Transport(message.into())
            }
            Self::Public(error) => error,
            Self::OutputBudgetExceeded => ProviderError::Stream {
                status,
                message: "Reported output tokens exceed the requested cap",
            },
            Self::InvalidSseJson { .. } => ProviderError::Invalid("Invalid SSE JSON".into()),
            Self::Remote {
                retryable: true,
                lm_studio_engine: true,
                ..
            } => ProviderError::interrupted(LM_STUDIO_ENGINE_INTERRUPTION),
            Self::Remote {
                retryable: true, ..
            } if started => ProviderError::interrupted("Provider reported a transient error"),
            Self::Remote { .. } => ProviderError::Stream {
                status,
                message: "Provider reported an error in the response stream",
            },
        }
    }
}

#[derive(Default)]
struct Decoder<E> {
    sse: Sse,
    assembled: E,
    output: VecDeque<Chunk>,
    ended: bool,
    error: Option<DecodeError>,
}

impl<E: Events> Decoder<E> {
    fn receive(&mut self, bytes: Option<&[u8]>, model: &ModelName) {
        let mut frames = Vec::new();
        let framing = match bytes {
            Some(bytes) => self.sse.push(bytes, &mut frames),
            None => self.sse.finish(&mut frames),
        };
        for frame in frames {
            match self.assembled.frame(&frame, &mut self.output) {
                Ok(true) => {
                    self.ended = true;
                    break;
                }
                Ok(false) => {}
                Err(DecodeError::InvalidSseJson { truncated: true }) if bytes.is_none() => {
                    if !self.assembled.can_finish_at_eof() {
                        self.error = Some(ProviderError::interrupted(TRUNCATED_EVENT).into());
                        return;
                    }
                }
                Err(error) => {
                    // Earlier output still precedes this error if the server
                    // batched both frames in a single network chunk.
                    self.error = Some(error);
                    return;
                }
            }
        }
        if let Err(error) = framing {
            let completed = self.ended
                || (bytes.is_none()
                    && self.assembled.can_finish_at_eof()
                    && matches!(error, ProviderError::Interrupted { .. }));
            if !completed {
                self.error = Some(error.into());
                return;
            }
        }
        if bytes.is_none() || self.ended {
            self.error = self
                .assembled
                .end(&mut self.output, self.ended, model)
                .err()
                .map(Into::into);
            self.ended = true;
        }
    }
}

fn decode<E: Events>(
    response: Response,
    cancel: CancellationToken,
    budget: TurnBudget,
    model: ModelName,
    assembled: E,
) -> impl futures::Stream<Item = Result<Chunk, DecodeError>> + Send {
    stream::try_unfold(
        (
            response,
            cancel,
            budget,
            model,
            Decoder {
                assembled,
                ..Decoder::default()
            },
        ),
        |(mut response, cancel, budget, model, mut state)| async move {
            loop {
                budget.check(&cancel)?;
                if let Some(chunk) = state.output.pop_front() {
                    return Ok(Some((chunk, (response, cancel, budget, model, state))));
                }
                if let Some(error) = state.error.take() {
                    return Err(error);
                }
                if state.ended {
                    return Ok(None);
                }

                let next = match budget.chunk(&cancel, &mut response).await {
                    Err(ProviderError::Interrupted { .. })
                        if state.assembled.can_finish_at_eof() =>
                    {
                        None
                    }
                    result => result?,
                };
                state.receive(next.as_ref().map(AsRef::as_ref), &model);
            }
        },
    )
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    #[test]
    fn constructors_validate_credentials_even_without_the_host(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let remote = Url::parse("http://provider.test/v1")?;
        let pool = HttpClient::new()?;
        for header in [
            reqwest::header::AUTHORIZATION,
            HeaderName::from_static("x-api-key"),
        ] {
            assert!(HttpStream::new(remote.clone(), None, header.clone(), pool.clone()).is_ok());
            let credential = HeaderValue::from_static("fixture");
            assert!(matches!(
                HttpStream::new(remote.clone(), Some(credential), header, pool.clone()),
                Err(ProviderError::Invalid(_))
            ));
        }
        Ok(())
    }

    fn check_partitions(bytes: &[u8], mut check: impl FnMut(&[&[u8]])) {
        for split in 0..=bytes.len() {
            let (left, right) = bytes.split_at(split);
            check(&[left, right]);
        }
        check(&bytes.chunks(1).collect::<Vec<_>>());
        // Fixed seeds also exercise uneven partitions with several boundaries.
        for mut seed in 1_u32..=64 {
            let mut chunks = Vec::new();
            let mut rest = bytes;
            while !rest.is_empty() {
                seed ^= seed << 13;
                seed ^= seed >> 17;
                seed ^= seed << 5;
                let size = (1 + seed as usize % 97).min(rest.len());
                let (chunk, tail) = rest.split_at(size);
                chunks.push(chunk);
                rest = tail;
            }
            check(&chunks);
        }
    }

    pub(in crate::providers) fn check_decoding_across_partitions<E: Events>(
        fixture: &[u8],
    ) -> Vec<Chunk> {
        let decode = |chunks: &[&[u8]]| {
            let mut state = Decoder::<E>::default();
            let model = "fixture/model"
                .parse()
                .unwrap_or_else(|error| panic!("{error}"));
            for bytes in chunks {
                if state.ended {
                    break;
                }
                state.receive(Some(bytes), &model);
                assert!(state.error.is_none(), "{:?}", state.error);
            }
            if !state.ended {
                state.receive(None, &model);
                assert!(state.error.is_none(), "{:?}", state.error);
            }
            Vec::from(state.output)
        };
        let expected = decode(&[fixture]);
        check_partitions(fixture, |chunks| assert_eq!(decode(chunks), expected));
        expected
    }

    #[test]
    fn sse_frames_do_not_depend_on_transport_partitions() {
        let bytes =
            "\u{feff}: ping\r\nid: 19\revent: message\r\ndata: café\rdata: 🍵\r\n\r\ndata\n\n";
        check_partitions(bytes.as_bytes(), |chunks| {
            let mut sse = Sse::default();
            let mut events = Vec::new();
            for chunk in chunks {
                assert!(sse.push(chunk, &mut events).is_ok());
            }
            assert!(sse.finish(&mut events).is_ok());
            assert_eq!(events, ["café\n🍵", ""]);
        });
    }

    #[test]
    fn retries_back_off_and_respect_the_server_delay() {
        for retry in 0..6 {
            let base = Duration::from_millis(500 << retry);
            assert!(
                backoff(retry, None).is_some_and(|delay| (base..base + base / 2).contains(&delay))
            );
        }
        assert!(backoff(6, None).is_none());
        let retry_after = Duration::from_secs(60);
        assert_eq!(backoff(0, Some(retry_after)), Some(retry_after));
        assert!(backoff(0, Some(Duration::from_secs(90))).is_none());
    }

    #[test]
    fn completion_token_limit_errors_do_not_signal_an_oversized_prompt() {
        for message in [
            "'max_tokens' or 'max_completion_tokens' is too large: 8192. This model's maximum context length is 4096 tokens.",
            "This model's maximum context length is 4096 tokens. You requested 8192 tokens in the completion (max_tokens).",
            "This model's maximum context length is 4096 tokens. You requested 8192 tokens in the completion.",
        ] {
            assert!(!is_context_message(message), "{message}");
        }
        assert!(is_context_message(
            "This model's maximum context length is 4096 tokens. You requested 8192 tokens (5000 in the messages, 3192 in the completion)."
        ));
    }

    #[test]
    fn compatible_error_envelopes_use_structured_fields_before_messages(
    ) -> Result<(), serde_json::Error> {
        let cases: Vec<Value> = serde_json::from_str(include_str!("fixtures/errors.json"))?;
        for case in &cases {
            let body = case["body"].to_string();
            let expected = match case["class"].as_str().unwrap_or_default() {
                "context" => Some(Rejection::Context(case["window"].as_u64().map(|window| {
                    (
                        window as u32,
                        case["input"].as_u64().map(|input| input as u32),
                    )
                }))),
                "output" => Some(Rejection::Output(
                    case["limit"].as_u64().map(|limit| limit as u32),
                )),
                "effort" => Some(Rejection::Effort),
                "tool_choice" => Some(Rejection::ToolChoice),
                "other" => None,
                "transient_engine" => {
                    let error = DecodeError::remote(&case["body"]["error"]);
                    assert_eq!(
                        error.public(200, true),
                        ProviderError::interrupted(LM_STUDIO_ENGINE_INTERRUPTION)
                    );
                    continue;
                }
                class => panic!("Unknown fixture classification {class}"),
            };
            assert_eq!(
                classify_rejection(&body, true),
                expected,
                "{}",
                case["name"]
            );
            if expected == Some(Rejection::Effort) {
                assert!(matches!(
                    DecodeError::remote(&case["body"]["error"]),
                    DecodeError::Remote {
                        rejects_effort: true,
                        ..
                    }
                ));
            }
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_hold_interrupts_backoff_without_resetting_retry_after() -> Result<(), ProviderError>
    {
        struct Hold {
            confirmed: std::sync::OnceLock<tokio::time::Instant>,
            duration: Duration,
        }

        #[async_trait::async_trait]
        impl crate::providers::HttpAttemptGate for Hold {
            async fn admit(
                &self,
            ) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>, ProviderError> {
                unreachable!("waiting for the retry cannot admit a wire attempt")
            }

            async fn hold_requested(&self) {
                if self.confirmed.get().is_some() {
                    std::future::pending::<()>().await;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }

            async fn wait_until_resumed(&self) -> Result<(), ProviderError> {
                assert!(self.confirmed.set(tokio::time::Instant::now()).is_ok());
                tokio::time::sleep(self.duration).await;
                Ok(())
            }
        }

        let client = HttpClient::for_counted_run()?;
        for seconds in [2, 12] {
            let gate = Arc::new(Hold {
                confirmed: Default::default(),
                duration: Duration::from_secs(seconds),
            });
            let client = client.clone().with_attempt_gate(gate.clone());
            let start = tokio::time::Instant::now();
            let mut budget = TurnBudget::new(
                TurnLimits {
                    timeout: Duration::from_secs(6),
                    ..Default::default()
                },
                DEFAULT_STREAM_IDLE_TIMEOUT,
            );
            let delivery = DeliveryProgress::default();
            client
                .retry_wait(
                    &mut budget,
                    &delivery,
                    &CancellationToken::new(),
                    Duration::from_secs(5),
                )
                .await?;
            assert_eq!(
                gate.confirmed.get().copied(),
                Some(start + Duration::from_secs(1))
            );
            assert_eq!(start.elapsed(), Duration::from_secs(5.max(1 + seconds)));
            assert_eq!(delivery.held_time(), gate.duration);
            assert_eq!(budget.deadline, start + Duration::from_secs(6 + seconds));
            assert_eq!(delivery.wire_attempts(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn retry_observers_are_local_to_a_handle_and_its_descendants() -> Result<(), ProviderError>
    {
        let pool = HttpClient::for_counted_run()?;
        let observations = Arc::new(AtomicUsize::new(0));
        let count = observations.clone();
        let observed = pool.clone().with_retry_observer(move || {
            count.fetch_add(1, Ordering::SeqCst);
        });
        let mut budget = TurnBudget::new(TurnLimits::default(), DEFAULT_STREAM_IDLE_TIMEOUT);
        let delivery = DeliveryProgress::default();
        let cancel = CancellationToken::new();
        for handle in [&observed, &pool, &observed.clone()] {
            assert!(std::ptr::eq(
                pool.client(true, false)?,
                handle.client(true, false)?,
            ));
            handle
                .retry_wait(&mut budget, &delivery, &cancel, Duration::ZERO)
                .await?;
        }
        cancel.cancel();
        assert!(matches!(
            observed
                .retry_wait(&mut budget, &delivery, &cancel, Duration::ZERO)
                .await,
            Err(ProviderError::Cancelled)
        ));
        assert_eq!(observations.load(Ordering::SeqCst), 2);
        Ok(())
    }

    #[test]
    fn initial_pool_matches_the_requests_and_the_other_pool_is_lazy() -> Result<(), ProviderError> {
        for counted in [false, true] {
            let http = if counted {
                HttpClient::for_counted_run()?
            } else {
                HttpClient::new()?
            };
            let clone = http.clone();
            assert!(std::ptr::eq(
                http.client(counted, false)?,
                clone.client(counted, false)?
            ));
            assert_eq!(http.pools.standard.get().is_some(), !counted);
            assert_eq!(http.pools.counted.get().is_some(), counted);

            assert!(std::ptr::eq(
                http.client(!counted, false)?,
                clone.client(!counted, false)?
            ));
            assert!(http.pools.standard.get().is_some());
            assert!(http.pools.counted.get().is_some());
        }
        Ok(())
    }
}
