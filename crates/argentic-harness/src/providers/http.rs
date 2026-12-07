use std::{
    collections::VecDeque,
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

use super::{Chunk, DeliveryStatus, ModelName, ProviderError, ProviderStream, Request, TurnLimits};

pub(super) const MAX_EVENT_BYTES: usize = 1024 * 1024;
const MAX_RETRIES: u32 = 3;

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

/// Connection pool for providers driven by the same Tokio runtime.
///
/// Create a separate pool for each runtime driving provider requests.
#[derive(Clone)]
pub struct HttpClient(Arc<ClientPools>);

#[derive(Default)]
struct ClientPools {
    standard: OnceLock<Result<Client, ProviderError>>,
    counted: OnceLock<Result<Client, ProviderError>>,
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
        let client = Self(Arc::default());
        client.client(counted)?;
        Ok(client)
    }

    fn build(counted: bool) -> Result<Client, ProviderError> {
        let builder = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(120))
            .pool_max_idle_per_host(8);
        // A capped request can only retry through the loop that charges it.
        let builder = if counted {
            builder.retry(reqwest::retry::never())
        } else {
            builder
        };
        builder.build().map_err(transport)
    }

    fn client(&self, counted: bool) -> Result<&Client, ProviderError> {
        let pool = if counted {
            &self.0.counted
        } else {
            &self.0.standard
        };
        pool.get_or_init(|| Self::build(counted))
            .as_ref()
            .map_err(Clone::clone)
    }
}

pub(super) struct HttpStream {
    client: HttpClient,
    endpoint: Url,
    headers: HeaderMap,
    effort_rejected: Option<AtomicBool>,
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
        if let Some(value) = credential {
            headers.insert(header, value);
        }
        Ok(Self {
            client,
            endpoint,
            headers,
            effort_rejected: None,
        })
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
        let budget = TurnBudget::new(request.limits);
        if let Some(fields) = body.as_object_mut() {
            if request
                .tool_choice_rejected
                .is_some_and(|level| level.load(Ordering::Relaxed) >= 2)
            {
                fields.remove("tool_choice");
            }
            if self.attempt_effort_rejected() {
                fields.remove(effort_field);
            }
        }
        let mut retries = 0;
        let mut full_tools = None;
        // An earlier request of this attempt saw the named choice refused.
        if request
            .tool_choice_rejected
            .is_some_and(|level| level.load(Ordering::Relaxed) == 1)
        {
            downgrade_tool_choice(&mut body, &mut full_tools);
        }
        let delivery = request.delivery;
        let client = self.client.client(delivery.limits_attempts())?;
        loop {
            let wire = client
                .post(self.endpoint.clone())
                .headers(self.headers.clone())
                .json(&body)
                .build()
                .map_err(transport)?;
            budget.check(&cancel)?;
            delivery.charge_attempt()?;
            delivery.report(DeliveryStatus::Uncertain);
            let mut response = match budget.wait(&cancel, client.execute(wire)).await? {
                Ok(response) => response,
                Err(error) if error.is_connect() => {
                    delivery.report(DeliveryStatus::NotDelivered);
                    if let Some(delay) = backoff(retries, None)
                        .filter(|_| delivery.status() == DeliveryStatus::NotDelivered)
                    {
                        budget.wait(&cancel, tokio::time::sleep(delay)).await?;
                        retries += 1;
                        continue;
                    }
                    return Err(transport(error));
                }
                Err(error) => return Err(transport(error)),
            };
            let status = response.status();
            let retry_after = response.headers().get(RETRY_AFTER).and_then(retry_delay);
            let delay = backoff(retries, retry_after);
            if status.is_success() {
                delivery.report(DeliveryStatus::Accepted);
                let mut output = Box::pin(decode::<E>(
                    response,
                    cancel.clone(),
                    budget.clone(),
                    request.model.clone(),
                ));
                let first = output.next().await;
                if let Some(Err(DecodeError::Remote {
                    rejects_effort,
                    retryable,
                })) = &first
                {
                    if *rejects_effort && self.drop_effort(&mut body, effort_field) {
                        continue;
                    }
                    if let Some(delay) = delay.filter(|_| *retryable) {
                        drop(output);
                        budget.wait(&cancel, tokio::time::sleep(delay)).await?;
                        retries += 1;
                        continue;
                    }
                }
                return Ok(Box::pin(stream::iter(first).chain(output).map(
                    move |result| result.map_err(|error| error.public(status.as_u16())),
                )));
            }

            delivery.report(DeliveryStatus::NotDelivered);
            if matches!(status.as_u16(), 400 | 422) {
                let message = error_body(&mut response, &cancel, &budget).await?;
                if rejects_context_window(&message) {
                    return Err(ProviderError::ContextWindowExceeded);
                }
                if status.as_u16() == 400 {
                    if let Some(limit) = rejected_output_limit(&message) {
                        return Err(ProviderError::OutputLimitExceeded {
                            requested: request.max_output_tokens,
                            limit,
                        });
                    }
                }
                if rejects_tool_choice(&message) {
                    if let Some(level) = downgrade_tool_choice(&mut body, &mut full_tools) {
                        if let Some(shared) = request.tool_choice_rejected {
                            shared.fetch_max(level, Ordering::Relaxed);
                        }
                        continue;
                    }
                }
                if rejects_effort(&message) && self.drop_effort(&mut body, effort_field) {
                    continue;
                }
            }
            if let Some(delay) =
                delay.filter(|_| status.as_u16() == 429 || status.is_server_error())
            {
                drop(response);
                budget.wait(&cancel, tokio::time::sleep(delay)).await?;
                retries += 1;
                continue;
            }
            return Err(ProviderError::Http {
                status: status.as_u16(),
                message: "Provider refused the request".into(),
            });
        }
    }
}

fn backoff(retries: u32, retry_after: Option<Duration>) -> Option<Duration> {
    if retries >= MAX_RETRIES {
        return None;
    }
    let backoff = Duration::from_millis(250 * (1 << retries));
    let delay = retry_after.map_or(backoff, |delay| delay.max(backoff));
    (delay <= Duration::from_secs(60)).then_some(delay)
}

pub(super) trait Events: Default + Send + 'static {
    fn frame(&mut self, data: &str, output: &mut VecDeque<Chunk>) -> Result<bool, DecodeError>;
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
}

impl TurnBudget {
    fn new(limits: TurnLimits) -> Self {
        Self {
            deadline: tokio::time::Instant::now() + limits.timeout,
            bytes_left: Arc::new(AtomicUsize::new(limits.response_bytes)),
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
            .wait(cancel, response.chunk())
            .await?
            .map_err(transport)?;
        if let Some(bytes) = &chunk {
            self.bytes_left
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(bytes.len())
                })
                .map_err(|_| ProviderError::ResponseTooLarge)?;
        }
        Ok(chunk)
    }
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

fn rejects_context_window(body: &str) -> bool {
    let Ok(body) = serde_json::from_str::<Value>(body) else {
        return false;
    };
    let error = body.get("error").unwrap_or(&body);
    matches!(
        error["code"].as_str(),
        Some("context_length_exceeded" | "context_window_exceeded")
    ) || (error["type"] == "invalid_request_error"
        && error["message"]
            .as_str()
            .is_some_and(|message| message.starts_with("prompt is too long:")))
}

// Keep the remote error text at the HTTP boundary. Only a numeric ceiling
// crosses into the loop, where a new request can be encoded with that limit.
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

// Matches Macro's parameter/value fallback, scoped to this request.
pub(super) fn rejects_effort(message: &str) -> bool {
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
                // The Messages encoder places its single breakpoint on the
                // last tool when no system block carries it.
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
        self.line_end(events)?;
        self.line_end(events)
    }
}

pub(super) enum DecodeError {
    Public(ProviderError),
    Remote {
        rejects_effort: bool,
        retryable: bool,
    },
}

impl From<ProviderError> for DecodeError {
    fn from(error: ProviderError) -> Self {
        Self::Public(error)
    }
}

impl DecodeError {
    fn public(self, status: u16) -> ProviderError {
        match self {
            Self::Public(error) => error,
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

fn decode<E: Events>(
    response: Response,
    cancel: CancellationToken,
    budget: TurnBudget,
    model: ModelName,
) -> impl futures::Stream<Item = Result<Chunk, DecodeError>> + Send {
    stream::try_unfold(
        (response, cancel, budget, model, Decoder::<E>::default()),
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

                let next = budget.chunk(&cancel, &mut response).await?;
                let eof = next.is_none();
                let mut frames = Vec::new();
                let framing = match next {
                    Some(bytes) => state.sse.push(bytes.as_ref(), &mut frames),
                    None => state.sse.finish(&mut frames),
                };
                for frame in frames {
                    match state.assembled.frame(&frame, &mut state.output) {
                        Ok(true) => {
                            state.ended = true;
                            break;
                        }
                        Ok(false) => {}
                        Err(error) => {
                            // Deliver any earlier text before the error, even if
                            // the server batched both frames in one network chunk.
                            state.error = Some(error);
                            break;
                        }
                    }
                }
                if state.error.is_none() && !state.ended {
                    state.error = framing.err().map(Into::into);
                }
                if state.error.is_none() && (eof || state.ended) {
                    if let Err(error) = state.assembled.end(&mut state.output, state.ended, &model)
                    {
                        state.error = Some(error.into());
                    }
                    state.ended = true;
                }
            }
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initial_pool_matches_the_requests_and_the_other_pool_is_lazy() -> Result<(), ProviderError> {
        for counted in [false, true] {
            let http = if counted {
                HttpClient::for_counted_run()?
            } else {
                HttpClient::new()?
            };
            let clone = http.clone();
            assert!(std::ptr::eq(http.client(counted)?, clone.client(counted)?));
            assert_eq!(http.0.standard.get().is_some(), !counted);
            assert_eq!(http.0.counted.get().is_some(), counted);

            assert!(std::ptr::eq(
                http.client(!counted)?,
                clone.client(!counted)?
            ));
            assert!(http.0.standard.get().is_some());
            assert!(http.0.counted.get().is_some());
        }
        Ok(())
    }
}
