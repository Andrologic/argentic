use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    time::Duration,
};

use async_trait::async_trait;
use reqwest::{header::AUTHORIZATION, Url};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio_util::sync::CancellationToken;

use super::{
    credential::{value_contains_credential, MIN_SCREENED_CREDENTIAL_BYTES},
    http::{bearer, DecodeError, Events, HttpStream, MAX_EVENT_BYTES},
    invalid, Chunk, Finish, HttpClient, Message, ModelName, Provider, ProviderError,
    ProviderStream, Request, ToolCall, ToolChoice, Usage,
};

pub struct ChatCompletions {
    http: HttpStream,
    provider: String,
    reasoning_replay: ReasoningReplay,
    output_token_field: ChatOutputTokenField,
    options: ChatOptions,
}

/// Which Chat Completions budget field the server accepts.
#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatOutputTokenField {
    #[default]
    MaxCompletionTokens,
    MaxTokens,
    Both,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChatOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seed: Option<i64>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra_body: Map<String, Value>,
}

impl ChatOptions {
    pub fn validate(&self) -> Result<(), ProviderError> {
        if self
            .temperature
            .is_some_and(|value| !(0.0..=2.0).contains(&value))
        {
            return Err(invalid("Chat temperature must be between 0 and 2"));
        }
        if self
            .top_p
            .is_some_and(|value| !(0.0..=1.0).contains(&value))
        {
            return Err(invalid("Chat topP must be between 0 and 1"));
        }
        for field in self.extra_body.keys() {
            if field.trim().is_empty()
                || matches!(
                    field.as_str(),
                    "model"
                        | "messages"
                        | "stream"
                        | "stream_options"
                        | "tools"
                        | "tool_choice"
                        | "functions"
                        | "function_call"
                        | "parallel_tool_calls"
                        | "reasoning_effort"
                        | "max_tokens"
                        | "max_completion_tokens"
                        | "max_output_tokens"
                        | "temperature"
                        | "top_p"
                        | "seed"
                        | "n"
                )
            {
                return Err(ProviderError::Invalid(format!(
                    "Chat extraBody contains reserved field {field:?}"
                )));
            }
        }
        if let Some(field) = self.extra_body.iter().find_map(credential_field) {
            return Err(ProviderError::Invalid(format!(
                "Chat extraBody contains credential field {field:?}"
            )));
        }
        Ok(())
    }
}

fn credential_field<'a>((name, value): (&'a String, &'a Value)) -> Option<&'a str> {
    let normalized = name.trim().to_ascii_lowercase().replace(['_', '-'], "");
    if matches!(
        normalized.as_str(),
        "authorization"
            | "apikey"
            | "xapikey"
            | "apitoken"
            | "token"
            | "accesstoken"
            | "bearertoken"
            | "clientsecret"
            | "secretkey"
            | "password"
    ) {
        return Some(name);
    }
    nested_credential_field(value)
}

fn nested_credential_field(value: &Value) -> Option<&str> {
    match value {
        Value::Array(values) => values.iter().find_map(nested_credential_field),
        Value::Object(fields) => fields.iter().find_map(credential_field),
        _ => None,
    }
}

/// Which field to use when replaying an assistant's reasoning.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningReplay {
    #[default]
    Off,
    ReasoningContent,
    Reasoning,
}

impl ReasoningReplay {
    fn field(self) -> Option<&'static str> {
        match self {
            Self::Off => None,
            Self::ReasoningContent => Some("reasoning_content"),
            Self::Reasoning => Some("reasoning"),
        }
    }
}

impl ChatCompletions {
    /// The endpoint is the full Chat Completions URL, configured by the host.
    pub fn new(
        provider: impl Into<String>,
        endpoint: Url,
        api_key: Option<&str>,
    ) -> Result<Self, ProviderError> {
        Self::with_http_client(provider, endpoint, api_key, HttpClient::new()?)
    }

    /// Share connections with other providers driven by this runtime.
    pub fn with_http_client(
        provider: impl Into<String>,
        endpoint: Url,
        api_key: Option<&str>,
        client: HttpClient,
    ) -> Result<Self, ProviderError> {
        Ok(Self {
            http: HttpStream::new(endpoint, bearer(api_key)?, AUTHORIZATION, client)?,
            provider: provider.into(),
            reasoning_replay: ReasoningReplay::Off,
            output_token_field: ChatOutputTokenField::default(),
            options: ChatOptions::default(),
        })
    }

    pub fn with_stream_idle_timeout(mut self, timeout: Duration) -> Self {
        self.http.idle_timeout = timeout;
        self
    }

    pub fn with_reasoning_replay(mut self, replay: ReasoningReplay) -> Self {
        self.reasoning_replay = replay;
        self
    }

    pub fn with_output_token_field(mut self, field: ChatOutputTokenField) -> Self {
        self.output_token_field = field;
        self
    }

    pub fn with_options(mut self, options: ChatOptions) -> Result<Self, ProviderError> {
        if self.http.bearer_token().is_some_and(|token| {
            token.len() >= MIN_SCREENED_CREDENTIAL_BYTES
                && value_contains_credential(&Value::Object(options.extra_body.clone()), token)
        }) {
            return Err(invalid("Chat extraBody contains the configured credential"));
        }
        options.validate()?;
        self.options = options;
        Ok(self)
    }

    /// The host creates a fresh provider for every work attempt.
    pub fn with_attempt_effort_fallback(mut self) -> Self {
        self.http.enable_attempt_effort_fallback();
        self
    }
}

#[async_trait]
impl Provider for ChatCompletions {
    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        if request.model.provider() != self.provider {
            return Err(ProviderError::Invalid(
                "Model belongs to a different provider".into(),
            ));
        }
        let mut fields = self.options.extra_body.clone();
        fields.extend([
            ("model".into(), json!(request.model.model())),
            (
                "messages".into(),
                Value::Array(
                    request
                        .messages
                        .iter()
                        .map(|message| message_json(message, self.reasoning_replay))
                        .collect(),
                ),
            ),
            ("stream".into(), json!(true)),
            ("stream_options".into(), json!({"include_usage": true})),
        ]);
        if self.output_token_field != ChatOutputTokenField::MaxTokens {
            fields.insert(
                "max_completion_tokens".into(),
                json!(request.max_output_tokens),
            );
        }
        if self.output_token_field != ChatOutputTokenField::MaxCompletionTokens {
            fields.insert("max_tokens".into(), json!(request.max_output_tokens));
        }
        for (field, value) in [
            ("temperature", json!(self.options.temperature)),
            ("top_p", json!(self.options.top_p)),
            ("seed", json!(self.options.seed)),
        ] {
            if !value.is_null() {
                fields.insert(field.into(), value);
            }
        }
        let mut body = Value::Object(fields);
        if let Some(effort) = request.reasoning_effort {
            body["reasoning_effort"] = json!(effort);
        }
        if !request.tools.is_empty() {
            body["tools"] = json!(request.tools.iter().map(|tool| json!({
                "type": "function",
                "function": { "name": tool.name, "description": tool.description, "parameters": tool.parameters }
            })).collect::<Vec<_>>());
        }
        match request.tool_choice {
            ToolChoice::Auto => {}
            ToolChoice::Required => body["tool_choice"] = json!("required"),
            ToolChoice::Named(name) => {
                body["tool_choice"] = json!({"type":"function","function":{"name":name}});
            }
        }
        self.http
            .open::<Accumulator>(body, cancel, request, "reasoning_effort")
            .await
    }
}

fn message_json(message: &Message, reasoning_replay: ReasoningReplay) -> Value {
    match message {
        Message::System(text) => json!({"role":"system","content":text}),
        Message::User(text) => json!({"role":"user","content":text}),
        Message::Tool { call_id, content } => {
            json!({"role":"tool","tool_call_id":call_id,"content":content})
        }
        Message::Assistant {
            text,
            calls,
            reasoning,
            ..
        } => {
            let mut message = json!({"role":"assistant","content":text});
            if let Some(field) = reasoning_replay.field().filter(|_| !reasoning.is_empty()) {
                message[field] = json!(reasoning);
            }
            if !calls.is_empty() {
                message["tool_calls"] = json!(calls.iter().map(|call| json!({
                    "id":call.id,"type":"function","function":{"name":call.name,"arguments":call.arguments}
                })).collect::<Vec<_>>());
            }
            message
        }
    }
}

#[derive(Deserialize)]
struct Frame {
    choices: Option<Vec<Choice>>,
    usage: Option<Value>,
    error: Option<Value>,
    #[serde(default)]
    done: bool,
}

#[derive(Deserialize)]
struct Choice {
    #[serde(default)]
    index: u32,
    delta: Option<Delta>,
    finish_reason: Option<String>,
}

#[derive(Deserialize)]
struct Delta {
    content: Option<String>,
    refusal: Option<String>,
    reasoning_content: Option<String>,
    reasoning: Option<String>,
    reasoning_text: Option<String>,
    tool_calls: Option<Vec<CallDelta>>,
}

#[derive(Deserialize)]
struct CallDelta {
    index: Option<u32>,
    id: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    function: Option<FunctionDelta>,
}

#[derive(Deserialize)]
struct FunctionDelta {
    name: Option<String>,
    arguments: Option<String>,
}

#[derive(Default)]
struct Accumulator {
    calls: BTreeMap<u32, (String, String, String)>,
    unindexed_positions: BTreeMap<u32, u32>,
    usage: Option<Usage>,
    max_output_tokens: Option<u32>,
    finish: Option<Finish>,
    refused: bool,
    call_bytes: usize,
    previous_synthetic_ids: HashSet<String>,
}

const SYNTHETIC_ID_PREFIX: &str = "call_argentic_";
const MAX_TOOL_CALLS: u32 = 128;
const OUTPUT_TOKEN_TOLERANCE: u64 = 2;

impl Accumulator {
    fn unindexed_call(&mut self, position: u32, id: &str) -> u32 {
        let current = self
            .unindexed_positions
            .get(&position)
            .copied()
            .unwrap_or(position);
        if id.is_empty() || current >= MAX_TOOL_CALLS {
            return current;
        }
        let existing = self.calls.iter().find(|(_, (seen, ..))| seen == id);
        let index = if let Some((&index, _)) = existing {
            index
        } else if self
            .calls
            .get(&current)
            .is_some_and(|(seen, ..)| !seen.is_empty())
        {
            (position..MAX_TOOL_CALLS)
                .find(|index| !self.calls.contains_key(index))
                .unwrap_or(MAX_TOOL_CALLS)
        } else {
            current
        };
        self.unindexed_positions.insert(position, index);
        index
    }
}

impl Events for Accumulator {
    fn for_turn(messages: &[Message], max_output_tokens: u32) -> Self {
        Self {
            max_output_tokens: Some(max_output_tokens),
            previous_synthetic_ids: messages
                .iter()
                .filter_map(|message| match message {
                    Message::Assistant { calls, .. } => Some(calls),
                    _ => None,
                })
                .flatten()
                .filter(|call| call.id.starts_with(SYNTHETIC_ID_PREFIX))
                .map(|call| call.id.clone())
                .collect(),
            ..Self::default()
        }
    }

    fn frame(&mut self, data: &str, output: &mut VecDeque<Chunk>) -> Result<bool, DecodeError> {
        if data == "[DONE]" {
            return Ok(true);
        }
        let frame: Frame = serde_json::from_str(data).map_err(DecodeError::sse_json)?;
        if let Some(error) = frame.error {
            return Err(DecodeError::remote(&error));
        }
        if let Some(usage) = frame.usage.as_ref() {
            let reasoning = usage["completion_tokens_details"]["reasoning_tokens"]
                .as_u64()
                .unwrap_or_default();
            if usage["completion_tokens"]
                .as_u64()
                .zip(self.max_output_tokens)
                .is_some_and(|(reported, requested)| {
                    reported.saturating_sub(reasoning)
                        > u64::from(requested) + OUTPUT_TOKEN_TOLERANCE
                })
            {
                return Err(DecodeError::OutputBudgetExceeded);
            }
            if let Some(usage) = parse_usage(usage) {
                self.usage = Some(usage);
            }
        }
        if let Some(choice) = frame
            .choices
            .into_iter()
            .flatten()
            .find(|choice| choice.index == 0)
        {
            if let Some(delta) = choice.delta {
                if let Some(text) = delta.content.filter(|text| !text.is_empty()) {
                    output.push_back(Chunk::Text(text));
                }
                if let Some(text) = delta.refusal.filter(|text| !text.is_empty()) {
                    self.refused = true;
                    output.push_back(Chunk::Text(text));
                }
                if let Some(reasoning) = [
                    delta.reasoning_content,
                    delta.reasoning,
                    delta.reasoning_text,
                ]
                .into_iter()
                .flatten()
                .find(|text| !text.is_empty())
                {
                    output.push_back(Chunk::Reasoning(reasoning));
                }
                for (position, call) in delta.tool_calls.into_iter().flatten().enumerate() {
                    let index = call.index.unwrap_or_else(|| {
                        self.unindexed_call(position as u32, call.id.as_deref().unwrap_or_default())
                    });
                    if index >= MAX_TOOL_CALLS
                        || call.kind.as_deref().is_some_and(|kind| kind != "function")
                    {
                        return Err(ProviderError::Invalid(
                            "Unsupported tool call index or type".into(),
                        )
                        .into());
                    }
                    let (id, name, arguments) = self.calls.entry(index).or_default();
                    if let Some(value) = call.id.filter(|_| id.is_empty()) {
                        self.call_bytes += value.len();
                        *id = value;
                    }
                    if let Some(function) = call.function {
                        if let Some(part) = function.name {
                            // Some servers repeat the full name they have assembled so far.
                            let part = part.strip_prefix(name.as_str()).unwrap_or(&part);
                            self.call_bytes += part.len();
                            name.push_str(part);
                        }
                        if let Some(part) = function.arguments {
                            self.call_bytes += part.len();
                            arguments.push_str(&part);
                        }
                    }
                    if self.call_bytes > MAX_EVENT_BYTES {
                        return Err(
                            ProviderError::Invalid("Tool call batch exceeds 1 MiB".into()).into(),
                        );
                    }
                }
            }
            if let Some(reason) = choice.finish_reason.filter(|reason| !reason.is_empty()) {
                self.finish = Some(match reason.as_str() {
                    "tool_calls" => Finish::ToolCalls,
                    "length" | "max_output_tokens" => Finish::Length,
                    "content_filter" => Finish::Filtered,
                    "network_error" => {
                        return Err(ProviderError::interrupted(
                            "Provider reported a network error",
                        )
                        .into());
                    }
                    "error" => {
                        return Err(ProviderError::Invalid(
                            "Provider reported an unsuccessful completion".into(),
                        )
                        .into());
                    }
                    _ => Finish::Stop,
                });
            }
        }
        Ok(frame.done)
    }

    fn can_finish_at_eof(&self) -> bool {
        self.finish.is_some()
    }

    fn end(
        &mut self,
        output: &mut VecDeque<Chunk>,
        terminal: bool,
        _: &ModelName,
    ) -> Result<(), ProviderError> {
        let finish = self.finish.ok_or_else(|| {
            if terminal {
                ProviderError::Invalid("Stream ended without a finish reason".into())
            } else {
                ProviderError::interrupted("Stream ended without a finish reason")
            }
        })?;
        let finish = if self.refused && matches!(finish, Finish::Stop | Finish::ToolCalls) {
            Finish::Filtered
        } else if finish == Finish::Stop && !self.calls.is_empty() {
            Finish::ToolCalls
        } else {
            finish
        };
        if finish == Finish::ToolCalls {
            let mut ids = HashSet::new();
            for (id, name, _) in self.calls.values() {
                if name.is_empty() || (!id.is_empty() && !ids.insert(id.clone())) {
                    return Err(ProviderError::Invalid(
                        "Incomplete or duplicate tool call".into(),
                    ));
                }
            }
            ids.extend(std::mem::take(&mut self.previous_synthetic_ids));
            let mut calls = Vec::with_capacity(self.calls.len());
            for (index, (mut id, name, arguments)) in std::mem::take(&mut self.calls) {
                if id.is_empty() {
                    let base = format!("{SYNTHETIC_ID_PREFIX}{index}");
                    id = base.clone();
                    let mut suffix = 1;
                    while !ids.insert(id.clone()) {
                        id = format!("{base}_{suffix}");
                        suffix += 1;
                    }
                    self.call_bytes += id.len();
                }
                calls.push(ToolCall {
                    id,
                    name,
                    arguments,
                });
            }
            if self.call_bytes > MAX_EVENT_BYTES {
                return Err(ProviderError::Invalid(
                    "Tool call batch exceeds 1 MiB".into(),
                ));
            }
            output.extend(calls.into_iter().map(Chunk::ToolCall));
        }
        output.push_back(Chunk::End {
            finish,
            usage: self.usage,
        });
        Ok(())
    }
}

fn parse_usage(usage: &Value) -> Option<Usage> {
    Some(Usage {
        prompt_tokens: usage["prompt_tokens"].as_u64()?,
        completion_tokens: usage["completion_tokens"].as_u64()?,
        cache_read_tokens: usage["prompt_tokens_details"]["cached_tokens"]
            .as_u64()
            .or_else(|| usage["cache_read_tokens"].as_u64())
            .unwrap_or(0),
        cache_creation_tokens: usage["cache_creation_tokens"].as_u64().unwrap_or(0),
        reasoning_tokens: usage["completion_tokens_details"]["reasoning_tokens"].as_u64(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::http::tests::check_decoding_across_partitions;

    #[tokio::test]
    async fn local_chat_requests_use_configured_fields_and_reject_reported_overruns(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use axum::{extract::State, routing::post, Json, Router};
        use futures::TryStreamExt;
        use std::sync::{Arc, Mutex};

        type Requests = Arc<Mutex<Vec<Value>>>;
        async fn respond(
            State(requests): State<Requests>,
            Json(body): Json<Value>,
        ) -> &'static str {
            let exceeds = body["seed"] == 9;
            requests
                .lock()
                .unwrap_or_else(|error| panic!("{error}"))
                .push(body);
            if exceeds {
                "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"read\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: {\"usage\":{\"completion_tokens\":19}}\n\ndata: [DONE]\n\n"
            } else {
                "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":16}}\n\ndata: [DONE]\n\n"
            }
        }

        let requests = Requests::default();
        let app = Router::new()
            .route("/", post(respond))
            .with_state(requests.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint: Url = format!("http://{}", listener.local_addr()?).parse()?;
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let model = "local/model".parse()?;
        let key = "fixture-secret-not-in-body";
        for (field, options, completion, legacy) in [
            (
                ChatOutputTokenField::default(),
                ChatOptions::default(),
                json!(16),
                Value::Null,
            ),
            (
                ChatOutputTokenField::MaxTokens,
                serde_json::from_value(json!({
                    "temperature": 0.0, "topP": 0.7, "seed": 7,
                    "extraBody":{"chat_template_kwargs":{"enable_thinking":false}}
                }))?,
                Value::Null,
                json!(16),
            ),
            (
                ChatOutputTokenField::Both,
                ChatOptions {
                    seed: Some(9),
                    ..ChatOptions::default()
                },
                json!(16),
                json!(16),
            ),
        ] {
            let client = ChatCompletions::new("local", endpoint.clone(), Some(key))?
                .with_output_token_field(field)
                .with_options(options.clone())?;
            let result = client
                .stream(
                    Request {
                        model: &model,
                        reasoning_effort: None,
                        messages: &[],
                        tools: &[],
                        tool_choice: ToolChoice::Auto,
                        tool_choice_rejected: None,
                        max_output_tokens: 16,
                        limits: Default::default(),
                        delivery: Default::default(),
                    },
                    CancellationToken::new(),
                )
                .await?
                .try_collect::<Vec<_>>()
                .await;
            if options.seed == Some(9) {
                assert_eq!(
                    result,
                    Err(ProviderError::Stream {
                        status: 200,
                        message: "Reported output tokens exceed the requested cap",
                    })
                );
            } else {
                assert!(matches!(
                    result?.as_slice(),
                    [
                        Chunk::Text(_),
                        Chunk::End {
                            finish: Finish::Stop,
                            ..
                        }
                    ]
                ));
            }
            let body = requests
                .lock()
                .unwrap_or_else(|error| panic!("{error}"))
                .pop()
                .ok_or("Missing request")?;
            assert_eq!(body["max_completion_tokens"], completion);
            assert_eq!(body["max_tokens"], legacy);
            assert_eq!(body["temperature"], json!(options.temperature));
            assert_eq!(body["top_p"], json!(options.top_p));
            assert_eq!(body["seed"], json!(options.seed));
            for (field, value) in options.extra_body {
                assert_eq!(body[field], value);
            }
            assert!(!body.to_string().contains(key));
        }
        for (options, diagnostic) in [
            (json!({"temperature": 2.1}), "temperature"),
            (json!({"topP": -0.1}), "topP"),
            (json!({"extraBody":{"max_tokens":5000}}), "max_tokens"),
            (json!({"extraBody":{"functions":[]}}), "functions"),
            (
                json!({"extraBody":{"function_call":"auto"}}),
                "function_call",
            ),
            (
                json!({"extraBody":{"parallel_tool_calls":true}}),
                "parallel_tool_calls",
            ),
            (
                json!({"extraBody":{"vendor":[{"Authorization":"invalid"}]}}),
                "Authorization",
            ),
            (
                json!({"extraBody":{"vendor":{"api_token":"invalid"}}}),
                "api_token",
            ),
            (json!({"extraBody":{"token":"invalid"}}), "token"),
            (
                json!({"extraBody":{"vendor":format!("Bearer {key}")}}),
                "configured credential",
            ),
        ] {
            let client = ChatCompletions::new("local", endpoint.clone(), Some(key))?;
            let error = client
                .with_options(serde_json::from_value(options)?)
                .err()
                .ok_or("Accepted invalid options")?;
            assert!(!error.to_string().contains(key));
            assert!(error.to_string().contains(diagnostic));
        }
        assert!(requests
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .is_empty());
        server.abort();
        Ok(())
    }

    #[test]
    fn reported_reasoning_counts_toward_usage_but_not_visible_output_overrun() {
        for (completion_tokens, reasoning_tokens, exceeded) in [
            (56, 40, false),
            (58, 40, false),
            (59, 40, true),
            (19, 0, true),
        ] {
            let frame = json!({"usage":{
                "prompt_tokens": 7,
                "completion_tokens": completion_tokens,
                "completion_tokens_details": {"reasoning_tokens": reasoning_tokens},
            }});
            let mut events = Accumulator::for_turn(&[], 16);
            let result = events.frame(&frame.to_string(), &mut VecDeque::new());
            if exceeded {
                assert!(matches!(result, Err(DecodeError::OutputBudgetExceeded)));
            } else {
                assert!(result.is_ok());
                assert_eq!(
                    events.usage.map(|usage| usage.completion_tokens),
                    Some(completion_tokens)
                );
            }
        }
    }

    #[test]
    fn chat_fixtures_decode_across_arbitrary_partitions() {
        let fixtures = [
            (
                include_bytes!("../../tests/fixtures/providers/openai-chat.sse").as_slice(),
                "call_openai",
                1300,
                1024,
            ),
            (
                include_bytes!("../../tests/fixtures/providers/llama-cpp.sse").as_slice(),
                "call_llama",
                45,
                0,
            ),
            (
                include_bytes!("../../tests/fixtures/providers/lm-studio.sse").as_slice(),
                "call_lm",
                39,
                0,
            ),
            (
                include_bytes!("../../tests/fixtures/providers/ollama.sse").as_slice(),
                "call_ollama",
                77,
                0,
            ),
            (
                include_bytes!("../../tests/fixtures/providers/vllm.sse").as_slice(),
                "call_argentic_0",
                152,
                0,
            ),
        ];
        for (fixture, id, prompt_tokens, cached_tokens) in fixtures {
            let chunks = check_decoding_across_partitions::<Accumulator>(fixture);
            assert_eq!(chunks.len(), 3);
            assert!(matches!(&chunks[1], Chunk::ToolCall(call)
                if call.id == id && call.name == "read" && call.arguments == r#"{"path":"mémo.txt"}"#));
            assert!(
                matches!(chunks[2], Chunk::End { finish: Finish::ToolCalls, usage: Some(usage) }
                if usage.prompt_tokens == prompt_tokens && usage.cache_read_tokens == cached_tokens)
            );
        }
    }

    #[test]
    fn unindexed_tool_calls_keep_distinct_ids_and_reuse_repeated_ids() {
        let chunks = check_decoding_across_partitions::<Accumulator>(br#"data: {"choices":[{"delta":{"tool_calls":[{"id":"a","function":{"name":"read","arguments":"{}"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"id":"b","function":{"name":"grep","arguments":"{\"query\":"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"id":"b","function":{"name":"grep","arguments":"\"word\""}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"}"}}]},"finish_reason":"tool_calls"}]}

"#);
        assert!(
            matches!(chunks.as_slice(), [Chunk::ToolCall(a), Chunk::ToolCall(b), Chunk::End { finish: Finish::ToolCalls, .. }]
            if a.id == "a" && a.name == "read" && a.arguments == "{}"
            && b.id == "b" && b.name == "grep" && b.arguments == r#"{"query":"word"}"#)
        );
    }

    #[test]
    fn a_split_tool_name_is_joined_and_a_repeated_name_is_kept_once() {
        let chunks = check_decoding_across_partitions::<Accumulator>(br#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"re"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"ad"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]},"finish_reason":"tool_calls"}]}

"#);
        assert!(matches!(&chunks[0], Chunk::ToolCall(call) if call.name == "read"));
        let repeated = check_decoding_across_partitions::<Accumulator>(include_bytes!(
            "../../tests/fixtures/providers/lm-studio.sse"
        ));
        assert!(matches!(&repeated[1], Chunk::ToolCall(call) if call.name == "read"));
    }

    #[test]
    fn chat_completes_at_eof_with_or_without_a_final_blank_line() {
        const FINISH: &str =
            r#"data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}"#;
        const USAGE: &str = r#"data: {"usage":{"prompt_tokens":10,"completion_tokens":2}}"#;
        for tail in ["[DONE]\n", "[DONE]", "{\"usage\":"] {
            let bytes = format!("{FINISH}\n\ndata: {tail}");
            let chunks = check_decoding_across_partitions::<Accumulator>(bytes.as_bytes());
            assert_eq!(
                chunks,
                [
                    Chunk::Text("ok".into()),
                    Chunk::End {
                        finish: Finish::Stop,
                        usage: None,
                    }
                ]
            );
        }
        let chunks = check_decoding_across_partitions::<Accumulator>(FINISH.as_bytes());
        assert!(matches!(
            chunks[1],
            Chunk::End {
                finish: Finish::Stop,
                ..
            }
        ));
        let bytes = format!("{FINISH}\n\n{USAGE}\n");
        let chunks = check_decoding_across_partitions::<Accumulator>(bytes.as_bytes());
        assert!(matches!(chunks[1], Chunk::End { usage: Some(usage), .. }
            if usage.prompt_tokens == 10 && usage.completion_tokens == 2));
    }

    #[test]
    fn synthetic_ids_avoid_conflicts_with_real_and_previously_synthesized_ids(
    ) -> Result<(), ProviderError> {
        let history = [Message::Assistant {
            text: String::new(),
            reasoning: String::new(),
            calls: vec![ToolCall {
                id: "call_argentic_0".into(),
                name: "read".into(),
                arguments: "{}".into(),
            }],
            replay: None,
        }];
        let mut events = Accumulator::for_turn(&history, 32);
        let mut chunks = VecDeque::new();
        assert!(events
            .frame(
                r#"{"choices":[{"delta":{"tool_calls":[
            {"index":0,"function":{"name":"read","arguments":"{}"}},
            {"index":1,"id":"call_argentic_0_1","function":{"name":"read","arguments":"{}"}}
        ]},"finish_reason":"eos"}]}"#,
                &mut chunks,
            )
            .is_ok());
        events.end(&mut chunks, true, &"fixture/model".parse()?)?;
        assert!(matches!(&chunks[0], Chunk::ToolCall(call) if call.id == "call_argentic_0_2"));
        assert!(matches!(&chunks[1], Chunk::ToolCall(call) if call.id == "call_argentic_0_1"));
        Ok(())
    }
}
