use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    time::Duration,
};

use async_trait::async_trait;
use reqwest::{header::AUTHORIZATION, Url};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use super::{
    http::{bearer, DecodeError, Events, HttpStream, MAX_EVENT_BYTES},
    Chunk, Finish, HttpClient, Message, ModelName, Provider, ProviderError, ProviderStream,
    Request, ToolCall, ToolChoice, Usage,
};

pub struct ChatCompletions {
    http: HttpStream,
    provider: String,
    reasoning_replay: ReasoningReplay,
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
        let mut body = json!({
            "model": request.model.model(),
            "messages": request.messages.iter()
                .map(|message| message_json(message, self.reasoning_replay))
                .collect::<Vec<_>>(),
            "max_completion_tokens": request.max_output_tokens,
            "stream": true,
            "stream_options": { "include_usage": true }
        });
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
            if let Some(field) = reasoning_replay.field() {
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
    usage: Option<Usage>,
    finish: Option<Finish>,
    refused: bool,
    call_bytes: usize,
    previous_synthetic_ids: HashSet<String>,
}

const SYNTHETIC_ID_PREFIX: &str = "call_argentic_";

impl Events for Accumulator {
    fn for_messages(messages: &[Message]) -> Self {
        Self {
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
        let frame: Frame = serde_json::from_str(data)
            .map_err(|_| ProviderError::Invalid("Invalid SSE JSON".into()))?;
        if let Some(error) = frame.error {
            return Err(DecodeError::remote(&error));
        }
        if let Some(usage) = frame.usage.as_ref().and_then(parse_usage) {
            self.usage = Some(usage);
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
                    let index = call.index.unwrap_or(position as u32);
                    if index >= 128 || call.kind.as_deref().is_some_and(|kind| kind != "function") {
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
                        if let Some(value) = function.name.filter(|name| !name.is_empty()) {
                            self.call_bytes = self.call_bytes - name.len() + value.len();
                            *name = value;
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
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::http::tests::check_decoding_across_partitions;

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
        let mut events = Accumulator::for_messages(&history);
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
