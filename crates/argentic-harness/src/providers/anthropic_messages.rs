use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};

use async_trait::async_trait;
use reqwest::{header::HeaderName, Url};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use super::{
    emit_items,
    http::{secret, DecodeError, Events, HttpStream},
    invalid, reasoning_capability, wire_index, wire_str, Chunk, Finish, HttpClient, Message,
    ModelName, Provider, ProviderError, ProviderStream, ReasoningCapability, Replay, Request,
    ToolCall, ToolChoice, Usage, WireFormat,
};

pub struct AnthropicMessages {
    http: HttpStream,
    provider: String,
    reasoning_catalog: String,
    prompt_caching: bool,
}

impl AnthropicMessages {
    pub const REASONING_CATALOG: &str = "anthropic";

    /// The endpoint is the full Messages URL, including /v1/messages.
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
        let mut http = HttpStream::new(
            endpoint,
            api_key.map(secret).transpose()?,
            HeaderName::from_static("x-api-key"),
            client,
        )?;
        http.header("anthropic-version", "2023-06-01");
        Ok(Self {
            http,
            provider: provider.into(),
            reasoning_catalog: Self::REASONING_CATALOG.into(),
            prompt_caching: true,
        })
    }

    pub fn with_stream_idle_timeout(mut self, timeout: Duration) -> Self {
        self.http.idle_timeout = timeout;
        self
    }

    pub fn with_prompt_caching(mut self, enabled: bool) -> Self {
        self.prompt_caching = enabled;
        self
    }

    pub fn with_reasoning_catalog(mut self, catalog: impl Into<String>) -> Self {
        self.reasoning_catalog = catalog.into();
        self
    }

    pub fn reasoning_capability(
        catalog: &str,
        model: &str,
    ) -> Result<Option<&'static ReasoningCapability>, ProviderError> {
        if !catalog.eq_ignore_ascii_case(Self::REASONING_CATALOG) {
            return Err(invalid(
                "anthropic-messages requires the anthropic reasoning catalogue",
            ));
        }
        reasoning_capability(catalog, model).map_err(|_| invalid("Reasoning catalogue unavailable"))
    }

    pub fn with_attempt_effort_fallback(mut self) -> Self {
        self.http.enable_attempt_effort_fallback();
        self
    }
}

#[async_trait]
impl Provider for AnthropicMessages {
    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        if request.model.provider() != self.provider {
            return Err(invalid("Model belongs to a different provider"));
        }
        let capability =
            Self::reasoning_capability(&self.reasoning_catalog, request.model.model())?;
        let mut system = Vec::new();
        let mut messages: Vec<(bool, Vec<Value>)> = Vec::new();
        for message in request.messages {
            let (assistant, content) = match message {
                Message::System(text) => {
                    system.push(text_block(text));
                    continue;
                }
                Message::User(text) => (false, vec![text_block(text)]),
                Message::Tool { call_id, content } => (
                    false,
                    vec![json!({"type":"tool_result","tool_use_id":call_id,"content":content})],
                ),
                Message::Assistant {
                    text,
                    calls,
                    replay,
                    ..
                } => {
                    let mut content = replay
                        .as_ref()
                        .and_then(|replay| {
                            replay.items(WireFormat::Anthropic, request.model, calls)
                        })
                        .unwrap_or_else(|| {
                            let mut content = Vec::new();
                            if !text.is_empty() {
                                content.push(text_block(text));
                            }
                            content.extend(calls.iter().map(|call| {
                                json!({"type":"tool_use","id":call.id,"name":call.name,
                                    "input":object_arguments(&call.arguments)})
                            }));
                            content
                        });
                    for block in &mut content {
                        if let Some(fields) = block.as_object_mut() {
                            fields.remove("cache_control");
                        }
                    }
                    (true, content)
                }
            };
            if !content.is_empty() {
                if let Some((_, previous)) =
                    messages.last_mut().filter(|(role, _)| *role == assistant)
                {
                    previous.extend(content);
                } else {
                    messages.push((assistant, content));
                }
            }
        }

        let mut tools: Vec<_> = request.tools.iter().map(|tool| {
            json!({"name":tool.name,"description":tool.description,"input_schema":tool.parameters})
        }).collect();
        if self.prompt_caching {
            // Anthropic orders tools before system blocks. One breakpoint covers both.
            if let Some(last) = system.last_mut().or_else(|| tools.last_mut()) {
                last["cache_control"] = json!({"type":"ephemeral"});
            }
            // The previous user-side breakpoint preserves a cache hit when
            // more than 20 blocks were appended since the previous request.
            for (_, content) in messages
                .iter_mut()
                .rev()
                .filter(|(assistant, _)| !*assistant)
                .take(2)
            {
                if let Some(last) = content.last_mut() {
                    last["cache_control"] = json!({"type":"ephemeral"});
                }
            }
        }

        let mut body = json!({
            "model": request.model.model(), "stream": true, "max_tokens": request.max_output_tokens,
            "messages": messages.into_iter().map(|(assistant, content)| {
                json!({"role":if assistant {"assistant"} else {"user"},"content":content})
            }).collect::<Vec<_>>()
        });
        if !system.is_empty() {
            body["system"] = json!(system);
        }
        if !tools.is_empty() {
            body["tools"] = json!(tools);
        }
        if let Some(effort) = request
            .reasoning_effort
            .filter(|_| !self.http.attempt_effort_rejected())
        {
            let budget = capability
                .filter(|c| c.efforts.iter().any(|supported| supported == effort))
                .and_then(|c| c.thinking_budgets.get(effort))
                .copied()
                .ok_or_else(|| invalid("Unsupported Messages reasoning effort"))?;
            if budget == 0 {
                body["thinking"] = json!({"type":"disabled"});
            } else {
                let budget = budget.min(request.max_output_tokens.saturating_sub(1));
                if budget >= 1024 {
                    body["thinking"] = json!({"type":"enabled","budget_tokens":budget});
                }
            }
        }
        // Manual extended thinking requires automatic tool selection here.
        if body["thinking"]["type"] != "enabled" {
            match request.tool_choice {
                ToolChoice::Auto => {}
                ToolChoice::Required => {
                    body["tool_choice"] = json!({"type":"any","disable_parallel_tool_use":true});
                }
                ToolChoice::Named(name) => {
                    body["tool_choice"] =
                        json!({"type":"tool","name":name,"disable_parallel_tool_use":true});
                }
            }
        }
        self.http
            .open::<MessagesEvents>(body, cancel, request, "thinking")
            .await
    }
}

fn text_block(text: &str) -> Value {
    json!({"type":"text","text":text})
}

fn object_arguments(arguments: &str) -> Value {
    crate::json::value(arguments)
        .ok()
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}))
}

struct Block {
    value: Value,
    arguments: String,
    stopped: bool,
}

#[derive(Default)]
struct MessagesEvents {
    blocks: BTreeMap<u64, Block>,
    usage: Value,
    final_output_tokens: Option<u64>,
    finish: Option<Finish>,
}

impl MessagesEvents {
    fn usage(&mut self, usage: &Value) {
        if let Some(fields) = usage.as_object() {
            if !self.usage.is_object() {
                self.usage = json!({});
            }
            for (key, value) in fields {
                self.usage[key] = value.clone();
            }
        }
    }
}

impl Events for MessagesEvents {
    fn frame(&mut self, data: &str, output: &mut VecDeque<Chunk>) -> Result<bool, DecodeError> {
        let event: Value = crate::json::value(data).map_err(DecodeError::sse_json)?;
        match wire_str(&event, "type")? {
            "message_start" => self.usage(&event["message"]["usage"]),
            "content_block_start" => {
                let index = wire_index(&event, "index")?;
                let value = event["content_block"].clone();
                if self.blocks.contains_key(&index) {
                    return Err(invalid("Duplicate Messages content block").into());
                }
                match wire_str(&value, "type")? {
                    "text" => {
                        let text = wire_str(&value, "text")?;
                        if !text.is_empty() {
                            output.push_back(Chunk::Text(text.to_owned()));
                        }
                    }
                    "thinking" => {
                        let text = wire_str(&value, "thinking")?;
                        if !text.is_empty() {
                            output.push_back(Chunk::Reasoning(text.to_owned()));
                        }
                    }
                    _ => {}
                }
                self.blocks.insert(
                    index,
                    Block {
                        value,
                        arguments: String::new(),
                        stopped: false,
                    },
                );
            }
            "content_block_delta" | "content_block_stop" => {
                let block = self
                    .blocks
                    .get_mut(&wire_index(&event, "index")?)
                    .filter(|block| !block.stopped)
                    .ok_or_else(|| invalid("Messages content block is not open"))?;
                if event["type"] == "content_block_stop" {
                    block.stopped = true;
                } else {
                    let delta = &event["delta"];
                    let (kind, field, render) = match wire_str(delta, "type")? {
                        "text_delta" => ("text", "text", Some(Chunk::Text as fn(String) -> Chunk)),
                        "thinking_delta" => (
                            "thinking",
                            "thinking",
                            Some(Chunk::Reasoning as fn(String) -> Chunk),
                        ),
                        "signature_delta" => ("thinking", "signature", None),
                        "input_json_delta" => {
                            if block.value["type"] != "tool_use" {
                                return Err(
                                    invalid("Messages delta does not match its block").into()
                                );
                            }
                            block.arguments.push_str(wire_str(delta, "partial_json")?);
                            return Ok(false);
                        }
                        _ => return Ok(false),
                    };
                    if block.value["type"] != kind {
                        return Err(invalid("Messages delta does not match its block").into());
                    }
                    let part = wire_str(delta, field)?;
                    let mut value = match block.value[field].take() {
                        Value::String(value) => value,
                        _ => String::new(),
                    };
                    value.push_str(part);
                    block.value[field] = Value::String(value);
                    if let Some(render) = render.filter(|_| !part.is_empty()) {
                        output.push_back(render(part.to_owned()));
                    }
                }
            }
            "message_delta" => {
                self.usage(&event["usage"]);
                if let Some(reason) = event["delta"]["stop_reason"].as_str() {
                    // Earlier frames can report a provisional count, even before any content.
                    self.final_output_tokens = event["usage"]["output_tokens"].as_u64();
                    self.finish = Some(match reason {
                        "end_turn" | "stop_sequence" => Finish::Stop,
                        "tool_use" => Finish::ToolCalls,
                        "max_tokens" => Finish::Length,
                        "model_context_window_exceeded" => Finish::ContextWindowExceeded,
                        "refusal" => Finish::Filtered,
                        _ => return Err(invalid("Unsupported Messages stop reason").into()),
                    });
                    if self.finish == Some(Finish::ContextWindowExceeded) {
                        return Ok(true);
                    }
                }
            }
            "message_stop" => return Ok(true),
            "error" => return Err(DecodeError::remote(&event["error"])),
            _ => {}
        }
        Ok(false)
    }

    fn end(
        &mut self,
        output: &mut VecDeque<Chunk>,
        terminal: bool,
        model: &ModelName,
    ) -> Result<(), ProviderError> {
        if !terminal {
            return Err(ProviderError::interrupted(
                "Messages stream ended without message_stop",
            ));
        }
        let finish = self
            .finish
            .ok_or_else(|| invalid("Messages stream ended without stop_reason"))?;
        let cache_read_tokens = self.usage["cache_read_input_tokens"].as_u64().unwrap_or(0);
        let cache_creation_tokens = self.usage["cache_creation_input_tokens"]
            .as_u64()
            .unwrap_or(0);
        let usage = self.usage["input_tokens"]
            .as_u64()
            .zip(self.final_output_tokens)
            .map(|(input, completion_tokens)| Usage {
                prompt_tokens: input
                    .saturating_add(cache_read_tokens)
                    .saturating_add(cache_creation_tokens),
                completion_tokens,
                cache_read_tokens,
                cache_creation_tokens,
                reasoning_tokens: self.usage["reasoning_tokens"].as_u64(),
            });
        if finish == Finish::ContextWindowExceeded {
            output.push_back(Chunk::End { finish, usage });
            return Ok(());
        }
        let mut calls = Vec::new();
        let mut items = Vec::new();
        if !matches!(finish, Finish::Length | Finish::Filtered) {
            for mut block in std::mem::take(&mut self.blocks).into_values() {
                if !block.stopped {
                    return Err(invalid("Messages stream ended with an open content block"));
                }
                match block.value["type"].as_str() {
                    Some("tool_use") => {
                        if block.arguments.is_empty() {
                            block.arguments = block.value["input"].to_string();
                        }
                        block.value["input"] = object_arguments(&block.arguments);
                        calls.push(ToolCall {
                            id: wire_str(&block.value, "id")?.to_owned(),
                            name: wire_str(&block.value, "name")?.to_owned(),
                            arguments: block.arguments,
                        });
                    }
                    Some("thinking") => {
                        if wire_str(&block.value, "signature")?.is_empty() {
                            return Err(invalid("Missing Messages thinking signature"));
                        }
                    }
                    Some("text") if block.value["text"] == "" => continue,
                    Some("redacted_thinking") => {
                        wire_str(&block.value, "data")?;
                    }
                    Some("text") => {}
                    _ => continue,
                }
                items.push(block.value);
            }
        }
        emit_items(
            output,
            finish,
            usage,
            calls,
            Replay {
                format: WireFormat::Anthropic,
                model: model.clone(),
                items,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::http::tests::check_decoding_across_partitions;

    #[test]
    fn messages_fixture_decodes_across_arbitrary_partitions() {
        let chunks = check_decoding_across_partitions::<MessagesEvents>(include_bytes!(
            "../../tests/fixtures/providers/anthropic-messages.sse"
        ));
        assert_eq!(chunks[0], Chunk::Reasoning("Lire le mémo.".into()));
        assert!(matches!(&chunks[1], Chunk::ToolCall(call)
            if call.id == "toolu_fixture" && call.arguments == r#"{"path":"mémo.txt"}"#));
        assert!(matches!(&chunks[2], Chunk::Replay(_)));
        assert_eq!(
            chunks[3],
            Chunk::End {
                finish: Finish::ToolCalls,
                usage: Some(Usage {
                    prompt_tokens: 3110,
                    completion_tokens: 22,
                    cache_read_tokens: 2048,
                    cache_creation_tokens: 1024,
                    reasoning_tokens: None,
                })
            }
        );
    }

    #[test]
    fn context_stop_keeps_message_delta_usage() {
        let chunks = check_decoding_across_partitions::<MessagesEvents>(
            br#"data: {"type":"message_start","message":{"id":"msg","usage":{"input_tokens":11,"output_tokens":1,"cache_read_input_tokens":3}}}

data: {"type":"message_delta","delta":{"stop_reason":"model_context_window_exceeded"},"usage":{"output_tokens":7}}

"#,
        );
        assert_eq!(
            chunks,
            [Chunk::End {
                finish: Finish::ContextWindowExceeded,
                usage: Some(Usage {
                    prompt_tokens: 14,
                    completion_tokens: 7,
                    cache_read_tokens: 3,
                    cache_creation_tokens: 0,
                    reasoning_tokens: None,
                }),
            }]
        );
    }
}
