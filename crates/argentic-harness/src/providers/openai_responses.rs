use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Duration,
};

use async_trait::async_trait;
use reqwest::{header::AUTHORIZATION, Url};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use super::{
    emit_items,
    http::{bearer, DecodeError, Events, HttpStream},
    invalid, wire_index, wire_str, Chunk, Finish, HttpClient, Message, ModelName, Provider,
    ProviderError, ProviderStream, Replay, Request, ToolCall, ToolChoice, Usage, WireFormat,
};

pub struct OpenAiResponses {
    http: HttpStream,
    provider: String,
    prompt_cache_key: Option<String>,
}

impl OpenAiResponses {
    pub const MIN_OUTPUT_TOKENS: u32 = 16;

    /// The endpoint is the full Responses URL, including /responses.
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
            prompt_cache_key: None,
        })
    }

    pub fn with_stream_idle_timeout(mut self, timeout: Duration) -> Self {
        self.http.idle_timeout = timeout;
        self
    }

    pub fn with_prompt_cache_key(mut self, key: impl Into<String>) -> Self {
        self.prompt_cache_key = Some(key.into());
        self
    }

    pub fn with_attempt_effort_fallback(mut self) -> Self {
        self.http.enable_attempt_effort_fallback();
        self
    }
}

#[async_trait]
impl Provider for OpenAiResponses {
    fn min_output_tokens(&self) -> u32 {
        Self::MIN_OUTPUT_TOKENS
    }

    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        if request.model.provider() != self.provider {
            return Err(invalid("Model belongs to a different provider"));
        }
        if request.max_output_tokens < Self::MIN_OUTPUT_TOKENS {
            return Err(invalid(
                "Responses requires max_output_tokens of at least 16",
            ));
        }
        let mut input = Vec::new();
        for message in request.messages {
            match message {
                Message::System(text) => input.push(json!({"role":"system","content":text})),
                Message::User(text) => input.push(json!({"role":"user","content":text})),
                Message::Tool { call_id, content } => input.push(json!({
                    "type":"function_call_output","call_id":call_id,"output":content
                })),
                Message::Assistant {
                    text,
                    calls,
                    replay,
                    ..
                } => {
                    if let Some(items) = replay.as_ref().and_then(|replay| {
                        replay.items(WireFormat::Responses, request.model, calls)
                    }) {
                        input.extend(items);
                    } else {
                        if !text.is_empty() {
                            input.push(json!({"role":"assistant","content":text}));
                        }
                        input.extend(calls.iter().map(|call| {
                            json!({
                                "type":"function_call","call_id":call.id,"name":call.name,
                                "arguments":call.arguments
                            })
                        }));
                    }
                }
            }
        }
        let mut body = json!({
            "model":request.model.model(),"input":input,"stream":true,
            "store":false,"include":["reasoning.encrypted_content"],
            "max_output_tokens":request.max_output_tokens
        });
        if let Some(key) = &self.prompt_cache_key {
            body["prompt_cache_key"] = json!(key);
        }
        if !request.tools.is_empty() {
            body["tools"] = json!(request
                .tools
                .iter()
                .map(|tool| json!({
                    "type":"function","name":tool.name,"description":tool.description,
                    "parameters":tool.parameters,"strict":false
                }))
                .collect::<Vec<_>>());
        }
        if let Some(effort) = request.reasoning_effort {
            body["reasoning"] = json!({"effort":effort});
        }
        match request.tool_choice {
            ToolChoice::Auto => {}
            ToolChoice::Required => body["tool_choice"] = json!("required"),
            ToolChoice::Named(name) => {
                body["tool_choice"] = json!({"type":"function","name":name});
            }
        }
        self.http
            .open::<ResponsesEvents>(body, cancel, request, "reasoning")
            .await
    }
}

#[derive(Default)]
struct Item {
    value: Value,
    arguments: String,
    done: bool,
}

#[derive(Default)]
struct ResponsesEvents {
    items: BTreeMap<u64, Item>,
    refusals: BTreeSet<(u64, u64)>,
    usage: Option<Usage>,
    finish: Option<Finish>,
}

impl ResponsesEvents {
    fn finish_refusal(&mut self, index: (u64, u64), text: &Value, output: &mut VecDeque<Chunk>) {
        if self.refusals.insert(index) {
            if let Some(text) = text.as_str().filter(|text| !text.is_empty()) {
                output.push_back(Chunk::Text(text.to_owned()));
            }
        }
    }

    fn finish_message(&mut self, index: u64, item: &Value, output: &mut VecDeque<Chunk>) {
        if item["type"] == "message" {
            if let Some(content) = item["content"].as_array() {
                for (part_index, part) in content.iter().enumerate() {
                    if part["type"] == "refusal" {
                        self.finish_refusal((index, part_index as u64), &part["refusal"], output);
                    }
                }
            }
        }
    }
}

impl Events for ResponsesEvents {
    fn frame(&mut self, data: &str, output: &mut VecDeque<Chunk>) -> Result<bool, DecodeError> {
        let mut event: Value = crate::json::value(data).map_err(DecodeError::sse_json)?;
        match wire_str(&event, "type")? {
            "response.output_item.added" => {
                let index = wire_index(&event, "output_index")?;
                if self.items.contains_key(&index) {
                    return Err(invalid("Duplicate Responses output item").into());
                }
                let value = event["item"].take();
                let arguments = value["arguments"].as_str().unwrap_or_default().to_owned();
                self.items.insert(
                    index,
                    Item {
                        value,
                        arguments,
                        done: false,
                    },
                );
            }
            "response.function_call_arguments.delta" | "response.function_call_arguments.done" => {
                let item = self
                    .items
                    .get_mut(&wire_index(&event, "output_index")?)
                    .filter(|item| !item.done && item.value["type"] == "function_call")
                    .ok_or_else(|| invalid("Responses function call item is not open"))?;
                if event["type"] == "response.function_call_arguments.delta" {
                    item.arguments.push_str(wire_str(&event, "delta")?);
                } else {
                    item.arguments = wire_str(&event, "arguments")?.to_owned();
                }
            }
            "response.output_item.done" => {
                let index = wire_index(&event, "output_index")?;
                self.finish_message(index, &event["item"], output);
                let item = self.items.entry(index).or_default();
                if item.done {
                    return Err(invalid("Duplicate Responses output item completion").into());
                }
                let mut value = event["item"].take();
                if !item.value.is_null()
                    && (item.value["type"] == "function_call" || value["type"] == "function_call")
                    && ["type", "id", "call_id", "name"]
                        .iter()
                        .any(|&field| item.value[field] != value[field])
                {
                    return Err(invalid("Responses function call metadata changed").into());
                }
                if value["type"] == "function_call" && value["arguments"].is_null() {
                    value["arguments"] = Value::String(std::mem::take(&mut item.arguments));
                }
                item.value = value;
                item.done = true;
            }
            "response.output_text.delta" => {
                output.push_back(Chunk::Text(wire_str(&event, "delta")?.to_owned()));
            }
            "response.refusal.delta" | "response.refusal.done" => {
                let index = (
                    wire_index(&event, "output_index")?,
                    wire_index(&event, "content_index")?,
                );
                if event["type"] == "response.refusal.delta" {
                    let delta = wire_str(&event, "delta")?;
                    if !delta.is_empty() {
                        self.refusals.insert(index);
                        output.push_back(Chunk::Text(delta.to_owned()));
                    }
                } else {
                    self.finish_refusal(index, &event["refusal"], output);
                }
            }
            "response.reasoning_summary_text.delta" => {
                output.push_back(Chunk::Reasoning(wire_str(&event, "delta")?.to_owned()));
            }
            "response.completed" | "response.incomplete" => {
                let response = &event["response"];
                if !response.is_object() {
                    return Err(invalid("Missing terminal Responses object").into());
                }
                self.usage = parse_usage(&response["usage"]);
                self.finish = Some(if event["type"] == "response.completed" {
                    if let Some(items) = response["output"].as_array() {
                        for (index, item) in items.iter().enumerate() {
                            self.finish_message(index as u64, item, output);
                        }
                    }
                    if self.refusals.is_empty() {
                        Finish::Stop
                    } else {
                        Finish::Filtered
                    }
                } else {
                    match response["incomplete_details"]["reason"].as_str() {
                        Some("max_output_tokens") => Finish::Length,
                        Some("content_filter") => Finish::Filtered,
                        _ => return Err(invalid("Unknown Responses incomplete reason").into()),
                    }
                });
                return Ok(true);
            }
            "response.failed" | "error" => {
                let error = if event["type"] == "response.failed" {
                    &event["response"]["error"]
                } else if event["error"].is_object() {
                    &event["error"]
                } else {
                    &event
                };
                return Err(DecodeError::remote(error));
            }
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
                "Responses stream ended without a terminal event",
            ));
        }
        let mut finish = self
            .finish
            .ok_or_else(|| invalid("Missing Responses finish status"))?;
        let mut calls = Vec::new();
        let mut items = Vec::new();
        if finish == Finish::Stop {
            if self.items.values().any(|item| !item.done) {
                return Err(invalid("Responses stream ended with an open output item"));
            }
            for item in std::mem::take(&mut self.items).into_values() {
                match wire_str(&item.value, "type")? {
                    "function_call" => calls.push(ToolCall {
                        id: wire_str(&item.value, "call_id")?.to_owned(),
                        name: wire_str(&item.value, "name")?.to_owned(),
                        arguments: wire_str(&item.value, "arguments")?.to_owned(),
                    }),
                    "message" => {}
                    "reasoning"
                        if item.value["encrypted_content"]
                            .as_str()
                            .is_some_and(|s| !s.is_empty()) => {}
                    _ => continue,
                }
                items.push(item.value);
            }
            if !calls.is_empty() {
                finish = Finish::ToolCalls;
            }
        }
        emit_items(
            output,
            finish,
            self.usage,
            calls,
            Replay {
                format: WireFormat::Responses,
                model: model.clone(),
                items,
            },
        )
    }
}

fn parse_usage(usage: &Value) -> Option<Usage> {
    usage["input_tokens"]
        .as_u64()
        .zip(usage["output_tokens"].as_u64())
        .map(|(prompt_tokens, completion_tokens)| Usage {
            prompt_tokens,
            completion_tokens,
            cache_read_tokens: usage["input_tokens_details"]["cached_tokens"]
                .as_u64()
                .unwrap_or(0),
            cache_creation_tokens: 0,
            reasoning_tokens: usage["output_tokens_details"]["reasoning_tokens"].as_u64(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::http::tests::check_decoding_across_partitions;

    #[test]
    fn responses_fixture_decodes_across_arbitrary_partitions() {
        let chunks = check_decoding_across_partitions::<ResponsesEvents>(include_bytes!(
            "../../tests/fixtures/providers/openai-responses.sse"
        ));
        assert_eq!(chunks[0], Chunk::Reasoning("Lire le mémo.".into()));
        assert!(matches!(&chunks[1], Chunk::ToolCall(call)
            if call.id == "call_response" && call.arguments == r#"{"path":"mémo.txt"}"#));
        assert!(matches!(&chunks[2], Chunk::Replay(_)));
        assert_eq!(
            chunks[3],
            Chunk::End {
                finish: Finish::ToolCalls,
                usage: Some(Usage {
                    prompt_tokens: 1260,
                    completion_tokens: 21,
                    cache_read_tokens: 1024,
                    cache_creation_tokens: 0,
                    reasoning_tokens: Some(8),
                })
            }
        );
    }

    #[test]
    fn responses_rejects_changed_tool_call_metadata() {
        let mut events = ResponsesEvents::default();
        let mut output = VecDeque::new();
        let added = json!({
            "type":"response.output_item.added","output_index":0,
            "item":{"type":"function_call","id":"fc_1","call_id":"fixture-key","name":"read","arguments":""}
        });
        let done = json!({
            "type":"response.output_item.done","output_index":0,
            "item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"read","arguments":"{}"}
        });
        assert!(events.frame(&added.to_string(), &mut output).is_ok());
        assert!(events.frame(&done.to_string(), &mut output).is_err());
        assert!(output.is_empty());
    }
}
