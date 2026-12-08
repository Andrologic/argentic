use std::{
    collections::{BTreeMap, VecDeque},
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
    arguments_done: bool,
}

#[derive(Default)]
struct TextPart {
    text: String,
    refusal: bool,
    done: bool,
}

#[derive(Default)]
struct ResponsesEvents {
    items: BTreeMap<u64, Item>,
    text: BTreeMap<(u64, u64), TextPart>,
    last_text: Option<(u64, u64)>,
    usage: Option<Usage>,
    finish: Option<Finish>,
}

impl ResponsesEvents {
    fn text(
        &mut self,
        index: (u64, u64),
        refusal: bool,
        value: &str,
        done: bool,
        output: &mut VecDeque<Chunk>,
    ) -> Result<(), ProviderError> {
        let part = self.text.entry(index).or_insert_with(|| TextPart {
            refusal,
            ..TextPart::default()
        });
        if part.refusal != refusal || (part.done && !done) {
            return Err(invalid("Responses text part changed after completion"));
        }
        if done
            && !refusal
            && !part.text.is_empty()
            && part.text != value
            && part.text.trim_end() == value.trim_end()
        {
            if !part.done {
                tracing::warn!(
                    "Responses completion differed from streamed text in trailing whitespace"
                );
            }
            part.done = true;
            return Ok(());
        }
        if part.done && part.text != value {
            return Err(invalid("Responses text part changed after completion"));
        }
        let suffix = if done {
            value
                .strip_prefix(&part.text)
                .ok_or_else(|| invalid("Responses text snapshot disagrees with streamed text"))?
        } else {
            value
        };
        if !suffix.is_empty() {
            if self.last_text.is_some_and(|last| last > index) {
                return Err(invalid("Responses text arrived out of order"));
            }
            self.last_text = Some(index);
            part.text.push_str(suffix);
            output.push_back(Chunk::Text(suffix.to_owned()));
        }
        part.done = done;
        Ok(())
    }

    fn finish_item(
        &mut self,
        index: u64,
        mut value: Value,
        snapshot: bool,
        output: &mut VecDeque<Chunk>,
    ) -> Result<(), ProviderError> {
        let item = self.items.entry(index).or_default();
        if item.done && !snapshot {
            return Err(invalid("Duplicate Responses output item completion"));
        }
        let kind = wire_str(&value, "type")?;
        if !item.value.is_null()
            && ["type", "id", "call_id", "name"]
                .iter()
                .any(|&field| !item.value[field].is_null() && item.value[field] != value[field])
        {
            return Err(invalid("Responses output item metadata changed"));
        }
        if kind == "function_call" {
            if value["arguments"].is_null() && !snapshot {
                value["arguments"] = Value::String(item.arguments.clone());
            }
            let arguments = wire_str(&value, "arguments")?;
            if !arguments.starts_with(&item.arguments)
                || (item.arguments_done && arguments != item.arguments)
                || (item.done && item.value["arguments"] != arguments)
            {
                return Err(invalid(
                    "Responses tool snapshot disagrees with streamed arguments",
                ));
            }
        } else if !item.arguments.is_empty() || item.arguments_done {
            return Err(invalid(
                "Responses tool snapshot changed the streamed item type",
            ));
        }
        item.value = value;
        item.done = true;
        self.finish_item_text(index, output)
    }

    fn finish_item_text(
        &mut self,
        index: u64,
        output: &mut VecDeque<Chunk>,
    ) -> Result<(), ProviderError> {
        let item = &self.items[&index].value;
        let mut parts = BTreeMap::new();
        if item["type"] == "message" {
            let content = item["content"]
                .as_array()
                .ok_or_else(|| invalid("Missing Responses message content"))?;
            for (part_index, part) in content.iter().enumerate() {
                let (refusal, field) = match wire_str(part, "type")? {
                    "refusal" => (true, "refusal"),
                    "output_text" => (false, "text"),
                    _ => continue,
                };
                parts.insert(
                    part_index as u64,
                    (refusal, wire_str(part, field)?.to_owned()),
                );
            }
        }
        if self
            .text
            .range((index, 0)..=(index, u64::MAX))
            .any(|((_, part), _)| !parts.contains_key(part))
        {
            return Err(invalid("Responses snapshot omitted a streamed text part"));
        }
        for (part, (refusal, value)) in parts {
            let part_index = (index, part);
            self.text(part_index, refusal, &value, true, output)?;
            let text = &self.text[&part_index].text;
            if text != &value {
                if let Some(item) = self.items.get_mut(&index) {
                    item.value["content"][part as usize]["text"] = Value::String(text.clone());
                }
            }
        }
        Ok(())
    }
}

impl Events for ResponsesEvents {
    fn frame(&mut self, data: &str, output: &mut VecDeque<Chunk>) -> Result<bool, DecodeError> {
        let mut event: Value = crate::json::value(data).map_err(DecodeError::sse_json)?;
        match wire_str(&event, "type")? {
            "response.output_item.added" => {
                let index = wire_index(&event, "output_index")?;
                let item = self.items.entry(index).or_default();
                if item.done || !item.value.is_null() {
                    return Err(invalid("Duplicate Responses output item").into());
                }
                let value = event["item"].take();
                let initial = value["arguments"].as_str().unwrap_or_default();
                if item.arguments.is_empty() && !item.arguments_done {
                    item.arguments = initial.to_owned();
                } else if value["type"] != "function_call" || !item.arguments.starts_with(initial) {
                    return Err(
                        invalid("Responses output item disagrees with streamed arguments").into(),
                    );
                }
                item.value = value;
            }
            "response.function_call_arguments.delta" | "response.function_call_arguments.done" => {
                let item = self
                    .items
                    .entry(wire_index(&event, "output_index")?)
                    .or_default();
                if item.done || (!item.value.is_null() && item.value["type"] != "function_call") {
                    return Err(invalid("Responses function call item is not open").into());
                }
                if event["type"] == "response.function_call_arguments.delta" {
                    if item.arguments_done {
                        return Err(invalid("Responses arguments arrived after completion").into());
                    }
                    item.arguments.push_str(wire_str(&event, "delta")?);
                } else {
                    let arguments = wire_str(&event, "arguments")?;
                    if !arguments.starts_with(&item.arguments)
                        || (item.arguments_done && arguments != item.arguments)
                    {
                        return Err(invalid("Responses function arguments changed").into());
                    }
                    item.arguments = arguments.to_owned();
                    item.arguments_done = true;
                }
            }
            "response.output_item.done" => {
                let index = wire_index(&event, "output_index")?;
                self.finish_item(index, event["item"].take(), false, output)?;
            }
            kind @ ("response.output_text.delta"
            | "response.output_text.done"
            | "response.refusal.delta"
            | "response.refusal.done") => {
                let index = (
                    wire_index(&event, "output_index")?,
                    if event.get("content_index").is_some() {
                        wire_index(&event, "content_index")?
                    } else {
                        0
                    },
                );
                let refusal = kind.starts_with("response.refusal");
                let done = kind.ends_with(".done");
                let field = if !done {
                    "delta"
                } else if refusal {
                    "refusal"
                } else {
                    "text"
                };
                self.text(index, refusal, wire_str(&event, field)?, done, output)?;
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
                if let Some(snapshot) = response.get("output") {
                    let items = snapshot
                        .as_array()
                        .ok_or_else(|| invalid("Invalid terminal Responses output"))?;
                    let count = items.len() as u64;
                    if self.items.keys().any(|&index| index >= count)
                        || self.text.keys().any(|&(index, _)| index >= count)
                    {
                        return Err(
                            invalid("Responses terminal output omitted a streamed item").into()
                        );
                    }
                    for (index, item) in items.iter().enumerate() {
                        self.finish_item(index as u64, item.clone(), true, output)?;
                    }
                }
                self.finish = Some(if event["type"] == "response.completed" {
                    if self.text.values().any(|part| part.refusal) {
                        Finish::Filtered
                    } else {
                        Finish::Stop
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
    fn terminal_only_text_is_a_completed_reply() {
        let chunks = check_decoding_across_partitions::<ResponsesEvents>(br#"data: {"type":"response.completed","response":{"output":[{"type":"message","content":[{"type":"output_text","text":"Hello"}]}]}}

"#);
        assert!(
            matches!(chunks.as_slice(), [Chunk::Text(text), Chunk::Replay(_),
            Chunk::End { finish: Finish::Stop, .. }] if text == "Hello")
        );
    }

    #[test]
    fn local_responses_text_fixtures_keep_streamed_whitespace_in_output_and_replay() {
        for (fixture, expected_chunks, text) in [
            (
                include_bytes!("../../tests/fixtures/providers/lm-studio-responses-text.sse")
                    .as_slice(),
                vec![Chunk::Text("Hello".into()), Chunk::Text("\n".into())],
                "Hello\n",
            ),
            (
                include_bytes!("../../tests/fixtures/providers/ollama-responses-text.sse")
                    .as_slice(),
                vec![
                    Chunk::Text("Hel".into()),
                    Chunk::Reasoning("Checking the answer.".into()),
                    Chunk::Text("lo".into()),
                ],
                "Hello",
            ),
        ] {
            let chunks = check_decoding_across_partitions::<ResponsesEvents>(fixture);
            assert_eq!(chunks[..expected_chunks.len()], expected_chunks);
            assert!(matches!(
                &chunks[expected_chunks.len()..],
                [Chunk::Replay(replay), Chunk::End { finish: Finish::Stop, .. }]
                if replay.items[0]["content"][0]["text"] == text
            ));
        }
    }

    #[test]
    fn terminal_snapshot_recovers_text_and_calls_once() {
        let added = json!({
            "type":"response.output_item.added", "output_index":0,
            "item":{"type":"message","id":"msg","content":[]}
        });
        let delta = json!({
            "type":"response.output_text.delta", "output_index":0, "content_index":0,
            "delta":"Hel"
        });
        let done = json!({
            "type":"response.output_text.done", "output_index":0, "content_index":0,
            "text":"Hello"
        });
        let terminal = json!({
            "type":"response.completed", "response":{"output":[
                {"type":"message","id":"msg","content":[{"type":"output_text","text":"Hello"}]},
                {"type":"function_call","id":"fc","call_id":"call_1","name":"read","arguments":"{\"path\":\"README.md\"}"}
            ]}
        });
        let arguments = json!({
            "type":"response.function_call_arguments.delta", "output_index":1,
            "delta":"{"
        });
        for (events, text) in [
            (vec![&terminal], vec!["Hello"]),
            (
                vec![&added, &delta, &arguments, &terminal],
                vec!["Hel", "lo"],
            ),
            (vec![&added, &delta, &done, &terminal], vec!["Hel", "lo"]),
        ] {
            let stream: String = events
                .iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect();
            let chunks = check_decoding_across_partitions::<ResponsesEvents>(stream.as_bytes());
            assert_eq!(
                chunks[..text.len()],
                text.into_iter()
                    .map(|part| Chunk::Text(part.into()))
                    .collect::<Vec<_>>()
            );
            assert!(matches!(&chunks[chunks.len()-3], Chunk::ToolCall(call)
                    if call.id == "call_1" && call.name == "read"
                    && call.arguments == r#"{"path":"README.md"}"#));
            assert!(matches!(&chunks[chunks.len() - 2], Chunk::Replay(_)));
            assert!(matches!(
                &chunks[chunks.len() - 1],
                Chunk::End {
                    finish: Finish::ToolCalls,
                    ..
                }
            ));
        }
    }

    #[test]
    fn terminal_snapshot_rejects_omitted_and_changed_text() {
        let delta = json!({
            "type":"response.output_text.delta", "output_index":0, "content_index":0, "delta":"Hello"
        });
        for parts in [json!([]), json!([{"type":"output_text","text":"Goodbye"}])] {
            let terminal = json!({
                "type":"response.completed",
                "response":{"output":[{"type":"message","content":parts}]}
            });
            let mut events = ResponsesEvents::default();
            let mut chunks = VecDeque::new();
            assert!(events.frame(&delta.to_string(), &mut chunks).is_ok());
            assert!(matches!(
                events.frame(&terminal.to_string(), &mut chunks),
                Err(DecodeError::Public(ProviderError::Invalid(_)))
            ));
        }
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
