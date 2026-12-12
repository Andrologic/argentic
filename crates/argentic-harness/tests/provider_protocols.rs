use std::{
    collections::VecDeque,
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};

use argentic_harness::{
    config::Settings,
    policy::{Preset, ReadPolicy},
    providers::{
        reasoning_capability, AnthropicMessages, ChatCompletions, Chunk, DeliveryProgress,
        DeliveryStatus, Finish, Message, OpenAiResponses, Provider, ProviderError, ReasoningReplay,
        Request, ToolCall, ToolDefinition, TurnLimits, Usage,
    },
    r#loop::{Failure, Harness, Steer, Work},
    tools::Registry,
};
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::post,
    Json, Router,
};
use futures::{stream, StreamExt, TryStreamExt};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
enum Protocol {
    Messages,
    Responses,
}

impl Protocol {
    fn path(self) -> &'static str {
        match self {
            Self::Messages => "/v1/messages",
            Self::Responses => "/v1/responses",
        }
    }

    fn model(self) -> &'static str {
        match self {
            Self::Messages => "fixture/claude-sonnet-4-6#variant",
            Self::Responses => "fixture/gpt-5.4#variant",
        }
    }

    fn events(self, events: impl IntoIterator<Item = Value>) -> String {
        events
            .into_iter()
            .map(|event| {
                format!(
                    "event: {}\r\ndata: {event}\r\n\r\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect()
    }

    fn text(self) -> Vec<Value> {
        match self {
            Self::Messages => Self::messages_start()
                .into_iter()
                .chain(Self::messages_text(0))
                .collect(),
            Self::Responses => vec![
                json!({"type":"response.created","response":{"id":"resp_1","status":"in_progress","output":[]}}),
                json!({"type":"response.output_item.added","output_index":0,
                    "item":{"type":"message","id":"msg_1","role":"assistant","status":"in_progress","content":[]}}),
                json!({"type":"response.output_text.delta","output_index":0,"item_id":"msg_1","content_index":0,"delta":"café"}),
                json!({"type":"response.output_item.done","output_index":0,
                    "item":{"type":"message","id":"msg_1","role":"assistant","status":"completed",
                        "content":[{"type":"output_text","text":"café","annotations":[]}]}}),
            ],
        }
    }

    fn messages_start() -> [Value; 2] {
        [
            json!({"type":"message_start","message":{"id":"msg_1","content":[],"usage":{
                "input_tokens":11,"output_tokens":1,"cache_creation_input_tokens":3,"cache_read_input_tokens":5}}}),
            json!({"type":"ping"}),
        ]
    }

    fn messages_text(index: u64) -> [Value; 3] {
        [
            json!({"type":"content_block_start","index":index,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":index,"delta":{"type":"text_delta","text":"café"}}),
            json!({"type":"content_block_stop","index":index}),
        ]
    }

    fn end(self, tools: bool) -> Vec<Value> {
        match self {
            Self::Messages => vec![
                json!({"type":"message_delta","delta":{"stop_reason":if tools {"tool_use"} else {"end_turn"},"stop_sequence":null},"usage":{"output_tokens":7}}),
                json!({"type":"message_stop"}),
            ],
            Self::Responses => vec![
                json!({"type":"response.completed","response":{"id":"resp_1","status":"completed","usage":{
                    "input_tokens":19,"output_tokens":7,"input_tokens_details":{"cached_tokens":5}}}}),
            ],
        }
    }

    fn success(self) -> Response {
        sse(self.events(self.text().into_iter().chain(self.end(false))))
    }

    fn failure(self) -> Value {
        match self {
            Self::Messages => {
                json!({"type":"error","error":{"type":"overloaded_error","message":"private-response"}})
            }
            Self::Responses => json!({"type":"response.failed","response":{"status":"failed",
                "error":{"code":"server_error","message":"private-response"}}}),
        }
    }

    fn reasoning(self) -> Value {
        match self {
            Self::Messages => {
                json!({"type":"thinking","thinking":"plan","signature":"c2lnbmVkLys="})
            }
            Self::Responses => json!({"type":"reasoning","id":"rs_1",
                "summary":[{"type":"summary_text","text":"plan"}],"encrypted_content":"private-encrypted"}),
        }
    }

    fn tool_turn(self) -> Response {
        let (mut events, first_tool_index) = match self {
            Self::Messages => {
                let mut events = Vec::from(Self::messages_start());
                events.extend([
                    json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"plan"}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"c2lnbmVk"}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"Lys="}}),
                    json!({"type":"content_block_stop","index":0}),
                    json!({"type":"content_block_start","index":1,"content_block":{"type":"redacted_thinking","data":"AAE+/w=="}}),
                    json!({"type":"content_block_stop","index":1}),
                ]);
                events.extend(Self::messages_text(2));
                (events, 3)
            }
            Self::Responses => {
                let mut events = self.text();
                events.extend([
                    json!({"type":"response.output_item.added","output_index":1,
                        "item":{"type":"reasoning","id":"rs_1","summary":[],"encrypted_content":null}}),
                    json!({"type":"response.reasoning_summary_text.delta","output_index":1,
                        "item_id":"rs_1","summary_index":0,"delta":"plan"}),
                    json!({"type":"response.output_item.done","output_index":1,"item":self.reasoning()}),
                ]);
                (events, 2)
            }
        };
        for (index, id) in [
            (first_tool_index, "call_1"),
            (first_tool_index + 1, "call_2"),
        ] {
            events.extend(match self {
                Self::Messages => vec![
                    json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":id,"name":"read","input":{}}}),
                    json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":"{\"path\":"}}),
                    json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":"\"memo.txt\"}"}}),
                    json!({"type":"content_block_stop","index":index}),
                ],
                Self::Responses => vec![
                    json!({"type":"response.output_item.added","output_index":index,
                        "item":{"type":"function_call","id":format!("fc_{index}"),"call_id":id,"name":"read","arguments":"","status":"in_progress"}}),
                    json!({"type":"response.function_call_arguments.delta","output_index":index,"delta":"{\"path\":"}),
                    json!({"type":"response.function_call_arguments.delta","output_index":index,"delta":"\"memo.txt\"}"}),
                    json!({"type":"response.function_call_arguments.done","output_index":index,"name":"read","arguments":"{\"path\":\"memo.txt\"}"}),
                    json!({"type":"response.output_item.done","output_index":index,
                        "item":{"type":"function_call","id":format!("fc_{index}"),"call_id":id,"name":"read","arguments":"{\"path\":\"memo.txt\"}","status":"completed"}}),
                ],
            });
        }
        sse(self.events(events.into_iter().chain(self.end(true))))
    }
}

fn fragments(data: String) -> impl futures::Stream<Item = Result<Bytes, Infallible>> {
    // Split CRLF and the UTF-8 bytes in "café", independently of event boundaries.
    let bytes = Bytes::from(data);
    stream::iter(
        (0..bytes.len())
            .step_by(3)
            .map(move |start| Ok(bytes.slice(start..(start + 3).min(bytes.len())))),
    )
}

fn sse(data: String) -> Response {
    let mut response = Response::new(Body::from_stream(fragments(data)));
    response
        .headers_mut()
        .insert("content-type", "text/event-stream".parse().unwrap());
    response
}

type Requests = Arc<Mutex<Vec<(HeaderMap, Value, tokio::time::Instant)>>>;
type Script = Arc<Mutex<VecDeque<Response>>>;

struct Mock {
    provider: Arc<dyn Provider>,
    requests: Requests,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Mock {
    async fn start(protocol: Protocol, replies: Vec<Response>) -> Self {
        Self::start_at(protocol.path(), replies, |url| match protocol {
            Protocol::Messages => Arc::new(
                AnthropicMessages::new("fixture", url, Some("fixture-key"))
                    .unwrap()
                    .with_attempt_effort_fallback(),
            ),
            Protocol::Responses => Arc::new(
                OpenAiResponses::new("fixture", url, Some("fixture-key"))
                    .unwrap()
                    .with_attempt_effort_fallback(),
            ),
        })
        .await
    }

    async fn start_at(
        path: &str,
        replies: Vec<Response>,
        provider: impl FnOnce(reqwest::Url) -> Arc<dyn Provider>,
    ) -> Self {
        async fn send(
            State((requests, replies)): State<(Requests, Script)>,
            headers: HeaderMap,
            Json(body): Json<Value>,
        ) -> Response {
            requests
                .lock()
                .unwrap()
                .push((headers, body, tokio::time::Instant::now()));
            replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected request")
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}{path}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let requests = Requests::default();
        let app = Router::new()
            .route(path, post(send))
            .with_state((requests.clone(), Arc::new(Mutex::new(replies.into()))));
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            provider: provider(url),
            requests,
            task,
        }
    }
}

async fn run(
    mock: &Mock,
    protocol: Protocol,
    messages: &[Message],
    tools: &[ToolDefinition],
) -> Vec<Chunk> {
    mock.provider
        .stream(
            Request {
                model: &protocol.model().parse().unwrap(),
                messages,
                tools,
                tool_choice: Default::default(),
                tool_choice_rejected: None,
                max_output_tokens: 4096,
                reasoning_effort: Some("medium"),
                delivery: DeliveryProgress::default(),
                limits: TurnLimits::default(),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

#[tokio::test]
async fn messages_does_not_report_provisional_output_as_final_usage() {
    let protocol = Protocol::Messages;
    for intermediate in [false, true] {
        let mut frames = protocol.text();
        if intermediate {
            frames.push(json!({"type":"message_delta","delta":{},"usage":{"output_tokens":3}}));
        }
        let mut end = protocol.end(false);
        end[0].as_object_mut().unwrap().remove("usage");
        frames.extend(end);
        let mock = Mock::start(protocol, vec![sse(protocol.events(frames))]).await;
        let chunks = run(&mock, protocol, &[Message::User("Hi".into())], &[]).await;
        assert_eq!(
            chunks.last(),
            Some(&Chunk::End {
                finish: Finish::Stop,
                usage: None
            })
        );
    }
}

async fn round_trip(protocol: Protocol) {
    let mock = Mock::start(protocol, vec![protocol.tool_turn(), protocol.success()]).await;
    let mut history = vec![
        Message::System("stable".into()),
        Message::User("Read the memo".into()),
    ];
    let tools = vec![ToolDefinition {
        name: "read".into(),
        description: "Read a file".into(),
        parameters: json!({"type":"object","properties":{"path":{"type":"string"}}}),
    }];
    let chunks = run(&mock, protocol, &history, &tools).await;
    let text = Chunk::Text("café".into());
    let reasoning = Chunk::Reasoning("plan".into());
    let first_chunks = match protocol {
        Protocol::Messages => [reasoning, text],
        Protocol::Responses => [text, reasoning],
    };
    assert_eq!(chunks[..2], first_chunks);
    let calls = chunks[2..4]
        .iter()
        .map(|chunk| {
            let Chunk::ToolCall(call) = chunk else {
                panic!("{chunk:?}")
            };
            assert_eq!(call.arguments, "{\"path\":\"memo.txt\"}");
            call.clone()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        calls.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
        ["call_1", "call_2"]
    );
    let Chunk::Replay(replay) = &chunks[4] else {
        panic!("missing replay")
    };
    assert_eq!(format!("{replay:?}"), "Replay([redacted])");
    assert_eq!(
        chunks[5],
        Chunk::End {
            finish: Finish::ToolCalls,
            usage: Some(Usage {
                prompt_tokens: 19,
                completion_tokens: 7,
                cache_read_tokens: 5,
                cache_creation_tokens: if matches!(protocol, Protocol::Messages) {
                    3
                } else {
                    0
                },
                reasoning_tokens: None,
            }),
        }
    );
    history.push(Message::Assistant {
        text: "café".into(),
        reasoning: "plan".into(),
        calls: calls.clone(),
        replay: Some(replay.clone()),
    });
    history.extend(calls.into_iter().map(|call| Message::Tool {
        call_id: call.id,
        content: "memo".into(),
    }));
    history.push(Message::User("continue".into()));
    let next = run(&mock, protocol, &history, &tools).await;
    assert_eq!(next[0], Chunk::Text("café".into()));
    let requests = mock.requests.lock().unwrap();
    let (headers, first, _) = &requests[0];
    let (_, next, _) = &requests[1];
    match protocol {
        Protocol::Messages => {
            assert_eq!(headers["x-api-key"], "fixture-key");
            assert_eq!(headers["anthropic-version"], "2023-06-01");
            assert_eq!(first["model"], "claude-sonnet-4-6");
            assert_eq!(first["max_tokens"], 4096);
            assert_eq!(
                first["thinking"],
                json!({"type":"enabled","budget_tokens":2048})
            );
            assert_eq!(
                first["system"],
                json!([{"type":"text","text":"stable","cache_control":{"type":"ephemeral"}}])
            );
            assert_eq!(first["system"], next["system"]);
            assert_eq!(first["tools"][0]["input_schema"], tools[0].parameters);
            assert_eq!(first["messages"][0], next["messages"][0]);
            assert_eq!(
                first["messages"][0]["content"][0]["cache_control"],
                json!({"type":"ephemeral"})
            );
            assert_eq!(
                next["messages"][1]["content"],
                json!([
                    protocol.reasoning(),
                    {"type":"redacted_thinking","data":"AAE+/w=="},
                    {"type":"text","text":"café"},
                    {"type":"tool_use","id":"call_1","name":"read","input":{"path":"memo.txt"}},
                    {"type":"tool_use","id":"call_2","name":"read","input":{"path":"memo.txt"}}
                ])
            );
            assert_eq!(
                next["messages"][2]["content"],
                json!([
                    {"type":"tool_result","tool_use_id":"call_1","content":"memo"},
                    {"type":"tool_result","tool_use_id":"call_2","content":"memo"},
                    {"type":"text","text":"continue","cache_control":{"type":"ephemeral"}}
                ])
            );
        }
        Protocol::Responses => {
            assert_eq!(headers["authorization"], "Bearer fixture-key");
            assert_eq!(first["model"], "gpt-5.4");
            assert_eq!(first["max_output_tokens"], 4096);
            assert_eq!(first["store"], false);
            assert!(first.get("prompt_cache_key").is_none());
            assert!(first.get("previous_response_id").is_none());
            assert_eq!(first["include"], json!(["reasoning.encrypted_content"]));
            assert_eq!(first["reasoning"], json!({"effort":"medium"}));
            assert_eq!(
                first["input"][0],
                json!({"role":"system","content":"stable"})
            );
            assert_eq!(first["tools"][0]["parameters"], tools[0].parameters);
            assert_eq!(first["tools"][0]["type"], "function");
            assert_eq!(next["input"][3], protocol.reasoning());
            assert_eq!(next["input"][4]["call_id"], "call_1");
            assert_eq!(next["input"][4]["id"], "fc_2");
            assert_eq!(
                next["input"][7],
                json!({"type":"function_call_output","call_id":"call_2","output":"memo"})
            );
        }
    }
}

#[tokio::test]
async fn messages_round_trip() {
    round_trip(Protocol::Messages).await;
}

#[tokio::test]
async fn responses_round_trip() {
    round_trip(Protocol::Responses).await;
}

#[tokio::test]
async fn messages_cache_breakpoints_roll_and_can_be_disabled() {
    let protocol = Protocol::Messages;
    for enabled in [true, false] {
        let mock = Mock::start_at(protocol.path(), vec![protocol.success()], |url| {
            Arc::new(
                AnthropicMessages::new("fixture", url, None)
                    .unwrap()
                    .with_prompt_caching(enabled),
            )
        })
        .await;
        let mut history = vec![Message::System("stable".into())];
        for n in 0..5 {
            history.push(Message::User(format!("request {n}")));
            history.push(Message::Assistant {
                text: format!("response {n}"),
                reasoning: String::new(),
                calls: vec![],
                replay: None,
            });
        }
        run(&mock, protocol, &history, &[]).await;
        let requests = mock.requests.lock().unwrap();
        let body = &requests[0].1;
        let cached = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|message| {
                let block = &message["content"][0];
                block["cache_control"]
                    .is_object()
                    .then(|| block["text"].as_str().unwrap())
            })
            .collect::<Vec<_>>();
        assert_eq!(body["system"][0]["cache_control"].is_object(), enabled);
        assert_eq!(
            cached,
            if enabled {
                vec!["request 3", "request 4"]
            } else {
                vec![]
            }
        );
    }
}

#[tokio::test]
async fn responses_prompt_cache_key_keeps_stateless_requests() {
    let protocol = Protocol::Responses;
    let mock = Mock::start_at(protocol.path(), vec![protocol.success()], |url| {
        Arc::new(
            OpenAiResponses::new("fixture", url, None)
                .unwrap()
                .with_prompt_cache_key("shared-prefix"),
        )
    })
    .await;
    run(&mock, protocol, &[Message::User("Hi".into())], &[]).await;
    let requests = mock.requests.lock().unwrap();
    let body = &requests[0].1;
    assert_eq!(body["prompt_cache_key"], "shared-prefix");
    assert_eq!(body["store"], false);
    assert!(body.get("previous_response_id").is_none());
    assert_eq!(body["input"][0]["content"], "Hi");
}

#[tokio::test]
async fn chat_replays_the_configured_reasoning_field() {
    const PATH: &str = "/v1/chat/completions";
    for (mode, field) in [
        (ReasoningReplay::Off, None),
        (ReasoningReplay::ReasoningContent, Some("reasoning_content")),
        (ReasoningReplay::Reasoning, Some("reasoning")),
    ] {
        let fixture = include_str!("fixtures/providers/vllm.sse");
        let mock = Mock::start_at(
            PATH,
            vec![sse(fixture.into()), sse(fixture.into())],
            |url| {
                Arc::new(
                    ChatCompletions::new("fixture", url, None)
                        .unwrap()
                        .with_reasoning_replay(mode),
                )
            },
        )
        .await;
        let model = "fixture/Qwen/Qwen3-8B".parse().unwrap();
        let mut history = vec![Message::User("Read the memo".into())];
        for _ in 0..2 {
            let chunks: Vec<Chunk> = mock
                .provider
                .stream(
                    Request {
                        model: &model,
                        messages: &history,
                        tools: &[],
                        reasoning_effort: None,
                        tool_choice: Default::default(),
                        tool_choice_rejected: None,
                        max_output_tokens: 100,
                        delivery: Default::default(),
                        limits: Default::default(),
                    },
                    CancellationToken::new(),
                )
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let Chunk::Reasoning(reasoning) = &chunks[0] else {
                panic!("{chunks:?}")
            };
            let Chunk::ToolCall(call) = &chunks[1] else {
                panic!("{chunks:?}")
            };
            history.push(Message::Assistant {
                text: String::new(),
                reasoning: reasoning.clone(),
                calls: vec![call.clone()],
                replay: None,
            });
            history.push(Message::Tool {
                call_id: call.id.clone(),
                content: "memo".into(),
            });
            if history.len() == 3 {
                history.push(Message::Assistant {
                    text: "The memo is ready.".into(),
                    reasoning: String::new(),
                    calls: vec![],
                    replay: None,
                });
            }
        }
        let requests = mock.requests.lock().unwrap();
        let assistant = &requests[1].1["messages"][1];
        for key in ["reasoning", "reasoning_content"] {
            assert_eq!(
                assistant[key].as_str(),
                (field == Some(key)).then_some("Lire le mémo.")
            );
            assert!(requests[1].1["messages"][3].get(key).is_none());
        }
        assert_eq!(assistant["tool_calls"][0]["id"], "call_argentic_0");
        assert_eq!(
            requests[1].1["messages"][2]["tool_call_id"],
            "call_argentic_0"
        );
        assert!(
            matches!(&history[5], Message::Tool { call_id, .. } if call_id == "call_argentic_0_1")
        );
    }
}

fn http_error(status: u16, retry_after: Option<&str>, body: &'static str) -> Response {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    if let Some(value) = retry_after {
        response
            .headers_mut()
            .insert("retry-after", value.parse().unwrap());
    }
    response
}

#[tokio::test]
async fn compatible_context_errors_keep_their_typed_classification() {
    const PATH: &str = "/v1/chat/completions";
    let responses = [
        (
            400,
            r#"{"error":{"code":400,"type":"exceed_context_size_error","message":"request (5000 tokens) exceeds the available context size (4096 tokens)","n_prompt_tokens":5000,"n_ctx":4096}}"#,
        ),
        (
            500,
            r#"{"error":"Cannot truncate prompt with n_keep (6000) >= n_ctx (4096)"}"#,
        ),
        (
            400,
            r#"{"error":"input after truncation exceeds maximum context length"}"#,
        ),
        (
            400,
            r#"{"object":"error","type":"BadRequestError","message":"This model's maximum context length is 4096 tokens. However, you requested 5000 tokens.","code":400}"#,
        ),
        (
            400,
            r#"{"error":{"code":400,"message":"Provider returned error","metadata":{"raw":"This model's maximum context length is 4096 tokens. However, you requested 5000 tokens."}}}"#,
        ),
        (
            400,
            r#"{"message":"Prompt 5000 > 4096 maximum context length","type":"invalid_request_error","code":"invalid_request_prompt_too_long"}"#,
        ),
        (
            400,
            r#"{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"The input token count (5000) exceeds the maximum number of tokens allowed (4096)."}} "#,
        ),
        (413, "Request exceeds the context window"),
    ];
    let replies = responses.into_iter().map(|(status, body)| http_error(status, None, body))
        .chain([
            sse("data: {\"error\":{\"type\":\"server_error\",\"message\":\"Context size has been exceeded.\"}}\n\n".into()),
            http_error(413, None, "Request entity too large"),
        ]).collect();
    let mock = Mock::start_at(PATH, replies, |url| {
        Arc::new(ChatCompletions::new("fixture", url, None).unwrap())
    })
    .await;
    let model = "fixture/model".parse().unwrap();
    for i in 0..responses.len() + 2 {
        let response = mock
            .provider
            .stream(
                Request {
                    model: &model,
                    messages: &[],
                    tools: &[],
                    reasoning_effort: None,
                    tool_choice: Default::default(),
                    tool_choice_rejected: None,
                    max_output_tokens: 100,
                    delivery: Default::default(),
                    limits: Default::default(),
                },
                CancellationToken::new(),
            )
            .await;
        let error = match response {
            Ok(stream) => stream.try_collect::<Vec<_>>().await.unwrap_err(),
            Err(error) => error,
        };
        match i {
            0 | 1 | 3 | 4 => assert_eq!(
                error,
                ProviderError::ContextBudgetExceeded {
                    window: 4096,
                    input: match i {
                        0 => Some(5000),
                        1 => Some(6000),
                        _ => None,
                    },
                    requested: 100,
                },
                "fixture {i}"
            ),
            i if i <= responses.len() => {
                assert_eq!(error, ProviderError::ContextWindowExceeded, "fixture {i}");
            }
            _ => assert!(matches!(error, ProviderError::Http { status: 413, .. })),
        }
    }
    assert_eq!(mock.requests.lock().unwrap().len(), responses.len() + 2);
}

#[tokio::test]
async fn transient_body_failures_retry_only_until_the_first_chunk() {
    const PATH: &str = "/v1/chat/completions";
    const STARTED: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"started\"}}]}\n\n";
    const STOP: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let hanging = |text| {
        Response::new(Body::from_stream(
            stream::iter([Ok::<_, Infallible>(Bytes::from_static(text))]).chain(stream::pending()),
        ))
    };
    let reset = |text| {
        Response::new(Body::from_stream(
            stream::iter([Ok(Bytes::from_static(text))]).chain(stream::once(async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
            })),
        ))
    };
    let mock = Mock::start_at(
        PATH,
        vec![
            hanging(b": ping\n\n"),
            reset(b": ping\n\n"),
            sse(STOP.into()),
            hanging(STARTED.as_bytes()),
            reset(STARTED.as_bytes()),
        ],
        |url| {
            Arc::new(
                ChatCompletions::new("fixture", url, None)
                    .unwrap()
                    .with_stream_idle_timeout(Duration::from_millis(150)),
            )
        },
    )
    .await;
    let model = "fixture/model".parse().unwrap();
    let request = || Request {
        model: &model,
        messages: &[],
        tools: &[],
        reasoning_effort: None,
        tool_choice: Default::default(),
        tool_choice_rejected: None,
        max_output_tokens: 100,
        delivery: Default::default(),
        limits: TurnLimits {
            timeout: Duration::from_secs(8),
            ..TurnLimits::default()
        },
    };
    let complete = mock
        .provider
        .stream(request(), CancellationToken::new())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        complete,
        [
            Chunk::Text("ok".into()),
            Chunk::End {
                finish: Finish::Stop,
                usage: None
            }
        ]
    );
    for message in [
        "No response bytes before the idle timeout",
        "Connection lost while reading the response",
    ] {
        let mut stream = mock
            .provider
            .stream(request(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(stream.next().await, Some(Ok(Chunk::Text("started".into()))));
        assert_eq!(
            stream.next().await,
            Some(Err(ProviderError::Interrupted {
                retryable: true,
                message
            }))
        );
        assert_eq!(stream.next().await, None);
    }
    assert_eq!(mock.requests.lock().unwrap().len(), 5);
}

#[tokio::test]
async fn context_rejection_retries_once_with_smaller_history_and_preserves_steer() {
    for (protocol, error) in [
        (
            Protocol::Messages,
            Some(
                r#"{"error":{"type":"invalid_request_error","message":"prompt is too long: 12000 tokens"}}"#,
            ),
        ),
        (
            Protocol::Responses,
            Some(r#"{"error":{"code":"context_length_exceeded","message":"private response"}}"#),
        ),
        (
            Protocol::Messages,
            Some(
                r#"{"error":{"type":"invalid_request_error","message":"input length and `max_tokens` exceed context limit: 8192 + 4096 > 8192, decrease input length or `max_tokens` and try again"}}"#,
            ),
        ),
        (Protocol::Messages, None),
    ] {
        for succeeds in [true, false] {
            let rejection = || {
                if let Some(error) = error {
                    return http_error(400, None, error);
                }
                sse(protocol.events(protocol.text().into_iter().chain([
                    json!({"type":"message_delta","delta":{"stop_reason":"model_context_window_exceeded"},"usage":{"output_tokens":7}}),
                    json!({"type":"message_stop"}),
                ])))
            };
            let last = if succeeds {
                protocol.success()
            } else {
                rejection()
            };
            let mock = Mock::start(protocol, vec![protocol.success(), rejection(), last]).await;
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().canonicalize().unwrap();
            let policy =
                ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
            let registry = Registry::new(&[root], policy, json!(true)).unwrap();
            let settings = Settings::resolve(
                &json!({}),
                &json!({}),
                &json!({"maxTurns":2,"maxOutputTokens":4096,"compaction":{"keepRecentTurns":1}}),
            )
            .unwrap();
            let harness = Harness::new(mock.provider.clone(), Arc::new(registry), settings);
            let text = "prior tool output ".repeat(1200);
            let messages = vec![
                Message::User("Keep the mission.".into()),
                Message::Assistant {
                    text: String::new(),
                    reasoning: String::new(),
                    replay: None,
                    calls: vec![ToolCall {
                        id: "call_old".into(),
                        name: "read".into(),
                        arguments: "{}".into(),
                    }],
                },
                Message::Tool {
                    call_id: "call_old".into(),
                    content: text.clone(),
                },
            ];
            let (send, steer) = tokio::sync::mpsc::channel(1);
            let (consumed, receipt) = tokio::sync::oneshot::channel();
            send.try_send(Steer {
                id: "pending".into(),
                message: "Retain the steer".into(),
                reference: None,
                consumed,
            })
            .unwrap();
            let report = harness
                .run(
                    Work {
                        model: protocol.model().parse().unwrap(),
                        reasoning_effort: None,
                        messages,
                        submission_required: false,
                        max_corrections: 0,
                    },
                    &(),
                    steer,
                    CancellationToken::new(),
                )
                .await;
            if succeeds {
                assert_eq!(report.outcome.unwrap().text, "cafécafé");
            } else {
                assert!(matches!(
                    report.outcome,
                    Err(Failure::Provider(
                        ProviderError::ContextWindowExceeded
                            | ProviderError::ContextBudgetExceeded { .. }
                    ))
                ));
            }
            assert_eq!(receipt.await.is_ok(), succeeds || error.is_none());
            let requests = mock.requests.lock().unwrap();
            assert_eq!(requests.len(), 3);
            let rejected = requests[1].1.to_string();
            let retried = requests[2].1.to_string();
            assert!(rejected.contains(&text));
            assert!(!retried.contains(&text));
            assert!(retried.len() < rejected.len());
            assert!(retried.contains("Keep the mission."));
            assert!(retried.contains("call_old"));
            assert!(rejected.contains("Retain the steer"));
            assert!(retried.contains("Retain the steer"));
        }
    }
}

#[tokio::test]
async fn output_limit_rejection_retries_once_with_a_lower_ceiling() {
    let protocol = Protocol::Messages;
    for (message, expected, succeeds) in [
        (
            r#"{"error":{"message":"max_tokens must be less than 8,193"}}"#,
            8192,
            true,
        ),
        (
            r#"{"error":{"message":"max_tokens is too large for this model"}}"#,
            4096,
            true,
        ),
        (
            r#"{"error":{"message":"'max_tokens' or 'max_completion_tokens' is too large: 16384. This model's maximum context length is 4096 tokens."}}"#,
            4096,
            true,
        ),
        (
            r#"{"error":{"type":"invalid_request_error","message":"input length and `max_tokens` exceed context limit: 196000 + 16384 > 204798, decrease input length or `max_tokens` and try again"}}"#,
            8782,
            true,
        ),
        (
            r#"{"error":{"message":"max_tokens exceeds the maximum allowed value: 2048"}}"#,
            2048,
            false,
        ),
    ] {
        let rejection = || http_error(400, None, message);
        let mock = Mock::start(
            protocol,
            vec![
                rejection(),
                if succeeds {
                    protocol.tool_turn()
                } else {
                    rejection()
                },
                protocol.success(),
            ],
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
        let registry = Registry::new(&[root], policy, json!(true)).unwrap();
        let harness = Harness::new(
            mock.provider.clone(),
            Arc::new(registry),
            Settings::default(),
        );
        let (_, steer) = tokio::sync::mpsc::channel(1);
        let report = harness
            .run(
                Work {
                    model: protocol.model().parse().unwrap(),
                    reasoning_effort: None,
                    messages: vec![Message::User("Keep the mission.".into())],
                    submission_required: false,
                    max_corrections: 0,
                },
                &(),
                steer,
                CancellationToken::new(),
            )
            .await;
        if succeeds {
            assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        } else {
            assert!(matches!(
                report.outcome,
                Err(Failure::Provider(ProviderError::OutputLimitExceeded { .. }))
            ));
        }
        let requests = mock.requests.lock().unwrap();
        assert_eq!(requests.len(), if succeeds { 3 } else { 2 });
        assert_eq!(requests[0].1["max_tokens"], 16_384);
        assert_eq!(requests[1].1["max_tokens"], expected);
        if succeeds {
            // A model cap holds for the session. A cap derived from the
            // context the provider reported only applies to that retry.
            let window_limited = message.contains("exceed context limit");
            let next = if window_limited { 16_384 } else { expected };
            assert_eq!(requests[2].1["max_tokens"], next, "{message}");
        }
        assert_eq!(requests[0].1["messages"], requests[1].1["messages"]);
    }
}

#[tokio::test]
async fn local_context_rejections_retry_the_same_prompt_with_less_output() {
    const STOP: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    for (message, ceiling) in [
        (
            r#"{"object":"error","type":"BadRequestError","message":"'max_tokens' or 'max_completion_tokens' is too large: 16384. This model's maximum context length is 8192 tokens and your request has 500 input tokens (16384 > 8192 - 500).","code":400}"#,
            7676,
        ),
        (
            r#"{"object":"error","type":"BadRequestError","message":"This model's maximum context length is 16384 tokens. However, you requested 17384 tokens (1000 in the messages, 16384 in the completion). Please reduce the length of the messages or completion.","code":400}"#,
            15368,
        ),
        (
            r#"{"error":{"message":"Requested token count exceeds the model's maximum context length of 8192 tokens. You requested a total of 16884 tokens: 500 tokens from the input messages and 16384 tokens for the completion. Please reduce the number of tokens in the input messages or the completion to fit within the limit.","type":"invalid_request_error","code":400}}"#,
            7676,
        ),
        (
            r#"{"error":{"message":"This endpoint's maximum context length is 8192 tokens. However, you requested about 16884 tokens (500 of text input, 16384 in the output).","code":400}}"#,
            7676,
        ),
    ] {
        let mock = Mock::start_at(
            "/v1/chat/completions",
            vec![http_error(400, None, message), sse(STOP.into())],
            |url| Arc::new(ChatCompletions::new("fixture", url, None).unwrap()),
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
        let registry = Registry::new(&[root], policy, json!(true)).unwrap();
        let harness = Harness::new(
            mock.provider.clone(),
            Arc::new(registry),
            Settings::default(),
        );
        let (_, steer) = tokio::sync::mpsc::channel(1);
        let report = harness
            .run(
                Work {
                    model: "fixture/local".parse().unwrap(),
                    reasoning_effort: None,
                    messages: vec![Message::User("Keep the mission.".into())],
                    submission_required: false,
                    max_corrections: 0,
                },
                &(),
                steer,
                CancellationToken::new(),
            )
            .await;
        assert_eq!(report.outcome.unwrap().text, "ok");
        let requests = mock.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].1["max_completion_tokens"], 16_384);
        assert_eq!(requests[1].1["max_completion_tokens"], ceiling);
        assert_eq!(requests[0].1["messages"], requests[1].1["messages"]);
    }
}

/// The server refuses the named choice, then `required`, then accepts.
fn correction_replies(stop: impl Fn() -> Response, rejection: &'static str) -> Vec<Response> {
    vec![
        stop(),
        http_error(400, None, rejection),
        http_error(400, None, rejection),
        stop(),
        stop(),
    ]
}

fn tool_names(body: &Value) -> Vec<String> {
    body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| {
            tool["name"]
                .as_str()
                .or_else(|| tool["function"]["name"].as_str())
                .unwrap()
                .to_owned()
        })
        .collect()
}

async fn correction_turns(mock: &Mock, model: &str, effort: Option<&str>) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
    let registry = Registry::new(&[root], policy, json!({"type":"object"})).unwrap();
    let harness = Harness::new(
        mock.provider.clone(),
        Arc::new(registry),
        Settings::default(),
    );
    let (_, steer) = tokio::sync::mpsc::channel(1);
    let report = harness
        .run(
            Work {
                model: model.parse().unwrap(),
                reasoning_effort: effort.map(str::to_owned),
                messages: vec![Message::User("Submit a result".into())],
                submission_required: true,
                max_corrections: 2,
            },
            &(),
            steer,
            CancellationToken::new(),
        )
        .await;
    assert!(matches!(report.outcome, Err(Failure::OutputInvalid(_))));
}

fn assert_choice_fallback(mock: &Mock, named: Value, required: Value) {
    let requests = mock.requests.lock().unwrap();
    assert_eq!(requests.len(), 5);
    assert!(requests[0].1.get("tool_choice").is_none());
    assert_eq!(requests[1].1["tool_choice"], named);
    // A refused named choice becomes `required` over the result tool alone.
    assert_eq!(requests[2].1["tool_choice"], required);
    assert_eq!(tool_names(&requests[2].1), ["agsdl_submit_result"]);
    // A refused `required` drops the forced choice and restores every tool.
    let mut retry = requests[1].1.clone();
    retry.as_object_mut().unwrap().remove("tool_choice");
    assert_eq!(requests[3].1, retry);
    assert!(requests[4].1.get("tool_choice").is_none());
    assert!(tool_names(&requests[4].1).len() > 1);
    assert!(requests[4].1.to_string().contains("SUBMISSION_REQUIRED"));
}

#[tokio::test]
async fn chat_completions_forces_submission_and_falls_back() {
    let stop = || {
        sse(concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"text only\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    ).into())
    };
    let mock = Mock::start_at(
        "/v1/chat/completions",
        correction_replies(stop, r#"{"error":"Invalid tool_choice type: 'object'. Supported string values: none, auto, required"}"#),
        |url| Arc::new(ChatCompletions::new("fixture", url, None).unwrap()),
    )
    .await;
    correction_turns(&mock, "fixture/gpt-5.4", None).await;
    assert_choice_fallback(
        &mock,
        json!({"type":"function","function":{"name":"agsdl_submit_result"}}),
        json!("required"),
    );
}

/// LM Studio refuses object tool choices but accepts `required`.
#[tokio::test]
async fn chat_completions_named_rejection_keeps_required_over_the_result_tool() {
    let stop = || {
        sse(concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"text only\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    ).into())
    };
    let rejection = r#"{"error":"Invalid tool_choice type: 'object'. Supported string values: none, auto, required"}"#;
    let mock = Mock::start_at(
        "/v1/chat/completions",
        vec![stop(), http_error(400, None, rejection), stop(), stop()],
        |url| Arc::new(ChatCompletions::new("fixture", url, None).unwrap()),
    )
    .await;
    correction_turns(&mock, "fixture/gpt-5.4", None).await;
    let requests = mock.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    for request in &requests[2..] {
        assert_eq!(request.1["tool_choice"], "required");
        assert_eq!(tool_names(&request.1), ["agsdl_submit_result"]);
    }
}

/// `required` succeeds on the first correction, then a later correction
/// refuses it: the unconstrained retry must restore every tool.
#[tokio::test]
async fn chat_completions_later_required_rejection_restores_every_tool() {
    let stop = || {
        sse(concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"text only\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    ).into())
    };
    let named = r#"{"error":"Invalid tool_choice type: 'object'. Supported string values: none, auto, required"}"#;
    let required = r#"{"error":"tool_choice required is not supported"}"#;
    let mock = Mock::start_at(
        "/v1/chat/completions",
        vec![
            stop(),
            http_error(400, None, named),
            stop(),
            http_error(400, None, required),
            stop(),
        ],
        |url| Arc::new(ChatCompletions::new("fixture", url, None).unwrap()),
    )
    .await;
    correction_turns(&mock, "fixture/gpt-5.4", None).await;
    let requests = mock.requests.lock().unwrap();
    assert_eq!(requests.len(), 5);
    let all = tool_names(&requests[0].1);
    assert!(all.len() > 1);
    for request in &requests[2..4] {
        assert_eq!(request.1["tool_choice"], "required");
        assert_eq!(tool_names(&request.1), ["agsdl_submit_result"]);
    }
    assert!(requests[4].1.get("tool_choice").is_none());
    assert_eq!(tool_names(&requests[4].1), all);
}

#[tokio::test]
async fn responses_forces_submission_and_falls_back() {
    let protocol = Protocol::Responses;
    let mock = Mock::start(
        protocol,
        correction_replies(
            || protocol.success(),
            r#"{"error":{"message":"Unsupported value","param":"tool_choice"}}"#,
        ),
    )
    .await;
    correction_turns(&mock, protocol.model(), Some("medium")).await;
    assert_choice_fallback(
        &mock,
        json!({"type":"function","name":"agsdl_submit_result"}),
        json!("required"),
    );
}

#[tokio::test]
async fn tool_choice_rejection_is_refunded_and_shared_by_model_in_this_session() {
    for responses in [false, true] {
        let stop = || {
            if responses {
                Protocol::Responses.success()
            } else {
                sse(concat!(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"text\"},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                ).into())
            }
        };
        let reject = || {
            http_error(
                400,
                None,
                r#"{"error":"Invalid tool_choice type: 'object'"}"#,
            )
        };
        let replies = vec![
            stop(),
            reject(),
            stop(), // first work learns to use required
            stop(),
            stop(), // same wire model with a different variant
            stop(),
            reject(),
            stop(), // a distinct model starts with named choice
        ];
        let mock = if responses {
            Mock::start(Protocol::Responses, replies).await
        } else {
            Mock::start_at("/v1/chat/completions", replies, |url| {
                Arc::new(ChatCompletions::new("fixture", url, None).unwrap())
            })
            .await
        };
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
        let registry = Arc::new(Registry::new(&[root], policy, json!({"type":"object"})).unwrap());
        let settings =
            Settings::resolve(&json!({}), &json!({}), &json!({"maxProviderRequests": 2})).unwrap();
        let cache = argentic_harness::r#loop::ToolChoiceCache::default();
        for model in ["fixture/model", "fixture/model#variant", "fixture/other"] {
            let harness = Harness::new(mock.provider.clone(), registry.clone(), settings.clone())
                .with_tool_choice_cache(cache.clone());
            let (_, steer) = tokio::sync::mpsc::channel(1);
            let report = harness
                .run(
                    Work {
                        model: model.parse().unwrap(),
                        reasoning_effort: None,
                        messages: vec![Message::User("Submit a result".into())],
                        submission_required: true,
                        max_corrections: 1,
                    },
                    &(),
                    steer,
                    CancellationToken::new(),
                )
                .await;
            assert!(
                matches!(report.outcome, Err(Failure::OutputInvalid(_))),
                "{:?}",
                report.outcome
            );
        }
        let requests = mock.requests.lock().unwrap();
        assert_eq!(requests.len(), 8);
        for index in [1, 6] {
            assert_eq!(requests[index].1["tool_choice"]["type"], "function");
        }
        for index in [2, 4, 7] {
            assert_eq!(requests[index].1["tool_choice"], "required");
            assert_eq!(tool_names(&requests[index].1), ["agsdl_submit_result"]);
        }
    }
}

#[tokio::test]
async fn messages_forces_submission_and_falls_back() {
    let protocol = Protocol::Messages;
    let mut replies = correction_replies(
        || protocol.success(),
        r#"{"type":"error","error":{"type":"invalid_request_error","message":"tool_choice: type \"tool\" and \"any\" are not supported for this model."}}"#,
    );
    replies.insert(0, http_error(400, None, "Unsupported thinking parameter"));
    let mock = Mock::start(protocol, replies).await;
    correction_turns(&mock, protocol.model(), Some("medium")).await;
    let (_, first, _) = mock.requests.lock().unwrap().remove(0);
    assert_eq!(first["thinking"]["type"], "enabled");
    assert!(first.get("tool_choice").is_none());
    assert_choice_fallback(
        &mock,
        json!({"type":"tool","name":"agsdl_submit_result","disable_parallel_tool_use":true}),
        json!({"type":"any","disable_parallel_tool_use":true}),
    );
}

#[tokio::test]
async fn messages_correction_keeps_automatic_tool_selection_with_manual_thinking() {
    let protocol = Protocol::Messages;
    let mock = Mock::start(protocol, (0..3).map(|_| protocol.success()).collect()).await;
    correction_turns(&mock, protocol.model(), Some("medium")).await;
    let requests = mock.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    for (_, body, _) in requests.iter() {
        assert_eq!(body["thinking"]["type"], "enabled");
        assert!(body.get("tool_choice").is_none());
    }
    assert!(requests[1].1.to_string().contains("SUBMISSION_REQUIRED"));
}

async fn retries(protocol: Protocol) {
    let busy = http_error(529, Some("0"), "private-overload");
    let mut throttle = http_error(429, Some("1"), "");
    *throttle.body_mut() =
        Body::from_stream(fragments("private-rate-limit".into()).chain(stream::pending()));
    let stream_overload = sse(protocol.events([protocol.failure()]));
    let effort = http_error(
        400,
        None,
        r#"{"error":{"message":"unsupported reasoning effort, private-response"}}"#,
    );
    let mock = Mock::start(
        protocol,
        vec![
            throttle,
            busy,
            stream_overload,
            effort,
            protocol.success(),
            protocol.success(),
        ],
    )
    .await;
    tokio::time::timeout(Duration::from_secs(8), run(&mock, protocol, &[], &[]))
        .await
        .expect("a 429 response must allow a retry while its body is still open");
    run(&mock, protocol, &[], &[]).await;
    let requests = mock.requests.lock().unwrap();
    assert_eq!(requests.len(), 6);
    assert!(requests[1].2 - requests[0].2 >= Duration::from_secs(1));
    let field = match protocol {
        Protocol::Messages => "thinking",
        Protocol::Responses => "reasoning",
    };
    assert!(requests[..4]
        .iter()
        .all(|(_, body, _)| body[field].is_object()));
    assert!(requests[4..]
        .iter()
        .all(|(_, body, _)| body.get(field).is_none()));
}

#[tokio::test]
async fn messages_retry() {
    retries(Protocol::Messages).await;
}

#[tokio::test]
async fn responses_retry() {
    retries(Protocol::Responses).await;
}

async fn bounds_and_errors(protocol: Protocol) {
    let mut hanging = Response::new(Body::from_stream(
        fragments(protocol.events(protocol.text())).chain(stream::pending()),
    ));
    hanging
        .headers_mut()
        .insert("content-type", "text/event-stream".parse().unwrap());
    let remote_failure =
        sse(protocol.events(protocol.text().into_iter().chain([protocol.failure()])));
    let truncated = sse(protocol.events(protocol.text()));
    let mock = Mock::start(
        protocol,
        vec![
            remote_failure,
            http_error(401, None, "private-response fixture-key"),
            hanging,
            protocol.success(),
            truncated,
            Response::new(Body::from_stream(stream::pending::<
                Result<Bytes, Infallible>,
            >())),
        ],
    )
    .await;
    let model = protocol.model().parse().unwrap();
    let delivery = DeliveryProgress::default();
    let request = |limits| Request {
        model: &model,
        messages: &[],
        tools: &[],
        tool_choice: Default::default(),
        tool_choice_rejected: None,
        max_output_tokens: 4096,
        reasoning_effort: None,
        delivery: delivery.clone(),
        limits,
    };
    let cancel = CancellationToken::new();
    let mut output = mock
        .provider
        .stream(request(TurnLimits::default()), cancel.clone())
        .await
        .unwrap();
    assert_eq!(delivery.status(), DeliveryStatus::Accepted);
    assert_eq!(
        output.next().await.unwrap().unwrap(),
        Chunk::Text("café".into())
    );
    let error = output.next().await.unwrap().unwrap_err();
    assert!(matches!(
        error,
        ProviderError::Interrupted {
            retryable: true,
            ..
        }
    ));
    assert!(!format!("{error} {error:?}").contains("private-response"));
    assert_eq!(delivery.status(), DeliveryStatus::Accepted);
    let refusal_delivery = DeliveryProgress::default();
    let refused = Request {
        delivery: refusal_delivery.clone(),
        ..request(TurnLimits::default())
    };
    let error = match mock.provider.stream(refused, cancel.clone()).await {
        Ok(_) => panic!("expected HTTP refusal"),
        Err(error) => error,
    };
    assert!(matches!(error, ProviderError::Http { status: 401, .. }));
    assert_eq!(refusal_delivery.status(), DeliveryStatus::NotDelivered);
    let display = format!("{error} {error:?}");
    assert!(!display.contains("private-response") && !display.contains("fixture-key"));

    let mut output = mock
        .provider
        .stream(request(TurnLimits::default()), cancel.clone())
        .await
        .unwrap();
    assert_eq!(
        output.next().await.unwrap().unwrap(),
        Chunk::Text("café".into())
    );
    cancel.cancel();
    assert!(matches!(
        output.next().await,
        Some(Err(ProviderError::Cancelled))
    ));

    let limits = TurnLimits {
        response_bytes: 32,
        ..TurnLimits::default()
    };
    let error = mock
        .provider
        .stream(request(limits), CancellationToken::new())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert_eq!(error, ProviderError::ResponseTooLarge);
    let error = mock
        .provider
        .stream(request(TurnLimits::default()), CancellationToken::new())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ProviderError::Interrupted {
            retryable: true,
            ..
        }
    ));

    let header_delivery = DeliveryProgress::default();
    let limits = TurnLimits {
        timeout: Duration::from_millis(250),
        ..TurnLimits::default()
    };
    let without_body = Request {
        delivery: header_delivery.clone(),
        ..request(limits)
    };
    let (response, ()) = tokio::join!(
        mock.provider.stream(without_body, CancellationToken::new()),
        async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while header_delivery.status() != DeliveryStatus::Accepted {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("2xx headers must settle delivery while the body is pending");
        }
    );
    let error = match response {
        Ok(stream) => stream.try_collect::<Vec<_>>().await.unwrap_err(),
        Err(error) => error,
    };
    assert_eq!(error, ProviderError::TurnTimeout);
    assert_eq!(mock.requests.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn messages_bounds_and_errors() {
    bounds_and_errors(Protocol::Messages).await;
}

#[tokio::test]
async fn responses_bounds_and_errors() {
    bounds_and_errors(Protocol::Responses).await;
}

#[tokio::test]
async fn responses_incomplete_has_no_replay_or_tool_calls() {
    let protocol = Protocol::Responses;
    let replies = ["max_output_tokens", "content_filter"].map(|reason| {
        sse(protocol.events(protocol.text().into_iter().chain([
            json!({"type":"response.output_item.added","output_index":1,
                "item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"read","arguments":""}}),
            json!({"type":"response.incomplete","response":{"status":"incomplete",
                "incomplete_details":{"reason":reason}}}),
        ])))
    });
    let mock = Mock::start(protocol, replies.into()).await;
    for finish in [Finish::Length, Finish::Filtered] {
        assert_eq!(
            run(&mock, protocol, &[], &[]).await,
            [
                Chunk::Text("café".into()),
                Chunk::End {
                    finish,
                    usage: None
                }
            ]
        );
    }
}

#[tokio::test]
async fn responses_stops_locally_when_remaining_budget_is_below_provider_minimum() {
    let protocol = Protocol::Responses;
    let prompt = "Read the memo";
    for output_room in [15, 16] {
        let success = sse(protocol.events(protocol.text().into_iter().chain([
            json!({"type":"response.completed","response":{"status":"completed",
                "usage":{"input_tokens":12,"output_tokens":4}}}),
        ])));
        let mock = Mock::start(protocol, vec![success]).await;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
        let registry = Registry::new(&[root], policy, json!({"type":"object"})).unwrap();
        let tool_bytes: usize = registry
            .definitions()
            .map(|(_, tool)| {
                64 + tool.name.len() + tool.description.len() + tool.parameters.to_string().len()
            })
            .sum();
        let total = (32 + prompt.len() + tool_bytes).div_ceil(3) + output_room;
        let settings = Settings::resolve(
            &json!({}),
            &json!({}),
            &json!({
                "maxOutputTokens": 32, "maxTotalTokens": total
            }),
        )
        .unwrap();
        let harness = Harness::new(mock.provider.clone(), Arc::new(registry), settings);
        let (_, steer) = tokio::sync::mpsc::channel(1);
        let report = harness
            .run(
                Work {
                    model: protocol.model().parse().unwrap(),
                    reasoning_effort: None,
                    messages: vec![Message::User(prompt.into())],
                    submission_required: false,
                    max_corrections: 0,
                },
                &(),
                steer,
                CancellationToken::new(),
            )
            .await;
        let requests = mock.requests.lock().unwrap();
        if output_room == 15 {
            assert!(requests.is_empty());
            assert!(matches!(report.outcome, Err(Failure::TokenLimit)));
        } else {
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].1["max_output_tokens"], 16);
            assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        }
    }
}

#[tokio::test]
async fn responses_refusal_preserves_visible_text_and_filters_the_turn() {
    let protocol = Protocol::Responses;
    let message = json!({"type":"message","id":"msg_1","role":"assistant","status":"completed",
        "content":[{"type":"refusal","refusal":"I can't help with that."}]});
    let terminal = json!({"type":"response.completed","response":{"status":"completed",
        "output":[message],"usage":{"input_tokens":19,"output_tokens":7}}});
    let streamed = protocol.events([
        json!({"type":"response.refusal.delta","output_index":0,"content_index":0,"delta":"I can't "}),
        json!({"type":"response.refusal.delta","output_index":0,"content_index":0,"delta":"help with that."}),
        json!({"type":"response.refusal.done","output_index":0,"content_index":0,
            "refusal":"I can't help with that."}),
        json!({"type":"response.output_item.done","output_index":0,"item":message}),
        terminal.clone(),
    ]);
    let final_only = protocol.events([terminal]);
    let mock = Mock::start(protocol, vec![sse(streamed), sse(final_only)]).await;
    for expected_text in [
        vec![
            Chunk::Text("I can't ".into()),
            Chunk::Text("help with that.".into()),
        ],
        vec![Chunk::Text("I can't help with that.".into())],
    ] {
        let mut expected = expected_text;
        expected.push(Chunk::End {
            finish: Finish::Filtered,
            usage: Some(Usage {
                prompt_tokens: 19,
                completion_tokens: 7,
                cache_read_tokens: 0,
                cache_creation_tokens: 0,
                reasoning_tokens: None,
            }),
        });
        assert_eq!(run(&mock, protocol, &[], &[]).await, expected);
    }
}

#[test]
fn gpt_54_catalogue_supports_none() {
    let capability = reasoning_capability("openai", "gpt-5.4").unwrap().unwrap();
    assert!(capability.efforts.iter().any(|effort| effort == "none"));
}

#[tokio::test]
async fn reasoning_400_does_not_change_tool_choice() {
    let protocol = Protocol::Responses;
    for rejected in [
        r#"{"error":{"message":"Invalid value for reasoning.effort: 'tool_choice'.","code":"invalid_value","param":"reasoning.effort"}}"#,
        "Invalid value for reasoning.effort: 'tool_choice'.",
    ] {
        let mock = Mock::start(
            protocol,
            vec![
                protocol.success(),
                http_error(400, None, rejected),
                protocol.success(),
                protocol.success(),
            ],
        )
        .await;
        correction_turns(&mock, protocol.model(), Some("tool_choice")).await;
        let requests = mock.requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[2].1["tool_choice"], requests[1].1["tool_choice"]);
        assert!(requests[2].1.get("reasoning").is_none());
        assert_eq!(requests[3].1["tool_choice"], requests[1].1["tool_choice"]);
        assert_eq!(tool_names(&requests[2].1), tool_names(&requests[0].1));
    }
}

#[tokio::test]
async fn messages_fallback_moves_the_tool_cache_breakpoint() {
    let protocol = Protocol::Messages;
    let mock = Mock::start(
        protocol,
        vec![
            protocol.tool_turn(),
            protocol.success(),
            http_error(400, None, "Unsupported tool_choice"),
            protocol.success(),
            http_error(400, None, "tool_choice any is not supported"),
            protocol.success(),
        ],
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
    let registry = Registry::new(&[root], policy, json!({"type":"object"}))
        .unwrap()
        .with_writes();
    let harness = Harness::new(
        mock.provider.clone(),
        Arc::new(registry),
        Settings::default(),
    );
    let (_, steer) = tokio::sync::mpsc::channel(1);
    let report = harness
        .run(
            Work {
                model: protocol.model().parse().unwrap(),
                reasoning_effort: None,
                messages: vec![Message::User("Read and submit a result".into())],
                submission_required: true,
                max_corrections: 2,
            },
            &(),
            steer,
            CancellationToken::new(),
        )
        .await;
    assert!(matches!(report.outcome, Err(Failure::OutputInvalid(_))));
    let requests = mock.requests.lock().unwrap();
    assert_eq!(requests.len(), 6);
    let named = &requests[2].1;
    let retry = &requests[3].1;
    let later = &requests[4].1;
    assert_eq!(retry["messages"], named["messages"]);
    let replay = retry["messages"].to_string();
    assert!(replay.contains(r#""name":"read""#));
    assert!(replay.matches(r#""call_1""#).count() >= 2);

    let original_tools = named["tools"].as_array().unwrap();
    let last_tool = original_tools.last().unwrap();
    assert_ne!(last_tool["name"], "agsdl_submit_result");
    let cache_control = &last_tool["cache_control"];
    assert_eq!(cache_control, &json!({"type": "ephemeral"}));
    for body in [retry, later] {
        assert_eq!(tool_names(body), ["agsdl_submit_result"]);
        assert_eq!(&body["tools"][0]["cache_control"], cache_control);
    }
    assert_eq!(requests[5].1["tools"], named["tools"]);
}
