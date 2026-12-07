use std::sync::Mutex;

use crate::{
    policy::{Policy, Preset},
    providers::{ProviderStream, ScriptedProvider},
};

use super::*;

struct RecordedRequest {
    messages: Vec<Message>,
    max_output: u32,
    forced: bool,
}

struct Script {
    provider: ScriptedProvider,
    requests: Mutex<Vec<RecordedRequest>>,
    interrupted: tokio::sync::Notify,
}

#[async_trait]
impl Provider for Script {
    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        self.requests.lock().unwrap().push(RecordedRequest {
            messages: request.messages.to_vec(),
            max_output: request.max_output_tokens,
            forced: matches!(request.tool_choice, ToolChoice::Named(SUBMIT_RESULT)),
        });
        let stream = self.provider.stream(request, cancel).await?;
        if self.requests.lock().unwrap().len() == 1 {
            self.interrupted.notify_one();
        }
        Ok(stream)
    }
}

fn fixture(
    script: impl IntoIterator<Item = Vec<Result<Chunk, ProviderError>>>,
    settings: Value,
) -> (tempfile::TempDir, Arc<Script>, Harness) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = Policy::compile(&root, None, Some(Preset::Workspace), None, &[]).unwrap();
    let registry = Registry::new(&[root], policy, json!(true))
        .unwrap()
        .with_writes();
    let settings = Settings::resolve(&settings, &json!({}), &json!({})).unwrap();
    let provider = Arc::new(Script {
        provider: ScriptedProvider::new(script),
        requests: Mutex::default(),
        interrupted: tokio::sync::Notify::new(),
    });
    let harness = Harness::new(provider.clone(), Arc::new(registry), settings);
    (dir, provider, harness)
}

fn work(submission_required: bool) -> Work {
    Work {
        model: "script/model".parse().unwrap(),
        reasoning_effort: None,
        messages: vec![
            Message::System("System".into()),
            Message::User("Mission".into()),
        ],
        submission_required,
        max_corrections: 1,
    }
}

fn finish(finish: Finish) -> Result<Chunk, ProviderError> {
    Ok(Chunk::End {
        finish,
        usage: Some(Usage {
            prompt_tokens: 100,
            completion_tokens: 10,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
        }),
    })
}

fn call(id: &str, name: &str, arguments: &str) -> Result<Chunk, ProviderError> {
    Ok(Chunk::ToolCall(ToolCall {
        id: id.into(),
        name: name.into(),
        arguments: arguments.into(),
    }))
}

fn interruption() -> ProviderError {
    ProviderError::Interrupted {
        retryable: true,
        message: "test stream was interrupted",
    }
}

fn interrupted_turn() -> Vec<Result<Chunk, ProviderError>> {
    vec![
        Ok(Chunk::Text("discard me".into())),
        call(
            "discarded",
            "write",
            r#"{"path":"discarded.txt","content":"discarded"}"#,
        ),
        Err(interruption()),
    ]
}

#[tokio::test]
async fn truncated_forced_submission_retries_without_spending_another_correction() {
    let (dir, script, harness) = fixture(
        [
            vec![finish(Finish::Stop)],
            vec![
                Ok(Chunk::Text("discard me".into())),
                call(
                    "discarded",
                    "write",
                    r#"{"path":"discarded.txt","content":"discarded"}"#,
                ),
                finish(Finish::Length),
            ],
            vec![
                call("ok", SUBMIT_RESULT, r#"{"results":{}}"#),
                finish(Finish::ToolCalls),
            ],
        ],
        json!({}),
    );
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(true), &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.unwrap().text.is_empty());
    assert!(!dir.path().join("discarded.txt").exists());
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].max_output, 16_384);
    assert!(!requests[0].forced);
    assert!(requests[1].forced && requests[2].forced);
    assert!(
        matches!(requests[2].messages.last(), Some(Message::User(text)) if text.contains("cut off"))
    );
    assert!(!format!("{:?}", report.messages).contains("discarded"));
}

#[tokio::test]
async fn repeated_truncation_stops_after_two_retries() {
    let (_, script, harness) = fixture((0..4).map(|_| vec![finish(Finish::Length)]), json!({}));
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(false), &(), inbox, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::TokenLimit)));
    assert_eq!(script.requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn midstream_replay_preserves_accepted_steering_and_budgets() {
    let (dir, script, harness) = fixture(
        [
            vec![call("read", "list", "{}"), finish(Finish::ToolCalls)],
            interrupted_turn(),
            vec![Ok(Chunk::Text("complete".into())), finish(Finish::Stop)],
        ],
        json!({"maxTurns":2,"maxOutputTokens":512,"maxTotalTokens":4096,"maxProviderRequests":3}),
    );
    let (send, inbox) = mpsc::channel(1);
    let (consumed, receipt) = oneshot::channel();
    let message = Message::User("Steering".into());
    send.try_send(Steer {
        id: "s1".into(),
        message: "Steering".into(),
        reference: None,
        consumed,
    })
    .unwrap();
    let report = harness
        .run(work(false), &(), inbox, CancellationToken::new())
        .await;
    receipt.await.unwrap();
    assert_eq!(report.outcome.unwrap().text, "complete");
    assert!(!dir.path().join("discarded.txt").exists());
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[1].messages, requests[2].messages);
    assert_eq!(
        report
            .messages
            .iter()
            .filter(|value| **value == message)
            .count(),
        1
    );
    assert!(!format!("{:?}", report.messages).contains("discarded"));
}

#[tokio::test]
async fn interrupted_turn_respects_retry_and_budget_limits() {
    for (settings, limit) in [
        (json!({}), 3),
        (json!({"maxProviderRequests":1}), 2),
        (json!({"maxTotalTokens":4096}), 1),
    ] {
        let (_, script, harness) = fixture((0..4).map(|_| interrupted_turn()), settings);
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work(false), &(), inbox, CancellationToken::new())
            .await;
        match limit {
            1 => assert!(matches!(report.outcome, Err(Failure::TokenLimit))),
            2 => assert!(matches!(
                report.outcome,
                Err(Failure::Provider(ProviderError::RequestLimit))
            )),
            _ => assert!(matches!(
                report.outcome,
                Err(Failure::Provider(ProviderError::Interrupted { .. }))
            )),
        }
        assert_eq!(script.requests.lock().unwrap().len(), limit);
        assert_eq!(report.messages, work(false).messages);
    }
}

#[tokio::test]
async fn stop_cancels_the_replay_before_opening_a_second_request() {
    let (_, script, harness) = fixture([interrupted_turn()], json!({}));
    let (_, inbox) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    let run = harness.run(work(false), &(), inbox, cancel.clone());
    let stop = async {
        script.interrupted.notified().await;
        cancel.cancel();
    };
    let (report, ()) = tokio::join!(run, stop);
    assert!(matches!(report.outcome, Err(Failure::Cancelled)));
    assert_eq!(script.requests.lock().unwrap().len(), 1);
    assert_eq!(report.messages, work(false).messages);
}

#[tokio::test]
async fn repeated_calls_and_repeated_errors_get_a_note_before_work_fails() {
    for (tool, args) in [
        (
            "list",
            vec![r#"{"root":0,"limit":10}"#, r#"{ "limit": 10, "root": 0 }"#],
        ),
        ("missing_tool", vec![r#"{"x":0}"#, r#"{"x":1}"#]),
    ] {
        let (_, script, harness) = fixture(
            (0..6).map(|i| {
                vec![
                    call(&format!("t{i}"), tool, args[i % 2]),
                    finish(Finish::ToolCalls),
                ]
            }),
            json!({}),
        );
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work(false), &(), inbox, CancellationToken::new())
            .await;
        assert!(matches!(report.outcome, Err(Failure::ToolLoop)));
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), 5);
        assert_eq!(
            requests[3].messages.last(),
            Some(&Message::User(repetition::PROMPT.into()))
        );
        assert_eq!(
            report
                .messages
                .iter()
                .filter(|message| matches!(message, Message::Tool { .. }))
                .count(),
            5
        );
    }
}

#[tokio::test]
async fn default_context_window_compacts_old_tool_results() {
    let (_, script, harness) = fixture([vec![finish(Finish::Stop)]], json!({}));
    let mut work = work(false);
    for id in 0..5 {
        let id = id.to_string();
        work.messages.extend([
            Message::Assistant {
                text: String::new(),
                reasoning: String::new(),
                calls: vec![ToolCall {
                    id: id.clone(),
                    name: "read".into(),
                    arguments: "{}".into(),
                }],
                replay: None,
            },
            Message::Tool {
                call_id: id.clone(),
                content: if id == "0" { "文".repeat(26_000) } else { id },
            },
        ]);
    }
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work, &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    assert!(matches!(&script.requests.lock().unwrap()[0].messages[3],
        Message::Tool { content, .. } if content.ends_with("[truncated]")));
}
