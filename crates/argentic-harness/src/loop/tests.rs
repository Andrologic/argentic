use std::{collections::BTreeMap, sync::Mutex};

use crate::{
    config::Layer,
    policy::{Policy, Preset},
    providers::{ProviderStream, ScriptedProvider},
};

use super::*;

mod long_mission;
mod read_batches;
mod read_conflicts;
mod read_cycle;
mod shell_output;
mod steer_retry;

#[test]
fn review_denial_limit_counts_across_turns_and_latches_until_work_ends() {
    let shared = Arc::new(Mutex::new(Budget::default()));
    for turn in 1..=5 {
        let review = ReviewBudget {
            shared: shared.clone(),
            turn,
        };
        assert!(!review.record_decision(true).unwrap());
        assert_eq!(review.record_decision(true).unwrap(), turn == 5);
        if turn < 5 {
            assert!(!review.record_decision(false).unwrap());
        } else {
            assert!(matches!(
                review.record_decision(false),
                Err(Failure::ReviewDenialLimit)
            ));
            assert!(matches!(
                review.reserve(1, 1),
                Err(Failure::ReviewDenialLimit)
            ));
        }
    }
}

#[test]
fn optional_result_hints_are_bounded_and_do_not_close_open_schemas() {
    let prompt = |results: Value| {
        let tool = ToolDefinition {
            name: SUBMIT_RESULT.into(),
            description: String::new(),
            parameters: json!({"properties":{"results":results}}),
        };
        optional_submission_prompt(&[tool], "details")
    };
    for results in [
        json!({"properties":{}}),
        json!({"additionalProperties":false,"properties":{},"patternProperties":{"x":{}}}),
        json!({"additionalProperties":false,"properties":{("\n".repeat(150)): {}}}),
    ] {
        let guidance = prompt(results);
        assert!(guidance.contains("plain text"));
        assert!(!guidance.contains("keys") && guidance.ends_with("\n\ndetails"));
    }
    let escaped = prompt(json!({"additionalProperties":false,"properties":{"a\n\"":{}}}));
    assert!(escaped.contains(r#"["a\n\""]"#));
}

struct RecordedRequest {
    messages: Vec<Message>,
    max_output: u32,
    forced: bool,
}

struct Script {
    provider: ScriptedProvider,
    requests: Mutex<Vec<RecordedRequest>>,
    open_errors: Mutex<BTreeMap<usize, (DeliveryStatus, ProviderError)>>,
    interrupted: tokio::sync::Notify,
}

#[async_trait]
impl Provider for Script {
    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        let attempt = {
            let mut requests = self.requests.lock().unwrap();
            requests.push(RecordedRequest {
                messages: request.messages.to_vec(),
                max_output: request.max_output_tokens,
                forced: matches!(request.tool_choice, ToolChoice::Named(SUBMIT_RESULT)),
            });
            requests.len()
        };
        if let Some((status, error)) = self.open_errors.lock().unwrap().remove(&attempt) {
            request.delivery.charge_attempt()?;
            request.delivery.report(status);
            return Err(error);
        }
        let stream = self.provider.stream(request, cancel).await?;
        if attempt == 1 {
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
        open_errors: Mutex::default(),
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
            reasoning_tokens: None,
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
async fn length_without_usage_charges_the_reserved_output() {
    let (_, script, harness) = fixture(
        [vec![Ok(Chunk::End {
            finish: Finish::Length,
            usage: None,
        })]],
        json!({"maxTotalTokens":4096}),
    );
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(false), &(), inbox, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::TokenLimit)));
    assert_eq!(script.requests.lock().unwrap().len(), 1);
}

#[derive(Default)]
struct SteerSettlements(Mutex<Vec<DeliveryStatus>>);

#[async_trait]
impl WorkPort for SteerSettlements {
    async fn settle_steer(&self, id: &str, status: DeliveryStatus) -> Result<(), Failure> {
        assert_eq!(id, "s1");
        self.0.lock().unwrap().push(status);
        Ok(())
    }
}

#[tokio::test]
async fn opening_interruption_replays_pending_steer_and_settles_once() {
    for accepted in [true, false] {
        let (_, script, harness) = fixture(
            [
                vec![call("read", "list", "{}"), finish(Finish::ToolCalls)],
                vec![finish(Finish::Stop)],
            ],
            json!({"maxTotalTokens":8192}),
        );
        {
            let mut errors = script.open_errors.lock().unwrap();
            errors.insert(2, (DeliveryStatus::Uncertain, interruption()));
            if !accepted {
                errors.insert(
                    3,
                    (DeliveryStatus::NotDelivered, ProviderError::RequestLimit),
                );
            }
        }
        let (send, inbox) = mpsc::channel(1);
        let (consumed, receipt) = oneshot::channel();
        let steer = Message::User("Steering".into());
        send.try_send(Steer {
            id: "s1".into(),
            message: "Steering".into(),
            reference: None,
            consumed,
        })
        .unwrap();
        let port = SteerSettlements::default();
        let report = harness
            .run(work(false), &port, inbox, CancellationToken::new())
            .await;
        assert_eq!(report.outcome.is_ok(), accepted, "{:?}", report.outcome);
        assert_eq!(receipt.await.is_ok(), accepted);
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[1].messages, requests[2].messages);
        assert_eq!(requests[2].messages.last(), Some(&steer));
        assert_eq!(
            port.0.lock().unwrap().as_slice(),
            &[if accepted {
                DeliveryStatus::Accepted
            } else {
                DeliveryStatus::Uncertain
            }],
        );
    }
}

#[tokio::test]
async fn steering_collected_during_recovery_has_its_own_delivery_status() {
    struct Port {
        steering: mpsc::Sender<Steer>,
        settled: Mutex<Vec<(String, DeliveryStatus)>>,
        new_receipt: Mutex<Option<oneshot::Receiver<()>>>,
    }

    fn steer(id: &str) -> (Steer, oneshot::Receiver<()>) {
        let (consumed, receipt) = oneshot::channel();
        (
            Steer {
                id: id.into(),
                message: id.into(),
                reference: None,
                consumed,
            },
            receipt,
        )
    }

    #[async_trait]
    impl WorkPort for Port {
        async fn event(&self, event: Event<'_>, _: &CancellationToken) -> Result<(), Failure> {
            if matches!(event, Event::Compaction { .. }) {
                let (steer, receipt) = steer("new");
                self.steering.try_send(steer).unwrap();
                *self.new_receipt.lock().unwrap() = Some(receipt);
            }
            Ok(())
        }

        async fn settle_steer(&self, id: &str, status: DeliveryStatus) -> Result<(), Failure> {
            self.settled.lock().unwrap().push((id.into(), status));
            Ok(())
        }
    }

    let (_, script, harness) = fixture(
        [vec![call("read", "list", "{}"), finish(Finish::ToolCalls)]],
        json!({"maxOutputTokens":4096}),
    );
    script.open_errors.lock().unwrap().extend([
        (
            2,
            (
                DeliveryStatus::Uncertain,
                ProviderError::ContextWindowExceeded,
            ),
        ),
        (
            3,
            (DeliveryStatus::NotDelivered, ProviderError::RequestLimit),
        ),
    ]);
    let (steering, inbox) = mpsc::channel(2);
    let (offer, _receipt) = steer("old");
    steering.try_send(offer).unwrap();
    let port = Port {
        steering,
        settled: Mutex::default(),
        new_receipt: Mutex::default(),
    };
    let mut work = work(false);
    add_tool_result(&mut work, "prior", "x".repeat(18_000));
    let report = harness
        .run(work, &port, inbox, CancellationToken::new())
        .await;
    assert!(matches!(
        report.outcome,
        Err(Failure::Provider(ProviderError::RequestLimit))
    ));
    assert_eq!(
        *port.settled.lock().unwrap(),
        [
            ("old".into(), DeliveryStatus::Uncertain),
            ("new".into(), DeliveryStatus::NotDelivered),
        ]
    );
}

#[tokio::test]
async fn midstream_replay_preserves_accepted_steering_and_budgets() {
    let (dir, script, harness) = fixture(
        [
            vec![call("read", "list", "{}"), finish(Finish::ToolCalls)],
            interrupted_turn(),
            vec![Ok(Chunk::Text("complete".into())), finish(Finish::Stop)],
        ],
        json!({"maxTurns":2,"maxTotalTokens":8192,"maxProviderRequests":3}),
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
    assert!(requests[2].max_output > 0 && requests[2].max_output < requests[1].max_output);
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
    let (_, _, harness) = fixture([], json!({}));
    let input = compaction::estimated_input_tokens(
        compaction::history_bytes(&work(false).messages),
        compaction::tool_bytes(harness.registry.tool_definitions()),
        1.0,
    );
    for (settings, limit) in [
        (json!({}), 3),
        (json!({"maxProviderRequests":1}), 2),
        (json!({"maxTotalTokens":input + 80}), 1),
    ] {
        let (_, script, harness) = fixture((0..4).map(|_| interrupted_turn()), settings);
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work(false), &(), inbox, CancellationToken::new())
            .await;
        match limit {
            1 => assert!(matches!(report.outcome, Err(Failure::TokenLimit))),
            2 => {
                assert!(matches!(
                    report.outcome,
                    Err(Failure::Provider(ProviderError::RequestLimit))
                ));
                assert_eq!(report.usage.unwrap().failure, Some("workRequestLimit"));
            }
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
async fn stop_preserves_a_port_failure() {
    struct FailingPort(CancellationToken);

    #[async_trait]
    impl WorkPort for FailingPort {
        async fn decide(
            &self,
            _: Proposal<'_>,
            _: Option<&str>,
            _: &CancellationToken,
        ) -> Result<Decision, Failure> {
            self.0.cancel();
            Err(Failure::Port("STORAGE".into()))
        }
    }

    let (_, _, harness) = fixture([vec![finish(Finish::Stop)]], json!({}));
    let (_, inbox) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    let report = harness
        .run(work(false), &FailingPort(cancel.clone()), inbox, cancel)
        .await;
    assert!(matches!(report.outcome, Err(Failure::Port(code)) if code == "STORAGE"));
}

#[tokio::test]
async fn repeated_exchanges_stop_and_repeated_errors_warn() {
    for (tool, args, fails) in [
        (
            "grep",
            [
                r#"{"pattern":"example","root":0}"#,
                r#"{ "root": 0, "pattern": "example" }"#,
            ],
            true,
        ),
        ("missing_tool", [r#"{"x":0}"#, r#"{"x":1}"#], false),
    ] {
        let (_, script, harness) = fixture(
            (0..5)
                .map(|i| {
                    vec![
                        call(&format!("t{i}"), tool, args[i % 2]),
                        finish(Finish::ToolCalls),
                    ]
                })
                .chain([vec![finish(Finish::Stop)]]),
            json!({}),
        );
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work(false), &(), inbox, CancellationToken::new())
            .await;
        if fails {
            assert!(matches!(report.outcome, Err(Failure::ToolLoop)));
        } else {
            assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        }
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), if fails { 5 } else { 6 });
        assert_eq!(
            requests[if fails { 2 } else { 3 }].messages.last(),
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
async fn budget_reminder_and_final_submission_cover_turn_and_request_caps() {
    for (settings, run_cap, force) in [
        (json!({"maxTurns":4}), None, true),
        (json!({"maxProviderRequests":4}), None, true),
        (
            json!({}),
            Some(RunRequestBudget::new(4.try_into().unwrap())),
            false,
        ),
        (
            json!({"maxTurns":4,"forceSubmissionOnCorrection":false}),
            None,
            false,
        ),
    ] {
        let (_, script, harness) = fixture(
            [
                vec![call("a", "list", "{}"), finish(Finish::ToolCalls)],
                vec![
                    call("b", "glob", r#"{"pattern":"*"}"#),
                    finish(Finish::ToolCalls),
                ],
                vec![
                    call("c", "read", r#"{"path":"missing"}"#),
                    finish(Finish::ToolCalls),
                ],
                vec![
                    call("d", SUBMIT_RESULT, r#"{"results":{}}"#),
                    finish(Finish::ToolCalls),
                ],
            ],
            settings,
        );
        let harness = harness.with_run_request_budget(run_cap);
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work(true), &(), inbox, CancellationToken::new())
            .await;
        assert!(report.outcome.unwrap().submission.is_some());
        let requests = script.requests.lock().unwrap();
        let prompt = Message::User(turn::SUBMISSION_BUDGET_PROMPT.into());
        assert!(!requests[0].messages.contains(&prompt));
        assert_eq!(requests[1].messages.last(), Some(&prompt));
        assert!(requests[..3].iter().all(|request| !request.forced));
        assert_eq!(requests[3].forced, force);
        assert_eq!(
            requests[3]
                .messages
                .iter()
                .filter(|message| **message == prompt)
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn tiny_turn_budgets_leave_the_first_request_for_the_mission() {
    for turns in 1..=3 {
        let responses = (1..turns)
            .map(|_| vec![call("next", "list", "{}"), finish(Finish::ToolCalls)])
            .chain([vec![
                call("done", SUBMIT_RESULT, r#"{"results":{}}"#),
                finish(Finish::ToolCalls),
            ]]);
        let (_, script, harness) = fixture(responses, json!({"maxTurns": turns}));
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work(true), &(), inbox, CancellationToken::new())
            .await;
        assert!(report.outcome.unwrap().submission.is_some());
        let requests = script.requests.lock().unwrap();
        let reminder = Message::User(turn::SUBMISSION_BUDGET_PROMPT.into());
        assert!(!requests[0].messages.contains(&reminder));
        if turns > 1 {
            assert_eq!(requests[1].messages.last(), Some(&reminder));
            assert!(!requests[0].forced);
        }
        assert!(requests.last().unwrap().forced);
    }
}

#[tokio::test]
async fn h14_textual_tool_call_reminds_each_time_without_dispatch_or_early_forcing() {
    let raw = "Let me write.\n<function=write>\n<parameter=path>ghost.txt</parameter>\n</function>";
    let reply = vec![Ok(Chunk::Text(raw.into())), finish(Finish::Stop)];
    let (dir, script, harness) = fixture(
        [
            reply.clone(),
            reply,
            vec![
                call("done", SUBMIT_RESULT, r#"{"results":{}}"#),
                finish(Finish::ToolCalls),
            ],
        ],
        json!({}),
    );
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(true), &(), inbox, CancellationToken::new())
        .await;
    let outcome = report.outcome.unwrap();
    assert!(outcome.submission.is_some());
    assert!(outcome.text.is_empty());
    assert!(!dir.path().join("ghost.txt").exists());
    let requests = script.requests.lock().unwrap();
    for request in &requests[1..] {
        assert_eq!(
            request.messages.last(),
            Some(&Message::User(turn::TEXTUAL_CALL_PROMPT.into()))
        );
        assert!(!request.forced);
    }
}

#[test]
fn h14_textual_tool_call_detection_requires_a_known_tool_and_call_shape() {
    let (_, _, harness) = fixture([], json!({}));
    let tools = harness.registry.tool_definitions();
    for text in [
        r#"<tool_call>{"name":"glob","arguments":{"pattern":"*.rs"}}</tool_call>"#,
        r#"<tool_call><function=glob><parameter=pattern>*.rs</parameter></function></tool_call>"#,
        r#"Result: <function=list></function>"#,
        r#"Let me look. {"name":"list","arguments":""}"#,
        r#"Let me look. <tool_call>{"name":"glob","input":{"pattern":"*.rs"}}</tool_call>"#,
        r#"{"name":"list","parameters":{}}"#,
        r#"{"type":"function","function":{"name":"list","arguments":"{}"}}"#,
    ] {
        assert!(output::textual_calls(text, tools).is_some(), "{text}");
    }
    let pattern = r#"{\"[}]"#.repeat(150);
    let large = format!(
        "Let me look. {}",
        json!({"name":"glob","input":{"pattern":pattern}})
    );
    assert!(output::textual_calls(&large, tools).is_some());
    for text in [
        r#"{"name":"list","status":"done"}"#,
        r#"{"name":"list","description":"Lists files.","parameters":{}}"#,
        r#"{"type":"function","function":{"name":"list","parameters":{"type":"object","properties":{}}}}"#,
        r#"{"name":"list","arguments":"Description of list arguments"}"#,
        r#"<tool_call>{"name":"unknown","arguments":{}}</tool_call>"#,
        r#"<function=list>plain answer</function>"#,
    ] {
        assert!(!output::textual_calls(text, tools).is_some(), "{text}");
    }
}

#[test]
fn repeated_calls_with_changing_results_can_keep_polling() {
    let mut repetition = repetition::Repetition::default();
    for step in 0..6 {
        let id = step.to_string();
        let exchange = [ToolCall {
            id: id.clone(),
            name: "status".into(),
            arguments: "{}".into(),
        }];
        let result = Message::Tool {
            call_id: id,
            content: format!("Progress {step}"),
        };
        assert_eq!(repetition.observe(&exchange, &[result]).unwrap(), step == 2);
    }
}

#[tokio::test]
async fn unknown_window_preserves_output_and_compacts_only_on_rejection() {
    for rejected in [false, true] {
        let (_, script, harness) = fixture([vec![finish(Finish::Stop)]], json!({}));
        if rejected {
            for attempt in 1..=2 {
                script.open_errors.lock().unwrap().insert(
                    attempt,
                    (
                        DeliveryStatus::NotDelivered,
                        ProviderError::ContextWindowExceeded,
                    ),
                );
            }
        }
        let mut work = work(false);
        for id in 0..5 {
            let content = if id == 0 {
                "文".repeat(29_000)
            } else {
                id.to_string()
            };
            add_tool_result(&mut work, &id.to_string(), content);
        }
        let original = work.messages.clone();
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work, &(), inbox, CancellationToken::new())
            .await;
        assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), if rejected { 3 } else { 1 });
        assert_eq!(requests[0].messages, original);
        assert_eq!(requests[0].max_output, 16_384);
        if rejected {
            assert_eq!(requests[1].max_output, 4096);
            assert_eq!(requests[1].messages, original);
            assert_eq!(requests[2].max_output, 16_384);
            assert!(matches!(&requests[2].messages[3],
                Message::Tool { content, .. } if content.ends_with("[truncated]")));
        }
    }
}

#[tokio::test]
async fn context_rejections_without_input_counts_cap_only_the_retry() {
    for error in [
        ProviderError::ContextWindowExceeded,
        ProviderError::ContextBudgetExceeded {
            window: 65_536,
            input: None,
            requested: 16_384,
        },
    ] {
        let (_, script, harness) = fixture(
            [
                vec![call("read", "list", "{}"), finish(Finish::ToolCalls)],
                vec![finish(Finish::Stop)],
            ],
            json!({}),
        );
        script
            .open_errors
            .lock()
            .unwrap()
            .insert(1, (DeliveryStatus::NotDelivered, error));
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work(false), &(), inbox, CancellationToken::new())
            .await;
        assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        let requests = script.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .map(|request| request.max_output)
                .collect::<Vec<_>>(),
            [16_384, 4_096, 16_384],
        );
    }
}

#[tokio::test]
async fn context_recovery_fits_summary_to_the_reported_window() {
    let (_, script, harness) = fixture(
        [
            vec![
                Ok(Chunk::Text("Earlier findings".into())),
                finish(Finish::Stop),
            ],
            vec![finish(Finish::Stop)],
        ],
        json!({}),
    );
    script.open_errors.lock().unwrap().insert(
        1,
        (
            DeliveryStatus::NotDelivered,
            ProviderError::ContextBudgetExceeded {
                window: 8192,
                input: Some(44_000),
                requested: 16_384,
            },
        ),
    );
    let mut work = work(false);
    for id in 0..8 {
        add_tool_result(&mut work, &id.to_string(), "x".repeat(16_384));
    }
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work, &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    let summary = &requests[1];
    let [Message::System(prompt), Message::User(transcript)] = summary.messages.as_slice() else {
        panic!("missing summary request");
    };
    assert!(
        (prompt.len() + transcript.len() + 64).div_ceil(3) + summary.max_output as usize <= 8192
    );
    assert!(requests[2].messages.iter().any(
        |message| matches!(message, Message::User(text) if text.ends_with("Earlier findings"))
    ));
}

#[tokio::test]
async fn reported_window_retry_needs_useful_room_and_is_one_shot() {
    // Useful room: one retry capped at the room the provider reported.
    let (_, script, harness) = fixture([vec![finish(Finish::Stop)]], json!({}));
    script.open_errors.lock().unwrap().insert(
        1,
        (
            DeliveryStatus::NotDelivered,
            ProviderError::ContextBudgetExceeded {
                window: 16_384,
                input: Some(8_000),
                requested: 16_384,
            },
        ),
    );
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(false), &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    {
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].max_output, 16_384 - 8_000 - 16);
    }

    // A nearly full prompt compacts instead of retrying with a few tokens.
    let (_, script, harness) = fixture(
        [
            vec![
                Ok(Chunk::Text("Earlier findings".into())),
                finish(Finish::Stop),
            ],
            vec![finish(Finish::Stop)],
        ],
        json!({}),
    );
    script.open_errors.lock().unwrap().insert(
        1,
        (
            DeliveryStatus::NotDelivered,
            ProviderError::ContextBudgetExceeded {
                window: 8_192,
                input: Some(8_170),
                requested: 16_384,
            },
        ),
    );
    let mut work = work(false);
    for id in 0..4 {
        add_tool_result(&mut work, &id.to_string(), "x".repeat(8_192));
    }
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work, &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = script.requests.lock().unwrap();
    assert!(
        requests.iter().all(|request| request.max_output >= 1_024),
        "{:?}",
        requests
            .iter()
            .map(|request| request.max_output)
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn midstream_context_recovery_charges_reported_usage() {
    let (_, _, harness) = fixture(
        [
            vec![finish(Finish::ContextWindowExceeded)],
            vec![finish(Finish::Stop)],
        ],
        json!({"maxOutputTokens":4096}),
    );
    let budget = Arc::new(Mutex::new(Budget {
        tokens: Some(20_000),
        turns: 1,
        ..Budget::default()
    }));
    let mut work = work(false);
    add_tool_result(&mut work, "prior", "x".repeat(18_000));
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run_with_budget(
            work,
            &(),
            inbox,
            CancellationToken::new(),
            RunResources {
                budget: budget.clone(),
                output: ToolOutput::for_work(None),
                parent_tracker: None,
            },
            1,
        )
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    assert_eq!(budget.lock().unwrap().tokens, Some(20_000 - 2 * 110));
}

#[tokio::test]
async fn context_pressure_measures_escaped_pages_before_omitting_an_exchange() {
    let (_dir, script, harness) = fixture([vec![finish(Finish::Stop)]], json!({}));
    let mut work = work(false);
    let page = json!({"text":"123456789\t".repeat(1000), "next_cursor":null}).to_string();
    add_tool_result(&mut work, "page", page.clone());
    // The preview fits in the remaining 400 bytes once the escaped text
    // is serialized, even though its upper bound is 512.
    let fixed = Harness::base_tool_bytes(&harness.registry, PlanMode::Off, false);
    let input = compaction::estimated_input_tokens(
        history_bytes(&work.messages) - page.len() + 400,
        fixed,
        1.0,
    );
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(input as u32 + 1))
        .run(work, &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let Some(Message::Tool { call_id, content }) = requests[0].messages.last() else {
        panic!("lost a page that fits in the context");
    };
    assert_eq!(call_id, "page");
    assert!(content.len() <= 400 && content.contains("[truncated]"));
    let page = serde_json::from_str::<Value>(content).unwrap();
    assert!(page["text"].as_str().unwrap().ends_with("789\t"));
}

#[tokio::test]
async fn context_pressure_preserves_a_recent_page_after_dropping_an_oversized_turn() {
    let (_, script, harness) = fixture([vec![finish(Finish::Stop)]], json!({}));
    let mut work = work(false);
    work.messages.push(Message::Assistant {
        text: "obsolete".repeat(5_000),
        reasoning: String::new(),
        calls: vec![],
        replay: None,
    });
    let page = json!({"text":"x".repeat(3500), "next_cursor":"page-two"}).to_string();
    add_tool_result(&mut work, "recent", page.clone());
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(8192))
        .run(work, &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(matches!(requests[0].messages.last(),
        Some(Message::Tool { call_id, content }) if call_id == "recent" && content == &page));
}

#[tokio::test]
async fn configured_context_window_recovers_from_local_overflow() {
    let (_, script, harness) = fixture([vec![finish(Finish::Stop)]], json!({}));
    let mut work = work(false);
    add_tool_result(&mut work, "recent", "x".repeat(36_000));
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(8192))
        .run(work, &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].max_output < 8192);
    assert!(matches!(&requests[0].messages[3],
        Message::Tool { content, .. } if content.ends_with("[truncated]")));
}

#[tokio::test]
async fn known_models_clamp_the_default_output_ceiling() {
    for (name, cap) in [
        ("proxy/deepseek/deepseek-chat", 8192),
        ("api/claude-3-5-haiku-20241022", 8192),
        ("api/gpt-4-turbo-2024-04-09", 4096),
        ("api/gpt-3.5-turbo", 4096),
    ] {
        let (_, script, harness) = fixture([vec![finish(Finish::Stop)]], json!({}));
        let mut work = work(false);
        work.model = name.parse().unwrap();
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work, &(), inbox, CancellationToken::new())
            .await;
        assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        assert_eq!(script.requests.lock().unwrap()[0].max_output, cap, "{name}");
    }
}

fn add_tool_result(work: &mut Work, id: &str, content: String) {
    work.messages.extend([
        Message::Assistant {
            text: String::new(),
            reasoning: String::new(),
            calls: vec![ToolCall {
                id: id.into(),
                name: "read".into(),
                arguments: "{}".into(),
            }],
            replay: None,
        },
        Message::Tool {
            call_id: id.into(),
            content,
        },
    ]);
}

#[derive(Default)]
struct H14Events(Mutex<Vec<(String, Option<ProviderUsage>)>>);

#[async_trait]
impl WorkPort for H14Events {
    async fn event(&self, event: Event<'_>, _: &CancellationToken) -> Result<(), Failure> {
        let entry = match event {
            Event::ProviderUsage(usage) => ("usage".into(), Some(usage)),
            Event::TextualToolCallUnexecuted { turn } => {
                (format!("textual call on turn {turn}"), None)
            }
            Event::Compaction { .. } => ("compaction".into(), None),
            Event::VisibleText { text, .. } => (text.into(), None),
            Event::ToolResult { call, .. } => (call.name.clone(), None),
            _ => return Ok(()),
        };
        self.0.lock().unwrap().push(entry);
        Ok(())
    }
}

fn history_with_old_text(bytes: usize) -> Work {
    let mut work = work(false);
    work.messages.push(Message::Assistant {
        text: "x".repeat(bytes),
        reasoning: String::new(),
        replay: None,
        calls: vec![],
    });
    work.messages.push(Message::Assistant {
        text: "Recent reply".into(),
        reasoning: String::new(),
        replay: None,
        calls: vec![],
    });
    work.messages.push(Message::User("Current mission".into()));
    work
}

fn summary_estimate(request: &RecordedRequest) -> u64 {
    let [Message::System(prompt), Message::User(transcript)] = request.messages.as_slice() else {
        panic!("expected a summary request");
    };
    (prompt.len() + transcript.len() + 64).div_ceil(3) as u64 + u64::from(request.max_output)
}

fn summary_fixture(
    end: Result<Chunk, ProviderError>,
    explicit: bool,
) -> (tempfile::TempDir, Arc<Script>, Harness) {
    let mut settings = json!({"maxOutputTokens":512,
        "compaction":{"threshold":0.6,"keepRecentTurns":1}});
    if explicit {
        settings["maxTotalTokens"] = json!(12_000);
    }
    let (dir, script, harness) = fixture(
        [
            vec![Ok(Chunk::Text("Prior findings".into())), end],
            vec![finish(Finish::Stop)],
        ],
        settings,
    );
    (dir, script, harness.with_context_window(Some(6000)))
}

#[tokio::test]
async fn completed_summary_without_usage_requires_the_default_token_ceiling() {
    for explicit in [true, false] {
        let (_, script, harness) = summary_fixture(
            Ok(Chunk::End {
                finish: Finish::Stop,
                usage: None,
            }),
            explicit,
        );
        let limit = harness.settings.limit("maxTotalTokens");
        let work = history_with_old_text(10_800);
        let original = work.messages.clone();
        let port = H14Events::default();
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work, &port, inbox, CancellationToken::new())
            .await;
        let requests = script.requests.lock().unwrap();
        let events = port.0.lock().unwrap();
        let summary = events[0].1.unwrap();
        assert!(matches!(summary.request, RequestKind::Summary));
        assert_eq!(summary.finish_reason, Some(Finish::Stop));
        assert_eq!(summary.delivery, DeliveryStatus::Accepted);
        assert!(summary.usage.is_none());
        let estimate = summary_estimate(&requests[0]);
        assert_eq!(summary.charged_tokens, estimate);
        let usage = report.usage.unwrap();
        assert_eq!(usage.run_charged_tokens, Some(usage.charged_tokens));
        assert_eq!(usage.wire_attempts as usize, requests.len());
        assert_eq!(usage.run_wire_attempts, Some(usage.wire_attempts));
        if explicit {
            assert!(matches!(report.outcome, Err(Failure::MissingUsage)));
            assert_eq!(summary.failure, Some("missingUsage"));
            assert_eq!(usage.failure, summary.failure);
            assert_eq!(usage.charged_tokens, estimate);
            assert_eq!(usage.remaining_tokens, 0);
            assert_eq!(requests.len(), 1);
            assert_eq!(events.len(), 1);
            assert_eq!(report.messages, original);
        } else {
            assert!(report.outcome.is_ok(), "{:?}", report.outcome);
            assert_eq!(summary.failure, None);
            assert_eq!(usage.failure, None);
            assert_eq!(usage.charged_tokens, estimate + 110);
            assert_eq!(usage.remaining_tokens, u64::from(limit) - estimate - 110);
            assert_eq!(requests.len(), 2);
            assert_eq!(events.len(), 3);
            assert_eq!(events[1].0, "compaction");
            assert!(matches!(events[2].1.unwrap().request, RequestKind::Turn));
            assert!(matches!(&requests[1].messages[2], Message::User(text)
                if text.ends_with("Prior findings")));
        }
    }
}

#[tokio::test]
async fn missing_summary_usage_stops_context_recovery_after_charging_each_request_once() {
    let (_, script, harness) = fixture(
        [
            vec![finish(Finish::ContextWindowExceeded)],
            vec![
                Ok(Chunk::Text("Prior findings".into())),
                Ok(Chunk::End {
                    finish: Finish::Stop,
                    usage: None,
                }),
            ],
        ],
        json!({"maxTotalTokens":12_000,"maxOutputTokens":512}),
    );
    let work = history_with_old_text(10_800);
    let original = work.messages.clone();
    let port = H14Events::default();
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work, &port, inbox, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::MissingUsage)));
    assert_eq!(report.messages, original);
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let events = port.0.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].1.unwrap().failure, Some("contextWindowLimit"));
    let summary = events[1].1.unwrap();
    assert!(matches!(summary.request, RequestKind::Summary));
    assert_eq!(summary.failure, Some("missingUsage"));
    let usage = report.usage.unwrap();
    assert_eq!(usage.charged_tokens, 110 + summary_estimate(&requests[1]));
    assert_eq!(usage.run_charged_tokens, Some(usage.charged_tokens));
    assert_eq!(usage.failure, summary.failure);
    assert_eq!(usage.remaining_tokens, 0);
}

#[tokio::test]
async fn truncated_or_interrupted_summary_without_usage_keeps_the_original_history() {
    for (end, failure) in [
        (Err(interruption()), "interrupted"),
        (
            Ok(Chunk::End {
                finish: Finish::Length,
                usage: None,
            }),
            "provider",
        ),
    ] {
        let (_, script, harness) = summary_fixture(end, true);
        let work = history_with_old_text(10_800);
        let original = work.messages.clone();
        let port = H14Events::default();
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work, &port, inbox, CancellationToken::new())
            .await;
        assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].messages, original);
        let events = port.0.lock().unwrap();
        assert_eq!(events.len(), 2);
        let summary = events[0].1.unwrap();
        assert_eq!(summary.failure, Some(failure));
        assert_eq!(summary.charged_tokens, summary_estimate(&requests[0]));
        let usage = report.usage.unwrap();
        assert_eq!(usage.charged_tokens, summary.charged_tokens + 110);
        assert_eq!(usage.remaining_tokens, 12_000 - usage.charged_tokens);
        assert_eq!(usage.run_charged_tokens, Some(usage.charged_tokens));
    }
}

#[tokio::test]
async fn summary_overrun_charges_reported_usage_once_and_stops_before_fallback() {
    for (prompt_tokens, completion_tokens) in [(100, 513), (6000, 10)] {
        let end = Chunk::End {
            finish: Finish::Stop,
            usage: Some(Usage {
                prompt_tokens,
                completion_tokens,
                cache_read_tokens: 40,
                cache_creation_tokens: 5,
                reasoning_tokens: None,
            }),
        };
        let (_, script, harness) = summary_fixture(Ok(end), true);
        let port = H14Events::default();
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(
                history_with_old_text(10_800),
                &port,
                inbox,
                CancellationToken::new(),
            )
            .await;
        assert!(matches!(report.outcome, Err(Failure::TokenLimit)));
        assert_eq!(script.requests.lock().unwrap().len(), 1);
        let events = port.0.lock().unwrap();
        assert_eq!(events.len(), 1);
        let summary = events[0].1.unwrap();
        assert_eq!(summary.failure, Some("tokenLimit"));
        assert_eq!(summary.charged_tokens, prompt_tokens + completion_tokens);
        let usage = report.usage.unwrap();
        assert_eq!(usage.failure, summary.failure);
        assert_eq!(usage.charged_tokens, summary.charged_tokens);
        assert_eq!(usage.run_charged_tokens, Some(summary.charged_tokens));
        assert_eq!(usage.remaining_tokens, 0);
        assert_eq!(usage.cache_read_tokens, 40);
        assert_eq!(usage.cache_creation_tokens, 5);
    }
}

#[tokio::test]
async fn a_tight_token_budget_shrinks_the_summary_instead_of_skipping_it() {
    for (budget, summarized) in [(45_000, true), (42_000, false)] {
        let (_, script, harness) = fixture(
            [
                vec![Ok(Chunk::Text("Findings".into())), finish(Finish::Stop)],
                vec![finish(Finish::Stop)],
            ],
            json!({"maxTotalTokens":budget,"compaction":{"keepRecentTurns":1}}),
        );
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .with_context_window(Some(24_000))
            .run(
                history_with_old_text(60_000),
                &(),
                inbox,
                CancellationToken::new(),
            )
            .await;
        assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), 1 + usize::from(summarized));
        if summarized {
            assert!((1_024..6_000).contains(&requests[0].max_output));
            assert!(summary_estimate(&requests[0]) <= 21_000);
        }
    }
}

#[tokio::test]
async fn cancelled_summary_stops_before_replacing_history_or_retrying() {
    struct StopOnUsage;
    #[async_trait]
    impl WorkPort for StopOnUsage {
        async fn event(&self, event: Event<'_>, cancel: &CancellationToken) -> Result<(), Failure> {
            assert!(matches!(
                event,
                Event::ProviderUsage(ProviderUsage {
                    request: RequestKind::Summary,
                    ..
                })
            ));
            cancel.cancel();
            Ok(())
        }
    }

    for end in [finish(Finish::Stop), Err(ProviderError::Cancelled)] {
        let provider_cancelled = end.is_err();
        let (_, script, harness) = summary_fixture(end, true);
        let work = history_with_old_text(10_800);
        let original = work.messages.clone();
        let events = H14Events::default();
        let port: &dyn WorkPort = if provider_cancelled {
            &events
        } else {
            &StopOnUsage
        };
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work, port, inbox, CancellationToken::new())
            .await;
        assert!(matches!(report.outcome, Err(Failure::Cancelled)));
        assert!(!report.physical_end.forced());
        assert_eq!(report.messages, original);
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let usage = report.usage.unwrap();
        assert_eq!(usage.failure, Some("cancelled"));
        let charged = if provider_cancelled {
            assert_eq!(
                events.0.lock().unwrap()[0].1.unwrap().failure,
                usage.failure
            );
            summary_estimate(&requests[0])
        } else {
            110
        };
        assert_eq!(usage.charged_tokens, charged);
        assert_eq!(usage.remaining_tokens, 12_000 - charged);
    }
}

#[tokio::test]
async fn h14_failed_summary_accounts_for_delivery_and_keeps_fitting_history() {
    for status in [
        DeliveryStatus::NotDelivered,
        DeliveryStatus::Uncertain,
        DeliveryStatus::Accepted,
    ] {
        let (_, script, harness) = fixture(
            [vec![finish(Finish::Stop)]],
            json!({"maxTotalTokens":12_000,"maxOutputTokens":512,"maxProviderRequests":2,
                   "compaction":{"threshold":0.6,"keepRecentTurns":1}}),
        );
        script.open_errors.lock().unwrap().insert(
            1,
            (status, ProviderError::Transport("summary failed".into())),
        );
        let work = history_with_old_text(10_800);
        let messages = work.messages.clone();
        let port = H14Events::default();
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .with_context_window(Some(6000))
            .run(work, &port, inbox, CancellationToken::new())
            .await;
        assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].messages, messages);
        let events = port.0.lock().unwrap();
        let summary = events[0].1.unwrap();
        assert!(matches!(summary.request, RequestKind::Summary));
        assert_eq!(summary.delivery, status);
        assert_eq!(
            summary.charged_tokens > 0,
            status != DeliveryStatus::NotDelivered
        );
        assert_eq!(summary.wire_attempts, 1);
        assert_eq!(events[1].1.unwrap().usage.unwrap().completion_tokens, 10);
        assert_eq!(events.len(), 2);
        assert_eq!(
            report.usage.unwrap().charged_tokens,
            summary.charged_tokens + 110
        );
    }
}

#[tokio::test]
async fn h14_failed_summary_trims_oversize_history_and_preserves_the_mission() {
    let (_, script, harness) = fixture(
        [
            vec![Err(ProviderError::Transport("summary disconnected".into()))],
            vec![finish(Finish::Stop)],
        ],
        json!({"maxTotalTokens":12_000,"maxOutputTokens":512,
               "compaction":{"threshold":0.6,"keepRecentTurns":1}}),
    );
    let work = history_with_old_text(18_500);
    let messages = work.messages.clone();
    let port = H14Events::default();
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(6000))
        .run(work, &port, inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(&requests[1].messages[..2], &messages[..2]);
    assert_eq!(
        requests[1].messages[2],
        Message::User("1 earlier messages omitted".into())
    );
    assert_eq!(&requests[1].messages[3..], &messages[3..]);
    let events = port.0.lock().unwrap();
    assert_eq!(events[0].1.unwrap().delivery, DeliveryStatus::Accepted);
    assert_eq!(events[1].0, "compaction");
    assert!(matches!(events[2].1.unwrap().request, RequestKind::Turn));
}

#[tokio::test]
async fn h14_compaction_preserves_history_when_it_only_exceeds_the_spend_limit() {
    let (_, script, harness) = fixture(
        [],
        json!({"maxTotalTokens":4_000,"maxOutputTokens":512,
               "compaction":{"threshold":0.6,"keepRecentTurns":1}}),
    );
    let work = history_with_old_text(18_500);
    let messages = work.messages.clone();
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(20_000))
        .run(work, &(), inbox, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::TokenLimit)));
    assert_eq!(report.messages, messages);
    assert!(script.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn recovered_reads_obey_the_same_context_and_keep_the_original_data_columns() {
    let raw = r#"<tool_call>{"name":"read","arguments":{"path":"ledger"}}</tool_call>"#;
    let (dir, script, harness) = fixture(
        [
            vec![Ok(Chunk::Text(raw.into())), finish(Finish::Stop)],
            vec![finish(Finish::Stop)],
        ],
        json!({"recoverTextualToolCalls":true, "maxOutputTokens":2048}),
    );
    std::fs::write(dir.path().join("ledger"), "left\tright\n".repeat(4_000)).unwrap();
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(16_384))
        .run(work(false), &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = script.requests.lock().unwrap();
    let Some(Message::Tool { content, .. }) = requests[1].messages.last() else {
        panic!("missing recovered read");
    };
    let page: Value = serde_json::from_str(content).unwrap();
    let text = page["text"].as_str().unwrap();
    assert!(page["next_cursor"].is_string() && text.len() <= (16_384 - 2048) / 2);
    assert_eq!(text.lines().next(), Some("1: left\tright"));
}

#[tokio::test]
async fn h14_textual_calls_validate_before_normal_dispatch() {
    for arguments in [r#""""#, r#"{"limit":"wrong"}"#] {
        let raw = format!(
            "Let me look.\n<tool_call>{{\"name\":\"list\",\"arguments\":{arguments}}}</tool_call>"
        );
        let (_, script, harness) = fixture(
            [
                vec![Ok(Chunk::Text(raw)), finish(Finish::Stop)],
                vec![Ok(Chunk::Text("Done".into())), finish(Finish::Stop)],
            ],
            json!({"recoverTextualToolCalls":true}),
        );
        let (_, inbox) = mpsc::channel(1);
        let port = H14Events::default();
        let report = harness
            .run(work(false), &port, inbox, CancellationToken::new())
            .await;
        let outcome = report.outcome.unwrap();
        let mut requests = script.requests.lock().unwrap();
        let messages = &requests.pop().unwrap().messages;
        if arguments == r#""""# {
            assert_eq!(outcome.text, "Let me look.\nDone");
            assert!(
                matches!(&messages[2], Message::Assistant {calls, replay: None, text, ..}
                if calls.len() == 1 && calls[0].name == "list" && calls[0].arguments == "{}" && text == "Let me look.\n")
            );
            let Message::Assistant { calls, .. } = &messages[2] else {
                unreachable!()
            };
            assert!(calls[0].id.starts_with("agt_text_"));
            assert!(
                matches!(&messages[3], Message::Tool { call_id, .. } if call_id == &calls[0].id)
            );
            assert_eq!(port.0.lock().unwrap()[2].0, "list");
        } else {
            assert_eq!(outcome.text, "Done");
            assert_eq!(
                messages.last(),
                Some(&Message::User(turn::TEXTUAL_CALL_PROMPT.into()))
            );
        }
    }
}

#[tokio::test]
async fn h14_textual_calls_quoted_from_tool_results_or_guidance_stay_text() {
    let raw = r#"<tool_call>{"name":"list","arguments":{}}</tool_call>"#;
    let reply = format!("Here is the example from the workspace.\n{raw}");
    for guidance in [true, false] {
        let (_, script, harness) = fixture(
            [vec![Ok(Chunk::Text(reply.clone())), finish(Finish::Stop)]],
            json!({"recoverTextualToolCalls":true, "maxTurns":1}),
        );
        let mut work = work(false);
        if guidance {
            work.messages[0] = Message::System(format!("Project guidance\n{raw}"));
        } else {
            let content = json!({"text":"Example:\n<tool_call>\n{ \"name\": \"list\",\n \"arguments\": { } }\n</tool_call>"});
            add_tool_result(&mut work, "prior-read", content.to_string());
        }
        let port = H14Events::default();
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work, &port, inbox, CancellationToken::new())
            .await;
        assert_eq!(report.outcome.unwrap().text, reply);
        assert_eq!(script.requests.lock().unwrap().len(), 1);
        assert!(!port.0.lock().unwrap().iter().any(|entry| entry.0 == "list"));
    }
}

#[test]
fn h14_textual_call_ids_vary_across_works_and_skip_ids_in_history() {
    let (_, _, harness) = fixture([], json!({}));
    let recover = |nonce, history: &[Message]| {
        output::textual_calls(
            r#"{"name":"list","arguments":{}}"#,
            harness.registry.tool_definitions(),
        )
        .unwrap()
        .recover(nonce, 1, None, history)
        .unwrap()
        .remove(0)
        .id
    };
    let first = recover(25, &[]);
    let second = recover(26, &[]);
    assert_ne!(first, second);
    let mut work = work(false);
    add_tool_result(&mut work, &second, "Result".into());
    assert_ne!(recover(26, &work.messages), second);
}

#[test]
fn h14_inline_think_handles_every_split_and_preserves_partial_visible_text() {
    for (text, expected) in [
        (
            "a<think>do not show</think>b<think>hidden</think>c<th",
            "abc<th",
        ),
        ("<think>a<think>b</think>c</think>d", "d"),
        ("Visible<THINK>hidden</tHiNk>ending", "Visibleending"),
        (
            "Use the <think> tag to wrap text.",
            "Use the <think> tag to wrap text.",
        ),
        (
            "Use <think>a<think>b</think>c<th",
            "Use <think>a<think>b</think>c<th",
        ),
        ("<think>unfinished", ""),
    ] {
        for split in 0..=text.len() {
            let mut strip = output::InlineThink::new(true);
            let visible =
                strip.push(&text[..split]) + &strip.push(&text[split..]) + &strip.finish();
            assert_eq!(visible, expected, "{text:?} at chunk boundary {split}");
        }
    }
}

#[tokio::test]
async fn h14_inline_think_counts_toward_interrupted_turn_charge() {
    let raw = format!("<think>{}</think>", "x".repeat(3000));
    let (_, _, harness) = fixture(
        [vec![
            Ok(Chunk::Text(raw.clone())),
            Err(ProviderError::Interrupted {
                retryable: false,
                message: "test interruption",
            }),
        ]],
        json!({}),
    );
    let work = work(false);
    let input = compaction::estimated_input_tokens(
        compaction::history_bytes(&work.messages),
        compaction::tool_bytes(harness.registry.tool_definitions()),
        1.0,
    );
    let port = H14Events::default();
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .with_inline_think_stripping(true)
        .run(work, &port, inbox, CancellationToken::new())
        .await;
    assert!(matches!(
        report.outcome,
        Err(Failure::Provider(ProviderError::Interrupted { .. }))
    ));
    let events = port.0.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0].1.unwrap().charged_tokens,
        (input + 1024 + raw.len() / 3) as u64
    );
}

#[tokio::test]
async fn h14_usage_precedes_tools_and_inline_think_never_enters_history() {
    let (_, _, harness) = fixture(
        [
            vec![
                Ok(Chunk::Text("Visible<th".into())),
                Ok(Chunk::Text("ink>Secret".into())),
                Ok(Chunk::Text("</thi".into())),
                Ok(Chunk::Text("nk> ending".into())),
                call("list", "list", "{}"),
                finish(Finish::ToolCalls),
            ],
            vec![finish(Finish::Stop)],
        ],
        json!({}),
    );
    let (_, inbox) = mpsc::channel(1);
    let port = H14Events::default();
    let report = harness
        .with_inline_think_stripping(true)
        .run(work(false), &port, inbox, CancellationToken::new())
        .await;
    assert_eq!(report.outcome.unwrap().text, "Visible ending");
    assert!(!format!("{:?}", report.messages).contains("Secret"));
    let events = port.0.lock().unwrap();
    assert_eq!(
        events
            .iter()
            .map(|(event, _)| event.as_str())
            .collect::<Vec<_>>(),
        ["Visible", " ending", "usage", "list", "usage"]
    );
    for (index, turn) in [(2, 1), (4, 2)] {
        let usage = events[index].1.unwrap();
        assert_eq!(usage.turn, turn);
        assert_eq!(usage.wire_attempts, 1);
        assert_eq!(usage.retries, 0);
        assert_eq!(usage.charged_tokens, 110);
    }
}

#[test]
fn h14_review_budget_surfaces_poisoning() {
    let shared = Arc::new(Mutex::new(Budget::default()));
    let poisoned = shared.clone();
    assert!(std::thread::spawn(move || {
        let _guard = poisoned.lock().unwrap();
        panic!("poison the review budget");
    })
    .join()
    .is_err());
    let budget = ReviewBudget { shared, turn: 1 };
    assert!(matches!(budget.reserve(1, 1), Err(Failure::Port(_))));
}

#[test]
fn h14_profiles_are_finite_and_overrides_follow_layer_precedence() {
    let local = Settings::default();
    let hosted =
        Settings::resolve(&json!({"budgetProfile":"hosted"}), &json!({}), &json!({})).unwrap();
    for key in [
        "maxTurns",
        "maxOutputTokens",
        "maxTotalTokens",
        "maxProviderRequests",
    ] {
        assert!(hosted.limit(key) < local.limit(key) && local.limit(key) < u32::MAX);
    }
    assert_eq!(local.limit("maxTotalTokens"), 8_000_000);
    assert_eq!(hosted.limit("maxTotalTokens"), 4_000_000);
    let settings = Settings::resolve(
        &json!({"maxProviderRequests":64}),
        &json!({"budgetProfile":"hosted"}),
        &json!({"maxProviderRequests":60}),
    )
    .unwrap();
    assert_eq!(
        settings.get("maxProviderRequests"),
        Some((60, Layer::Project))
    );
    let enabled = json!({"recoverTextualToolCalls":true});
    let empty = json!({});
    assert!(
        Settings::resolve(&enabled, &empty, &empty)
            .unwrap()
            .recover_textual_tool_calls
    );
    assert!(
        Settings::resolve(&empty, &enabled, &empty)
            .unwrap()
            .recover_textual_tool_calls
    );
    assert_eq!(
        Settings::resolve(&empty, &empty, &enabled).unwrap_err(),
        "Project: recoverTextualToolCalls must be set by the host or user"
    );
}

#[test]
fn h14_inline_think_is_removed_from_provider_replay() {
    let mut replay = serde_json::from_value::<crate::providers::Replay>(json!({
        "format": "Responses",
        "model": work(false).model,
        "items": [
            {"type":"reasoning", "encrypted_content":"opaque"},
            {"type":"message", "role":"assistant", "content":[
                {"type":"output_text", "text":"first<th"},
                {"type":"output_text", "text":"ink>hidden</think> second<TH"},
                {"type":"output_text", "text":42}
            ]},
            {"type":"function_call", "arguments":"{\"pattern\":\"<think>literal\"}"}
        ]
    }))
    .unwrap();
    output::strip_replay(&mut replay);
    let items = serde_json::to_value(replay).unwrap()["items"].clone();
    assert_eq!(items[0]["encrypted_content"], "opaque");
    assert_eq!(items[1]["content"][0]["text"], "first");
    assert_eq!(items[1]["content"][1]["text"], " second<TH");
    assert_eq!(items[1]["content"][2]["text"], 42);
    assert_eq!(items[2]["arguments"], r#"{"pattern":"<think>literal"}"#);
}

#[tokio::test]
async fn h14_unrecovered_textual_calls_become_text_after_three_reminders() {
    let reply = vec![
        Ok(Chunk::Text(r#"Here: {"name":"list","input":{}}"#.into())),
        finish(Finish::Stop),
    ];
    let (_dir, script, harness) = fixture(std::iter::repeat_n(reply, 5), json!({}));
    let (_, inbox) = mpsc::channel(1);
    let port = H14Events::default();
    let report = harness
        .run(work(false), &port, inbox, CancellationToken::new())
        .await;
    assert_eq!(
        report.outcome.unwrap().text,
        r#"Here: {"name":"list","input":{}}"#
    );
    assert_eq!(
        port.0.lock().unwrap().last().unwrap().0,
        "textual call on turn 4"
    );
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests[3]
            .messages
            .iter()
            .filter(|message| **message == Message::User(turn::TEXTUAL_CALL_PROMPT.into()))
            .count(),
        3
    );
}

#[tokio::test]
async fn h14_final_textual_call_uses_normal_completion_when_a_reminder_cannot_run() {
    let raw = "To list files, the agent would send:\n{\"name\":\"list\",\"arguments\":{}}";
    for settings in [json!({"maxTurns":1}), json!({"maxProviderRequests":1})] {
        for required in [false, true] {
            let (_, _, harness) = fixture(
                [vec![Ok(Chunk::Text(raw.into())), finish(Finish::ToolCalls)]],
                settings.clone(),
            );
            let (_, inbox) = mpsc::channel(1);
            let port = H14Events::default();
            let report = harness
                .run(work(required), &port, inbox, CancellationToken::new())
                .await;
            if required {
                assert!(matches!(
                    report.outcome,
                    Err(Failure::TurnLimit
                        | Failure::OutputInvalid(_)
                        | Failure::Provider(ProviderError::RequestLimit))
                ));
                assert!(
                    matches!(report.messages.last(), Some(Message::User(text)) if text.contains("agsdl_submit_result"))
                );
            } else {
                assert_eq!(report.outcome.unwrap().text, raw);
            }
            assert!(port
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|entry| entry.0 == "textual call on turn 1"));
        }
    }
}

#[tokio::test]
async fn cancelling_delegation_releases_the_parent_attempt_for_the_next_work() {
    struct StopOnChild(RunRequestBudget);
    #[async_trait]
    impl WorkPort for StopOnChild {
        async fn event(&self, event: Event<'_>, cancel: &CancellationToken) -> Result<(), Failure> {
            if matches!(
                event,
                Event::ProviderUsage(ProviderUsage {
                    request: RequestKind::Delegate,
                    ..
                })
            ) {
                assert!(self.0.idle_checkpoint().is_none());
                cancel.cancel();
            }
            Ok(())
        }
    }

    let (_dir, _, harness) = fixture(
        [
            vec![
                call("lookup", "delegate", r#"{"task":"Review the changelog"}"#),
                finish(Finish::ToolCalls),
            ],
            vec![Ok(Chunk::Text("Child result".into())), finish(Finish::Stop)],
            vec![finish(Finish::Stop)],
        ],
        json!({}),
    );
    let run = RunRequestBudget::new(std::num::NonZeroU32::MIN.saturating_add(2));
    let harness = harness
        .with_delegation()
        .with_run_request_budget(Some(run.clone()));
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(
            work(true),
            &StopOnChild(run.clone()),
            inbox,
            CancellationToken::new(),
        )
        .await;
    assert!(
        matches!(report.outcome, Err(Failure::Cancelled)),
        "{:?}",
        report.outcome
    );
    assert_eq!(report.usage.unwrap().wire_attempts, 2);
    assert!(run.idle_checkpoint().is_some());
    assert_eq!(run.remaining(), 1);
    let (_, inbox) = mpsc::channel(1);
    let later = harness
        .run(work(false), &(), inbox, CancellationToken::new())
        .await;
    assert!(later.outcome.is_ok(), "{:?}", later.outcome);
    assert_eq!(run.remaining(), 0);
}

#[tokio::test]
async fn h14_default_run_request_budget_is_fresh_and_explicit_budget_is_shared() {
    for explicitly_shared in [false, true] {
        let (_, _, mut harness) = fixture(
            std::iter::repeat_n(vec![finish(Finish::Stop)], 2),
            json!({}),
        );
        if explicitly_shared {
            harness = harness
                .with_run_request_budget(Some(RunRequestBudget::new(std::num::NonZeroU32::MIN)));
        }
        for second in [false, true] {
            let (_, inbox) = mpsc::channel(1);
            let report = harness
                .run(work(false), &(), inbox, CancellationToken::new())
                .await;
            let usage = report.usage.unwrap();
            assert_eq!(usage.run_wire_attempts, Some(1));
            if explicitly_shared && second {
                assert!(matches!(
                    report.outcome,
                    Err(Failure::Provider(ProviderError::RunRequestLimit))
                ));
                assert_eq!(usage.failure, Some("runRequestLimit"));
            } else {
                assert!(report.outcome.is_ok());
                assert_eq!(usage.wire_attempts, 1);
            }
        }
    }
}
