use std::{collections::BTreeMap, sync::Mutex};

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
async fn textual_tool_call_gets_one_retry_without_dispatch_or_early_forcing() {
    let raw = "<function=write>\n<parameter=path>ghost.txt</parameter>\n</function>";
    for repeated in [false, true] {
        let reply = vec![Ok(Chunk::Text(raw.into())), finish(Finish::Stop)];
        let next = if repeated {
            reply.clone()
        } else {
            vec![call("read", "list", "{}"), finish(Finish::ToolCalls)]
        };
        let (dir, script, harness) = fixture(
            [
                reply,
                next,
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
        assert_eq!(outcome.text, if repeated { raw } else { "" });
        assert!(!dir.path().join("ghost.txt").exists());
        let requests = script.requests.lock().unwrap();
        assert_eq!(
            requests[1].messages.last(),
            Some(&Message::User(turn::TEXTUAL_CALL_PROMPT.into()))
        );
        assert!(!requests[1].forced);
        assert_eq!(requests[2].forced, repeated);
    }
}

#[test]
fn textual_tool_call_detection_requires_a_known_tool_and_call_shape() {
    let (_, _, harness) = fixture([], json!({}));
    let tools = harness.registry.tool_definitions();
    for text in [
        r#"<tool_call>{"name":"glob","arguments":{"pattern":"*.rs"}}</tool_call>"#,
        r#"<tool_call><function=glob><parameter=pattern>*.rs</parameter></function></tool_call>"#,
        r#"{"name":"list","parameters":{}}"#,
        r#"{"type":"function","function":{"name":"list","arguments":"{}"}}"#,
    ] {
        assert!(turn::textual_tool_call(text, tools), "{text}");
    }
    for text in [
        r#"Result: <function=list></function>"#,
        r#"{"name":"list","status":"done"}"#,
        r#"{"name":"list","description":"Lists files.","parameters":{}}"#,
        r#"{"type":"function","function":{"name":"list","parameters":{"type":"object","properties":{}}}}"#,
        r#"{"name":"list","arguments":"Description of list arguments"}"#,
        r#"<tool_call>{"name":"unknown","arguments":{}}</tool_call>"#,
        r#"<function=list>plain answer</function>"#,
    ] {
        assert!(!turn::textual_tool_call(text, tools), "{text}");
    }
}

#[test]
fn repeated_calls_with_changing_results_can_keep_polling() {
    let mut repetition = repetition::Repetition::default();
    for step in 0..6 {
        let id = step.to_string();
        let exchange = Message::Assistant {
            text: String::new(),
            reasoning: String::new(),
            calls: vec![ToolCall {
                id: id.clone(),
                name: "status".into(),
                arguments: "{}".into(),
            }],
            replay: None,
        };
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
