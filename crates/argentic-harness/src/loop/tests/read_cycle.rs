use super::*;

fn alternating_files(reads: u32) -> (tempfile::TempDir, Arc<Script>, Harness) {
    let turns = (0..reads)
        .map(|step| {
            let args = match step % 4 {
                0 => r#"{"path":"a","root":0}"#,
                2 => r#"{ "root": 0, "path": "a" }"#,
                _ => r#"{"path":"b"}"#,
            };
            vec![
                call(&format!("read-{step}"), "read", args),
                finish(Finish::ToolCalls),
            ]
        })
        .chain([vec![
            call("done", SUBMIT_RESULT, r#"{"results":{}}"#),
            finish(Finish::ToolCalls),
        ]]);
    let (dir, script, harness) = fixture(turns, json!({"maxTurns":32}));
    std::fs::write(dir.path().join("a"), "First").unwrap();
    std::fs::write(dir.path().join("b"), "Second").unwrap();
    (dir, script, harness)
}

#[tokio::test]
async fn alternating_read_cycle_warns_once_and_stops_before_the_turn_limit() {
    let (_dir, script, harness) = alternating_files(32);
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(true), &(), inbox, CancellationToken::new())
        .await;
    let usage = report.usage.unwrap();
    assert_eq!(usage.wire_attempts, 10);
    assert_eq!(usage.failure, Some("toolLoop"));
    assert!(matches!(report.outcome, Err(Failure::ToolLoop)));
    let prompt = Message::User(repetition::SUBMISSION_PROMPT.into());
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests[6].messages.last(), Some(&prompt));
    assert_eq!(report.messages.iter().filter(|m| **m == prompt).count(), 1);
    let results: Vec<_> = report
        .messages
        .iter()
        .filter_map(|m| match m {
            Message::Tool { content, .. } => Some(content),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 10);
    assert!(results
        .chunks_exact(2)
        .all(|pair| pair[0].contains("First") && pair[1].contains("Second")));
}

#[tokio::test]
async fn model_can_submit_immediately_after_the_warning() {
    let (_dir, script, harness) = alternating_files(6);
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(true), &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.unwrap().submission.is_some());
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 7);
    assert!(!requests[6].forced);
    assert_eq!(
        requests[6].messages.last(),
        Some(&Message::User(repetition::SUBMISSION_PROMPT.into()))
    );
}

#[tokio::test]
async fn steering_during_a_read_cycle_resets_it_and_allows_submission() {
    struct Port(AtomicU32);

    #[async_trait]
    impl WorkPort for Port {
        async fn take_steer(&self, _: &CancellationToken) -> Result<Option<Steer>, Failure> {
            Ok(
                (self.0.fetch_add(1, Ordering::Relaxed) == 4).then(|| Steer {
                    id: "check".into(),
                    message: "Check again".into(),
                    reference: None,
                    consumed: oneshot::channel().0,
                }),
            )
        }
    }

    let (_dir, _, harness) = alternating_files(10);
    let (_, inbox) = mpsc::channel(1);
    let port = Port(AtomicU32::new(0));
    let report = harness
        .run(work(true), &port, inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.unwrap().submission.is_some());
    assert!(report
        .messages
        .contains(&Message::User("Check again".into())));
    assert!(!report
        .messages
        .contains(&Message::User(repetition::SUBMISSION_PROMPT.into())));
}

fn observe_batch(
    repetition: &mut repetition::Repetition,
    batch: &[(&str, &str, &str)],
) -> Result<bool, Failure> {
    let mut calls = Vec::new();
    let mut results = Vec::new();
    for (index, &(name, arguments, content)) in batch.iter().enumerate() {
        calls.push(ToolCall {
            id: index.to_string(),
            name: name.into(),
            arguments: arguments.into(),
        });
        results.push(Message::Tool {
            call_id: index.to_string(),
            content: content.into(),
        });
    }
    let exchange = Message::Assistant {
        text: String::new(),
        reasoning: String::new(),
        calls,
        replay: None,
    };
    repetition.observe(&exchange, &results)
}

#[test]
fn read_cycles_count_whole_batches_of_up_to_four_turns() {
    for period in 2..=5 {
        let mut repetition = repetition::Repetition::default();
        for step in 1..=5 * period {
            let args = format!(r#"{{"path":"{}"}}"#, step % period);
            let batch = [("list", "{}", "files"), ("read", &args, "data")];
            let decision = observe_batch(&mut repetition, &batch);
            if period <= 4 && step == 5 * period {
                assert!(matches!(decision, Err(Failure::ToolLoop)));
            } else {
                assert_eq!(decision.unwrap(), period <= 4 && step == 3 * period);
            }
        }
    }
}

#[test]
fn read_cycle_does_not_repeat_an_error_warning() {
    let denied = r#"{"error":"denied"}"#;
    let calls = [
        ("list", "{}", denied),
        ("glob", "{}", denied),
        ("grep", "{}", denied),
        ("read", "{}", "data"),
    ];
    for period in [2, 4] {
        let mut repetition = repetition::Repetition::default();
        for step in 1..=5 * period {
            let decision = observe_batch(&mut repetition, &[calls[(step - 1) % period]]);
            if step == 5 * period {
                assert!(matches!(decision, Err(Failure::ToolLoop)));
            } else {
                assert_eq!(decision.unwrap(), step == 3, "period {period}, step {step}");
            }
        }
    }
}

#[test]
fn read_cycles_ignore_changing_results_and_break_on_other_tools() {
    for tool in ["read", "write", "shell", "status", SUBMIT_RESULT] {
        let mut repetition = repetition::Repetition::default();
        for step in 0..24 {
            let content = if tool == "read" && step % 4 == 2 {
                "changed"
            } else {
                "data"
            };
            let name = if step % 2 == 0 { tool } else { "list" };
            let batch = [("glob", "{}", content), (name, "{}", "data")];
            assert!(!observe_batch(&mut repetition, &batch).unwrap(), "{tool}");
        }
    }
}

#[test]
fn read_cycle_restarts_after_a_mutation_or_submission() {
    for tool in ["write", SUBMIT_RESULT] {
        let mut repetition = repetition::Repetition::default();
        for _ in 0..2 {
            for step in 1..=8 {
                let name = if step % 2 == 0 { "list" } else { "glob" };
                let warning = observe_batch(&mut repetition, &[(name, "{}", "data")]).unwrap();
                assert_eq!(warning, step == 6);
            }
            let mixed = [("list", "{}", "data"), (tool, "{}", "ok")];
            assert!(!observe_batch(&mut repetition, &mixed).unwrap());
        }
    }
}
