use super::*;

/// Reads files one by one, following cursors, then answers from the findings
/// still in its context. Each finding closes one of its own replies. Previews never cut
/// those, so only summaries and omissions decide what the answer contains.
struct Auditor {
    turns: usize,
    /// Rows of about 20 bytes in each file.
    rows: usize,
    window: u32,
    /// Real tokenization. The harness assumes three bytes per token.
    bytes_per_token: f64,
    /// Tokens a summary needs, reasoning included.
    summary_tokens: u32,
    reports_usage: bool,
    state: Mutex<Audit>,
}

#[derive(Debug, Default)]
struct Audit {
    turn: usize,
    answer: Vec<usize>,
    summaries: usize,
    truncated: usize,
    /// Requests the provider refused because the prompt was too large.
    rejected: usize,
    /// Read calls that returned no data for lack of room.
    exhausted: usize,
    pages: usize,
    smallest_reply: Option<u32>,
}

fn finding(turn: usize) -> String {
    format!("FINDING-{turn:03}-{:05}", turn * 7919 % 100_000)
}

#[async_trait]
impl Provider for Auditor {
    async fn stream(
        &self,
        request: Request<'_>,
        _: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        request.delivery.charge_attempt()?;
        let mut state = self.state.lock().unwrap();
        let tools = compaction::tool_bytes(request.tools);
        let bytes = history_bytes(request.messages) + tools;
        let prompt = (bytes as f64 / self.bytes_per_token) as u32;
        if prompt + request.max_output_tokens > self.window {
            state.rejected += 1;
            return Err(ProviderError::ContextBudgetExceeded {
                window: self.window,
                input: Some(prompt),
                requested: request.max_output_tokens,
            });
        }
        request.delivery.report(DeliveryStatus::Accepted);
        let known = || {
            let seen = format!("{:?}", request.messages);
            (0..self.turns).filter(move |turn| seen.contains(&finding(*turn)))
        };
        let (chunks, finish, tokens) = if request.tools.is_empty() {
            state.summaries += 1;
            if request.max_output_tokens >= self.summary_tokens {
                let findings: Vec<_> = known().map(finding).collect();
                let text = format!("{}\n{}", "Checked callers. ".repeat(90), findings.join(" "));
                (vec![Chunk::Text(text)], Finish::Stop, self.summary_tokens)
            } else {
                let thought = Chunk::Reasoning("Weighing what matters. ".repeat(90));
                (vec![thought], Finish::Length, request.max_output_tokens)
            }
        } else {
            let room = request.max_output_tokens;
            let last = match request.messages.last() {
                Some(Message::Tool { content, .. }) => crate::json::value(content).unwrap(),
                _ => Value::Null,
            };
            let cursor = last["next_cursor"].as_str();
            let exhausted = last["error"]
                .as_str()
                .is_some_and(|error| error.starts_with("Read budget"));
            state.exhausted += usize::from(exhausted);
            state.smallest_reply = Some(state.smallest_reply.map_or(room, |low| low.min(room)));
            if room < 1_000 {
                state.truncated += 1;
                (vec![Chunk::Text("I".into())], Finish::Length, room)
            } else if cursor.is_some() || exhausted {
                state.pages += 1;
                let path = format!("{}.txt", state.turn - 1);
                let read = Chunk::ToolCall(ToolCall {
                    id: format!("page-{}", state.pages),
                    name: "read".into(),
                    arguments: json!({"path":path,"cursor":cursor}).to_string(),
                });
                (vec![read], Finish::ToolCalls, 60)
            } else if state.turn == self.turns {
                state.answer = known().collect();
                (vec![Chunk::Text("Done".into())], Finish::Stop, 500)
            } else {
                let turn = state.turn;
                state.turn += 1;
                let prose = "I compared the parser with its callers. ".repeat(75);
                let text = format!("{prose}{}", finding(turn));
                let arguments = json!({"path":format!("{turn}.txt")}).to_string();
                let read = Chunk::ToolCall(ToolCall {
                    id: format!("read-{turn}"),
                    name: "read".into(),
                    arguments,
                });
                (vec![Chunk::Text(text), read], Finish::ToolCalls, 900)
            }
        };
        let usage = self.reports_usage.then_some(Usage {
            prompt_tokens: u64::from(prompt),
            completion_tokens: u64::from(tokens),
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            reasoning_tokens: None,
        });
        let end = Chunk::End { finish, usage };
        Ok(Box::pin(futures::stream::iter(
            chunks.into_iter().chain([end]).map(Ok),
        )))
    }
}

async fn audit(auditor: Auditor) -> Audit {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    for turn in 0..auditor.turns {
        let rows =
            (0..auditor.rows).map(|row| format!("{turn},{row:03},{:08x}\n", turn * 7919 + row));
        std::fs::write(root.join(format!("{turn}.txt")), rows.collect::<String>()).unwrap();
    }
    let policy = Policy::compile(&root, None, Some(Preset::Workspace), None, &[]).unwrap();
    let registry = Registry::new(&[root], policy, json!(true)).unwrap();
    let settings = Settings::resolve(&json!({}), &json!({}), &json!({})).unwrap();
    let window = auditor.window;
    let auditor = Arc::new(auditor);
    let harness = Harness::new(auditor.clone(), Arc::new(registry), settings)
        .with_context_window(Some(window));
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(false), &(), inbox, CancellationToken::new())
        .await;
    let state = std::mem::take(&mut *auditor.state.lock().unwrap());
    assert!(
        report.outcome.is_ok(),
        "{window}: {:?} {state:?}",
        report.outcome
    );
    state
}

fn auditor(window: u32, turns: usize, rows: usize) -> Auditor {
    Auditor {
        turns,
        rows,
        window,
        bytes_per_token: 3.9,
        summary_tokens: 2_221,
        reports_usage: true,
        state: Mutex::default(),
    }
}

#[tokio::test]
async fn long_missions_answer_from_early_middle_and_recent_findings() {
    // Prose, then data with half the bytes per token the harness assumes.
    for (window, turns, bytes_per_token, summary_tokens) in [
        (16_384, 35, 3.9, 2_221),
        (32_768, 80, 3.9, 6_162),
        (65_536, 85, 3.9, 6_162),
        (131_072, 90, 3.9, 6_162),
        (32_768, 40, 1.5, 6_162),
        (65_536, 80, 1.5, 6_162),
        (131_072, 90, 1.5, 6_162),
    ] {
        for reports_usage in [true, false] {
            let state = audit(Auditor {
                bytes_per_token,
                summary_tokens,
                reports_usage,
                ..auditor(window, turns, 20)
            })
            .await;
            let label = format!("{window} {bytes_per_token} {reports_usage}");
            assert_eq!(state.answer, (0..turns).collect::<Vec<_>>(), "{label}");
            assert!(state.summaries > 0);
            assert_eq!(state.truncated, 0);
            // The first rejection corrects the estimate for the whole work.
            assert!(state.rejected <= 1, "{label}: {}", state.rejected);
        }
    }
}

#[tokio::test]
async fn reads_free_context_before_their_pages_become_useless() {
    for (bytes_per_token, files) in [(3.9, 45), (2.0, 30)] {
        let state = audit(Auditor {
            bytes_per_token,
            ..auditor(32_768, files, 150)
        })
        .await;
        assert_eq!(state.answer, (0..files).collect::<Vec<_>>());
        assert_eq!(state.exhausted, 0);

        // Without summaries, dropping old exchanges must still let reads go on.
        let state = audit(Auditor {
            bytes_per_token,
            summary_tokens: u32::MAX,
            ..auditor(32_768, files, 150)
        })
        .await;
        assert_eq!(state.answer.last(), Some(&(files - 1)));
        assert_eq!(state.summaries, 2);
        assert!(state.exhausted <= 4, "{}", state.exhausted);
    }
}

#[tokio::test]
async fn failing_summaries_stop_after_two_attempts_and_replies_keep_their_room() {
    for window in [16_384, 32_768, 65_536] {
        let state = audit(Auditor {
            summary_tokens: u32::MAX,
            ..auditor(window, 70, 20)
        })
        .await;
        assert_eq!(state.summaries, 2);
        assert_eq!(state.truncated, 0);
        assert!(
            state.smallest_reply >= Some(4_096),
            "{:?}",
            state.smallest_reply
        );
        assert!(state.answer.ends_with(&[66, 67, 68, 69]));
    }
}

#[tokio::test]
async fn omissions_keep_the_running_summary_once_no_more_summaries_are_allowed() {
    let state = audit(auditor(16_384, 60, 20)).await;
    assert_eq!(
        state.summaries,
        compaction::MAX_SUMMARY_REQUESTS_PER_WORK as usize
    );
    assert!(state.answer.starts_with(&[0, 1, 2, 3]));
    assert!(state.answer.ends_with(&[56, 57, 58, 59]));
}

#[tokio::test]
async fn a_cramped_read_keeps_history_that_cannot_free_enough_context() {
    let (dir, script, harness) = fixture(
        [
            vec![
                call("read", "read", r#"{"path":"notes"}"#),
                Ok(Chunk::End {
                    finish: Finish::ToolCalls,
                    usage: Some(Usage {
                        prompt_tokens: 23_000,
                        completion_tokens: 10,
                        cache_read_tokens: 0,
                        cache_creation_tokens: 0,
                        reasoning_tokens: None,
                    }),
                }),
            ],
            vec![finish(Finish::Stop)],
        ],
        json!({"compaction":{"keepRecentTurns":1}}),
    );
    std::fs::write(dir.path().join("notes"), "note\n".repeat(2_000)).unwrap();
    let mut work = work(false);
    work.messages[1] = Message::User("Mission ".repeat(7_500));
    add_tool_result(&mut work, "old", "x".repeat(600));
    let original = work.messages.clone();
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(32_768))
        .run(work, &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].messages.starts_with(&original));
    assert!(matches!(requests[1].messages.last(),
        Some(Message::Tool { content, .. }) if content.contains("next_cursor")));
}
