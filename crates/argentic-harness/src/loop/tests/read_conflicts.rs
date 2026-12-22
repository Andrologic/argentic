use super::*;

struct Editor(std::path::PathBuf);
#[async_trait]
impl WorkPort for Editor {
    async fn event(&self, event: Event<'_>, _: &CancellationToken) -> Result<(), Failure> {
        if let Event::ToolResult { call, content, .. } = event {
            match call.id.as_str() {
                "first" => {
                    assert!(content.contains("original"), "{content}");
                    std::fs::write(&self.0, "external change").unwrap();
                }
                "again" | "visible" => assert!(content.contains("external change")),
                "hidden" | "other-0" => {
                    // Assert the page existed before compaction. A budget error
                    // on a first read would leave no observed revision at all.
                    let page = serde_json::from_str::<Value>(content).unwrap();
                    let expected = if call.id == "hidden" {
                        "external change"
                    } else {
                        "unrelated"
                    };
                    assert!(
                        page["text"].as_str().is_some_and(|s| s.contains(expected)),
                        "{}: {content}",
                        call.id
                    );
                }
                "premature" | "stale" => {
                    assert!(content.contains("changed since the last read"), "{content}");
                    assert_eq!(std::fs::read_to_string(&self.0).unwrap(), "external change");
                }
                "blind" => assert_eq!(std::fs::read_to_string(&self.0).unwrap(), "external change"),
                _ => {}
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_failed_file_change_must_be_seen_before_submitting() {
    for (name, arguments) in [
        ("write", r#"{"path":"notes","content":"overwrite"}"#),
        (
            "edit",
            r#"{"path":"notes","old_text":"original","new_text":"new"}"#,
        ),
        (
            "apply_patch",
            r#"{"patch_text":"*** Begin Patch\n*** Update File: notes\n@@ original\n+new\n*** End Patch"}"#,
        ),
    ] {
        let (dir, script, harness) = fixture(
            [
                vec![
                    call("first", "read", r#"{"path":"notes"}"#),
                    finish(Finish::ToolCalls),
                ],
                vec![
                    call("change", name, arguments),
                    call("early", SUBMIT_RESULT, r#"{"results":{"answer":"done"}}"#),
                    call("late", "write", r#"{"path":"late","content":"ignored"}"#),
                    call(
                        "again-submit",
                        SUBMIT_RESULT,
                        r#"{"results":{"answer":"done"}}"#,
                    ),
                    finish(Finish::ToolCalls),
                ],
                vec![
                    call(
                        "report",
                        SUBMIT_RESULT,
                        r#"{"results":{"answer":"blocked"}}"#,
                    ),
                    finish(Finish::ToolCalls),
                ],
            ],
            json!({}),
        );
        let path = dir.path().join("notes");
        std::fs::write(&path, "original").unwrap();
        let (_, inbox) = mpsc::channel(1);
        let mut job = work(true);
        job.max_corrections = 0;
        let report = harness
            .run(job, &Editor(path.clone()), inbox, CancellationToken::new())
            .await;
        let outcome = report.outcome.unwrap();
        assert_eq!(
            outcome.submission.unwrap()["results"]["answer"],
            "blocked",
            "{name}"
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), "external change");
        assert!(!dir.path().join("late").exists());
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        let messages = &requests[2].messages;
        assert!(messages.iter().any(|message| matches!(message, Message::Tool {call_id, content} if call_id == "change" && content.contains("\"error\""))));
        for id in ["early", "late", "again-submit"] {
            assert!(messages.iter().any(|message| matches!(message, Message::Tool {call_id, content} if call_id == id && content.contains("not executed"))));
        }
    }
}

#[tokio::test]
async fn submission_before_an_action_keeps_the_exchange_paired_without_running_the_tail() {
    for (name, args) in [
        ("write", r#"{"path":"late","content":"unexpected"}"#),
        ("shell", r#"{"command":"echo unexpected > late"}"#),
    ] {
        let (dir, script, harness) = fixture(
            [
                vec![
                    call("early", SUBMIT_RESULT, r#"{"results":{"answer":"early"}}"#),
                    call("late", name, args),
                    finish(Finish::Stop),
                ],
                vec![
                    call(
                        "reviewed",
                        SUBMIT_RESULT,
                        r#"{"results":{"answer":"reviewed"}}"#,
                    ),
                    finish(Finish::ToolCalls),
                ],
            ],
            json!({}),
        );
        let (_, inbox) = mpsc::channel(1);
        let mut job = work(true);
        job.max_corrections = 0;
        let report = harness.run(job, &(), inbox, CancellationToken::new()).await;
        assert_eq!(
            report.outcome.unwrap().submission.unwrap()["results"]["answer"],
            "reviewed"
        );
        assert!(!dir.path().join("late").exists());
        let requests = script.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let messages = &requests[1].messages;
        for id in ["early", "late"] {
            let skipped = messages.iter().filter(|message| {
                matches!(message, Message::Tool {call_id, content}
                    if call_id == id && content.starts_with("Call not executed"))
            });
            assert_eq!(skipped.count(), 1);
        }
        assert!(messages.iter().any(|message| {
            matches!(message, Message::User(text) if text.contains("Result not submitted"))
        }));
    }
}

#[tokio::test]
async fn repeatedly_submitting_before_actions_cannot_bypass_the_loop_limit() {
    let (dir, script, harness) = fixture(
        (0..5).map(|i| {
            vec![
                call(&format!("submit-{i}"), SUBMIT_RESULT, r#"{"results":{}}"#),
                call(
                    &format!("late-{i}"),
                    "write",
                    r#"{"path":"late","content":"unexpected"}"#,
                ),
                finish(Finish::ToolCalls),
            ]
        }),
        json!({"maxTurns":12}),
    );
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(true), &(), inbox, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::ToolLoop)));
    assert_eq!(script.requests.lock().unwrap().len(), 5);
    assert!(!dir.path().join("late").exists());
}

#[tokio::test]
async fn successful_writes_can_still_share_a_turn_with_submission() {
    let (dir, _, harness) = fixture(
        [vec![
            call("read", "read", r#"{"path":"missing"}"#),
            call("change", "write", r#"{"path":"notes","content":"new"}"#),
            call("report", SUBMIT_RESULT, r#"{"results":{}}"#),
            finish(Finish::ToolCalls),
        ]],
        json!({"maxTurns":1}),
    );
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(true), &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.unwrap().submission.is_some());
    assert_eq!(
        std::fs::read_to_string(dir.path().join("notes")).unwrap(),
        "new"
    );
}

#[tokio::test]
async fn repeated_early_submissions_cannot_bypass_turn_or_loop_limits() {
    for (limit, expected) in [(1, 1), (12, 5)] {
        let (_dir, script, harness) = fixture(
            (0..expected).map(|i| {
                vec![
                    call(
                        &format!("edit-{i}"),
                        "edit",
                        r#"{"path":"missing","old_text":"old","new_text":"new"}"#,
                    ),
                    call(&format!("submit-{i}"), SUBMIT_RESULT, r#"{"results":{}}"#),
                    finish(Finish::ToolCalls),
                ]
            }),
            json!({"maxTurns":limit}),
        );
        let (_, inbox) = mpsc::channel(1);
        let report = harness
            .run(work(true), &(), inbox, CancellationToken::new())
            .await;
        assert!(
            matches!(
                (limit, &report.outcome),
                (1, Err(Failure::TurnLimit)) | (12, Err(Failure::ToolLoop))
            ),
            "{:?}",
            report.outcome
        );
        assert_eq!(script.requests.lock().unwrap().len(), expected);
    }
}

#[tokio::test]
async fn a_plan_blocked_submission_does_not_reset_the_failed_change_streak() {
    let (dir, script, harness) = fixture(
        (0..12).map(|i| {
            vec![
                call(&format!("first-{i}"), SUBMIT_RESULT, r#"{"results":{}}"#),
                call(
                    &format!("write-{i}"),
                    "write",
                    r#"{"path":"notes","content":"new"}"#,
                ),
                call(&format!("last-{i}"), SUBMIT_RESULT, r#"{"results":{}}"#),
                finish(Finish::ToolCalls),
            ]
        }),
        json!({"maxTurns":12}),
    );
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .with_plan(PlanMode::Auto)
        .run(work(true), &(), inbox, CancellationToken::new())
        .await;
    assert!(
        matches!(report.outcome, Err(Failure::ToolLoop)),
        "{:?}",
        report.outcome
    );
    assert_eq!(script.requests.lock().unwrap().len(), 5);
    assert!(!dir.path().join("notes").exists());
}

#[tokio::test]
async fn repeated_controller_corrections_still_use_the_work_contract() {
    struct Check;
    #[async_trait]
    impl WorkPort for Check {
        async fn decide(
            &self,
            proposal: Proposal<'_>,
            _: Option<&str>,
            _: &CancellationToken,
        ) -> Result<Decision, Failure> {
            let Proposal::Submit { turn, .. } = proposal else {
                panic!("expected a submission")
            };
            Ok(if turn < 6 {
                Decision::CorrectCheck("try again".into())
            } else {
                Decision::Accept
            })
        }
    }

    let (_dir, script, harness) = fixture(
        (0..6).map(|i| {
            vec![
                call(&format!("submit-{i}"), SUBMIT_RESULT, r#"{"results":{}}"#),
                finish(Finish::ToolCalls),
            ]
        }),
        json!({"maxTurns":6}),
    );
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(true), &Check, inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.unwrap().submission.is_some());
    assert_eq!(script.requests.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn rereading_and_overwriting_in_one_reply_cannot_adopt_an_external_edit() {
    let read = r#"{"path":"notes"}"#;
    let (dir, _, harness) = fixture(
        [
            vec![call("first", "read", read), finish(Finish::ToolCalls)],
            vec![
                call("again", "read", read),
                call(
                    "premature",
                    "write",
                    r#"{"path":"notes","content":"overwrite"}"#,
                ),
                finish(Finish::ToolCalls),
            ],
            vec![
                call(
                    "merged",
                    "write",
                    r#"{"path":"notes","content":"external change + edit"}"#,
                ),
                finish(Finish::ToolCalls),
            ],
            vec![finish(Finish::Stop)],
        ],
        json!({}),
    );
    let path = dir.path().join("notes");
    std::fs::write(&path, "original").unwrap();
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(
            work(false),
            &Editor(path.clone()),
            inbox,
            CancellationToken::new(),
        )
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    assert_eq!(
        std::fs::read_to_string(path).unwrap(),
        "external change + edit"
    );
}

#[tokio::test]
async fn a_full_page_shortened_before_delivery_does_not_authorize_replacement() {
    let (dir, script, harness) = fixture(
        [
            vec![
                call("read", "read", r#"{"path":"notes"}"#),
                finish(Finish::ToolCalls),
            ],
            vec![
                call("blind", "write", r#"{"path":"notes","content":"lost"}"#),
                finish(Finish::ToolCalls),
            ],
            vec![finish(Finish::Stop)],
        ],
        json!({"maxOutputTokens":2048}),
    );
    let file = dir.path().join("notes");
    let original = "long line ".repeat(2_800);
    std::fs::write(&file, &original).unwrap();
    script.open_errors.lock().unwrap().insert(
        2,
        (
            DeliveryStatus::NotDelivered,
            ProviderError::ContextBudgetExceeded {
                window: 8192,
                input: Some(10_000),
                requested: 2048,
            },
        ),
    );
    let (_, inbox) = mpsc::channel(1);
    let report = harness
        .run(work(false), &(), inbox, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    for (index, marker) in [(1, original.as_str()), (2, "[truncated]")] {
        assert!(requests[index]
            .messages
            .iter()
            .any(|message| matches!(message,
            Message::Tool { call_id, content } if call_id == "read" && content.contains(marker))));
    }
    assert!(
        requests[3].messages.iter().any(|message| matches!(message,
        Message::Tool { call_id, content } if call_id == "blind" && content.contains("\"error\"")))
    );
    assert_eq!(std::fs::read_to_string(file).unwrap(), original);
}

#[tokio::test]
async fn omitted_reread_does_not_clear_a_conflict_until_the_model_sees_a_fresh_page() {
    for window_delta in [-100, 0, 100] {
        check_omitted_reads(window_delta).await;
    }
}

async fn check_omitted_reads(window_delta: i32) {
    let read = r#"{"path":"notes"}"#;
    let write = r#"{"path":"notes","content":"overwrite"}"#;
    // The read budget now prevents this pressure from reads alone. Fill the
    // rest of the same exchange with large search results.
    let mut batch = vec![
        call("hidden", "read", read),
        call("other-0", "read", r#"{"path":"other-0"}"#),
    ];
    for i in 1..22 {
        batch.push(call(
            &format!("other-{i}"),
            "grep",
            &format!(r#"{{"pattern":"unrelated","include":"other-{i}"}}"#),
        ));
    }
    batch.push(finish(Finish::ToolCalls));
    let (dir, script, harness) = fixture(
        [
            vec![call("first", "read", read), finish(Finish::ToolCalls)],
            vec![call("stale", "write", write), finish(Finish::ToolCalls)],
            batch,
            vec![
                call("blind", "write", write),
                call(
                    "blind-first",
                    "write",
                    r#"{"path":"other-0","content":"overwrite"}"#,
                ),
                finish(Finish::ToolCalls),
            ],
            vec![call("visible", "read", read), finish(Finish::ToolCalls)],
            vec![
                call(
                    "merged",
                    "write",
                    r#"{"path":"notes","content":"external change + edit"}"#,
                ),
                finish(Finish::ToolCalls),
            ],
            vec![finish(Finish::Stop)],
        ],
        json!({"maxTurns":16,"maxOutputTokens":2048,"compaction":{"keepRecentTurns":8}}),
    );
    let path = dir.path().join("notes");
    std::fs::write(&path, "original\n".repeat(3000)).unwrap();
    for i in 0..22 {
        std::fs::write(
            dir.path().join(format!("other-{i}")),
            "unrelated\n".repeat(1000),
        )
        .unwrap();
    }
    let (_, inbox) = mpsc::channel(1);
    // Keep room for both reads but not the search results, independently
    // of the catalogue. The generation reserve is a quarter of the window.
    let tools = Harness::base_tool_bytes(&harness.registry, PlanMode::Off, false);
    let input = compaction::estimated_input_tokens(0, tools, 1.0) + 1_900;
    let window = ((input * 4 / 3) as u32)
        .checked_add_signed(window_delta)
        .unwrap();
    let report = harness
        .with_context_window(Some(window))
        .run(
            work(false),
            &Editor(path.clone()),
            inbox,
            CancellationToken::new(),
        )
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 7);
    assert!(requests[3]
        .messages
        .iter()
        .any(|m| matches!(m, Message::User(text) if text.contains("omitted"))));
    assert!(!requests[3]
        .messages
        .iter()
        .any(|m| matches!(m, Message::Tool { .. })));
    for id in ["blind", "blind-first"] {
        assert!(
            requests[4].messages.iter().any(|m| matches!(m,
            Message::Tool { call_id, content }
            if call_id == id && content.contains("changed since the last read"))),
            "{id} at window {window}"
        );
    }
    assert!(requests[5]
        .messages
        .iter()
        .any(|m| matches!(m, Message::Tool { call_id, content }
        if call_id == "visible" && content.contains("external change"))));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("other-0")).unwrap(),
        "unrelated\n".repeat(1000)
    );
    assert_eq!(
        std::fs::read_to_string(path).unwrap(),
        "external change + edit"
    );
}
