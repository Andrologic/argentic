use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use argentic_harness::{
    config::Settings,
    policy::{Action, Effect, Preset, ReadPolicy, Rule},
    providers::{
        Chunk, Finish, Message, Provider, ProviderError, ProviderStream, Request, ScriptedProvider,
        ToolCall, ToolChoice, Usage,
    },
    r#loop::{Event, Failure, Harness, Hook, ReviewBudget, Steer, Work, WorkPort},
    tools::{
        Approval, Authorizer, DispatchAction, DispatchPolicy, Extensions, Page, Registry,
        ToolOutput,
    },
};
use async_trait::async_trait;
use futures::FutureExt;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio_util::sync::CancellationToken;

#[path = "engine/guidance.rs"]
mod guidance;
#[path = "engine/shell_output.rs"]
mod shell_output;

fn call(id: &str, name: &str, arguments: Value) -> Chunk {
    Chunk::ToolCall(ToolCall {
        id: id.into(),
        name: name.into(),
        arguments: arguments.to_string(),
    })
}

fn submit(id: &str, results: Value) -> Chunk {
    call(id, "agsdl_submit_result", json!({ "results": results }))
}

fn end(finish: Finish) -> Chunk {
    end_with_prompt_usage(finish, 10)
}

fn end_with_prompt_usage(finish: Finish, prompt_tokens: u64) -> Chunk {
    Chunk::End {
        finish,
        usage: Some(Usage {
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            prompt_tokens,
            completion_tokens: 5,
            reasoning_tokens: None,
        }),
    }
}

fn fixture(turns: Vec<Vec<Chunk>>, project: Value) -> (tempfile::TempDir, Harness) {
    fixture_with_provider(Arc::new(scripted(turns)), project)
}

fn scripted(turns: Vec<Vec<Chunk>>) -> ScriptedProvider {
    ScriptedProvider::new(
        turns
            .into_iter()
            .map(|turn| turn.into_iter().map(Ok).collect()),
    )
}

fn fixture_with_provider(
    provider: Arc<dyn Provider>,
    project: Value,
) -> (tempfile::TempDir, Harness) {
    let settings = Settings::resolve(&json!({}), &json!({}), &project).unwrap();
    fixture_with_settings(provider, settings)
}

fn fixture_with_settings(
    provider: Arc<dyn Provider>,
    settings: Settings,
) -> (tempfile::TempDir, Harness) {
    fixture_with_schema(
        provider,
        settings,
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["results"],
            "properties": {"results": {
                "type": "object", "additionalProperties": false, "required": ["answer"],
                "properties": { "answer": {"type": "integer", "enum": [42]} }
            }}
        }),
    )
}

fn fixture_with_schema(
    provider: Arc<dyn Provider>,
    settings: Settings,
    schema: Value,
) -> (tempfile::TempDir, Harness) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("notes.txt"), "result is 42\n").unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
    let registry = Registry::new(&[root], policy, schema).unwrap();
    (dir, Harness::new(provider, Arc::new(registry), settings))
}

fn work(submission_required: bool) -> Work {
    Work {
        model: "script/test".parse().unwrap(),
        reasoning_effort: None,
        messages: vec![Message::User("Read notes.txt, then answer.".into())],
        submission_required,
        max_corrections: 2,
    }
}

#[derive(Default)]
struct Trace(Mutex<Vec<String>>);

#[async_trait]
impl WorkPort for Trace {
    async fn event(&self, event: Event<'_>, _: &CancellationToken) -> Result<(), Failure> {
        let entry = match event {
            Event::ProviderUsage(_) | Event::TextualToolCallUnexecuted { .. } => return Ok(()),
            Event::VisibleText { text, .. } => text.into(),
            Event::Reasoning { .. } => "reasoning".into(),
            Event::ToolResult { call, content, .. } => format!("{} {content}", call.id),
            Event::SteerConsumed { id } => format!("consumed {id}"),
            Event::ProjectInstructionsLoaded { file } => format!("loaded {file}"),
            Event::Compaction {
                summarized_messages,
                truncated_tool_results,
                ..
            } => {
                format!("compacted {summarized_messages} messages and truncated {truncated_tool_results} tool results")
            }
            Event::HistoryPruned {
                before_bytes,
                after_bytes,
                dropped_messages,
            } => {
                assert!(before_bytes > 32 * 1024 * 1024);
                assert!(after_bytes <= 32 * 1024 * 1024);
                format!("pruned {dropped_messages} messages")
            }
        };
        self.0.lock().unwrap().push(entry);
        Ok(())
    }
}

#[tokio::test]
async fn reads_and_submits_a_valid_result() {
    let (_dir, harness) = fixture(
        vec![
            vec![
                call("read-1", "read", json!({"path":"notes.txt"})),
                call("list-1", "list", json!({})),
                end(Finish::ToolCalls),
            ],
            vec![
                Chunk::Reasoning("hidden".into()),
                Chunk::Text("I found the answer.".into()),
                submit("s1", json!({"answer":42.0})),
                end(Finish::ToolCalls),
            ],
        ],
        json!({}),
    );
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(4);
    let report = harness
        .run(work(true), &trace, steer, CancellationToken::new())
        .await;
    let outcome = report.outcome.unwrap();
    assert_eq!(
        outcome.submission.unwrap()["results"]["answer"].as_f64(),
        Some(42.0)
    );
    assert_eq!(outcome.text, "I found the answer.");
    let events = trace.0.lock().unwrap();
    assert!(events[0].contains("result is 42"));
    assert!(events[1].contains("notes.txt"));
    assert!(!report.physical_end.forced());
}

#[tokio::test]
async fn authorized_reads_overlap_while_asks_and_mutations_stay_ordered() {
    struct Review {
        reads: tokio::sync::Barrier,
        approved: Mutex<Vec<String>>,
        path: std::path::PathBuf,
    }

    #[async_trait]
    impl Authorizer for Review {
        async fn approve(
            &self,
            call: &ToolCall,
            _: Approval<'_>,
            _: &CancellationToken,
        ) -> Result<bool, String> {
            tokio::task::yield_now().await;
            self.approved.lock().unwrap().push(call.id.clone());
            Ok(true)
        }

        async fn revalidate_files(
            &self,
            call: &ToolCall,
            _: &[Approval<'_>],
        ) -> Result<Box<dyn Send + Sync>, String> {
            match call.id.as_str() {
                "prior" => assert!(self.approved.lock().unwrap().is_empty()),
                "early-a" | "early-b" => {
                    self.reads.wait().await;
                }
                "ask-a" => assert_eq!(*self.approved.lock().unwrap(), ["ask-a"]),
                "ask-b" | "write" => assert_eq!(*self.approved.lock().unwrap(), ["ask-a", "ask-b"]),
                "late" => assert_eq!(std::fs::read_to_string(&self.path).unwrap(), "after write"),
                id => panic!("unexpected dispatch {id}"),
            }
            Ok(Box::new(()))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    for path in ["file", "review-a", ".env.local"] {
        std::fs::write(root.join(path), "before write").unwrap();
    }
    let rules = [Rule {
        action: Action::Read,
        effect: Effect::Ask,
        pattern: Some("review-*".into()),
    }];
    let policy =
        ReadPolicy::compile_rules(&root, None, Some(Preset::Workspace), None, &rules).unwrap();
    let registry = Registry::new(std::slice::from_ref(&root), policy, json!(true))
        .unwrap()
        .with_writes()
        .with_authorizer(Arc::new(Review {
            reads: tokio::sync::Barrier::new(2),
            approved: Mutex::default(),
            path: root.join("file"),
        }));
    let provider = scripted(vec![
        // Establish a visible version before the parallel batch. A read
        // authored alongside the replacement cannot authorize it alone.
        vec![
            call("prior", "read", json!({"path":"file"})),
            end(Finish::ToolCalls),
        ],
        vec![
            call("early-a", "read", json!({"path":"file"})),
            call("early-b", "list", json!({})),
            call("ask-a", "read", json!({"path":"review-a"})),
            call("ask-b", "read", json!({"path":".env.local"})),
            call(
                "write",
                "write",
                json!({"path":"file","content":"after write"}),
            ),
            call("late", "read", json!({"path":"file"})),
            end(Finish::ToolCalls),
        ],
        vec![end(Finish::Stop)],
    ]);
    let harness = Harness::new(Arc::new(provider), Arc::new(registry), Settings::default());
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = tokio::time::timeout(
        Duration::from_secs(5),
        harness.run(work(false), &trace, steer, CancellationToken::new()),
    )
    .await
    .unwrap();
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let events = trace.0.lock().unwrap();
    let ids: Vec<_> = events
        .iter()
        .map(|event| event.split_once(' ').unwrap().0)
        .collect();
    assert_eq!(
        ids,
        ["prior", "early-a", "early-b", "ask-a", "ask-b", "write", "late"]
    );
    assert!(events[1].contains("before write"));
    assert!(events[6].contains("after write"));
}

#[tokio::test]
async fn live_ask_waits_for_parallel_reads_then_requests_approval() {
    struct Review {
        live: ReadPolicy,
        parallel_read_finished: std::sync::atomic::AtomicBool,
        prompts: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl Authorizer for Review {
        async fn approve(
            &self,
            call: &ToolCall,
            _: Approval<'_>,
            _: &CancellationToken,
        ) -> Result<bool, String> {
            assert!(self
                .parallel_read_finished
                .load(std::sync::atomic::Ordering::SeqCst));
            self.prompts.lock().unwrap().push(call.id.clone());
            Ok(true)
        }

        async fn revalidate_dispatch(
            &self,
            call: &ToolCall,
            actions: &[DispatchAction<'_>],
        ) -> Result<DispatchPolicy, String> {
            if call.id == "ordinary" {
                tokio::task::yield_now().await;
                self.parallel_read_finished
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            } else if actions[0].approved_by.is_some() {
                assert_eq!(*self.prompts.lock().unwrap(), ["restricted"]);
            }
            Ok(DispatchPolicy::new(()).with_policy(self.live.clone(), false))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::write(root.join("ordinary"), "ordinary text").unwrap();
    std::fs::write(root.join("restricted"), "approved text").unwrap();
    let captured =
        ReadPolicy::compile_rules(&root, None, Some(Preset::Workspace), None, &[]).unwrap();
    let live = ReadPolicy::compile_rules(
        &root,
        None,
        Some(Preset::Workspace),
        None,
        &[Rule {
            action: Action::Read,
            effect: Effect::Ask,
            pattern: Some("restricted".into()),
        }],
    )
    .unwrap();
    let reviewer = Arc::new(Review {
        live,
        parallel_read_finished: Default::default(),
        prompts: Mutex::default(),
    });
    let registry = Registry::new(&[root], captured, json!(true))
        .unwrap()
        .with_authorizer(reviewer.clone());
    let provider = scripted(vec![
        vec![
            call("restricted", "read", json!({"path":"restricted"})),
            call("ordinary", "read", json!({"path":"ordinary"})),
            end(Finish::ToolCalls),
        ],
        vec![end(Finish::Stop)],
    ]);
    let harness = Harness::new(Arc::new(provider), Arc::new(registry), Settings::default());
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(work(false), &trace, steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    assert_eq!(*reviewer.prompts.lock().unwrap(), ["restricted"]);
    let events = trace.0.lock().unwrap();
    assert!(events[0].starts_with("restricted "));
    assert!(events[0].contains("approved text"));
    assert!(events[1].starts_with("ordinary "));
}

mod catalogue {
    use super::*;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    #[derive(Default)]
    pub(super) struct Catalogue {
        revision: AtomicU64,
        pub(super) listings: AtomicUsize,
    }

    #[async_trait]
    impl Extensions for Catalogue {
        fn definitions(&self) -> Vec<argentic_harness::providers::ToolDefinition> {
            self.listings.fetch_add(1, Ordering::Relaxed);
            vec![argentic_harness::providers::ToolDefinition {
                name: "discover".into(),
                description: "Updates an extension schema once.".into(),
                parameters: json!({"title": self.definition_revision()}),
            }]
        }

        fn definitions_change_between_turns(&self) -> bool {
            true
        }

        fn definition_revision(&self) -> Option<u64> {
            Some(self.revision.load(Ordering::Relaxed))
        }

        async fn execute(
            &self,
            _: &ToolCall,
            _: &CancellationToken,
            _: &ToolOutput,
        ) -> Result<Page, String> {
            self.revision.store(1, Ordering::Relaxed);
            Ok(Page {
                text: "ready".into(),
                next_cursor: None,
                overflow: None,
            })
        }
    }
}

#[tokio::test]
async fn dynamic_tool_definitions_are_reused_until_the_catalogue_changes() {
    use std::sync::atomic::Ordering;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
    let catalogue = Arc::new(catalogue::Catalogue::default());
    let registry = Registry::new(&[root], policy, json!(true))
        .unwrap()
        .with_extensions(Vec::new(), catalogue.clone())
        .unwrap();
    let provider = scripted(vec![
        vec![call("first", "list", json!({})), end(Finish::ToolCalls)],
        vec![
            call("discover", "discover", json!({})),
            end(Finish::ToolCalls),
        ],
        vec![call("later", "list", json!({})), end(Finish::ToolCalls)],
        vec![end(Finish::Stop)],
    ]);
    let harness = Harness::new(Arc::new(provider), Arc::new(registry), Settings::default());
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(work(false), &(), steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    assert_eq!(catalogue.listings.load(Ordering::Relaxed), 2);
}

#[derive(Default)]
struct Requests(Mutex<Vec<Vec<Message>>>);

#[async_trait]
impl Hook for Requests {
    async fn prepare_request(
        &self,
        _: u32,
        messages: &mut std::borrow::Cow<'_, [Message]>,
        _: &CancellationToken,
    ) -> Result<(), Failure> {
        self.0.lock().unwrap().push(messages.to_vec());
        Ok(())
    }
}

#[tokio::test]
async fn invalid_submission_is_corrected_in_the_same_instance() {
    let (_dir, harness) = fixture(
        vec![
            vec![
                submit("bad", json!({"answer":"42"})),
                end(Finish::ToolCalls),
            ],
            vec![submit("good", json!({"answer":42})), end(Finish::ToolCalls)],
        ],
        json!({}),
    );
    let requests = Arc::new(Requests::default());
    let harness = harness.with_hook(requests.clone());
    let (_, steer) = mpsc::channel(4);
    let report = harness
        .run(work(true), &(), steer, CancellationToken::new())
        .await;
    assert_eq!(
        report.outcome.unwrap().submission.unwrap()["results"]["answer"],
        42
    );
    let requests = requests.0.lock().unwrap();
    assert_eq!(requests[0][0], requests[1][0]);
    assert!(matches!(&requests[1][1], Message::Assistant { calls, .. } if calls[0].id == "bad"));
    assert!(matches!(&requests[1][2], Message::Tool { call_id, content }
        if call_id == "bad" && content.contains("/results/answer")
            && content.starts_with("Correct the result arguments and call agsdl_submit_result again.\n\n")
            && !content.contains("plain text")));
}

#[tokio::test]
async fn optional_submission_correction_offers_text_and_the_declared_result_keys() {
    for structured in [false, true] {
        let fields = if structured {
            json!({"note":{"type":"string"}, "rating":{"type":"integer"}})
        } else {
            json!({})
        };
        let schema = json!({"type":"object", "additionalProperties": false, "properties":{
            "results":{"type":"object", "properties":fields, "additionalProperties":false}
        }});
        let retry = if structured {
            vec![
                submit("good", json!({"note":"Done."})),
                end(Finish::ToolCalls),
            ]
        } else {
            vec![Chunk::Text("Done.".into()), end(Finish::Stop)]
        };
        let provider = scripted(vec![
            vec![
                submit("bad", json!({"extra":"invented"})),
                end(Finish::ToolCalls),
            ],
            retry,
        ]);
        let (_dir, harness) = fixture_with_schema(Arc::new(provider), Settings::default(), schema);
        let requests = Arc::new(Requests::default());
        let (_, steer) = mpsc::channel(1);
        let outcome = harness
            .with_hook(requests.clone())
            .run(work(false), &(), steer, CancellationToken::new())
            .await
            .outcome
            .unwrap();
        let requests = requests.0.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let Some(Message::Tool { call_id, content }) = requests[1].last() else {
            panic!("expected the submission error in the next request");
        };
        assert_eq!(call_id, "bad");
        let (guidance, diagnostic) = content.split_once("\n\n").unwrap();
        assert!(
            guidance.contains("plain text") && guidance.contains("agsdl_submit_result"),
            "{content}"
        );
        assert!(!guidance.contains("extra"));
        assert!(diagnostic.contains("extra"), "{content}");
        if structured {
            assert!(guidance.contains(r#"["note","rating"]"#), "{guidance}");
            assert_eq!(outcome.submission.unwrap()["results"]["note"], "Done.");
        } else {
            assert!(
                guidance.contains("No keys are allowed in results"),
                "{guidance}"
            );
            assert!(outcome.submission.is_none());
            assert_eq!(outcome.text, "Done.");
        }
    }
}

#[tokio::test]
async fn optional_submission_rejections_exhaust_the_same_correction_budget() {
    let turns = (0..3)
        .map(|id| {
            vec![
                submit(&id.to_string(), json!({"answer": 0})),
                end(Finish::ToolCalls),
            ]
        })
        .collect();
    let (_dir, harness) = fixture(turns, json!({}));
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(work(false), &(), steer, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::OutputInvalid(_))));
}

struct PauseTool {
    entered: Notify,
    released: Notify,
    dropped: Notify,
}

impl PauseTool {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Notify::new(),
            released: Notify::new(),
            dropped: Notify::new(),
        })
    }
}

struct NotifyOnDrop<'a>(&'a Notify);
impl Drop for NotifyOnDrop<'_> {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[async_trait]
impl Hook for PauseTool {
    async fn after_tool_call(
        &self,
        _: u32,
        call: &ToolCall,
        _: &str,
        _: &CancellationToken,
    ) -> Result<(), Failure> {
        if call.name == "read" {
            let _guard = NotifyOnDrop(&self.dropped);
            self.entered.notify_one();
            self.released.notified().await;
        }
        Ok(())
    }
}

struct RecordingProvider {
    requests: Arc<Requests>,
    provider: ScriptedProvider,
}

#[async_trait]
impl Provider for RecordingProvider {
    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        self.requests
            .0
            .lock()
            .unwrap()
            .push(request.messages.to_vec());
        self.provider.stream(request, cancel).await
    }
}

fn recorded_tool_turn(id: &str, output: String) -> [Message; 2] {
    [
        Message::Assistant {
            text: String::new(),
            reasoning: String::new(),
            replay: None,
            calls: vec![ToolCall {
                id: id.into(),
                name: "read".into(),
                arguments: "{}".into(),
            }],
        },
        Message::Tool {
            call_id: id.into(),
            content: output,
        },
    ]
}

#[tokio::test]
async fn compaction_can_truncate_an_old_tool_result_without_a_summary_request() {
    let (_dir, harness) = fixture(
        vec![vec![
            submit("done", json!({"answer":42})),
            end(Finish::ToolCalls),
        ]],
        json!({"compaction":{"keepRecentTurns":1}}),
    );
    let mut work = work(true);
    work.messages
        .extend(recorded_tool_turn("old", "€".repeat(7000)));
    let recent = recorded_tool_turn("recent", "Recent tool result".into());
    work.messages.extend(recent.clone());
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(8192))
        .run(work, &trace, steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    assert!(
        matches!(&report.messages[2], Message::Tool { call_id, content }
        if call_id == "old" && content.len() <= 4096 && content.ends_with("[truncated]"))
    );
    assert_eq!(&report.messages[3..5], &recent);
    assert_eq!(
        trace.0.lock().unwrap()[0],
        "compacted 0 messages and truncated 1 tool results"
    );
}

#[tokio::test]
async fn parallel_reads_share_the_remaining_reported_window_before_compaction() {
    let requests = Arc::new(Requests::default());
    let provider = Arc::new(RecordingProvider {
        requests: requests.clone(),
        provider: scripted(vec![
            vec![
                call("one", "read", json!({"path":"a"})),
                call("two", "read", json!({"path":"b", "line_numbers":false})),
                end_with_prompt_usage(Finish::ToolCalls, 11_000),
            ],
            vec![submit("done", json!({"answer":42})), end(Finish::ToolCalls)],
        ]),
    });
    let (dir, harness) = fixture_with_provider(provider, json!({"maxOutputTokens":4096}));
    for path in ["a", "b"] {
        std::fs::write(dir.path().join(path), "雪".repeat(20_000)).unwrap();
    }
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(16_384))
        .run(work(true), &trace, steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = requests.0.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].len(), 4);
    let events = trace.0.lock().unwrap();
    for (event, message) in events.iter().zip(&requests[1][2..]) {
        let Message::Tool { call_id, content } = message else {
            panic!("missing page")
        };
        assert_eq!(event, &format!("{call_id} {content}"));
        let page: Value = serde_json::from_str(content).unwrap();
        let text = page["text"].as_str().unwrap();
        assert!(text.contains('雪') && text.contains("grep") && page["next_cursor"].is_string());
        assert!(text.len() <= (16_384 - 11_000 - 4096) / 4);
    }
}

#[tokio::test]
async fn context_pressure_keeps_the_latest_parallel_reads_and_their_cursors() {
    let requests = Arc::new(Requests::default());
    let mut reads: Vec<_> = (0..6)
        .map(|index| {
            call(
                &format!("part-{index}"),
                "read",
                json!({"path":format!("{index}.txt"),"limit":2}),
            )
        })
        .collect();
    reads.push(end(Finish::ToolCalls));
    let provider = Arc::new(RecordingProvider {
        requests: requests.clone(),
        // An initially unknown server limit still requires compaction after
        // the first rejection, even when known windows bound read pages.
        provider: ScriptedProvider::new([
            reads.into_iter().map(Ok).collect(),
            vec![Err(ProviderError::ContextBudgetExceeded {
                window: 8192,
                input: Some(32_000),
                requested: 4096,
            })],
            vec![
                Ok(submit("done", json!({"answer":42}))),
                Ok(end(Finish::ToolCalls)),
            ],
        ]),
    });
    let (dir, harness) = fixture_with_provider(provider, json!({}));
    for index in 0..6 {
        std::fs::write(
            dir.path().join(format!("{index}.txt")),
            format!(
                "start-{index}\n{}end-{index}\nnext page\n",
                "☕\t\"\\".repeat(1500)
            ),
        )
        .unwrap();
    }
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(work(true), &trace, steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = requests.0.lock().unwrap();
    assert_eq!(requests.len(), 3);
    let history = &requests[2];
    assert_eq!(history.len(), 8, "one mission, one batch and six results");
    let Message::Assistant { calls, .. } = &history[1] else {
        panic!("lost the read batch");
    };
    assert_eq!(calls.len(), 6);
    let events = trace.0.lock().unwrap();
    let (mut original_bytes, mut preview_bytes) = (0, 0);
    for (index, message) in history[2..].iter().enumerate() {
        let Message::Tool { call_id, content } = message else {
            panic!("lost a result");
        };
        assert_eq!(call_id, &calls[index].id);
        assert!(content.len() < 4096);
        let page: Value = serde_json::from_str(content).unwrap();
        let text = page["text"].as_str().unwrap();
        assert!(text.contains(&format!("start-{index}")));
        assert!(text.contains("[truncated]"));
        assert!(text.contains(&format!("end-{index}")));
        let transmitted = events[index].split_once(' ').unwrap().1;
        original_bytes += transmitted.len();
        preview_bytes += content.len();
        let original: Value = serde_json::from_str(transmitted).unwrap();
        assert!(original["next_cursor"].is_string());
        assert_eq!(page["next_cursor"], original["next_cursor"]);
    }
    assert_eq!(
        events[6],
        "compacted 0 messages and truncated 6 tool results"
    );
    println!(
        "coding context: {} read cursors preserved, {original_bytes} tool JSON bytes, {preview_bytes} in history",
        calls.len()
    );
}

#[tokio::test]
async fn compaction_leaves_pending_submission_feedback_in_the_next_request() {
    let requests = Arc::new(Requests::default());
    let provider = Arc::new(RecordingProvider {
        requests: requests.clone(),
        provider: scripted(vec![
            vec![
                Chunk::Text("earlier evidence ".repeat(730)),
                call("read", "list", json!({})),
                end(Finish::ToolCalls),
            ],
            vec![
                Chunk::Text("recent attempt ".repeat(825)),
                submit("invalid", json!({"answer":"wrong"})),
                end(Finish::ToolCalls),
            ],
            vec![
                Chunk::Text("Remember the earlier evidence.".into()),
                end(Finish::Stop),
            ],
            vec![submit("done", json!({"answer":42})), end(Finish::ToolCalls)],
        ]),
    });
    let (_dir, harness) = fixture_with_provider(
        provider,
        json!({
            "maxOutputTokens":256, "compaction":{"threshold":0.60,"keepRecentTurns":1}
        }),
    );
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(8192))
        .run(work(true), &(), steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = requests.0.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(matches!(&requests[2][0], Message::System(prompt) if prompt.contains("Summarize")));
    assert_eq!(&requests[3][0], &requests[0][0]);
    assert!(
        matches!(&requests[3][1], Message::User(summary) if summary.contains("Remember the earlier evidence."))
    );
    assert!(
        matches!(&requests[3][2], Message::Assistant { calls, .. } if calls[0].id == "invalid")
    );
    assert!(matches!(&requests[3][3], Message::Tool { call_id, content }
        if call_id == "invalid" && content.contains("/results/answer")));
}

#[tokio::test]
async fn steer_arriving_during_summary_reaches_the_next_agent_request() {
    struct SteerDuringSummary {
        recording: RecordingProvider,
        send: mpsc::Sender<Steer>,
        late: Mutex<Option<Steer>>,
    }

    #[async_trait]
    impl Provider for SteerDuringSummary {
        async fn stream(
            &self,
            request: Request<'_>,
            cancel: CancellationToken,
        ) -> Result<ProviderStream, ProviderError> {
            if request.tools.is_empty() {
                self.send
                    .try_send(self.late.lock().unwrap().take().unwrap())
                    .unwrap();
            }
            self.recording.stream(request, cancel).await
        }
    }

    let (send, steer) = mpsc::channel(2);
    let (early, early_receipt) = oneshot::channel();
    let (late, late_receipt) = oneshot::channel();
    send.try_send(Steer {
        reference: None,
        id: "early".into(),
        message: "Earlier steer".into(),
        consumed: early,
    })
    .unwrap();
    let requests = Arc::new(Requests::default());
    let provider = Arc::new(SteerDuringSummary {
        recording: RecordingProvider {
            requests: requests.clone(),
            provider: scripted(vec![
                vec![
                    Chunk::Text("recent ".repeat(1800)),
                    call("read", "list", json!({})),
                    end(Finish::ToolCalls),
                ],
                vec![Chunk::Text("Earlier evidence".into()), end(Finish::Stop)],
                vec![submit("done", json!({"answer":42})), end(Finish::ToolCalls)],
            ]),
        },
        send,
        late: Mutex::new(Some(Steer {
            reference: None,
            id: "late".into(),
            message: "Steer during summary".into(),
            consumed: late,
        })),
    });
    let (_dir, harness) = fixture_with_provider(
        provider,
        json!({"maxOutputTokens":256,"compaction":{"threshold":0.60,"keepRecentTurns":1}}),
    );
    let mut work = work(true);
    let mut older = recorded_tool_turn("old", "earlier evidence".into());
    if let Message::Assistant { text, .. } = &mut older[0] {
        *text = "old ".repeat(3000);
    }
    work.messages.extend(older);
    let report = harness
        .with_context_window(Some(9000))
        .run(work, &(), steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    assert!(requests.0.lock().unwrap()[2].ends_with(&[
        Message::User("Earlier steer".into()),
        Message::User("Steer during summary".into()),
    ]));
    early_receipt.await.unwrap();
    late_receipt.await.unwrap();
}

#[tokio::test]
async fn compaction_reserves_tokens_for_the_next_agent_request() {
    struct BudgetProvider;

    #[async_trait]
    impl Provider for BudgetProvider {
        fn min_output_tokens(&self) -> u32 {
            16
        }

        async fn stream(
            &self,
            request: Request<'_>,
            _: CancellationToken,
        ) -> Result<ProviderStream, ProviderError> {
            let (chunk, finish, prompt_tokens, completion_tokens) = if request.tools.is_empty() {
                (
                    Chunk::Text("Earlier evidence".into()),
                    Finish::Stop,
                    200,
                    10,
                )
            } else {
                (
                    submit("done", json!({"answer":42})),
                    Finish::ToolCalls,
                    3960,
                    32,
                )
            };
            Ok(Box::pin(futures::stream::iter([
                Ok(chunk),
                Ok(Chunk::End {
                    finish,
                    usage: Some(Usage {
                        prompt_tokens,
                        completion_tokens,
                        cache_read_tokens: 0,
                        cache_creation_tokens: 0,
                        reasoning_tokens: None,
                    }),
                }),
            ])))
        }
    }

    let (_dir, harness) = fixture_with_provider(
        Arc::new(BudgetProvider),
        json!({"maxTotalTokens":4750,"maxOutputTokens":256,
            "compaction":{"threshold":0.60,"keepRecentTurns":1}}),
    );
    let mut work = work(true);
    work.messages
        .extend(recorded_tool_turn("old", "x".repeat(2250)));
    work.messages
        .extend(recorded_tool_turn("recent", "x".repeat(8100)));
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(6000))
        .run(work, &(), steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    assert!(matches!(&report.messages[2], Message::Tool { call_id, .. } if call_id == "old"));
}

#[tokio::test]
async fn compaction_rechecks_the_input_budget_after_summarizing_each_old_range() {
    let requests = Arc::new(Requests::default());
    let provider = Arc::new(RecordingProvider {
        requests: requests.clone(),
        provider: scripted(vec![
            vec![
                Chunk::Text("first ".repeat(500)),
                call("first", "list", json!({})),
                end(Finish::ToolCalls),
            ],
            vec![
                Chunk::Text("recent ".repeat(1835)),
                call("recent", "list", json!({})),
                end(Finish::ToolCalls),
            ],
            vec![Chunk::Text("Prior work".into()), end(Finish::Stop)],
            vec![Chunk::Text("Earlier tool turn".into()), end(Finish::Stop)],
            vec![submit("done", json!({"answer":42})), end(Finish::ToolCalls)],
        ]),
    });
    let (_dir, harness) = fixture_with_provider(
        provider,
        json!({"maxOutputTokens":256,"compaction":{"threshold":0.99,"keepRecentTurns":1}}),
    );
    let mut work = work(true);
    let mut old = recorded_tool_turn("old", "Old tool result".into());
    if let Message::Assistant { text, .. } = &mut old[0] {
        *text = "old ".repeat(2250);
    }
    work.messages.extend(old);
    let mission = Message::User("mission ".repeat(1125));
    work.messages.push(mission.clone());
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(9000))
        .run(work, &(), steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let requests = requests.0.lock().unwrap();
    assert_eq!(requests.len(), 5);
    for request in &requests[2..4] {
        assert!(matches!(&request[0], Message::System(prompt) if prompt.contains("Summarize")));
    }
    assert_eq!(requests[4][2], mission);
    assert!(matches!(&requests[4][1], Message::User(summary) if summary.ends_with("Prior work")));
    assert!(
        matches!(&requests[4][3], Message::User(summary) if summary.ends_with("Earlier tool turn"))
    );
    assert!(matches!(&requests[4][5], Message::Tool { call_id, .. } if call_id == "recent"));
}

#[tokio::test]
async fn compaction_leaves_history_intact_when_the_summary_finishes_at_its_limit() {
    let (_dir, harness) = fixture(
        vec![
            vec![Chunk::Text("A partial summary".into()), end(Finish::Length)],
            vec![submit("done", json!({"answer":42})), end(Finish::ToolCalls)],
        ],
        json!({"compaction":{"keepRecentTurns":1}}),
    );
    let mut work = work(true);
    work.messages
        .extend(recorded_tool_turn("old", "earlier evidence".into()));
    work.messages
        .extend(recorded_tool_turn("recent", "x".repeat(19_500)));
    let initial = work.messages.clone();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(8192))
        .run(work, &(), steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    assert_eq!(&report.messages[..initial.len()], &initial);
}

#[tokio::test]
async fn overfull_context_with_an_incomplete_tool_exchange_is_not_sent() {
    let (_dir, harness) = fixture(vec![], json!({"compaction":{"keepRecentTurns":1}}));
    let mut work = work(true);
    let [unanswered, _] = recorded_tool_turn("unanswered", String::new());
    work.messages.push(unanswered);
    work.messages
        .extend(recorded_tool_turn("recent", "x".repeat(40_000)));
    let initial = work.messages.clone();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_context_window(Some(8192))
        .run(work, &(), steer, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::ContextWindowLimit)));
    assert_eq!(&report.messages[..initial.len()], &initial);
}

#[tokio::test]
async fn starting_work_prunes_complete_old_exchanges_to_make_room_for_the_mission() {
    let requests = Arc::new(Requests::default());
    let provider = Arc::new(RecordingProvider {
        requests: requests.clone(),
        provider: scripted(vec![vec![end(Finish::Stop)]]),
    });
    let (_dir, harness) = fixture_with_provider(provider, json!({"compaction":{"enabled":false}}));
    let mut work = work(false);
    work.messages
        .insert(0, Message::System("Instructions".into()));
    let mut expected = work.messages.clone();
    work.messages
        .push(Message::User("x".repeat(32 * 1024 * 1024 - 4096)));
    work.messages
        .extend(recorded_tool_turn("old", "Discarded together".into()));
    let recent = recorded_tool_turn("recent", "Retained together".into());
    work.messages.extend(recent.clone());
    expected.extend(recent);
    let mission = Message::User("m".repeat(4096));
    work.messages.push(mission.clone());
    expected.push(mission);
    let (_, steer) = mpsc::channel(1);
    let trace = Trace::default();
    let report = harness
        .run(work, &trace, steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    assert_eq!(requests.0.lock().unwrap().as_slice(), &[expected]);
    assert_eq!(trace.0.lock().unwrap().as_slice(), &["pruned 3 messages"]);
}

#[tokio::test]
async fn starting_work_rejects_an_oversized_current_reference() {
    let requests = Arc::new(Requests::default());
    let provider = Arc::new(RecordingProvider {
        requests: requests.clone(),
        provider: scripted(vec![vec![end(Finish::Stop)]]),
    });
    let (_dir, harness) = fixture_with_provider(provider, json!({}));
    let mut work = work(false);
    work.messages
        .extend(recorded_tool_turn("prior", "Previous result".into()));
    work.messages
        .push(Message::User("r".repeat(32 * 1024 * 1024)));
    work.messages.push(Message::User("Current mission".into()));
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_mission_message_count(2)
        .run(work, &(), steer, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::HistoryLimit)));
    assert!(requests.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn history_limit_includes_admitted_steering_before_delivery() {
    let requests = Arc::new(Requests::default());
    let provider = Arc::new(RecordingProvider {
        requests: requests.clone(),
        provider: scripted(vec![vec![end(Finish::Stop)], vec![end(Finish::Stop)]]),
    });
    // The test targets the byte ceiling, which a 32 MiB transcript reaches
    // after the default token ceiling is already exhausted.
    let settings = Settings::resolve(
        &json!({"maxTotalTokens":12_000_000}),
        &json!({}),
        &json!({}),
    )
    .unwrap();
    let (_dir, harness) = fixture_with_settings(provider, settings);
    let mut work = work(false);
    work.messages
        .push(Message::User("x".repeat(32 * 1024 * 1024 - 4096)));
    let (send, steer) = mpsc::channel(1);
    let (consumed, receipt) = oneshot::channel();
    send.try_send(Steer {
        id: "large-steer".into(),
        reference: Some("r".repeat(4096)),
        message: "s".repeat(4096),
        consumed,
    })
    .unwrap();
    let report = harness
        .run(work, &(), steer, CancellationToken::new())
        .await;
    let request_count = {
        let requests = requests.0.lock().unwrap();
        let message_bytes = requests
            .iter()
            .map(|messages| argentic_harness::r#loop::history_bytes(messages).to_string())
            .collect::<Vec<_>>()
            .join(",");
        println!(
            "request history bound: providerRequests={} messageBytes={message_bytes}",
            requests.len()
        );
        requests.len()
    };
    assert!(matches!(report.outcome, Err(Failure::HistoryLimit)));
    assert_eq!(request_count, 1);
    assert!(receipt.await.is_err());
}

#[tokio::test]
async fn mid_tool_steer_waits_for_results() {
    let requests = Arc::new(Requests::default());
    let provider = Arc::new(RecordingProvider {
        requests: requests.clone(),
        provider: scripted(vec![
            vec![
                call("read", "read", json!({"path":"notes.txt"})),
                end(Finish::ToolCalls),
            ],
            vec![submit("s1", json!({"answer":42})), end(Finish::ToolCalls)],
        ]),
    });
    let (_dir, harness) = fixture_with_provider(provider, json!({}));
    let pause = PauseTool::new();
    let harness = harness.with_hook(pause.clone());
    let (send, steer) = mpsc::channel(4);
    let trace = Trace::default();
    let dispatch = async {
        pause.entered.notified().await;
        let (consumed, mut receipt) = oneshot::channel();
        send.send(Steer {
            reference: None,
            id: "s1".into(),
            message: "From reviewer: include units".into(),
            consumed,
        })
        .await
        .unwrap();
        assert!(matches!(
            receipt.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        pause.released.notify_one();
        receipt.await.unwrap();
    };
    let (report, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(
            harness.run(work(true), &trace, steer, CancellationToken::new()),
            dispatch
        )
    })
    .await
    .unwrap();
    assert!(report.outcome.is_ok());
    let requests = requests.0.lock().unwrap();
    assert!(matches!(&requests[1][2], Message::Tool { .. }));
    assert_eq!(
        requests[1][3],
        Message::User("From reviewer: include units".into())
    );
    let events = trace.0.lock().unwrap();
    assert!(events[0].starts_with("read "));
    assert_eq!(events[1], "consumed s1");
}

#[tokio::test]
async fn cancellation_during_tool_call_physically_ends_before_return() {
    let (_dir, harness) = fixture(
        vec![vec![
            call("read", "read", json!({"path":"notes.txt"})),
            end(Finish::ToolCalls),
        ]],
        json!({"cancelGraceMs": 1}),
    );
    let pause = PauseTool::new();
    let harness = harness.with_hook(pause.clone());
    let (_, steer) = mpsc::channel(4);
    let parent = CancellationToken::new();
    let cancel = async {
        pause.entered.notified().await;
        parent.cancel();
    };
    let (report, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(harness.run(work(true), &(), steer, parent.clone()), cancel)
    })
    .await
    .unwrap();
    assert!(matches!(report.outcome, Err(Failure::Cancelled)));
    assert!(report.physical_end.forced());
    assert!(
        matches!(&report.messages[1], Message::Assistant { calls, .. } if calls[0].id == "read")
    );
    assert!(
        matches!(&report.messages[2], Message::Tool { call_id, content }
        if call_id == "read" && content.contains("stopped before a tool result"))
    );
    tokio::time::timeout(Duration::from_millis(100), pause.dropped.notified())
        .await
        .unwrap();
}

#[tokio::test]
async fn stop_returns_when_extension_preparation_is_pending() {
    struct PendingPreparation {
        entered: Notify,
        cancelled: Notify,
        dropped: Notify,
    }

    #[async_trait]
    impl Extensions for PendingPreparation {
        async fn prepare(&self, cancel: &CancellationToken) -> Result<(), String> {
            struct OnDrop<'a>(&'a Notify);
            impl Drop for OnDrop<'_> {
                fn drop(&mut self) {
                    self.0.notify_one();
                }
            }
            let _cleanup = OnDrop(&self.dropped);
            self.entered.notify_one();
            cancel.cancelled().await;
            self.cancelled.notify_one();
            std::future::pending().await
        }

        async fn execute(
            &self,
            _: &ToolCall,
            _: &CancellationToken,
            _: &ToolOutput,
        ) -> Result<Page, String> {
            panic!("tool dispatched during preparation")
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
    let extensions = Arc::new(PendingPreparation {
        entered: Notify::new(),
        cancelled: Notify::new(),
        dropped: Notify::new(),
    });
    let registry = Registry::new(&[root], policy, json!(true))
        .unwrap()
        .with_extensions(vec![], extensions.clone())
        .unwrap();
    let harness = Harness::new(
        Arc::new(scripted(vec![])),
        Arc::new(registry),
        Settings::resolve(&json!({}), &json!({}), &json!({"cancelGraceMs": 1})).unwrap(),
    );
    let (_, steer) = mpsc::channel(1);
    let parent = CancellationToken::new();
    let stop = async {
        extensions.entered.notified().await;
        parent.cancel();
    };
    let (report, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(harness.run(work(false), &(), steer, parent.clone()), stop)
    })
    .await
    .expect("Stop must return even when preparation never completes");
    assert!(matches!(report.outcome, Err(Failure::Cancelled)));
    assert!(report.physical_end.forced());
    assert!(report.physical_end.workers_joined());
    assert!(extensions.cancelled.notified().now_or_never().is_some());
    assert!(extensions.dropped.notified().now_or_never().is_some());
}

#[tokio::test]
async fn stop_reports_a_blocking_worker_that_outlasts_the_grace_period() {
    struct HeldRead {
        entered: Arc<Notify>,
        release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    struct HeldReadGuard(Arc<Notify>, std::sync::mpsc::Receiver<()>);

    impl Drop for HeldReadGuard {
        fn drop(&mut self) {
            self.0.notify_one();
            let _ = self.1.recv_timeout(Duration::from_secs(5));
        }
    }

    #[async_trait]
    impl Authorizer for HeldRead {
        async fn approve(
            &self,
            _: &ToolCall,
            _: Approval<'_>,
            _: &CancellationToken,
        ) -> Result<bool, String> {
            Ok(true)
        }

        async fn revalidate_files(
            &self,
            _: &ToolCall,
            _: &[Approval<'_>],
        ) -> Result<Box<dyn Send + Sync>, String> {
            let release = self.release.lock().unwrap().take().unwrap();
            Ok(Box::new(Mutex::new(HeldReadGuard(
                self.entered.clone(),
                release,
            ))))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::write(root.join("notes.txt"), "fixture").unwrap();
    let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
    let entered = Arc::new(Notify::new());
    let (release, held) = std::sync::mpsc::channel();
    let registry = Registry::new(&[root], policy, json!(true))
        .unwrap()
        .with_authorizer(Arc::new(HeldRead {
            entered: entered.clone(),
            release: Mutex::new(Some(held)),
        }));
    let harness = Harness::new(
        Arc::new(scripted(vec![vec![
            call("read", "read", json!({"path":"notes.txt"})),
            end(Finish::ToolCalls),
        ]])),
        Arc::new(registry),
        Settings::resolve(&json!({}), &json!({}), &json!({"cancelGraceMs": 1})).unwrap(),
    );
    let (_, steer) = mpsc::channel(1);
    let parent = CancellationToken::new();
    let stop = async {
        entered.notified().await;
        parent.cancel();
    };
    let (report, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(harness.run(work(false), &(), steer, parent.clone()), stop)
    })
    .await
    .expect("Stop must return while a blocking worker is still running");
    assert!(matches!(report.outcome, Err(Failure::Cancelled)));
    assert!(report.physical_end.forced());
    assert!(!report.physical_end.workers_joined());
    release.send(()).unwrap();
    report.physical_end.wait_for_workers().await;
    assert!(report.physical_end.workers_joined());
}

#[tokio::test]
async fn max_turns_stops_even_if_provider_can_continue() {
    let (_dir, harness) = fixture(
        vec![
            vec![
                call("read", "read", json!({"path":"notes.txt"})),
                end(Finish::ToolCalls),
            ],
            vec![submit("s1", json!({"answer":42})), end(Finish::ToolCalls)],
        ],
        json!({"maxTurns":1}),
    );
    let (_, steer) = mpsc::channel(4);
    let report = harness
        .run(work(true), &(), steer, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::TurnLimit)));
}

#[tokio::test]
async fn token_limit_is_checked_before_tools_execute() {
    let (_dir, harness) = fixture(
        vec![vec![
            call("read", "read", json!({"path":"notes.txt"})),
            end_with_prompt_usage(Finish::ToolCalls, 4092),
        ]],
        json!({"maxTotalTokens":4096}),
    );
    let (_, steer) = mpsc::channel(4);
    let trace = Trace::default();
    let report = harness
        .run(work(true), &trace, steer, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::TokenLimit)));
    assert!(trace.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn missing_and_refused_submissions_share_the_correction_budget() {
    let (_dir, harness) = fixture(
        vec![
            vec![submit("bad", json!({})), end(Finish::ToolCalls)],
            vec![Chunk::Text("Missing result".into()), end(Finish::Stop)],
            vec![
                submit("bad-again", json!({"answer":0})),
                end(Finish::ToolCalls),
            ],
        ],
        json!({}),
    );
    let (_, steer) = mpsc::channel(4);
    let report = harness
        .run(work(true), &(), steer, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::OutputInvalid(_))));
}

#[tokio::test]
async fn text_only_submission_gets_a_tool_call_correction() {
    struct CorrectionScript {
        provider: ScriptedProvider,
        expected: ToolChoice<'static>,
    }

    #[async_trait]
    impl Provider for CorrectionScript {
        async fn stream(
            &self,
            request: Request<'_>,
            cancel: CancellationToken,
        ) -> Result<ProviderStream, ProviderError> {
            let Some(Message::User(last)) = request.messages.last() else {
                panic!("expected a user message");
            };
            if request.messages.len() == 1 {
                assert_eq!(request.tool_choice, ToolChoice::Auto);
            } else {
                assert_eq!(request.tool_choice, self.expected);
                let (instruction, details) = last.split_once("\n\n").unwrap();
                assert!(instruction
                    .starts_with("Your previous reply did not call the agsdl_submit_result tool."));
                assert!(instruction.contains("argument schema"));
                assert!(instruction.contains("leave the assistant text empty."));
                assert!(instruction.contains(r#"required keys in results are ["answer"]"#));
                let details: Value = serde_json::from_str(details).unwrap();
                assert_eq!(details["diagnostics"][0]["rule"], "SUBMISSION_REQUIRED");
            }
            self.provider.stream(request, cancel).await
        }
    }

    for (project, expected) in [
        (json!({}), ToolChoice::Named("agsdl_submit_result")),
        (
            json!({"forceSubmissionOnCorrection":false}),
            ToolChoice::Auto,
        ),
    ] {
        let provider = CorrectionScript {
            provider: scripted(vec![
                vec![
                    Chunk::Text(r#"agsdl_submit_result({"results":{"answer":42}})"#.into()),
                    end(Finish::Stop),
                ],
                vec![submit("s1", json!({"answer":42})), end(Finish::ToolCalls)],
            ]),
            expected,
        };
        let (_dir, harness) = fixture_with_provider(Arc::new(provider), project);
        let (_, steer) = mpsc::channel(1);
        let report = harness
            .run(work(true), &(), steer, CancellationToken::new())
            .await;
        assert_eq!(
            report.outcome.unwrap().submission,
            Some(json!({"results":{"answer":42}}))
        );
    }
}

#[tokio::test]
async fn short_keys_do_not_trigger_screening() {
    let key = "42";
    let work = work(true);
    let replay = serde_json::from_value(json!({
        "format": "Responses",
        "model": work.model,
        "items": [{"type":"function_call","id":key,"call_id":key,
                   "name":"agsdl_submit_result","arguments":"{\"results\":{\"answer\":42}}"}]
    }))
    .unwrap();
    let (_dir, harness) = fixture(
        vec![vec![
            submit(key, json!({"answer":42})),
            Chunk::Replay(replay),
            end(Finish::ToolCalls),
        ]],
        json!({}),
    );
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_provider_credential(Some(key.into()))
        .run(work, &(), steer, CancellationToken::new())
        .await;
    assert_eq!(
        report.outcome.unwrap().submission,
        Some(json!({"results":{"answer":42}}))
    );
}

#[tokio::test]
async fn credential_in_tool_metadata_rejects_the_entire_batch() {
    const KEY: &str = "provider-fixture-key";
    for (id, name) in [(KEY, "read"), ("second", KEY)] {
        let (_dir, harness) = fixture(
            vec![vec![
                call("first", "read", json!({"path":"notes.txt"})),
                call(id, name, json!({"path":"notes.txt"})),
                end(Finish::ToolCalls),
            ]],
            json!({}),
        );
        let trace = Trace::default();
        let (_, steer) = mpsc::channel(1);
        let report = harness
            .with_provider_credential(Some(KEY.into()))
            .run(work(false), &trace, steer, CancellationToken::new())
            .await;
        assert!(matches!(
            report.outcome,
            Err(Failure::Provider(ProviderError::Invalid(_)))
        ));
        assert!(trace.0.lock().unwrap().is_empty());
        assert!(!serde_json::to_string(&report.messages)
            .unwrap()
            .contains(KEY));
    }
}

#[tokio::test]
async fn credential_in_native_tool_item_id_rejects_the_reply() {
    const KEY: &str = "provider-fixture-key";
    let work = work(true);
    let replay = serde_json::from_value(json!({
        "format": "Responses",
        "model": work.model,
        "items": [{"type":"function_call","id":KEY,"call_id":"safe",
                   "name":"agsdl_submit_result","arguments":"{\"results\":{\"answer\":42}}"}]
    }))
    .unwrap();
    let (_dir, harness) = fixture(
        vec![vec![
            submit("safe", json!({"answer":42})),
            Chunk::Replay(replay),
            end(Finish::ToolCalls),
        ]],
        json!({}),
    );
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_provider_credential(Some(KEY.into()))
        .run(work, &trace, steer, CancellationToken::new())
        .await;
    assert!(matches!(
        report.outcome,
        Err(Failure::Provider(ProviderError::Invalid(_)))
    ));
    assert!(trace.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn tool_artifacts_share_a_per_work_byte_limit() {
    let reads = (0..11).map(|index| {
        call(
            &format!("read-{index}"),
            "read",
            json!({"path":"notes.txt","limit":1}),
        )
    });
    let (dir, harness) = fixture(
        vec![
            reads.chain([end(Finish::ToolCalls)]).collect(),
            vec![end(Finish::Stop)],
        ],
        json!({"maxParallelReads":4}),
    );
    std::fs::write(dir.path().join("notes.txt"), "x\n".repeat(4 * 1024 * 1024)).unwrap();
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(work(false), &trace, steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok());
    assert_eq!(report.artifacts.len(), 8);
    assert_eq!(
        trace
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.contains("Artifact byte budget exceeded"))
            .count(),
        3,
    );
}

#[tokio::test]
async fn standalone_extension_pages_share_the_work_artifact_budget() {
    struct Export(String);

    #[async_trait]
    impl Extensions for Export {
        async fn execute(
            &self,
            call: &ToolCall,
            _: &CancellationToken,
            _: &ToolOutput,
        ) -> Result<Page, String> {
            Page::one_shot(&self.0, &call.id).map_err(|error| error.to_string())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &[]).unwrap();
    let status = "Export completed\n";
    let data = format!("{status}{}", "x".repeat(8 * 1024 * 1024 - status.len()));
    std::fs::write(root.join("export.txt"), &data).unwrap();
    let registry = Registry::new(&[root], policy, json!(true))
        .unwrap()
        .with_extensions(
            vec![argentic_harness::providers::ToolDefinition {
                name: "export".into(),
                description: "Export data".into(),
                parameters: json!({"type":"object"}),
            }],
            Arc::new(Export(data)),
        )
        .unwrap();
    let batch = std::iter::once(call("read", "read", json!({"path":"export.txt"})))
        .chain((0..8).map(|index| call(&format!("export-{index}"), "export", json!({}))))
        .chain([end(Finish::ToolCalls)])
        .collect();
    let harness = Harness::new(
        Arc::new(scripted(vec![batch, vec![end(Finish::Stop)]])),
        Arc::new(registry),
        Settings::resolve(&json!({}), &json!({}), &json!({})).unwrap(),
    );
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(work(false), &trace, steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok());
    assert_eq!(report.artifacts.len(), 8);
    assert!(report
        .artifacts
        .iter()
        .all(|artifact| artifact.call_id != "export-7"));
    let events = trace.0.lock().unwrap();
    let preview: Value = events
        .iter()
        .find_map(|event| event.strip_prefix("export-7 "))
        .map(|event| serde_json::from_str(event).unwrap())
        .unwrap();
    let text = preview["text"]
        .as_str()
        .expect("the export preview must survive");
    assert!(text.starts_with(status));
    assert!(text.ends_with("[Full output not retained: artifact byte budget exhausted.]"));
    assert!(text.len() <= 50 * 1024);
    assert!(preview["next_cursor"].is_null());
}

#[tokio::test]
async fn screened_tool_arguments_receive_same_work_corrections() {
    const KEY: &str = "provider-fixture-key";
    let work = work(true);
    let replay = serde_json::from_value(json!({
        "format": "Responses",
        "model": work.model,
        "items": [{"type":"function_call","call_id":"unsafe-submit",
                   "name":"agsdl_submit_result","arguments":format!(r#"{{"results":{{"answer":"\u0070{}"}}}}"#, &KEY[1..])}]
    }))
    .unwrap();
    let (_dir, harness) = fixture(
        vec![
            vec![
                call("unsafe-read", "read", json!({"path":KEY})),
                submit("unsafe-submit", json!({"answer":KEY})),
                Chunk::Replay(replay),
                end(Finish::ToolCalls),
            ],
            vec![
                submit("fixed-submit", json!({"answer":42})),
                end(Finish::ToolCalls),
            ],
        ],
        json!({}),
    );
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_provider_credential(Some(KEY.into()))
        .run(work, &(), steer, CancellationToken::new())
        .await;
    assert_eq!(
        report.outcome.unwrap().submission,
        Some(json!({"results":{"answer":42}}))
    );
    let messages = serde_json::to_string(&report.messages).unwrap();
    assert!(messages.contains("configured provider credential"));
    assert!(messages.contains("Correct the result arguments"));
    assert!(!messages.contains(KEY));
    assert!(!messages.contains(&KEY[1..]));
}

#[tokio::test]
async fn screened_duplicate_and_malformed_arguments_do_not_enter_history() {
    const KEY: &str = "provider-fixture-key";
    for arguments in [
        r#"{"path":"\u0070rovider-fixture-key","path":"notes.txt"}"#,
        r#"{"path":"\u0070rovider-fixture-key\ud800"}"#,
    ] {
        let work = work(false);
        let tool_call = ToolCall {
            id: "screened-read".into(),
            name: "read".into(),
            arguments: arguments.into(),
        };
        let replay = serde_json::from_value(json!({
            "format": "Responses",
            "model": work.model,
            "items": [{"type":"function_call","call_id":tool_call.id,
                       "name":tool_call.name,"arguments":arguments}]
        }))
        .unwrap();
        let (dir, harness) = fixture(
            vec![
                vec![
                    Chunk::ToolCall(tool_call),
                    Chunk::Replay(replay),
                    end(Finish::ToolCalls),
                ],
                vec![end(Finish::Stop)],
            ],
            json!({}),
        );
        std::fs::write(dir.path().join("notes.txt"), "fixture file was read").unwrap();
        let (_, steer) = mpsc::channel(1);
        let report = harness
            .with_provider_credential(Some(KEY.into()))
            .run(work, &(), steer, CancellationToken::new())
            .await;
        assert!(report.outcome.is_ok());
        let messages = serde_json::to_string(&report.messages).unwrap();
        assert!(messages.contains("configured provider credential"));
        assert!(!messages.contains(&KEY[1..]));
        assert!(!messages.contains("fixture file was read"));
        let assistant = serde_json::to_value(&report.messages[1]).unwrap();
        assert_eq!(
            assistant["Assistant"]["replay"]["items"][0]["arguments"],
            "{}"
        );
    }
}

#[tokio::test]
async fn tool_overflow_artifact_is_screened_before_pagination() {
    const KEY: &str = "provider-fixture-key";
    let (dir, harness) = fixture(
        vec![
            vec![
                call("page", "read", json!({"path":"notes.txt"})),
                end(Finish::ToolCalls),
            ],
            vec![end(Finish::Stop)],
        ],
        json!({}),
    );
    std::fs::write(
        dir.path().join("notes.txt"),
        format!("{}{}\n", "x".repeat(70_000), KEY),
    )
    .unwrap();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_provider_credential(Some(KEY.into()))
        .run(work(false), &(), steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok());
    assert_eq!(report.artifacts.len(), 1);
    let text = std::fs::read_to_string(report.artifacts[0].file.path()).unwrap();
    assert!(text.ends_with("[redacted]\n"));
    assert!(!text.contains(KEY));
}

#[tokio::test]
async fn response_budget_counts_screened_stream_bytes() {
    let key = format!("{}z", "a".repeat(2048));
    let repeated = key.repeat(8 * 1024 * 1024 / key.len() + 1);
    let expected = "[redacted]".repeat(repeated.len() / key.len());
    let (_dir, harness) = fixture(
        vec![vec![
            Chunk::Text(repeated[..1024].into()),
            Chunk::Text(repeated[1024..].into()),
            end(Finish::Stop),
        ]],
        json!({}),
    );
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_provider_credential(Some(key))
        .run(work(false), &(), steer, CancellationToken::new())
        .await;
    assert_eq!(report.outcome.unwrap().text, expected);
}

#[tokio::test]
async fn native_replay_rejects_credential_member_names() {
    const KEY: &str = "provider-fixture-key";
    for (format, item) in [
        (
            "Anthropic",
            json!({"type":"thinking",(KEY):"opaque metadata"}),
        ),
        (
            "Anthropic",
            json!({"type":"thinking","extra":[{(KEY):"opaque metadata"}]}),
        ),
        ("Anthropic", json!({"type":"thinking","id":KEY})),
        (
            "Responses",
            json!({"type":"function_call","status":{(KEY):"malformed metadata"}}),
        ),
        (
            "Responses",
            json!({"type":"function_call","arguments":{(KEY):"malformed arguments"}}),
        ),
    ] {
        let work = work(false);
        let replay = serde_json::from_value(json!({
            "format": format,
            "model": work.model,
            "items": [item],
        }))
        .unwrap();
        let (_dir, harness) = fixture(
            vec![vec![Chunk::Replay(replay), end(Finish::Stop)]],
            json!({}),
        );
        let (_, steer) = mpsc::channel(1);
        let report = harness
            .with_provider_credential(Some(KEY.into()))
            .run(work, &(), steer, CancellationToken::new())
            .await;
        assert!(matches!(
            report.outcome,
            Err(Failure::Provider(ProviderError::Invalid(_)))
        ));
        assert_eq!(report.messages.len(), 1);
    }
}

#[tokio::test]
async fn editable_native_replay_masks_assistant_text() {
    const KEY: &str = "provider-fixture-key";
    for (format, item, screened) in [
        (
            "Anthropic",
            json!({"type":"text","text":KEY}),
            json!({"type":"text","text":"[redacted]"}),
        ),
        (
            "Responses",
            json!({"type":"message","role":"assistant","id":"msg_1","content":[
                {"type":"output_text","text":KEY,"annotations":[]},
                {"type":"refusal","refusal":KEY}
            ]}),
            json!({"type":"message","role":"assistant","id":"msg_1","content":[
                {"type":"output_text","text":"[redacted]","annotations":[]},
                {"type":"refusal","refusal":"[redacted]"}
            ]}),
        ),
    ] {
        let work = work(false);
        let replay = serde_json::from_value(json!({
            "format": format,
            "model": work.model,
            "items": [item],
        }))
        .unwrap();
        let (_dir, harness) = fixture(
            vec![vec![
                Chunk::Text(KEY.into()),
                Chunk::Replay(replay),
                end(Finish::Stop),
            ]],
            json!({}),
        );
        let (_, steer) = mpsc::channel(1);
        let report = harness
            .with_provider_credential(Some(KEY.into()))
            .run(work, &(), steer, CancellationToken::new())
            .await;
        assert_eq!(report.outcome.unwrap().text, "[redacted]");
        assert_eq!(
            serde_json::to_value(&report.messages[1]).unwrap()["Assistant"]["replay"]["items"],
            json!([screened])
        );
    }
}

fn delegation_fixture(turns: Vec<Vec<Chunk>>, limits: Value) -> (tempfile::TempDir, Harness) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = ReadPolicy::compile_rules(
        &root,
        None,
        Some(Preset::Workspace),
        None,
        &[Rule {
            action: Action::Delegate,
            pattern: None,
            effect: Effect::Allow,
        }],
    )
    .unwrap();
    let registry = Registry::new(&[root], policy, json!(true))
        .unwrap()
        .with_writes();
    let settings = Settings::resolve(&json!({}), &json!({}), &limits).unwrap();
    let harness =
        Harness::new(Arc::new(scripted(turns)), Arc::new(registry), settings).with_delegation();
    (dir, harness)
}

#[tokio::test]
async fn child_budget_exhaustion_stops_the_parent_tool_batch() {
    for token_limit in [4095, 4096] {
        let (_dir, harness) = delegation_fixture(
            vec![
                vec![
                    call("child", "delegate", json!({"task":"Inspect the workspace"})),
                    submit("submit", json!({"answer":42})),
                    end(Finish::ToolCalls),
                ],
                vec![
                    Chunk::Text("Child reply".into()),
                    end_with_prompt_usage(Finish::Stop, 4076),
                ],
            ],
            json!({"maxTotalTokens":token_limit}),
        );
        let trace = Trace::default();
        let (_, steer) = mpsc::channel(1);
        let report = harness
            .run(work(true), &trace, steer, CancellationToken::new())
            .await;
        assert!(matches!(report.outcome, Err(Failure::TokenLimit)));
        assert!(trace.0.lock().unwrap().is_empty());
    }
}

#[derive(Default)]
struct FixtureReview(Mutex<Option<ReviewBudget>>);

#[async_trait]
impl Hook for FixtureReview {
    fn begin_tool_batch(&self, budget: &ReviewBudget) {
        *self.0.lock().unwrap() = Some(budget.clone());
    }
}

#[async_trait]
impl Authorizer for FixtureReview {
    async fn approve(
        &self,
        _: &ToolCall,
        action: Approval<'_>,
        _: &CancellationToken,
    ) -> Result<bool, String> {
        assert!(matches!(action, Approval::Delegate));
        let budget = self.0.lock().unwrap().clone().unwrap();
        Ok(budget.reserve(5, 5).unwrap().unwrap().settle(Some(Usage {
            prompt_tokens: 45,
            completion_tokens: 5,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            reasoning_tokens: None,
        })))
    }
}

#[tokio::test]
async fn review_total_overrun_stops_the_batch_after_a_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = ReadPolicy::compile_rules(
        &root,
        None,
        Some(Preset::ReadOnly),
        None,
        &[Rule {
            action: Action::Delegate,
            pattern: None,
            effect: Effect::Ask,
        }],
    )
    .unwrap();
    let review = Arc::new(FixtureReview::default());
    let registry = Arc::new(
        Registry::new(&[root], policy, json!(true))
            .unwrap()
            .with_authorizer(review.clone()),
    );
    for (limit, exceeded) in [(4091, true), (4096, false)] {
        let harness = Harness::new(
            Arc::new(scripted(vec![vec![
                call("reviewed", "delegate", json!({"task":"Inspect a fixture"})),
                submit("submit", json!({"answer":42})),
                end_with_prompt_usage(Finish::ToolCalls, 4041),
            ]])),
            registry.clone(),
            Settings::resolve(&json!({}), &json!({}), &json!({"maxTotalTokens":limit})).unwrap(),
        )
        .with_delegation()
        .with_hook(review.clone());
        let trace = Trace::default();
        let (_, steer) = mpsc::channel(1);
        let report = harness
            .run(work(true), &trace, steer, CancellationToken::new())
            .await;
        if exceeded {
            assert!(matches!(report.outcome, Err(Failure::TokenLimit)));
        } else {
            assert!(report.outcome.unwrap().submission.is_some());
        }
        assert_eq!(
            trace
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|entry| entry.starts_with("submit ")),
            !exceeded,
        );
    }
}

#[tokio::test]
async fn failed_batch_retains_completed_tool_results() {
    let (dir, harness) = delegation_fixture(
        vec![
            vec![
                call(
                    "first",
                    "write",
                    json!({"path":"notes.txt","content":"fixture contents"}),
                ),
                call("child", "delegate", json!({"task":"Inspect the workspace"})),
                submit("submit", json!({"answer":42})),
                end(Finish::ToolCalls),
            ],
            vec![
                Chunk::Text("Child reply".into()),
                end_with_prompt_usage(Finish::Stop, 4076),
            ],
        ],
        json!({"maxTotalTokens":4096}),
    );
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(work(true), &(), steer, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::TokenLimit)));
    assert_eq!(
        std::fs::read_to_string(dir.path().join("notes.txt")).unwrap(),
        "fixture contents"
    );
    assert!(matches!(
        &report.messages[1..],
        [Message::Assistant { calls, .. }, Message::Tool { call_id, content },
         Message::Tool { call_id: child, content: child_result },
         Message::Tool { call_id: submit, content: submit_result }]
        if calls.len() == 3 && call_id == "first" && content.contains("Applied 1 file change")
            && child == "child" && submit == "submit"
            && child_result.contains("before a tool result") && submit_result.contains("before a tool result")
    ));
}

#[tokio::test]
async fn child_local_turn_limit_is_a_recoverable_tool_error() {
    let mut turns = vec![vec![
        call("child", "delegate", json!({"task":"Inspect the workspace"})),
        end(Finish::ToolCalls),
    ]];
    for turn in 1..=8 {
        turns.push(vec![
            call(&format!("read-{turn}"), "list", json!({"limit":turn})),
            end(Finish::ToolCalls),
        ]);
    }
    turns.push(vec![
        submit("submit", json!({"answer":42})),
        end(Finish::ToolCalls),
    ]);
    let (_dir, harness) = delegation_fixture(turns, json!({"maxTurns":10, "maxTotalTokens":4096}));
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(work(true), &trace, steer, CancellationToken::new())
        .await;
    assert_eq!(
        report.outcome.unwrap().submission,
        Some(json!({"results":{"answer":42}}))
    );
    assert_eq!(
        *trace.0.lock().unwrap(),
        [
            r#"child {"error":"Sub-agent failed"}"#,
            "submit Result accepted.",
        ]
    );
}

#[tokio::test]
async fn child_provider_failure_that_exhausts_tokens_blocks_parent_submission() {
    let (_dir, harness) = delegation_fixture(
        vec![
            vec![
                call("child", "delegate", json!({"task":"Inspect the workspace"})),
                submit("submit", json!({"answer":42})),
                end(Finish::ToolCalls),
            ],
            vec![end(Finish::Filtered)],
        ],
        json!({"maxTotalTokens":4096}),
    );
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(work(true), &trace, steer, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::TokenLimit)));
    assert!(trace.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn credential_in_signed_replay_rejects_the_reply() {
    const KEY: &str = "provider-fixture-key";
    let work = work(false);
    let replay = serde_json::from_value(json!({
        "format": "Anthropic",
        "model": work.model,
        "items": [{"type":"thinking","thinking":"private reasoning","signature":KEY}]
    }))
    .unwrap();
    let (_dir, harness) = fixture(
        vec![vec![
            Chunk::Replay(replay),
            submit("submit", json!({"answer":42})),
            end(Finish::ToolCalls),
        ]],
        json!({}),
    );
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .with_provider_credential(Some(KEY.into()))
        .run(work, &(), steer, CancellationToken::new())
        .await;
    assert!(matches!(
        report.outcome,
        Err(Failure::Provider(ProviderError::Invalid(_)))
    ));
    assert_eq!(report.messages.len(), 1);
    assert!(!serde_json::to_string(&report.messages)
        .unwrap()
        .contains(KEY));
}

#[tokio::test(start_paused = true)]
async fn stop_bounds_pending_steer_settlement() {
    struct PendingSettlement(CancellationToken);

    #[async_trait]
    impl WorkPort for PendingSettlement {
        async fn settle_steer(
            &self,
            id: &str,
            status: argentic_harness::providers::DeliveryStatus,
        ) -> Result<(), Failure> {
            assert_eq!(id, "offer");
            assert_eq!(
                status,
                argentic_harness::providers::DeliveryStatus::Accepted
            );
            self.0.cancel();
            std::future::pending().await
        }
    }

    let (_dir, harness) = fixture(
        vec![vec![end(Finish::Stop)], vec![end(Finish::Stop)]],
        json!({"cancelGraceMs": 10}),
    );
    let (send, steer) = mpsc::channel(1);
    let (consumed, receipt) = oneshot::channel();
    send.try_send(Steer {
        id: "offer".into(),
        reference: None,
        message: "accepted steer".into(),
        consumed,
    })
    .unwrap();
    let cancel = CancellationToken::new();
    let port = PendingSettlement(cancel.clone());
    let report = tokio::time::timeout(
        Duration::from_millis(100),
        harness.run(work(false), &port, steer, cancel),
    )
    .await
    .expect("Stop must return within the cancellation grace period");
    assert!(matches!(report.outcome, Err(Failure::Cancelled)));
    assert!(report.physical_end.forced());
    assert!(receipt.await.is_err());
    assert!(report
        .messages
        .contains(&Message::User("accepted steer".into())));
}

#[tokio::test]
async fn steer_is_not_acknowledged_or_retained_when_the_next_request_fails() {
    let (_dir, harness) = fixture(vec![vec![end(Finish::Stop)]], json!({}));
    let (send, steer) = mpsc::channel(1);
    let (consumed, receipt) = oneshot::channel();
    send.send(Steer {
        reference: None,
        id: "offer".into(),
        message: "steer to retry".into(),
        consumed,
    })
    .await
    .unwrap();
    let trace = Trace::default();
    let report = harness
        .run(work(false), &trace, steer, CancellationToken::new())
        .await;
    assert!(matches!(
        report.outcome,
        Err(Failure::Provider(ProviderError::Invalid(_)))
    ));
    assert!(receipt.await.is_err());
    assert!(!report
        .messages
        .contains(&Message::User("steer to retry".into())));
    assert!(trace.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn context_limit_counts_steer_without_acknowledging_an_unsent_request() {
    let (_dir, harness) = fixture(
        vec![vec![end(Finish::Stop)]],
        json!({"compaction":{"enabled":false}}),
    );
    let (send, steer) = mpsc::channel(1);
    let (consumed, receipt) = oneshot::channel();
    let message = "steer".repeat(8000);
    send.try_send(Steer {
        reference: None,
        id: "offer".into(),
        message: message.clone(),
        consumed,
    })
    .unwrap();
    let report = harness
        .with_context_window(Some(8192))
        .run(work(false), &(), steer, CancellationToken::new())
        .await;
    assert!(matches!(report.outcome, Err(Failure::ContextWindowLimit)));
    assert!(receipt.await.is_err());
    assert!(!report.messages.contains(&Message::User(message)));
}

#[tokio::test]
async fn steer_admitted_after_missing_submission_can_request_a_tool() {
    struct SteerDuringSummary {
        recording: RecordingProvider,
        send: mpsc::Sender<Steer>,
        late: Mutex<Option<Steer>>,
    }

    #[async_trait]
    impl Provider for SteerDuringSummary {
        async fn stream(
            &self,
            request: Request<'_>,
            cancel: CancellationToken,
        ) -> Result<ProviderStream, ProviderError> {
            if request.tools.is_empty() {
                assert_eq!(request.tool_choice, ToolChoice::Auto);
                self.send
                    .try_send(self.late.lock().unwrap().take().unwrap())
                    .unwrap();
            }
            if request.messages.last()
                == Some(&Message::User("Read notes.txt before you submit.".into()))
            {
                assert_eq!(request.tool_choice, ToolChoice::Auto);
                assert!(request.tools.iter().any(|tool| tool.name == "read"));
            } else if let Some(Message::Tool { call_id, content }) = request.messages.last() {
                if call_id == "read-notes" {
                    assert!(content.contains("result is 42"));
                    assert_eq!(request.tool_choice, ToolChoice::Auto);
                }
            } else if matches!(request.messages.last(), Some(Message::User(text))
                if text.contains("SUBMISSION_REQUIRED"))
            {
                assert_eq!(
                    request.tool_choice,
                    ToolChoice::Named("agsdl_submit_result")
                );
            }
            self.recording.stream(request, cancel).await
        }
    }

    let (send, steer) = mpsc::channel(1);
    let (late, late_receipt) = oneshot::channel();
    let provider = Arc::new(SteerDuringSummary {
        recording: RecordingProvider {
            requests: Arc::new(Requests::default()),
            provider: scripted(vec![
                vec![Chunk::Text("recent ".repeat(1350)), end(Finish::Stop)],
                vec![Chunk::Text("Earlier evidence".into()), end(Finish::Stop)],
                vec![
                    call("read-notes", "read", json!({"path":"notes.txt"})),
                    end(Finish::ToolCalls),
                ],
                vec![end(Finish::Stop)],
                vec![submit("done", json!({"answer":42})), end(Finish::ToolCalls)],
            ]),
        },
        send,
        late: Mutex::new(Some(Steer {
            id: "late".into(),
            message: "Read notes.txt before you submit.".into(),
            reference: None,
            consumed: late,
        })),
    });
    let (_dir, harness) = fixture_with_provider(
        provider,
        json!({"maxOutputTokens":256,"compaction":{"threshold":0.60,"keepRecentTurns":1}}),
    );
    let mut work = work(true);
    let mut older = recorded_tool_turn("old", "earlier evidence".into());
    if let Message::Assistant { text, .. } = &mut older[0] {
        *text = "old ".repeat(2250);
    }
    work.messages.extend(older);
    let report = harness
        .with_context_window(Some(8192))
        .run(work, &(), steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    late_receipt.await.unwrap();
}

#[tokio::test]
#[ignore = "explicit performance measurement"]
async fn scripted_turn_overhead() {
    const TURNS: usize = 256;
    let (_dir, harness) = fixture(
        vec![vec![Chunk::Text("done".into()), end(Finish::Stop)]; TURNS],
        json!({}),
    );
    let mut samples = Vec::with_capacity(TURNS);
    for _ in 0..TURNS {
        let work = work(false);
        let (_sender, steers) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        let start = std::time::Instant::now();
        let report = harness.run(work, &(), steers, cancel).await;
        samples.push(start.elapsed());
        assert!(report.outcome.is_ok());
    }
    samples.sort_unstable();
    let median = samples[TURNS / 2];
    println!("scripted harness turn: {median:?} median over {TURNS} turns");
    // Hosted CI runners only report timings; controlled runners enforce them.
    if std::env::var_os("ARGENTIC_PERF_REPORT_ONLY").is_none() {
        assert!(median < Duration::from_millis(5));
    }
}
