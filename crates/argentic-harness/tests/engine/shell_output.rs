use super::*;
use std::sync::atomic::{AtomicU32, Ordering};

const KEY: &str = "fixture-provider-credential";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Cut {
    Initial,
    History,
    Both,
    Summary,
    Omission,
    Retry,
    Catalogue,
    CaptureLimit,
}

// The provider knows the prefix to look for, never the ID or the answer.
struct Probe {
    cut: Cut,
    stream: &'static str,
    prefix: &'static str,
    step: AtomicU32,
}

fn tool(messages: &[Message], id: &str) -> Value {
    messages
        .iter()
        .find_map(|message| match message {
            Message::Tool { call_id, content } if call_id == id => {
                Some(serde_json::from_str(content).unwrap())
            }
            _ => None,
        })
        .unwrap()
}

#[async_trait]
impl Provider for Probe {
    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        let messages = request.messages;
        if request.tools.is_empty() {
            assert_eq!(self.cut, Cut::Summary);
            return scripted(vec![vec![
                Chunk::Text("The test failed.".into()),
                end(Finish::Stop),
            ]])
            .stream(request, cancel)
            .await;
        }
        let step = self.step.fetch_add(1, Ordering::Relaxed);
        let delay = match self.cut {
            Cut::History => 4,
            Cut::Both | Cut::Summary | Cut::Retry => 1,
            _ => 0,
        };
        let visible = step > delay || (step > 0 && self.cut == Cut::Both);
        assert_eq!(
            request
                .tools
                .iter()
                .filter(|t| t.name == "shell_output")
                .count(),
            usize::from(visible),
            "{:?} step {step}",
            self.cut
        );
        if self.cut == Cut::Catalogue {
            // The first ID augments a cached extension catalogue. A later
            // revision must retain the tool exactly once in the same slot.
            let last = request.tools.last().unwrap();
            assert_eq!(last.name, "discover");
            assert_eq!(last.parameters["title"], u32::from(step >= 2));
            if visible {
                assert_eq!(request.tools[request.tools.len() - 2].name, "shell_output");
            }
        }
        let mut reply = Vec::new();
        if step == 0 {
            if self.cut == Cut::Omission {
                // Force the entire exchange out even with a 512-byte preview.
                reply.push(Chunk::Reasoning("r".repeat(24_000)));
            }
            let redirect = if self.stream == "stdout" { "" } else { " >&2" };
            let command = format!("printf x >> executions; cat diagnostic{redirect}; exit 1");
            reply.push(call("once", "shell", json!({"command":command})));
        } else if step <= delay {
            let page = tool(messages, "once");
            let text = page["text"].as_str().unwrap();
            assert_eq!(text.contains(self.prefix), self.cut != Cut::Both);
            assert_eq!(page["output_id"].is_string(), self.cut == Cut::Both);
            if self.cut == Cut::Retry {
                // The provider reveals a smaller window after seeing a complete
                // result. The retry must advertise the first ID immediately.
                return ScriptedProvider::new([vec![Err(ProviderError::ContextBudgetExceeded {
                    window: 8192,
                    input: Some(12_000),
                    requested: request.max_output_tokens,
                })]])
                .stream(request, cancel)
                .await;
            }
            reply.push(call(
                &format!("delay{step}"),
                "read",
                json!({"path":format!("note-{step}")}),
            ));
        } else if step == delay + 1 {
            let id = if matches!(self.cut, Cut::Summary | Cut::Omission) {
                let expected = if self.cut == Cut::Summary {
                    "The test failed."
                } else {
                    "messages omitted"
                };
                let notice = messages
                    .iter()
                    .find_map(|msg| match msg {
                        Message::User(text) if text.contains(expected) => {
                            text.split_once("latest first: ")
                        }
                        _ => None,
                    })
                    .unwrap();
                Value::String(notice.1.trim().into())
            } else {
                let page = tool(messages, "once");
                let text = page["text"].as_str().unwrap();
                assert!(text.starts_with("Exit status: 1\n") && !text.contains(self.prefix));
                if matches!(self.cut, Cut::History | Cut::Both | Cut::Retry) {
                    assert!(page.to_string().len() <= 4096);
                }
                assert_eq!(
                    page["capture_limited"] == true,
                    self.cut == Cut::CaptureLimit
                );
                assert!(page["output_id"].is_string());
                page["output_id"].clone()
            };
            reply.push(call(
                "recover",
                "shell_output",
                json!({
                    "output_id":id, "stream":self.stream, "find":self.prefix
                }),
            ));
            if self.cut == Cut::Catalogue {
                reply.push(call("refresh", "discover", json!({})));
            }
            if self.cut == Cut::CaptureLimit {
                reply.push(call(
                    "lost",
                    "shell_output",
                    json!({
                        "output_id":id, "stream":self.stream, "find":"discarded"
                    }),
                ));
            }
        } else {
            let page = tool(messages, "recover");
            assert_eq!(page["stream"], self.stream, "{page}");
            assert_eq!(page["capture_limited"], self.cut == Cut::CaptureLimit);
            let text = page["text"].as_str().unwrap();
            assert!(text.starts_with(self.prefix) && text.len() <= 512);
            if self.cut == Cut::CaptureLimit {
                assert!(tool(messages, "lost")["error"]
                    .as_str()
                    .unwrap()
                    .contains("not found"));
            }
            let answer = text.split(['\n', '|']).next().unwrap();
            reply.push(Chunk::Text(answer.into()));
        }
        reply.push(end(if step > delay + 1 {
            Finish::Stop
        } else {
            Finish::ToolCalls
        }));
        scripted(vec![reply]).stream(request, cancel).await
    }
}

fn shell_registry(root: &std::path::Path) -> Registry {
    let policy = ReadPolicy::compile(root, None, Some(Preset::Workspace), None, &[]).unwrap();
    Registry::new(&[root.to_path_buf()], policy, json!(true))
        .unwrap()
        .with_writes()
        .with_shell()
}

async fn probe(cut: Cut, stream: &'static str, prefix: &'static str, answer: &str, data: &str) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    std::fs::write(root.join("diagnostic"), data).unwrap();
    for i in 1..=4 {
        std::fs::write(root.join(format!("note-{i}")), format!("note {i}\n")).unwrap();
    }
    let mut registry = shell_registry(&root);
    if cut == Cut::Catalogue {
        registry = registry
            .with_extensions(Vec::new(), Arc::new(catalogue::Catalogue::default()))
            .unwrap();
    }
    let registry = Arc::new(registry);
    let (window, threshold, keep) = match cut {
        Cut::History => (22_000, 0.2, 4),
        Cut::Summary => (22_000, 0.1, 1),
        Cut::Omission => (8192, 0.8, 4),
        Cut::Retry => (32_768, 0.8, 1),
        _ => (32_768, 0.2, 1),
    };
    let settings = Settings::resolve(
        &json!({"compaction":{"threshold":threshold, "keepRecentTurns":keep}}),
        &json!({}),
        &json!({}),
    )
    .unwrap();
    let provider = Probe {
        cut,
        stream,
        prefix,
        step: AtomicU32::new(0),
    };
    let harness = Harness::new(Arc::new(provider), registry.clone(), settings)
        .with_provider_credential(Some(KEY.into()))
        .with_context_window(Some(window));
    let trace = Trace::default();
    let report = harness
        .run(
            work(false),
            &trace,
            mpsc::channel(1).1,
            CancellationToken::new(),
        )
        .await;
    assert_eq!(report.outcome.unwrap().text, answer);
    assert_eq!(std::fs::read(root.join("executions")).unwrap(), b"x");
    let events = trace.0.into_inner().unwrap();
    assert_eq!(events.iter().filter(|e| e.starts_with("once ")).count(), 1);
    let initial = events.iter().find_map(|e| e.strip_prefix("once ")).unwrap();
    let excerpt = events
        .iter()
        .find_map(|e| e.strip_prefix("recover "))
        .unwrap();
    let file = matches!(
        cut,
        Cut::Initial | Cut::Both | Cut::CaptureLimit | Cut::Catalogue
    );
    assert_eq!(report.artifacts.len(), usize::from(file));
    let page = tool(&report.messages, "recover");
    assert_eq!(initial.contains(answer), !file);
    if file {
        let id = page["output_id"].as_str().unwrap();
        assert!(initial.contains(id));
        assert!(!events
            .join("")
            .contains(&*report.artifacts[0].file.path().to_string_lossy()));
        let stored = std::fs::read_to_string(report.artifacts[0].file.path()).unwrap();
        assert!(stored.contains(answer) && !stored.contains(KEY));
    }
    if data.contains(KEY) {
        assert!(excerpt.contains("[redacted]") && !events.join("").contains(KEY));
    }
    eprintln!(
        "{cut:?} {stream}: {} source, {} first reply, {} excerpt bytes, one command",
        data.len(),
        initial.len(),
        excerpt.len()
    );

    // Keep the first report (and any artifact) alive. The same registry and
    // even the exact checkpoint cannot make the handle valid in a new work.
    let replay = call(
        "old",
        "shell_output",
        json!({"output_id":page["output_id"],"stream":stream,"find":prefix}),
    );
    let other = Harness::new(
        Arc::new(scripted(vec![
            vec![replay, end(Finish::ToolCalls)],
            vec![end(Finish::Stop)],
        ])),
        registry,
        Settings::default(),
    );
    let mut next = work(false);
    next.messages = report.messages.clone();
    next.messages.push(Message::User("Recover".into()));
    let other = other
        .run(next, &(), mpsc::channel(1).1, CancellationToken::new())
        .await;
    assert!(other.outcome.is_ok());
    let refused = tool(&other.messages, "old");
    assert!(refused["error"].as_str().unwrap().contains("unavailable"));
    assert!(refused.get("text").is_none());
}

fn shell_available() -> bool {
    if let Err(error) = argentic_harness::tools::shell_preflight() {
        assert_ne!(
            std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
            Ok("1"),
            "{error}"
        );
        eprintln!("Skipping shell_output: {error}");
        return false;
    }
    true
}

#[tokio::test]
async fn shell_output_recovers_diagnostics_without_reexecution() {
    if !shell_available() {
        return;
    }
    for stream in ["stdout", "stderr"] {
        let log = format!(
            "BEGIN\n{}\nDETAIL-897\n{}\nEND",
            "a".repeat(35_000),
            "b".repeat(35_000)
        );
        probe(Cut::Initial, stream, "DETAIL-", "DETAIL-897", &log).await;
        let log = format!(
            "{}\nmissing option 872\n{}",
            "a".repeat(6400),
            "b".repeat(6400)
        );
        probe(
            Cut::History,
            stream,
            "missing option ",
            "missing option 872",
            &log,
        )
        .await;
        let log = format!(
            "{}écart[α]=492|{KEY}{}",
            "é".repeat(18_000),
            "🦀".repeat(9000)
        );
        probe(Cut::Both, stream, "écart[α]=", "écart[α]=492", &log).await;
    }
    let lines = format!("{}invalid=87\n{}", "ok\n".repeat(1500), "ok\n".repeat(1500));
    probe(Cut::Initial, "stdout", "invalid=", "invalid=87", &lines).await;
    probe(Cut::Catalogue, "stdout", "invalid=", "invalid=87", &lines).await;
    let log = format!("{}reason=583|{KEY}{}", "q".repeat(6000), "w".repeat(6000));
    probe(Cut::Summary, "stderr", "reason=", "reason=583", &log).await;
    probe(Cut::Omission, "stdout", "reason=", "reason=583", &log).await;
    probe(Cut::Retry, "stdout", "reason=", "reason=583", &log).await;
    let log = format!(
        "{}code=713|{}discarded{}",
        "a".repeat(90_000),
        "b".repeat(60_000),
        "c".repeat(150_000)
    );
    probe(Cut::CaptureLimit, "stderr", "code=", "code=713", &log).await;
}

// Pin the provider's reported usage above the measured request and tool
// arguments. Reversing the batch or adding calls then costs the same here.
struct MixedReads {
    excerpts: usize,
    file_first: bool,
}

#[async_trait]
impl Provider for MixedReads {
    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        let reply = match request.messages.last() {
            Some(Message::User(_)) => vec![
                call(
                    "make",
                    "shell",
                    json!({"command":"printf x >> executions; cat diagnostic"}),
                ),
                end(Finish::ToolCalls),
            ],
            Some(Message::Tool { call_id, .. }) if call_id == "make" => {
                let capture = tool(request.messages, "make");
                let id = capture["output_id"].as_str().unwrap();
                let mut batch = vec![call(
                    "unknown",
                    "shell_output",
                    json!({"stream":"stdout","output_id":"missing"}),
                )];
                for i in 0..self.excerpts {
                    batch.push(call(
                        &format!("part{i}"),
                        "shell_output",
                        json!({
                            "stream":"stdout","output_id":id,"offset":32_000 + i * 512
                        }),
                    ));
                }
                let at = if self.file_first { 0 } else { batch.len() };
                batch.insert(
                    at,
                    call(
                        "notes",
                        "read",
                        json!({"path":"notes.txt","line_numbers":false}),
                    ),
                );
                batch.push(Chunk::End {
                    finish: Finish::ToolCalls,
                    usage: Some(Usage {
                        prompt_tokens: 11_264,
                        completion_tokens: 1_024,
                        cache_read_tokens: 0,
                        cache_creation_tokens: 0,
                        reasoning_tokens: None,
                    }),
                });
                batch
            }
            _ => vec![Chunk::Text("Done".into()), end(Finish::Stop)],
        };
        scripted(vec![reply]).stream(request, cancel).await
    }
}

#[tokio::test]
async fn shell_output_redistributes_unused_bytes_to_files_in_both_orders() {
    if !shell_available() {
        return;
    }
    // A generation reserve of 2,048 and fixed usage of 12,288 tokens
    // leave 9,216 or 1,024 bytes in the shared read budget.
    for (window, excerpts, file_bytes) in [(32_768, 0, 9_216), (32_768, 3, 7_680), (16_384, 7, 261)]
    {
        for file_first in [true, false] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().canonicalize().unwrap();
            let log = "🍏log\n".repeat(10_000);
            std::fs::write(root.join("diagnostic"), &log).unwrap();
            std::fs::write(root.join("notes.txt"), "a".repeat(55_000)).unwrap();
            let settings =
                Settings::resolve(&json!({"maxOutputTokens":2048}), &json!({}), &json!({}))
                    .unwrap();
            let provider = Arc::new(MixedReads {
                excerpts,
                file_first,
            });
            let harness = Harness::new(provider, Arc::new(shell_registry(&root)), settings)
                .with_context_window(Some(window));
            let report = harness
                .run(
                    work(false),
                    &(),
                    mpsc::channel(1).1,
                    CancellationToken::new(),
                )
                .await;
            assert_eq!(report.outcome.unwrap().text, "Done");
            assert_eq!(std::fs::read(root.join("executions")).unwrap(), b"x");
            assert!(tool(&report.messages, "unknown")["error"]
                .as_str()
                .unwrap()
                .contains("unavailable"));
            let notes = tool(&report.messages, "notes");
            let text = notes["text"].as_str().unwrap();
            assert!(text.starts_with("aaa") && notes["next_cursor"].is_string());
            assert_eq!(text.len(), file_bytes);
            let mut used = text.len();
            for i in 0..excerpts {
                let part = tool(&report.messages, &format!("part{i}"));
                let text = part["text"].as_str().unwrap();
                let start = 32_000 + i * 512;
                let end = part["next_offset"].as_u64().unwrap() as usize;
                assert_eq!(text, &log[start..end]);
                assert_eq!(text.len(), if window == 32_768 { 512 } else { 109 });
                used += text.len();
            }
            assert!(used <= (window as usize - 14_336) / 2);
        }
    }
}
