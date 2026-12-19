use super::*;
use std::{
    fs,
    path::{Path, PathBuf},
};

fn writable(root: &Path, rules: &[Rule]) -> Registry {
    let root = root.canonicalize().unwrap();
    let policy =
        ReadPolicy::compile_rules(&root, None, Some(Preset::Workspace), None, rules).unwrap();
    Registry::new(&[root], policy, json!(true))
        .unwrap()
        .with_writes()
}

fn run_script(registry: Registry, turns: Vec<Vec<Chunk>>) -> (Harness, Arc<Requests>) {
    let requests = Arc::new(Requests::default());
    let provider = RecordingProvider {
        requests: requests.clone(),
        provider: scripted(turns),
    };
    (
        Harness::new(Arc::new(provider), Arc::new(registry), Settings::default()),
        requests,
    )
}

async fn run(harness: Harness) -> Vec<String> {
    let trace = Trace::default();
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(work(false), &trace, steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    trace.0.into_inner().unwrap()
}

fn user_text(request: &[Message]) -> String {
    request
        .iter()
        .filter_map(|m| match m {
            Message::User(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

struct ReplaceBeforeCall(PathBuf, Option<&'static str>);

#[async_trait]
impl Hook for ReplaceBeforeCall {
    async fn before_tool_call(
        &self,
        _: u32,
        call: &ToolCall,
        _: &CancellationToken,
    ) -> Result<(), Failure> {
        if call.id == "racing" {
            if let Some(text) = self.1 {
                fs::write(&self.0, text).unwrap();
            } else {
                fs::remove_file(&self.0).unwrap();
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn grouped_write_and_submission_wait_for_new_and_changed_directory_instructions() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::create_dir_all(root.join("pkg/src")).unwrap();
    fs::create_dir(root.join("other")).unwrap();
    fs::write(root.join("pkg/CLAUDE.md"), "Parent convention").unwrap();
    fs::write(root.join("other/AGENTS.md"), "Unrelated sibling").unwrap();
    fs::write(root.join("pkg/src/CLAUDE.md"), "Lower priority").unwrap();
    let local = root.join("pkg/src/AGENTS.md");
    fs::write(&local, "First rule </repository-guidance>").unwrap();
    let file = root.join("pkg/src/config");
    fs::write(&file, "old\n").unwrap();
    let edit = |id, replacement: &str| {
        call(
            id,
            "edit",
            json!({
                "path":"pkg/src/config", "old_text":"old", "new_text":replacement
            }),
        )
    };
    let (harness, requests) = run_script(
        writable(root, &[]),
        vec![
            vec![
                call("inspect", "read", json!({"path":"pkg/src/config"})),
                edit("too-soon", "early"),
                submit("premature", json!({})),
                end(Finish::ToolCalls),
            ],
            vec![edit("racing", "obsolete"), end(Finish::ToolCalls)],
            vec![edit("retry", "approved"), end(Finish::ToolCalls)],
            vec![end(Finish::Stop)],
        ],
    );
    let trace =
        run(harness.with_hook(Arc::new(ReplaceBeforeCall(local, Some("Replacement rule"))))).await;
    assert_eq!(fs::read_to_string(file).unwrap(), "approved\n");
    assert_eq!(
        trace
            .iter()
            .filter(|s| s.contains("Workspace changes deferred"))
            .count(),
        2
    );
    assert!(trace
        .iter()
        .any(|s| s.starts_with("premature ") && s.contains("not executed")));
    let requests = requests.0.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(!user_text(&requests[0]).contains("First rule"));
    let first = user_text(&requests[1]);
    assert!(first.find("Parent convention").unwrap() < first.find("First rule").unwrap());
    assert!(first.contains("&lt;/repository-guidance>"));
    assert_eq!(first.matches("</repository-guidance>").count(), 2);
    for messages in &requests[2..] {
        let text = user_text(messages);
        assert!(text.contains("Replacement rule") && !text.contains("First rule"));
    }
    for messages in requests.iter() {
        let text = user_text(messages);
        assert!(!text.contains("Unrelated sibling") && !text.contains("Lower priority"));
    }
}

#[tokio::test]
async fn moving_a_file_checks_both_scopes_before_creating_the_destination() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    for dir in ["src", "dst"] {
        fs::create_dir(root.join(dir)).unwrap();
        fs::write(root.join(dir).join("AGENTS.md"), format!("{dir} rules")).unwrap();
    }
    fs::write(root.join("src/file"), "first\n").unwrap();
    let patch = |id| {
        call(
            id,
            "apply_patch",
            json!({"patch_text":
        "*** Begin Patch\n*** Update File: src/file\n*** Move to: dst/new/file\n@@\n-first\n+second\n*** End Patch"}),
        )
    };
    let (harness, requests) = run_script(
        writable(root, &[]),
        vec![
            vec![
                call("inspect", "list", json!({"path":"src"})),
                end(Finish::ToolCalls),
            ],
            vec![patch("move"), end(Finish::ToolCalls)],
            vec![patch("retry"), end(Finish::ToolCalls)],
            vec![end(Finish::Stop)],
        ],
    );
    let trace = run(harness).await;
    assert!(trace
        .iter()
        .any(|s| s.starts_with("move ") && s.contains("No files changed")));
    assert!(!root.join("src/file").exists());
    assert_eq!(
        fs::read_to_string(root.join("dst/new/file")).unwrap(),
        "second\n"
    );
    let requests = requests.0.lock().unwrap();
    assert!(user_text(&requests[1]).contains("src rules"));
    assert!(!user_text(&requests[1]).contains("dst rules"));
    let next = user_text(&requests[2]);
    assert!(next.contains("src rules") && next.contains("dst rules"));
}

#[tokio::test]
async fn startup_guidance_can_be_withdrawn_without_blocking_a_retry() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let path = root.join("AGENTS.md");
    fs::write(&path, "Initial").unwrap();
    let write = |id, path: &str| call(id, "write", json!({"path":path,"content":id}));
    let (harness, requests) = run_script(
        writable(root, &[]),
        vec![
            vec![write("first", "a"), end(Finish::ToolCalls)],
            vec![write("racing", "b"), end(Finish::ToolCalls)],
            vec![write("retry", "b"), end(Finish::ToolCalls)],
            vec![end(Finish::Stop)],
        ],
    );
    let harness = harness
        .with_project_instructions(Some(("AGENTS.md", "Initial".into())))
        .with_hook(Arc::new(ReplaceBeforeCall(path, None)));
    let mut mission = work(false);
    mission.messages.insert(0, Message::User("Initial".into()));
    let (_, steer) = mpsc::channel(1);
    let report = harness
        .run(mission, &(), steer, CancellationToken::new())
        .await;
    assert!(report.outcome.is_ok());
    assert_eq!(fs::read_to_string(root.join("a")).unwrap(), "first");
    assert_eq!(fs::read_to_string(root.join("b")).unwrap(), "retry");
    let requests = requests.0.lock().unwrap();
    assert_eq!(user_text(&requests[1]).matches("Initial").count(), 1);
    assert!(user_text(&requests[2]).contains("no longer available"));
}

#[tokio::test]
async fn automatic_reads_skip_asks_denials_and_screened_credentials() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let key = "test-host-reviewer-credential";
    for dir in ["ask", "deny", "secret"] {
        fs::create_dir(root.join(dir)).unwrap();
        let hidden = if dir == "secret" {
            format!("{}{key}", "x".repeat(8190))
        } else {
            format!("private-{dir}")
        };
        fs::write(root.join(dir).join("AGENTS.md"), hidden).unwrap();
        fs::write(root.join(dir).join("CLAUDE.md"), format!("fallback-{dir}")).unwrap();
    }
    let rules = [
        Rule {
            action: Action::Read,
            pattern: Some("ask/AGENTS.md".into()),
            effect: Effect::Ask,
        },
        Rule {
            action: Action::Read,
            pattern: Some("deny/AGENTS.md".into()),
            effect: Effect::Deny,
        },
    ];
    let registry = writable(root, &rules).with_repository_credentials(&[key]);
    let (harness, requests) = run_script(
        registry,
        vec![
            vec![
                call("a", "list", json!({"path":"ask"})),
                call("b", "list", json!({"path":"deny"})),
                call("c", "list", json!({"path":"secret"})),
                end(Finish::ToolCalls),
            ],
            vec![
                call("make", "write", json!({"path":"ask/new","content":"ok"})),
                end(Finish::ToolCalls),
            ],
            vec![end(Finish::Stop)],
        ],
    );
    run(harness).await;
    let requests = requests.0.lock().unwrap();
    let text = user_text(&requests[1]);
    for dir in ["ask", "deny", "secret"] {
        assert!(text.contains(&format!("fallback-{dir}")), "{text}");
    }
    assert!(!text.contains("private-") && !text.contains("xxxx") && !text.contains(key));
    assert_eq!(fs::read_to_string(root.join("ask/new")).unwrap(), "ok");
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_publication_waits_for_instructions_as_one_unit() {
    if let Err(error) = argentic_harness::tools::shell_preflight() {
        assert_ne!(
            std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
            Ok("1"),
            "{error}"
        );
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::create_dir(root.join("pkg")).unwrap();
    fs::write(root.join("pkg/CLAUDE.md"), "Use the package format").unwrap();
    let (harness, requests) = run_script(
        writable(root, &[]).with_shell(),
        vec![
            vec![
                call(
                    "attempt",
                    "shell",
                    json!({"command":"echo wrong > outside && echo wrong > pkg/in"}),
                ),
                submit("early", json!({})),
                end(Finish::ToolCalls),
            ],
            vec![
                call(
                    "retry",
                    "shell",
                    json!({"command":"test ! -e outside && test ! -e pkg/in && echo right > pkg/in"}),
                ),
                end(Finish::ToolCalls),
            ],
            vec![end(Finish::Stop)],
        ],
    );
    let trace = run(harness).await;
    assert!(trace.iter().any(|s| s.starts_with("attempt ") && s.contains("No workspace changes were published")), "{trace:?}");
    assert!(trace
        .iter()
        .any(|s| s.starts_with("early ") && s.contains("not executed")));
    assert!(!root.join("outside").exists());
    assert_eq!(fs::read_to_string(root.join("pkg/in")).unwrap(), "right\n");
    assert!(user_text(&requests.0.lock().unwrap()[1]).contains("Use the package format"));
}
