use super::*;
use crate::r#loop::shell_output::ShellOutputs;

const HEADER: &str = "Exit status: 9\n";

#[test]
fn shell_output_schema_costs_nothing_before_a_usable_id() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let policy = Policy::compile(&root, None, Some(Preset::Workspace), None, &[]).unwrap();
    let registry = Registry::new(&[root], policy, json!(true))
        .unwrap()
        .with_writes();
    let base = |registry: &Registry| Harness::base_tool_bytes(registry, PlanMode::Off, false);
    assert_eq!(
        base(&registry),
        compaction::tool_bytes(registry.tool_definitions())
    );
    let registry = registry.with_shell();
    let native = compaction::tool_bytes(registry.tool_definitions());
    assert_eq!(base(&registry), native);
    let output = ToolOutput::for_work(None);
    let mut store = ShellOutputs::default();
    let mut page = output.shell_page(HEADER, &"a".repeat(75_000), "");
    let _capture = output.accept(&mut page.page).unwrap().unwrap();
    assert_eq!(store.schema_bytes(), 0);
    store.accept(0, &mut page, Some(0));
    assert!(page.output_id.is_some());
    let added = store.schema_bytes();
    let tool = crate::r#loop::shell_output::definition();
    assert_eq!(added, tool.estimated_bytes());
    // Same compact JSON wrappers as the provider adapters, including the
    // separator in an existing array of tools.
    let function =
        json!({"name":tool.name,"description":tool.description,"parameters":tool.parameters});
    let chat = json!({"type":"function","function":function});
    let mut responses = function;
    responses["type"] = json!("function");
    responses["strict"] = json!(false);
    let messages =
        json!({"name":tool.name,"description":tool.description,"input_schema":tool.parameters});
    eprintln!("shell_output: {} parameters, {native} -> {} estimated bytes (+{added}), Chat +{}, Responses +{}, Messages +{}",
        tool.parameters.to_string().len(), native + added,
        chat.to_string().len()+1, responses.to_string().len()+1, messages.to_string().len()+1);
}

#[test]
fn short_shell_output_keeps_the_wire_format() {
    let output = ToolOutput::for_work(None);
    let mut store = ShellOutputs::default();
    for (index, stdout) in ["ok".to_owned(), "x".repeat(300)].into_iter().enumerate() {
        let mut page = output.shell_page(HEADER, &stdout, "err");
        assert!(output.accept(&mut page.page).unwrap().is_none());
        store.accept(index, &mut page, None);
        assert_eq!(store.schema_bytes(), 0);
        let mut original = format!(
            r#"{{"text":{},"next_cursor":null"#,
            json!(format!("{HEADER}stdout:\n{stdout}\nstderr:\nerr"))
        );
        if stdout.len() == 300 {
            original.push_str(r#","stream_offsets":[23,332]"#);
        }
        original.push('}');
        assert_eq!(serde_json::to_string(&page).unwrap(), original);
        eprintln!("short shell output: {} bytes, change +0", original.len());
    }
    output.reserve(64 * 1024 * 1024).unwrap();
}

#[tokio::test]
async fn shell_output_uses_only_the_accepted_capture_and_actual_boundaries() {
    const KEY: &str = "screened-provider-fixture";
    let output = ToolOutput::for_work(Some(KEY));
    let mut store = ShellOutputs::default();
    let middle = format!("\nstderr:\nfound .* {KEY} 🦀");
    let giant = "é".repeat(20_000);
    let out = format!("{giant}{middle}{giant}");
    let err = format!("{giant}\nstdout:\nother detail{giant}");
    let mut page = output.shell_page(HEADER, &out, &err);
    assert!(!page.page.text.contains("found") && !page.page.text.contains("other detail"));
    let file = output.accept(&mut page.page).unwrap().unwrap();
    let path = file.path().to_owned();
    let artifacts = vec![Artifact {
        turn: 1,
        call_id: "one".into(),
        file,
    }];
    store.accept(0, &mut page, Some(0));
    let id = page.output_id.as_ref().unwrap();
    assert!(id.chars().all(|ch| ch.is_ascii_hexdigit()));
    assert!(!serde_json::to_string(&page)
        .unwrap()
        .contains(&*path.to_string_lossy()));
    let tracker = TaskTracker::new();
    let query =
        |stream: &str, find: &str| json!({"output_id":id,"stream":stream,"find":find}).to_string();
    let first = query("stdout", "found .*");
    let read = async |s: String| {
        let result = store.read(&s, &artifacts, 512, &tracker).await.unwrap();
        assert!(result.len() <= 4096 && !result.contains(KEY));
        serde_json::from_str::<Value>(&result).unwrap()
    };
    let result = read(first.clone()).await;
    let text = result["text"].as_str().unwrap();
    assert!(text.starts_with("found .* [redacted] 🦀") && text.len() <= 512);
    let next = result["next_offset"].as_u64().unwrap() as usize;
    assert_eq!(next, out.find("found").unwrap() + text.len());
    let continued = read(json!({"output_id":id,"stream":"stdout","offset":next}).to_string()).await;
    assert_eq!(continued["text"], "é".repeat(256));
    assert_eq!(read(query("header", "Exit")).await["text"], HEADER);
    assert!(read(query("stderr", "other detail")).await["text"]
        .as_str()
        .unwrap()
        .starts_with("other detail"));
    for invalid in [
        query("stderr", "found .*"),
        query("stdout", "other detail"),
        query("stdout", ""),
        query("stdout", &"a".repeat(257)),
        query("unknown", "found"),
        json!({"output_id":id,"stream":"stdout","offset":1}).to_string(),
        json!({"output_id":id,"stream":"stderr","offset":u64::MAX}).to_string(),
        json!({"output_id":id,"stream":"stderr","find":null}).to_string(),
        json!({"output_id":id,"stream":"stdout","path":path}).to_string(),
        json!({"output_id":path,"stream":"stdout"}).to_string(),
    ] {
        let error = store
            .read(&invalid, &artifacts, 512, &tracker)
            .await
            .unwrap_err();
        assert!(!error.contains(&*path.to_string_lossy()));
    }
    assert!(store.read(&first, &artifacts, 1, &tracker).await.is_err());
    assert!(ShellOutputs::default()
        .read(&first, &artifacts, 512, &tracker)
        .await
        .is_err());
    assert_eq!(artifacts.len(), 1);
    drop(artifacts);
    assert!(!path.exists());
}

#[test]
fn distinct_output_ids_cannot_defeat_shell_repetition_detection() {
    let mut guard = repetition::Repetition::default();
    for i in 1..=5 {
        let call = ToolCall {
            id: i.to_string(),
            name: "shell".into(),
            arguments: "{}".into(),
        };
        let result = Message::Tool {
            call_id: call.id.clone(),
            content: json!({"text":"Exit status: 0\nsame","output_id":i.to_string()}).to_string(),
        };
        let observed = guard.observe(&[call], &[result]);
        if i == 5 {
            assert!(matches!(observed, Err(Failure::ToolLoop)));
        } else {
            assert_eq!(observed.unwrap(), i == 2);
        }
    }
}

#[tokio::test]
async fn whole_exchange_replacements_keep_a_bounded_route_to_earlier_outputs() {
    let output = ToolOutput::for_work(None);
    let mut store = ShellOutputs::default();
    let mut messages = Vec::new();
    let mut bytes = 0;
    for i in 0..15 {
        let mut page = output.shell_page(HEADER, &format!("entry {i}"), "");
        bytes += page.page.text.len();
        store.accept(i, &mut page, None);
        messages.push(Message::Tool {
            call_id: "same".into(),
            content: serde_json::to_string(&page).unwrap(),
        });
    }
    output.reserve(64 * 1024 * 1024 - bytes).unwrap();
    // Two summaries, then an omission replacing both. A replacement shifts
    // later positions and can contain more handles than fit in the notice.
    for range in [0..10, 1..6, 0..2] {
        let limit = store.notice_bytes(range.clone());
        let mut text = String::new();
        store.replace(&messages, range.clone(), &output, &mut text);
        assert!(text.len() <= limit && limit <= 256, "{text}");
        assert!(!text.contains("unavailable"));
        messages.splice(range, [Message::User(text)]);
    }
    assert!(output.reserve(1).is_err());
    let Message::User(note) = &messages[0] else {
        unreachable!()
    };
    assert!(note.contains("previous_output_id"));
    let mut id = note
        .split_once(": ")
        .unwrap()
        .1
        .split_whitespace()
        .next()
        .map(str::to_owned);
    for i in (0..15).rev() {
        let args = json!({"output_id":id, "stream":"stdout"}).to_string();
        let text = store
            .read(&args, &[], 512, &TaskTracker::new())
            .await
            .unwrap();
        let result: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(result["text"], format!("entry {i}"));
        id = result["previous_output_id"].as_str().map(str::to_owned);
    }
    assert!(id.is_none());
}
