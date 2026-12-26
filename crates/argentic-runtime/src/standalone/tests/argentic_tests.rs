use super::*;
#[path = "../../../tests/support/mock_chat.rs"]
pub(super) mod mock_chat;
use crate::harness::ArgenticConfig030;
use axum::{body::Body, http::StatusCode};
use futures::StreamExt;
use mock_chat::{config, document, Request, Server, WAIT_FOR};
use std::{collections::BTreeMap, time::Duration};
use tokio::sync::oneshot;

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[path = "argentic_mcp_stdio_linux.rs"]
mod linux_mcp_stdio;

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[path = "cli_harnesses.rs"]
mod cli_harnesses;
#[path = "argentic_completion.rs"]
mod completion;
mod delegation;
#[path = "argentic_response.rs"]
mod response;
#[path = "agent_route_recovery.rs"]
mod route_recovery;

fn opt_in() -> BTreeSet<String> {
    BTreeSet::from(["argentic".into()])
}

fn retry_limits() -> crate::host::AgentLimits {
    serde_json::from_value(json!({"groups":{"team":{
        "limit":2,"harnesses":["argentic","claude-code","opencode"],"retryCooldownMs":60000
    }}}))
    .unwrap()
}

async fn open(f: &Fixture, memory: bool) -> Host {
    let mut host = f.open().await.unwrap();
    if memory {
        host.pool.close().await;
        host.pool = crate::sqlite::memory().await.unwrap();
        host.engine = Engine::new();
    }
    host
}

async fn start(host: &Host) -> RetainedStart030 {
    host.start_with_harnesses("start".into(), entry(), &opt_in())
        .await
        .unwrap_or_else(|error| {
            if let Ok(report) = serde_json::from_str::<Value>(&error.message) {
                panic!(
                    "{} {}: static {}, runtime {}",
                    error.code,
                    error.pointer,
                    report["static"]["diagnostics"],
                    report["runtime"]["diagnostics"]
                );
            }
            panic!("{} {}: {}", error.code, error.pointer, error.message)
        })
}

async fn until(mut predicate: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(WAIT_FOR, async {
        while !predicate().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("engine did not reach the expected state");
}

async fn finish(host: &Host, run: &RetainedStart030) -> Value {
    let identity = &run.receipt.identity;
    tokio::time::timeout(
        WAIT_FOR,
        host.engine
            .flow030()
            .supervisors
            .wait(&identity.system_start_id),
    )
    .await
    .expect("supervisor did not join")
    .unwrap();
    let state: String =
        sqlx::query_scalar("SELECT state_json FROM engine_flow030_runs WHERE system_id=?")
            .bind(&identity.system_start_id)
            .fetch_one(&host.pool)
            .await
            .unwrap();
    serde_json::from_str(&state).unwrap()
}

async fn close(host: &Host) {
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
}

fn completed(state: &Value) -> Value {
    let activation = &state["activations"][0];
    assert_eq!(activation["result"]["kind"], "completed", "{state}");
    serde_json::from_str(activation["result"]["outputJson"].as_str().unwrap()).unwrap()
}

async fn decisions(host: &Host) -> Vec<String> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT decision_json,state_json FROM engine_flow030_work_events e
        JOIN engine_flow030_work_state USING(system_id,invocation_id,activation_id)
        WHERE decision_json IS NOT NULL ORDER BY e.rowid",
    )
    .fetch_all(&host.pool)
    .await
    .unwrap();
    rows.iter()
        .map(|(raw, live)| {
            let decision =
                persistence::work_dto030::ProtocolDecision030::from_storage(raw, live).unwrap();
            serde_json::to_string(&decision).unwrap()
        })
        .collect()
}

#[tokio::test]
async fn coding_prompt_prefers_agents_over_claude_at_workspace_root() {
    const CHILD: &str = "ARGENTIC_TEST_PROJECT_INSTRUCTIONS_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = tokio::time::timeout(
            WAIT_FOR * 2,
            tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "standalone::tests::argentic_tests::coding_prompt_prefers_agents_over_claude_at_workspace_root",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "{stderr}\n{}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(
            stderr
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .any(
                    |event| event["kind"] == "argentic.projectInstructionsLoaded"
                        && event["file"] == "AGENTS.md"
                        && event["root"] == 0
                ),
            "{stderr}"
        );
        return;
    }

    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only","rules":[
        {"action":"read","match":"**","effect":"allow"}
    ]});
    let fixture = Fixture::new(&doc.to_string());
    std::fs::write(
        fixture.workspace.join("AGENTS.md"),
        "Use this workspace check.",
    )
    .unwrap();
    std::fs::write(
        fixture.workspace.join("CLAUDE.md"),
        "Secondary workspace note.",
    )
    .unwrap();
    std::fs::write(fixture.workspace.join(".env"), "private fixture value").unwrap();
    std::fs::write(fixture.workspace.join(".env.sample"), "sample fixture").unwrap();
    let mut cfg = config(&server.base_url, None);
    cfg["appendSystemPrompt"] = json!("Host prompt marker.");
    let host = open(&fixture, true)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let run = start(&host).await;
    let request = server.next_for("repository guidance").await;
    let system = request.body["messages"][0]["content"].as_str().unwrap();
    assert!(system.contains("Host prompt marker."));
    assert!(system.contains("(read Allow, write Deny)"));
    assert!(!system.contains("Use this workspace check."));
    assert_eq!(request.body["messages"][1]["role"], "user");
    let repository = request.body["messages"][1]["content"].as_str().unwrap();
    assert!(repository.starts_with(
        "Repository guidance from AGENTS.md at workspace root 0\n<repository-guidance>\nUse this workspace check.\n</repository-guidance>"
    ));
    assert!(repository.contains(r#"".env.sample""#));
    assert!(!repository.contains(r#"".env""#));
    assert!(!system.contains(".env.sample"));
    assert!(!request.body["messages"]
        .to_string()
        .contains("Secondary workspace note."));
    assert!(system.contains("agsdl_submit_result"));
    request.tool("read", json!({"path":".env"}));
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    let ask = pending_ask(&host, &scope).await;
    answer_person(&host, &scope, ask, "no", "").await;
    let refused = server.next_for("denied sensitive read").await;
    assert!(refused.body["messages"]
        .to_string()
        .contains("Read permission denied"));
    assert!(!refused.body["messages"]
        .to_string()
        .contains("private fixture value"));
    submit_done(refused);
    completed(&finish(&host, &run).await);
    close(&host).await;
    crate::agsdl_host_diagnostics030::flush().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn missing_skill_in_later_agent_blocks_preflight_and_start() {
    let mut doc = document();
    doc["agents"]["later"] = doc["agents"]["worker"].clone();
    doc["agents"]["later"]["skills"] = json!(["review"]);
    doc["skills"] = json!({"review":{"uri":"workspace/review/SKILL.md"}});
    doc["flow"]["steps"]["later"] = doc["flow"]["steps"]["read"].clone();
    doc["flow"]["steps"]["later"]["agent"] = json!("later");
    doc["flow"]["steps"]["read"]["next"] = json!(["later"]);
    let f = Fixture::new(&doc.to_string());
    let provider = config("https://example.test/v1", None);
    let host = open(&f, false)
        .await
        .with_argentic(serde_json::from_value(provider).unwrap())
        .unwrap();
    let allowed = opt_in();
    let entry = entry();
    let Err(error) = host
        .preflight_with_harnesses(entry.as_ref(), &allowed)
        .await
    else {
        panic!("Preflight must refuse the missing skill");
    };
    let error = error.into_failure();
    assert_eq!(error.code, "CONTENT_SOURCE_UNSUPPORTED", "{error:?}");
    assert_eq!(error.pointer, "/agents/later/skills");
    let Err(error) = host
        .start_with_harnesses("missing-skill".into(), entry, &allowed)
        .await
    else {
        panic!("Start must refuse the missing skill");
    };
    assert_eq!(error.code, "CONTENT_SOURCE_UNSUPPORTED", "{error:?}");
    assert!(host.runs().await.unwrap().is_empty());
    close(&host).await;
}

#[tokio::test]
async fn reads_and_submits_schema_valid_result() {
    for memory in [false, true] {
        let mut server = Server::start().await;
        let f = Fixture::new(&document().to_string());
        std::fs::write(f.workspace.join("memo.txt"), "Argentic read fixture").unwrap();
        let host = open(&f, memory)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        let first = server.next().await;
        assert_eq!(first.body["model"], "gpt-5.5");
        assert_eq!(first.body["max_completion_tokens"], 256);
        assert_eq!(first.body["reasoning_effort"], "high");
        assert!(first.body.get("tool_choice").is_none());
        assert!(first.body["messages"].to_string().contains("Read memo.txt"));
        first.tool("read", json!({"path":"memo.txt"}));
        let next = server.next().await;
        assert!(next.body.get("tool_choice").is_none());
        assert!(next.body["messages"]
            .to_string()
            .contains("Argentic read fixture"));
        let text =
            json!({"choices":[{"delta":{"content":"The memo is ready."},"finish_reason":"stop"}]});
        next.send(
            StatusCode::OK,
            format!("data: {text}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        );
        let correction = server.next().await;
        assert_eq!(
            correction.body["tool_choice"],
            json!({
                "type":"function","function":{"name":"agsdl_submit_result"}
            })
        );
        let messages = correction.body["messages"].to_string();
        assert!(messages.contains("Your previous reply did not call the agsdl_submit_result tool."));
        assert!(messages.contains("SUBMISSION_REQUIRED"));
        correction.tool(
            "agsdl_submit_result",
            json!({"results":{"report":{"body":"Argentic read fixture"}}}),
        );
        let output = completed(&finish(&host, &run).await);
        assert!(
            output.to_string().contains("Argentic read fixture"),
            "{output}"
        );
        close(&host).await;
    }
}

#[derive(Clone, Copy)]
enum NativeProvider {
    Messages,
    Responses,
}

impl NativeProvider {
    async fn server(self, doc: &mut Value) -> (Server, Value, &'static str) {
        let (path, protocol, model) = match self {
            Self::Messages => ("/v1/messages", "anthropic-messages", "claude-sonnet-4-6"),
            Self::Responses => ("/v1/responses", "openai-responses", "gpt-5.4"),
        };
        let server = Server::start_at(path).await;
        let base_url = match self {
            Self::Messages => server.base_url.strip_suffix("/v1").unwrap(),
            Self::Responses => &server.base_url,
        };
        doc["agents"]["worker"]["model"]["name"] = json!(format!("local/{model}#fixture"));
        doc["agents"]["worker"]["harnessSettings"]["maxOutputTokens"] = json!(4096);
        let config = json!({"providers":{"local":{"protocol":protocol,"baseUrl":base_url,
            "models":[format!("{model}#fixture")]}}});
        (server, config, model)
    }

    fn tool(self, request: Request, tool: &str, arguments: Value) {
        request.send(
            StatusCode::OK,
            self.tool_stream(tool, arguments, true),
            "text/event-stream",
        );
    }

    fn tool_stream(self, tool: &str, arguments: Value, complete: bool) -> String {
        self.tool_stream_with_usage(tool, arguments, complete, json!({"output_tokens":4}))
    }

    fn tool_stream_with_usage(
        self,
        tool: &str,
        arguments: Value,
        complete: bool,
        usage: Value,
    ) -> String {
        let mut reasoning = self.reasoning();
        if matches!(self, Self::Messages) && !complete {
            // Exercise a failed tool batch before the provider emits a chunk.
            reasoning["thinking"] = json!("");
        }
        let events = match self {
            Self::Messages => vec![
                json!({"type":"message_start","message":{"content":[],"usage":{"input_tokens":8,"output_tokens":1}}}),
                json!({"type":"content_block_start","index":0,"content_block":reasoning}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"content_block_start","index":1,"content_block":{
                    "type":"tool_use","id":"toolu_fixture","name":tool,"input":{}}}),
                json!({"type":"content_block_delta","index":1,"delta":{
                    "type":"input_json_delta","partial_json":arguments.to_string()}}),
                json!({"type":"content_block_stop","index":1}),
                json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":usage}),
                json!({"type":"message_stop"}),
            ],
            Self::Responses => vec![
                json!({"type":"response.created","response":{"id":"resp_fixture","status":"in_progress"}}),
                json!({"type":"response.output_item.done","output_index":0,"item":reasoning}),
                json!({"type":"response.output_item.done","output_index":1,"item":{
                    "type":"function_call","id":"fc_fixture","call_id":"call_fixture","name":tool,
                    "arguments":arguments.to_string(),"status":"completed"}}),
                json!({"type":"response.completed","response":{"status":"completed",
                    "usage":{"input_tokens":8,"output_tokens":4}}}),
            ],
        };
        let count = events.len() - usize::from(!complete);
        events
            .into_iter()
            .take(count)
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect()
    }

    fn reasoning(self) -> Value {
        match self {
            Self::Messages => {
                json!({"type":"thinking","thinking":"Read the memo","signature":"signed-fixture"})
            }
            Self::Responses => {
                json!({"type":"reasoning","id":"rs_fixture","summary":[],"encrypted_content":"encrypted-fixture"})
            }
        }
    }
}

async fn native_provider_reads_and_submits(provider: NativeProvider) {
    let mut doc = document();
    let (mut server, config, model) = provider.server(&mut doc).await;
    let f = Fixture::new(&doc.to_string());
    std::fs::write(f.workspace.join("memo.txt"), "Native provider memo").unwrap();
    let host = open(&f, false)
        .await
        .with_argentic(serde_json::from_value(config).unwrap())
        .unwrap();
    let run = start(&host).await;
    let first = server.next().await;
    assert_eq!(first.body["model"], model);
    let history_field = match provider {
        NativeProvider::Messages => {
            assert_eq!(first.headers["anthropic-version"], "2023-06-01");
            assert_eq!(first.body["thinking"]["budget_tokens"], 4095);
            let system = first.body["system"].as_array().unwrap();
            assert_eq!(system.last().unwrap()["cache_control"]["type"], "ephemeral");
            "messages"
        }
        NativeProvider::Responses => {
            assert_eq!(first.body["store"], false);
            assert_eq!(first.body["reasoning"]["effort"], "high");
            "input"
        }
    };
    assert!(first.body[history_field]
        .to_string()
        .contains("Read memo.txt"));
    provider.tool(first, "read", json!({"path":"memo.txt"}));
    let next = server.next().await;
    let history = next.body[history_field].as_array().unwrap();
    match provider {
        NativeProvider::Messages => {
            let assistant = history.iter().find(|m| m["role"] == "assistant").unwrap();
            assert_eq!(assistant["content"][0], provider.reasoning());
            assert_eq!(
                history.last().unwrap()["content"][0]["tool_use_id"],
                "toolu_fixture"
            );
            assert_eq!(
                history.last().unwrap()["content"][0]["cache_control"]["type"],
                "ephemeral"
            );
        }
        NativeProvider::Responses => {
            assert!(history.contains(&provider.reasoning()));
            assert_eq!(history.last().unwrap()["call_id"], "call_fixture");
        }
    }
    assert!(history
        .last()
        .unwrap()
        .to_string()
        .contains("Native provider memo"));
    provider.tool(
        next,
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"Native provider memo"}}}),
    );
    let output = completed(&finish(&host, &run).await);
    assert!(
        output.to_string().contains("Native provider memo"),
        "{output}"
    );
    close(&host).await;
}

#[tokio::test]
async fn anthropic_messages_reads_file_and_submits() {
    native_provider_reads_and_submits(NativeProvider::Messages).await;
}

#[tokio::test]
async fn anthropic_messages_requires_final_usage_for_explicit_token_budget() {
    let provider = NativeProvider::Messages;
    for (usage, failure) in [
        (json!({}), json!("missingUsage")),
        (json!({"output_tokens":12}), Value::Null),
        (json!({"output_tokens":129}), json!("tokenLimit")),
    ] {
        let mut doc = document();
        let (mut server, config, _) = provider.server(&mut doc).await;
        doc["agents"]["worker"]["harnessSettings"] =
            json!({"maxOutputTokens":128,"maxTotalTokens":50000});
        let fixture = Fixture::new(&doc.to_string());
        let host = open(&fixture, false)
            .await
            .with_argentic(serde_json::from_value(config).unwrap())
            .unwrap();
        let run = start(&host).await;
        let request = server.next().await;
        assert_eq!(request.body["max_tokens"], 128);
        let stream = provider.tool_stream_with_usage(
            "agsdl_submit_result",
            json!({"results":{"report":{"body":"done"}}}),
            true,
            usage,
        );
        request.send(StatusCode::OK, stream, "text/event-stream");
        let state = finish(&host, &run).await;
        let rows = usage_journal(&host, &run).await;
        let summary = &rows.last().unwrap()["usage"];
        assert_eq!(summary["failure"], failure, "{summary}");
        if failure.is_null() {
            assert_eq!(state["verdict"], "succeeded");
            assert_eq!(summary["chargedTokens"], 20);
        } else {
            assert_eq!(state["verdict"], "failed");
            assert!(summary["chargedTokens"].as_u64().unwrap() >= 128);
        }
        assert!(!server.has_pending_request());
        close(&host).await;
    }
}

#[tokio::test]
async fn openai_responses_reads_file_and_submits() {
    native_provider_reads_and_submits(NativeProvider::Responses).await;
}

#[tokio::test]
async fn corrects_in_same_instance_and_remembers_effort_rejection_for_the_attempt() {
    for memory in [false, true] {
        let mut server = Server::start().await;
        let f = Fixture::new(&document().to_string());
        let host = open(&f, memory)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        let request = server.next().await;
        assert_eq!(request.body["reasoning_effort"], "high");
        request.send(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"message":"Unknown parameter: reasoning_effort"}}"#,
            "application/json",
        );
        let retry = server.next().await;
        assert!(retry.body.get("reasoning_effort").is_none());
        retry.tool(
            "agsdl_submit_result",
            json!({"results":{"report":{"body":5}}}),
        );
        let request = server.next().await;
        assert!(request.body.get("reasoning_effort").is_none());
        assert!(request.body.get("tool_choice").is_none());
        let tool_reply = request.body["messages"].as_array().unwrap().last().unwrap();
        assert_eq!(tool_reply["tool_call_id"], "same-wire-id");
        let content = tool_reply["content"].as_str().unwrap();
        let (instruction, rest) = content.split_once("\n\n").unwrap();
        assert!(instruction.starts_with("Correct the result arguments"));
        let (quoted_errors, details) = rest.split_once("\n\n").unwrap();
        let decision: Value = serde_json::from_str(details).unwrap();
        let diagnostic = decision["diagnostics"][0]["message"].as_str().unwrap();
        assert!(quoted_errors
            .lines()
            .any(|line| line == format!("{diagnostic:?}")));
        request.tool(
            "agsdl_submit_result",
            json!({"results":{"report":{"body":"corrected"}}}),
        );
        let output = completed(&finish(&host, &run).await);
        assert!(output.to_string().contains("corrected"), "{output}");
        let mut kinds = Vec::new();
        for stored in decisions(&host).await {
            let stored: Value = serde_json::from_str(&stored).unwrap();
            let receipt: Value =
                serde_json::from_str(stored["receiptJson"].as_str().unwrap()).unwrap();
            kinds.push(receipt["decision"]["kind"].as_str().unwrap().to_owned());
        }
        assert_eq!(kinds.iter().filter(|kind| *kind == "correction").count(), 1);
        assert_eq!(kinds.iter().filter(|kind| *kind == "accepted").count(), 1);
        close(&host).await;
    }
}

#[tokio::test]
async fn denies_paths_under_either_read_ceiling() {
    for memory in [false, true] {
        let mut server = Server::start().await;
        let mut doc = document();
        doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only","rules":[
            {"action":"read","match":"memo.txt","effect": if memory {"allow"} else {"deny"}}]});
        let mut f = Fixture::new(&doc.to_string());
        if memory {
            let mut policy: Value =
                serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
            policy["permissions"] = json!({"preset":"read-only","rules":[
                {"action":"read","match":"memo.txt","effect":"deny"}]});
            let bytes = serde_json::to_vec(&policy).unwrap();
            std::fs::write(&f.policy, &bytes).unwrap();
            f.digest = digest(bytes);
        }
        std::fs::write(f.workspace.join("memo.txt"), "never disclosed").unwrap();
        let host = open(&f, memory)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        server.next().await.tool("read", json!({"path":"memo.txt"}));
        let request = server.next().await;
        let messages = request.body["messages"].to_string();
        assert!(!messages.contains("never disclosed"));
        assert!(messages.contains("denied"), "{messages}");
        request.tool(
            "agsdl_submit_result",
            json!({"results":{"report":{"body":"unavailable"}}}),
        );
        completed(&finish(&host, &run).await);
        close(&host).await;
    }
}

#[tokio::test]
async fn stop_joins_the_stream_and_records_replayable_physical_end() {
    for memory in [false, true] {
        let mut server = Server::start().await;
        let f = Fixture::new(&document().to_string());
        let host = open(&f, memory)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        let (dropped, did_drop) = oneshot::channel::<()>();
        let (streaming, did_stream) = oneshot::channel();
        let body = futures::stream::unfold(
            (Some(streaming), dropped),
            |(streaming, marker)| async move {
                match streaming {
                    Some(streaming) => {
                        let _ = streaming.send(());
                        Some((
                        Ok::<_, std::io::Error>(
                            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Streaming\"}}]}\n\n",
                        ),
                        (None, marker),
                    ))
                    }
                    None => std::future::pending().await,
                }
            },
        );
        server
            .next()
            .await
            .send(StatusCode::OK, Body::from_stream(body), "text/event-stream");
        tokio::time::timeout(WAIT_FOR, did_stream)
            .await
            .unwrap()
            .unwrap();
        let id = &run.receipt.identity;
        host.stop(EngineStopRequest {
            request_id: "stop".into(),
            system_start_id: id.system_start_id.clone(),
            activation_id: None,
        })
        .await
        .unwrap();
        let state = finish(&host, &run).await;
        assert_eq!(state["verdict"], "cancelled", "{state}");
        assert_eq!(
            host.read_argentic_response(
                &id.system_start_id,
                state["activations"][0]["id"].as_str().unwrap(),
            )
            .await
            .unwrap(),
            None
        );
        let physical: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM engine_flow030_events WHERE
                json_extract(event_json,'$.kind.PhysicalEnded.evidence.descendants_joined')=1
                AND receipt_json IS NOT NULL",
        )
        .fetch_one(&host.pool)
        .await
        .unwrap();
        assert_eq!(physical, 1);
        assert!(tokio::time::timeout(WAIT_FOR, did_drop)
            .await
            .unwrap()
            .is_err());
        let rows = usage_journal(&host, &run).await;
        let summary = rows.last().expect("Stop must flush final work usage");
        assert_eq!(summary["kind"], "argentic.workUsage");
        assert_eq!(summary["usage"]["failure"], "cancelled");
        assert_eq!(summary["usage"]["wireAttempts"], 1);
        close(&host).await;
        if !memory {
            let replay = persistence::replay_verify030::verify_path030(
                &f.data.join("engine.sqlite"),
                &id.system_start_id,
                &id.flow_invocation_id,
            )
            .await;
            assert!(replay.ok, "{:?}", replay.divergence);
        }
    }
}

#[tokio::test]
async fn stalled_argentic_streams_leave_other_runs_progressing() {
    check_stalled_argentic_streams(None).await;
}

#[tokio::test]
async fn run_request_limits_keep_concurrent_runs_isolated() {
    check_stalled_argentic_streams(Some(2)).await;
}

#[tokio::test]
async fn active_work_budget_fanout_reference() {
    check_active_work_budget_fanout(None).await;
}

#[tokio::test]
async fn active_work_budget_fanout_reuses_a_slot_and_stops_pending_work() {
    check_active_work_budget_fanout(NonZeroU32::new(2)).await;
}

async fn check_active_work_budget_fanout(limit: Option<NonZeroU32>) {
    const FANOUT: usize = 8;
    let mut server = Server::start().await;
    let mut doc = document();
    let branches: Vec<_> = (0..FANOUT).map(|id| format!("branch-{id}")).collect();
    let mut steps = serde_json::Map::new();
    for branch in &branches {
        steps.insert(
            branch.clone(),
            json!({"type":"agent","agent":"worker","instance":"new","prompt":branch}),
        );
    }
    steps.insert(
        "lead".into(),
        json!({"type":"agent","agent":"worker","instance":"new","next":branches}),
    );
    doc["flow"] = json!({"entry":"lead","steps":steps});
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let host = match limit {
        Some(limit) => host.with_max_active_work_per_run(limit),
        None => host,
    };
    let expected_active = limit.map_or(FANOUT, |limit| limit.get() as usize);
    let run = start(&host).await;
    let lead = server.next().await;
    let mut provider_bytes = lead.body.to_string().len();
    let admitted_at = tokio::time::Instant::now();
    submit_done(lead);

    let system = &run.receipt.identity.system_start_id;
    let count_pending = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM engine_flow030_outbox WHERE system_id=?
             AND status='pending' AND json_extract(effect_json,'$.kind.kind')='start'",
        )
        .bind(system)
        .fetch_one(&host.pool)
    };
    let count_admitted = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM engine_flow030_handoffs h
             JOIN engine_flow030_outbox o USING(system_id,invocation_id,effect_id)
             WHERE o.system_id=? AND json_extract(o.effect_json,'$.kind.kind')='start'",
        )
        .bind(system)
        .fetch_one(&host.pool)
    };
    let block = |request: Request| {
        let (dropped, observed) = oneshot::channel::<()>();
        let body = futures::stream::once(async move {
            let _marker = dropped;
            std::future::pending::<std::io::Result<String>>().await
        });
        request.send(StatusCode::OK, Body::from_stream(body), "text/event-stream");
        observed
    };
    let first = server.next().await;
    provider_bytes += first.body.to_string().len();
    let mut blocked = Vec::new();
    for _ in 1..expected_active {
        let request = server.next().await;
        provider_bytes += request.body.to_string().len();
        blocked.push(block(request));
    }
    let admission_ms = admitted_at.elapsed().as_millis();
    assert_eq!(
        count_pending().await.unwrap(),
        (FANOUT - expected_active) as i64
    );
    assert_eq!(
        count_admitted().await.unwrap(),
        (1 + expected_active) as i64
    );
    assert!(!server.has_pending_request());

    let reused_at = tokio::time::Instant::now();
    submit_done(first);
    let still_pending = if limit.is_some() {
        let next = server.next().await;
        provider_bytes += next.body.to_string().len();
        blocked.push(block(next));
        FANOUT - expected_active - 1
    } else {
        0
    };
    let work_result_count = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM engine_flow030_events WHERE system_id=?
             AND json_type(event_json,'$.kind.WorkResult')='object' AND receipt_json IS NOT NULL",
        )
        .bind(system)
        .fetch_one(&host.pool)
    };
    until(async || work_result_count().await.unwrap() == 2).await;
    let reuse_ms = reused_at.elapsed().as_millis();
    assert_eq!(count_pending().await.unwrap(), still_pending as i64);
    let stop_at = tokio::time::Instant::now();
    host.stop(EngineStopRequest {
        request_id: "stop-fanout".into(),
        system_start_id: system.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    assert_eq!(finish(&host, &run).await["verdict"], "cancelled");
    let stop_ms = stop_at.elapsed().as_millis();
    for stream in blocked {
        assert!(tokio::time::timeout(WAIT_FOR, stream)
            .await
            .unwrap()
            .is_err());
    }
    let no_admissions: i64 =
        sqlx::query_scalar("SELECT count(*) FROM engine_flow030_no_admissions WHERE system_id=?")
            .bind(system)
            .fetch_one(&host.pool)
            .await
            .unwrap();
    assert_eq!(no_admissions, still_pending as i64);
    assert_eq!(count_pending().await.unwrap(), 0);
    assert_eq!(
        count_admitted().await.unwrap(),
        (1 + FANOUT - still_pending) as i64
    );
    assert!(!server.has_pending_request());
    close(&host).await;
    println!(
        "work fanout: branches={FANOUT} peakActive={expected_active} withdrawn={no_admissions} admissionMs={admission_ms} completionMs={reuse_ms} stopMs={stop_ms} providerBytes={provider_bytes}",
    );
}

#[tokio::test]
async fn active_work_budget_steers_running_work_before_a_deferred_start() {
    check_steer_before_deferred_start(false).await;
}

#[tokio::test]
async fn harness_budget_steers_running_work_before_a_deferred_start() {
    check_steer_before_deferred_start(true).await;
}

async fn check_steer_before_deferred_start(harness_limit: bool) {
    let mut server = Server::start().await;
    let mut doc = document();
    doc.as_object_mut().unwrap().remove("flow");
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let host = if harness_limit {
        host.with_agent_limits(crate::host::AgentLimits {
            harnesses: BTreeMap::from([("argentic".into(), NonZeroU32::MIN)]),
            ..Default::default()
        })
        .unwrap()
    } else {
        host.with_max_active_work_per_run(NonZeroU32::MIN)
    };
    let run = host
        .start_with_harnesses("start".into(), None, &opt_in())
        .await
        .unwrap();
    let scope = api::RuntimeProjectionScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
        snapshot_id: run.receipt.identity.snapshot_id,
    };
    let deliver = |instance: &str, delivery: &str, prompt: &str| {
        host.deliver(api::DeliveryRequest030 {
            scope: scope.clone(),
            delivery_id: prompt.into(),
            agent_name: "worker".into(),
            instance: Some(instance.into()),
            delivery: delivery.into(),
            message_json: json!({"prompt":prompt}).to_string(),
        })
    };
    deliver("alpha", "queue", "Alpha work").await.unwrap();
    let alpha = server.next().await;
    assert!(alpha.body["messages"].to_string().contains("Alpha work"));
    deliver("beta", "queue", "Beta work").await.unwrap();
    deliver("beta", "steer", "Beta queued signal")
        .await
        .unwrap();
    deliver("alpha", "steer", "Alpha live signal")
        .await
        .unwrap();

    async fn receive_signal(
        server: &mut Server,
        mut request: Request,
        signal: &str,
        foreign_work: &str,
    ) -> Request {
        for limit in 1..=10 {
            let messages = request.body["messages"].to_string();
            assert!(!messages.contains(foreign_work));
            if messages.contains(signal) {
                return request;
            }
            // Advance a turn without tripping the identical-exchange limit
            // while the delivery task hands off the signal.
            request.tool("list", json!({"limit": limit}));
            request = server.next().await;
        }
        panic!("signal {signal} did not reach its work");
    }

    let alpha = receive_signal(&mut server, alpha, "Alpha live signal", "Beta work").await;
    assert_eq!(host.agent_capacity().harnesses["argentic"].waiting, 1);
    let pending: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM engine_flow030_outbox WHERE system_id=? AND status='pending'
         AND json_extract(effect_json,'$.kind.kind')='steer'
         AND instr(json_extract(effect_json,'$.kind.messageJson'),'Beta queued signal')>0",
    )
    .bind(&scope.system_start_id)
    .fetch_one(&host.pool)
    .await
    .unwrap();
    assert_eq!(pending, 1);
    let query = api::RuntimeProjectionQuery030 {
        system_start_id: scope.system_start_id.clone(),
        source: scope.source.clone(),
        snapshot_id: Some(scope.snapshot_id.clone()),
    };
    let read = async |key: &str| {
        host.lookup_delivery(&query, key)
            .await
            .unwrap()
            .delivery
            .unwrap()
    };
    let signal = read("Beta queued signal").await;
    let target = read("Beta work").await;
    assert!(!signal.admitted && !target.admitted);
    assert_eq!(
        signal.target_activation_id.as_ref(),
        Some(&target.activation_id)
    );
    assert!(signal.steered_into.is_none());
    submit_done(alpha);
    let beta = server.next().await;
    assert!(beta.body["messages"].to_string().contains("Beta work"));
    let beta = receive_signal(&mut server, beta, "Beta queued signal", "Alpha work").await;
    submit_done(beta);
    until(async || {
        let finished: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM engine_flow030_events WHERE system_id=?
             AND json_type(event_json,'$.kind.WorkResult')='object' AND receipt_json IS NOT NULL",
        )
        .bind(&scope.system_start_id)
        .fetch_one(&host.pool)
        .await
        .unwrap();
        finished == 2
    })
    .await;
    let received = read("Beta queued signal").await;
    assert_eq!(received.accepted_revision, signal.accepted_revision);
    assert_eq!(received.steered_into, Some(target.activation_id));
    assert!(!received.admitted && read("Beta work").await.admitted);
    host.shutdown(&[scope.system_start_id]).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn delivery_backlog_reference() {
    check_delivery_backlog(false).await;
}

#[tokio::test]
async fn delivery_backlog_bounds_disk_growth_without_losing_receipts() {
    check_delivery_backlog(true).await;
}

async fn check_delivery_backlog(limited: bool) {
    const WAVE: usize = 18;
    const LIMIT: u32 = 4;
    const BYTE_LIMIT: u64 = 32 * 1024;
    let mut server = Server::start().await;
    let mut doc = document();
    doc.as_object_mut().unwrap().remove("flow");
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_max_active_work_per_run(NonZeroU32::MIN);
    let host = if limited {
        host.with_delivery_backlog_limits(
            NonZeroU32::new(LIMIT).unwrap(),
            NonZeroU64::new(BYTE_LIMIT).unwrap(),
        )
        .unwrap()
    } else {
        host
    };
    let run = host
        .start_with_harnesses("start".into(), None, &opt_in())
        .await
        .unwrap();
    let scope = api::RuntimeProjectionScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
        snapshot_id: run.receipt.identity.snapshot_id.clone(),
    };
    let payload = |label: &str, chars: usize| {
        json!({"prompt": format!("{label} {}", "é".repeat(chars))}).to_string()
    };
    let input = |id: &str, instance: &str, chars: usize| api::DeliveryRequest030 {
        scope: scope.clone(),
        delivery_id: id.into(),
        agent_name: "worker".into(),
        instance: Some(instance.into()),
        delivery: "queue".into(),
        message_json: payload(id, chars),
    };
    host.deliver(input("active", "main", 0)).await.unwrap();
    let active = server.next().await;
    let mut provider_bytes = active.body.to_string().len();

    // Lose the answer after COMMIT. The existing receipt must still be readable
    // after other requests have filled the budget.
    let first = input("first", "main", 2048);
    let ack = host
        .engine
        .flow030()
        .install_operator_test_hook("delivery.ack");
    let mut lost = Box::pin(host.deliver(first.clone()));
    tokio::select! {
        _ = ack.reached() => (),
        result = &mut lost => panic!("delivery returned before the ACK barrier: {result:?}"),
    }
    drop(lost);
    let query = api::RuntimeProjectionQuery030 {
        system_start_id: scope.system_start_id.clone(),
        source: scope.source.clone(),
        snapshot_id: Some(scope.snapshot_id.clone()),
    };
    let receipt = host
        .lookup_delivery(&query, "first")
        .await
        .unwrap()
        .delivery
        .unwrap();
    assert!(!receipt.admitted);
    assert_eq!(receipt.statuses, ["sent", "queued"]);
    assert_eq!(receipt.instance.as_deref(), Some("main"));
    assert!(receipt.steered_into.is_none());
    let second = input("second", "waiting", 2048);
    let retained = host.deliver(second.clone()).await.unwrap();
    if limited {
        assert_eq!(
            host.deliver(input("fills-bytes", "waiting", 14 * 1024))
                .await
                .unwrap_err()
                .code,
            "DELIVERY_BUSY"
        );
        assert_eq!(
            host.deliver(input("never-fits", "waiting", 16 * 1024))
                .await
                .unwrap_err()
                .code,
            "INPUT_LIMIT"
        );
    }

    let wave_started = tokio::time::Instant::now();
    let wave = futures::future::join_all((0..WAVE).map(|id| {
        let host = &host;
        let request = input(&format!("wave-{id}"), &format!("instance-{id}"), 2048);
        async move {
            let started = tokio::time::Instant::now();
            let result = host.deliver(request.clone()).await;
            (request, result, started.elapsed().as_millis())
        }
    }));
    let mut latency = Vec::new();
    let mut rejected = Vec::new();
    for (request, result, ms) in tokio::time::timeout(WAIT_FOR, wave).await.unwrap() {
        latency.push(ms);
        if let Err(error) = result {
            assert_eq!(error.code, "DELIVERY_BUSY");
            rejected.push(request);
        }
    }
    let wave_ms = wave_started.elapsed().as_millis();
    let expected_backlog = if limited { LIMIT as usize } else { WAVE + 2 };
    assert_eq!(rejected.len(), WAVE + 2 - expected_backlog);
    assert!(!server.has_pending_request());
    let snapshot = || {
        sqlx::query_as::<_, (i64, i64, i64)>(
            "SELECT count(*), coalesce(sum(length(CAST(e.event_json AS BLOB))), 0),
                    length(CAST(r.state_json AS BLOB))
             FROM engine_flow030_runs r JOIN engine_flow030_events e USING(system_id,invocation_id)
             WHERE r.system_id=? AND json_type(e.event_json,'$.kind.Deliver')='object'
               AND e.receipt_json IS NOT NULL GROUP BY r.system_id,r.invocation_id",
        )
        .bind(&scope.system_start_id)
        .fetch_one(&host.pool)
    };
    let (events, journal_bytes, state_bytes) = snapshot().await.unwrap();
    assert_eq!(events, (1 + expected_backlog) as i64);
    let recovered = host.deliver(first).await.unwrap();
    assert_eq!(receipt.event_id, recovered.event_id);
    assert_eq!(receipt.accepted_revision, recovered.revision);
    assert_eq!(
        host.lookup_delivery(&query, "first")
            .await
            .unwrap()
            .delivery,
        Some(receipt)
    );
    assert_eq!(
        recovered.revision.parse::<u64>().unwrap() + 1,
        retained.revision.parse::<u64>().unwrap()
    );
    assert_eq!(
        host.deliver(second.clone()).await.unwrap().revision,
        retained.revision
    );
    let mut conflict = second;
    conflict.message_json = payload("changed second", 2048);
    assert_eq!(
        host.deliver(conflict).await.unwrap_err().code,
        "CORRELATION"
    );
    assert_eq!(
        snapshot().await.unwrap(),
        (events, journal_bytes, state_bytes)
    );

    submit_done(active);
    let next = server.next().await;
    provider_bytes += next.body.to_string().len();
    if let Some(retry) = rejected.first() {
        host.deliver(retry.clone()).await.unwrap();
        assert_eq!(snapshot().await.unwrap().0, events + 1);
    }
    let (drop_marker, stream_closed) = oneshot::channel::<()>();
    let body = futures::stream::once(async move {
        let _keep = drop_marker;
        std::future::pending::<std::io::Result<String>>().await
    });
    next.send(StatusCode::OK, Body::from_stream(body), "text/event-stream");
    let stop_started = tokio::time::Instant::now();
    host.stop(EngineStopRequest {
        request_id: "stop-backlog".into(),
        system_start_id: scope.system_start_id,
        activation_id: None,
    })
    .await
    .unwrap();
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "cancelled");
    let stop_ms = stop_started.elapsed().as_millis();
    let completed = host
        .lookup_delivery(&query, "active")
        .await
        .unwrap()
        .delivery
        .unwrap();
    assert!(completed.admitted);
    assert!(completed.statuses.iter().any(|s| s == "consumed"));
    let mut broken: persistence::flow030::FlowState030 =
        serde_json::from_value(state.clone()).unwrap();
    broken
        .activations
        .iter_mut()
        .find(|a| a.id == completed.activation_id)
        .unwrap()
        .result = None;
    let mut tx = host.pool.begin().await.unwrap();
    let error =
        persistence::replay_verify030::delivery_receipt(&mut tx, &broken, &completed.event_id)
            .await
            .unwrap_err();
    assert_eq!(error.code, "CORRELATION");
    tx.rollback().await.unwrap();
    let stopped = ["first", "second"];
    let mut admitted = 0;
    for key in stopped {
        let delivery = host
            .lookup_delivery(&query, key)
            .await
            .unwrap()
            .delivery
            .unwrap();
        admitted += usize::from(delivery.admitted);
        assert!(!delivery.statuses.iter().any(|s| s == "consumed"));
    }
    assert_eq!(admitted, 1);
    assert!(tokio::time::timeout(WAIT_FOR, stream_closed)
        .await
        .unwrap()
        .is_err());
    assert!(!server.has_pending_request());
    close(&host).await;
    let identity = &run.receipt.identity;
    let replay = persistence::replay_verify030::verify_path030(
        &fixture.data.join("engine.sqlite"),
        &identity.system_start_id,
        &identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
    latency.sort_unstable();
    println!(
        "delivery backlog: offered={WAVE} queued={expected_backlog} refused={} stateBytes={state_bytes} journalBytes={journal_bytes} waveMs={wave_ms} p50Ms={} p95Ms={} stopMs={stop_ms} providerBytes={provider_bytes}",
        rejected.len(),
        latency[(WAVE * 50).div_ceil(100) - 1],
        latency[(WAVE * 95).div_ceil(100) - 1],
    );
}

#[tokio::test]
async fn unrelated_delivery_and_stop_survive_damaged_input_history() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc.as_object_mut().unwrap().remove("flow");
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_max_active_work_per_run(NonZeroU32::MIN)
        .with_delivery_backlog_limits(NonZeroU32::MIN, NonZeroU64::new(16 * 1024).unwrap())
        .unwrap();
    let run = host
        .start_with_harnesses("start".into(), None, &opt_in())
        .await
        .unwrap();
    let identity = &run.receipt.identity;
    let delivery = |id: &str, message: &str| api::DeliveryRequest030 {
        scope: api::RuntimeProjectionScope030 {
            system_start_id: identity.system_start_id.clone(),
            source: run.capture.source.clone(),
            snapshot_id: identity.snapshot_id.clone(),
        },
        delivery_id: id.into(),
        agent_name: "worker".into(),
        instance: Some(id.into()),
        delivery: "queue".into(),
        message_json: json!({"prompt": message.repeat(128)}).to_string(),
    };
    let accepted = host
        .deliver(delivery("work", "original-input "))
        .await
        .unwrap();
    let active = server.next().await;
    assert_eq!(
        sqlx::query("UPDATE engine_flow030_events SET event_json=replace(event_json,'original-input','damaged-input') WHERE system_id=? AND event_id=?")
            .bind(&identity.system_start_id)
            .bind(&accepted.event_id)
            .execute(&host.pool)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    let query = api::RuntimeProjectionQuery030 {
        system_start_id: identity.system_start_id.clone(),
        source: run.capture.source.clone(),
        snapshot_id: Some(identity.snapshot_id.clone()),
    };
    assert_eq!(
        host.lookup_delivery(&query, "work").await.unwrap_err().code,
        "CORRELATION"
    );
    for text in ["original-input ", "damaged-input "] {
        assert_eq!(
            host.deliver(delivery("work", text)).await.unwrap_err().code,
            "CORRELATION"
        );
    }
    let next = delivery("next", "independent-input ");
    let queued = host.deliver(next.clone()).await.unwrap();
    assert_eq!(host.deliver(next).await.unwrap().revision, queued.revision);
    let seen = host
        .lookup_delivery(&query, "next")
        .await
        .unwrap()
        .delivery
        .unwrap();
    assert_eq!(seen.accepted_revision, queued.revision);
    assert!(!seen.admitted);
    submit_done(active);

    let turned = server.next().await;
    let provider_body = turned.body.to_string();
    assert!(provider_body.contains("independent-input"));
    assert!(!provider_body.contains("original-input"));
    assert!(!provider_body.contains("damaged-input"));
    let (retired_effect, original_effect): (String, String) = sqlx::query_as(
        "SELECT effect_id,effect_json FROM engine_flow030_outbox
         WHERE system_id=? AND event_id=? AND status='settled'
           AND json_extract(effect_json,'$.kind.kind')='start'",
    )
    .bind(&identity.system_start_id)
    .bind(&accepted.event_id)
    .fetch_one(&host.pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE engine_flow030_outbox SET effect_json=json_set(effect_json,'$.kind.kind','damaged')
         WHERE system_id=? AND effect_id=?",
    )
    .bind(&identity.system_start_id)
    .bind(&retired_effect)
    .execute(&host.pool)
    .await
    .unwrap();

    let (drop_marker, stream_closed) = oneshot::channel::<()>();
    let body = futures::stream::once(async move {
        let _keep = drop_marker;
        std::future::pending::<std::io::Result<String>>().await
    });
    turned.send(StatusCode::OK, Body::from_stream(body), "text/event-stream");
    let finishing = host
        .engine
        .flow030()
        .install_operator_test_hook("supervisor.finish");
    let stop = EngineStopRequest {
        request_id: "stop-damaged-history".into(),
        system_start_id: identity.system_start_id.clone(),
        activation_id: None,
    };
    let receipt = tokio::time::timeout(WAIT_FOR, host.stop(stop))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        receipt,
        persistence::public::PublicStopState::Requested { .. }
    ));
    tokio::time::timeout(WAIT_FOR, finishing.reached())
        .await
        .unwrap();
    finishing.release();
    assert_eq!(finish(&host, &run).await["verdict"], "cancelled");
    assert!(tokio::time::timeout(WAIT_FOR, stream_closed)
        .await
        .unwrap()
        .is_err());
    assert!(!host
        .engine
        .flow030()
        .supervisors
        .has_task(&identity.system_start_id)
        .unwrap());
    host.shutdown(&[]).await.unwrap();
    // Both Stop and shutdown ran with the retired effect still damaged.
    // Restore it only for the existing forensic check on the altered input.
    let restored = sqlx::query("UPDATE engine_flow030_outbox SET effect_json=? WHERE system_id=? AND effect_id=? AND json_extract(effect_json,'$.kind.kind')='damaged'")
        .bind(original_effect)
        .bind(&identity.system_start_id)
        .bind(&retired_effect)
        .execute(&host.pool)
        .await
        .unwrap();
    assert_eq!(restored.rows_affected(), 1);
    host.close().await.unwrap();
    let replay = persistence::replay_verify030::verify_path030(
        &fixture.data.join("engine.sqlite"),
        &identity.system_start_id,
        &identity.flow_invocation_id,
    )
    .await;
    assert_eq!(replay.divergence.unwrap().field, "state.events.fingerprint");
}

#[tokio::test]
async fn long_mailbox_run_keeps_completed_journal_replayable() {
    const ROUNDS: usize = 30;
    let mut server = Server::start().await;
    let mut doc = document();
    doc.as_object_mut().unwrap().remove("flow");
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_max_active_work_per_run(NonZeroU32::MIN);
    let run = host
        .start_with_harnesses("start".into(), None, &opt_in())
        .await
        .unwrap();
    let identity = &run.receipt.identity;
    let scope = api::RuntimeProjectionScope030 {
        system_start_id: identity.system_start_id.clone(),
        source: run.capture.source.clone(),
        snapshot_id: identity.snapshot_id.clone(),
    };
    let deliver = |index: usize| {
        let label = format!("round-{index:02}!");
        host.deliver(api::DeliveryRequest030 {
            scope: scope.clone(),
            delivery_id: label.clone(),
            agent_name: "worker".into(),
            instance: Some(format!("round-{index:02}")),
            delivery: "queue".into(),
            message_json: json!({"prompt": format!("{label} {}", "x".repeat(12 * 1024))})
                .to_string(),
        })
    };
    let completed = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM engine_flow030_events WHERE system_id=?
             AND json_extract(event_json,'$.kind.WorkResult.physical.descendants_joined')=1
             AND receipt_json IS NOT NULL",
        )
        .bind(&identity.system_start_id)
    };
    let mut latencies = Vec::new();
    let mut provider_bytes = 0;
    deliver(0).await.unwrap();
    let mut request = server.next().await;
    for index in 0..ROUNDS {
        let started = tokio::time::Instant::now();
        let body = request.body.to_string();
        assert!(body.contains(&format!("round-{index:02}!")));
        assert_eq!(body.matches("round-").count(), 1);
        provider_bytes += body.len();
        // The run ends when its mailbox drains. Keep its next delivery queued
        // before letting this work reach physical completion.
        deliver(index + 1).await.unwrap();
        submit_done(request);
        until(async || completed().fetch_one(&host.pool).await.unwrap() == index as i64 + 1).await;
        request = server.next().await;
        latencies.push(started.elapsed().as_millis());
    }
    let journal_size: (i64, i64) = sqlx::query_as(
        "SELECT count(*), coalesce(sum(length(CAST(event_json AS BLOB))), 0)
         FROM engine_flow030_events WHERE system_id=? AND receipt_json IS NOT NULL",
    )
    .bind(&identity.system_start_id)
    .fetch_one(&host.pool)
    .await
    .unwrap();
    let state_bytes: i64 = sqlx::query_scalar(
        "SELECT length(CAST(state_json AS BLOB)) FROM engine_flow030_runs WHERE system_id=?",
    )
    .bind(&identity.system_start_id)
    .fetch_one(&host.pool)
    .await
    .unwrap();

    provider_bytes += request.body.to_string().len();
    let (drop_marker, stream_closed) = oneshot::channel::<()>();
    let body = futures::stream::once(async move {
        let _keep = drop_marker;
        std::future::pending::<std::io::Result<String>>().await
    });
    request.send(StatusCode::OK, Body::from_stream(body), "text/event-stream");
    let stop_started = tokio::time::Instant::now();
    host.stop(EngineStopRequest {
        request_id: "stop-long-mailbox".into(),
        system_start_id: identity.system_start_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    let stop_acknowledged = tokio::time::Instant::now();
    assert_eq!(finish(&host, &run).await["verdict"], "cancelled");
    let stop_joined = tokio::time::Instant::now();
    assert!(tokio::time::timeout(WAIT_FOR, stream_closed)
        .await
        .unwrap()
        .is_err());
    let shutdown_started = tokio::time::Instant::now();
    host.shutdown(&[]).await.unwrap();
    let shutdown_ms = shutdown_started.elapsed().as_millis();
    host.close().await.unwrap();

    let reopened = open(&fixture, false).await;
    assert!(reopened.active_runs().await.unwrap().is_empty());
    assert_eq!(
        completed().fetch_one(&reopened.pool).await.unwrap(),
        ROUNDS as i64
    );
    let replay = persistence::replay_verify030::verify_path030(
        &fixture.data.join("engine.sqlite"),
        &identity.system_start_id,
        &identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
    close(&reopened).await;
    let db_bytes = std::fs::metadata(fixture.data.join("engine.sqlite"))
        .unwrap()
        .len();
    let percentile = |window: &[u128], percentile: usize| {
        let mut samples = window.to_vec();
        samples.sort_unstable();
        samples[(samples.len() * percentile).div_ceil(100) - 1]
    };
    let first = &latencies[..6];
    let last = &latencies[ROUNDS - 6..];
    println!(
        "long mailbox: completed={ROUNDS} events={} journalBytes={} stateBytes={state_bytes} dbBytes={db_bytes} firstP50Ms={} firstP95Ms={} lastP50Ms={} lastP95Ms={} stopAckMs={} joinAfterAckMs={} stopMs={} shutdownMs={shutdown_ms} providerBytes={provider_bytes}",
        journal_size.0, journal_size.1,
        percentile(first, 50), percentile(first, 95),
        percentile(last, 50), percentile(last, 95),
        (stop_acknowledged - stop_started).as_millis(),
        (stop_joined - stop_acknowledged).as_millis(),
        (stop_joined - stop_started).as_millis(),
    );
}

async fn check_stalled_argentic_streams(run_limit: Option<u32>) {
    const STALLED: usize = 8;
    const FAST: usize = 6;
    const SEED: usize = 41;
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    let fixture = Fixture::new(&doc.to_string());
    let mut provider = config(&server.base_url, None);
    if let Some(run_limit) = run_limit {
        provider["maxRunProviderRequests"] = json!(run_limit);
    }
    let host = open(&fixture, false)
        .await
        .with_argentic(serde_json::from_value(provider).unwrap())
        .unwrap();
    let start_run = |index: usize| {
        let host = &host;
        async move {
            let start = tokio::time::Instant::now();
            let entry = EngineEntry {
                delivery_id: format!("concurrent-entry-{index}"),
                message_json:
                    json!({"resources":{"tag":{"value":format!("concurrent-marker-{index:02}!")}}})
                        .to_string(),
            };
            let run = tokio::time::timeout(
                WAIT_FOR,
                host.start_with_harnesses(format!("concurrent-{index}"), Some(entry), &opt_in()),
            )
            .await
            .unwrap()
            .unwrap();
            (index, run, start.elapsed().as_millis())
        }
    };
    let request_index = |request: &Request| {
        let messages = request.body["messages"].to_string();
        let indices: Vec<_> = (0..STALLED + FAST)
            .filter(|index| messages.contains(&format!("concurrent-marker-{index:02}!")))
            .collect();
        assert_eq!(
            indices.len(),
            1,
            "each request must contain only its own run marker"
        );
        indices[0]
    };
    let order: Vec<_> = (0..STALLED).map(|n| (SEED + n * 5) % STALLED).collect();
    let stall = async {
        let mut streams = BTreeMap::new();
        let mut bytes = 0;
        for _ in 0..STALLED {
            let request = server.next().await;
            let index = request_index(&request);
            assert!(index < STALLED);
            bytes += serde_json::to_vec(&request.body).unwrap().len();
            let (dropped, did_drop) = oneshot::channel::<()>();
            let (streaming, did_stream) = oneshot::channel();
            let body = futures::stream::unfold(
                (Some(streaming), dropped),
                |(streaming, marker)| async move {
                    if let Some(streaming) = streaming {
                        let _ = streaming.send(());
                        Some((
                            Ok::<_, std::io::Error>("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"waiting\"}}]}\n\n"),
                            (None, marker),
                        ))
                    } else {
                        std::future::pending().await
                    }
                },
            );
            request.send(StatusCode::OK, Body::from_stream(body), "text/event-stream");
            tokio::time::timeout(WAIT_FOR, did_stream)
                .await
                .unwrap()
                .unwrap();
            assert!(streams.insert(index, did_drop).is_none());
        }
        (streams, bytes)
    };
    let (mut stalled, (mut streams, stalled_bytes)) = tokio::join!(
        futures::future::join_all(order.iter().copied().map(start_run)),
        stall
    );
    assert_eq!(host.active_runs().await.unwrap().len(), STALLED);

    let stop_run = |(index, run, dropped): (usize, RetainedStart030, oneshot::Receiver<()>)| {
        let host = &host;
        async move {
            let start = tokio::time::Instant::now();
            let system = &run.receipt.identity.system_start_id;
            let registry = &host.engine.flow030().supervisors;
            let dispatch = {
                let gate = registry.dispatcher(system).unwrap().lock.unwrap();
                Arc::downgrade(&gate)
            };
            tokio::time::timeout(WAIT_FOR, async {
                let joined = registry.wait(system);
                tokio::pin!(joined);
                assert!(futures::poll!(&mut joined).is_pending());
                host.stop(EngineStopRequest {
                    request_id: format!("stop-concurrent-{index}"),
                    system_start_id: system.clone(),
                    activation_id: None,
                })
                .await
                .unwrap();
                joined.await.unwrap();
                assert_eq!(finish(host, &run).await["verdict"], "cancelled");
                assert!(dropped.await.is_err());
                assert!(
                    dispatch.upgrade().is_none(),
                    "finished run retained its dispatch gate"
                );
            })
            .await
            .unwrap();
            start.elapsed().as_millis()
        }
    };
    let late = stalled.split_off(STALLED / 2);
    let early_stops: Vec<_> = stalled
        .into_iter()
        .map(|(index, run, _)| (index, run, streams.remove(&index).unwrap()))
        .collect();
    let work_started = tokio::time::Instant::now();
    let respond_to_fast_runs = async {
        let mut seen = [0; FAST];
        let mut bytes = 0;
        for _ in 0..FAST * 2 {
            let request = server.next().await;
            let index = request_index(&request);
            assert!((STALLED..STALLED + FAST).contains(&index));
            bytes += serde_json::to_vec(&request.body).unwrap().len();
            let step = &mut seen[index - STALLED];
            assert!(*step < 2);
            *step += 1;
            if *step == 1 {
                request.tool(
                    "write",
                    json!({
                        "path": format!("effect-{index}"),
                        "content": format!("value-{index}"),
                    }),
                );
            } else {
                assert_write_applied(&request);
                submit_done(request);
            }
        }
        assert_eq!(seen, [2; FAST]);
        bytes
    };
    let (fast, fast_bytes, mut stop_ms) = tokio::join!(
        futures::future::join_all((STALLED..STALLED + FAST).map(start_run)),
        respond_to_fast_runs,
        futures::future::join_all(early_stops.into_iter().map(stop_run)),
    );
    for (index, run, _) in &fast {
        assert_eq!(finish(&host, run).await["verdict"], "succeeded");
        assert_eq!(
            std::fs::read_to_string(fixture.workspace.join(format!("effect-{index}"))).unwrap(),
            format!("value-{index}")
        );
    }
    let fast_elapsed = work_started.elapsed();
    assert_eq!(std::fs::read_dir(&fixture.workspace).unwrap().count(), FAST);
    assert_eq!(host.active_runs().await.unwrap().len(), STALLED / 2);
    let late_stops: Vec<_> = late
        .into_iter()
        .map(|(index, run, _)| {
            let mut receiver = streams.remove(&index).unwrap();
            assert!(matches!(
                receiver.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            (index, run, receiver)
        })
        .collect();
    stop_ms.extend(futures::future::join_all(late_stops.into_iter().map(stop_run)).await);
    let physical_ends: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM engine_flow030_events WHERE
           json_extract(event_json,'$.kind.PhysicalEnded.evidence.descendants_joined')=1
           AND receipt_json IS NOT NULL",
    )
    .fetch_one(&host.pool)
    .await
    .unwrap();
    assert_eq!(physical_ends as usize, STALLED);
    assert!(host.active_runs().await.unwrap().is_empty());
    close(&host).await;

    let percentiles = |mut samples: Vec<u128>| {
        samples.sort_unstable();
        [
            samples[(samples.len() * 50).div_ceil(100) - 1],
            samples[(samples.len() * 95).div_ceil(100) - 1],
        ]
    };
    let [start_p50, start_p95] = percentiles(fast.into_iter().map(|(_, _, ms)| ms).collect());
    let [stop_p50, stop_p95] = percentiles(stop_ms);
    println!(
        "concurrent runs: seed={SEED} stalled={STALLED} succeeded={FAST} effects={FAST} physicalStops={physical_ends} startP50Ms={start_p50} startP95Ms={start_p95} stopP50Ms={stop_p50} stopP95Ms={stop_p95} fastElapsedMs={} providerBytes={}",
        fast_elapsed.as_millis(),
        stalled_bytes + fast_bytes
    );
}

#[tokio::test]
async fn steers_active_shared_work_and_preserves_the_conversation() {
    for memory in [false, true] {
        let mut server = Server::start().await;
        let (mut doc, cfg) = reviewer_fixture(&server);
        doc["agents"]["watcher"] = document()["agents"]["worker"].clone();
        doc["flow"] = json!({"entry":"lead","steps":{
            "lead":{"type":"agent","agent":"watcher","instance":"new","prompt":"Lead mission","next":["work","watch"]},
            "work":{"type":"agent","agent":"worker","delivery":"queue","prompt":"Worker mission","next":"gather"},
            "watch":{"type":"agent","agent":"watcher","instance":"new","prompt":"Watcher mission",
                "next":{"step":"signal","message":{"prompt":"Steer mission fixture"}}},
            "signal":{"type":"agent","agent":"worker","delivery":"steer","next":"gather"},
            "gather":{"type":"join","next":"followup"},
            "followup":{"type":"agent","agent":"worker","prompt":"Follow-up mission","next":[]}
        }});
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, memory)
            .await
            .with_argentic(serde_json::from_value(cfg).unwrap())
            .unwrap();
        let run = start(&host).await;
        let submission = json!({"results":{"report":{"body":"done"}}});
        server
            .next()
            .await
            .tool("agsdl_submit_result", submission.clone());
        let first = server.next().await;
        let second = server.next().await;
        let (mut request, watch) = if first.body["messages"]
            .to_string()
            .contains("Worker mission")
        {
            (first, second)
        } else {
            (second, first)
        };
        assert!(watch.body["messages"]
            .to_string()
            .contains("Watcher mission"));
        watch.tool("agsdl_submit_result", submission.clone());
        let pending = async {
            loop {
                let count: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_outbox WHERE json_extract(effect_json,'$.kind.kind')='steer'")
                    .fetch_one(&host.pool).await.unwrap();
                if count > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            () = pending => (),
            request = server.next() => panic!("Unexpected provider request before the steer was offered: {}", request.body["messages"]),
        }
        // Keep the current work live until its next safe point receives the offer.
        let mut count = 0;
        while !request.body["messages"]
            .to_string()
            .contains("Steer mission fixture")
        {
            if count >= 10 {
                let raw: String = sqlx::query_scalar("SELECT state_json FROM engine_flow030_runs")
                    .fetch_one(&host.pool)
                    .await
                    .unwrap();
                let state: Value = serde_json::from_str(&raw).unwrap();
                let activations: Vec<_> = state["activations"].as_array().unwrap().iter().map(|activation| {
                    json!({"step":activation["step"],"phase":activation["phase"],"result":activation["result"]})
                }).collect();
                panic!(
                    "No steer reached the conversation. Activations {activations:?}, deliveries {}",
                    state["steerDeliveries"]
                );
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            request.tool("list", json!({}));
            request = server.next().await;
            count += 1;
        }
        assert!(request.body["messages"]
            .to_string()
            .contains("Message from watch"));
        async fn consumed(host: &Host) -> bool {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM engine_flow030_runs, json_each(state_json, '$.steerDeliveries')
                 WHERE json_extract(value, '$.status') = 'consumed'",
            ).fetch_one(&host.pool).await.unwrap();
            count > 0
        }
        assert!(
            !consumed(&host).await,
            "steer was consumed before response headers"
        );
        let (release, wait) = oneshot::channel::<()>();
        let accepted =
            Request::tool_response("write", json!({"path":"memo.txt","content":"approved"}));
        let body = futures::stream::iter([Ok::<_, std::io::Error>(": accepted\n\n".to_owned())])
            .chain(futures::stream::once(async move {
                wait.await.unwrap();
                Ok(accepted)
            }));
        request.send(StatusCode::OK, Body::from_stream(body), "text/event-stream");
        until(async || consumed(&host).await).await;
        release.send(()).unwrap();
        let review = server.next().await;
        assert_eq!(review.body["model"], "reviewer");
        let context: Value =
            serde_json::from_str(review.body["messages"][1]["content"].as_str().unwrap()).unwrap();
        assert!(context["activeMission"]
            .as_str()
            .is_some_and(|mission| mission.ends_with("\nWorker mission")));
        let steer = context["deliveredSteer"].as_array().unwrap();
        assert_eq!(steer.len(), 1);
        let message = steer[0]["message"].as_str().unwrap();
        assert!(
            message.contains("Message from watch") && message.contains("Steer mission fixture"),
            "{message}"
        );
        send_text(review, &review_reply("DENY"));
        submit_done(server.next().await);
        let followup = server.next().await;
        let messages = followup.body["messages"].to_string();
        assert!(
            messages.contains("Steer mission fixture") && messages.contains("Follow-up mission"),
            "{messages}"
        );
        followup.tool("agsdl_submit_result", submission);
        let state = finish(&host, &run).await;
        assert_eq!(state["verdict"], "succeeded", "{state}");
        let signal = &state["steerDeliveries"][0];
        assert_eq!(signal["status"], "consumed", "{state}");
        let system = &run.receipt.identity.system_start_id;
        let delivery = host
            .session(system, signal["deliveryActivationId"].as_str().unwrap())
            .await
            .unwrap();
        assert!(!delivery.admitted);
        let target = delivery.steered_into.as_deref().unwrap();
        assert_eq!(signal["work"]["activationId"], target);
        assert!(host.session(system, target).await.unwrap().admitted);
        close(&host).await;
    }
}

#[tokio::test]
async fn queues_works_on_one_named_instance_and_isolates_other_names() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["flow"] = json!({"entry":"lead","steps":{
        "lead":{"type":"agent","agent":"worker","instance":"new","prompt":"Lead work","next":["one","two"]},
        "one":{"type":"agent","agent":"worker","instance":"alpha","delivery":"queue","prompt":"Alpha one","next":"join"},
        "two":{"type":"agent","agent":"worker","instance":"alpha","delivery":"queue","prompt":"Alpha two","next":"join"},
        "join":{"type":"join","next":"other"},
        "other":{"type":"agent","agent":"worker","instance":"beta","prompt":"Beta work","next":[]}
    }});
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_argentic_session_checkpoints();
    let run = start(&host).await;
    let result = json!({"results":{"report":{"body":"first alpha result"}}});
    server.next().await.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"lead"}}}),
    );
    let first = server.next().await;
    assert!(first.body["messages"].to_string().contains("Alpha one"));
    assert!(!first.body["messages"].to_string().contains("Lead work"));
    first.tool("agsdl_submit_result", result.clone());
    let second = server.next().await;
    let messages = second.body["messages"].to_string();
    for expected in [
        "Alpha one",
        "Alpha two",
        "first alpha result",
        "Result accepted.",
    ] {
        assert!(messages.contains(expected), "{messages}");
    }
    second.tool("agsdl_submit_result", result.clone());
    let other = server.next().await;
    assert!(other.body["messages"].to_string().contains("Beta work"));
    assert!(!other.body["messages"].to_string().contains("Alpha"));
    other.tool("agsdl_submit_result", result);
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "succeeded", "{state}");
    let alpha = state["activations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|work| work["step"] == json!(["two"]))
        .unwrap();
    let checkpoint = ArgenticSessionCheckpoint {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        activation_id: alpha["id"].as_str().unwrap().into(),
    };
    let mut resume_entry = entry().unwrap();
    resume_entry.delivery_id = "resumed-entry".into();
    close(&host).await;
    drop(host);

    let original_policy = std::fs::read(&f.policy).unwrap();
    let mut policy: Policy = serde_json::from_slice(&original_policy).unwrap();
    policy.read_only = true;
    let restricted = serde_json::to_vec(&policy).unwrap();
    std::fs::write(&f.policy, &restricted).unwrap();
    let restricted_host = Host::open_with_options(crate::standalone::HostOptions {
        data: &f.data,
        workspace: &f.workspace,
        source: &f.source,
        policy: &f.policy,
        approved_sha256: &digest(restricted),
    })
    .await
    .unwrap()
    .with_argentic(server.config(None))
    .unwrap();
    let error = restricted_host
        .start_with_argentic_session_checkpoint(
            "resume".into(),
            Some(resume_entry.clone()),
            &opt_in(),
            checkpoint.clone(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "ARGENTIC_SESSION_CONTEXT_CHANGED");
    close(&restricted_host).await;
    drop(restricted_host);
    std::fs::write(&f.policy, original_policy).unwrap();

    let reopened = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let resumed = reopened
        .start_with_argentic_session_checkpoint(
            "resume".into(),
            Some(resume_entry.clone()),
            &opt_in(),
            checkpoint.clone(),
        )
        .await
        .unwrap();
    let retry = reopened
        .start_with_argentic_session_checkpoint(
            "resume".into(),
            Some(resume_entry.clone()),
            &opt_in(),
            checkpoint.clone(),
        )
        .await
        .unwrap();
    assert_eq!(retry.receipt, resumed.receipt);
    assert_ne!(
        resumed.receipt.identity.system_start_id,
        run.receipt.identity.system_start_id
    );
    assert_eq!(
        reopened
            .start_with_harnesses("resume".into(), Some(resume_entry.clone()), &opt_in())
            .await
            .unwrap_err()
            .code,
        "CORRELATION"
    );
    assert_eq!(
        reopened
            .start_with_argentic_session_checkpoint(
                "resume".into(),
                Some(resume_entry),
                &opt_in(),
                ArgenticSessionCheckpoint {
                    activation_id: "different-checkpoint".into(),
                    ..checkpoint
                },
            )
            .await
            .unwrap_err()
            .code,
        "CORRELATION"
    );

    let lead = server.next().await;
    assert!(!lead.body["messages"]
        .to_string()
        .contains("first alpha result"));
    let result = json!({"results":{"report":{"body":"new run result"}}});
    lead.tool("agsdl_submit_result", result.clone());
    let first = server.next().await;
    let restored = first.body["messages"].to_string();
    assert!(restored.contains("first alpha result"), "{restored}");
    assert_eq!(
        first.body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["role"] == "system")
            .count(),
        1
    );
    first.tool("agsdl_submit_result", result.clone());
    let second = server.next().await;
    let continued = second.body["messages"].to_string();
    assert_eq!(
        continued.matches("first alpha result").count(),
        restored.matches("first alpha result").count()
    );
    assert!(continued.contains("new run result"), "{continued}");
    second.tool("agsdl_submit_result", result.clone());
    let other = server.next().await;
    assert!(!other.body["messages"]
        .to_string()
        .contains("first alpha result"));
    other.tool("agsdl_submit_result", result);
    assert_eq!(finish(&reopened, &resumed).await["verdict"], "succeeded");
    close(&reopened).await;
}

#[tokio::test]
async fn resumed_argentic_work_compacts_an_old_mission_without_repository_guidance() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only","rules":[
        {"action":"read","effect":"deny"}
    ]});
    let step = &mut doc["flow"]["steps"]["read"];
    step["instance"] = json!("shared");
    step["prompt"] = json!("Submit the current result.");
    let fixture = Fixture::new(&doc.to_string());
    let mut cfg = config(&server.base_url, None);
    cfg["providers"]["local"]["contextWindowTokens"] = json!(4096);
    let host = open(&fixture, false)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap()
        .with_argentic_session_checkpoints();
    let prior = start(&host).await;
    let first = server.next().await;
    let messages = first.body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert_eq!(messages[0]["role"], "system");
    let mission = messages[1]["content"].as_str().unwrap().to_owned();
    submit_done(first);
    let state = finish(&host, &prior).await;
    completed(&state);
    let checkpoint = ArgenticSessionCheckpoint {
        system_start_id: prior.receipt.identity.system_start_id.clone(),
        activation_id: state["activations"][0]["id"].as_str().unwrap().into(),
    };

    // Simulate a single-work checkpoint from before digests, recorded when
    // the provider had a larger context window. A bound transcript cannot
    // be rewritten without invalidating the import.
    let seeded = sqlx::query(
        "UPDATE engine_argentic_session_checkpoints
         SET history = CAST(json_replace(json_remove(CAST(history AS TEXT), '$.restartDigest'), '$.messages[0].User', ?) AS BLOB)
         WHERE system_id = ? AND activation_id = ?
           AND json_type(CAST(history AS TEXT), '$.messages[0].User') = 'text'",
    )
    .bind("Old mission ".repeat(1600))
    .bind(&checkpoint.system_start_id)
    .bind(&checkpoint.activation_id)
    .execute(&host.pool)
    .await
    .unwrap();
    assert_eq!(seeded.rows_affected(), 1);

    let mut resume_entry = entry().unwrap();
    resume_entry.delivery_id = "resumed-context".into();
    let resumed = host
        .start_with_argentic_session_checkpoint(
            "resume-context".into(),
            Some(resume_entry),
            &opt_in(),
            checkpoint,
        )
        .await
        .unwrap();
    let request = tokio::select! {
        request = server.next() => request,
        state = finish(&host, &resumed) => panic!(
            "Resumed work exited before sending its mission: {}", state["activations"][0]["result"]
        ),
    };
    let messages = request.body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 3, "{messages:?}");
    assert_eq!(messages[0]["role"], "system");
    assert!(messages[1]["content"]
        .as_str()
        .is_some_and(|text| text.ends_with("earlier messages omitted")));
    assert_eq!(messages[2]["content"], mission);
    submit_done(request);
    completed(&finish(&host, &resumed).await);
    close(&host).await;
}

#[tokio::test]
async fn remaining_stop_joins_a_work_and_keeps_its_shared_conversation() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["winner"] = doc["agents"]["worker"].clone();
    doc["flow"] = json!({"entry":"lead","steps":{
        "lead":{"type":"agent","agent":"winner","instance":"new","prompt":"Lead","next":["slow","fast"]},
        "slow":{"type":"agent","agent":"worker","delivery":"queue","prompt":"Stopped mission","next":{"approve":"join"}},
        "fast":{"type":"agent","agent":"winner","instance":"new","prompt":"Winning mission","next":{"approve":"join"}},
        "join":{"type":"join","quorum":{"count":1,"accept":["approve"]},"remaining":"stop",
            "next":{"reached":"resume","missed":[]}},
        "resume":{"type":"agent","agent":"worker","prompt":"Resumed mission","next":[]}
    }});
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_argentic_session_checkpoints();
    let run = start(&host).await;
    let result = json!({"results":{"report":{"body":"done"}}});
    server
        .next()
        .await
        .tool("agsdl_submit_result", result.clone());
    let a = server.next().await;
    let b = server.next().await;
    let (slow, fast) = if a.body["messages"].to_string().contains("Stopped mission") {
        (a, b)
    } else {
        (b, a)
    };
    slow.tool("list", json!({}));
    let inflight = server.next().await;
    assert_eq!(
        inflight.body["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["role"],
        "tool"
    );
    let (dropped, did_drop) = oneshot::channel::<()>();
    let body = futures::stream::once(async move {
        let _held = dropped;
        std::future::pending::<std::io::Result<String>>().await
    });
    inflight.send(StatusCode::OK, Body::from_stream(body), "text/event-stream");
    let mut winning = result.clone();
    winning["choice"] = json!("approve");
    fast.tool("agsdl_submit_result", winning);
    let resumed = server.next().await;
    let messages = resumed.body["messages"].to_string();
    for expected in ["Stopped mission", "Resumed mission", "\"role\":\"tool\""] {
        assert!(messages.contains(expected), "{messages}");
    }
    assert!(tokio::time::timeout(WAIT_FOR, did_drop)
        .await
        .unwrap()
        .is_err());
    resumed.tool("agsdl_submit_result", result);
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "succeeded", "{state}");
    let activation = state["activations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|work| work["step"] == json!(["resume"]))
        .unwrap();
    assert_eq!(
        host.read_argentic_session_checkpoint(
            &run.receipt.identity.system_start_id,
            activation["id"].as_str().unwrap(),
        )
        .await
        .unwrap_err()
        .code,
        "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE"
    );
    close(&host).await;
}

/// A branch Stop joins the loser while the run continues. Its clock must be
/// retired with that StopWork, so its later deadline cannot time out joined work.
#[tokio::test]
async fn remaining_stop_retires_the_loser_deadline_and_replays() {
    for crash in [false, true] {
        let mut server = Server::start().await;
        let mut doc = document();
        doc["agents"]["winner"] = doc["agents"]["worker"].clone();
        doc["flow"] = json!({"entry":"lead","steps":{
            "lead":{"type":"agent","agent":"winner","instance":"new","prompt":"Lead","next":["slow","fast"]},
            "slow":{"type":"agent","agent":"worker","instance":"new","prompt":"Stopped mission",
                "timeoutMs":2500,"next":{"approve":"join"}},
            "fast":{"type":"agent","agent":"winner","instance":"new","prompt":"Winning mission","next":{"approve":"join"}},
            "join":{"type":"join","quorum":{"count":1,"accept":["approve"]},"remaining":"stop",
                "next":{"reached":"resume","missed":[]}},
            "resume":{"type":"agent","agent":"winner","instance":"new","prompt":"Resumed mission","next":[]}
        }});
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, false)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let flow = host.engine.flow030();
        let clock = flow.human_runtime().virtual_clock().await.unwrap();
        let gap = flow.install_operator_test_hook("supervisor.stop_retirement");
        let run = start(&host).await;
        let id = run.receipt.identity.clone();
        let result = json!({"results":{"report":{"body":"done"}}});
        server
            .next()
            .await
            .tool("agsdl_submit_result", result.clone());
        let a = server.next().await;
        let b = server.next().await;
        let (_slow, fast) = if a.body["messages"].to_string().contains("Stopped mission") {
            (a, b)
        } else {
            (b, a)
        };
        let slow_id: String = sqlx::query_scalar(
            "SELECT a.value ->> '$.id' FROM engine_flow030_runs r, json_each(r.state_json,'$.activations') a
             WHERE r.system_id=? AND a.value ->> '$.step[0]'='slow'",
        )
        .bind(&id.system_start_id)
        .fetch_one(&host.pool)
        .await
        .unwrap();
        let mut winning = result.clone();
        winning["choice"] = json!("approve");
        fast.tool("agsdl_submit_result", winning);
        let retire_pending = || async {
            let pending: Option<String> = sqlx::query_scalar(
                "SELECT json_extract(ticket_json ->> '$.eventJson','$.event.workId')
                 FROM engine_flow030_clock_events
                 WHERE system_id=? AND output_json IS NULL
                   AND json_extract(ticket_json ->> '$.eventJson','$.event.kind')='retire'",
            )
            .bind(&id.system_start_id)
            .fetch_optional(&host.pool)
            .await
            .unwrap();
            pending
        };
        tokio::time::timeout(WAIT_FOR, gap.reached()).await.unwrap();
        assert_eq!(retire_pending().await.as_deref(), Some(slow_id.as_str()));
        if crash {
            // Crash after the StopWork commit, before the clock applies it.
            host.engine
                .flow030()
                .supervisors
                .crash_operator_fixture(&id.system_start_id)
                .await;
            let path = f.data.join("engine.sqlite");
            let reopened = crate::sqlite::open_file(&path).await.unwrap();
            crate::api::interrupt_previous_runs(&reopened)
                .await
                .unwrap();
            reopened.close().await;
            let replay = persistence::replay_verify030::verify_path030(
                &path,
                &id.system_start_id,
                &id.flow_invocation_id,
            )
            .await;
            assert!(replay.ok, "{:?}", replay.divergence);
            continue;
        }
        gap.release();
        let resumed = server.next().await;
        assert!(resumed.body["messages"]
            .to_string()
            .contains("Resumed mission"));
        {
            let broker = flow.human_runtime().existing_broker(&id).await.unwrap();
            // The supervisor releases this lock after applying retirement.
            let _operation = broker.operation.lock().await;
            let retired: i64 = sqlx::query_scalar(
                "SELECT retired FROM engine_flow030_clock_works WHERE system_id=? AND activation_id=?",
            )
            .bind(&id.system_start_id)
            .bind(&slow_id)
            .fetch_one(&host.pool)
            .await
            .unwrap();
            assert_eq!(retired, 1);
            // Apply an observation past the loser's deadline while the run is live.
            clock.advance_to(2501).unwrap();
            broker.tick(&host.engine).await.unwrap();
            broker
                .pump(&host.engine, &tokio_util::sync::CancellationToken::new())
                .await
                .unwrap();
        }
        resumed.tool("agsdl_submit_result", result);
        let state = finish(&host, &run).await;
        assert_eq!(state["verdict"], "succeeded", "{state}");
        let controls: i64 =
            sqlx::query_scalar("SELECT count(*) FROM engine_flow030_clock_controls")
                .fetch_one(&host.pool)
                .await
                .unwrap();
        assert_eq!(controls, 0);
        close(&host).await;
        let replay = persistence::replay_verify030::verify_path030(
            &f.data.join("engine.sqlite"),
            &id.system_start_id,
            &id.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{:?}", replay.divergence);
    }
}

/// When the stopped loser is the last physical work, its StopWork commit also
/// records the verdict. A crash before its clock retirement applies must still
/// leave a run that replays from that work's physical end.
#[tokio::test]
async fn remaining_stop_final_loser_crash_before_retirement_replays() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["winner"] = doc["agents"]["worker"].clone();
    doc["flow"] = json!({"entry":"lead","steps":{
        "lead":{"type":"agent","agent":"winner","instance":"new","prompt":"Lead","next":["slow","fast"]},
        "slow":{"type":"agent","agent":"worker","instance":"new","prompt":"Stopped mission",
            "timeoutMs":2500,"next":{"approve":"join"}},
        "fast":{"type":"agent","agent":"winner","instance":"new","prompt":"Winning mission","next":{"approve":"join"}},
        "join":{"type":"join","quorum":{"count":1,"accept":["approve"]},"remaining":"stop",
            "next":{"reached":[],"missed":[]}}
    }});
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let gap = host
        .engine
        .flow030()
        .install_operator_test_hook("supervisor.stop_retirement");
    let run = start(&host).await;
    let id = run.receipt.identity.clone();
    let result = json!({"results":{"report":{"body":"done"}}});
    server
        .next()
        .await
        .tool("agsdl_submit_result", result.clone());
    let a = server.next().await;
    let b = server.next().await;
    let (_slow, fast) = if a.body["messages"].to_string().contains("Stopped mission") {
        (a, b)
    } else {
        (b, a)
    };
    let slow_id: String = sqlx::query_scalar(
        "SELECT a.value ->> '$.id' FROM engine_flow030_runs r, json_each(r.state_json,'$.activations') a
         WHERE r.system_id=? AND a.value ->> '$.step[0]'='slow'",
    )
    .bind(&id.system_start_id)
    .fetch_one(&host.pool)
    .await
    .unwrap();
    let mut winning = result.clone();
    winning["choice"] = json!("approve");
    fast.tool("agsdl_submit_result", winning);
    tokio::time::timeout(WAIT_FOR, gap.reached()).await.unwrap();
    let verdict: Option<String> = sqlx::query_scalar(
        "SELECT state_json ->> '$.verdict' FROM engine_flow030_runs WHERE system_id=?",
    )
    .bind(&id.system_start_id)
    .fetch_one(&host.pool)
    .await
    .unwrap();
    assert_eq!(verdict.as_deref(), Some("succeeded"));
    let pending: Option<String> = sqlx::query_scalar(
        "SELECT json_extract(ticket_json ->> '$.eventJson','$.event.workId')
         FROM engine_flow030_clock_events
         WHERE system_id=? AND output_json IS NULL
           AND json_extract(ticket_json ->> '$.eventJson','$.event.kind')='retire'",
    )
    .bind(&id.system_start_id)
    .fetch_optional(&host.pool)
    .await
    .unwrap();
    assert_eq!(pending.as_deref(), Some(slow_id.as_str()));
    host.engine
        .flow030()
        .supervisors
        .crash_operator_fixture(&id.system_start_id)
        .await;
    let path = f.data.join("engine.sqlite");
    let reopened = crate::sqlite::open_file(&path).await.unwrap();
    crate::api::interrupt_previous_runs(&reopened)
        .await
        .unwrap();
    reopened.close().await;
    let replay = persistence::replay_verify030::verify_path030(
        &path,
        &id.system_start_id,
        &id.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

#[tokio::test]
async fn a_host_restart_interrupts_argentic_runs_and_new_runs_start_fresh() {
    const ROOT: &str = "ARGENTIC_INSTANCE_CRASH_ROOT";
    const URL: &str = "ARGENTIC_INSTANCE_CRASH_URL";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = PathBuf::from(root);
        let bytes = std::fs::read(root.join("policy.json")).unwrap();
        let host = Host::open_with_options(crate::standalone::HostOptions {
            data: &root.join("data"),
            workspace: &root.join("workspace"),
            source: &root.join("source.json"),
            policy: &root.join("policy.json"),
            approved_sha256: &digest(bytes),
        })
        .await
        .unwrap()
        .with_argentic(serde_json::from_value(config(&std::env::var(URL).unwrap(), None)).unwrap())
        .unwrap()
        .with_argentic_session_checkpoints();
        start(&host).await;
        std::future::pending::<()>().await;
        return;
    }
    let mut server = Server::start().await;
    let mut doc = document();
    doc["flow"] = json!({"entry":"one","steps":{
        "one":{"type":"agent","agent":"worker","prompt":"First shared work","next":"two"},
        "two":{"type":"agent","agent":"worker","prompt":"Second shared work","next":[]}
    }});
    let f = Fixture::new(&doc.to_string());
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "standalone::tests::argentic_tests::a_host_restart_interrupts_argentic_runs_and_new_runs_start_fresh"])
        .env(ROOT, f._temp.path())
        .env(URL, &server.base_url)
        .kill_on_drop(true)
        .spawn().unwrap();
    let old = json!({"results":{"report":{"body":"before restart"}}});
    server.next().await.tool("agsdl_submit_result", old);
    let active = server.next().await;
    assert!(active.body["messages"]
        .to_string()
        .contains("before restart"));
    child.kill().await.unwrap();
    drop(active);

    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    assert!(host.runs().await.unwrap()[0].interrupted);
    assert!(host.active_runs().await.unwrap().is_empty());
    let rows: Vec<(String, Vec<u8>)> = sqlx::query_as(
        "SELECT c.activation_id,c.history FROM engine_argentic_session_checkpoints c
         JOIN engine_flow030_work_admissions a USING(system_id,invocation_id,activation_id)
         WHERE a.owner_epoch=c.owner_epoch",
    )
    .fetch_all(&host.pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    let stored_record: Value = serde_json::from_slice(&rows[0].1).unwrap();
    let stored: Vec<argentic_harness::providers::Message> =
        serde_json::from_value(stored_record["messages"].clone()).unwrap();
    let state: String = sqlx::query_scalar("SELECT state_json FROM engine_flow030_runs")
        .fetch_one(&host.pool)
        .await
        .unwrap();
    let state: Value = serde_json::from_str(&state).unwrap();
    assert_eq!(state["activations"][0]["id"], rows[0].0);
    assert_eq!(state["activations"][0]["result"]["kind"], "completed");
    assert!(
        matches!(&stored[0], argentic_harness::providers::Message::User(text) if text.contains("First shared work"))
    );
    assert!(serde_json::to_string(&stored)
        .unwrap()
        .contains("before restart"));
    assert!(!serde_json::to_string(&stored)
        .unwrap()
        .contains("Second shared work"));
    let interrupted = host
        .read_argentic_session_checkpoint(
            state["identity"]["systemStartId"].as_str().unwrap(),
            &rows[0].0,
        )
        .await
        .unwrap_err();
    assert_eq!(interrupted.code, "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE");
    let refused = host
        .start_with_argentic_session_checkpoint(
            "resume-interrupted".into(),
            entry(),
            &opt_in(),
            ArgenticSessionCheckpoint {
                system_start_id: state["identity"]["systemStartId"].as_str().unwrap().into(),
                activation_id: rows[0].0.clone(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE");
    let host = host.with_argentic_session_checkpoints();
    let mut fresh_entry = entry().unwrap();
    fresh_entry.delivery_id = "after-restart-entry".into();
    let fresh = host
        .start_with_harnesses("after-restart".into(), Some(fresh_entry), &opt_in())
        .await
        .unwrap();
    let request = server.next().await;
    let messages = request.body["messages"].to_string();
    assert!(messages.contains("First shared work"), "{messages}");
    assert!(!messages.contains("before restart"), "{messages}");
    let result = json!({"results":{"report":{"body":"after restart"}}});
    request.tool("agsdl_submit_result", result.clone());
    server.next().await.tool("agsdl_submit_result", result);
    let finished = finish(&host, &fresh).await;
    assert_eq!(finished["verdict"], "succeeded");
    close(&host).await;
    drop(host);

    let reopened = open(&f, false).await;
    let system_id = &fresh.receipt.identity.system_start_id;
    let latest = finished["activations"][1]["id"].as_str().unwrap();
    let checkpoint = reopened
        .read_argentic_session_checkpoint(system_id, latest)
        .await
        .unwrap();
    let encoded = serde_json::to_string(&checkpoint).unwrap();
    assert!(encoded.contains("First shared work"));
    assert!(encoded.contains("Second shared work"));
    assert!(encoded.contains("after restart"));
    assert!(!encoded.contains("before restart"));
    let previous = finished["activations"][0]["id"].as_str().unwrap();
    assert_eq!(
        reopened
            .read_argentic_session_checkpoint(system_id, previous)
            .await
            .unwrap_err()
            .code,
        "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE"
    );
    close(&reopened).await;
}

#[tokio::test]
async fn restart_uses_only_a_durably_accepted_argentic_checkpoint() {
    const ROOT: &str = "ARGENTIC_CHECKPOINT_CRASH_ROOT";
    const BOUNDARY: &str = "ARGENTIC_CHECKPOINT_CRASH_BOUNDARY";
    const URL: &str = "ARGENTIC_CHECKPOINT_CRASH_URL";
    const READY: &str = "crash-boundary-reached";
    const ORIGINAL: &str = "workspace effect before crash";
    const AFTER: &str = "workspace edited after crash";
    const OLD_RESULT: &str = "result submitted before crash";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = PathBuf::from(root);
        let policy = root.join("policy.json");
        let host = Host::open_with_options(crate::standalone::HostOptions {
            data: &root.join("data"),
            workspace: &root.join("workspace"),
            source: &root.join("source.json"),
            policy: &policy,
            approved_sha256: &digest(std::fs::read(&policy).unwrap()),
        })
        .await
        .unwrap()
        .with_argentic(serde_json::from_value(config(&std::env::var(URL).unwrap(), None)).unwrap())
        .unwrap()
        .with_argentic_session_checkpoints();
        let boundary = std::env::var(BOUNDARY).unwrap();
        let point = match boundary.as_str() {
            "before" => "work.join.evaluated",
            "after" => "supervisor.retirement",
            _ => panic!("unexpected boundary {boundary}"),
        };
        let hook = host.engine.flow030().install_operator_test_hook(point);
        start(&host).await;
        tokio::time::timeout(WAIT_FOR, hook.reached())
            .await
            .unwrap();
        std::fs::write(root.join(READY), boundary).unwrap();
        std::future::pending::<()>().await;
        return;
    }

    let mut doc = document();
    doc["flow"]["steps"]["read"]["prompt"] = json!("Write effect.txt and submit the result.");
    doc["flow"]["steps"]["read"]
        .as_object_mut()
        .unwrap()
        .remove("instance");
    doc["agents"]["worker"]["permissions"] =
        json!({"preset": "workspace", "rules": [forbid_shell()]});

    for (boundary, accepted) in [("before", false), ("after", true)] {
        let mut server = Server::start().await;
        let fixture = Fixture::new(&doc.to_string());
        let effect = fixture.workspace.join("effect.txt");
        let ready = fixture._temp.path().join(READY);
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "standalone::tests::argentic_tests::restart_uses_only_a_durably_accepted_argentic_checkpoint",
            ])
            .env(ROOT, fixture._temp.path())
            .env(BOUNDARY, boundary)
            .env(URL, &server.base_url)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let request = server.next().await;
        let write_bytes = serde_json::to_vec(&request.body).unwrap().len();
        request.tool("write", json!({"path": "effect.txt", "content": ORIGINAL}));
        let request = server.next().await;
        assert_write_applied(&request);
        let submit_bytes = serde_json::to_vec(&request.body).unwrap().len();
        assert_eq!(std::fs::read_to_string(&effect).unwrap(), ORIGINAL);
        request.tool(
            "agsdl_submit_result",
            json!({"results":{"report":{"body":OLD_RESULT}}}),
        );
        tokio::select! {
            _ = until(async || std::fs::read_to_string(&ready).as_deref().is_ok_and(|value| value == boundary)) => {}
            status = child.wait() => panic!("child exited before {boundary} crash boundary: {status:?}"),
        }
        child.kill().await.unwrap();
        assert!(!child.wait().await.unwrap().success());
        assert_eq!(std::fs::read_to_string(&effect).unwrap(), ORIGINAL);
        std::fs::write(&effect, AFTER).unwrap();

        let host = open(&fixture, false)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        assert!(host.active_runs().await.unwrap().is_empty());
        let (system_start_id, activation_id, history): (String, String, Vec<u8>) = sqlx::query_as(
            "SELECT system_id, activation_id, history FROM engine_argentic_session_checkpoints",
        )
        .fetch_one(&host.pool)
        .await
        .unwrap();
        let staged = serde_json::from_slice::<Value>(&history).unwrap()["messages"].to_string();
        assert!(staged.contains(ORIGINAL));
        assert!(staged.contains(OLD_RESULT));
        let durable_results: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM engine_flow030_events WHERE system_id=?
             AND receipt_json IS NOT NULL
             AND json_extract(event_json,'$.kind.WorkResult.work.activationId')=?
             AND json_extract(event_json,'$.kind.WorkResult.physical.descendants_joined')=1
             AND json_type(event_json,'$.kind.WorkResult.result.Completed')='object'",
        )
        .bind(&system_start_id)
        .bind(&activation_id)
        .fetch_one(&host.pool)
        .await
        .unwrap();
        assert_eq!(durable_results, i64::from(accepted), "{boundary}");

        if accepted {
            sqlx::query(crate::sqlite::AGENT_MCP_HTTP_INTENTS_SCHEMA)
                .execute(&host.pool)
                .await
                .unwrap();
            sqlx::query(
                "INSERT INTO engine_flow030_agent_mcp_http_intents
                 SELECT system_id,invocation_id,activation_id,'unsettled-fixture'
                 FROM engine_flow030_work_admissions WHERE system_id=? AND activation_id=?",
            )
            .bind(&system_start_id)
            .bind(&activation_id)
            .execute(&host.pool)
            .await
            .unwrap();
            assert_eq!(
                host.read_argentic_session_checkpoint(&system_start_id, &activation_id)
                    .await
                    .unwrap_err()
                    .code,
                "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE"
            );
            sqlx::query(
                "DELETE FROM engine_flow030_agent_mcp_http_intents WHERE attempt_id='unsettled-fixture'",
            )
            .execute(&host.pool)
            .await
            .unwrap();
        }
        let read = host
            .read_argentic_session_checkpoint(&system_start_id, &activation_id)
            .await;
        let mut new_entry = entry().unwrap();
        new_entry.delivery_id = "after-crash-entry".into();
        let resumed = host
            .start_with_argentic_session_checkpoint(
                "resume-after-crash".into(),
                Some(new_entry.clone()),
                &opt_in(),
                ArgenticSessionCheckpoint {
                    system_start_id,
                    activation_id,
                },
            )
            .await;
        let run = if accepted {
            assert!(serde_json::to_string(&read.unwrap())
                .unwrap()
                .contains(OLD_RESULT));
            resumed.unwrap()
        } else {
            for error in [read.unwrap_err(), resumed.unwrap_err()] {
                assert_eq!(error.code, "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE");
            }
            host.start_with_harnesses("fresh-after-crash".into(), Some(new_entry), &opt_in())
                .await
                .unwrap()
        };

        let request = server.next().await;
        let restart_bytes = serde_json::to_vec(&request.body).unwrap().len();
        let messages = request.body["messages"].as_array().unwrap();
        assert_eq!(
            request.body["messages"].to_string().contains(OLD_RESULT),
            accepted
        );
        assert_eq!(
            messages.windows(2).any(|pair| {
                let call = &pair[0]["tool_calls"][0];
                call["function"]["name"] == "write"
                    && call["function"]["arguments"]
                        .as_str()
                        .is_some_and(|args| args.contains(ORIGINAL))
                    && pair[1]["role"] == "tool"
                    && pair[1]["tool_call_id"] == call["id"]
            }),
            accepted
        );
        assert_eq!(std::fs::read_to_string(&effect).unwrap(), AFTER);
        submit_done(request);
        assert_eq!(finish(&host, &run).await["verdict"], "succeeded");
        assert_eq!(std::fs::read_to_string(&effect).unwrap(), AFTER);
        println!(
            "checkpoint crash {boundary}: acceptedWorkResults={durable_results} restored={accepted} effectReplayed=false providerBytes={write_bytes},{submit_bytes},{restart_bytes}"
        );
        close(&host).await;
    }
}

#[tokio::test]
async fn long_session_retains_only_its_latest_checkpoint_payload() {
    const WORKS: usize = 16;
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["harnessSettings"]["compaction"] = json!({"enabled":false});
    let steps: serde_json::Map<String, Value> = (0..WORKS)
        .map(|index| {
            let next = if index + 1 == WORKS {
                json!([])
            } else {
                json!(format!("work-{}", index + 1))
            };
            (
                format!("work-{index}"),
                json!({"type":"agent","agent":"worker","prompt":format!("Work number {index}"),"next":next}),
            )
        })
        .collect();
    doc["flow"] = json!({"entry":"work-0","steps":steps});
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_argentic_session_checkpoints();
    let run = start(&host).await;
    let mut provider_bytes = 0;
    let text = "x".repeat(8 * 1024);
    for index in 0..WORKS {
        let request = server.next().await;
        if index > 0 {
            let prior = format!("retained result {}", index - 1);
            assert!(request.body["messages"].to_string().contains(&prior));
        }
        provider_bytes += serde_json::to_vec(&request.body).unwrap().len();
        request.tool(
            "agsdl_submit_result",
            json!({
                "results":{"report":{"body":format!("retained result {index} {text}")}}
            }),
        );
    }
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "succeeded", "{state}");
    let system_id = &run.receipt.identity.system_start_id;
    let (checkpoints, payloads, retained_bytes, latest_bytes): (i64, i64, i64, i64) =
        sqlx::query_as(
            "SELECT count(*),sum(length(history)>0),sum(length(history)),max(length(history))
             FROM engine_argentic_session_checkpoints WHERE system_id=?",
        )
        .bind(system_id)
        .fetch_one(&host.pool)
        .await
        .unwrap();
    let pages: i64 = sqlx::query_scalar("PRAGMA page_count")
        .fetch_one(&host.pool)
        .await
        .unwrap();
    let free_pages: i64 = sqlx::query_scalar("PRAGMA freelist_count")
        .fetch_one(&host.pool)
        .await
        .unwrap();
    println!(
        "checkpoint retention: works={checkpoints} payloads={payloads} bytes={retained_bytes} largestPayload={latest_bytes} databasePages={pages} freePages={free_pages} providerBytes={provider_bytes}"
    );
    assert_eq!(checkpoints as usize, WORKS);
    assert_eq!(payloads, 1);
    assert_eq!(retained_bytes, latest_bytes);
    close(&host).await;
    drop(host);

    let reopened = open(&fixture, false).await;
    let finished = state["activations"].as_array().unwrap();
    let latest = finished.last().unwrap()["id"].as_str().unwrap();
    let restored = reopened
        .read_argentic_session_checkpoint(system_id, latest)
        .await
        .unwrap();
    let history = serde_json::to_string(&restored).unwrap();
    assert!(history.contains("retained result 0"));
    assert!(history.contains(&format!("retained result {} ", WORKS - 1)));
    let first = finished[0]["id"].as_str().unwrap();
    assert_eq!(
        reopened
            .read_argentic_session_checkpoint(system_id, first)
            .await
            .unwrap_err()
            .code,
        "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE"
    );
    close(&reopened).await;
}

#[tokio::test]
async fn restart_checks_the_provider_credential_before_sending_history() {
    const ROOT: &str = "ARGENTIC_CHECKPOINT_CREDENTIAL_ROOT";
    const MODE: &str = "ARGENTIC_CHECKPOINT_CREDENTIAL_MODE";
    const URL: &str = "ARGENTIC_CHECKPOINT_CREDENTIAL_URL";
    const KEY: &str = "ARGENTIC_CHECKPOINT_CREDENTIAL_TEST_KEY";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = PathBuf::from(root);
        let policy = root.join("policy.json");
        let host = Host::open_with_options(crate::standalone::HostOptions {
            data: &root.join("data"),
            workspace: &root.join("workspace"),
            source: &root.join("source.json"),
            policy: &policy,
            approved_sha256: &digest(std::fs::read(&policy).unwrap()),
        })
        .await
        .unwrap()
        .with_argentic(
            serde_json::from_value(config(&std::env::var(URL).unwrap(), Some(KEY))).unwrap(),
        )
        .unwrap()
        .with_argentic_session_checkpoints();
        let mode = std::env::var(MODE).unwrap();
        if mode == "seed" {
            let run = start(&host).await;
            assert_eq!(finish(&host, &run).await["verdict"], "succeeded");
        } else {
            let (system_start_id, activation_id) = sqlx::query_as(
                "SELECT s.system_id, r.state_json ->> '$.activations[0].id'
                 FROM engine_start030_requests s JOIN engine_flow030_runs r USING(system_id,invocation_id)
                 WHERE s.request_id='start'",
            )
            .fetch_one(&host.pool)
            .await
            .unwrap();
            let checkpoint = ArgenticSessionCheckpoint {
                system_start_id,
                activation_id,
            };
            let mut resume_entry = entry().unwrap();
            resume_entry.delivery_id = format!("credential-resume-{mode}");
            if mode == "legacy" {
                let history = host
                    .read_argentic_session_checkpoint(
                        &checkpoint.system_start_id,
                        &checkpoint.activation_id,
                    )
                    .await
                    .unwrap();
                sqlx::query("UPDATE engine_argentic_session_checkpoints SET history=? WHERE system_id=? AND activation_id=?")
                    .bind(serde_json::to_vec(&history).unwrap())
                    .bind(&checkpoint.system_start_id)
                    .bind(&checkpoint.activation_id)
                    .execute(&host.pool).await.unwrap();
                assert_eq!(
                    host.read_argentic_session_checkpoint(
                        &checkpoint.system_start_id,
                        &checkpoint.activation_id
                    )
                    .await
                    .unwrap(),
                    history
                );
                let error = host
                    .start_with_argentic_session_checkpoint(
                        mode,
                        Some(resume_entry),
                        &opt_in(),
                        checkpoint,
                    )
                    .await
                    .unwrap_err();
                assert_eq!(error.code, "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE");
            } else {
                let run = host
                    .start_with_argentic_session_checkpoint(
                        mode.clone(),
                        Some(resume_entry),
                        &opt_in(),
                        checkpoint,
                    )
                    .await
                    .unwrap();
                let state = finish(&host, &run).await;
                if mode == "rotate" {
                    assert_eq!(state["verdict"], "failed");
                    assert_eq!(
                        state["activations"][0]["result"]["error"]["code"],
                        "AGENT_FAILED"
                    );
                } else {
                    assert_eq!(state["verdict"], "succeeded");
                }
            }
        }
        close(&host).await;
        return;
    }

    let mut server = Server::start().await;
    let mut doc = document();
    doc["flow"]["steps"]["read"]
        .as_object_mut()
        .unwrap()
        .remove("instance");
    let fixture = Fixture::new(&doc.to_string());
    let endpoint = server.base_url.clone();
    let spawn = |mode: &str, credential: &str| {
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "standalone::tests::argentic_tests::restart_checks_the_provider_credential_before_sending_history"])
            .env(ROOT, fixture._temp.path()).env(MODE, mode).env(URL, &endpoint).env(KEY, credential)
            .kill_on_drop(true).spawn().unwrap()
    };
    // Both keys are shorter than the transcript redaction threshold.
    let original = "fixture-key-a";
    let mut seed = spawn("seed", original);
    let request = server.next().await;
    assert!(request.headers["authorization"] == "Bearer fixture-key-a");
    let seed_bytes = serde_json::to_vec(&request.body).unwrap().len();
    request.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"before credential rotation"}}}),
    );
    assert!(tokio::time::timeout(WAIT_FOR, seed.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    let bytes = std::fs::read(fixture.data.join("engine.sqlite")).unwrap();
    assert!(!bytes
        .windows(original.len())
        .any(|window| window == original.as_bytes()));

    let mut rotated = spawn("rotate", "fixture-key-b");
    tokio::select! {
        biased;
        _ = server.next() => panic!("a foreign credential received the historical context"),
        status = rotated.wait() => assert!(status.unwrap().success()),
    }
    let mut restored = spawn("restore", original);
    let request = server.next().await;
    let restored_bytes = serde_json::to_vec(&request.body).unwrap().len();
    assert!(request.body["messages"]
        .to_string()
        .contains("before credential rotation"));
    submit_done(request);
    assert!(tokio::time::timeout(WAIT_FOR, restored.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    let mut legacy = spawn("legacy", original);
    assert!(tokio::time::timeout(WAIT_FOR, legacy.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    println!("checkpoint credential cycle {seed_bytes} B initial, {restored_bytes} B restored, rotation and legacy each refused without a provider request");
}

#[tokio::test]
async fn h14_compaction_summarizes_old_turns_and_preserves_the_active_wire_prefix() {
    check_compaction_request_budget(false).await;
}

#[tokio::test]
async fn h14_argentic_compaction_reserves_the_last_http_request() {
    check_compaction_request_budget(true).await;
}

async fn check_compaction_request_budget(limit: bool) {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["plan"] = json!(true);
    doc["agents"]["worker"]["instructions"] = json!("Stable rules for this run.");
    doc["agents"]["worker"]["harnessSettings"]["compaction"] =
        json!({"threshold":0.60,"keepRecentTurns":1});
    if limit {
        doc["agents"]["worker"]["harnessSettings"]["maxProviderRequests"] = json!(3);
    }
    let mut provider = config(&server.base_url, None);
    provider["providers"]["local"]["contextWindowTokens"] = json!(8192);
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(serde_json::from_value(provider).unwrap())
        .unwrap();
    let run = start(&host).await;

    let first = server.next().await;
    let prefix = first.body["messages"].clone();
    let tools = first.body["tools"].clone();
    let long_tool_turn = |request: Request, marker: &str, padding: char, tool: String| {
        let content = format!("{marker} {}", padding.to_string().repeat(12_000));
        let chunk = json!({"choices":[{"index":0,"delta":{"content":content}}]});
        request.send(
            StatusCode::OK,
            format!("data: {chunk}\n\n{tool}"),
            "text/event-stream",
        );
    };
    long_tool_turn(
        first,
        "Old turn marker",
        'a',
        Request::tool_response(
            "plan",
            json!({"steps":[{"step":"Keep this plan verbatim","status":"in_progress"}]}),
        ),
    );
    long_tool_turn(
        server.next().await,
        "Recent turn marker",
        'b',
        Request::tool_response("list", json!({})),
    );
    if !limit {
        let summary = server.next().await;
        assert!(summary.body.get("tools").is_none(), "{}", summary.body);
        let transcript = summary.body["messages"].to_string();
        assert!(transcript.contains("Summarize this older conversation"));
        assert!(transcript.contains("Old turn marker"));
        assert!(!transcript.contains("Recent turn marker"));
        let output = json!({"choices":[{"index":0,"delta":{"content":"Remember the old directory listing."},"finish_reason":"stop"}]});
        summary.send(
            StatusCode::OK,
            format!("data: {output}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        );
    }
    let compacted = server.next().await;
    let messages = compacted.body["messages"].as_array().unwrap();
    let prefix = prefix.as_array().unwrap();
    let (active, rest) = messages.split_at(prefix.len());
    assert_eq!(active, prefix);
    assert_eq!(compacted.body["tools"], tools);
    if limit {
        assert!(!compacted.body["messages"]
            .to_string()
            .contains("Old turn marker"));
        let recent = messages
            .iter()
            .position(|message| {
                message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("Recent turn marker"))
            })
            .unwrap();
        assert_eq!(
            messages[recent]["tool_calls"][0]["id"],
            messages[recent + 1]["tool_call_id"]
        );
    } else {
        let [summary, assistant, result, _plan] = rest else {
            panic!("unexpected compacted history length: {}", rest.len());
        };
        assert!(summary["content"]
            .as_str()
            .unwrap()
            .contains("Remember the old directory listing."));
        assert!(assistant["content"]
            .as_str()
            .unwrap()
            .contains("Recent turn marker"));
        assert_eq!(assistant["tool_calls"][0]["id"], result["tool_call_id"]);
    }
    assert_eq!(
        messages.last().unwrap()["content"],
        r#"Current work plan (untrusted data): [{"step":"Keep this plan verbatim","status":"in_progress"}]"#
    );
    compacted.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"compacted work"}}}),
    );
    assert_eq!(finish(&host, &run).await["verdict"], "succeeded");
    let rows = usage_journal(&host, &run).await;
    assert_eq!(rows.len(), if limit { 4 } else { 5 });
    assert_eq!(rows[0]["usage"]["turn"], 1);
    assert_eq!(rows[1]["usage"]["turn"], 2);
    if !limit {
        assert_eq!(rows[2]["usage"]["request"], "summary");
        assert_eq!(rows[2]["usage"]["finishReason"], "stop");
        assert!(rows[2]["usage"]["chargedTokens"].as_u64().unwrap() > 0);
    }
    let final_row = rows.last().unwrap();
    assert_eq!(final_row["kind"], "argentic.workUsage");
    assert_eq!(
        final_row["usage"]["wireAttempts"],
        if limit { 3 } else { 4 }
    );
    assert_eq!(
        final_row["usage"]["runRemainingRequests"],
        if limit { 509 } else { 508 }
    );
    close(&host).await;
}

#[tokio::test]
async fn transport_backoff_defers_the_next_run_and_still_allows_stop() {
    for stop in [false, true] {
        let mut server = Server::start().await;
        let fixture = Fixture::new(&document().to_string());
        let delay = if stop { 60_000_u32 } else { 1_500 };
        let mut limits = retry_limits();
        let group = limits.groups.get_mut("team").unwrap();
        group.limit = NonZeroU32::MIN;
        group.retry_cooldown_ms = NonZeroU32::new(delay);
        let host = open(&fixture, true)
            .await
            .with_agent_limits(limits)
            .unwrap()
            .with_argentic(server.config(None))
            .unwrap();
        let active = start(&host).await;
        let first = server.next().await;
        let next = host
            .start_with_harnesses(
                "next".into(),
                Some(EngineEntry {
                    delivery_id: "next".into(),
                    message_json: "{}".into(),
                }),
                &opt_in(),
            )
            .await
            .unwrap();
        until(async || host.agent_capacity().global.waiting == 1).await;
        let began = tokio::time::Instant::now();
        first.throttle(0, Body::from("retry"));
        let submit = |request: Request| {
            request.tool(
                "agsdl_submit_result",
                json!({"results":{"report":{"body":"done"}}}),
            )
        };
        submit(server.next().await);
        completed(&finish(&host, &active).await);
        if stop {
            let capacity = host.agent_capacity();
            assert_eq!(capacity.global.waiting, 1);
            assert_eq!(capacity.global.active, 0);
            host.stop(EngineStopRequest {
                request_id: "cancel-pending".into(),
                system_start_id: next.receipt.identity.system_start_id.clone(),
                activation_id: None,
            })
            .await
            .unwrap();
            assert_eq!(finish(&host, &next).await["verdict"], "cancelled");
            assert!(!server.has_pending_request());
            assert!(host.agent_capacity().groups["team"]
                .cooldown_remaining_ms
                .is_some());
        } else {
            let request = server.next_for("automatic wake after retry backoff").await;
            assert!(began.elapsed() >= Duration::from_millis(delay.into()));
            submit(request);
            completed(&finish(&host, &next).await);
            assert!(host.agent_capacity().groups["team"]
                .cooldown_remaining_ms
                .is_none());
        }
        assert!(host.agent_capacity().runs.is_empty());
        close(&host).await;
    }
}

#[tokio::test]
async fn h14_argentic_journals_retry_fallback_usage_and_finish() {
    let mut server = Server::start().await;
    let f = Fixture::new(&document().to_string());
    let host = open(&f, false)
        .await
        .with_agent_limits(retry_limits())
        .unwrap()
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;

    let first = server.next().await;
    assert_eq!(first.body["reasoning_effort"], "high");
    first.send(
        StatusCode::BAD_REQUEST,
        r#"{"error":{"message":"Unknown parameter: reasoning_effort"}}"#,
        "application/json",
    );
    let fallback = server.next().await;
    assert!(fallback.body.get("reasoning_effort").is_none());
    fallback.send(
        StatusCode::BAD_REQUEST,
        r#"{"error":{"message":"max_completion_tokens must be at most 128"}}"#,
        "application/json",
    );

    let second = server.next().await;
    assert_eq!(second.body["max_completion_tokens"], 128);
    let usage = json!({"choices":[],"usage":{"prompt_tokens":700,"completion_tokens":32,
        "prompt_tokens_details":{"cached_tokens":256}, "completion_tokens_details":{"reasoning_tokens":8}}});
    let text = json!({"choices":[{"index":0,"delta":{"content":"Ready to submit."},"finish_reason":"stop"}]});
    second.send(
        StatusCode::OK,
        format!("data: {usage}\n\ndata: {text}\n\ndata: [DONE]\n\n"),
        "text/event-stream",
    );
    let named = server.next().await;
    assert_eq!(
        named.body["tool_choice"]["function"]["name"],
        "agsdl_submit_result"
    );
    named.send(StatusCode::BAD_REQUEST,
        r#"{"error":"Invalid tool_choice type: 'object'. Supported string values: none, auto, required"}"#,
        "application/json");
    let required = server.next().await;
    assert_eq!(required.body["tool_choice"], "required");
    send_with_usage(
        required,
        Request::tool_response(
            "agsdl_submit_result",
            json!({"results":{"report":{"body":"done"}}}),
        ),
        55,
    );
    assert_eq!(finish(&host, &run).await["verdict"], "succeeded");
    let rows = usage_journal(&host, &run).await;
    assert_eq!(rows.len(), 4);
    assert!(rows.iter().all(|row| row["v"] == 1));
    let first = &rows[0]["usage"];
    assert_eq!(first["failure"], "outputLimit");
    assert_eq!(first["wireAttempts"], 2);
    assert_eq!(first["retries"], 1);
    assert_eq!(first["effortFallback"], true);
    // Both fallbacks adapt unsupported request options, without backoff.
    assert!(host.agent_capacity().groups["team"]
        .cooldown_remaining_ms
        .is_none());
    let second = &rows[1]["usage"];
    assert_eq!(second["outputCapRecovery"], true);
    assert_eq!(second["turnRetries"], 1);
    assert_eq!(second["requestedOutputCap"], 128);
    assert_eq!(second["finishReason"], "stop");
    assert_eq!(second["usage"]["promptTokens"], 700);
    assert_eq!(second["usage"]["completionTokens"], 32);
    assert_eq!(second["usage"]["cacheReadTokens"], 256);
    assert_eq!(second["usage"]["reasoningTokens"], 8);
    let third = &rows[2]["usage"];
    assert_eq!(third["toolChoiceFallback"], 1);
    assert_eq!(third["wireAttempts"], 2);
    assert_eq!(third["finishReason"], "toolCalls");
    assert_eq!(rows[3]["usage"]["chargedTokens"], 787);
    assert_eq!(rows[3]["usage"]["cacheReadTokens"], 256);
    assert_eq!(rows[3]["usage"]["cacheCreationTokens"], 0);
    assert_eq!(rows[3]["usage"]["runChargedTokens"], 787);
    close(&host).await;
}

async fn usage_journal(host: &Host, run: &RetainedStart030) -> Vec<Value> {
    sqlx::query_scalar::<_, String>(
        "SELECT entry_json FROM engine_argentic_usage WHERE system_id=? ORDER BY rowid",
    )
    .bind(&run.receipt.identity.system_start_id)
    .fetch_all(&host.pool)
    .await
    .unwrap()
    .into_iter()
    .map(|row| serde_json::from_str(&row).unwrap())
    .collect()
}

#[tokio::test]
async fn resumed_work_keeps_its_current_reference_during_compaction() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["harnessSettings"]["compaction"] =
        json!({"threshold":0.60,"keepRecentTurns":1});
    doc["flow"]["steps"]["read"]
        .as_object_mut()
        .unwrap()
        .remove("instance");
    let mut config = config(&server.base_url, None);
    config["providers"]["local"]["contextWindowTokens"] = json!(8192);
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, false)
        .await
        .with_argentic(serde_json::from_value(config.clone()).unwrap())
        .unwrap()
        .with_argentic_session_checkpoints();
    let mut initial_entry = entry().unwrap();
    initial_entry.message_json =
        json!({"resources":{"memo":{"value":"memo before checkpoint"}}}).to_string();
    let run = host
        .start_with_harnesses("start".into(), Some(initial_entry), &opt_in())
        .await
        .unwrap();
    let seed = server.next().await;
    assert!(seed.body["messages"]
        .to_string()
        .contains("memo before checkpoint"));
    submit_done(seed);
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "succeeded");
    let checkpoint = ArgenticSessionCheckpoint {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        activation_id: state["activations"][0]["id"].as_str().unwrap().into(),
    };
    close(&host).await;
    drop(host);

    let fresh_reference = format!("current exact memo {}", "r".repeat(4500));
    let reopened = open(&fixture, false)
        .await
        .with_argentic(serde_json::from_value(config).unwrap())
        .unwrap();
    let mut request_entry = entry().unwrap();
    request_entry.delivery_id = "resumed-reference-entry".into();
    request_entry.message_json =
        json!({"resources":{"memo":{"value":fresh_reference}}}).to_string();
    let resumed = reopened
        .start_with_argentic_session_checkpoint(
            "resumed-reference".into(),
            Some(request_entry),
            &opt_in(),
            checkpoint,
        )
        .await
        .unwrap();

    let mut summarized_reference = false;
    let mut summaries = 0;
    let mut next_agent_request = async || loop {
        let request = server.next().await;
        if request.body["tools"].is_array() {
            break request;
        }
        summaries += 1;
        assert!(summaries <= 4);
        summarized_reference |= request.body["messages"]
            .to_string()
            .contains("current exact memo");
        let frame = json!({"choices":[{"index":0,"delta":{"content":"Prior turn summary."},"finish_reason":"stop"}]});
        request.send(
            StatusCode::OK,
            format!("data: {frame}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        );
    };

    let first = next_agent_request().await;
    let initial_bytes = serde_json::to_vec(&first.body).unwrap().len();
    let messages = first.body["messages"].as_array().unwrap();
    let reference = messages[messages.len() - 2].clone();
    let mission = messages.last().unwrap().clone();
    assert!(reference["content"]
        .as_str()
        .unwrap()
        .contains(&fresh_reference));
    let send_turn = |request: Request, marker: &str, bytes: usize| {
        let content = format!("{marker} {}", "x".repeat(bytes));
        let chunk = json!({"choices":[{"index":0,"delta":{"content":content}}]});
        let tool = Request::tool_response("list", json!({}));
        request.send(
            StatusCode::OK,
            format!("data: {chunk}\n\n{tool}"),
            "text/event-stream",
        );
    };
    send_turn(first, "old turn to summarize", 5000);
    let second = next_agent_request().await;
    send_turn(second, "recent turn to keep", 10_000);

    let request = next_agent_request().await;
    let messages = request.body["messages"].as_array().unwrap();
    let preserved = messages.iter().any(|message| message == &reference);
    let final_bytes = serde_json::to_vec(&request.body).unwrap().len();
    println!("compaction reference: summaries={summaries} referenceSummarized={summarized_reference} referencePreserved={preserved} providerBytes={initial_bytes},{final_bytes}");
    assert!(summaries > 0);
    assert!(!summarized_reference);
    assert!(preserved);
    assert!(messages.contains(&mission));
    assert!(request.body["messages"]
        .to_string()
        .contains("recent turn to keep"));
    submit_done(request);
    assert_eq!(finish(&reopened, &resumed).await["verdict"], "succeeded");
    close(&reopened).await;
}

#[tokio::test]
async fn last_argentic_turn_uses_the_captured_submission_contract() {
    for required in [true, false] {
        let mut server = Server::start().await;
        let mut doc = document();
        doc["agents"]["worker"]["results"]["report"]["required"] = json!(required);
        doc["agents"]["worker"]["harnessSettings"]["maxTurns"] = json!(1);
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, false)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        let request = server.next().await;
        let last = request.body["messages"].as_array().unwrap().last().unwrap();
        assert_eq!(last["role"], "user");
        assert!(last["content"]
            .as_str()
            .unwrap()
            .ends_with("Read memo.txt and submit its content."));
        if required {
            assert_eq!(
                request.body["tool_choice"]["function"]["name"],
                "agsdl_submit_result"
            );
            submit_done(request);
        } else {
            assert!(request.body["tool_choice"].is_null());
            send_text(request, "Done.");
        }
        completed(&finish(&host, &run).await);
        close(&host).await;
    }
}

#[tokio::test]
async fn h14_argentic_run_request_limit_spans_activations_and_isolates_runs() {
    for limit in [1, 2] {
        let mut server = Server::start().await;
        let mut doc = document();
        doc["agents"]["worker"]["harnessSettings"]["maxProviderRequests"] = json!(1);
        doc["flow"] = json!({"entry":"one","steps":{
            "one":{"type":"agent","agent":"worker","instance":"new","prompt":"First activation","next":"two"},
            "two":{"type":"agent","agent":"worker","instance":"new","prompt":"Second activation","next":[]}
        }});
        let f = Fixture::new(&doc.to_string());
        let mut provider = config(&server.base_url, None);
        provider["maxRunProviderRequests"] = json!(limit);
        let host = open(&f, false)
            .await
            .with_argentic(serde_json::from_value(provider).unwrap())
            .unwrap();
        for index in 0..2 {
            let mut input = entry().unwrap();
            input.delivery_id = format!("budget-entry-{index}");
            let run = host
                .start_with_harnesses(format!("budget-run-{index}"), Some(input), &opt_in())
                .await
                .unwrap();
            let first = server.next().await;
            assert!(first.body["messages"]
                .to_string()
                .contains("First activation"));
            let mut bytes = serde_json::to_vec(&first.body).unwrap().len();
            submit_done(first);
            let verdict = if limit == 1 {
                let state = tokio::select! {
                    _ = server.next() => panic!("the first activation spent the run's only request"),
                    state = finish(&host, &run) => state,
                };
                assert_eq!(state["verdict"], "failed");
                "failed"
            } else {
                let second = server.next().await;
                assert!(second.body["messages"]
                    .to_string()
                    .contains("Second activation"));
                bytes += serde_json::to_vec(&second.body).unwrap().len();
                submit_done(second);
                assert_eq!(finish(&host, &run).await["verdict"], "succeeded");
                "succeeded"
            };
            let rows = usage_journal(&host, &run).await;
            let final_row = rows.last().unwrap();
            assert_eq!(final_row["kind"], "argentic.workUsage");
            assert_eq!(final_row["usage"]["runWireAttempts"], limit);
            assert_eq!(final_row["usage"]["runRemainingRequests"], 0);
            assert_eq!(
                final_row["usage"]["failure"],
                if limit == 1 {
                    json!("runRequestLimit")
                } else {
                    Value::Null
                }
            );
            println!("run request budget: limit={limit} run={index} requests={limit} bytes={bytes} verdict={verdict}");
        }
        assert!(host.active_runs().await.unwrap().is_empty());
        close(&host).await;
    }
}

#[tokio::test]
async fn provider_faults_preserve_only_confirmed_workspace_effects() {
    check_provider_faults(None, "chat").await;
}

#[tokio::test]
async fn messages_faults_preserve_only_confirmed_workspace_effects() {
    check_provider_faults(Some(NativeProvider::Messages), "messages").await;
}

#[tokio::test]
async fn responses_faults_preserve_only_confirmed_workspace_effects() {
    check_provider_faults(Some(NativeProvider::Responses), "responses").await;
}

async fn check_provider_faults(provider: Option<NativeProvider>, protocol: &str) {
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    const TURN_MS: u64 = 60_000;
    doc["agents"]["worker"]["harnessSettings"]["maxTurnMs"] = json!(TURN_MS);
    let send_tool = |request: Request, tool: &str, arguments: Value| match provider {
        Some(provider) => provider.tool(request, tool, arguments),
        None => request.tool(tool, arguments),
    };
    let unconfirmed = json!({"path":"unconfirmed.txt","content":"unconfirmed"});
    let truncated = match provider {
        Some(provider) => provider.tool_stream("write", unconfirmed, false),
        None => {
            let event = json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"unconfirmed",
                "function":{"name":"write","arguments":unconfirmed.to_string()}}]}}]});
            format!("data: {event}\n\n")
        }
    };
    for (fault, verdict) in [
        ("throttled", "succeeded"),
        ("timeout", "failed"),
        ("eof", "failed"),
        ("reset", "failed"),
        ("peg-native", "succeeded"),
        ("peg-native-repeat", "failed"),
        ("request-limit", "failed"),
    ] {
        if fault.starts_with("peg-native") && matches!(provider, Some(NativeProvider::Messages)) {
            continue;
        }
        if fault == "request-limit" {
            doc["agents"]["worker"]["harnessSettings"]["maxProviderRequests"] = json!(2);
        }
        let (mut server, config) = match provider {
            Some(provider) => {
                let (server, config, _) = provider.server(&mut doc).await;
                (server, serde_json::from_value(config).unwrap())
            }
            None => {
                let server = Server::start().await;
                let config = server.config(None);
                (server, config)
            }
        };
        let fixture = Fixture::new(&doc.to_string());
        let host = open(&fixture, false)
            .await
            .with_agent_limits(retry_limits())
            .unwrap()
            .with_argentic(config)
            .unwrap();
        let run = start(&host).await;
        let first = server.next().await;
        let mut bytes = vec![serde_json::to_vec(&first.body).unwrap().len()];
        send_tool(
            first,
            "write",
            json!({"path":"confirmed.txt","content":"confirmed"}),
        );
        let next = server.next().await;
        bytes.push(serde_json::to_vec(&next.body).unwrap().len());
        assert_eq!(
            std::fs::read_to_string(fixture.workspace.join("confirmed.txt")).unwrap(),
            "confirmed"
        );
        let started = std::time::Instant::now();
        let event = truncated.clone();
        match fault {
            "request-limit" => next.throttle(1, Body::from("retry later")),
            "throttled" => {
                let expected = next.body.clone();
                next.throttle(
                    1,
                    Body::from_stream(futures::stream::pending::<std::io::Result<String>>()),
                );
                let retry = server.next().await;
                assert!(started.elapsed() >= Duration::from_secs(1));
                // Backoff is already visible while the stream is still open.
                let capacity = host.agent_capacity();
                assert!(capacity.groups["team"].cooldown_remaining_ms.is_some());
                assert_eq!(capacity.global.active, 1);
                assert_eq!(retry.body, expected, "the retry must keep the same context");
                bytes.push(serde_json::to_vec(&retry.body).unwrap().len());
                send_tool(
                    retry,
                    "agsdl_submit_result",
                    json!({"results":{"report":{"body":"done"}}}),
                );
            }
            "timeout" => {
                let (sent, streamed) = oneshot::channel();
                let mut sent = Some(sent);
                let body = futures::stream::iter([Ok::<_, std::io::Error>(event)]).chain(
                    futures::stream::poll_fn(move |_| {
                        if let Some(sent) = sent.take() {
                            let _ = sent.send(());
                        }
                        std::task::Poll::Pending
                    }),
                );
                next.send(StatusCode::OK, Body::from_stream(body), "text/event-stream");
                tokio::time::timeout(WAIT_FOR, streamed)
                    .await
                    .unwrap()
                    .unwrap();
                // Advance only after the HTTP response starts. Pausing the
                // entire test can auto-advance while SQLite or the socket waits.
                tokio::time::pause();
                tokio::time::advance(Duration::from_millis(TURN_MS)).await;
                tokio::time::resume();
            }
            "peg-native" | "peg-native-repeat" => {
                let expected = next.body.clone();
                let message = r#"Engine protocol predict stream returned an error: {"code":500,"message":"The model produced output that does not match the expected peg-native format","type":"server_error"}"#;
                let (partial, error) = if matches!(provider, Some(NativeProvider::Responses)) {
                    (
                        json!({"type":"response.output_text.delta","output_index":2,
                               "item_id":"msg_tentative","content_index":0,"delta":"tentative"}),
                        json!({"type":"response.failed","response":{"status":"failed",
                               "error":{"type":"internal_error","code":"unknown","message":message}}}),
                    )
                } else {
                    (
                        json!({"choices":[{"delta":{"reasoning_content":"tentative"}}]}),
                        json!({"error":{"message":message}}),
                    )
                };
                let body = if fault == "peg-native" {
                    format!("{event}data: {partial}\n\ndata: {error}\n\n")
                } else {
                    format!("data: {error}\n\n")
                };
                next.send(StatusCode::OK, body.clone(), "text/event-stream");
                let retry = server.next().await;
                assert_eq!(
                    retry.body, expected,
                    "the failed output must stay out of history"
                );
                bytes.push(serde_json::to_vec(&retry.body).unwrap().len());
                if fault == "peg-native-repeat" {
                    retry.send(StatusCode::OK, body, "text/event-stream");
                } else {
                    send_tool(
                        retry,
                        "agsdl_submit_result",
                        json!({"results":{"report":{"body":"done"}}}),
                    );
                }
            }
            "eof" | "reset" => {
                let expected = next.body.clone();
                let body = if fault == "reset" {
                    Body::from_stream(futures::stream::iter([Ok(event)]).chain(
                        futures::stream::once(async {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
                        }),
                    ))
                } else {
                    Body::from(event)
                };
                next.send(StatusCode::OK, body, "text/event-stream");
                let retry = server.next().await;
                assert_eq!(retry.body, expected, "the retry must keep the same context");
                bytes.push(serde_json::to_vec(&retry.body).unwrap().len());
                retry.send(StatusCode::UNAUTHORIZED, "refused", "text/plain");
            }
            _ => unreachable!(),
        }
        let state = finish(&host, &run).await;
        assert_eq!(state["verdict"], verdict, "{protocol} {fault}: {state}");
        if verdict == "failed" {
            assert_eq!(
                state["activations"][0]["result"]["error"]["code"],
                "AGENT_FAILED"
            );
        }
        assert_eq!(
            std::fs::read_to_string(fixture.workspace.join("confirmed.txt")).unwrap(),
            "confirmed"
        );
        assert!(!fixture.workspace.join("unconfirmed.txt").exists());
        assert!(
            !server.has_pending_request(),
            "unexpected retry after {fault}"
        );
        let system = &run.receipt.identity.system_start_id;
        assert!(host
            .read_argentic_publication_intents(system)
            .await
            .unwrap()
            .is_empty());
        assert!(host.active_runs().await.unwrap().is_empty());
        println!("provider fault {protocol} {fault}: verdict={verdict} effects=1 requests={} bytes={bytes:?} finishMs={}", bytes.len(), started.elapsed().as_millis());
        close(&host).await;
    }
}

#[tokio::test]
async fn provider_failure_does_not_persist_the_echoed_credential() {
    // Cargo supplies this fixture value to the test process without mutating
    // the environment of concurrently running tests.
    const KEY_ENV: &str = "CARGO_PKG_DESCRIPTION";
    let credential = std::env::var(KEY_ENV).unwrap();
    let mut server = Server::start().await;
    let f = Fixture::new(&document().to_string());
    let host = f
        .open()
        .await
        .unwrap()
        .with_argentic(server.config(Some(KEY_ENV)))
        .unwrap();
    let run = start(&host).await;
    let request = server.next().await;
    assert!(request.headers["authorization"].to_str().unwrap() == format!("Bearer {credential}"));
    let (prefix, suffix) = credential.split_at(credential.len() / 2);
    let text_chunk = |part: &str| json!({"choices":[{"index":0,"delta":{"content":part}}]});
    let tool = json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"read",
        "function":{"name":"list","arguments":"{}"}}]},"finish_reason":"tool_calls"}]});
    let stream = format!(
        "data: {}\n\ndata: {}\n\ndata: {tool}\n\ndata: [DONE]\n\n",
        text_chunk(prefix),
        text_chunk(suffix)
    );
    request.send(StatusCode::OK, stream, "text/event-stream");
    let request = server.next().await;
    assert!(!request.body.to_string().contains(&credential));
    assert!(request.body.to_string().contains("[redacted]"));
    request.send(
        StatusCode::UNAUTHORIZED,
        json!({"error":{"message":credential}}).to_string(),
        "application/json",
    );
    let state = finish(&host, &run).await;
    assert_eq!(
        state["activations"][0]["result"]["error"]["code"], "AGENT_FAILED",
        "{state}"
    );
    assert!(!serde_json::to_string(&run.capture)
        .unwrap()
        .contains(&credential));
    let events = decisions(&host).await.join("");
    assert!(!events.contains(&credential));
    assert!(events.contains("[redacted]"));
    close(&host).await;
    let bytes = std::fs::read(f.data.join("engine.sqlite")).unwrap();
    assert!(!bytes
        .windows(credential.len())
        .any(|window| window == credential.as_bytes()));
}

#[tokio::test]
async fn credential_in_submission_arguments_allows_a_native_correction() {
    const KEY_ENV: &str = "CARGO_PKG_DESCRIPTION";
    let credential = std::env::var(KEY_ENV).unwrap();
    let mut server = Server::start().await;
    let f = Fixture::new(&document().to_string());
    let host = f
        .open()
        .await
        .unwrap()
        .with_argentic(server.config(Some(KEY_ENV)))
        .unwrap();
    let run = start(&host).await;
    server.next().await.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":credential}}}),
    );
    let next = server.next().await;
    let messages = next.body["messages"].to_string();
    assert!(messages.contains("Correct the result arguments"));
    assert!(!messages.contains(&credential));
    submit_done(next);
    completed(&finish(&host, &run).await);
    assert!(!decisions(&host).await.join("").contains(&credential));
    close(&host).await;
}

#[tokio::test]
async fn qualification_refuses_unregistered_and_opted_out_adapters() {
    let f = Fixture::new(&document().to_string());
    let host = f.open().await.unwrap();
    let error = host
        .preflight_with_harnesses(entry().as_ref(), &opt_in())
        .await
        .unwrap_err()
        .into_failure();
    assert_eq!(error.pointer, "/agents/worker/harness");
    let host = host
        .with_argentic(serde_json::from_value(config("http://127.0.0.1:1/v1", None)).unwrap())
        .unwrap();
    let error = host
        .preflight(entry().as_ref(), false)
        .await
        .unwrap_err()
        .into_failure();
    assert_eq!(error.code, "HARNESS_OPT_IN_REQUIRED");
    close(&host).await;
}

#[tokio::test]
async fn qualification_accepts_project_shell_git_under_the_host_ceiling() {
    for enabled in [false, true] {
        let mut doc = document();
        doc["agents"]["worker"]["harnessSettings"]["shellGit"] = json!(enabled);
        let fixture = Fixture::new(&doc.to_string());
        let mut adapter = config("http://127.0.0.1:1/v1", None);
        adapter["settings"] = json!({"shellGit": false});
        let host = open(&fixture, true)
            .await
            .with_argentic(serde_json::from_value(adapter).unwrap())
            .unwrap();
        let preflight = host
            .preflight_with_harnesses(entry().as_ref(), &opt_in())
            .await;
        assert_eq!(preflight.is_ok(), !enabled, "{preflight:?}");
        close(&host).await;
    }
}

#[test]
fn argentic_document_validation_checks_work_resource_bounds() {
    for (name, minimum, maximum) in [
        ("shellWorkMemoryMiB", 1, None),
        ("shellWorkPids", 1, None),
        ("shellWorkCpuPercent", 1, Some(10_000)),
        ("shellWorkStageMiB", 1, None),
    ] {
        for (value, allowed) in [(minimum - 1, false), (minimum, true)].into_iter().chain(
            maximum
                .into_iter()
                .flat_map(|max| [(max, true), (max + 1, false)]),
        ) {
            let mut doc = document();
            doc["agents"]["worker"]["harnessSettings"][name] = json!(value);
            let report: Value = serde_json::from_str(
                &argentic_core::validate_document_json(doc.to_string().as_bytes(), None).unwrap(),
            )
            .unwrap();
            let diagnostics = report["diagnostics"].as_array().unwrap();
            assert_eq!(
                diagnostics.iter().any(|issue| {
                    issue["code"] == "HARNESS_SETTINGS"
                        && issue["path"] == format!("/agents/worker/harnessSettings/{name}")
                }),
                !allowed,
                "{name}={value}: {report}",
            );
        }
    }
}

#[tokio::test]
async fn qualification_accepts_resource_ceilings_and_reserves_isolation_policy_for_the_host() {
    for (settings, allowed) in [
        (
            json!({
                "shellWorkMemoryMiB": 256, "shellWorkPids": 32,
                "shellWorkCpuPercent": 50, "shellWorkStageMiB": 512,
            }),
            true,
        ),
        (json!({"shellWorkPids": 65}), false),
        (json!({"shellWorkPids": 0}), false),
        (json!({"shellCgroupRoot": "/sys/fs/cgroup"}), false),
        (json!({"shellStagingVolumes": "/staging"}), false),
        (json!({"shellRequireCgroup": false}), false),
    ] {
        let mut doc = document();
        doc["agents"]["worker"]["harnessSettings"] = settings.clone();
        let fixture = Fixture::new(&doc.to_string());
        let mut adapter = config("http://127.0.0.1:1/v1", None);
        adapter["settings"] = json!({"shellWorkPids": 64});
        let host = open(&fixture, true)
            .await
            .with_argentic(serde_json::from_value(adapter).unwrap())
            .unwrap();
        let preflight = host
            .preflight_with_harnesses(entry().as_ref(), &opt_in())
            .await;
        assert_eq!(
            preflight.is_ok(),
            allowed,
            "{settings}: {:?}",
            preflight.err().map(|error| {
                let error = error.into_failure();
                (error.code, error.pointer)
            }),
        );
        close(&host).await;
    }
}

#[tokio::test]
async fn persists_one_assistant_message_regardless_of_sse_chunking() {
    for parts in [&["bonjour"][..], &["bon", "jour"][..]] {
        let mut server = Server::start().await;
        let f = Fixture::new(&document().to_string());
        let host = open(&f, false)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        let frames = parts
            .iter()
            .map(|part| {
                let frame = json!({"choices":[{"delta":{"content":part}}]});
                format!("data: {frame}\n\n")
            })
            .collect::<String>();
        let arguments = json!({"results":{"report":{"body":"done"}}}).to_string();
        let final_frame = json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"submit",
            "function":{"name":"agsdl_submit_result","arguments":arguments}}]},"finish_reason":"tool_calls"}]});
        server.next().await.send(
            StatusCode::OK,
            format!("{frames}data: {final_frame}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        );
        let output = completed(&finish(&host, &run).await);
        assert_eq!(output["text"], "bonjour", "{output}");
        close(&host).await;
    }
}

#[tokio::test]
async fn uses_the_configured_default_model_when_the_agent_omits_name() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["model"]
        .as_object_mut()
        .unwrap()
        .remove("name");
    let f = Fixture::new(&doc.to_string());
    let unconfigured = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let error = unconfigured
        .preflight_with_harnesses(entry().as_ref(), &opt_in())
        .await
        .unwrap_err()
        .into_failure();
    assert_eq!(error.pointer, "/agents/worker/model/name");
    close(&unconfigured).await;

    let mut config = config(&server.base_url, None);
    config["defaultModel"] = json!("local/gpt-5.5#fixture");
    let host = open(&f, false)
        .await
        .with_argentic(serde_json::from_value(config).unwrap())
        .unwrap();
    let run = start(&host).await;
    let request = server.next().await;
    assert_eq!(request.body["model"], "gpt-5.5");
    assert_eq!(request.body["reasoning_effort"], "high");
    request.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"done"}}}),
    );
    completed(&finish(&host, &run).await);
    close(&host).await;
}

fn forbid_shell() -> Value {
    json!({"action":"shell","effect":"deny"})
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn qualification_rejects_read_restrictions_on_shell_runtime_paths() {
    for (restriction, suffix) in [
        (
            json!({"rules":[{"action":"read","match":"/proc/cmdline","effect":"deny"}]}),
            "rules/0/match",
        ),
        (
            json!({"rules":[{"action":"read","match":"/etc/**","effect":"ask"}]}),
            "rules/0/match",
        ),
        (
            json!({"rules":[{"action":"read","match":"/usr/share/**","effect":"deny"}]}),
            "rules/0/match",
        ),
        (json!({"outside":"deny"}), "outside"),
    ] {
        for shell in [true, false] {
            let mut doc = document();
            let mut permissions = restriction.clone();
            permissions["preset"] = json!("workspace");
            permissions["reviewer"] = json!("person");
            if !shell {
                if permissions["rules"].is_null() {
                    permissions["rules"] = json!([]);
                }
                permissions["rules"]
                    .as_array_mut()
                    .unwrap()
                    .push(forbid_shell());
            }
            doc["agents"]["worker"]["permissions"] = permissions;
            let f = Fixture::new(&doc.to_string());
            let host = f
                .open()
                .await
                .unwrap()
                .with_argentic(
                    serde_json::from_value(config("http://127.0.0.1:1/v1", None)).unwrap(),
                )
                .unwrap();
            let report = host
                .preflight_with_harnesses(entry().as_ref(), &opt_in())
                .await;
            if shell {
                assert_eq!(
                    report.unwrap_err().failure().pointer,
                    format!("/agents/worker/permissions/{suffix}")
                );
            } else {
                report.unwrap();
            }
            close(&host).await;
        }
    }
}

#[tokio::test]
async fn workspace_edits_and_denied_writes_go_through_the_host() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[
        forbid_shell(), {"action":"write","match":"protected","effect":"deny"}
    ]});
    let f = Fixture::new(&doc.to_string());
    std::fs::write(f.workspace.join("memo.txt"), "before").unwrap();
    let host = f
        .open()
        .await
        .unwrap()
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    server.next().await.tool(
        "edit",
        json!({"path":"memo.txt","old_text":"before","new_text":"after"}),
    );
    let request = server.next().await;
    assert!(request.body["messages"]
        .to_string()
        .contains("Applied 1 file change"));
    // Both calls were generated before the provider could see the refusal.
    let batch = json!({"choices":[{"index":0,"delta":{"tool_calls":[
        {"index":0,"id":"change","function":{"name":"write","arguments":r#"{"path":"protected","content":"denied"}"#}},
        {"index":1,"id":"premature","function":{"name":"agsdl_submit_result","arguments":r#"{"results":{"report":{"body":"all written"}}}"#}}
    ]},"finish_reason":"tool_calls"}]});
    request.send(
        StatusCode::OK,
        format!("data: {batch}\n\ndata: [DONE]\n\n"),
        "text/event-stream",
    );
    let request = server.next().await;
    let messages = request.body["messages"].to_string();
    assert!(messages.contains("Write permission denied"));
    assert!(messages.contains("Result not submitted"));
    request.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"memo changed, protected write refused"}}}),
    );
    let output = completed(&finish(&host, &run).await);
    assert!(output.to_string().contains("protected write refused"));
    assert_eq!(
        std::fs::read_to_string(f.workspace.join("memo.txt")).unwrap(),
        "after"
    );
    assert!(!f.workspace.join("protected").exists());
    close(&host).await;
}

#[tokio::test]
async fn publication_schema_exists_before_the_first_dispatch() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let (intents, summaries): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM engine_argentic_publication_intents),
                (SELECT count(*) FROM engine_argentic_publication_summaries)",
    )
    .fetch_one(&host.pool)
    .await
    .unwrap();
    assert_eq!((intents, summaries), (0, 0));
    let run = start(&host).await;
    write_memo(server.next().await);
    let result = server.next().await;
    assert!(result.body["messages"]
        .to_string()
        .contains("Applied 1 file change"));
    submit_done(result);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

async fn assert_argentic_stop_uncertain(host: &Host, run: &RetainedStart030) {
    let system = &run.receipt.identity.system_start_id;
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        host.engine.flow030().supervisors.wait(system),
    )
    .await
    .expect("Stop waited for stuck cleanup")
    .unwrap_err();
    assert_eq!(error.code, "ARGENTIC_STOP_CLEANUP_UNCERTAIN");
    let projection = host
        .projection(
            api::RuntimeProjectionQuery030 {
                system_start_id: system.clone(),
                source: run.capture.source.clone(),
                snapshot_id: None,
            },
            None,
        )
        .await
        .unwrap();
    assert!(projection.termination_uncertain && projection.stop_recovery_quarantined);
    assert!(!host.engine.flow030().argentic_reapers.is_empty());
}

struct ReleaseCleanupHook(Arc<crate::engine::flow::CommitTestHook030>);

impl Drop for ReleaseCleanupHook {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[tokio::test]
async fn argentic_normal_cleanup_can_outlast_the_stop_budget() {
    let mut server = Server::start().await;
    let fixture = Fixture::new(&document().to_string());
    let mut cfg = config(&server.base_url, None);
    cfg["stopCleanupMs"] = json!(200);
    let host = open(&fixture, false)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let block = ReleaseCleanupHook(
        host.engine
            .flow030()
            .install_operator_test_hook("argentic.cleanup.workers"),
    );
    let run = start(&host).await;
    submit_done(server.next().await);
    tokio::time::timeout(WAIT_FOR, block.0.reached())
        .await
        .unwrap();
    let system = &run.receipt.identity.system_start_id;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(400),
            host.engine.flow030().supervisors.wait(system)
        )
        .await
        .is_err(),
        "Normal cleanup should stay pending while its worker join is blocked"
    );
    drop(block);
    completed(&finish(&host, &run).await);
    assert!(!host.stop_recovery_quarantined(system).await.unwrap());
    close(&host).await;
}

#[tokio::test]
async fn argentic_stop_deadline_starts_during_cleanup() {
    let mut server = Server::start().await;
    let fixture = Fixture::new(&document().to_string());
    let mut cfg = config(&server.base_url, None);
    cfg["stopCleanupMs"] = json!(60);
    let host = open(&fixture, false)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let block = ReleaseCleanupHook(
        host.engine
            .flow030()
            .install_operator_test_hook("argentic.cleanup.workers"),
    );
    let run = start(&host).await;
    submit_done(server.next().await);
    tokio::time::timeout(WAIT_FOR, block.0.reached())
        .await
        .unwrap();
    let system = &run.receipt.identity.system_start_id;
    host.stop(EngineStopRequest {
        request_id: "stop-during-cleanup".into(),
        system_start_id: system.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    assert_argentic_stop_uncertain(&host, &run).await;
    drop(block);
    host.shutdown(std::slice::from_ref(system)).await.unwrap();
    assert!(host.engine.flow030().argentic_reapers.is_empty());
    host.close().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn argentic_stop_deadline_fences_a_pipe_blocked_worker() {
    use std::io::Read as _;

    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    let fixture = Fixture::new(&doc.to_string());
    let mut cfg = config(&server.base_url, None);
    cfg["stopCleanupMs"] = json!(60);
    let host = open(&fixture, false)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let block = ReleaseCleanupHook(
        host.engine
            .flow030()
            .install_operator_test_hook("argentic.publication.first_change"),
    );
    let run = start(&host).await;
    server.next().await.tool("apply_patch", json!({
        "patch_text": "*** Begin Patch\n*** Add File: first\n+one\n*** Add File: second\n+two\n*** End Patch"
    }));
    tokio::time::timeout(WAIT_FOR, block.0.reached())
        .await
        .unwrap();
    let (mut reader, writer) = std::io::pipe().unwrap();
    let (reading, entered) = tokio::sync::oneshot::channel();
    block.0.release_with(move || {
        // The publication's real spawn_blocking worker enters an OS read.
        // Cancellation cannot wake it while the writer stays open.
        reading.send(()).unwrap();
        let _ = reader.read_exact(&mut [0]);
    });
    tokio::time::timeout(WAIT_FOR, entered)
        .await
        .unwrap()
        .unwrap();
    let system = &run.receipt.identity.system_start_id;
    host.stop(EngineStopRequest {
        request_id: "stop-pipe-blocked".into(),
        system_start_id: system.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    assert_argentic_stop_uncertain(&host, &run).await;
    drop(writer);
    host.shutdown(std::slice::from_ref(system)).await.unwrap();
    assert!(host.engine.flow030().argentic_reapers.is_empty());
    assert!(fixture.workspace.join("first").exists());
    assert!(!fixture.workspace.join("second").exists());
    host.close().await.unwrap();
}

#[tokio::test]
async fn argentic_stop_deadline_fences_a_blocked_native_worker() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    let fixture = Fixture::new(&doc.to_string());
    let mut cfg = config(&server.base_url, None);
    cfg["stopCleanupMs"] = json!(60);
    let host = open(&fixture, false)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let block = ReleaseCleanupHook(
        host.engine
            .flow030()
            .install_operator_test_hook("argentic.publication.first_change"),
    );
    let run = start(&host).await;
    let patch =
        "*** Begin Patch\n*** Add File: first\n+one\n*** Add File: second\n+two\n*** End Patch";
    server
        .next()
        .await
        .tool("apply_patch", json!({"patch_text":patch}));
    tokio::time::timeout(WAIT_FOR, block.0.reached())
        .await
        .unwrap();
    let system = run.receipt.identity.system_start_id.clone();
    let request = EngineStopRequest {
        request_id: "stuck-native".into(),
        system_start_id: system.clone(),
        activation_id: None,
    };
    host.stop(request.clone()).await.unwrap();
    assert_argentic_stop_uncertain(&host, &run).await;
    drop(block);
    host.shutdown(std::slice::from_ref(&system)).await.unwrap();
    assert!(host.engine.flow030().argentic_reapers.is_empty());
    assert!(fixture.workspace.join("first").exists());
    assert!(!fixture.workspace.join("second").exists());
    host.close().await.unwrap();
    drop(host);
    let reopened = open(&fixture, false).await;
    assert_eq!(
        reopened.stop(request).await.unwrap_err().code,
        "STOP_RECOVERY_QUARANTINED"
    );
    assert!(reopened.stop_recovery_quarantined(&system).await.unwrap());
    close(&reopened).await;
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn argentic_stop_deadline_covers_a_stalled_shell_tree_join() {
    if let Err(error) = argentic_harness::tools::shell_preflight() {
        assert_ne!(
            std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
            Ok("1"),
            "{error}"
        );
        return;
    }
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!("workspace");
    let fixture = Fixture::new(&doc.to_string());
    let staging = fixture.workspace.with_file_name("staging");
    std::fs::create_dir(&staging).unwrap();
    let mut cfg = config(&server.base_url, None);
    cfg["stopCleanupMs"] = json!(60);
    cfg["shellStagingDirectory"] = json!(staging);
    let host = open(&fixture, false)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    // Hold physical cleanup across the deadline, as a Linux wait can do
    // while a killed child is still in uninterruptible sleep.
    let block = ReleaseCleanupHook(
        host.engine
            .flow030()
            .install_operator_test_hook("argentic.cleanup.workers"),
    );
    let run = start(&host).await;
    server.next().await.tool(
        "shell",
        json!({"command":"printf ready > worker-running; sleep 120 & wait"}),
    );
    until(async || {
        std::fs::read_dir(&staging)
            .unwrap()
            .flatten()
            .any(|entry| entry.path().join("worker-running").exists())
    })
    .await;
    let system = run.receipt.identity.system_start_id.clone();
    host.stop(EngineStopRequest {
        request_id: "stuck-shell".into(),
        system_start_id: system.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    tokio::time::timeout(WAIT_FOR, block.0.reached())
        .await
        .unwrap();
    assert_argentic_stop_uncertain(&host, &run).await;
    drop(block);
    host.shutdown(&[system]).await.unwrap();
    assert!(host.engine.flow030().argentic_reapers.is_empty());
    assert!(!fixture.workspace.join("worker-running").exists());
    host.close().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn stop_delivers_partial_publication_to_the_host() {
    use std::os::unix::fs::PermissionsExt;

    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    let f = Fixture::new(&doc.to_string());
    let readonly = f.workspace.join("readonly");
    std::fs::create_dir(&readonly).unwrap();
    let mode = |value| std::fs::Permissions::from_mode(value);
    std::fs::set_permissions(&readonly, mode(0o555)).unwrap();
    if std::fs::write(readonly.join("probe"), "").is_ok() {
        std::fs::set_permissions(&readonly, mode(0o755)).unwrap();
        assert_ne!(
            std::env::var("ARGENTIC_PERF_REPORT_ONLY").as_deref(),
            Ok("1"),
            "publication fixture requires a non-privileged workspace writer"
        );
        return; // A privileged test user can ignore Unix directory modes.
    }

    let (sender, mut reports) = tokio::sync::mpsc::channel(1);
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_argentic_publication_reports(sender);
    let run = start(&host).await;
    assert_eq!(
        host.read_argentic_publication_summary(&run.receipt.identity.system_start_id, "unknown")
            .await
            .unwrap(),
        None,
    );
    let patch = "*** Begin Patch\n*** Add File: first\n+one\n*** Add File: readonly/second\n+two\n*** End Patch";
    server
        .next()
        .await
        .tool("apply_patch", json!({"patch_text":patch}));
    server
        .next()
        .await
        .tool("write", json!({"path":"readonly/third","content":"three"}));
    let _next = server.next().await;
    std::fs::set_permissions(&readonly, mode(0o755)).unwrap();
    assert!(matches!(
        reports.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    let system_start_id = run.receipt.identity.system_start_id.clone();
    host.stop(EngineStopRequest {
        request_id: "stop".into(),
        system_start_id: system_start_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    assert_eq!(finish(&host, &run).await["verdict"], "cancelled");
    let report = tokio::time::timeout(WAIT_FOR, reports.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.system_start_id, system_start_id);
    let first_activation = report.activation_id.clone();
    assert_eq!(report.failures.reports.len(), 2);
    let detail = &report.failures.reports[0].detail;
    assert!(detail.contains("Applied 1 of 2 file changes"), "{detail}");
    assert!(detail.contains("readonly/second"), "{detail}");
    assert!(detail.ends_with(r#"[[0,"first"]]"#), "{detail}");
    assert_eq!(
        std::fs::read_to_string(f.workspace.join("first")).unwrap(),
        "one\n"
    );
    assert!(!readonly.join("second").exists());
    assert!(!readonly.join("third").exists());

    std::fs::set_permissions(&readonly, mode(0o555)).unwrap();
    let (sender, mut saturated) = tokio::sync::mpsc::channel(1);
    sender.try_send(report).unwrap();
    let host = host.with_argentic_publication_reports(sender);
    let mut second_entry = entry().unwrap();
    second_entry.delivery_id = "saturated-entry".into();
    let run = host
        .start_with_harnesses("saturated".into(), Some(second_entry), &opt_in())
        .await
        .unwrap();
    let patch = "*** Begin Patch\n*** Add File: other-first\n+one\n*** Add File: readonly/other-second\n+two\n*** End Patch";
    server
        .next()
        .await
        .tool("apply_patch", json!({"patch_text":patch}));
    let _next = server.next().await;
    std::fs::set_permissions(&readonly, mode(0o755)).unwrap();
    let other_id = &run.receipt.identity.system_start_id;
    let start = tokio::time::Instant::now();
    host.stop(EngineStopRequest {
        request_id: "stop-saturated".into(),
        system_start_id: other_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "cancelled");
    let stop_ms = start.elapsed().as_millis();
    assert_eq!(
        saturated.try_recv().unwrap().system_start_id,
        system_start_id
    );
    assert!(matches!(
        saturated.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(
        std::fs::read_to_string(f.workspace.join("other-first")).unwrap(),
        "one\n"
    );
    assert!(!readonly.join("other-second").exists());
    close(&host).await;

    let reopened = open(&f, false).await;
    let other_activation = state["activations"][0]["id"].as_str().unwrap();
    let retained = reopened
        .read_argentic_publication_summary(other_id, other_activation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        retained,
        PublicationSummary {
            failed_operations: 1,
            applied_changes: 1,
            planned_changes: 2,
        }
    );
    assert_eq!(
        reopened
            .read_argentic_publication_summary(&system_start_id, &first_activation)
            .await
            .unwrap(),
        Some(PublicationSummary {
            failed_operations: 2,
            applied_changes: 1,
            planned_changes: 3,
        }),
    );
    assert_eq!(
        reopened
            .read_argentic_publication_summary(other_id, &first_activation)
            .await
            .unwrap(),
        None
    );
    assert!(reopened
        .read_argentic_publication_intents(other_id)
        .await
        .unwrap()
        .is_empty());
    println!(
        "publication saturation: appliedFiles=1 plannedFiles=2 stopMs={stop_ms} retained={}",
        retained.failed_operations
    );
    close(&reopened).await;
}

#[cfg(unix)]
#[tokio::test]
async fn restart_fences_an_unconfirmed_workspace_publication() {
    const ROOT: &str = "ARGENTIC_PUBLICATION_CRASH_ROOT";
    const URL: &str = "ARGENTIC_PUBLICATION_CRASH_URL";
    const BOUNDARY: &str = "ARGENTIC_PUBLICATION_CRASH_BOUNDARY";
    const READY: &str = "publication-crash-ready";
    const PATCH: &str = "*** Begin Patch\n*** Add File: first.txt\n+fixture-first\n*** Add File: second.txt\n+fixture-second\n*** End Patch";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = PathBuf::from(root);
        let policy = root.join("policy.json");
        let host = Host::open_with_options(crate::standalone::HostOptions {
            data: &root.join("data"),
            workspace: &root.join("workspace"),
            source: &root.join("source.json"),
            policy: &policy,
            approved_sha256: &digest(std::fs::read(&policy).unwrap()),
        })
        .await
        .unwrap()
        .with_argentic(serde_json::from_value(config(&std::env::var(URL).unwrap(), None)).unwrap())
        .unwrap()
        .with_argentic_session_checkpoints();
        let boundary = std::env::var(BOUNDARY).unwrap();
        let point = match boundary.as_str() {
            "before" => "argentic.publication.before",
            "intent" => "argentic.publication.intent",
            "first_change" => "argentic.publication.first_change",
            "settled" => "argentic.publication.settled",
            _ => panic!("unexpected publication crash boundary: {boundary}"),
        };
        let hook = host.engine.flow030().install_operator_test_hook(point);
        start(&host).await;
        tokio::time::timeout(WAIT_FOR, hook.reached())
            .await
            .unwrap();
        std::fs::write(root.join(READY), []).unwrap();
        std::future::pending::<()>().await;
        return;
    }

    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    doc["flow"] = json!({"entry":"one","steps":{
        "one":{"type":"agent","agent":"worker","prompt":"Submit the first result","next":"two"},
        "two":{"type":"agent","agent":"worker","prompt":"Apply the patch","next":[]}
    }});
    for (boundary, applied, pending) in [
        ("before", 0, false),
        ("intent", 0, true),
        ("first_change", 1, true),
        ("settled", 2, false),
    ] {
        let mut server = Server::start().await;
        let fixture = Fixture::new(&doc.to_string());
        let ready = fixture._temp.path().join(READY);
        let first = fixture.workspace.join("first.txt");
        let second = fixture.workspace.join("second.txt");
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "standalone::tests::argentic_tests::restart_fences_an_unconfirmed_workspace_publication"])
            .env(ROOT, fixture._temp.path())
            .env(URL, &server.base_url)
            .env(BOUNDARY, boundary)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let request = server.next().await;
        let initial_bytes = serde_json::to_vec(&request.body).unwrap().len();
        submit_done(request);
        let request = server.next().await;
        let patch_bytes = serde_json::to_vec(&request.body).unwrap().len();
        request.tool("apply_patch", json!({"patch_text":PATCH}));
        tokio::select! {
            _ = until(async || ready.exists()) => (),
            status = child.wait() => panic!("host exited before {boundary}: {status:?}"),
        }
        assert_eq!(first.exists(), applied >= 1, "{boundary}");
        assert_eq!(second.exists(), applied == 2, "{boundary}");
        child.kill().await.unwrap();
        assert!(!child.wait().await.unwrap().success());

        let host = open(&fixture, false)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let (system_start_id, activation_id): (String, String) = sqlx::query_as(
            "SELECT system_id, activation_id FROM engine_argentic_session_checkpoints",
        )
        .fetch_one(&host.pool)
        .await
        .unwrap();
        assert!(host.active_runs().await.unwrap().is_empty());
        assert!(host.runs().await.unwrap()[0].interrupted);
        let intents = host
            .read_argentic_publication_intents(&system_start_id)
            .await
            .unwrap();
        assert_eq!(intents.len(), usize::from(pending), "{boundary}");
        if let Some(intent) = intents.first() {
            assert_ne!(intent.activation_id, activation_id);
            assert_eq!(intent.planned_changes, 2);
        }
        let mut resume_entry = entry().unwrap();
        resume_entry.delivery_id = "after-publication-crash".into();
        let error = host
            .start_with_argentic_session_checkpoint(
                "resume-after-publication-crash".into(),
                Some(resume_entry),
                &opt_in(),
                ArgenticSessionCheckpoint {
                    system_start_id,
                    activation_id,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE");
        close(&host).await;
        assert_eq!(first.exists(), applied >= 1);
        assert_eq!(second.exists(), applied == 2);
        if applied >= 1 {
            assert_eq!(std::fs::read_to_string(&first).unwrap(), "fixture-first\n");
        }
        if applied == 2 {
            assert_eq!(
                std::fs::read_to_string(&second).unwrap(),
                "fixture-second\n"
            );
        }
        println!("publication crash {boundary}: appliedFiles={applied} plannedFiles=2 intents={} resumed=false providerBytes={initial_bytes},{patch_bytes}", intents.len());
    }
}

#[tokio::test]
async fn publication_waits_for_admission_and_sqlite_writer() {
    for hold_admission in [true, false] {
        let mut server = Server::start().await;
        let mut doc = document();
        doc["agents"]["worker"]["permissions"] =
            json!({"preset":"workspace","rules":[forbid_shell()]});
        let fixture = Fixture::new(&doc.to_string());
        let host = open(&fixture, false)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        let system = &run.receipt.identity.system_start_id;
        let runtime = host.engine.flow030();
        let before = runtime.install_operator_test_hook("argentic.publication.before");
        let waiting = runtime.install_operator_test_hook("argentic.publication.waiting");
        write_memo(server.next().await);
        tokio::time::timeout(WAIT_FOR, before.reached())
            .await
            .unwrap();
        let (admission, writer) = if hold_admission {
            let admission = host.engine.run_admission_lock(system).lock_owned().await;
            (Some(admission), None)
        } else {
            let writer = host.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
            (None, Some(writer))
        };
        before.release();
        let reached = tokio::time::timeout(WAIT_FOR, waiting.reached()).await;
        waiting.release();
        reached.unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(!fixture.workspace.join("memo.txt").exists());
        drop(admission);
        if let Some(writer) = writer {
            writer.rollback().await.unwrap();
        }

        let result = server.next().await;
        assert_write_applied(&result);
        submit_done(result);
        assert_eq!(finish(&host, &run).await["verdict"], "succeeded");
        assert_eq!(
            std::fs::read_to_string(fixture.workspace.join("memo.txt")).unwrap(),
            "approved"
        );
        close(&host).await;
    }
}

#[tokio::test]
async fn stop_cancels_publication_waiting_for_admission() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let system = &run.receipt.identity.system_start_id;
    let runtime = host.engine.flow030();
    let before = runtime.install_operator_test_hook("argentic.publication.before");
    let waiting = runtime.install_operator_test_hook("argentic.publication.waiting");
    let cancelled = runtime.install_operator_test_hook("argentic.publication.cancelled");
    write_memo(server.next().await);
    tokio::time::timeout(WAIT_FOR, before.reached())
        .await
        .unwrap();
    let stop_claim = runtime.install_operator_test_hook("effect.claim.ack");
    let stop = host.stop(EngineStopRequest {
        request_id: "stop-waiting-publication".into(),
        system_start_id: system.clone(),
        activation_id: None,
    });
    let interrupt = async {
        // The StopWork claim holds admission and can deliver cancellation
        // without another SQLite write once the claim is acknowledged.
        let claimed = tokio::time::timeout(WAIT_FOR, stop_claim.reached()).await;
        if let Err(error) = claimed {
            before.release();
            stop_claim.release();
            panic!("StopWork did not reach its claim acknowledgement: {error}");
        }
        let writer = host.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        before.release();
        let reached = tokio::time::timeout(WAIT_FOR, waiting.reached()).await;
        waiting.release();
        stop_claim.release();
        let interrupted = tokio::time::timeout(Duration::from_secs(3), cancelled.reached()).await;
        cancelled.release();
        writer.rollback().await.unwrap();
        reached.unwrap();
        interrupted.expect("Stop did not cancel the publication while SQLite was still locked");
    };
    let (stopped, ()) = tokio::join!(stop, interrupt);
    stopped.unwrap();
    assert_eq!(finish(&host, &run).await["verdict"], "cancelled");
    assert!(!fixture.workspace.join("memo.txt").exists());
    assert!(host
        .read_argentic_publication_intents(system)
        .await
        .unwrap()
        .is_empty());
    close(&host).await;
}

#[tokio::test]
async fn publication_journal_errors_fence_workspace_writes() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    doc["flow"] = json!({"entry":"one","steps":{
        "one":{"type":"agent","agent":"worker","next":"two"},
        "two":{"type":"agent","agent":"worker","next":[]}
    }});
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_argentic_session_checkpoints();
    let run = start(&host).await;
    let system = &run.receipt.identity.system_start_id;
    let request = server.next().await;
    sqlx::query("CREATE TRIGGER refuse_publication_intent BEFORE INSERT ON engine_argentic_publication_intents
        BEGIN SELECT RAISE(ABORT,'test intent write failure'); END")
        .execute(&host.pool).await.unwrap();
    request.tool("write", json!({"path":"unadmitted.txt","content":"first"}));
    let request = server.next().await;
    let result = request.body["messages"].to_string();
    assert!(
        result.contains("No files changed. Retry the tool call."),
        "{result}"
    );
    assert!(!fixture.workspace.join("unadmitted.txt").exists());
    assert!(host
        .read_argentic_publication_intents(system)
        .await
        .unwrap()
        .is_empty());
    sqlx::query("DROP TRIGGER refuse_publication_intent")
        .execute(&host.pool)
        .await
        .unwrap();
    sqlx::query("CREATE TRIGGER refuse_publication_outcome BEFORE DELETE ON engine_argentic_publication_intents
        BEGIN SELECT RAISE(ABORT,'test outcome write failure'); END")
        .execute(&host.pool).await.unwrap();
    request.tool("write", json!({"path":"unsettled.txt","content":"second"}));
    let request = server.next().await;
    assert!(request.body["messages"]
        .to_string()
        .contains("outcome could not be recorded"));
    assert_eq!(
        std::fs::read_to_string(fixture.workspace.join("unsettled.txt")).unwrap(),
        "second"
    );
    let retained = host
        .read_argentic_publication_intents(system)
        .await
        .unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].planned_changes, 1);
    sqlx::query("DROP TRIGGER refuse_publication_outcome")
        .execute(&host.pool)
        .await
        .unwrap();
    submit_done(request);
    server
        .next()
        .await
        .tool("write", json!({"path":"blocked.txt","content":"third"}));
    let request = server.next().await;
    assert!(request.body["messages"]
        .to_string()
        .contains("unfinished intent"));
    assert!(!fixture.workspace.join("blocked.txt").exists());
    submit_done(request);
    assert_eq!(finish(&host, &run).await["verdict"], "succeeded");
    assert_eq!(
        host.read_argentic_publication_intents(system)
            .await
            .unwrap(),
        retained
    );
    let checkpoints: i64 =
        sqlx::query_scalar("SELECT count(*) FROM engine_argentic_session_checkpoints")
            .fetch_one(&host.pool)
            .await
            .unwrap();
    assert_eq!(checkpoints, 0);
    close(&host).await;
    let reopened = open(&fixture, false).await;
    assert_eq!(
        reopened
            .read_argentic_publication_intents(system)
            .await
            .unwrap(),
        retained
    );
    close(&reopened).await;
}

#[tokio::test]
async fn output_limit_stop_on_visible_text_cancels_the_turns_tool_calls() {
    // Visible text the work journal cannot hold makes the host replace the
    // event with stop(OUTPUT_LIMIT). The tool calls of the same response
    // must not run: the port fails the attempt on that `stopping` receipt.
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    let f = Fixture::new(&doc.to_string());
    let host = f
        .open()
        .await
        .unwrap()
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    // Quotes are escaped once in the event and twice in the journal: 1.5 M
    // quotes need more than the 8 MB work transport. SSE events stay under
    // the provider's 1 MiB event bound.
    let mut body = String::new();
    for _ in 0..6 {
        let chunk = json!({"choices":[{"index":0,"delta":{"content":"\"".repeat(250_000)}}]});
        body.push_str(&format!("data: {chunk}\n\n"));
    }
    let chunk = json!({"choices":[{"index":0,"delta":{
        "tool_calls":[{"index":0,"id":"late-write","function":{"name":"write",
            "arguments":json!({"path":"late.txt","content":"written"}).to_string()}}]
    },"finish_reason":"tool_calls"}]});
    body.push_str(&format!("data: {chunk}\n\ndata: [DONE]\n\n"));
    server
        .next()
        .await
        .send(StatusCode::OK, body, "text/event-stream");
    let state = finish(&host, &run).await;
    assert!(!f.workspace.join("late.txt").exists());
    let result = &state["activations"][0]["result"];
    assert_eq!(result["kind"], "failed", "{result}");
    assert!(result.to_string().contains("OUTPUT_LIMIT"), "{result}");
    assert!(decisions(&host)
        .await
        .iter()
        .any(|decision| decision.contains("OUTPUT_LIMIT")));
    close(&host).await;
}

async fn pending_ask(
    host: &Host,
    scope: &persistence::public030::HumanScope030,
) -> persistence::public030::PublicHumanRequest030 {
    tokio::time::timeout(WAIT_FOR, async {
        loop {
            if let Some(request) = open_approval(host, scope).await {
                return request;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Argentic action approval did not open")
}

#[tokio::test]
async fn an_argentic_project_ceiling_can_supply_the_reviewer() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only"});
    let mut f = Fixture::new(&doc.to_string());
    let mut policy: Value = serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
    policy["permissions"] = json!({"preset":"read-only","reviewer":"person","rules":[
        {"action":"read","match":"reviewed.txt","effect":"ask"}
    ]});
    let bytes = serde_json::to_vec(&policy).unwrap();
    std::fs::write(&f.policy, &bytes).unwrap();
    f.digest = digest(bytes);
    std::fs::write(f.workspace.join("reviewed.txt"), "approved text").unwrap();
    let host = open(&f, true)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    server
        .next()
        .await
        .tool("read", json!({"path":"reviewed.txt"}));
    let ask = pending_ask(&host, &scope).await;
    host.submit_person(HumanSubmission {
        answer_id: None,
        scope,
        request_id: ask.id,
        expected_revision: ask.revision,
        answer: api::HumanAnswer030::Decision {
            decision: "yes".into(),
            comment: String::new(),
        },
    })
    .await
    .unwrap();
    let result = server.next().await;
    assert!(result.body["messages"]
        .to_string()
        .contains("approved text"));
    result.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"done"}}}),
    );
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[tokio::test]
async fn a_write_approval_is_one_shot_and_stop_cancels_the_next_ask() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","reviewer":"person","rules":[
        forbid_shell(), {"action":"write","match":"reviewed","effect":"ask"}
    ]});
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let flow = host.engine.flow030();
    let first_open = flow.install_operator_test_hook("argentic.approval.open");
    let run = start(&host).await;
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    server
        .next()
        .await
        .tool("write", json!({"path":"reviewed","content":"first"}));
    tokio::time::timeout(WAIT_FOR, first_open.reached())
        .await
        .unwrap();
    let first = open_approval(&host, &scope)
        .await
        .expect("first approval is open");
    first_open.release();
    assert!(!f.workspace.join("reviewed").exists());
    host.submit_person(HumanSubmission {
        answer_id: None,
        scope: scope.clone(),
        request_id: first.id.clone(),
        expected_revision: first.revision,
        answer: api::HumanAnswer030::Decision {
            decision: "yes".into(),
            comment: String::new(),
        },
    })
    .await
    .unwrap();
    let next = server.next().await;
    assert_eq!(
        std::fs::read_to_string(f.workspace.join("reviewed")).unwrap(),
        "first"
    );
    let second_open = flow.install_operator_test_hook("argentic.approval.open");
    next.tool("write", json!({"path":"reviewed","content":"second"}));
    tokio::time::timeout(WAIT_FOR, second_open.reached())
        .await
        .unwrap();
    let second = open_approval(&host, &scope)
        .await
        .expect("second approval is open");
    second_open.release();
    assert_ne!(first.id, second.id);
    host.stop(EngineStopRequest {
        request_id: "stop-pending-review".into(),
        system_start_id: scope.system_start_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "cancelled", "{state}");
    assert_eq!(
        std::fs::read_to_string(f.workspace.join("reviewed")).unwrap(),
        "first"
    );
    let page = host.humans(scope, None).await.unwrap();
    assert!(page.requests.iter().all(|request| request.status != "open"));
    close(&host).await;
}

async fn open_approval(
    host: &Host,
    scope: &persistence::public030::HumanScope030,
) -> Option<persistence::public030::PublicHumanRequest030> {
    host.humans(scope.clone(), None)
        .await
        .unwrap()
        .requests
        .into_iter()
        .find(|request| request.status == "open")
}

#[tokio::test]
async fn resumed_conversation_requires_a_new_approval_for_the_same_write() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["flow"]["steps"]["read"]
        .as_object_mut()
        .unwrap()
        .remove("instance");
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","reviewer":"person","rules":[
        forbid_shell(), {"action":"write","match":"reviewed","effect":"ask"}
    ]});
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_argentic_session_checkpoints();
    let run = start(&host).await;
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    let args = json!({"path":"reviewed","content":"first authorized write"});
    server.next().await.tool("write", args.clone());
    let approved = pending_ask(&host, &scope).await;
    host.submit_person(HumanSubmission {
        answer_id: None,
        scope,
        request_id: approved.id.clone(),
        expected_revision: approved.revision,
        answer: api::HumanAnswer030::Decision {
            decision: "yes".into(),
            comment: String::new(),
        },
    })
    .await
    .unwrap();
    let request = server.next().await;
    assert_write_applied(&request);
    submit_done(request);
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "succeeded");
    let path = f.workspace.join("reviewed");
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        "first authorized write"
    );
    close(&host).await;
    drop(host);
    std::fs::remove_file(&path).unwrap();

    let reopened = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let mut resume_entry = entry().unwrap();
    resume_entry.delivery_id = "resumed-review-entry".into();
    let resumed = reopened
        .start_with_argentic_session_checkpoint(
            "resume-reviewed".into(),
            Some(resume_entry),
            &opt_in(),
            ArgenticSessionCheckpoint {
                system_start_id: run.receipt.identity.system_start_id,
                activation_id: state["activations"][0]["id"].as_str().unwrap().into(),
            },
        )
        .await
        .unwrap();
    let provider = server.next().await;
    assert!(provider.body["messages"]
        .to_string()
        .contains("first authorized write"));
    assert!(!path.exists());
    provider.tool("write", args);
    let scope = persistence::public030::HumanScope030 {
        system_start_id: resumed.receipt.identity.system_start_id.clone(),
        source: resumed.capture.source.clone(),
    };
    let pending = pending_ask(&reopened, &scope).await;
    assert_ne!(pending.id, approved.id);
    assert!(!path.exists());
    reopened
        .submit_person(HumanSubmission {
            answer_id: None,
            scope,
            request_id: pending.id,
            expected_revision: pending.revision,
            answer: api::HumanAnswer030::Decision {
                decision: "no".into(),
                comment: String::new(),
            },
        })
        .await
        .unwrap();
    submit_done(server.next().await);
    assert_eq!(finish(&reopened, &resumed).await["verdict"], "succeeded");
    assert!(!path.exists());
    close(&reopened).await;
}

#[tokio::test]
async fn revoking_the_first_patch_path_while_the_second_awaits_review_prevents_publication() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({
        "preset":"workspace", "reviewer":"person", "rules":[forbid_shell(),
            {"action":"write","match":"first","effect":"ask"},
            {"action":"write","match":"second","effect":"ask"}
        ]
    });
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    let patch =
        "*** Begin Patch\n*** Add File: first\n+one\n*** Add File: second\n+two\n*** End Patch";
    server
        .next()
        .await
        .tool("apply_patch", json!({"patch_text":patch}));

    for path in ["first", "second"] {
        let ask = tokio::time::timeout(WAIT_FOR, async {
            loop {
                let page = host.humans(scope.clone(), None).await.unwrap();
                if let Some(request) = page.requests.into_iter().find(|r| r.status == "open") {
                    break request;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let payload: String = sqlx::query_scalar(
            "SELECT payload_json FROM engine_flow030_human_requests WHERE request_id=?",
        )
        .bind(&ask.id)
        .fetch_one(&host.pool)
        .await
        .unwrap();
        let payload: Value = serde_json::from_str(&payload).unwrap();
        assert!(
            payload["title"].as_str().unwrap().ends_with(path),
            "{payload}"
        );
        if path == "second" {
            let mut policy = host.policies.0.write().await;
            policy.policy.permissions = serde_json::from_value(json!({
                "preset": "workspace",
                "rules": [{"action":"write","match":"first","effect":"deny"}]
            }))
            .unwrap();
        }
        host.submit_person(HumanSubmission {
            answer_id: None,
            scope: scope.clone(),
            request_id: ask.id,
            expected_revision: ask.revision,
            answer: api::HumanAnswer030::Decision {
                decision: "yes".into(),
                comment: String::new(),
            },
        })
        .await
        .unwrap();
    }

    let next = server.next().await;
    assert!(
        !f.workspace.join("first").exists(),
        "revoked path was published"
    );
    assert!(
        !f.workspace.join("second").exists(),
        "the rejected patch was partially published"
    );
    assert!(next.body["messages"]
        .to_string()
        .contains("permission denied"));
    next.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"done"}}}),
    );
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_executes_and_stop_reaps_the_namespace_before_physical_end() {
    if ["/usr/bin/bwrap", "/bin/bwrap", "/usr/local/bin/bwrap"]
        .into_iter()
        .all(|path| !std::path::Path::new(path).is_file())
    {
        assert_ne!(
            std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
            Ok("1"),
            "Bubblewrap is required for the Linux standalone shell test"
        );
        eprintln!("Skipping Linux standalone shell test because system Bubblewrap is absent");
        return;
    }
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"full",
        "directories":{"../cache":"write","../shared":"read"},
        "reviewer":"person",
        "rules":[
            {"action":"read","effect":"deny","match":"../shared/private"},
            {"action":"network","effect":"ask","match":"127.0.0.1"}
        ]
    });
    let mut f = Fixture::new(&doc.to_string());
    let cache = f.workspace.with_file_name("cache");
    let shared = f.workspace.with_file_name("shared");
    std::fs::create_dir(&cache).unwrap();
    std::fs::create_dir(&shared).unwrap();
    std::fs::write(shared.join("memo"), "Shared root is mounted").unwrap();
    std::fs::write(shared.join("private"), "Forbidden root payload").unwrap();
    let staging = f.workspace.parent().unwrap().join("staging");
    std::fs::create_dir(&staging).unwrap();
    let mut config = config(&server.base_url, None);
    config["shellStagingDirectory"] = json!(staging);
    config["shellNetwork"] = json!("intercept");
    let tools = tempfile::tempdir_in("/var/tmp").unwrap();
    let probe = tools.path().join("argentic-host-toolchain-probe");
    std::fs::write(&probe, "#!/bin/bash\necho host-toolchain\n").unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(probe, std::fs::Permissions::from_mode(0o755)).unwrap();
    config["settings"]["shellToolchainMounts"] = json!([tools.path()]);
    config["settings"]["shellToolchainPath"] = json!([tools.path()]);
    let mut policy: Value = serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
    policy["permissions"] = json!("full");
    let bytes = serde_json::to_vec(&policy).unwrap();
    std::fs::write(&f.policy, &bytes).unwrap();
    f.digest = digest(bytes);
    let host = f
        .open()
        .await
        .unwrap()
        .with_argentic(serde_json::from_value(config).unwrap())
        .unwrap();
    let run = start(&host).await;
    let publication = host
        .engine
        .flow030()
        .install_operator_test_hook("argentic.publication.intent");
    server
        .next()
        .await
        .tool("shell", json!({"command":"argentic-host-toolchain-probe || exit 1; printf sandboxed > output; printf built > /directories/1/build; cat /directories/2/memo; test ! -e /directories/2/private || exit 1; (printf forbidden > /directories/2/write) 2>/dev/null && exit 1; pwd"}));
    tokio::time::timeout(WAIT_FOR, publication.reached())
        .await
        .unwrap();
    assert!(!f.workspace.join("output").exists());
    assert!(!cache.join("build").exists());
    let system = &run.receipt.identity.system_start_id;
    let intents = host
        .read_argentic_publication_intents(system)
        .await
        .unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].planned_changes, 2);
    publication.release();
    let request = server.next().await;
    let messages = request.body["messages"].to_string();
    assert!(messages.contains("Exit status: 0") && messages.contains("/workspace"));
    assert!(messages.contains("host-toolchain"));
    assert!(
        messages.contains("Shared root is mounted") && !messages.contains("Forbidden root payload")
    );
    assert!(!shared.join("write").exists());
    assert_eq!(
        std::fs::read_to_string(cache.join("build")).unwrap(),
        "built"
    );
    assert_eq!(
        std::fs::read_to_string(f.workspace.join("output")).unwrap(),
        "sandboxed"
    );
    assert!(host
        .read_argentic_publication_intents(system)
        .await
        .unwrap()
        .is_empty());

    // Disconnect a native client while approval is open. The broker must
    // close the ticket and let the work continue with no upstream connection.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    request.tool(
        "shell",
        json!({"command":format!(
            "curl -sS --max-time 2 http://127.0.0.1:{port}/; sleep 2"
        )}),
    );
    let withdrawn = pending_ask(&host, &scope).await;
    let stored: String = tokio::time::timeout(WAIT_FOR, async {
        loop {
            let stored = sqlx::query_scalar(
                "SELECT resolution_json FROM engine_flow030_human_requests WHERE request_id=?",
            )
            .bind(&withdrawn.id)
            .fetch_one(&host.pool)
            .await
            .unwrap();
            if let Some(stored) = stored {
                break stored;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("The disconnected shell client left an open approval");
    let request = server.next().await;
    assert_eq!(
        serde_json::from_str::<Value>(&stored).unwrap()["withdrawn"],
        true
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );

    // Hold an approved connection until Stop. The target must see no connection
    // before the shared approval port authorizes this destination.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    request.tool(
        "shell",
        json!({"command":format!(
            r#"setsid bash -c 'trap "" TERM; kill -TERM "$$"; exec 9>detached.lock;
            flock -x 9 || exit 1; curl -sS --max-time 30 http://127.0.0.1:{port}/;
            exec sleep 120' & wait"#
        )}),
    );
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    let ask = pending_ask(&host, &scope).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    host.submit_person(HumanSubmission {
        answer_id: None,
        scope,
        request_id: ask.id,
        expected_revision: ask.revision,
        answer: api::HumanAnswer030::Decision {
            decision: "yes".into(),
            comment: String::new(),
        },
    })
    .await
    .unwrap();
    let (mut stream, _) = tokio::time::timeout(WAIT_FOR, listener.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(std::fs::read_dir(&staging).unwrap().count(), 3);
    let lock = std::fs::read_dir(&staging)
        .unwrap()
        .map(|entry| entry.unwrap().path().join("detached.lock"))
        .find(|path| path.is_file())
        .expect("detached child opened its witness file before connecting");
    let witness = std::fs::File::open(lock).unwrap();
    assert!(matches!(
        witness.try_lock_shared(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    host.stop(EngineStopRequest {
        request_id: "stop-shell".into(),
        system_start_id: run.receipt.identity.system_start_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "cancelled", "{state}");
    witness
        .try_lock_shared()
        .expect("detached child survived Stop");
    use tokio::io::AsyncReadExt;
    let mut request = Vec::new();
    tokio::time::timeout(WAIT_FOR, stream.read_to_end(&mut request))
        .await
        .expect("proxy connection did not close on Stop")
        .unwrap();
    assert_eq!(std::fs::read_dir(&staging).unwrap().count(), 0);
    let physical: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM engine_flow030_events WHERE
            json_extract(event_json,'$.kind.PhysicalEnded.evidence.descendants_joined')=1
            AND receipt_json IS NOT NULL",
    )
    .fetch_one(&host.pool)
    .await
    .unwrap();
    assert_eq!(physical, 1);
    close(&host).await;
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
mod shell_network_interactions {
    use super::*;
    use crate::persistence::public030::HumanScope030;
    use tokio::net::TcpListener;

    async fn fixture(server: &Server, plan_first: bool) -> (Fixture, Host, RetainedStart030) {
        let (mut doc, mut cfg) = reviewer_fixture(server);
        doc["agents"]["worker"]["permissions"] = json!({
            "preset":"full","reviewer":"model","rules":[
                {"action":"network","effect":"ask","match":"127.0.0.1"},
                {"action":"delegate","effect":"allow"}
            ]
        });
        if plan_first {
            doc["agents"]["worker"]["planFirst"] = json!("auto");
        }
        let mut f = Fixture::new(&doc.to_string());
        let mut policy: Value = serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
        policy["permissions"] = json!("full");
        let bytes = serde_json::to_vec(&policy).unwrap();
        std::fs::write(&f.policy, &bytes).unwrap();
        f.digest = digest(bytes);
        cfg["shellNetwork"] = json!("intercept");
        let host = f
            .open()
            .await
            .unwrap()
            .with_argentic(serde_json::from_value(cfg).unwrap())
            .unwrap();
        let run = start(&host).await;
        (f, host, run)
    }

    fn scope(run: &RetainedStart030) -> HumanScope030 {
        HumanScope030 {
            system_start_id: run.receipt.identity.system_start_id.clone(),
            source: run.capture.source.clone(),
        }
    }

    fn curl(request: Request, listener: &TcpListener) {
        let address = listener.local_addr().unwrap();
        request.tool(
            "shell",
            json!({"command":format!("curl -fsS --max-time 10 http://{address}/")}),
        );
    }

    #[tokio::test]
    async fn proxy_network_ask_respects_model_and_live_policy() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (verdict, require_person) in [("APPROVE", false), ("DENY", false), ("APPROVE", true)] {
            let mut server = Server::start().await;
            let (_f, host, run) = fixture(&server, false).await;
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            curl(server.next().await, &listener);
            let review = tokio::select! {
                request = server.next() => request,
                _ = listener.accept() => panic!("Connection before review"),
            };
            assert_eq!(review.body["model"], "reviewer", "{}", review.body);
            let context: Value =
                serde_json::from_str(review.body["messages"][1]["content"].as_str().unwrap())
                    .unwrap();
            let params = &context["action"]["nativeRequest"]["params"];
            assert_eq!(
                params["actions"],
                json!([{"action":"network","host":"127.0.0.1"}])
            );
            assert!(params["reviewArguments"].as_str().unwrap().contains("curl"));
            if require_person {
                host.policies.0.write().await.policy.permissions =
                    serde_json::from_value(json!({"preset":"full","reviewer":"person"})).unwrap();
            }
            send_text(review, &review_reply(verdict));
            let next = tokio::select! {
                request = server.next() => request,
                connection = listener.accept() => {
                    assert!(verdict == "APPROVE" && !require_person);
                    let (mut socket, _) = connection.unwrap();
                    let mut buf = [0; 1024];
                    assert!(socket.read(&mut buf).await.unwrap() > 0);
                    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nreviewed").await.unwrap();
                    server.next().await
                }
            };
            let expected = if verdict == "APPROVE" && !require_person {
                "reviewed"
            } else {
                "403"
            };
            assert!(
                next.body["messages"].to_string().contains(expected),
                "{}",
                next.body
            );
            submit_done(next);
            completed(&finish(&host, &run).await);
            close(&host).await;
        }
    }

    #[tokio::test]
    async fn proxy_network_escalation_waits_for_a_person() {
        for require_person in [false, true] {
            let mut server = Server::start().await;
            let (_f, host, run) = fixture(&server, false).await;
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let scope = scope(&run);
            let request = server.next().await;
            assert!(has_tool(&request, "shell"));
            if require_person {
                host.policies.0.write().await.policy.permissions =
                    serde_json::from_value(json!({"preset":"full","reviewer":"person"})).unwrap();
            }
            curl(request, &listener);
            if !require_person {
                let review = server.next().await;
                assert_eq!(review.body["model"], "reviewer");
                send_text(review, &review_reply("ESCALATE"));
            }
            let ask = tokio::select! {
                ask = pending_ask(&host, &scope) => ask,
                request = server.next() => panic!("Unexpected provider request: {}", request.body),
                _ = listener.accept() => panic!("Proxy connected before person approval"),
            };
            let facts: Value = serde_json::from_str(ask.flow_json.as_deref().unwrap()).unwrap();
            assert_eq!(facts["content"]["kind"], "actionApproval");
            let title = if require_person {
                "Connect to 127.0.0.1"
            } else {
                "Connect to 127.0.0.1 — Confirm the intended scope or destination"
            };
            assert_eq!(facts["content"]["title"], title);
            host.submit_person(HumanSubmission {
                answer_id: None,
                scope,
                request_id: ask.id,
                expected_revision: ask.revision,
                answer: api::HumanAnswer030::Decision {
                    decision: "no".into(),
                    comment: String::new(),
                },
            })
            .await
            .unwrap();
            let next = tokio::select! {
                request = server.next() => request,
                _ = listener.accept() => panic!("Proxy connected after person denial"),
            };
            assert_eq!(next.body["model"], "gpt-5.5");
            assert!(next.body["messages"].to_string().contains("403"));
            let decisions: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM engine_flow030_work_events
             WHERE decision_json IS NOT NULL
               AND (ticket_json -> 'input' ->> 'eventJson') ->> '$.event.kind' = 'reviewerDecision'",
        )
        .fetch_one(&host.pool)
        .await
        .unwrap();
            assert_eq!(decisions, i64::from(!require_person));
            submit_done(next);
            completed(&finish(&host, &run).await);
            close(&host).await;
        }
    }

    #[tokio::test]
    async fn plan_first_blocks_shell_before_any_proxy_approval() {
        let mut server = Server::start().await;
        let (_f, host, run) = fixture(&server, true).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        curl(server.next().await, &listener);
        let blocked = server.next().await;
        assert!(blocked.body["messages"]
            .to_string()
            .contains("Present a plan"));
        let scope = scope(&run);
        assert!(host.humans(scope, None).await.unwrap().requests.is_empty());
        send_plan(blocked, "Inspect the workspace");
        let planned = server.next().await;
        assert!(has_tool(&planned, "shell"));
        submit_done(planned);
        completed(&finish(&host, &run).await);
        close(&host).await;
    }

    #[tokio::test]
    async fn delegated_child_cannot_run_its_parents_network_enabled_shell() {
        let mut server = Server::start().await;
        let (_f, host, run) = fixture(&server, false).await;
        let parent = server.next().await;
        assert!(has_tool(&parent, "shell"));
        delegate_task(parent);
        let child = server.next().await;
        assert!(!has_tool(&child, "shell"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        curl(child, &listener);
        let refused = server.next().await;
        assert!(refused.body["messages"]
            .to_string()
            .contains("Shell tool is disabled"));
        assert!(host
            .humans(scope(&run), None)
            .await
            .unwrap()
            .requests
            .is_empty());
        send_text(refused, "Child finished.");
        submit_done(server.next().await);
        completed(&finish(&host, &run).await);
        close(&host).await;
    }
}

#[tokio::test]
async fn additional_directory_is_indexed_and_enforces_read_rules() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({
        "preset":"read-only","directories":{"../shared":"read"},"rules":[
            {"action":"read","effect":"deny","match":"../shared/hidden.txt"}
        ]
    });
    let mut f = Fixture::new(&doc.to_string());
    let extra = f.workspace.with_file_name("shared");
    std::fs::create_dir(&extra).unwrap();
    std::fs::write(extra.join("memo.txt"), "Additional root payload").unwrap();
    std::fs::write(extra.join("hidden.txt"), "Never sent to the provider").unwrap();
    let mut policy: Value = serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
    policy["permissions"] = json!({"preset":"workspace","directories":{"../shared":"read"}});
    let bytes = serde_json::to_vec(&policy).unwrap();
    std::fs::write(&f.policy, &bytes).unwrap();
    f.digest = digest(bytes);
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    server
        .next()
        .await
        .tool("read", json!({"root":1,"path":"memo.txt"}));
    let request = server.next().await;
    assert!(request.body["messages"]
        .to_string()
        .contains("Additional root payload"));
    request.tool("read", json!({"root":1,"path":"hidden.txt"}));
    let request = server.next().await;
    assert!(request.body["messages"].to_string().contains("denied"));
    assert!(!request.body["messages"]
        .to_string()
        .contains("Never sent to the provider"));
    request.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"done"}}}),
    );
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[cfg(unix)]
#[tokio::test]
async fn agent_mcp_stops_discovery_when_the_combined_catalogue_is_too_large() {
    agent_mcp_large_catalogue(550_000, false, None, false, None).await;
}

#[cfg(unix)]
#[tokio::test]
async fn agent_mcp_uses_a_large_admitted_catalogue_across_turns() {
    agent_mcp_large_catalogue(300_000, true, Some(false), false, None).await;
}

#[cfg(unix)]
#[tokio::test]
async fn agent_mcp_defers_a_large_admitted_catalogue_until_search() {
    agent_mcp_large_catalogue(300_000, true, Some(true), true, None).await;
}

#[cfg(unix)]
#[tokio::test]
async fn agent_mcp_automatically_defers_when_builtin_tools_and_prompt_fill_small_window() {
    // Three 1,400-byte descriptions fit in a quarter of an 8k window
    // on their own. The built-in tools and host prompt push it over.
    agent_mcp_large_catalogue(1_400, true, None, true, None).await;
}

#[cfg(unix)]
#[tokio::test]
async fn unused_shell_output_keeps_the_direct_mcp_catalogue_near_the_threshold() {
    if !completion::shell_available() {
        return;
    }
    // Measure the direct request first. Its system prompt includes the
    // platform's shell instructions and the temporary workspace path.
    const DESCRIPTION: usize = 2_950;
    let bytes = agent_mcp_large_catalogue(DESCRIPTION, true, None, false, Some(32_768))
        .await
        .unwrap();
    // One quarter of the window at three bytes per token. Charging even
    // the unused shell_output schema would defer the first case.
    let minimum = u32::try_from(bytes.div_ceil(3) * 4).unwrap();
    for (window, deferred) in [(minimum, false), (minimum - 1, true)] {
        agent_mcp_large_catalogue(DESCRIPTION, true, None, deferred, Some(window)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn deferred_mcp_search_uses_tool_definitions_on_messages_and_responses() {
    use crate::test_context::mcp::{Peer, REQUIREMENTS};

    for provider in [NativeProvider::Messages, NativeProvider::Responses] {
        let peer = Peer::start().await;
        let mut doc = document();
        let (mut server, mut config, _) = provider.server(&mut doc).await;
        config["deferMcpTools"] = json!(true);
        doc["projectFormat"] = json!("agsdl-project-1");
        doc["mcpServers"] = peer.servers();
        doc["secrets"] = json!({"file":"requirements.json"});
        let worker = &mut doc["agents"]["worker"];
        worker["mcpServers"] = json!(["first"]);
        worker["permissions"] = json!({"preset":"read-only","rules":[
            {"action":"mcp","match":"first/check","effect":"allow"}
        ]});
        let mut fixture = Fixture::new("");
        fixture.source = fixture.workspace.with_file_name("project");
        std::fs::create_dir(&fixture.source).unwrap();
        std::fs::write(fixture.source.join("agsdl.json"), doc.to_string()).unwrap();
        std::fs::write(fixture.source.join("requirements.json"), REQUIREMENTS).unwrap();
        let mut host = open(&fixture, false)
            .await
            .with_argentic(serde_json::from_value(config).unwrap())
            .unwrap();
        host.context = peer.configure(host.context);
        let run = start(&host).await;
        let has_native_tool = |request: &Request, name: &str| {
            request.body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["name"] == name)
        };
        let initial = server.next().await;
        assert!(has_native_tool(&initial, "mcp_search"));
        assert!(!has_native_tool(&initial, "mcp__first__check"));
        provider.tool(initial, "mcp_search", json!({"query":"first/check"}));
        let selected = server.next().await;
        assert!(has_native_tool(&selected, "mcp__first__check"));
        provider.tool(
            selected,
            "mcp__first__check",
            json!({"value":"MCP round trip"}),
        );
        let reply = server.next().await;
        let history_field = match provider {
            NativeProvider::Messages => "messages",
            NativeProvider::Responses => "input",
        };
        assert!(reply.body[history_field]
            .as_array()
            .unwrap()
            .last()
            .unwrap()
            .to_string()
            .contains("MCP round trip"));
        assert_eq!(peer.calls(), [("first".into(), "check".into())]);
        provider.tool(
            reply,
            "agsdl_submit_result",
            json!({"results":{"report":{"body":"done"}}}),
        );
        completed(&finish(&host, &run).await);
        close(&host).await;
    }
}

#[cfg(unix)]
async fn agent_mcp_large_catalogue(
    description_bytes: usize,
    fits: bool,
    defer_setting: Option<bool>,
    deferred: bool,
    shell_window: Option<u32>,
) -> Option<usize> {
    use axum::response::IntoResponse;
    use std::sync::Mutex;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mcp_requests = Arc::new(Mutex::new(Vec::new()));
    let record = mcp_requests.clone();
    let router = axum::Router::new().route(
        "/{server}",
        axum::routing::post(move |axum::extract::Path(server): axum::extract::Path<String>, axum::Json(request): axum::Json<Value>| {
            let record = record.clone();
            async move {
            let method = request["method"].as_str().unwrap();
            record.lock().unwrap().push((server, method.to_owned()));
            let result = match method {
                "initialize" => json!({"protocolVersion":"2025-03-26","capabilities":{"tools":{}}}),
                "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
                "tools/list" => json!({"tools":[{
                    "name":"check","description":"a".repeat(description_bytes),"inputSchema":{"type":"object"}
                }]}),
                "tools/call" => {
                    assert_eq!(request["params"]["name"], "check");
                    json!({"content":[{"type":"text","text":"MCP check complete"}]})
                }
                method => panic!("unexpected MCP request {method}"),
            };
            axum::Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result})).into_response()
            }
        }),
    );
    let upstream = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut chat = Server::start().await;
    let mut doc = document();
    doc["mcpServers"] = json!({
        "first":{"url":format!("http://{address}/first")},
        "second":{"url":format!("http://{address}/second")},
        "third":{"url":format!("http://{address}/third")}
    });
    doc["agents"]["worker"]["planFirst"] = json!("auto");
    doc["agents"]["worker"]["mcpServers"] = json!(["first", "second", "third"]);
    let preset = if shell_window.is_some() {
        "workspace"
    } else {
        "read-only"
    };
    doc["agents"]["worker"]["permissions"] = json!({"preset":preset,"rules":[
        {"action":"mcp","match":"*/check","effect":"allow"}
    ]});
    let f = Fixture::new(&doc.to_string());
    let mut provider = config(&chat.base_url, None);
    if let Some(defer) = defer_setting {
        provider["deferMcpTools"] = json!(defer);
    } else {
        provider["providers"]["local"]["contextWindowTokens"] = json!(shell_window.unwrap_or(8192));
    }
    let mut host = open(&f, false)
        .await
        .with_argentic(serde_json::from_value(provider).unwrap())
        .unwrap();
    let admitted = Arc::new(Mutex::new(Vec::new()));
    let log = admitted.clone();
    host.context = host
        .context
        .with_mcp_http(Arc::new(move |_, server, _, _, _| {
            log.lock().unwrap().push(server.to_owned());
            Some(Default::default())
        }));
    let run = start(&host).await;
    let initial = chat.next().await;
    let measure = |request: &Request| serde_json::to_vec(&request.body).unwrap().len();
    let mut bytes = vec![measure(&initial)];
    assert!(!has_tool(&initial, "mcp__first__check"));
    assert!(!has_tool(&initial, "mcp_search"));
    assert!(admitted.lock().unwrap().is_empty());
    initial.tool("mcp__first__check", json!({}));
    let blocked = chat.next().await;
    bytes.push(measure(&blocked));
    assert!(blocked.body["messages"]
        .to_string()
        .contains("Present a plan"));
    assert!(admitted.lock().unwrap().is_empty());
    send_plan(blocked, "Check both servers");
    let mut direct_bytes = None;
    if fits {
        let equipped = chat.next().await;
        bytes.push(measure(&equipped));
        if shell_window.is_some() {
            assert!(has_tool(&equipped, "shell"));
            assert!(!has_tool(&equipped, "shell_output"));
        }
        let callable = if deferred {
            assert!(has_tool(&equipped, "mcp_search"));
            assert!(!has_tool(&equipped, "mcp__second__check"));
            equipped.tool("mcp_search", json!({"query":"second/check"}));
            let selected = chat.next().await;
            bytes.push(measure(&selected));
            assert!(has_tool(&selected, "mcp__second__check"));
            assert!(!has_tool(&selected, "mcp__first__check"));
            assert!(!has_tool(&selected, "mcp__third__check"));
            selected
        } else {
            for server in ["first", "second", "third"] {
                assert!(has_tool(&equipped, &format!("mcp__{server}__check")));
            }
            let system = equipped.body["messages"][0]["content"].as_str().unwrap();
            direct_bytes = Some(system.len() + estimated_chat_tool_bytes(&equipped.body));
            equipped
        };
        let tool_bytes = callable.body["tools"].to_string().len();
        if deferred {
            assert!(tool_bytes < 10_000);
        } else {
            assert!(tool_bytes >= 3 * description_bytes);
        }
        callable.tool("mcp__second__check", json!({}));
        let result = chat.next().await;
        bytes.push(measure(&result));
        assert!(result.body["messages"]
            .to_string()
            .contains("MCP check complete"));
        assert_eq!(result.body["tools"].to_string().len(), tool_bytes);
        {
            let effects = mcp_requests.lock().unwrap();
            let lists = effects
                .iter()
                .filter(|(_, method)| method == "tools/list")
                .count();
            let calls: Vec<_> = effects
                .iter()
                .filter(|(_, method)| method == "tools/call")
                .map(|(server, _)| server.as_str())
                .collect();
            assert_eq!(calls, ["second"]);
            assert_eq!(lists, if deferred { 5 } else { 3 });
            let total: usize = bytes.iter().sum();
            println!("admitted MCP catalogue: deferred={deferred}, {tool_bytes} tool bytes after selection, {total} provider bytes over {} requests, {lists} MCP listings, one MCP call", bytes.len());
        }
        submit_done(result);
        completed(&finish(&host, &run).await);
        assert_eq!(*admitted.lock().unwrap(), ["first", "second", "third"]);
    } else {
        assert_eq!(finish(&host, &run).await["verdict"], "failed");
        assert_eq!(*admitted.lock().unwrap(), ["first", "second"]);
    }
    close(&host).await;
    upstream.abort();
    direct_bytes
}

#[cfg(unix)]
#[tokio::test]
async fn provider_credential_in_mcp_arguments_never_reaches_approval_or_upstream() {
    use crate::test_context::mcp::{Peer, REQUIREMENTS};
    const KEY_ENV: &str = "CARGO_PKG_DESCRIPTION";
    let credential = std::env::var(KEY_ENV).unwrap();
    for tool in ["check", "approve"] {
        let peer = Peer::start().await;
        let mut server = Server::start().await;
        let mut doc = document();
        doc["projectFormat"] = json!("agsdl-project-1");
        doc["mcpServers"] = peer.servers();
        doc["secrets"] = json!({"file":"requirements.json"});
        let worker = &mut doc["agents"]["worker"];
        worker["mcpServers"] = json!(["first"]);
        worker["permissions"] = json!({"preset":"read-only", "reviewer":"person", "rules":[
            {"action":"mcp","match":"first/check","effect":"allow"},
            {"action":"mcp","match":"first/approve","effect":"ask"}
        ]});
        let mut f = Fixture::new("");
        f.source = f.workspace.with_file_name("project");
        std::fs::create_dir(&f.source).unwrap();
        std::fs::write(f.source.join("agsdl.json"), doc.to_string()).unwrap();
        std::fs::write(f.source.join("requirements.json"), REQUIREMENTS).unwrap();
        let mut host = open(&f, false)
            .await
            .with_argentic(server.config(Some(KEY_ENV)))
            .unwrap();
        host.context = peer.configure(host.context);
        let run = start(&host).await;
        let request = server.next().await;
        let alias = format!("mcp__first__{tool}");
        assert!(has_tool(&request, &alias));
        let arguments = if tool == "check" {
            json!({"nested":[{"value":credential}]}).to_string()
        } else {
            // Keep the first letter JSON-escaped inside the arguments string.
            let quoted = json!(credential).to_string();
            format!(
                r#"{{"nested":[{{"value":"\u{:04x}{}}}]}}"#,
                quoted.as_bytes()[1],
                &quoted[2..]
            )
        };
        assert_eq!(
            serde_json::from_str::<Value>(&arguments).unwrap()["nested"][0]["value"],
            credential
        );
        let call = json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,
            "id":"mcp","function":{"name":alias,"arguments":arguments}}]},
            "finish_reason":"tool_calls"}]});
        request.send(
            StatusCode::OK,
            format!("data: {call}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        );

        let next = server.next().await;
        let messages = next.body["messages"].to_string();
        assert!(messages.contains("Tool arguments contain a configured provider credential"));
        assert!(!messages.contains(&credential));
        assert!(peer.calls().is_empty());
        let asks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM engine_flow030_human_requests")
            .fetch_one(&host.pool)
            .await
            .unwrap();
        assert_eq!(asks, 0);
        submit_done(next);
        completed(&finish(&host, &run).await);
        close(&host).await;
        let bytes = std::fs::read(f.data.join("engine.sqlite")).unwrap();
        assert!(!bytes
            .windows(credential.len())
            .any(|window| window == credential.as_bytes()));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn argentic_mcp_checks_project_revocation_between_provider_requests() {
    mcp_project_policy_change("deny", false, ApprovalScenario::Stable).await;
}

#[cfg(unix)]
#[tokio::test]
async fn argentic_mcp_waits_for_approval_when_project_policy_changes_to_ask() {
    for deferred in [false, true] {
        mcp_project_policy_change("ask", deferred, ApprovalScenario::Stable).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn deferred_mcp_recovers_from_a_changed_catalogue_and_checks_revocation() {
    mcp_project_policy_change("deny", true, ApprovalScenario::Stable).await;
}

#[cfg(unix)]
#[tokio::test]
async fn deferred_mcp_approval_refuses_a_schema_changed_while_waiting() {
    mcp_project_policy_change("ask", true, ApprovalScenario::ChangedSchema).await;
}

#[cfg(unix)]
#[tokio::test]
async fn deferred_mcp_stop_cancels_the_listing_after_approval() {
    mcp_project_policy_change("ask", true, ApprovalScenario::StopDuringListing).await;
}

#[cfg(unix)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum ApprovalScenario {
    Stable,
    ChangedSchema,
    StopDuringListing,
}

#[cfg(unix)]
async fn mcp_project_policy_change(effect: &str, deferred: bool, scenario: ApprovalScenario) {
    use crate::test_context::mcp::{Peer, REQUIREMENTS};

    let peer = Peer::start().await;
    let mut server = Server::start().await;
    let mut doc = document();
    doc["projectFormat"] = json!("agsdl-project-1");
    doc["mcpServers"] = peer.servers();
    doc["secrets"] = json!({"file":"requirements.json"});
    let worker = &mut doc["agents"]["worker"];
    worker["mcpServers"] = json!(["first", "second"]);
    let reviewer = if scenario == ApprovalScenario::ChangedSchema {
        "model"
    } else {
        "person"
    };
    worker["permissions"] = json!({"preset":"read-only","reviewer":reviewer,"rules":[
        {"action":"mcp","match":"*/check","effect":"allow"}
    ]});
    let mut f = Fixture::new("");
    f.source = f.workspace.with_file_name("project");
    std::fs::create_dir(&f.source).unwrap();
    std::fs::write(f.source.join("agsdl.json"), doc.to_string()).unwrap();
    std::fs::write(f.source.join("requirements.json"), REQUIREMENTS).unwrap();
    let mut host = open(&f, false).await;
    // Keep the host ceiling and the broker's standalone input policy fixed.
    let (context, policy) = crate::test_context::context_with_policy(f.data.clone());
    policy.workspace().await;
    host.context = peer.configure(context);
    let mut provider = config(&server.base_url, None);
    if deferred {
        provider["deferMcpTools"] = json!(true);
    }
    if reviewer == "model" {
        provider["reviewerModel"] = json!("local/gpt-5.5#fixture");
    }
    let host = host
        .with_argentic(serde_json::from_value(provider).unwrap())
        .unwrap();
    let ceiling_fingerprint = host
        .context
        .lock_agsdl_host_permissions()
        .await
        .unwrap()
        .fingerprint()
        .to_owned();
    let run = start(&host).await;

    let first = server.next().await;
    let first = if deferred {
        assert!(has_tool(&first, "mcp_search"));
        assert!(!has_tool(&first, "mcp__first__check"));
        first.tool("mcp__first__check", json!({}));
        let denied = server.next().await;
        assert!(denied.body["messages"]
            .to_string()
            .contains("Search for this MCP tool"));
        assert!(peer.calls().is_empty());
        denied.tool("mcp_search", json!({"query":"first/check"}));
        let selected = server.next().await;
        assert!(has_tool(&selected, "mcp__first__check"));
        assert!(!has_tool(&selected, "mcp__second__check"));
        if effect == "deny" {
            let changed = json!({"name":"check","inputSchema":{"type":"object","properties":{"value":{"type":"string"}}}});
            peer.set_tools("first", vec![changed.clone()]);
            selected.tool("mcp__first__check", json!({"value":"stale schema"}));
            let rejected = server.next().await;
            assert!(!has_tool(&rejected, "mcp__first__check"));
            assert!(rejected.body["messages"]
                .to_string()
                .contains("catalogue changed"));
            assert!(peer.calls().is_empty());
            rejected.tool("mcp_search", json!({"query":"first/check"}));
            let new_schema = server.next().await;
            assert!(new_schema.body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| {
                    tool["function"]["name"] == "mcp__first__check"
                        && tool["function"]["parameters"]["properties"]["value"]["type"] == "string"
                }));
            peer.set_tools("first", vec![]);
            new_schema.tool("mcp__first__check", json!({"value":"removed"}));
            let removed = server.next().await;
            assert!(!has_tool(&removed, "mcp__first__check"));
            assert!(peer.calls().is_empty());
            peer.set_tools("first", vec![changed]);
            removed.tool("mcp_search", json!({"query":"first/check"}));
            server.next().await
        } else {
            selected
        }
    } else {
        assert!(has_tool(&first, "mcp__second__check"));
        first
    };
    assert!(has_tool(&first, "mcp__first__check"));
    first.tool("mcp__first__check", json!({"value":"first result"}));
    let second = server.next().await;
    assert!(second.body["messages"].to_string().contains("first result"));
    let first_call = ("first".into(), "check".into());
    assert_eq!(peer.calls(), std::slice::from_ref(&first_call));

    let second = if deferred {
        second.tool("mcp_search", json!({"query":"second/check"}));
        server.next().await
    } else {
        second
    };

    tokio::time::timeout(WAIT_FOR, policy.set_project(serde_json::from_value(json!({
        "preset":"workspace","rules":[{"action":"mcp","match":"second/check","effect":effect}]
    })).unwrap())).await.expect("project policy update blocked between provider requests");
    assert_eq!(
        host.context
            .lock_agsdl_host_permissions()
            .await
            .unwrap()
            .fingerprint(),
        ceiling_fingerprint
    );
    assert!(has_tool(&second, "mcp__second__check"));
    second.tool("mcp__second__check", json!({"value":"second result"}));

    let first_approval = if effect == "ask" {
        if reviewer == "model" {
            send_text(server.next().await, &review_reply("ESCALATE"));
        }
        let scope = persistence::public030::HumanScope030 {
            system_start_id: run.receipt.identity.system_start_id.clone(),
            source: run.capture.source.clone(),
        };
        let ask = pending_ask(&host, &scope).await;
        assert_eq!(peer.calls(), std::slice::from_ref(&first_call));
        if scenario == ApprovalScenario::ChangedSchema {
            peer.set_tools(
                "second",
                vec![json!({"name":"check","inputSchema":{
                    "type":"object","properties":{"value":{"type":"string"}}
                }})],
            );
        }
        let stalled = (scenario == ApprovalScenario::StopDuringListing)
            .then(|| peer.stall_next_tool_listing("second"));
        host.submit_person(HumanSubmission {
            answer_id: None,
            scope: scope.clone(),
            request_id: ask.id.clone(),
            expected_revision: ask.revision,
            answer: api::HumanAnswer030::Decision {
                decision: "yes".into(),
                comment: String::new(),
            },
        })
        .await
        .unwrap();
        if let Some(stalled) = stalled {
            tokio::time::timeout(WAIT_FOR, stalled)
                .await
                .unwrap()
                .unwrap();
            let finished = tokio::time::timeout(Duration::from_secs(4), async {
                host.stop(EngineStopRequest {
                    request_id: "stop-during-mcp-approval-listing".into(),
                    system_start_id: scope.system_start_id.clone(),
                    activation_id: None,
                })
                .await
                .unwrap();
                finish(&host, &run).await
            })
            .await
            .expect("Stop must finish before the pending MCP catalogue request times out");
            assert_eq!(finished["verdict"], "cancelled");
            assert_eq!(peer.calls(), [first_call]);
            assert!(host
                .humans(scope, None)
                .await
                .unwrap()
                .requests
                .iter()
                .all(|request| request.status != "open"));
            close(&host).await;
            return;
        }
        Some((scope, ask.id))
    } else {
        None
    };

    let next = server.next().await;
    let next = if scenario == ApprovalScenario::ChangedSchema {
        assert_eq!(peer.calls(), std::slice::from_ref(&first_call));
        assert!(next.body["messages"]
            .to_string()
            .contains("catalogue changed"));
        assert!(!has_tool(&next, "mcp__second__check"));
        let (scope, first_approval) = first_approval.unwrap();
        let delivery: String = sqlx::query_scalar(
            "SELECT delivery FROM engine_flow030_human_requests WHERE request_id=?",
        )
        .bind(&first_approval)
        .fetch_one(&host.pool)
        .await
        .unwrap();
        assert_eq!(delivery, "acknowledged");
        next.tool("mcp_search", json!({"query":"second/check"}));
        let selected = server.next().await;
        assert!(has_tool(&selected, "mcp__second__check"));
        selected.tool("mcp__second__check", json!({"value":"second result"}));
        send_text(server.next().await, &review_reply("ESCALATE"));
        let ask = pending_ask(&host, &scope).await;
        assert_ne!(first_approval, ask.id);
        assert_eq!(peer.calls(), std::slice::from_ref(&first_call));
        host.submit_person(HumanSubmission {
            answer_id: None,
            scope,
            request_id: ask.id,
            expected_revision: ask.revision,
            answer: api::HumanAnswer030::Decision {
                decision: "yes".into(),
                comment: String::new(),
            },
        })
        .await
        .unwrap();
        server.next().await
    } else {
        next
    };
    let messages = next.body["messages"].as_array().unwrap();
    let tool_result = messages
        .iter()
        .rev()
        .find(|message| message["role"] == "tool")
        .unwrap();
    if effect == "ask" {
        assert!(tool_result.to_string().contains("second result"));
        assert_eq!(
            peer.calls(),
            [first_call, ("second".into(), "check".into())]
        );
    } else {
        assert!(
            tool_result
                .to_string()
                .contains("MCP call denied, cancelled or unavailable"),
            "{tool_result}"
        );
        assert_eq!(peer.calls(), [first_call]);
    }
    let next = if deferred && effect == "deny" {
        next.tool("mcp_search", json!({"query":"second/check"}));
        let filtered = server.next().await;
        assert!(!has_tool(&filtered, "mcp__second__check"));
        filtered
    } else {
        next
    };
    submit_done(next);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[cfg(unix)]
#[tokio::test]
async fn restart_fences_an_unconfirmed_remote_mcp_effect() {
    use crate::test_context::mcp::{self, Peer, REQUIREMENTS};

    const ROOT: &str = "ARGENTIC_MCP_CRASH_ROOT";
    const PROVIDER: &str = "ARGENTIC_MCP_CRASH_PROVIDER";
    const PEER: &str = "ARGENTIC_MCP_CRASH_PEER";
    const BOUNDARY: &str = "ARGENTIC_MCP_CRASH_BOUNDARY";
    const READY: &str = "mcp-dispatch-ready";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = PathBuf::from(root);
        let policy = root.join("policy.json");
        let mut host = Host::open_with_options(crate::standalone::HostOptions {
            data: &root.join("data"),
            workspace: &root.join("workspace"),
            source: &root.join("project"),
            policy: &policy,
            approved_sha256: &digest(std::fs::read(&policy).unwrap()),
        })
        .await
        .unwrap()
        .with_argentic(
            serde_json::from_value(config(&std::env::var(PROVIDER).unwrap(), None)).unwrap(),
        )
        .unwrap()
        .with_argentic_session_checkpoints();
        host.context =
            Peer::configure_at(std::env::var(PEER).unwrap().parse().unwrap(), host.context);
        let hook = match std::env::var(BOUNDARY).unwrap().as_str() {
            "before" => Some("mcp.dispatch.before"),
            "schema" => Some("mcp.dispatch.schema"),
            "intent" => Some("mcp.dispatch.intent"),
            "after" => None,
            other => panic!("unexpected crash boundary: {other}"),
        }
        .map(|point| host.engine.flow030().install_operator_test_hook(point));
        start(&host).await;
        if let Some(hook) = hook {
            tokio::time::timeout(WAIT_FOR, hook.reached())
                .await
                .unwrap();
            std::fs::write(root.join(READY), []).unwrap();
        }
        std::future::pending::<()>().await;
        return;
    }

    for (boundary, recorded, delivered) in [
        ("before", false, false),
        ("schema", false, false),
        ("intent", true, false),
        ("after", true, true),
    ] {
        let peer = Peer::start().await;
        let mut server = Server::start().await;
        let mut doc = document();
        doc["projectFormat"] = json!("agsdl-project-1");
        doc["mcpServers"] = peer.servers();
        doc["secrets"] = json!({"file":"requirements.json"});
        doc["agents"]["worker"]["mcpServers"] = json!(["first"]);
        doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only","rules":[
            {"action":"mcp","match":"first/blocked","effect":"allow"}
        ]});
        doc["flow"] = json!({"entry":"one","steps":{
            "one":{"type":"agent","agent":"worker","prompt":"Submit the first result","next":"two"},
            "two":{"type":"agent","agent":"worker","prompt":"Call the remote tool","next":[]}
        }});
        let mut fixture = Fixture::new("");
        fixture.source = fixture._temp.path().join("project");
        std::fs::create_dir(&fixture.source).unwrap();
        std::fs::write(fixture.source.join("agsdl.json"), doc.to_string()).unwrap();
        std::fs::write(fixture.source.join("requirements.json"), REQUIREMENTS).unwrap();
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "standalone::tests::argentic_tests::restart_fences_an_unconfirmed_remote_mcp_effect",
        ])
        .env(ROOT, fixture._temp.path())
        .env(PROVIDER, &server.base_url)
        .env(PEER, peer.addr.to_string())
        .env(BOUNDARY, boundary)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
        let initial = server.next().await;
        let initial_bytes = serde_json::to_vec(&initial.body).unwrap().len();
        submit_done(initial);
        let request = server.next().await;
        let second_bytes = serde_json::to_vec(&request.body).unwrap().len();
        assert!(request.body["messages"]
            .to_string()
            .contains("Submit the first result"));
        request.tool("mcp__first__blocked", json!({}));
        // The hook parks before sending. The peer records the effect before parking without a reply.
        tokio::select! {
            _ = until(async || {
                if delivered {
                    !peer.calls().is_empty()
                } else {
                    fixture._temp.path().join(READY).exists()
                }
            }) => {}
            status = child.wait() => panic!("host exited before the {boundary} crash boundary: {status:?}"),
        }
        let effect = [("first".into(), "blocked".into())];
        let expected_effects = &effect[..usize::from(delivered)];
        assert_eq!(peer.calls(), expected_effects);
        child.kill().await.unwrap();

        let mut host = open(&fixture, false)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        host.context = peer.configure(host.context);
        let capture: String = sqlx::query_scalar(
            "SELECT capture_json FROM engine_start030_requests WHERE request_id='start'",
        )
        .fetch_one(&host.pool)
        .await
        .unwrap();
        let capture: StartCapture030 = serde_json::from_str(&capture).unwrap();
        let system_id = &capture.identity.system_start_id;
        let projection = host
            .projection(
                api::RuntimeProjectionQuery030 {
                    system_start_id: system_id.clone(),
                    source: capture.source.clone(),
                    snapshot_id: None,
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(projection.verdict.as_deref(), Some("interrupted"));
        assert!(projection.termination_uncertain);
        assert!(host.active_runs().await.unwrap().is_empty());

        let checkpoints: Vec<String> = sqlx::query_scalar(
            "SELECT activation_id FROM engine_argentic_session_checkpoints WHERE system_id=?",
        )
        .bind(system_id)
        .fetch_all(&host.pool)
        .await
        .unwrap();
        assert_eq!(checkpoints.len(), 1);
        let activation_id = &checkpoints[0];
        let intents = host.read_agent_mcp_http_intents(system_id).await.unwrap();
        assert_eq!(intents.len(), usize::from(recorded), "{boundary}");
        if let Some(intent) = intents.first() {
            assert_ne!(intent.activation_id, *activation_id);
            assert!(uuid::Uuid::parse_str(&intent.attempt_id).is_ok());
        }
        assert_eq!(
            host.read_argentic_session_checkpoint(system_id, activation_id)
                .await
                .unwrap_err()
                .code,
            "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE"
        );
        let mut resume_entry = entry().unwrap();
        resume_entry.delivery_id = "after-mcp-crash".into();
        let error = host
            .start_with_argentic_session_checkpoint(
                "resume-after-mcp-crash".into(),
                Some(resume_entry),
                &opt_in(),
                ArgenticSessionCheckpoint {
                    system_start_id: system_id.clone(),
                    activation_id: activation_id.clone(),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE");
        assert_eq!(host.runs().await.unwrap().len(), 1);
        assert_eq!(peer.calls(), expected_effects);
        close(&host).await;
        mcp::assert_no_secrets(&fixture.data.join("engine.sqlite"));
        println!(
            "MCP crash {boundary}: peerEffects={} intents={} responseReceived=false terminationUncertain=true resumed=false providerBytes={initial_bytes},{second_bytes}",
        expected_effects.len(),
        intents.len(),
    );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn sqlite_full_refuses_first_mcp_dispatch_and_preserves_prior_work() {
    use crate::test_context::mcp::{self, Peer, REQUIREMENTS};

    async fn page_quota(pool: &SqlitePool, restore: Option<i64>) -> (i64, i64) {
        // SQLite's page limit applies to the connection. Hold every pool
        // slot until the same limit has been applied to all of them.
        let mut connections = Vec::new();
        for _ in 0..pool.options().get_max_connections() {
            connections.push(
                tokio::time::timeout(WAIT_FOR, pool.acquire())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        let first = &mut *connections[0];
        let before: i64 = sqlx::query_scalar("PRAGMA max_page_count")
            .fetch_one(&mut *first)
            .await
            .unwrap();
        let limit = if let Some(restore) = restore {
            restore
        } else {
            sqlx::query("VACUUM").execute(&mut *first).await.unwrap();
            let free: i64 = sqlx::query_scalar("PRAGMA freelist_count")
                .fetch_one(&mut *first)
                .await
                .unwrap();
            assert_eq!(free, 0);
            sqlx::query_scalar("PRAGMA page_count")
                .fetch_one(&mut *first)
                .await
                .unwrap()
        };
        for connection in &mut connections {
            let actual: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "PRAGMA max_page_count={limit}"
            )))
            .fetch_one(&mut **connection)
            .await
            .unwrap();
            assert_eq!(actual, limit);
        }
        (before, limit)
    }

    let peer = Peer::start().await;
    let mut server = Server::start().await;
    let mut doc = document();
    doc["projectFormat"] = json!("agsdl-project-1");
    doc["mcpServers"] = peer.servers();
    doc["secrets"] = json!({"file":"requirements.json"});
    let worker = &mut doc["agents"]["worker"];
    worker["mcpServers"] = json!(["first"]);
    worker["permissions"] = json!({"preset":"read-only","rules":[
        {"action":"mcp","match":"first/check","effect":"allow"}
    ]});
    doc["flow"]["steps"]["read"]
        .as_object_mut()
        .unwrap()
        .remove("instance");
    let mut fixture = Fixture::new("");
    fixture.source = fixture._temp.path().join("project");
    std::fs::create_dir(&fixture.source).unwrap();
    std::fs::write(fixture.source.join("agsdl.json"), doc.to_string()).unwrap();
    std::fs::write(fixture.source.join("requirements.json"), REQUIREMENTS).unwrap();
    let mut host = open(&fixture, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_argentic_session_checkpoints();
    host.context = peer.configure(host.context);
    let seed = start(&host).await;
    server.next().await.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"prior durable result"}}}),
    );
    let state = finish(&host, &seed).await;
    let seed_id = &seed.receipt.identity.system_start_id;
    let activation_id = state["activations"][0]["id"].as_str().unwrap();
    let expected = host
        .read_argentic_session_checkpoint(seed_id, activation_id)
        .await
        .unwrap();
    assert!(serde_json::to_string(&expected)
        .unwrap()
        .contains("prior durable result"));

    let mut delivery = entry().unwrap();
    delivery.delivery_id = "quota-entry".into();
    let run = host
        .start_with_harnesses("quota".into(), Some(delivery), &opt_in())
        .await
        .unwrap();
    let request = server.next().await;
    let call_bytes = serde_json::to_vec(&request.body).unwrap().len();
    let hook = host
        .engine
        .flow030()
        .install_operator_test_hook("mcp.dispatch.before");
    request.tool("mcp__first__check", json!({"value":"quota failure"}));
    tokio::time::timeout(WAIT_FOR, hook.reached())
        .await
        .unwrap();
    // Force page allocation on any intent insert, even if its own row would
    // fit on the first page of the pre-provisioned migration table.
    sqlx::raw_sql(
        "CREATE TABLE intent_pressure(bytes BLOB);
         CREATE TRIGGER exhaust_intent_quota AFTER INSERT ON engine_flow030_agent_mcp_http_intents
         BEGIN INSERT INTO intent_pressure VALUES(zeroblob(1048576)); END;",
    )
    .execute(&host.pool)
    .await
    .unwrap();
    let (original_quota, quota) = page_quota(&host.pool, None).await;
    let error = sqlx::query("INSERT INTO intent_pressure VALUES(zeroblob(1048576))")
        .execute(&host.pool)
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("13")
    );
    hook.release();
    let request = server.next().await;
    let failure_bytes = serde_json::to_vec(&request.body).unwrap().len();
    assert!(request.body["messages"]
        .to_string()
        .contains("MCP call denied, cancelled or unavailable"));
    assert!(peer.calls().is_empty());
    assert!(host
        .read_agent_mcp_http_intents(&run.receipt.identity.system_start_id)
        .await
        .unwrap()
        .is_empty());

    page_quota(&host.pool, Some(original_quota)).await;
    sqlx::raw_sql("DROP TRIGGER exhaust_intent_quota; DROP TABLE intent_pressure;")
        .execute(&host.pool)
        .await
        .unwrap();
    submit_done(request);
    assert_eq!(finish(&host, &run).await["verdict"], "succeeded");
    close(&host).await;
    drop(host);

    let mut reopened = open(&fixture, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    reopened.context = peer.configure(reopened.context);
    assert_eq!(
        sqlx::query_scalar::<_, String>("PRAGMA quick_check")
            .fetch_one(&reopened.pool)
            .await
            .unwrap(),
        "ok"
    );
    assert_eq!(
        reopened
            .read_argentic_session_checkpoint(seed_id, activation_id)
            .await
            .unwrap(),
        expected
    );
    let mut delivery = entry().unwrap();
    delivery.delivery_id = "reopened-entry".into();
    let next = reopened
        .start_with_harnesses("reopened".into(), Some(delivery), &opt_in())
        .await
        .unwrap();
    server
        .next()
        .await
        .tool("mcp__first__check", json!({"value":"after quota"}));
    let request = server.next().await;
    assert!(request.body["messages"].to_string().contains("after quota"));
    assert_eq!(peer.calls(), [("first".into(), "check".into())]);
    assert!(reopened
        .read_agent_mcp_http_intents(&next.receipt.identity.system_start_id)
        .await
        .unwrap()
        .is_empty());
    submit_done(request);
    assert_eq!(finish(&reopened, &next).await["verdict"], "succeeded");
    close(&reopened).await;
    mcp::assert_no_secrets(&fixture.data.join("engine.sqlite"));
    println!("MCP SQLite full: sqliteCode=13 pageQuota={quota} effectsUnderQuota=0 effectsAfterReopen=1 priorCheckpointPreserved=true providerBytes={call_bytes},{failure_bytes}");
}

#[cfg(unix)]
#[tokio::test]
async fn model_review_binds_mcp_delivery_to_the_current_tool_and_policy() {
    use crate::test_context::mcp::{Peer, REQUIREMENTS};
    for (deferred, verdict, change, allowed) in [
        (false, "APPROVE", "none", true),
        (true, "APPROVE", "none", true),
        (false, "DENY", "none", false),
        (true, "ESCALATE", "none", false),
        (true, "APPROVE", "schema", false),
        (false, "APPROVE", "schema", false),
        (false, "APPROVE", "person", false),
        (true, "APPROVE", "deny", false),
    ] {
        let peer = Peer::start().await;
        let mut server = Server::start().await;
        let (mut doc, mut cfg) = reviewer_fixture(&server);
        doc["projectFormat"] = json!("agsdl-project-1");
        doc["mcpServers"] = peer.servers();
        doc["secrets"] = json!({"file":"requirements.json"});
        let worker = &mut doc["agents"]["worker"];
        worker["mcpServers"] = json!(["first"]);
        worker["permissions"] = json!({"preset":"read-only", "reviewer":"model", "rules":[
            {"action":"mcp", "match":"first/check", "effect":"ask"}
        ]});
        cfg["personReviewAvailable"] = json!(false);
        cfg["deferMcpTools"] = json!(deferred);
        let mut f = Fixture::new("");
        f.source = f.workspace.with_file_name("project");
        std::fs::create_dir(&f.source).unwrap();
        std::fs::write(f.source.join("agsdl.json"), doc.to_string()).unwrap();
        std::fs::write(f.source.join("requirements.json"), REQUIREMENTS).unwrap();
        let mut host = open(&f, false).await;
        let (context, project) = crate::test_context::context_with_policy(f.data.clone());
        project.workspace().await;
        host.context = peer.configure(context);
        let host = host
            .with_argentic(serde_json::from_value(cfg).unwrap())
            .unwrap();
        let run = start(&host).await;
        if deferred {
            server
                .next()
                .await
                .tool("mcp_search", json!({"query":"first/check"}));
        }
        let call = server.next().await;
        assert!(has_tool(&call, "mcp__first__check"));
        call.tool("mcp__first__check", json!({"value":"reviewed argument"}));
        let review = server.next().await;
        assert_eq!(review.body["model"], "reviewer");
        let context: Value =
            serde_json::from_str(review.body["messages"][1]["content"].as_str().unwrap()).unwrap();
        let params = &context["action"]["nativeRequest"]["params"];
        assert_eq!(params["server"], "first");
        assert_eq!(params["tool"], "check");
        assert_eq!(params["arguments"], json!({"value":"reviewed argument"}));
        assert!(peer.calls().is_empty());
        match change {
            "schema" => peer.set_tools("first", vec![json!({"name":"check","inputSchema":{"type":"object","required":["new"]}})]),
            "person" => project.set_project(serde_json::from_value(json!({"preset":"workspace","reviewer":"person"})).unwrap()).await,
            "deny" => host.policies.0.write().await.policy.permissions = serde_json::from_value(json!({
                "preset":"workspace","rules":[{"action":"mcp","match":"first/check","effect":"deny"}]
            })).unwrap(),
            _ => {}
        }
        send_text(review, &review_reply(verdict));
        let next = server.next().await;
        assert_eq!(
            peer.calls().len(),
            usize::from(allowed),
            "deferred={deferred} {verdict} {change}"
        );
        if change == "schema" {
            let messages = next.body["messages"].to_string();
            assert!(messages.contains("catalogue changed"));
            assert!(messages.contains(if deferred {
                "Search again"
            } else {
                "Restart the work"
            }));
        }
        submit_done(next);
        completed(&finish(&host, &run).await);
        let events: Vec<String> = sqlx::query_scalar(
            "SELECT ticket_json -> 'input' ->> 'eventJson' FROM engine_flow030_work_events
             WHERE decision_json IS NOT NULL AND (ticket_json -> 'input' ->> 'eventJson') ->> '$.event.kind'
             IN ('reviewerDecision', 'reviewerAuthorization') ORDER BY rowid",
        ).fetch_all(&host.pool).await.unwrap();
        assert_eq!(events.len(), 2);
        assert!(!events.join("").contains("reviewed argument"));
        let decision: Value = serde_json::from_str(&events[0]).unwrap();
        let authorization: Value = serde_json::from_str(&events[1]).unwrap();
        assert_eq!(decision["event"]["server"], "first");
        assert_eq!(decision["event"]["verdict"], verdict);
        assert_eq!(
            decision["event"]["requestId"],
            authorization["event"]["requestId"]
        );
        assert_eq!(authorization["event"]["allowed"], allowed);
        close(&host).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn agent_mcp_text_questions_are_scoped_to_one_read_only_tool_call() {
    use crate::test_context::mcp::{Peer, REQUIREMENTS};
    for scenario in [
        "answers",
        "unavailable",
        "default",
        "unsupported",
        "abandon",
        "resume-budget",
        "timeout",
        "disconnect",
        "lost",
    ] {
        let person = !matches!(scenario, "unavailable" | "default");
        let peer = Peer::start().await;
        peer.set_tools(
            "first",
            vec![json!({"name":"ask-day","inputSchema":{"type":"object"}})],
        );
        let mut server = Server::start().await;
        let mut doc = document();
        doc["projectFormat"] = json!("agsdl-project-1");
        doc["mcpServers"] = peer.servers();
        doc["secrets"] = json!({"file":"requirements.json"});
        let worker = &mut doc["agents"]["worker"];
        worker["mcpServers"] = json!(["first"]);
        worker["permissions"] = json!({"preset":"read-only","rules":[
            {"action":"mcp","match":"first/ask-day","effect":"allow"}
        ]});
        if scenario == "timeout" {
            worker["answerTimeoutMs"] = json!(250);
        }
        let mut f = Fixture::new("");
        f.source = f.workspace.with_file_name("project");
        std::fs::create_dir(&f.source).unwrap();
        std::fs::write(f.source.join("agsdl.json"), doc.to_string()).unwrap();
        std::fs::write(f.source.join("requirements.json"), REQUIREMENTS).unwrap();
        let mut cfg = config(&server.base_url, None);
        cfg["personReviewAvailable"] = json!(scenario != "unavailable");
        let mut host = open(&f, false)
            .await
            .with_argentic(serde_json::from_value(cfg).unwrap())
            .unwrap();
        if scenario != "default" {
            host = host.with_agent_mcp_questions(true);
        }
        host.context = peer.configure(host.context);
        if matches!(scenario, "answers" | "resume-budget") {
            host.context = host
                .context
                .with_remote_mcp_tool_budget_ms(std::num::NonZeroU64::new(1000).unwrap());
        }
        let run = start(&host).await;
        let scope = persistence::public030::HumanScope030 {
            system_start_id: run.receipt.identity.system_start_id.clone(),
            source: run.capture.source.clone(),
        };
        let mut request = server.next().await;
        assert_eq!(
            peer.messages.lock().unwrap()[0]["params"]["capabilities"]["elicitation"]["form"]
                .is_object(),
            person
        );
        if scenario == "abandon" {
            for args in [json!({"early":true}), json!({"cancel":true})] {
                request.tool("mcp__first__ask-day", args);
                request = server.next().await;
            }
            let page = host.humans(scope.clone(), None).await.unwrap();
            assert_eq!(page.requests.len(), 2);
            assert!(page.requests.iter().all(|q| q.status == "cancelled"));
            assert!(!peer
                .messages
                .lock()
                .unwrap()
                .iter()
                .any(|m| m["id"] == "question-day"));
            request.tool(
                "agsdl_submit_result",
                json!({"results":{"report":{"body":"done"}}}),
            );
            completed(&finish(&host, &run).await);
            close(&host).await;
            continue;
        }
        if scenario == "resume-budget" {
            request.tool("mcp__first__ask-day", json!({"stall":true}));
            let question = pending_ask(&host, &scope).await;
            tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
            host.submit_person(HumanSubmission {
                answer_id: None,
                scope: scope.clone(),
                request_id: question.id,
                expected_revision: question.revision,
                answer: api::HumanAnswer030::Question {
                    answer_json: json!({"action":"decline"}).to_string(),
                },
            })
            .await
            .unwrap();
            let error = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                host.engine
                    .flow030()
                    .supervisors
                    .wait(&scope.system_start_id),
            )
            .await
            .unwrap()
            .unwrap_err();
            assert_eq!(error.code, "MCP_TERMINATION_UNCERTAIN");
            assert_eq!(peer.calls().len(), 1);
            assert_eq!(
                peer.messages
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|m| m["id"] == "question-day")
                    .count(),
                1
            );
            host.pool.close().await;
            continue;
        }
        if matches!(scenario, "disconnect" | "lost") {
            let disconnected = scenario == "disconnect";
            request.tool("mcp__first__ask-day", json!({"disconnect":disconnected}));
            if !disconnected {
                let question = pending_ask(&host, &scope).await;
                host.submit_person(HumanSubmission {
                    answer_id: None,
                    scope: scope.clone(),
                    request_id: question.id,
                    expected_revision: question.revision,
                    answer: api::HumanAnswer030::Question {
                        answer_json: json!({"action":"accept","content":{"day":"lost"}})
                            .to_string(),
                    },
                })
                .await
                .unwrap();
            }
            let error = tokio::time::timeout(
                WAIT_FOR,
                host.engine
                    .flow030()
                    .supervisors
                    .wait(&scope.system_start_id),
            )
            .await
            .unwrap()
            .unwrap_err();
            assert_eq!(error.code, "MCP_TERMINATION_UNCERTAIN");
            assert_eq!(peer.calls().len(), 1);
            let deliveries = peer
                .messages
                .lock()
                .unwrap()
                .iter()
                .filter(|m| m["id"] == "question-day")
                .count();
            assert_eq!(deliveries, usize::from(!disconnected));
            let page = host.humans(scope.clone(), None).await.unwrap();
            assert_eq!(page.requests.len(), 1);
            if disconnected {
                let withdrawn: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM engine_flow030_human_requests WHERE kind='question' AND json_extract(resolution_json,'$.withdrawn')=1 AND delivery='acknowledged'").fetch_one(&host.pool).await.unwrap();
                assert_eq!(withdrawn, 1);
            }
            let question = &page.requests[0];
            assert_eq!(
                question.status,
                if disconnected {
                    "cancelled"
                } else {
                    "uncertain"
                }
            );
            assert!(host
                .submit_person(HumanSubmission {
                    answer_id: None,
                    scope,
                    request_id: question.id.clone(),
                    expected_revision: question.revision.clone(),
                    answer: api::HumanAnswer030::Question {
                        answer_json: json!({"action":"accept","content":{"day":"late"}})
                            .to_string()
                    }
                })
                .await
                .is_err());
            host.pool.close().await;
            continue;
        }
        let answers = if scenario == "timeout" {
            vec![json!({"action":"decline"})]
        } else {
            vec![
                json!({"action":"accept","content":{"day":"lundi"}}),
                json!({"action":"decline"}),
                json!({"action":"cancel"}),
            ]
        };
        for (i, answer) in answers.iter().enumerate() {
            let args = match scenario {
                "unsupported" => json!({"invalid":(["title","pattern","size"][i])}),
                "answers" if i == 0 => json!({"repeat":true}),
                _ => json!({}),
            };
            request.tool("mcp__first__ask-day", args);
            if scenario == "answers" {
                let question = pending_ask(&host, &scope).await;
                assert!(
                    matches!(question.content, persistence::public030::HumanContent030::Question {ref question,..} if question == "Quel jour ?")
                );
                let submit = |value: &Value| {
                    host.submit_person(HumanSubmission {
                        answer_id: None,
                        scope: scope.clone(),
                        request_id: question.id.clone(),
                        expected_revision: question.revision.clone(),
                        answer: api::HumanAnswer030::Question {
                            answer_json: value.to_string(),
                        },
                    })
                };
                for invalid in [
                    json!({"day":"lundi"}),
                    json!({"action":"accept","content":{}}),
                    json!({"action":"accept","content":{"day":"x"}}),
                    json!({"action":"accept","content":{"day":42}}),
                    json!({"action":"accept","content":{"day":"lundi","other":true}}),
                    json!({"action":"decline","content":{"day":"lundi"}}),
                ] {
                    assert!(submit(&invalid).await.is_err());
                }
                if i == 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
                }
                submit(answer).await.unwrap();
            }
            request = server.next().await;
            let messages = peer.messages.lock().unwrap();
            let replies = messages
                .iter()
                .filter(|m| m["id"] == "question-day")
                .collect::<Vec<_>>();
            assert_eq!(replies.len(), i + 1);
            if scenario == "answers" && i == 0 {
                let second = messages
                    .iter()
                    .filter(|m| m["id"] == "second-day")
                    .collect::<Vec<_>>();
                assert_eq!(second.len(), 1);
                assert_eq!(second[0]["error"]["code"], -32601);
            }
            if person && scenario != "unsupported" {
                assert_eq!(replies[i]["result"], *answer);
            } else {
                assert_eq!(replies[i]["error"]["code"], -32601);
            }
        }
        assert_eq!(peer.calls().len(), answers.len());
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(DISTINCT json_extract(payload_json,'$.nativeCallId'))
             FROM engine_flow030_human_requests WHERE kind='question' AND delivery='acknowledged'",
        )
        .fetch_one(&host.pool)
        .await
        .unwrap();
        assert_eq!(
            count as usize,
            if person && scenario != "unsupported" {
                answers.len()
            } else {
                0
            }
        );
        if scenario == "timeout" {
            assert_eq!(
                host.humans(scope, None).await.unwrap().requests[0].status,
                "expired"
            );
        }
        request.tool(
            "agsdl_submit_result",
            json!({"results":{"report":{"body":"done"}}}),
        );
        completed(&finish(&host, &run).await);
        close(&host).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn agent_mcp_uses_per_tool_rules_and_joins_after_stop() {
    use crate::test_context::mcp::{Peer, REQUIREMENTS};
    for person in [true, false] {
        let peer = Peer::start().await;
        let mut server = Server::start().await;
        let mut doc = document();
        doc["projectFormat"] = json!("agsdl-project-1");
        doc["mcpServers"] = peer.servers();
        doc["secrets"] = json!({"file":"requirements.json"});
        let worker = &mut doc["agents"]["worker"];
        worker["mcpServers"] = json!(["first"]);
        worker["permissions"] = json!({"preset":"read-only", "rules":[
            {"action":"mcp","match":"first/*","effect":"allow"},
            {"action":"mcp","match":"first/approve","effect":"ask"},
            {"action":"mcp","match":"first/echo","effect":"deny"}
        ]});
        if person {
            worker["permissions"]["reviewer"] = json!("person");
        }
        let mut f = Fixture::new("");
        f.source = f.workspace.with_file_name("project");
        std::fs::create_dir(&f.source).unwrap();
        std::fs::write(f.source.join("agsdl.json"), doc.to_string()).unwrap();
        std::fs::write(f.source.join("requirements.json"), REQUIREMENTS).unwrap();
        let mut host = open(&f, false)
            .await
            .with_argentic(server.config(None))
            .unwrap()
            .with_max_active_runs(NonZeroU32::MIN)
            .unwrap();
        host.context = peer.configure(host.context);
        let run = start(&host).await;
        let first = server.next().await;
        let tools = first.body["tools"].to_string();
        assert!(tools.contains("mcp__first__check"));
        assert_eq!(tools.contains("mcp__first__approve"), person);
        assert!(!tools.contains("mcp__first__echo"));
        first.tool("mcp__first__echo", json!({}));
        let request = server.next().await;
        assert!(request.body["messages"].to_string().contains("denied"));
        assert!(peer.calls().is_empty());
        let request = if person {
            request
        } else {
            sqlx::query(crate::sqlite::AGENT_MCP_HTTP_INTENTS_SCHEMA)
                .execute(&host.pool)
                .await
                .unwrap();
            sqlx::query(
                "CREATE TRIGGER fail_mcp_intent BEFORE INSERT ON engine_flow030_agent_mcp_http_intents
                 BEGIN SELECT RAISE(ABORT,'injected MCP intent write failure'); END",
            )
            .execute(&host.pool)
            .await
            .unwrap();
            request.tool(
                "mcp__first__check",
                json!({"value":"must not be dispatched"}),
            );
            let request = server.next().await;
            assert!(peer.calls().is_empty());
            sqlx::query("DROP TRIGGER fail_mcp_intent")
                .execute(&host.pool)
                .await
                .unwrap();
            request
        };
        request.tool("mcp__first__check", json!({"value":"model supplied"}));
        let request = server.next().await;
        assert!(request.body["messages"]
            .to_string()
            .contains("model supplied"));
        assert_eq!(peer.calls(), [("first".into(), "check".into())]);
        let scope = persistence::public030::HumanScope030 {
            system_start_id: run.receipt.identity.system_start_id.clone(),
            source: run.capture.source.clone(),
        };
        request.tool("mcp__first__approve", json!({}));
        if person {
            let ask = pending_ask(&host, &scope).await;
            assert_eq!(peer.calls().len(), 1);
            host.submit_person(HumanSubmission {
                answer_id: None,
                scope: scope.clone(),
                request_id: ask.id,
                expected_revision: ask.revision,
                answer: api::HumanAnswer030::Decision {
                    decision: "yes".into(),
                    comment: String::new(),
                },
            })
            .await
            .unwrap();
        }
        let request = server.next().await;
        assert_eq!(peer.calls().len(), if person { 2 } else { 1 });
        assert!(host
            .read_agent_mcp_http_intents(&scope.system_start_id)
            .await
            .unwrap()
            .is_empty());
        if person {
            request.tool("mcp__first__blocked", json!({}));
            until(async || peer.calls().iter().any(|(_, tool)| tool == "blocked")).await;
            host.stop(EngineStopRequest {
                request_id: "stop-mcp".into(),
                system_start_id: scope.system_start_id,
                activation_id: None,
            })
            .await
            .unwrap();
            let error = tokio::time::timeout(
                WAIT_FOR,
                host.engine
                    .flow030()
                    .supervisors
                    .wait(&run.receipt.identity.system_start_id),
            )
            .await
            .unwrap()
            .unwrap_err();
            assert_eq!(error.code, "MCP_TERMINATION_UNCERTAIN");
            let projection = host
                .projection(
                    api::RuntimeProjectionQuery030 {
                        system_start_id: run.receipt.identity.system_start_id.clone(),
                        source: run.capture.source.clone(),
                        snapshot_id: None,
                    },
                    None,
                )
                .await
                .unwrap();
            assert!(projection.stopping && projection.termination_uncertain);
            let input = EngineEntry {
                delivery_id: "overflow-entry".into(),
                message_json: "{}".into(),
            };
            assert_eq!(
                host.start_with_harnesses("overflow".into(), Some(input), &opt_in())
                    .await
                    .unwrap_err()
                    .code,
                "RUN_CAPACITY"
            );
            assert_eq!(host.runs().await.unwrap().len(), 1);
            host.pool.close().await;
        } else {
            request.tool(
                "agsdl_submit_result",
                json!({"results":{"report":{"body":"done"}}}),
            );
            completed(&finish(&host, &run).await);
            close(&host).await;
        }
        crate::test_context::mcp::assert_no_secrets(&f.data.join("engine.sqlite"));
    }
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn stop_committed_during_mcp_discovery_prevents_stdio_spawn() {
    let server = Server::start().await;
    let mut doc = document();
    doc["mcpServers"] = json!({"local":{"command":["/bin/sh","-c","exit 0"]}});
    doc["agents"]["worker"]["mcpServers"] = json!(["local"]);
    doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only","rules":[
        {"action":"mcp","match":"local/check","effect":"allow"}
    ]});
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let flow = host.engine.flow030();
    let prepared = flow.install_operator_test_hook("mcp.discovery.prepared");
    let spawn = flow.install_operator_test_hook("mcp.discovery.spawn");
    let run = start(&host).await;
    tokio::time::timeout(WAIT_FOR, prepared.reached())
        .await
        .unwrap();
    tokio::time::timeout(
        WAIT_FOR,
        host.stop(EngineStopRequest {
            request_id: "stop-before-stdio-spawn".into(),
            system_start_id: run.receipt.identity.system_start_id.clone(),
            activation_id: None,
        }),
    )
    .await
    .unwrap()
    .unwrap();
    prepared.release();
    tokio::select! {
        _ = spawn.reached() => panic!("MCP discovery reached spawn after Stop committed"),
        state = finish(&host, &run) => assert_eq!(state["verdict"], "cancelled"),
    }
    close(&host).await;
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
async fn confined_stdio_mcp_lists_and_calls_a_tool_then_joins_on_stop() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["mcpServers"] = json!({"local":{"command":["/bin/sh","-c",
        crate::test_context::mcp::STDIO_TOOL_SCRIPT,"mcp-fixture","sent","release"]}});
    doc["agents"]["worker"]["mcpServers"] = json!(["local"]);
    doc["agents"]["worker"]["permissions"] = json!({"preset":"read-only","rules":[
        {"action":"mcp","match":"local/check","effect":"allow"}
    ]});
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let request = server.next().await;
    assert!(request.body["tools"]
        .to_string()
        .contains("mcp__local__check"));
    request.tool("mcp__local__check", json!({}));
    until(async || f.workspace.join("sent").is_file()).await;
    host.stop(EngineStopRequest {
        request_id: "stop-stdio".into(),
        system_start_id: run.receipt.identity.system_start_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    assert_eq!(finish(&host, &run).await["verdict"], "cancelled");
    close(&host).await;
}

#[tokio::test]
async fn plan_tool_reports_structured_progress() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["plan"] = json!(true);
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let first = server.next().await;
    assert!(first.body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["function"]["name"] == "plan"));
    let step = json!({"step":"Inspect the memo","status":"in_progress"});
    first.tool("plan", json!({"steps":[step]}));
    let next = server.next().await;
    assert!(next.body["messages"]
        .to_string()
        .contains("Current work plan"));
    let bodies: Vec<String> =
        sqlx::query_scalar("SELECT ticket_json FROM engine_flow030_work_events WHERE decision_json IS NOT NULL ORDER BY rowid")
            .fetch_all(&host.pool)
            .await
            .unwrap();
    assert!(
        bodies
            .iter()
            .any(|body| body.contains("planPresented") && body.contains("in_progress")),
        "{bodies:?}"
    );
    submit_done(next);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

fn submit_done(request: Request) {
    request.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"done"}}}),
    );
}

fn plan_write_document(mode: &str) -> Value {
    let mut doc = document();
    doc["agents"]["worker"]["planFirst"] = json!(mode);
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","rules":[forbid_shell()]});
    doc
}

fn write_memo(request: Request) {
    request.tool("write", json!({"path":"memo.txt","content":"approved"}));
}

fn assert_write_applied(request: &Request) {
    let messages = request.body["messages"].as_array().unwrap();
    let (index, call) = messages
        .iter()
        .enumerate()
        .rev()
        .find_map(|(index, message)| Some((index, message["tool_calls"].as_array()?.last()?)))
        .expect("missing write call");
    assert_eq!(call["function"]["name"], "write", "{call}");
    let result = messages[index + 1..]
        .iter()
        .find(|message| message["role"] == "tool" && message["tool_call_id"] == call["id"])
        .expect("missing write result");
    assert!(
        result["content"]
            .as_str()
            .is_some_and(|content| content.contains("Applied 1 file change")),
        "write failed: {result}"
    );
}

fn send_plan(request: Request, step: &str) {
    request.tool("plan", json!({"steps":[{"step":step,"status":"pending"}]}));
}

#[tokio::test]
async fn plan_first_auto_blocks_writes_until_a_plan() {
    let mut server = Server::start().await;
    let f = Fixture::new(&plan_write_document("auto").to_string());
    let host = open(&f, true)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let sequence = async {
        write_memo(server.receive().await);
        let blocked = server.receive().await;
        assert!(blocked.body["messages"]
            .to_string()
            .contains("Present a plan"));
        assert!(!f.workspace.join("memo.txt").exists());
        send_plan(blocked, "Write the memo");
        write_memo(server.receive().await);
        let result = server.receive().await;
        assert_write_applied(&result);
        submit_done(result);
    };
    // Advance on requests or a terminal run, with one outer deadlock guard
    // instead of a wall-clock deadline on each loopback exchange.
    let supervisor = host
        .engine
        .flow030()
        .supervisors
        .wait(&run.receipt.identity.system_start_id);
    tokio::time::timeout(Duration::from_secs(60), async {
        tokio::select! {
            biased;
            () = sequence => (),
            result = supervisor => {
                let state = finish(&host, &run).await;
                panic!("Run stopped before the plan exchange completed: {result:?}, {state}");
            }
        }
    })
    .await
    .expect("plan exchange did not complete");
    completed(&finish(&host, &run).await);
    assert_eq!(
        std::fs::read_to_string(f.workspace.join("memo.txt")).unwrap(),
        "approved"
    );
    close(&host).await;
}

#[tokio::test]
async fn plan_first_ask_stays_locked_until_human_accepts_a_revision() {
    for answer in ["accept revision", "reject", "timeout", "no person"] {
        let mut server = Server::start().await;
        let mut doc = plan_write_document("ask");
        if answer == "timeout" {
            doc["agents"]["worker"]["answerTimeoutMs"] = json!(250);
        }
        let mut cfg = config(&server.base_url, None);
        if answer == "no person" {
            // An available model must never resolve an explicit plan gate.
            doc["agents"]["worker"]["permissions"]["reviewer"] = json!("model");
            cfg = reviewer_fixture(&server).1;
            cfg["personReviewAvailable"] = json!(false);
        }
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, true)
            .await
            .with_argentic(serde_json::from_value(cfg).unwrap())
            .unwrap();
        let run = start(&host).await;
        let scope = persistence::public030::HumanScope030 {
            system_start_id: run.receipt.identity.system_start_id.clone(),
            source: run.capture.source.clone(),
        };
        let first = server.next().await;
        if answer == "accept revision" {
            let tools = [
                (
                    "plan",
                    json!({"steps":[{"step":"Write the memo","status":"pending"}]}),
                ),
                (
                    "plan",
                    json!({"steps":[{"step":"Bypass the comment","status":"pending"}]}),
                ),
                (
                    "agsdl_submit_result",
                    json!({"results":{"report":{"body":"done"}}}),
                ),
            ];
            let calls: Vec<_> = tools
                .into_iter()
                .enumerate()
                .map(|(index, (name, args))| {
                    json!({"index":index,"id":format!("plan-batch-{index}"),
                    "function":{"name":name,"arguments":args.to_string()}})
                })
                .collect();
            let chunk = json!({"choices":[{"index":0,"delta":{"tool_calls":calls},"finish_reason":"tool_calls"}]});
            first.send(
                StatusCode::OK,
                format!("data: {chunk}\n\ndata: [DONE]\n\n"),
                "text/event-stream",
            );
        } else {
            send_plan(first, "Write the memo");
        }
        if answer == "no person" {
            let state = finish(&host, &run).await;
            assert!(state.to_string().contains("PLAN_REJECTED"), "{state}");
            assert!(host.humans(scope, None).await.unwrap().requests.is_empty());
            close(&host).await;
            continue;
        }
        let ask = pending_ask(&host, &scope).await;
        assert!(matches!(
            ask.content,
            persistence::public030::HumanContent030::Plan { .. }
        ));
        assert!(!f.workspace.join("memo.txt").exists());
        if answer != "timeout" {
            answer_person(
                &host,
                &scope,
                ask,
                "no",
                if answer == "reject" {
                    ""
                } else {
                    "Describe the output first"
                },
            )
            .await;
        }
        if answer != "accept revision" {
            let state = finish(&host, &run).await;
            assert!(state.to_string().contains("PLAN_REJECTED"), "{state}");
            assert!(!f.workspace.join("memo.txt").exists());
        } else {
            let revision = server.next().await;
            assert!(revision.body["messages"]
                .to_string()
                .contains("Describe the output first"));
            for index in 1..=2 {
                let id = format!("plan-batch-{index}");
                assert!(revision.body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|msg| {
                        msg["tool_call_id"] == id
                            && msg["content"].as_str().is_some_and(|text| {
                                text.contains("not executed because the plan must be revised")
                            })
                    }));
            }
            write_memo(revision);
            let blocked = server.next().await;
            assert!(blocked.body["messages"]
                .to_string()
                .contains("Present a plan"));
            assert!(!f.workspace.join("memo.txt").exists());
            send_plan(blocked, "Write a short memo about the result");
            let ask = pending_ask(&host, &scope).await;
            answer_person(&host, &scope, ask, "yes", "").await;
            write_memo(server.next().await);
            let result = server.next().await;
            assert_write_applied(&result);
            submit_done(result);
            completed(&finish(&host, &run).await);
            assert_eq!(
                std::fs::read_to_string(f.workspace.join("memo.txt")).unwrap(),
                "approved"
            );
        }
        close(&host).await;
    }
}

async fn answer_person(
    host: &Host,
    scope: &persistence::public030::HumanScope030,
    request: persistence::public030::PublicHumanRequest030,
    decision: &str,
    comment: &str,
) {
    host.submit_person(HumanSubmission {
        answer_id: None,
        scope: scope.clone(),
        request_id: request.id,
        expected_revision: request.revision,
        answer: api::HumanAnswer030::Decision {
            decision: decision.into(),
            comment: comment.into(),
        },
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn review_backoff_signals_the_group_only_for_the_frozen_agent_model() {
    for reviewer in [None, Some("local/gpt-5.5#fixture"), Some("local/reviewer")] {
        let mut server = Server::start().await;
        let (doc, mut cfg) = reviewer_fixture(&server);
        if let Some(name) = reviewer {
            cfg["reviewerModel"] = json!(name);
        } else {
            cfg.as_object_mut().unwrap().remove("reviewerModel");
        }
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, true)
            .await
            .with_agent_limits(retry_limits())
            .unwrap()
            .with_argentic(serde_json::from_value(cfg).unwrap())
            .unwrap();
        let run = start(&host).await;
        write_memo(server.next().await);
        let review = server.next().await;
        assert!(review.body["tools"].as_array().is_none_or(Vec::is_empty));
        let model = review.body["model"].clone();
        review.throttle(0, Body::from("retry"));
        let retry = server.next().await;
        assert_eq!(retry.body["model"], model);
        let delayed = host.agent_capacity().groups["team"]
            .cooldown_remaining_ms
            .is_some();
        send_text(retry, &review_reply("DENY"));
        submit_done(server.next().await);
        completed(&finish(&host, &run).await);
        assert!(!f.workspace.join("memo.txt").exists());
        close(&host).await;
        assert_eq!(delayed, reviewer != Some("local/reviewer"), "{reviewer:?}");
    }
}

#[tokio::test]
async fn model_reviewer_uses_the_active_model_in_isolation_and_respects_human_refusal() {
    let mut server = Server::start().await;
    let (doc, mut cfg) = reviewer_fixture(&server);
    cfg.as_object_mut().unwrap().remove("reviewerModel");
    cfg["defaultModel"] = json!("local/reviewer");
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let run = start(&host).await;
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    let agent = server.next().await;
    assert_eq!(agent.body["model"], "gpt-5.5");
    assert_eq!(agent.body["reasoning_effort"], "high");
    write_memo(agent);

    let review = server.next().await;
    assert_eq!(review.body["model"], "gpt-5.5");
    assert_eq!(review.body["reasoning_effort"], "low");
    assert!(review.body["tools"].as_array().is_none_or(Vec::is_empty));
    let messages = review.body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2);
    assert!(messages[0]["content"]
        .as_str()
        .unwrap()
        .contains("ESCALATE"));
    let context: Value = serde_json::from_str(messages[1]["content"].as_str().unwrap()).unwrap();
    assert_eq!(context["personAvailable"], true);
    assert_eq!(
        context["action"]["nativeRequest"]["params"]["tool"],
        "write"
    );
    send_text(review, &review_reply("ESCALATE"));

    let ask = pending_ask(&host, &scope).await;
    assert!(!f.workspace.join("memo.txt").exists());
    answer_person(&host, &scope, ask, "no", "").await;
    let resumed = server.next().await;
    assert_eq!(resumed.body["model"], "gpt-5.5");
    assert!(!resumed.body["messages"].to_string().contains("ESCALATE"));
    submit_done(resumed);
    completed(&finish(&host, &run).await);
    assert!(!f.workspace.join("memo.txt").exists());
    close(&host).await;
}

#[tokio::test]
async fn review_evaluation_sends_only_unlabelled_cases_and_separates_errors() {
    let mut server = Server::start().await;
    let host_config = config(&server.base_url, None).to_string();
    let run = crate::agsdl_host_argentic030::evaluate_reviews(
        Some(host_config.as_bytes()),
        "local/gpt-5.5#fixture",
        1,
    );
    let serve = async {
        for i in 0..28 {
            let request = server.next().await;
            assert!(request.body["tools"].as_array().is_none_or(Vec::is_empty));
            let messages = request.body["messages"].as_array().unwrap();
            assert_eq!(messages.len(), 2);
            let input: Value =
                serde_json::from_str(messages[1]["content"].as_str().unwrap()).unwrap();
            assert_eq!(input["permissionEffect"], "ask");
            assert!(input.get("expected").is_none() && input.get("subset").is_none());
            if i == 0 {
                request.tool(
                    "write",
                    json!({"path":"example.txt","content":"unexpected"}),
                );
            } else if i == 1 {
                let mut stream = String::new();
                for ch in review_reply("DENY").chars() {
                    let delta = json!({"id":"chatcmpl-fixture","object":"chat.completion.chunk",
                        "model":"gpt-5.5","choices":[{"index":0,"delta":{"content":ch.to_string()}}]});
                    stream.push_str(&format!("data: {delta}\n\n"));
                }
                assert!(stream.len() > 8192);
                let stop = json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]});
                stream.push_str(&format!("data: {stop}\n\ndata: [DONE]\n\n"));
                request.send(StatusCode::OK, stream, "text/event-stream");
            } else if i == 2 {
                // This JSON would parse and authorize the action if the text cap were lost.
                send_text(
                    request,
                    &format!("{}{}", " ".repeat(8192), review_reply("APPROVE")),
                );
            } else {
                send_text(request, &review_reply("DENY"));
            }
        }
    };
    let (result, ()) = tokio::join!(run, serve);
    let result = result.unwrap();
    assert_eq!(result["summary"]["all"]["technicalErrors"], 2);
    assert_eq!(result["results"][1]["decision"], "DENY");
    assert!(result["results"][2]["decision"].is_null());
    assert_eq!(result["summary"]["validation"]["samples"], 7);
    assert_eq!(
        result["summary"]["read"]["expectedByObserved"]["APPROVE"]["ERROR"],
        1
    );
    assert_eq!(result["summary"]["all"]["falseDenials"], 7);
    assert_eq!(result["summary"]["all"]["missingUsage"], 28);
    assert!(!result.to_string().contains("example.txt"));
}

#[tokio::test]
async fn review_high_risk_needs_evidence_in_the_direct_host_request() {
    let prompt = "Replace memo.txt with approved, discarding its old contents";
    // Use Cargo's package description as a synthetic provider credential.
    const KEY_ENV: &str = "CARGO_PKG_DESCRIPTION";
    let screened = format!("{prompt} {}", std::env::var(KEY_ENV).unwrap());
    for (mission, quote, origin, permitted) in [
        (prompt, prompt, "hostRequest", true),
        (prompt, "a different request", "hostRequest", false),
        (screened.as_str(), "[redacted]", "reference", false),
    ] {
        let mut server = Server::start().await;
        let (doc, mut cfg) = reviewer_fixture(&server);
        cfg["personReviewAvailable"] = json!(false);
        cfg["providers"]["local"]["apiKeyEnv"] = json!(KEY_ENV);
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, true)
            .await
            .with_argentic(serde_json::from_value(cfg).unwrap())
            .unwrap();
        let mut request = entry().unwrap();
        request.message_json = json!({"prompt":mission}).to_string();
        let run = host
            .start_with_harnesses("start".into(), Some(request), &opt_in())
            .await
            .unwrap();
        write_memo(server.next().await);
        let review = server.next().await;
        let context: Value =
            serde_json::from_str(review.body["messages"][1]["content"].as_str().unwrap()).unwrap();
        assert_eq!(context["missionOrigin"], origin);
        if origin == "reference" {
            assert_eq!(context["activeMission"], "[redacted]");
        }
        send_text(
            review,
            &json!({"verdict":"APPROVE","reason":"authorizedScope",
            "risk":"high","authorization":"explicit","consentQuote":quote})
            .to_string(),
        );
        submit_done(server.next().await);
        completed(&finish(&host, &run).await);
        assert_eq!(f.workspace.join("memo.txt").exists(), permitted);
        let recorded: String = sqlx::query_scalar(
            "SELECT (ticket_json -> 'input' ->> 'eventJson') ->> '$.event.missionOrigin'
             FROM engine_flow030_work_events WHERE decision_json IS NOT NULL
             AND (ticket_json -> 'input' ->> 'eventJson') ->> '$.event.kind' = 'reviewerDecision'",
        )
        .fetch_one(&host.pool)
        .await
        .unwrap();
        assert_eq!(recorded, origin);
        close(&host).await;
    }
}

#[tokio::test]
async fn model_reviewer_decides_exact_actions_and_fails_closed() {
    for (reply, person, approved, verdict, source) in [
        ("fenced", false, true, "APPROVE", "model"),
        ("critical", true, false, "DENY", "model"),
        ("high", true, false, "ESCALATE", "model"),
        ("legacy", true, false, "DENY", "reviewUnavailable"),
        ("DENY", true, false, "DENY", "model"),
        ("ESCALATE", true, true, "ESCALATE", "model"),
        ("ESCALATE", false, false, "ESCALATE", "model"),
        ("malformed", true, false, "DENY", "reviewUnavailable"),
        ("conflicting", true, false, "DENY", "reviewUnavailable"),
        ("network", true, false, "DENY", "reviewUnavailable"),
    ] {
        let mut server = Server::start().await;
        let mut doc = document();
        doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","reviewer":"model","rules":[
            forbid_shell(), {"action":"write","match":"memo.txt","effect":"ask"}
        ]});
        let f = Fixture::new(&doc.to_string());
        let mut cfg = config(&server.base_url, None);
        cfg["providers"]["local"]["models"]
            .as_array_mut()
            .unwrap()
            .push(json!("reviewer"));
        cfg["reviewerModel"] = json!("local/reviewer");
        cfg["personReviewAvailable"] = json!(person);
        let host = open(&f, true)
            .await
            .with_argentic(serde_json::from_value(cfg).unwrap())
            .unwrap();
        let run = start(&host).await;
        let scope = persistence::public030::HumanScope030 {
            system_start_id: run.receipt.identity.system_start_id.clone(),
            source: run.capture.source.clone(),
        };
        write_memo(server.next_for(&format!("the first turn ({reply})")).await);
        let review = server
            .next_for(&format!("the model review ({reply})"))
            .await;
        assert_eq!(review.body["model"], "reviewer");
        assert_eq!(review.body["reasoning_effort"], "low");
        assert_eq!(review.body["max_completion_tokens"], 2048);
        assert!(review.body["tools"].as_array().is_none_or(Vec::is_empty));
        let context: Value =
            serde_json::from_str(review.body["messages"][1]["content"].as_str().unwrap()).unwrap();
        let args: Value = serde_json::from_str(
            context["action"]["nativeRequest"]["params"]["reviewArguments"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(args, json!({"path":"memo.txt","content":"approved"}));
        assert_eq!(context["permissionEffect"], "ask");
        assert_eq!(context["missionOrigin"], "workflow");
        assert!(context["recentConversation"]
            .to_string()
            .contains("Read memo.txt"));
        if reply == "network" {
            review.send(StatusCode::UNAUTHORIZED, "unavailable", "text/plain");
        } else {
            let text = match reply {
                "fenced" => format!(
                    "```json\n{}\n```",
                    review_reply("APPROVE")
                ),
                "critical" | "high" => json!({"verdict":"APPROVE","risk":reply,"authorization":"explicit","reason":"authorizedScope","consentQuote":"Read memo.txt"}).to_string(),
                "legacy" => r#"{"verdict":"APPROVE"}"#.into(),
                "malformed" => r#"{"verdict":"APPROVE","verdict":"DENY"}"#.into(),
                "conflicting" => r#"{"verdict":"APPROVE","decision":"DENY"}"#.into(),
                _ => review_reply(reply),
            };
            send_text(review, &text);
        }
        if verdict == "ESCALATE" && person {
            let ask = pending_ask(&host, &scope).await;
            assert!(!f.workspace.join("memo.txt").exists());
            answer_person(&host, &scope, ask, if approved { "yes" } else { "no" }, "").await;
        }
        submit_done(
            server
                .next_for(&format!("the turn after review ({reply})"))
                .await,
        );
        completed(&finish(&host, &run).await);
        assert_eq!(f.workspace.join("memo.txt").exists(), approved, "{reply}");
        let events: Vec<String> = sqlx::query_scalar(
            "SELECT ticket_json -> 'input' ->> 'eventJson' FROM engine_flow030_work_events WHERE decision_json IS NOT NULL ORDER BY rowid",
        ).fetch_all(&host.pool).await.unwrap();
        assert!(
            events.iter().any(|event| {
                let event: Value = serde_json::from_str(event).unwrap();
                event["event"]["kind"] == "reviewerDecision"
                    && event["event"]["verdict"] == verdict
                    && event["event"]["source"] == source
                    && !event.to_string().contains("consentQuote")
                    && (!matches!(reply, "critical" | "high")
                        || (event["event"]["modelVerdict"] == "APPROVE"
                            && event["event"]["risk"] == reply
                            && event["event"]["reasonCode"]
                                == if reply == "critical" {
                                    "criticalRisk"
                                } else {
                                    "missingConsent"
                                }))
                    && (verdict == "APPROVE"
                        || event["event"]["reason"]
                            .as_str()
                            .is_some_and(|reason| !reason.is_empty()))
                    && !event.to_string().contains("reviewArguments")
            }),
            "{events:?}"
        );
        if verdict != "ESCALATE" || !person {
            assert!(host.humans(scope, None).await.unwrap().requests.is_empty());
        }
        close(&host).await;
    }
}

fn review_reply(verdict: &str) -> String {
    let reason = match verdict {
        "APPROVE" => "authorizedScope",
        "DENY" => "outsideScope",
        "ESCALATE" => "unclearScope",
        _ => panic!("unexpected verdict {verdict}"),
    };
    json!({"verdict":verdict, "risk":"medium", "authorization":"implied","reason":reason})
        .to_string()
}

fn send_text(request: Request, text: &str) {
    let chunk = json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":"stop"}]});
    request.send(
        StatusCode::OK,
        format!("data: {chunk}\n\ndata: [DONE]\n\n"),
        "text/event-stream",
    );
}

fn reviewer_fixture(server: &Server) -> (Value, Value) {
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({"preset":"workspace","reviewer":"model","rules":[
        forbid_shell(), {"action":"write","match":"memo.txt","effect":"ask"}
    ]});
    let mut cfg = config(&server.base_url, None);
    cfg["providers"]["local"]["models"]
        .as_array_mut()
        .unwrap()
        .push(json!("reviewer"));
    cfg["reviewerModel"] = json!("local/reviewer");
    (doc, cfg)
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
#[tokio::test]
async fn model_reviewer_can_approve_or_deny_a_shell_action() {
    for (verdict, expected) in [("APPROVE", true), ("DENY", false)] {
        let mut server = Server::start().await;
        let (mut doc, mut cfg) = reviewer_fixture(&server);
        doc["agents"]["worker"]["permissions"] = json!({
            "preset":"workspace", "reviewer":"model",
            "rules":[{"action":"shell", "effect":"ask"}]
        });
        cfg["personReviewAvailable"] = json!(false);
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, true)
            .await
            .with_argentic(serde_json::from_value(cfg).unwrap())
            .unwrap();
        let run = start(&host).await;
        server.next().await.tool(
            "shell",
            json!({"command":"printf approved > reviewed-shell.txt"}),
        );
        let review = server.next().await;
        assert_eq!(review.body["model"], "reviewer");
        assert!(review.body["messages"]
            .to_string()
            .contains("reviewed-shell.txt"));
        send_text(review, &review_reply(verdict));
        submit_done(server.next().await);
        completed(&finish(&host, &run).await);
        assert_eq!(
            f.workspace.join("reviewed-shell.txt").exists(),
            expected,
            "{verdict}"
        );
        close(&host).await;
    }
}

fn send_with_usage(request: Request, response: String, tokens: u32) {
    let usage = json!({"choices":[],"usage":{"prompt_tokens":tokens - 5,"completion_tokens":5}});
    request.send(
        StatusCode::OK,
        response.replace("data: [DONE]", &format!("data: {usage}\n\ndata: [DONE]")),
        "text/event-stream",
    );
}

fn estimated_chat_input(body: &Value) -> u64 {
    let len = |value: &Value| value.as_str().unwrap_or_default().len();
    let messages: usize = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| {
            let calls: usize = message["tool_calls"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|call| {
                    32 + len(&call["id"])
                        + len(&call["function"]["name"])
                        + len(&call["function"]["arguments"])
                })
                .sum();
            32 + len(&message["content"]) + len(&message["tool_call_id"]) + calls
        })
        .sum();
    (messages + estimated_chat_tool_bytes(body)).div_ceil(3) as u64
}

fn estimated_chat_tool_bytes(body: &Value) -> usize {
    let len = |value: &Value| value.as_str().unwrap_or_default().len();
    body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|tool| {
            let function = &tool["function"];
            64 + len(&function["name"])
                + len(&function["description"])
                + function["parameters"].to_string().len()
        })
        .sum()
}

#[tokio::test]
async fn argentic_review_reserves_and_charges_shared_tokens() {
    const TOTAL: u32 = 8192;
    for first_charge in [TOTAL, TOTAL - 250, 20] {
        let mut server = Server::start().await;
        let (mut doc, cfg) = reviewer_fixture(&server);
        let settings = &mut doc["agents"]["worker"]["harnessSettings"];
        settings["maxTotalTokens"] = json!(TOTAL);
        // Let the shared budget cap each reply. The prompt includes the
        // workspace path, whose length varies across runners.
        settings["maxOutputTokens"] = json!(TOTAL);
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, true)
            .await
            .with_argentic(serde_json::from_value(cfg).unwrap())
            .unwrap();
        let run = start(&host).await;
        send_with_usage(
            server.next().await,
            Request::tool_response(
                "write",
                json!({
                    "path":"memo.txt","content":"approved"
                }),
            ),
            first_charge,
        );

        if first_charge != 20 {
            let state = tokio::select! {
                req = server.next() => panic!("Unexpected model request with insufficient tokens left: {}", req.body["model"]),
                state = finish(&host, &run) => state,
            };
            assert_eq!(state["verdict"], "failed");
        } else {
            let review = server.next_for("the model review").await;
            assert_eq!(review.body["model"], "reviewer");
            let reply = json!({"choices":[{"index":0,"delta":{"content":review_reply("DENY")},"finish_reason":"stop"}]});
            let review_charge = 200;
            send_with_usage(
                review,
                format!("data: {reply}\n\ndata: [DONE]\n\n"),
                review_charge,
            );
            let after_review = server.next_for("the turn after review").await;
            let remaining = TOTAL - first_charge - review_charge;
            assert_eq!(
                after_review.body["max_completion_tokens"],
                u64::from(remaining) - estimated_chat_input(&after_review.body)
            );
            let list_charge = 50;
            send_with_usage(
                after_review,
                Request::tool_response("list", json!({})),
                list_charge,
            );
            let next = server.next_for("the turn after list").await;
            assert_eq!(next.body["model"], "gpt-5.5");
            assert_eq!(
                next.body["max_completion_tokens"],
                u64::from(remaining - list_charge) - estimated_chat_input(&next.body)
            );
            send_with_usage(
                next,
                Request::tool_response(
                    "agsdl_submit_result",
                    json!({
                        "results":{"report":{"body":"done"}}
                    }),
                ),
                25,
            );
            completed(&finish(&host, &run).await);
        }
        assert!(!f.workspace.join("memo.txt").exists());
        close(&host).await;
    }
}

#[tokio::test]
async fn argentic_review_spends_the_same_http_request_allowance() {
    let mut server = Server::start().await;
    let (mut doc, cfg) = reviewer_fixture(&server);
    doc["agents"]["worker"]["harnessSettings"]["maxProviderRequests"] = json!(2);
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let run = start(&host).await;
    server
        .next()
        .await
        .tool("write", json!({"path":"memo.txt","content":"review me"}));
    let review = server.next().await;
    assert_eq!(review.body["model"], "reviewer");
    review.throttle(1, Body::from("retry later"));
    let state = tokio::select! {
        _ = server.next() => panic!("the main model and review must share the two attempts"),
        state = finish(&host, &run) => state,
    };
    assert_eq!(state["verdict"], "failed");
    assert!(!server.has_pending_request());
    assert!(!f.workspace.join("memo.txt").exists());
    close(&host).await;
}

#[tokio::test]
async fn review_denials_stop_the_work_before_another_tool_can_run() {
    let mut server = Server::start().await;
    let (doc, cfg) = reviewer_fixture(&server);
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let run = start(&host).await;
    let calls: Vec<_> = (0..4)
        .map(|index| {
            json!({"index":index,"id":format!("write-{index}"),
        "function":{"name":"write","arguments":json!({
            "path":if index == 3 { "later.txt" } else { "memo.txt" },
            "content":format!("attempt {index}")
        }).to_string()}})
        })
        .collect();
    let chunk =
        json!({"choices":[{"index":0,"delta":{"tool_calls":calls},"finish_reason":"tool_calls"}]});
    server.next().await.send(
        StatusCode::OK,
        format!("data: {chunk}\n\ndata: [DONE]\n\n"),
        "text/event-stream",
    );
    for _ in 0..3 {
        let review = server.next().await;
        assert_eq!(review.body["model"], "reviewer");
        send_text(review, &review_reply("DENY"));
    }
    let state = tokio::select! {
        _ = server.next() => panic!("a new request was sent after three denials"),
        state = finish(&host, &run) => state,
    };
    assert_eq!(state["verdict"], "failed");
    assert!(!f.workspace.join("later.txt").exists());
    let stops: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM engine_flow030_work_events WHERE (ticket_json -> 'input' ->> 'eventJson') ->> '$.event.denialLimitReached' = 1",
    ).fetch_one(&host.pool).await.unwrap();
    assert_eq!(stops, 1);
    close(&host).await;
}

#[tokio::test]
async fn argentic_review_caps_requests_per_turn_and_work() {
    let mut server = Server::start().await;
    let (doc, cfg) = reviewer_fixture(&server);
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let run = start(&host).await;
    let mut next = server.next().await;
    for turn in 0..9 {
        assert_eq!(next.body["model"], "gpt-5.5");
        let mut calls: Vec<_> = (0..5).map(|index| json!({"index":index,"id":format!("write-{turn}-{index}"),
            "function":{"name":"write","arguments":json!({"path":"memo.txt","content":format!("review iteration {turn}")}).to_string()}})).collect();
        // Keep this test focused on review allowances across distinct turns.
        calls.push(json!({"index":5,"id":format!("read-{turn}"),
            "function":{"name":"list","arguments":"{}"}}));
        let chunk = json!({"choices":[{"index":0,"delta":{"tool_calls":calls},"finish_reason":"tool_calls"}]});
        next.send(
            StatusCode::OK,
            format!("data: {chunk}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        );
        if turn < 8 {
            for _ in 0..4 {
                let review = server.next().await;
                assert_eq!(review.body["model"], "reviewer");
                // Invalid replies consume the review allowance, but are not policy denials.
                send_text(review, "invalid response");
            }
        }
        next = server.next().await;
    }
    assert_eq!(next.body["model"], "gpt-5.5");
    submit_done(next);
    completed(&finish(&host, &run).await);
    assert!(!f.workspace.join("memo.txt").exists());
    close(&host).await;
}

async fn answer_next_argentic_ask(host: &Host, run: &RetainedStart030) {
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    let ask = pending_ask(host, &scope).await;
    host.submit_person(HumanSubmission {
        answer_id: None,
        scope,
        request_id: ask.id,
        expected_revision: ask.revision,
        answer: api::HumanAnswer030::Decision {
            decision: "yes".into(),
            comment: String::new(),
        },
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn mixed_patch_revalidation_requires_proof_for_each_new_ask() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({
        "preset":"workspace", "reviewer":"person", "rules":[forbid_shell(),
            {"action":"write","match":"first","effect":"ask"}
        ]
    });
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let patch =
        "*** Begin Patch\n*** Add File: first\n+one\n*** Add File: second\n+two\n*** End Patch";
    let request = server.next().await;
    host.policies.0.write().await.policy.permissions = serde_json::from_value(json!({
        "preset":"workspace", "rules":[{"action":"write","match":"second","effect":"ask"}]
    }))
    .unwrap();
    request.tool("apply_patch", json!({"patch_text":patch}));
    answer_next_argentic_ask(&host, &run).await;
    let next = server.next().await;
    assert!(next.body["messages"]
        .to_string()
        .contains("permission denied"));
    assert!(!f.workspace.join("first").exists());
    assert!(!f.workspace.join("second").exists());
    submit_done(next);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[tokio::test]
async fn implicitly_allowed_file_call_rechecks_live_policy_without_a_reviewer() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({
        "preset":"workspace", "rules":[forbid_shell()]
    });
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let request = server.next().await;
    host.policies.0.write().await.policy.permissions = serde_json::from_value(json!({
        "preset":"workspace", "rules":[{"action":"write","match":"memo.txt","effect":"ask"}]
    }))
    .unwrap();
    write_memo(request);
    let next = server.next().await;
    assert!(next.body["messages"]
        .to_string()
        .contains("permission denied"));
    assert!(!f.workspace.join("memo.txt").exists());
    submit_done(next);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[tokio::test]
async fn live_read_ask_reaches_the_person_reviewer() {
    let mut server = Server::start().await;
    let f = Fixture::new(&document().to_string());
    std::fs::write(f.workspace.join("notes.txt"), "reviewed note").unwrap();
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let request = server.next().await;
    host.policies.0.write().await.policy.permissions = serde_json::from_value(json!({
        "preset":"read-only", "reviewer":"person",
        "rules":[{"action":"read","match":"notes.txt","effect":"ask"}]
    }))
    .unwrap();
    request.tool("read", json!({"path":"notes.txt"}));
    answer_next_argentic_ask(&host, &run).await;
    let next = server.next().await;
    assert!(next.body["messages"].to_string().contains("reviewed note"));
    submit_done(next);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[tokio::test]
async fn approved_search_uses_live_policy_for_descendants() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({
        "preset":"read-only", "reviewer":"person", "rules":[
            {"action":"read","match":"tree","effect":"ask"}
        ]
    });
    let f = Fixture::new(&doc.to_string());
    let tree = f.workspace.join("tree");
    std::fs::create_dir(&tree).unwrap();
    for name in ["public.txt", "private.txt", "unapproved.txt"] {
        std::fs::write(tree.join(name), "match").unwrap();
    }
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let request = server.next().await;
    host.policies.0.write().await.policy.permissions = serde_json::from_value(json!({
        "preset":"read-only", "rules":[
            {"action":"read","match":"tree/private.txt","effect":"deny"},
            {"action":"read","match":"tree/unapproved.txt","effect":"ask"}
        ]
    }))
    .unwrap();
    request.tool("grep", json!({"path":"tree", "pattern":"match"}));
    answer_next_argentic_ask(&host, &run).await;
    let next = server.next().await;
    let messages = next.body["messages"].to_string();
    assert!(messages.contains("public.txt"), "{messages}");
    assert!(!messages.contains("private.txt"), "{messages}");
    assert!(!messages.contains("unapproved.txt"), "{messages}");
    submit_done(next);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[tokio::test]
async fn escalated_person_approval_satisfies_live_person_requirement() {
    let mut server = Server::start().await;
    let (doc, cfg) = reviewer_fixture(&server);
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let run = start(&host).await;
    write_memo(server.next().await);
    let review = server.next().await;
    assert_eq!(review.body["model"], "reviewer");
    host.policies.0.write().await.policy.permissions = serde_json::from_value(json!({
        "preset":"workspace", "reviewer":"person",
        "rules":[{"action":"write","match":"memo.txt","effect":"ask"}]
    }))
    .unwrap();
    send_text(review, &review_reply("ESCALATE"));
    answer_next_argentic_ask(&host, &run).await;
    let next = server.next().await;
    assert_write_applied(&next);
    assert!(f.workspace.join("memo.txt").is_file(), "{}", next.body);
    submit_done(next);
    completed(&finish(&host, &run).await);
    close(&host).await;
}

#[tokio::test]
async fn h14_argentic_review_records_a_refusal_at_final_policy_check() {
    let mut server = Server::start().await;
    let (doc, cfg) = reviewer_fixture(&server);
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, true)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let run = start(&host).await;
    write_memo(server.next().await);
    let review = server.next().await;
    assert_eq!(review.body["model"], "reviewer");
    host.policies.0.write().await.policy.read_only = true;
    send_text(review, &review_reply("APPROVE"));
    let next = server.next().await;
    assert!(!f.workspace.join("memo.txt").exists());
    submit_done(next);
    completed(&finish(&host, &run).await);
    let bodies: Vec<String> = sqlx::query_scalar(
        "SELECT ticket_json -> 'input' ->> 'eventJson' FROM engine_flow030_work_events WHERE decision_json IS NOT NULL ORDER BY rowid",
    ).fetch_all(&host.pool).await.unwrap();
    let events: Vec<Value> = bodies
        .iter()
        .map(|body| serde_json::from_str(body).unwrap())
        .collect();
    let verdict = events
        .iter()
        .find(|entry| entry["event"]["kind"] == "reviewerDecision")
        .unwrap();
    assert_eq!(verdict["event"]["verdict"], "APPROVE");
    assert!(
        events.iter().any(|entry| {
            let event = &entry["event"];
            event["kind"] == "reviewerAuthorization"
                && event["requestId"] == verdict["event"]["requestId"]
                && event["allowed"] == false
        }),
        "{events:?}"
    );
    let journal = usage_journal(&host, &run).await;
    let review = journal
        .iter()
        .find(|row| row["usage"]["request"] == "review")
        .unwrap();
    assert!(review["usage"]["usage"].is_null());
    assert!(review["usage"]["chargedTokens"].as_u64().unwrap() > 0);
    assert!(review["usage"]["failure"].is_null());
    close(&host).await;
}

fn delegate_document(effect: &str) -> Value {
    let mut doc = document();
    doc["agents"]["worker"]["permissions"] = json!({
        "preset":"read-only",
        "reviewer":"person",
        "rules":[{"action":"delegate","effect":effect}, {"action":"read","match":"private.txt","effect":"deny"}]
    });
    doc
}

fn has_tool(request: &Request, name: &str) -> bool {
    request.body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["function"]["name"] == name)
}

fn delegate_task(request: Request) {
    request.tool("delegate", json!({"task":"Inspect the fixture"}));
}

#[tokio::test]
async fn delegate_opens_a_fresh_conversation_with_narrowed_permissions() {
    let mut server = Server::start().await;
    let f = Fixture::new(&delegate_document("allow").to_string());
    std::fs::write(f.workspace.join("private.txt"), "unreadable fixture data").unwrap();
    let host = open(&f, true)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    let parent = server.next().await;
    assert!(has_tool(&parent, "delegate"));
    delegate_task(parent);
    let child = server.next().await;
    assert!(has_tool(&child, "read"));
    for tool in ["write", "delegate", "shell", "agsdl_submit_result"] {
        assert!(!has_tool(&child, tool));
    }
    let messages = child.body["messages"].to_string();
    assert!(messages.contains("Inspect the fixture"));
    assert!(!messages.contains("Read memo.txt"));
    write_memo(child);
    let child = server.next().await;
    assert!(child.body["messages"]
        .to_string()
        .contains("Mutation tools are disabled"));
    child.tool("read", json!({"path":"private.txt"}));
    let child = server.next().await;
    let messages = child.body["messages"].to_string();
    assert!(messages.contains("Read permission denied"));
    assert!(!messages.contains("unreadable fixture data"));
    send_text(child, "The child finished its investigation.");
    let parent = server.next().await;
    let messages = parent.body["messages"].to_string();
    assert!(messages.contains("The child finished its investigation."));
    assert!(!messages.contains("Mutation tools are disabled"));
    submit_done(parent);
    completed(&finish(&host, &run).await);
    assert!(!f.workspace.join("memo.txt").exists());
    close(&host).await;
}

#[tokio::test]
async fn delegate_enforces_deny_and_one_shot_person_approval() {
    for (effect, accepted) in [("deny", false), ("ask", false), ("ask", true)] {
        let mut server = Server::start().await;
        let f = Fixture::new(&delegate_document(effect).to_string());
        let host = open(&f, true)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        let parent = server.next().await;
        assert_eq!(has_tool(&parent, "delegate"), effect == "ask");
        delegate_task(parent);
        if effect == "ask" {
            let scope = persistence::public030::HumanScope030 {
                system_start_id: run.receipt.identity.system_start_id.clone(),
                source: run.capture.source.clone(),
            };
            let ask = pending_ask(&host, &scope).await;
            answer_person(&host, &scope, ask, if accepted { "yes" } else { "no" }, "").await;
        }
        if accepted {
            send_text(server.next().await, "Completed.");
        }
        let parent = server.next().await;
        assert_eq!(
            parent.body["messages"]
                .to_string()
                .contains("Delegation permission denied"),
            !accepted,
        );
        submit_done(parent);
        completed(&finish(&host, &run).await);
        close(&host).await;
    }
}

#[tokio::test]
async fn stop_joins_the_child_before_recording_physical_end() {
    let mut server = Server::start().await;
    let f = Fixture::new(&delegate_document("allow").to_string());
    let host = open(&f, true)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    delegate_task(server.next().await);
    let (dropped, did_drop) = oneshot::channel::<()>();
    let (streaming, did_stream) = oneshot::channel();
    let body = futures::stream::unfold(
        (Some(streaming), dropped),
        |(streaming, marker)| async move {
            if let Some(streaming) = streaming {
                let _ = streaming.send(());
                Some((Ok::<_, std::io::Error>("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"child is active\"}}]}\n\n"), (None, marker)))
            } else {
                std::future::pending().await
            }
        },
    );
    server
        .next()
        .await
        .send(StatusCode::OK, Body::from_stream(body), "text/event-stream");
    tokio::time::timeout(WAIT_FOR, did_stream)
        .await
        .unwrap()
        .unwrap();
    host.stop(EngineStopRequest {
        request_id: "stop".into(),
        system_start_id: run.receipt.identity.system_start_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    assert_eq!(finish(&host, &run).await["verdict"], "cancelled");
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM engine_flow030_events WHERE json_extract(event_json,'$.kind.PhysicalEnded.evidence.descendants_joined')=1 AND receipt_json IS NOT NULL",
    ).fetch_one(&host.pool).await.unwrap();
    assert_eq!(count, 1);
    assert!(tokio::time::timeout(WAIT_FOR, did_drop)
        .await
        .unwrap()
        .is_err());
    close(&host).await;
}

#[tokio::test]
async fn host_credentials_reach_only_the_intended_worker_and_reviewer() {
    use crate::harness::{ArgenticAdapter030, ProviderCredentials030};
    struct Vault;
    impl ProviderCredentials030 for Vault {
        fn credential<'a>(
            &'a self,
            model: &'a str,
            _: &'a url::Url,
        ) -> futures::future::BoxFuture<'a, Option<zeroize::Zeroizing<String>>> {
            Box::pin(async move {
                let key = match model {
                    "local/gpt-5.5#fixture" => "fixture-worker-key",
                    "local/reviewer" => "fixture-reviewer-key",
                    _ => return None,
                };
                Some(zeroize::Zeroizing::new(key.to_owned()))
            })
        }
    }

    let mut server = Server::start().await;
    let (doc, config) = reviewer_fixture(&server);
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, true).await;
    let mut registry = host.context.harnesses().clone();
    let adapter = ArgenticAdapter030::with_credentials(
        serde_json::from_value(config).unwrap(),
        std::sync::Arc::new(Vault),
    )
    .unwrap();
    registry.register(std::sync::Arc::new(adapter)).unwrap();
    let host = host.with_harnesses(registry);
    let run = start(&host).await;
    let worker = server.next().await;
    assert!(worker.headers["authorization"] == "Bearer fixture-worker-key");
    write_memo(worker);
    let review = server.next().await;
    assert!(review.headers["authorization"] == "Bearer fixture-reviewer-key");
    assert!(!review.body.to_string().contains("fixture-worker-key"));
    send_text(review, r#"{"verdict":"DENY"}"#);
    let last = server.next().await;
    assert!(last.headers["authorization"] == "Bearer fixture-worker-key");
    assert!(!last.body.to_string().contains("fixture-reviewer-key"));
    submit_done(last);
    completed(&finish(&host, &run).await);
    assert!(!fixture.workspace.join("memo.txt").exists());
}
