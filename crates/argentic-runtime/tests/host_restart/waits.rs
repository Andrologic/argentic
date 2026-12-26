use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[path = "waits/external.rs"]
mod external;

fn document(ms: u64) -> tempfile::TempDir {
    fixture_for_contract(
        "agsdl-0.7.0",
        json!({
            "entry":"review","steps":{
                "review":{"type":"approval","title":"Review","timeoutMs":86400000,"next":{"yes":"delay","no":[]}},
                "delay":{"type":"wait","durationMs":ms,"next":"again"},
                "again":{"type":"wait","durationMs":1,"next":"confirm"},
                "confirm":{"type":"approval","title":"Confirm","timeoutMs":86400000,"next":{"yes":[],"no":[]}}
            }
        }),
    )
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap()
}

async fn waiting(process: &mut Process, scope: &Value) -> (Value, u64) {
    // Reaching the first wait can involve several process launches and
    // durable commits. This bound is independent of the authored deadline.
    let mut phases = Vec::new();
    timeout(mock_chat::WAIT_FOR, async {
        loop {
            let page = process.result(json!({"op":"inspect","query":scope})).await;
            assert!(page["verdict"].is_null(), "{page}");
            phases.clear();
            for item in page["items"].as_array().unwrap() {
                if item["kind"] != "activation" {
                    continue;
                }
                let active = &item["value"];
                phases.push((active["step"].clone(), active["phase"].clone()));
                if active["phase"] == "waiting" {
                    assert_eq!(active["physical"], false);
                    let deadline = active["waitDeadlineMs"].as_str().unwrap().parse().unwrap();
                    return (page["scope"].clone(), deadline);
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("wait was never observed, last activation phases {phases:?}"))
}

async fn begin_delay(process: &mut Process) -> (Value, Value, Value, u64) {
    let (identity, scope) = start(process).await;
    let review = process.approval(&scope, None).await;
    process.result(answer(&scope, &review, "review")).await;
    let (projection, deadline) = waiting(process, &scope).await;
    (identity, scope, projection, deadline)
}

async fn replay(root: &Path, identity: &Value, wakes: i64) {
    let database = root.join("data/engine.sqlite");
    let result = verify_path030(
        &database,
        identity["systemStartId"].as_str().unwrap(),
        identity["flowInvocationId"].as_str().unwrap(),
    )
    .await;
    assert!(result.ok, "{result:?}");
    let mut db = fixture_connection(root).await;
    let (total, distinct): (i64, i64) = sqlx::query_as(
        "SELECT count(*), count(DISTINCT event_json ->> '$.kind.Wake.activation_id')
         FROM engine_flow030_events WHERE json_type(event_json,'$.kind.Wake') IS NOT NULL",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    assert_eq!((total, distinct), (wakes, wakes));
    db.close().await.unwrap();
}

#[tokio::test]
async fn requires_durable_opt_in_before_start() {
    let temp = document(10);
    let mut process = Process::open(temp.path(), POLICY, false).await;
    let entry = json!({"deliveryId":"entry","messageJson":"{}"});
    for request in [
        json!({"op":"preflight","entry":entry}),
        json!({"op":"start","requestId":"rejected","entry":entry}),
    ] {
        let reply = process.send(request).await;
        assert_eq!(reply["error"]["code"], "HOST_CAPABILITY", "{reply}");
        assert!(reply["error"]["message"].as_str().unwrap().contains("wait"));
    }
    process.child.kill().await.unwrap();
    let mut db = fixture_connection(temp.path()).await;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_runs")
        .fetch_one(&mut db)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn overdue_wait_wakes_once_and_the_approval_survives_another_restart() {
    let temp = document(1500);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope, _, deadline) = begin_delay(&mut before).await;
    before.child.kill().await.unwrap();
    sleep(Duration::from_millis(
        deadline.saturating_sub(now_ms()) + 10,
    ))
    .await;
    let mut fresh = Process::open(root, POLICY, true).await;
    let confirm = fresh.approval(&scope, None).await;
    assert!(now_ms() >= deadline);
    fresh.child.kill().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(after.approval(&scope, None).await["id"], confirm["id"]);
    assert_eq!(
        after.result(json!({"op":"humans","scope":scope})).await["total"],
        "2"
    );
    after.result(answer(&scope, &confirm, "confirm")).await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
    assert_eq!(owner_transfers(root).await, 2);
    replay(root, &identity, 2).await;
}

#[tokio::test]
async fn pause_and_stop_suppress_an_overdue_wake_after_restart() {
    let temp = document(1500);
    let root = temp.path();
    let mut process = Process::open(root, POLICY, true).await;
    let (identity, scope, projection, deadline) = begin_delay(&mut process).await;
    process
        .result(json!({"op":"controlRun","input":{"scope":projection,
        "requestId":"pause","action":{"kind":"pauseRun"}}}))
        .await;
    process.child.kill().await.unwrap();
    sleep(Duration::from_millis(
        deadline.saturating_sub(now_ms()) + 10,
    ))
    .await;
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(waiting(&mut after, &scope).await, (projection, deadline));
    after
        .result(json!({"op":"stop","systemStartId":identity["systemStartId"],"requestId":"stop"}))
        .await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "cancelled");
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
    replay(root, &identity, 0).await;
}

#[tokio::test]
async fn max_safe_duration_keeps_the_exact_absolute_deadline() {
    let duration = 9_007_199_254_740_991;
    let temp = document(duration);
    let root = temp.path();
    let mut process = Process::open(root, POLICY, true).await;
    let at = now_ms();
    let (identity, scope, projection, deadline) = begin_delay(&mut process).await;
    assert!((at..=now_ms()).contains(&(deadline - duration)));
    process.child.kill().await.unwrap();
    let digest = format!("{:x}", Sha256::digest(POLICY));
    let refused = Host::open_with_options(HostOptions::new(
        &root.join("data"),
        &root.join("workspace"),
        &root.join("source.json"),
        &root.join("policy.json"),
        &digest,
    ))
    .await;
    assert_eq!(refused.err().unwrap().code, "HOST_CAPABILITY");
    // Use a long wait to check the exact projection across restarts without
    // assuming that a process can reopen a database in a few seconds.
    process = Process::open(root, POLICY, true).await;
    assert_eq!(
        waiting(&mut process, &scope).await,
        (projection.clone(), deadline)
    );
    process.child.kill().await.unwrap();
    process = Process::open(root, POLICY, true).await;
    assert_eq!(waiting(&mut process, &scope).await, (projection, deadline));
    assert!(now_ms() < deadline);
    assert_eq!(owner_transfers(root).await, 2);
    process
        .result(json!({"op":"stop","systemStartId":identity["systemStartId"],"requestId":"stop"}))
        .await;
    process.result(json!({"op":"quit","approved":[]})).await;
    assert!(process.child.wait().await.unwrap().success());
    replay(temp.path(), &identity, 0).await;
}

fn agent_document(server: &mock_chat::Server, second_instance: &str) -> tempfile::TempDir {
    let temp = agent_fixture(server, 2);
    let path = temp.path().join("source.json");
    let mut doc: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    doc["contract"] = json!("agsdl-0.7.0");
    doc["flow"] = json!({"entry":"first","steps":{
        "first":{"type":"agent","agent":"worker","instance":"alpha","prompt":"First mission","next":"delay"},
        "delay":{"type":"wait","durationMs":1800,"next":"again"},
        "again":{"type":"wait","durationMs":1,"next":"second"},
        "second":{"type":"agent","agent":"worker","instance":second_instance,"prompt":"Second mission","next":[]}
    }});
    std::fs::write(path, doc.to_string()).unwrap();
    temp
}

#[tokio::test]
async fn agent_output_and_budget_cross_wait_without_a_second_send() {
    let mut server = mock_chat::Server::start().await;
    let temp = agent_document(&server, "alpha");
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    submit(server.next().await, "First result");
    let (_, deadline) = waiting(&mut before, &scope).await;
    before.child.kill().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    let second = server.next_for("wait continuation").await;
    assert!(now_ms() >= deadline);
    let history = second.body["messages"].to_string();
    for marker in [
        "Review this",
        "Result accepted.",
        "Second mission",
        "Message from first",
    ] {
        assert_eq!(history.matches(marker).count(), 1, "{history}");
    }
    // The receipt belongs to the restored conversation, and the same
    // value is separately delivered as the original producer's result.
    let delivered = second.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "user")
        .filter(|message| {
            message["content"]
                .as_str()
                .is_some_and(|s| s.contains("First result"))
        })
        .count();
    assert_eq!(delivered, 1);
    submit(second, "Second result");
    assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
    let budget = checkpoint_budget(&root.join("data/engine.sqlite")).await;
    assert_eq!(budget["remaining"], 0);
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
    replay(root, &identity, 2).await;
}

#[tokio::test]
async fn composition_parameters_resolve_to_one_checkpointed_agent_before_and_after_restart() {
    let mut server = mock_chat::Server::start().await;
    for same_agent in [false, true] {
        let temp = agent_document(&server, "alpha");
        let root = temp.path();
        let path = root.join("source.json");
        let mut doc: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let binding = if same_agent {
            "worker"
        } else {
            doc["agents"]["other"] = doc["agents"]["worker"].clone();
            "other"
        };
        doc["flow"]["steps"]["first"] = json!({
            "type":"compose","composition":"copy","agents":{"writer":binding},"next":{"done":"delay"}
        });
        doc["compositions"] = json!({"copy":{
            "parameters":["writer"],"entry":"write","outputs":["done"],
            "steps":{"write":{"type":"agent","agent":{"parameter":"writer"},"instance":"alpha",
                "prompt":"First mission","next":{"output":"done"}}}
        }});
        std::fs::write(path, doc.to_string()).unwrap();
        let mut before = Process::open(root, POLICY, true).await;
        if !same_agent {
            let refused = before
                .send(json!({"op":"preflight","entry":{
                    "deliveryId":"entry","messageJson":"{}"
                }}))
                .await;
            assert_eq!(refused["error"]["code"], "HOST_CAPABILITY", "{refused}");
            continue;
        }
        let (identity, scope) = start(&mut before).await;
        submit(server.next().await, "First result");
        waiting(&mut before, &scope).await;
        before.child.kill().await.unwrap();
        let mut after = Process::open(root, POLICY, true).await;
        let second = server.next_for("resolved parameter continuation").await;
        let history = second.body["messages"].to_string();
        assert_eq!(history.matches("Result accepted.").count(), 1, "{history}");
        assert_eq!(history.matches("Second mission").count(), 1, "{history}");
        submit(second, "Second result");
        assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success());
        replay(root, &identity, 2).await;
    }
}

#[tokio::test]
async fn rejects_an_unrestorable_conversation_before_the_first_request() {
    let mut server = mock_chat::Server::start().await;
    for instance in ["new", "beta"] {
        let temp = agent_document(&server, instance);
        let mut process = Process::open(temp.path(), POLICY, true).await;
        let entry = json!({"deliveryId":"entry","messageJson":"{}"});
        let rejected = process
            .send(json!({"op":"start","requestId":"rejected","entry":entry}))
            .await;
        assert_eq!(rejected["error"]["code"], "HOST_CAPABILITY", "{rejected}");
        assert!(timeout(Duration::from_millis(100), server.receive())
            .await
            .is_err());
    }
}

#[tokio::test]
async fn imported_session_cannot_claim_wait_recovery() {
    let temp = document(10);
    let root = temp.path();
    let digest = format!("{:x}", Sha256::digest(POLICY));
    let host = Host::open_resuming(
        HostOptions::new(
            &root.join("data"),
            &root.join("workspace"),
            &root.join("source.json"),
            &root.join("policy.json"),
            &digest,
        ),
        &Default::default(),
        Ok,
    )
    .await
    .unwrap();
    let refused = host
        .start_with_argentic_session_checkpoint(
            "foreign".into(),
            Some(argentic_runtime::api::EngineEntry {
                delivery_id: "entry".into(),
                message_json: "{}".into(),
            }),
            &Default::default(),
            argentic_runtime::standalone::ArgenticSessionCheckpoint {
                system_start_id: "another-run".into(),
                activation_id: "previous".into(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "HOST_CAPABILITY");
    assert_eq!(refused.pointer, "checkpoint");
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn overdue_wait_continues_once_after_explicit_resume() {
    let temp = document(1500);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope, projection, deadline) = begin_delay(&mut before).await;
    before
        .result(json!({"op":"controlRun","input":{"scope":projection,
            "requestId":"pause","action":{"kind":"pauseRun"}}}))
        .await;
    before.child.kill().await.unwrap();
    sleep(Duration::from_millis(
        deadline.saturating_sub(now_ms()) + 10,
    ))
    .await;
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(
        waiting(&mut after, &scope).await,
        (projection.clone(), deadline)
    );
    let resume = json!({"op":"controlRun","input":{"scope":projection,
        "requestId":"resume","action":{"kind":"resumeRun"}}});
    let receipt = after.result(resume.clone()).await;
    let confirm = after.approval(&scope, None).await;
    assert_eq!(after.result(resume).await, receipt);
    after.result(answer(&scope, &confirm, "confirm")).await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
    replay(root, &identity, 2).await;
}

#[tokio::test]
async fn missing_wait_admission_receipt_blocks_owner_transfer() {
    let temp = document(86_400_000);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope, _, _) = begin_delay(&mut before).await;
    before.child.kill().await.unwrap();
    let mut db = fixture_connection(root).await;
    let changed = sqlx::query(
        "UPDATE engine_flow030_events
         SET receipt_json=json_remove(receipt_json,'$.waitStartedAtMs')
         WHERE json_type(receipt_json,'$.waitStartedAtMs') IS NOT NULL",
    )
    .execute(&mut db)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    db.close().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(owner_transfers(root).await, 0);
    assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
    assert_eq!(
        after.result(json!({"op":"humans","scope":scope})).await["total"],
        "1"
    );
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn shared_conversation_crosses_an_approval_and_a_wait_in_a_composition() {
    // The published resumeSession shape with a real Argentic conversation.
    // The process has a longer deadline so it can be killed while asleep.
    let mut server = mock_chat::Server::start().await;
    let temp = agent_fixture(&server, 2);
    let root = temp.path();
    let mut doc: Value = serde_json::from_str(include_str!(
        "../../../argentic-core/tests/fixtures/conformance-070/cases/wait-composition.json"
    ))
    .unwrap();
    doc["agents"]["a"]["harness"] = json!("argentic");
    doc["agents"]["a"]["model"] = mock_chat::document()["agents"]["worker"]["model"].clone();
    doc["compositions"]["c"]["steps"]["delay"]["durationMs"] = json!(1800);
    std::fs::write(root.join("source.json"), doc.to_string()).unwrap();
    let text = |request: mock_chat::Request, body: &str| {
        let chunk =
            json!({"choices":[{"index":0,"delta":{"content":body},"finish_reason":"stop"}]});
        request.send(
            axum::http::StatusCode::OK,
            format!("data: {chunk}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        );
    };
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    text(server.next().await, "Draft.");
    let check = before.approval(&scope, None).await;
    let mut response = answer(&scope, &check, "review");
    response["input"]["answer"] = json!({"kind":"approval","choice":"ok","comment":"Checked."});
    before.result(response).await;
    let (_, deadline) = waiting(&mut before, &scope).await;
    before.child.kill().await.unwrap();
    sleep(Duration::from_millis(
        deadline.saturating_sub(now_ms()) + 10,
    ))
    .await;
    let mut after = Process::open(root, POLICY, true).await;
    let end = server.next_for("message leaving the composition").await;
    let messages = end.body["messages"].as_array().unwrap();
    assert_eq!(
        messages
            .iter()
            .filter(|m| m["role"] == "user" && m["content"].to_string().contains("Review this"))
            .count(),
        1
    );
    // Match mission and reference blocks separately from the assistant's
    // earlier reply, regardless of how the provider splits the user content.
    let delivered = messages
        .iter()
        .filter(|m| m["role"] == "user")
        .map(|m| m["content"].to_string())
        .collect::<Vec<_>>()
        .join("\n");
    for marker in ["Publish the draft.", "Draft.", "Checked."] {
        assert_eq!(delivered.matches(marker).count(), 1, "{delivered}");
    }
    text(end, "Done.");
    assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
    replay(root, &identity, 1).await;
}

#[tokio::test]
async fn sequential_approval_batch_releases_only_the_next_item_after_restart() {
    let temp = fixture_for_contract(
        "agsdl-0.7.0",
        json!({
            "entry":"first","steps":{
                "first":{"type":"approval","title":"First","next":{"yes":{
                    "step":"review","each":["message","resources","list"],"concurrency":1
                }}},
                "review":{"type":"approval","title":"Review","next":{"yes":"delay"}},
                "delay":{"type":"wait","durationMs":900,"next":"gather"},
                "gather":{"type":"join"}
            }
        }),
    );
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let started = before.result(json!({
        "op":"start","requestId":"fanout",
        "entry":{"deliveryId":"entry","messageJson":json!({"resources":{"list":{"value":["A","B"]}}}).to_string()}
    })).await;
    let identity = &started["receipt"]["identity"];
    let scope = json!({"systemStartId":identity["systemStartId"],"source":started["source"]});
    let first = before.approval(&scope, None).await;
    before.result(answer(&scope, &first, "release")).await;
    let original = before.approval(&scope, Some(&first["id"])).await;
    let item = |approval: &Value| {
        serde_json::from_str::<Value>(approval["content"]["message"].as_str().unwrap()).unwrap()
            ["item"]
            .clone()
    };
    assert_eq!(item(&original), "A");
    before.result(answer(&scope, &original, "A")).await;
    let (_, deadline) = waiting(&mut before, &scope).await;
    before.child.kill().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    let next = after.approval(&scope, None).await;
    assert!(now_ms() >= deadline);
    assert_eq!(item(&next), "B");
    after.result(answer(&scope, &next, "B")).await;
    assert_eq!(verdict(&mut after, &scope, identity).await, "succeeded");
    assert_eq!(
        after.result(json!({"op":"humans","scope":scope})).await["total"],
        "3"
    );
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
    assert_eq!(owner_transfers(root).await, 1);
    replay(root, identity, 2).await;
}

#[tokio::test]
async fn capacity_preserves_pending_approvals_even_without_a_wait() {
    let temp = fixture_for_contract(
        "agsdl-0.7.0",
        json!({"entry":"gate","steps":{
            "gate":{"type":"approval","title":"Gate","next":{"yes":["left","right"]}},
            "left":{"type":"approval","title":"Left","next":{"yes":[]}},
            "right":{"type":"approval","title":"Right","next":{"yes":[]}}
        }}),
    );
    let root = temp.path();
    std::fs::write(root.join("limits.json"), r#"{"maxActiveWorkPerRun":1}"#).unwrap();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    let gate = before.approval(&scope, None).await;
    before.result(answer(&scope, &gate, "gate")).await;
    let first = before.approval(&scope, Some(&gate["id"])).await;
    assert_eq!(first["content"]["title"], "Left");
    before.child.kill().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    let restored = after.approval(&scope, None).await;
    assert_eq!(restored["id"], first["id"]);
    assert_eq!(
        after.result(json!({"op":"humans","scope":scope})).await["total"],
        "2"
    );
    after.result(answer(&scope, &restored, "left")).await;
    let second = after.approval(&scope, Some(&first["id"])).await;
    assert_eq!(second["content"]["title"], "Right");
    after.result(answer(&scope, &second, "right")).await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
    assert_eq!(
        after.result(json!({"op":"humans","scope":scope})).await["total"],
        "3"
    );
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
    assert_eq!(owner_transfers(root).await, 1);
    replay(root, &identity, 0).await;
}

async fn cut_before_agent_admission(
    server: &mut mock_chat::Server,
    history: bool,
    delivery: &str,
) -> (tempfile::TempDir, Value, Value, Value) {
    let temp = agent_fixture(server, 12);
    let root = temp.path();
    let mut doc = mock_chat::document();
    doc["contract"] = json!("agsdl-0.7.0");
    doc["flow"] = json!({"entry":"gate","steps":{
        "gate":{"type":"approval","title":"Gate","next":{"yes":"pause"}},
        "pause":{"type":"wait","durationMs":1,"next":[
            "hold",
            {"step":"work","message":{"prompt":"Original job"}},
            {"step":"signal","message":{"prompt":"Extra message"}}
        ]},
        "hold":{"type":"approval","title":"Hold","next":{"yes":[]}},
        "work":{"type":"agent","agent":"worker","delivery":"queue","next":[]},
        "signal":{"type":"agent","agent":"worker","delivery":delivery,"next":[]}
    }});
    if history {
        doc["flow"]["entry"] = json!("lead");
        doc["flow"]["steps"]["lead"] = json!({"type":"agent","agent":"worker","delivery":"queue","prompt":"Lead mission","next":"gate"});
    }
    std::fs::write(root.join("source.json"), doc.to_string()).unwrap();
    std::fs::write(
        root.join("limits.json"),
        r#"{"maxActiveWorkPerRun":1,"agents":{"global":1}}"#,
    )
    .unwrap();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    if history {
        submit(server.next_for("lead").await, "Lead result");
    }
    let gate = before.approval(&scope, None).await;
    before.result(answer(&scope, &gate, "gate")).await;
    let hold = before.approval(&scope, Some(&gate["id"])).await;
    assert_eq!(hold["content"]["title"], "Hold");
    before.child.kill().await.unwrap();
    let mut db = fixture_connection(root).await;
    let (pending, admissions): (i64, i64) = sqlx::query_as(
        "SELECT count(*),(SELECT count(*) FROM engine_flow030_work_admissions)
         FROM engine_flow030_outbox WHERE status='pending' AND effect_json ->> '$.kind.kind' IN ('start','steer')"
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    db.close().await.unwrap();
    assert_eq!(pending, 1 + i64::from(delivery == "steer"));
    assert_eq!(admissions, i64::from(history));
    assert!(!server.has_pending_request());
    (temp, identity, scope, hold)
}

#[tokio::test]
async fn capacity_preserves_unsent_steering_and_the_checkpointed_queue_in_order() {
    for (history, delivery) in [(false, "steer"), (true, "steer"), (true, "queue")] {
        let mut server = mock_chat::Server::start().await;
        let (temp, identity, scope, hold) =
            cut_before_agent_admission(&mut server, history, delivery).await;
        let root = temp.path();
        let mut after = Process::open(root, POLICY, true).await;
        assert_eq!(owner_transfers(root).await, 1, "{history} {delivery}");
        let restored = after.approval(&scope, None).await;
        assert_eq!(restored["id"], hold["id"]);
        assert!(!server.has_pending_request());
        after.result(answer(&scope, &restored, "hold")).await;
        let mut request = server.next_for("original job").await;
        if delivery == "queue" {
            let messages = request.body["messages"].to_string();
            assert!(
                messages.contains("Original job") && !messages.contains("Extra message"),
                "{messages}"
            );
            submit(request, "Work result");
            request = server.next_for("queued message").await;
        } else {
            // Keep the recipient live up to the first safe point for a steer.
            for _ in 0..6 {
                if request.body["messages"]
                    .to_string()
                    .contains("Extra message")
                {
                    break;
                }
                sleep(Duration::from_millis(30)).await;
                request.tool("list", json!({}));
                request = server.next_for("steer").await;
            }
        }
        let messages = request.body["messages"].to_string();
        assert_eq!(messages.matches("Extra message").count(), 1, "{messages}");
        assert_eq!(messages.matches("Original job").count(), 1, "{messages}");
        assert_eq!(
            messages.matches("Review this").count(),
            usize::from(history),
            "{messages}"
        );
        submit(request, "Completed");
        assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success());
        assert!(!server.has_pending_request());
        let mut db = fixture_connection(root).await;
        let (admissions, steers): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM engine_flow030_work_admissions),
              (SELECT count(*) FROM engine_flow030_handoffs WHERE receipt_json ->> '$.kind'='nativeSteerConsumed030')"
        )
        .fetch_one(&mut db)
        .await
        .unwrap();
        db.close().await.unwrap();
        assert_eq!(
            admissions,
            1 + i64::from(history) + i64::from(delivery == "queue")
        );
        assert_eq!(steers, i64::from(delivery == "steer"));
        replay(root, &identity, 1).await;
    }
}

#[tokio::test]
async fn pending_steer_rejects_a_handoff_prior_admission_or_mismatched_recipient() {
    for mutation in [
        "INSERT INTO engine_flow030_handoffs(system_id,invocation_id,effect_id,owner_epoch,generation,receipt_json)
         SELECT o.system_id,o.invocation_id,o.effect_id,o.owner_epoch,a.generation,
                json_object('kind','nativeSteerConsumed030','effectId',o.effect_id)
         FROM engine_flow030_outbox o JOIN engine_flow030_owners a USING(system_id,invocation_id)
         WHERE o.status='pending' AND o.effect_json ->> '$.kind.kind'='steer'",
        "INSERT INTO engine_flow030_work_admissions(system_id,invocation_id,activation_id,start_effect_id,
           owner_epoch,generation,capture_sha256,context_json,contract_json,options_json,policy_evidence_json)
         SELECT o.system_id,o.invocation_id,o.effect_json ->> '$.kind.work.activationId',o.effect_id,
                o.owner_epoch,a.generation,a.capture_sha256,'{}','{}','{}','{}'
         FROM engine_flow030_outbox o JOIN engine_flow030_owners a USING(system_id,invocation_id)
         WHERE o.status='pending' AND o.effect_json ->> '$.kind.kind'='start'",
        "UPDATE engine_flow030_outbox SET effect_json=json_set(effect_json,'$.kind.work.activationId','wrong-work')
         WHERE status='pending' AND effect_json ->> '$.kind.kind'='steer'",
    ] {
        let mut server = mock_chat::Server::start().await;
        let (temp, identity, scope, _) = cut_before_agent_admission(&mut server, false, "steer").await;
        let root = temp.path();
        let mut db = fixture_connection(root).await;
        let changed = sqlx::query(mutation).execute(&mut db).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        db.close().await.unwrap();
        let mut after = Process::open(root, POLICY, true).await;
        assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted", "{mutation}");
        assert_eq!(owner_transfers(root).await, 0);
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success());
        assert!(!server.has_pending_request());
    }
}

async fn settled_pause(process: &mut Process, scope: &Value) {
    timeout(Duration::from_secs(10), async {
        loop {
            let report = process.result(json!({"op":"verify","query":scope})).await;
            if report["status"] == "consistent" {
                break;
            }
            assert_eq!(report["status"], "unsettled", "{report}");
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Paused flow did not settle");
}

/// Pause either side of a human answer. The first job must already have
/// checkpointed the single shared conversation when the process dies.
async fn cut_paused_review(
    server: &mut mock_chat::Server,
    delayed: bool,
    during_wait: bool,
) -> (tempfile::TempDir, Value, Value, Value) {
    let temp = agent_fixture(server, 2);
    let root = temp.path();
    let mut doc = mock_chat::document();
    doc["contract"] = json!("agsdl-0.7.0");
    doc["flow"] = json!({"entry":"lead","steps":{
        "lead":{"type":"agent","agent":"worker","delivery":"queue","next":"gate"},
        "gate":{"type":"approval","title":"Review","next":{"yes":"work"}},
        "work":{"type":"agent","agent":"worker","delivery":"queue","prompt":"Final mission","next":[]}
    }});
    if delayed {
        doc["flow"]["steps"]["gate"]["next"]["yes"] = json!("timer");
        doc["flow"]["steps"]["timer"] = json!({"type":"wait","durationMs":1500,"next":"work"});
    }
    std::fs::write(root.join("source.json"), doc.to_string()).unwrap();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    submit(server.next_for("lead").await, "Retained draft");
    let gate = before.approval(&scope, None).await;
    let mut projection = scope.clone();
    projection["snapshotId"] = identity["snapshotId"].clone();
    let pause = json!({"op":"controlRun","input":{"scope":projection,
        "requestId":"pause","action":{"kind":"pauseRun"}}});
    if !during_wait {
        before.result(pause.clone()).await;
    }
    before.result(answer(&scope, &gate, "review")).await;
    if during_wait {
        waiting(&mut before, &scope).await;
        before.result(pause).await;
    }
    // A terminal event and the native clock acknowledgment are separate
    // transactions. Cut only after the latter has actually committed.
    settled_pause(&mut before, &scope).await;
    let page = before
        .result(json!({"op":"inspect","query":projection}))
        .await;
    assert_eq!(page["paused"], true, "{page}");
    let phase = if during_wait { "waiting" } else { "deferred" };
    assert!(
        page["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["value"]["phase"] == phase),
        "{page}"
    );
    before.child.kill().await.unwrap();
    assert!(!server.has_pending_request());
    (temp, identity, scope, page)
}

#[tokio::test]
async fn paused_checkpoint_keeps_acknowledged_results_and_waits_until_explicit_resume() {
    for (delayed, during_wait) in [(false, false), (true, false), (true, true)] {
        let mut server = mock_chat::Server::start().await;
        let (temp, identity, scope, cut) =
            cut_paused_review(&mut server, delayed, during_wait).await;
        let root = temp.path();
        if delayed && !during_wait {
            let database = root.join("data/engine.sqlite");
            stage_pending_tick(&database, &identity).await;
            let offline = verify_path030(
                &database,
                identity["systemStartId"].as_str().unwrap(),
                identity["flowInvocationId"].as_str().unwrap(),
            )
            .await;
            assert_eq!(offline.divergence.unwrap().field, "human.readback");
        }
        let mut after = Process::open(root, POLICY, true).await;
        let page = after.result(json!({"op":"inspect","query":scope})).await;
        assert_eq!(page["paused"], true, "{page}");
        assert_eq!(page["revision"], cut["revision"]);
        assert_eq!(page["items"], cut["items"]);
        assert!(page["verdict"].is_null());
        let human = after.result(json!({"op":"humans","scope":scope})).await;
        assert_eq!(human["total"], "1");
        assert_ne!(human["requests"][0]["status"], "open");
        if during_wait {
            let (_, deadline) = waiting(&mut after, &scope).await;
            sleep(Duration::from_millis(
                deadline.saturating_sub(now_ms()) + 10,
            ))
            .await;
            assert_eq!(waiting(&mut after, &scope).await.1, deadline);
        }
        assert!(!server.has_pending_request());
        let resume = json!({"op":"controlRun","input":{"scope":page["scope"],
            "requestId":"resume","action":{"kind":"resumeRun"}}});
        let resumed_at = now_ms();
        let receipt = after.result(resume.clone()).await;
        assert_eq!(after.result(resume).await, receipt);
        let work = server.next_for("after paused approval").await;
        if delayed && !during_wait {
            assert!(now_ms() >= resumed_at + 1500);
        }
        let messages = work.body["messages"].to_string();
        for marker in [
            "Review this",
            "Result accepted.",
            "Final mission",
            "Approved",
        ] {
            assert_eq!(messages.matches(marker).count(), 1, "{messages}");
        }
        submit(work, "Done");
        assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success());
        assert_eq!(owner_transfers(root).await, 1);
        assert_eq!(
            checkpoint_budget(&root.join("data/engine.sqlite")).await["remaining"],
            0
        );
        assert!(!server.has_pending_request());
        replay(root, &identity, i64::from(delayed)).await;
    }
}

#[tokio::test]
async fn paused_checkpoint_refuses_missing_or_misbound_approval_evidence() {
    for (disable, mutation, restore) in [
        (
            "DROP TRIGGER engine_flow030_human_proof_retained",
            "DELETE FROM engine_flow030_human_resolution_proofs",
            "CREATE TRIGGER engine_flow030_human_proof_retained BEFORE DELETE ON engine_flow030_human_resolution_proofs\nBEGIN SELECT RAISE(ABORT,'retained native human resolution proof'); END",
        ),
        (
            "DROP TRIGGER engine_flow030_human_proof_immutable",
            "UPDATE engine_flow030_human_resolution_proofs
             SET event_id=(SELECT event_id FROM engine_flow030_clock_events ORDER BY rowid LIMIT 1)",
            "CREATE TRIGGER engine_flow030_human_proof_immutable BEFORE UPDATE ON engine_flow030_human_resolution_proofs\nBEGIN SELECT RAISE(ABORT,'immutable native human resolution proof'); END",
        ),
    ] {
        let mut server = mock_chat::Server::start().await;
        let (temp, identity, scope, _) = cut_paused_review(&mut server, true, false).await;
        let root = temp.path();
        let mut db = fixture_connection(root).await;
        // Preserve the host schema so that adoption itself checks the record.
        sqlx::query(disable).execute(&mut db).await.unwrap();
        let affected = sqlx::query(mutation)
            .execute(&mut db)
            .await
            .unwrap()
            .rows_affected();
        assert_eq!(affected, 1);
        sqlx::query(restore).execute(&mut db).await.unwrap();
        db.close().await.unwrap();
        let mut after = Process::open(root, POLICY, true).await;
        assert_eq!(
            verdict(&mut after, &scope, &identity).await,
            "interrupted",
            "{mutation}"
        );
        assert_eq!(owner_transfers(root).await, 0);
        assert_eq!(
            after.result(json!({"op":"inspect","query":scope})).await["interruptedWhilePaused"],
            true
        );
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success());
        assert!(!server.has_pending_request());
    }
}

async fn finished_while_paused(process: &mut Process, scope: &Value) -> Value {
    timeout(Duration::from_secs(15), async {
        loop {
            let page = process.result(json!({"op":"inspect","query":scope})).await;
            assert_eq!(page["paused"], true, "{page}");
            if page["items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|a| a["value"]["phase"] == "deferred" && a["value"]["physical"] == false)
            {
                return page;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn paused_checkpoint_recovers_only_a_finished_agent_and_continues_its_result() {
    for (damage, resume_before_cut) in [(false, false), (true, false), (false, true)] {
        let mut server = mock_chat::Server::start().await;
        let temp = agent_document(&server, "alpha");
        let root = temp.path();
        let mut before = Process::open(root, POLICY, true).await;
        let (identity, scope) = start(&mut before).await;
        let request = server.next_for("lead already sent").await;
        let mut projection = scope.clone();
        projection["snapshotId"] = identity["snapshotId"].clone();
        before
            .result(json!({"op":"controlRun","input":{"scope":projection,
            "requestId":"pause","action":{"kind":"pauseRun"}}}))
            .await;
        submit(request, "Kept result");
        finished_while_paused(&mut before, &scope).await;
        settled_pause(&mut before, &scope).await;
        let resume = json!({"op":"controlRun","input":{"scope":projection,
            "requestId":"resume","action":{"kind":"resumeRun"}}});
        let receipt = if resume_before_cut {
            Some(before.result(resume.clone()).await)
        } else {
            None
        };
        before.child.kill().await.unwrap();
        if damage {
            let mut db = fixture_connection(root).await;
            let count = sqlx::query("UPDATE engine_argentic_session_checkpoints SET history=x''")
                .execute(&mut db)
                .await
                .unwrap()
                .rows_affected();
            assert_eq!(count, 1);
            db.close().await.unwrap();
        }
        let mut after = Process::open(root, POLICY, true).await;
        if !resume_before_cut {
            assert!(!server.has_pending_request());
        }
        if damage {
            assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
            assert_eq!(owner_transfers(root).await, 0);
        } else {
            let page = after.result(json!({"op":"inspect","query":scope})).await;
            assert_eq!(page["verdict"], Value::Null, "{page}");
            // The public projection omits false boolean flags.
            assert_eq!(
                page.get("paused"),
                (!resume_before_cut).then_some(&Value::Bool(true))
            );
            let accepted = after.result(resume).await;
            if let Some(recorded) = receipt {
                assert_eq!(accepted, recorded);
            }
            let work = server
                .next_for("deferred agent result after two waits")
                .await;
            let history = work.body["messages"].to_string();
            for text in [
                "Review this",
                "Result accepted.",
                "Second mission",
                "Message from first",
            ] {
                assert_eq!(history.matches(text).count(), 1, "{history}");
            }
            submit(work, "Done");
            assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
            assert_eq!(owner_transfers(root).await, 1);
        }
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success());
        assert!(!server.has_pending_request());
        if !damage {
            replay(root, &identity, 2).await;
        }
    }
}

#[tokio::test]
async fn paused_checkpoint_preserves_an_idle_queue_only_in_its_recorded_order() {
    for swapped in [false, true] {
        let mut server = mock_chat::Server::start().await;
        let temp = agent_fixture(&server, 4);
        let root = temp.path();
        let mut doc = mock_chat::document();
        doc["contract"] = json!("agsdl-0.7.0");
        doc["flow"] = json!({"entry":"gate","steps":{
            "gate":{"type":"approval","title":"Gate","next":{"yes":{
                "step":"task","each":["message","resources","list"],"concurrency":3
            }}},
            "task":{"type":"agent","agent":"worker","delivery":"queue","prompt":"Process item","next":"timer"},
            "timer":{"type":"wait","durationMs":100,"next":[]}
        }});
        std::fs::write(root.join("source.json"), doc.to_string()).unwrap();
        let mut before = Process::open(root, POLICY, true).await;
        let started = before.result(json!({
            "op":"start","requestId":"queued-items",
            "entry":{"deliveryId":"entry","messageJson":json!({"resources":{"list":{"value":["A","B","C","D"]}}}).to_string()}
        })).await;
        let identity = &started["receipt"]["identity"];
        let scope = json!({"systemStartId":identity["systemStartId"],"source":started["source"]});
        let gate = before.approval(&scope, None).await;
        before.result(answer(&scope, &gate, "release")).await;
        let first = server.next_for("only the first item has started").await;
        let mut projection = scope.clone();
        projection["snapshotId"] = identity["snapshotId"].clone();
        before
            .result(json!({"op":"controlRun","input":{"scope":projection,
            "requestId":"pause","action":{"kind":"pauseRun"}}}))
            .await;
        submit(first, "A");
        let cut = finished_while_paused(&mut before, &scope).await;
        assert_eq!(
            cut["items"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|a| a["value"]["phase"] == "queued")
                .count(),
            2,
            "{cut}"
        );
        settled_pause(&mut before, &scope).await;
        before.child.kill().await.unwrap();
        if swapped {
            // Both occurrences are authentic. Reversing them still violates replay.
            let mut db = fixture_connection(root).await;
            let changed = sqlx::query(
                "UPDATE engine_flow030_runs SET state_json=json_set(state_json,
                   '$.instances[0].queue[0]',state_json ->> '$.instances[0].queue[1]',
                   '$.instances[0].queue[1]',state_json ->> '$.instances[0].queue[0]')
                 WHERE state_json ->> '$.instances[0].current' IS NULL
                   AND json_array_length(state_json,'$.instances[0].queue')=2",
            )
            .execute(&mut db)
            .await
            .unwrap();
            assert_eq!(changed.rows_affected(), 1);
            db.close().await.unwrap();
        }
        let mut after = Process::open(root, POLICY, true).await;
        assert!(!server.has_pending_request());
        if swapped {
            assert_eq!(verdict(&mut after, &scope, identity).await, "interrupted");
            assert_eq!(owner_transfers(root).await, 0);
        } else {
            assert_eq!(
                finished_while_paused(&mut after, &scope).await["items"],
                cut["items"]
            );
            after
                .result(json!({"op":"controlRun","input":{"scope":projection,
                "requestId":"resume","action":{"kind":"resumeRun"}}}))
                .await;
            for (position, item) in ["B", "C", "D"].into_iter().enumerate() {
                let work = server.next_for(item).await;
                let history = work.body["messages"].to_string();
                assert_eq!(
                    history.matches("Result accepted.").count(),
                    position + 1,
                    "{history}"
                );
                submit(work, item);
            }
            assert_eq!(verdict(&mut after, &scope, identity).await, "succeeded");
            assert_eq!(owner_transfers(root).await, 1);
        }
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success());
        assert!(!server.has_pending_request());
        let mut db = fixture_connection(root).await;
        let items: Vec<String> = sqlx::query_scalar(
            "SELECT json_extract(a.value ->> '$.itemJson','$')
             FROM engine_flow030_work_admissions w JOIN engine_flow030_runs r USING(system_id,invocation_id)
             JOIN json_each(r.state_json,'$.activations') a ON a.value ->> '$.id'=w.activation_id
             ORDER BY w.rowid",
        )
        .fetch_all(&mut db)
        .await
        .unwrap();
        db.close().await.unwrap();
        if swapped {
            assert_eq!(items, ["A"]);
        } else {
            assert_eq!(items, ["A", "B", "C", "D"]);
            assert_eq!(
                checkpoint_budget(&root.join("data/engine.sqlite")).await["remaining"],
                0
            );
            replay(root, identity, 4).await;
        }
    }
}
