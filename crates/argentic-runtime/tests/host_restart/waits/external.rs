//! No network provider. The CLI peers reject session reuse and record each invocation.
use super::*;
use std::{fs, os::unix::fs::PermissionsExt};

fn workflow(native: Option<&mock_chat::Server>, delay: u64) -> tempfile::TempDir {
    let temp = native.map_or_else(|| fixture(json!({})), |server| agent_fixture(server, 2));
    let root = temp.path();
    let mut doc = mock_chat::document();
    doc["contract"] = json!("agsdl-0.7.0");
    let peer = include_str!("../../support/cli_peer.py").replace(
        "data = sys.stdin.read()",
        "with Path(__file__).with_suffix('.launches').open('a') as log:\n    print('start', file=log)\ndata = sys.stdin.read()",
    );
    for (name, binary, model, settings) in [
        (
            "claude-code",
            "claude",
            "claude-sonnet-4-6",
            json!({"maxTurns":5}),
        ),
        ("opencode", "opencode", "local/fixture", json!({"steps":5})),
    ] {
        let path = root.join(binary);
        fs::write(&path, &peer).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(
            root.join(format!("{name}.json")),
            json!({
                "models":[model],"executable":path,"apiKeyEnv":"CARGO_PKG_NAME"
            })
            .to_string(),
        )
        .unwrap();
        let mut agent = doc["agents"]["worker"].clone();
        agent.as_object_mut().unwrap().remove("model");
        agent["harness"] = json!(name);
        agent["harnessSettings"] = settings;
        doc["agents"][binary] = agent;
    }
    doc["flow"] = json!({"entry":"draft","steps":{
        "draft":{"type":"agent","agent":"claude","instance":"new","prompt":"Draft","next":"review"},
        "review":{"type":"agent","agent":"opencode","instance":"new","prompt":"Review","next":"delay"},
        "delay":{"type":"wait","durationMs":delay,"next":"again"},
        "again":{"type":"agent","agent":"claude","instance":"new","prompt":"Confirm","next":[]}
    }});
    if native.is_some() {
        doc["flow"]["entry"] = json!("first");
        let steps = &mut doc["flow"]["steps"];
        steps["first"] =
            json!({"type":"agent","agent":"worker","prompt":"First mission","next":"draft"});
        steps["again"]["next"] = json!("last");
        steps["last"] = json!({"type":"agent","agent":"worker","prompt":"Last mission","next":[]});
    } else {
        doc["agents"].as_object_mut().unwrap().remove("worker");
    }
    fs::write(root.join("source.json"), doc.to_string()).unwrap();
    temp
}

fn launches(root: &Path) -> [usize; 2] {
    ["claude", "opencode"].map(|name| {
        fs::read_to_string(root.join(format!("{name}.launches")))
            .unwrap_or_default()
            .lines()
            .count()
    })
}

#[tokio::test]
async fn discarded_cli_instances_cross_two_reopens_without_relaunch() {
    let temp = workflow(None, 4000);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    let (projection, deadline) = waiting(&mut before, &scope).await;
    assert_eq!(launches(root), [1, 1]);
    before.child.kill().await.unwrap();
    let mut middle = Process::open(root, POLICY, true).await;
    assert_eq!(waiting(&mut middle, &scope).await, (projection, deadline));
    assert_eq!(launches(root), [1, 1]);
    middle.child.kill().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
    assert_eq!(launches(root), [2, 1]);
    assert_eq!(owner_transfers(root).await, 2);
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
    replay(root, &identity, 1).await;
}

#[tokio::test]
async fn only_the_native_conversation_and_its_budget_survive_a_mixed_wait() {
    let mut server = mock_chat::Server::start().await;
    let temp = workflow(Some(&server), 1800);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    submit(server.next().await, "Original draft");
    waiting(&mut before, &scope).await;
    assert_eq!(launches(root), [1, 1]);
    before.child.kill().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    let last = server
        .next_for("native continuation after external works")
        .await;
    let history = last.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] != "system")
        .map(Value::to_string)
        .collect::<String>();
    for token in [
        "Original draft",
        "Result accepted.",
        "Last mission",
        "verified",
    ] {
        assert_eq!(history.matches(token).count(), 1, "{history}");
    }
    submit(last, "Last result");
    assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
    assert_eq!(launches(root), [2, 1]);
    assert_eq!(
        checkpoint_budget(&root.join("data/engine.sqlite")).await["remaining"],
        0
    );
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
    replay(root, &identity, 1).await;
}

fn update_json(path: &Path, change: impl FnOnce(&mut Value)) {
    let mut value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    change(&mut value);
    fs::write(path, value.to_string()).unwrap();
}

#[tokio::test]
async fn external_sessions_require_explicit_new_on_every_resolved_step() {
    for selector in [None, Some("named")] {
        let temp = workflow(None, 1);
        let root = temp.path();
        update_json(&root.join("source.json"), |doc| {
            let last = &mut doc["flow"]["steps"]["again"];
            if let Some(name) = selector {
                last["instance"] = json!(name);
            } else {
                last.as_object_mut().unwrap().remove("instance");
            }
        });
        let mut host = Process::open(root, POLICY, true).await;
        let reply = host
            .send(json!({"op":"preflight","entry":{
                "deliveryId":"entry","messageJson":"{}"
            }}))
            .await;
        assert_eq!(reply["error"]["code"], "HOST_CAPABILITY", "{reply}");
        assert_eq!(launches(root), [0, 0]);
        host.child.kill().await.unwrap();
    }
}

#[tokio::test]
async fn parallel_fresh_instances_are_joined_once_and_stop_disarms_the_wait() {
    let temp = workflow(None, 86400000);
    let root = temp.path();
    update_json(&root.join("source.json"), |doc| {
        doc["flow"]["entry"] = json!("gate");
        let steps = &mut doc["flow"]["steps"];
        steps["gate"] = json!({"type":"approval","title":"Gate","next":{"yes":["draft","review"]}});
        steps["draft"]["next"] = json!("gather");
        steps["review"]["next"] = json!("gather");
        steps["gather"] = json!({"type":"join","next":"delay"});
    });
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    let request = before.approval(&scope, None).await;
    before.result(answer(&scope, &request, "gate")).await;
    let retained = waiting(&mut before, &scope).await;
    assert_eq!(launches(root), [1, 1]);
    before.child.kill().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(waiting(&mut after, &scope).await, retained);
    after
        .result(json!({"op":"stop","systemStartId":identity["systemStartId"],"requestId":"stop"}))
        .await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "cancelled");
    after.child.kill().await.unwrap();
    let mut stopped = Process::open(root, POLICY, true).await;
    assert_eq!(verdict(&mut stopped, &scope, &identity).await, "cancelled");
    assert_eq!(owner_transfers(root).await, 1);
    assert_eq!(launches(root), [1, 1]);
    stopped.result(json!({"op":"quit","approved":[]})).await;
    assert!(stopped.child.wait().await.unwrap().success());
    replay(root, &identity, 0).await;
}

async fn assert_interrupted(root: &Path, identity: &Value, scope: &Value) {
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(verdict(&mut after, scope, identity).await, "interrupted");
    assert_eq!(owner_transfers(root).await, 0);
    assert_eq!(launches(root), [1, 1]);
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn no_external_adoption_for_earlier_editions_or_graphs_without_a_wait() {
    for contract in ["agsdl-0.5.0", "agsdl-0.7.0"] {
        let temp = workflow(None, 86400000);
        let root = temp.path();
        update_json(&root.join("source.json"), |doc| {
            doc["contract"] = json!(contract);
            doc["flow"]["steps"]["delay"] =
                json!({"type":"approval","title":"Gate","next":{"yes":"again"}});
        });
        let mut before = Process::open(root, POLICY, true).await;
        let (identity, scope) = start(&mut before).await;
        before.approval(&scope, None).await;
        before.child.kill().await.unwrap();
        assert_interrupted(root, &identity, &scope).await;
    }
}

async fn cut_at_external_wait() -> (tempfile::TempDir, Value, Value) {
    let temp = workflow(None, 86400000);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    waiting(&mut before, &scope).await;
    assert_eq!(launches(root), [1, 1]);
    before.child.kill().await.unwrap();
    (temp, identity, scope)
}

#[tokio::test]
async fn changed_cli_installation_or_profile_cannot_adopt_a_wait() {
    for binary in [true, false] {
        let (temp, identity, scope) = cut_at_external_wait().await;
        let root = temp.path();
        if binary {
            let path = root.join("opencode");
            let mut peer = fs::read(&path).unwrap();
            peer.push(b'\n');
            fs::write(path, peer).unwrap();
        } else {
            update_json(&root.join("claude-code.json"), |doc| {
                doc["maxTurns"] = json!(7)
            });
        }
        assert_interrupted(root, &identity, &scope).await;
    }
}

// These mutations run on isolated synthetic fixtures. Restore each trigger
// before opening the host to make recovery check the data, not a schema change.
async fn corrupt(root: &Path, trigger: Option<&str>, mutation: &'static str) {
    let mut db = fixture_connection(root).await;
    let restore = if let Some(name) = trigger {
        let sql: String = sqlx::query_scalar("SELECT sql FROM sqlite_schema WHERE name=?")
            .bind(name)
            .fetch_one(&mut db)
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TRIGGER {name}")))
            .execute(&mut db)
            .await
            .unwrap();
        Some(sql)
    } else {
        None
    };
    let affected = sqlx::query(mutation)
        .execute(&mut db)
        .await
        .unwrap()
        .rows_affected();
    assert_eq!(affected, 1, "{mutation}");
    if let Some(sql) = restore {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut db)
            .await
            .unwrap();
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn incomplete_or_misbound_external_receipts_prevent_any_adoption() {
    let cases = [
        (None,
            "UPDATE engine_flow030_clock_works SET retired=0
             WHERE rowid=(SELECT min(rowid) FROM engine_flow030_clock_works)"),
        (Some("engine_flow030_occurrence_provenance_retained"),
            "DELETE FROM engine_flow030_occurrence_provenance
             WHERE rowid=(SELECT min(rowid) FROM engine_flow030_occurrence_provenance)"),
        (None,
            "UPDATE engine_flow030_events
             SET event_json=json_set(event_json,'$.kind.WorkResult.physical.descendants_joined',json('false'))
             WHERE rowid=(SELECT min(rowid) FROM engine_flow030_events
                WHERE json_type(event_json,'$.kind.WorkResult') IS NOT NULL)"),
        (Some("engine_flow030_work_admissions_immutable"),
            "UPDATE engine_flow030_work_admissions SET policy_evidence_json='{}'
             WHERE rowid=(SELECT min(rowid) FROM engine_flow030_work_admissions)"),
        (None,
            "INSERT INTO engine_flow030_agent_mcp_http_intents
             SELECT system_id,invocation_id,activation_id,'unknown'
             FROM engine_flow030_work_admissions LIMIT 1"),
        (None,
            "INSERT INTO engine_codex_thread_bindings
             (system_id,invocation_id,activation_id,instance_id,thread_digest,binding_digest)
             SELECT system_id,invocation_id,activation_id,'foreign',zeroblob(32),zeroblob(32)
             FROM engine_flow030_work_admissions LIMIT 1"),
        (None,
            "UPDATE engine_flow030_runs
             SET state_json=json_set(state_json,'$.instances[0].discarded',json('false'))"),
        (Some("engine_flow030_route_source_immutable"),
            "UPDATE engine_flow030_route_source_attestations SET work_event_id=(
                SELECT work_event_id FROM engine_flow030_route_source_attestations ORDER BY rowid LIMIT 1)
             WHERE rowid=(SELECT max(rowid) FROM engine_flow030_route_source_attestations)"),
    ];
    for (trigger, mutation) in cases {
        let (temp, identity, scope) = cut_at_external_wait().await;
        corrupt(temp.path(), trigger, mutation).await;
        assert_interrupted(temp.path(), &identity, &scope).await;
    }
}

#[tokio::test]
async fn an_unused_wait_cannot_disable_ordinary_approval_recovery() {
    let temp = workflow(None, 1);
    let root = temp.path();
    update_json(&root.join("source.json"), |doc| {
        doc["compositions"] = json!({"unused":{
            "entry":"review","outputs":["done"],"steps":{
                "review":{"type":"approval","next":{"yes":"pause"}},
                "pause":{"type":"wait","durationMs":1,"next":{"output":"done"}}
            }
        }});
        doc["flow"]["entry"] = json!("gate");
        let steps = &mut doc["flow"]["steps"];
        steps["gate"] = json!({"type":"approval","title":"Gate","next":{"yes":"draft"}});
        steps["review"]["next"] = json!([]);
        steps.as_object_mut().unwrap().remove("delay");
        steps.as_object_mut().unwrap().remove("again");
    });
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    let gate = before.approval(&scope, None).await;
    before.child.kill().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(after.approval(&scope, None).await["id"], gate["id"]);
    after.result(answer(&scope, &gate, "yes")).await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
    assert_eq!(launches(root), [1, 1]);
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
    replay(root, &identity, 0).await;
}

#[tokio::test]
async fn a_wait_cannot_mask_unfinished_work_on_another_branch() {
    let mut server = mock_chat::Server::start().await;
    let temp = workflow(Some(&server), 86400000);
    let root = temp.path();
    update_json(&root.join("source.json"), |doc| {
        let steps = &mut doc["flow"]["steps"];
        steps["draft"]["next"] = json!("gate");
        steps["gate"] = json!({"type":"approval","title":"Gate","next":{"yes":["review","last"]}});
        steps["again"]["next"] = json!([]);
    });
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    submit(server.next().await, "Original draft");
    let gate = before.approval(&scope, None).await;
    before.result(answer(&scope, &gate, "yes")).await;
    let outstanding = server.next_for("parallel work before crash").await;
    waiting(&mut before, &scope).await;
    before.child.kill().await.unwrap();
    assert_interrupted(root, &identity, &scope).await;
    assert!(!server.has_pending_request());
    drop(server);
    drop(outstanding);
}
