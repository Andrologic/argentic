use super::*;

pub(super) fn workflow(server: &mock_chat::Server, limit: u32, flow: Value) -> tempfile::TempDir {
    let temp = agent_fixture(server, limit);
    let mut doc = mock_chat::document();
    doc["contract"] = json!("agsdl-0.7.0");
    doc["flow"] = flow;
    std::fs::write(temp.path().join("source.json"), doc.to_string()).unwrap();
    temp
}

// Leave the entry prompt unset so each branch receives its own authored prompt.
async fn start_with_step_prompts(host: &mut Process) -> (Value, Value) {
    let started = host
        .result(json!({"op":"start","requestId":"native-wait",
            "entry":{"deliveryId":"entry","messageJson":"{}"}}))
        .await;
    let identity = started["receipt"]["identity"].clone();
    let scope = json!({"systemStartId":identity["systemStartId"],"source":started["source"]});
    (identity, scope)
}

pub(super) async fn assert_budget(root: &Path, spent: i64, limit: i64) {
    let mut db = fixture_connection(root).await;
    let (admissions, checkpoints, ordinal, budget): (i64, i64, i64, String) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM engine_flow030_work_admissions),
                (SELECT count(*) FROM engine_argentic_run_checkpoints), ordinal, budget_json
         FROM engine_argentic_run_checkpoints ORDER BY ordinal DESC LIMIT 1",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    db.close().await.unwrap();
    assert_eq!((admissions, checkpoints, ordinal), (spent, spent, spent));
    // Each submit() reports 12 prompt tokens and 5 completion tokens.
    assert_eq!(
        serde_json::from_str::<Value>(&budget).unwrap(),
        json!({"limit":limit, "remaining":limit-spent, "chargedTokens":17*spent})
    );
}

async fn crash_at_wait(host: &mut Process, scope: &Value, root: &Path, spent: i64, limit: i64) {
    waiting(host, scope).await;
    host.child.kill().await.unwrap();
    assert_budget(root, spent, limit).await;
}

async fn quit(mut host: Process, server: &mock_chat::Server) {
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());
    assert!(!server.has_pending_request());
}

fn check_messages(request: &mock_chat::Request, counts: &[(&str, usize)]) {
    let messages = request.body["messages"].to_string();
    for (marker, count) in counts {
        assert_eq!(
            messages.matches(marker).count(),
            *count,
            "{marker}: {messages}"
        );
    }
}

#[tokio::test]
async fn fresh_instances_do_not_make_a_direct_call_restartable() {
    let server = mock_chat::Server::start().await;
    let temp = workflow(
        &server,
        1,
        json!({"entry":"first","steps":{
            "first":{"type":"agent","agent":"worker","instance":"new","prompt":"First mission","next":"delay"},
            "delay":{"type":"wait","durationMs":1,"next":"publish"},
            "publish":{"type":"call","command":"publish","next":[]}
        }}),
    );
    let mut host = Process::open(temp.path(), POLICY, true).await;
    let entry = json!({"deliveryId":"entry","messageJson":"{}"});
    for request in [
        json!({"op":"preflight","entry":entry}),
        json!({"op":"start","requestId":"refused","entry":entry}),
    ] {
        let reply = host.send(request).await;
        assert_eq!(reply["error"]["code"], "HOST_CAPABILITY", "{reply}");
        assert!(reply["error"]["message"]
            .as_str()
            .unwrap()
            .contains("direct host call"));
    }
    quit(host, &server).await;
}

#[tokio::test]
async fn an_extension_with_the_same_argentic_profile_cannot_adopt_a_shared_budget() {
    use argentic_runtime::harness::{ArgenticAdapter030, HarnessRegistry030};

    let mut server = mock_chat::Server::start().await;
    let temp = agent_document(&server, "new");
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (_, scope) = start(&mut before).await;
    submit(server.next().await, "First result");
    crash_at_wait(&mut before, &scope, root, 1, 2).await;

    // Keep the advertised adapter identity, capabilities and provider profile
    // identical. register() alone does not grant the built-in restart contract.
    let config =
        serde_json::from_slice(&std::fs::read(root.join("argentic.json")).unwrap()).unwrap();
    let mut registry = HarnessRegistry030::default();
    registry
        .register(std::sync::Arc::new(
            ArgenticAdapter030::new(config).unwrap(),
        ))
        .unwrap();
    let allowed = ["argentic".to_owned()].into();
    let host = Host::open_resuming(
        HostOptions::new(
            &root.join("data"),
            &root.join("workspace"),
            &root.join("source.json"),
            &root.join("policy.json"),
            &format!("{:x}", Sha256::digest(POLICY)),
        ),
        &allowed,
        |host| Ok(host.with_harnesses(registry)),
    )
    .await
    .unwrap();
    assert!(host.runs().await.unwrap()[0].interrupted);
    assert!(host.active_runs().await.unwrap().is_empty());
    let refused = host
        .preflight_with_harnesses(
            Some(&argentic_runtime::api::EngineEntry {
                delivery_id: "entry".into(),
                message_json: "{}".into(),
            }),
            &allowed,
        )
        .await
        .err()
        .unwrap()
        .into_failure();
    assert_eq!(refused.code, "HOST_CAPABILITY", "{refused:?}");
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
    assert_eq!(owner_transfers(root).await, 0);
    assert!(!server.has_pending_request());
}

#[tokio::test]
async fn fresh_instances_exhaust_one_allowance_across_two_restarts() {
    let mut server = mock_chat::Server::start().await;
    let temp = workflow(
        &server,
        2,
        json!({"entry":"first","steps":{
            "first":{"type":"agent","agent":"worker","instance":"new","prompt":"First mission","next":"delay"},
            "delay":{"type":"wait","durationMs":1200,"next":"second"},
            "second":{"type":"agent","agent":"worker","instance":"new","prompt":"Second mission","next":"again"},
            "again":{"type":"wait","durationMs":1200,"next":"third"},
            "third":{"type":"agent","agent":"worker","instance":"new","prompt":"Third mission","next":[]}
        }}),
    );
    let root = temp.path();
    let mut host = Process::open(root, POLICY, true).await;
    let (identity, scope) = start_with_step_prompts(&mut host).await;
    let first = server.next().await;
    check_messages(&first, &[("First mission", 1)]);
    submit(first, "First result");
    crash_at_wait(&mut host, &scope, root, 1, 2).await;
    host = Process::open(root, POLICY, true).await;
    let second = server.next_for("fresh mission after the first wait").await;
    check_messages(
        &second,
        &[
            ("First mission", 0),
            ("Result accepted.", 0),
            ("First result", 1),
            ("Second mission", 1),
        ],
    );
    submit(second, "Second result");
    crash_at_wait(&mut host, &scope, root, 2, 2).await;
    host = Process::open(root, POLICY, true).await;
    tokio::select! {
        _ = server.receive() => panic!("a restart replenished the two-request allowance"),
        result = verdict(&mut host, &scope, &identity) => assert_eq!(result, "failed"),
    }
    quit(host, &server).await;
    assert_eq!(owner_transfers(root).await, 2);
    replay(root, &identity, 2).await;
}

async fn launch_branches(
    host: &mut Process,
    server: &mut mock_chat::Server,
) -> (Value, Value, mock_chat::Request, mock_chat::Request) {
    let (identity, scope) = start_with_step_prompts(host).await;
    let gate = host.approval(&scope, None).await;
    host.result(answer(&scope, &gate, "gate")).await;
    // Require two outstanding requests. Their arrival order is unconstrained.
    let a = server.next_for("first parallel request").await;
    let b = server.next_for("second parallel request").await;
    let (left, right) = if a.body["messages"].to_string().contains("Left mission") {
        (a, b)
    } else {
        (b, a)
    };
    check_messages(&left, &[("Left mission", 1), ("Right mission", 0)]);
    check_messages(&right, &[("Right mission", 1), ("Left mission", 0)]);
    (identity, scope, left, right)
}

async fn finish_right(host: &mut Process, scope: &Value, right: mock_chat::Request) {
    submit(right, "Right result");
    // Keep the first declared branch pending through the physical end of the second.
    timeout(mock_chat::WAIT_FOR, async {
        loop {
            let page = host.result(json!({"op":"inspect","query":scope})).await;
            if page["items"].as_array().unwrap().iter().any(|item| {
                let active = &item["value"];
                item["kind"] == "activation"
                    && active["step"] == json!(["right"])
                    && active["phase"] == "done"
                    && active["physical"] == false
            }) {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("right branch never completed independently");
}

#[tokio::test]
async fn parallel_fresh_instances_finish_in_reverse_and_resume_once_after_the_join() {
    let mut server = mock_chat::Server::start().await;
    let temp = workflow(
        &server,
        3,
        json!({"entry":"gate","steps":{
            "gate":{"type":"approval","title":"Gate","next":{"yes":["left","right"]}},
            "left":{"type":"agent","agent":"worker","instance":"new","prompt":"Left mission","next":"gather"},
            "right":{"type":"agent","agent":"worker","instance":"new","prompt":"Right mission","next":"gather"},
            "gather":{"type":"join","next":"delay"},
            "delay":{"type":"wait","durationMs":1200,"next":"last"},
            "last":{"type":"agent","agent":"worker","instance":"new","prompt":"Final mission","next":[]}
        }}),
    );
    let root = temp.path();
    let mut host = Process::open(root, POLICY, true).await;
    let (identity, scope, left, right) = launch_branches(&mut host, &mut server).await;
    finish_right(&mut host, &scope, right).await;
    submit(left, "Left result");
    crash_at_wait(&mut host, &scope, root, 2, 3).await;
    host = Process::open(root, POLICY, true).await;
    let last = server
        .next_for("fresh mission after the join and wait")
        .await;
    check_messages(
        &last,
        &[
            ("Left mission", 0),
            ("Right mission", 0),
            ("Result accepted.", 0),
            ("Left result", 1),
            ("Right result", 1),
            ("Final mission", 1),
        ],
    );
    submit(last, "Joined");
    assert_eq!(verdict(&mut host, &scope, &identity).await, "succeeded");
    quit(host, &server).await;
    assert_budget(root, 3, 3).await;
    let mut db = fixture_connection(root).await;
    let histories: i64 =
        sqlx::query_scalar("SELECT count(*) FROM engine_argentic_session_checkpoints")
            .fetch_one(&mut db)
            .await
            .unwrap();
    db.close().await.unwrap();
    assert_eq!(histories, 0);
    assert_eq!(owner_transfers(root).await, 1);
    replay(root, &identity, 1).await;
}

#[tokio::test]
async fn named_conversations_restore_their_own_histories_and_share_fresh_work_costs() {
    let mut server = mock_chat::Server::start().await;
    let temp = workflow(
        &server,
        5,
        json!({"entry":"first","steps":{
            "first":{"type":"agent","agent":"worker","instance":"alpha","prompt":"Alpha opening","next":"second"},
            "second":{"type":"agent","agent":"worker","instance":"beta","prompt":"Beta opening","next":"fresh"},
            "fresh":{"type":"agent","agent":"worker","instance":"new","prompt":"Fresh mission","next":"delay"},
            "delay":{"type":"wait","durationMs":1200,"next":"third"},
            "third":{"type":"agent","agent":"worker","instance":"alpha","prompt":"Alpha followup","next":"again"},
            "again":{"type":"wait","durationMs":1200,"next":"fourth"},
            "fourth":{"type":"agent","agent":"worker","instance":"beta","prompt":"Beta followup","next":[]}
        }}),
    );
    let root = temp.path();
    let mut host = Process::open(root, POLICY, true).await;
    let (identity, scope) = start_with_step_prompts(&mut host).await;
    let first = server.next().await;
    check_messages(&first, &[("Alpha opening", 1)]);
    submit(first, "First result");
    let second = server.next().await;
    check_messages(&second, &[("Alpha opening", 0), ("Beta opening", 1)]);
    submit(second, "Second result");
    let fresh = server.next().await;
    check_messages(
        &fresh,
        &[
            ("Alpha opening", 0),
            ("Beta opening", 0),
            ("Fresh mission", 1),
        ],
    );
    submit(fresh, "Fresh result");
    crash_at_wait(&mut host, &scope, root, 3, 5).await;

    host = Process::open(root, POLICY, true).await;
    let third = server.next_for("alpha after the first restart").await;
    check_messages(
        &third,
        &[
            ("Alpha opening", 1),
            ("Beta opening", 0),
            ("Fresh mission", 0),
            ("Result accepted.", 1),
            ("Fresh result", 1),
            ("Alpha followup", 1),
        ],
    );
    submit(third, "Third result");
    crash_at_wait(&mut host, &scope, root, 4, 5).await;

    host = Process::open(root, POLICY, true).await;
    let fourth = server.next_for("beta after the second restart").await;
    check_messages(
        &fourth,
        &[
            ("Alpha opening", 0),
            ("Beta opening", 1),
            ("Fresh mission", 0),
            ("Result accepted.", 1),
            ("Alpha followup", 0),
            ("Third result", 1),
            ("Beta followup", 1),
        ],
    );
    submit(fourth, "Done");
    assert_eq!(verdict(&mut host, &scope, &identity).await, "succeeded");
    quit(host, &server).await;
    assert_budget(root, 5, 5).await;
    assert_eq!(owner_transfers(root).await, 2);
    replay(root, &identity, 2).await;
}

#[tokio::test]
async fn wait_cannot_mask_active_work_or_a_missing_budget_checkpoint() {
    for active in [true, false] {
        let mut server = mock_chat::Server::start().await;
        let temp = workflow(
            &server,
            3,
            json!({"entry":"gate","steps":{
                "gate":{"type":"approval","title":"Gate","next":{"yes":["left","right"]}},
                "left":{"type":"agent","agent":"worker","instance":"new","prompt":"Left mission","next":"delay"},
                "right":{"type":"agent","agent":"worker","instance":"new","prompt":"Right mission","next":[]},
                "delay":{"type":"wait","durationMs":86400000,"next":"last"},
                "last":{"type":"agent","agent":"worker","instance":"new","prompt":"Final mission","next":[]}
            }}),
        );
        let root = temp.path();
        let mut host = Process::open(root, POLICY, true).await;
        let (identity, scope, left, right) = launch_branches(&mut host, &mut server).await;
        let outstanding = if active {
            Some(right)
        } else {
            finish_right(&mut host, &scope, right).await;
            None
        };
        submit(left, "Left result");
        waiting(&mut host, &scope).await;
        host.child.kill().await.unwrap();
        if !active {
            // A valid final balance alone cannot account for every admission.
            assert_budget(root, 2, 3).await;
            corrupt(
                root,
                Some("engine_argentic_run_checkpoints_retained"),
                "DELETE FROM engine_argentic_run_checkpoints WHERE ordinal=1",
            )
            .await;
        }
        host = Process::open(root, POLICY, true).await;
        assert_eq!(verdict(&mut host, &scope, &identity).await, "interrupted");
        assert_eq!(owner_transfers(root).await, 0);
        quit(host, &server).await;
        drop(server);
        drop(outstanding);
    }
}
