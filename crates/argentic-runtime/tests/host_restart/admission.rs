//! Use the same Host, SQLite database and native transports for the whole
//! graph. The provider and CLI binaries are the deterministic test peers.

#[tokio::test]
async fn session_distinguishes_waiting_for_a_slot_from_an_admitted_work() {
    use super::*;

    let mut server = mock_chat::Server::start().await;
    let temp = agent_fixture(&server, 4);
    let root = temp.path();
    let mut doc = mock_chat::document();
    doc["flow"]["steps"]["read"]["next"] = json!(["first", "second", "queued"]);
    for (name, instance) in [("first", "alpha"), ("second", "beta"), ("queued", "alpha")] {
        doc["flow"]["steps"][name] = json!({
            "type":"agent","agent":"worker","instance":instance,"prompt":name,"next":[]
        });
    }
    std::fs::write(root.join("source.json"), doc.to_string()).unwrap();
    std::fs::write(root.join("limits.json"), r#"{"agents":{"global":1}}"#).unwrap();
    let mut host = Process::open(root, POLICY, false).await;
    let (identity, scope) = start(&mut host).await;
    submit(server.next().await, "lead");
    let first = server.next().await;
    let page = host.result(json!({"op":"inspect","query":scope})).await;
    let session = |step: &str| {
        let item = page["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|it| it["kind"] == "activation" && it["value"]["step"] == json!([step]))
            .unwrap();
        json!({"op":"session","systemStartId":identity["systemStartId"],"activationId":item["value"]["id"]})
    };
    let usage = host.result(json!({"op":"usage","query":scope})).await;
    for (step, phase, physical, admitted) in [
        ("read", "done", false, true),
        ("first", "running", true, true),
        ("second", "running", true, false),
        ("queued", "queued", false, false),
    ] {
        let view = host.result(session(step)).await;
        assert_eq!(view["phase"], phase, "{view}");
        assert_eq!(view["physical"], physical, "{view}");
        assert_eq!(view["admitted"], admitted, "{view}");
        assert_eq!(
            usage["activations"]
                .as_array()
                .unwrap()
                .iter()
                .any(|work| work["activationId"] == view["activationId"]),
            admitted
        );
    }
    let refused = host
        .send(json!({"op":"controlRun","input":{
            "scope":page["scope"],"requestId":"interrupt-deferred",
            "action":{"kind":"interruptWork","activationId":session("second")["activationId"]}
        }}))
        .await;
    assert_eq!(refused["error"]["code"], "OPERATOR_TRANSITION", "{refused}");
    submit(first, "one");
    submit(server.next().await, "two");
    submit(server.next().await, "three");
    assert_eq!(verdict(&mut host, &scope, &identity).await, "succeeded");
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());

    let mut reopened = Process::open(root, POLICY, false).await;
    for step in ["second", "queued"] {
        let view = reopened.result(session(step)).await;
        assert_eq!(view["admitted"], true, "{view}");
        assert_eq!(view["physical"], false);
    }
    reopened.result(json!({"op":"quit","approved":[]})).await;
    assert!(reopened.child.wait().await.unwrap().success());
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn a_full_harness_allows_another_harness_human_answer_and_stop() {
    use super::*;
    use argentic_runtime::{
        api::{EngineEntry, HumanAnswer030, HumanSubmission},
        harness::CliHarness030,
        persistence::{dto::EngineStopRequest, public030::HumanScope030},
    };
    use std::os::unix::fs::PermissionsExt;

    let mut server = mock_chat::Server::start().await;
    let temp = fixture(json!({}));
    let root = temp.path();
    let mut doc = mock_chat::document();
    let mut peer = doc["agents"]["worker"].clone();
    peer["harness"] = json!("claude-code");
    peer["harnessSettings"] = json!({"maxTurns":5});
    peer.as_object_mut().unwrap().remove("model");
    doc["agents"]["reviewer"] = peer;
    let steps = &mut doc["flow"]["steps"];
    steps["read"]["next"] = json!(["first", "second", "other", "review"]);
    for key in ["first", "second"] {
        steps[key] = json!({"type":"agent","agent":"worker","instance":"new","prompt":key});
    }
    steps["other"] =
        json!({"type":"agent","agent":"reviewer","instance":"new","prompt":"Wait here"});
    steps["review"] =
        json!({"type":"approval","title":"Review","timeoutMs":120000,"next":{"yes":[],"no":[]}});
    std::fs::write(root.join("source.json"), doc.to_string()).unwrap();
    let binary = root.join("claude");
    std::fs::write(&binary, include_str!("../support/cli_peer.py")).unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let config = serde_json::from_value(json!({
        "models":["claude-sonnet-4-6"],"executable":binary,"apiKeyEnv":"CARGO_PKG_NAME"
    }))
    .unwrap();
    let host = Host::open_with_options(HostOptions::new(
        &root.join("data"),
        &root.join("workspace"),
        &root.join("source.json"),
        &root.join("policy.json"),
        &format!("{:x}", Sha256::digest(POLICY)),
    ))
    .await
    .unwrap()
    .with_argentic(server.config(None))
    .unwrap()
    .with_cli(CliHarness030::ClaudeCode, config)
    .unwrap()
    .with_agent_limits(
        serde_json::from_value(json!({
            "global":2,
            "harnesses":{"argentic":1},
            "groups":{"shared":{"limit":2,"harnesses":["argentic","claude-code"]}}
        }))
        .unwrap(),
    )
    .unwrap();
    let entry = Some(EngineEntry {
        delivery_id: "sdk-entry".into(),
        message_json: "{}".into(),
    });
    let run = host
        .start_with_harnesses(
            "sdk-run".into(),
            entry,
            &["argentic".into(), "claude-code".into()].into(),
        )
        .await
        .unwrap();
    let scope = HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id,
        source: run.capture.source,
    };

    server.next_for("lead").await.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"done"}}}),
    );
    let first = server.next_for("first branch").await;
    assert!(first.body["messages"].to_string().contains("first"));
    let pending = futures::stream::pending::<std::io::Result<String>>();
    first.send(
        axum::http::StatusCode::OK,
        axum::body::Body::from_stream(pending),
        "text/event-stream",
    );

    let request = timeout(Duration::from_secs(30), async {
        loop {
            let page = host.humans(scope.clone(), None).await.unwrap();
            if let Some(request) = page.requests.into_iter().find(|r| r.status == "open") {
                if binary.with_extension("ready").exists() {
                    break request;
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("The deferred Start stalled an independent recipient");
    let report = host.agent_capacity();
    assert_eq!(report.global.active, 2);
    assert_eq!(report.global.waiting, 1);
    assert_eq!(report.harnesses["argentic"].waiting, 1);
    assert_eq!(report.harnesses["claude-code"].active, 1);
    assert_eq!(report.groups["shared"].active, 2);
    assert!(!server.has_pending_request());
    host.submit_person(HumanSubmission {
        answer_id: Some("reviewed".into()),
        scope: scope.clone(),
        request_id: request.id,
        expected_revision: request.revision,
        answer: HumanAnswer030::Approval {
            choice: "yes".into(),
            comment: "Reviewed".into(),
        },
    })
    .await
    .unwrap();
    timeout(
        Duration::from_secs(30),
        host.stop(EngineStopRequest {
            request_id: "stop-sdk-run".into(),
            system_start_id: scope.system_start_id,
            activation_id: None,
        }),
    )
    .await
    .expect("Stop stalled behind a deferred Start")
    .unwrap();
    // Stop acknowledges the request before the owned process and its
    // cleanups have necessarily joined. Wait for the durable retirement.
    timeout(Duration::from_secs(30), async {
        while !host.active_runs().await.unwrap().is_empty() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("The stopped run did not retire");
    host.shutdown(&[]).await.unwrap();
    assert!(
        !server.has_pending_request(),
        "Stop released a deferred branch"
    );
    assert_eq!(host.agent_capacity().global.active, 0);
    assert_eq!(host.agent_capacity().global.waiting, 0);
    host.close().await.unwrap();
}
