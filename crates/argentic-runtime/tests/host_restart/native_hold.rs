use super::*;

enum Boundary {
    Read,
    Retry,
    Answer,
    InterruptThenPause,
    Plan,
}

fn tool(request: mock_chat::Request, name: &str, args: Value) {
    let stream = mock_chat::Request::tool_response(name, args)
        .replace("data: [DONE]", "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":5}}\n\ndata: [DONE]");
    request.send(axum::http::StatusCode::OK, stream, "text/event-stream");
}

async fn exercise(boundary: Boundary, pause_run: bool, stop: bool) {
    let mut server = mock_chat::Server::start().await;
    let temp = agent_fixture(&server, 2);
    let root = temp.path();
    let mut doc = mock_chat::document();
    doc["contract"] = json!("agsdl-0.7.0");
    if matches!(boundary, Boundary::Plan) {
        doc["agents"]["worker"]["planFirst"] = json!("ask");
    }
    std::fs::write(root.join("source.json"), doc.to_string()).unwrap();
    let memo = root.join("workspace/memo.txt");
    std::fs::write(&memo, "before-interrupt").unwrap();
    let mut host = Process::open(root, POLICY, false).await;
    let (identity, scope) = start(&mut host).await;
    let first = server.next().await;
    let mut projection = scope.clone();
    projection["snapshotId"] = identity["snapshotId"].clone();
    let page = host
        .result(json!({"op":"inspect","query":projection}))
        .await;
    let id = &page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|it| it["kind"] == "activation")
        .unwrap()["value"]["id"];
    let system = &identity["systemStartId"];
    let control = |kind: &str| {
        let mut action = json!({"kind":kind});
        if kind.ends_with("Work") {
            action["activationId"] = id.clone();
        }
        json!({"op":"controlRun","input":{"scope":projection,"requestId":kind,"action":action}})
    };
    let interrupt = control(if pause_run {
        "pauseRun"
    } else {
        "interruptWork"
    });
    let (plan, response) = if matches!(boundary, Boundary::Plan) {
        tool(
            first,
            "plan",
            json!({"steps":[{"step":"Read memo.txt","status":"pending"}]}),
        );
        let request = host.approval(&scope, None).await;
        assert_eq!(
            request["content"],
            json!({"kind":"plan","plan":"- [pending] Read memo.txt"})
        );
        (Some(request), None)
    } else {
        (None, Some(first))
    };
    let ticket = host.result(interrupt.clone()).await;
    assert_eq!(host.result(interrupt).await, ticket);
    if let Some(first) = response {
        match boundary {
            Boundary::Read => tool(first, "read", json!({"path":"memo.txt"})),
            // Stopping must not wait for a long Retry-After to elapse.
            Boundary::Retry => first.throttle(if stop { 32 } else { 1 }, axum::body::Body::empty()),
            Boundary::Answer => submit(first, "single answer"),
            Boundary::InterruptThenPause => {
                host.result(control("pauseRun")).await;
                submit(first, "single answer");
            }
            Boundary::Plan => unreachable!(),
        }
    }
    let session = json!({"op":"session","systemStartId":system,"activationId":id});
    timeout(Duration::from_secs(10), async {
        loop {
            let state = host.result(session.clone()).await;
            assert_eq!(state["capabilities"]["operatorHold"], true);
            assert_eq!(state["response"], "notAccepted", "{state}");
            assert!(!server.has_pending_request(), "new request before resume");
            if state["operator"]["kind"] == "held" {
                break;
            }
            assert_eq!(state["operator"]["kind"], "holding", "{state}");
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("operator hold was never confirmed");
    if let Some(request) = plan {
        let mut decision = answer(&scope, &request, "approve-plan");
        decision["input"]["answer"] = json!({"kind":"decision","decision":"yes","comment":""});
        let receipt = host.result(decision.clone()).await;
        assert_eq!(host.result(decision).await, receipt);
        let page = host.result(json!({"op":"humans","scope":scope})).await;
        assert_eq!(page["requests"][0]["status"], "resolved");
        let mut repeat = answer(&scope, &page["requests"][0], "change-plan");
        repeat["input"]["answer"] = json!({"kind":"decision","decision":"no","comment":""});
        assert_eq!(host.send(repeat).await["error"]["code"], "CORRELATION");
        assert_eq!(
            host.result(session.clone()).await["operator"]["kind"],
            "held"
        );
        assert!(!server.has_pending_request());
    }
    std::fs::write(&memo, "read-only-after-resume").unwrap();
    if stop {
        host.result(json!({"op":"stop","requestId":"stop","systemStartId":system}))
            .await;
        assert_eq!(verdict(&mut host, &scope, &identity).await, "cancelled");
    } else {
        let resume = control(
            if pause_run || matches!(boundary, Boundary::InterruptThenPause) {
                "resumeRun"
            } else {
                "resumeWork"
            },
        );
        let ticket = host.result(resume.clone()).await;
        assert_eq!(host.result(resume).await, ticket);
        if !matches!(boundary, Boundary::Answer | Boundary::InterruptThenPause) {
            let second = server.next().await;
            if matches!(boundary, Boundary::Read) {
                let body = second.body.to_string();
                assert!(body.contains("read-only-after-resume"), "{body}");
                assert!(!body.contains("before-interrupt"));
            }
            submit(second, "continued");
        }
        assert_eq!(verdict(&mut host, &scope, &identity).await, "succeeded");
        assert_eq!(host.result(session).await["response"], "available");
    }
    host.result(json!({"op":"shutdown","approved":[system]}))
        .await;
    assert!(!server.has_pending_request());
    assert_eq!(
        host.result(json!({"op":"verify","query":scope})).await["status"],
        "consistent"
    );
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn a_held_agent_waits_to_read_until_work_or_run_resume() {
    exercise(Boundary::Read, false, false).await;
    exercise(Boundary::Read, true, false).await;
}

#[tokio::test]
async fn stop_discards_held_tools_and_transport_retries() {
    exercise(Boundary::Read, true, true).await;
    exercise(Boundary::Retry, false, true).await;
}

#[tokio::test]
async fn a_transport_retry_rechecks_run_admission() {
    exercise(Boundary::Retry, true, false).await;
}

#[tokio::test]
async fn interrupt_holds_a_final_answer_without_repeating_its_request() {
    exercise(Boundary::Answer, false, false).await;
    exercise(Boundary::InterruptThenPause, false, false).await;
}

#[tokio::test]
async fn approving_a_visible_plan_while_held_waits_for_explicit_resume() {
    exercise(Boundary::Plan, false, false).await;
    exercise(Boundary::Plan, true, false).await;
    exercise(Boundary::Plan, true, true).await;
}
