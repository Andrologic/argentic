use super::*;

async fn start_delegation(doc: Value, provider: Value) -> (Fixture, Host, RetainedStart030) {
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, true)
        .await
        .with_argentic(serde_json::from_value(provider).unwrap())
        .unwrap();
    let run = start(&host).await;
    (fixture, host, run)
}

fn assert_submission_reserved(parent: &Request) {
    assert!(has_tool(parent, "agsdl_submit_result"));
    let result = parent.body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|message| message["role"] == "tool")
        .unwrap();
    let result: Value = serde_json::from_str(result["content"].as_str().unwrap()).unwrap();
    let error = result["error"].as_str().unwrap();
    assert!(
        error.contains("reserved") && error.contains("agsdl_submit_result"),
        "{error}"
    );
}

#[tokio::test]
async fn delegation_charges_parent_turns_and_tokens() {
    for (turns, requests) in [(2, 3), (3, 3), (3, 2)] {
        let mut server = Server::start().await;
        let mut doc = delegate_document("allow");
        let settings = &mut doc["agents"]["worker"]["harnessSettings"];
        settings["maxTurns"] = json!(turns);
        settings["maxProviderRequests"] = json!(requests);
        settings["maxTotalTokens"] = json!(4096);
        settings["maxOutputTokens"] = json!(4096);
        let (_fixture, host, run) = start_delegation(doc, config(&server.base_url, None)).await;
        let parent = server.next().await;
        assert_eq!(
            parent.body["max_completion_tokens"],
            4096 - estimated_chat_input(&parent.body)
        );
        let task = Request::tool_response("delegate", json!({"task":"Report success"}));
        send_with_usage(parent, task, 15);
        let delegated = turns == 3 && requests == 3;
        if delegated {
            let child = server.next().await;
            assert!(!has_tool(&child, "agsdl_submit_result"));
            assert_eq!(
                child.body["max_completion_tokens"],
                4081 - estimated_chat_input(&child.body)
            );
            let reply = json!({"choices":[{"index":0,"delta":{"content":"Child done"},"finish_reason":"stop"}]});
            send_with_usage(child, format!("data: {reply}\n\ndata: [DONE]\n\n"), 25);
        }
        let next = server.next().await;
        assert_eq!(
            next.body["tool_choice"]["function"]["name"],
            "agsdl_submit_result"
        );
        if delegated {
            assert!(next.body["messages"].to_string().contains("Child done"));
        } else {
            assert_submission_reserved(&next);
        }
        let remaining = if delegated { 4056 } else { 4081 };
        assert_eq!(
            next.body["max_completion_tokens"],
            remaining - estimated_chat_input(&next.body)
        );
        let result = Request::tool_response(
            "agsdl_submit_result",
            json!({"results":{"report":{"body":"done"}}}),
        );
        send_with_usage(next, result, 20);
        completed(&finish(&host, &run).await);
        let rows = usage_journal(&host, &run).await;
        let used = if delegated { 3 } else { 2 };
        assert_eq!(rows.len(), used + 1);
        let usage = &rows[used]["usage"];
        assert_eq!(usage["wireAttempts"], used);
        assert_eq!(usage["remainingTurns"], turns - used);
        assert_eq!(usage["remainingRequests"], requests - used);
        assert_eq!(usage["chargedTokens"], 4096 - remaining + 20);
        assert_eq!(usage["remainingTokens"], remaining - 20);
        close(&host).await;
    }
}

#[tokio::test]
async fn delegation_reserves_only_for_required_submission_and_never_charges_a_hold() {
    for required in [false, true] {
        let mut server = Server::start().await;
        let mut doc = delegate_document("allow");
        doc["agents"]["worker"]["results"]["report"]["required"] = json!(required);
        let mut provider = config(&server.base_url, None);
        provider["maxRunProviderRequests"] = json!(2);
        let (_fixture, host, run) = start_delegation(doc, provider).await;
        let batch = json!({"choices":[{"index":0,"delta":{"tool_calls":[
            {"index":0,"id":"child","function":{"name":"delegate","arguments":r#"{"task":"Inspect the fixture"}"#}},
            {"index":1,"id":"submit","function":{"name":"agsdl_submit_result","arguments":r#"{"results":{"report":{"body":"done"}}}"#}}
        ]},"finish_reason":"tool_calls"}]});
        server.next().await.send(
            StatusCode::OK,
            format!("data: {batch}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        );
        if !required {
            let child = server.next().await;
            assert!(!has_tool(&child, "agsdl_submit_result"));
            send_text(child, "Child done.");
        }
        completed(&finish(&host, &run).await);
        let rows = usage_journal(&host, &run).await;
        let usage = &rows.last().unwrap()["usage"];
        assert_eq!(usage["runWireAttempts"], if required { 1 } else { 2 });
        assert_eq!(usage["runRemainingRequests"], u32::from(required));
        close(&host).await;
    }
}

#[tokio::test]
async fn delegation_skips_approval_when_only_the_parent_can_still_request() {
    let mut server = Server::start().await;
    let doc = delegate_document("ask");
    let mut provider = config(&server.base_url, None);
    provider["maxRunProviderRequests"] = json!(2);
    let (_fixture, host, run) = start_delegation(doc, provider).await;
    delegate_task(server.next().await);
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    let parent = tokio::select! {
        _ = pending_ask(&host, &scope) => panic!("a child cannot spend the last shared request"),
        parent = server.next() => parent,
    };
    assert_submission_reserved(&parent);
    submit_done(parent);
    completed(&finish(&host, &run).await);
    let rows = usage_journal(&host, &run).await;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2]["usage"]["runWireAttempts"], 2);
    assert_eq!(rows[2]["usage"]["runRemainingRequests"], 0);
    close(&host).await;
}

#[tokio::test]
async fn delegation_stops_consecutive_reads_before_the_last_parent_request() {
    for (turns, requests, run_limit) in [(4, 6, 6), (6, 4, 6), (6, 6, 4)] {
        let mut server = Server::start().await;
        let mut doc = delegate_document("allow");
        let settings = &mut doc["agents"]["worker"]["harnessSettings"];
        settings["maxTurns"] = json!(turns);
        settings["maxProviderRequests"] = json!(requests);
        let mut provider = config(&server.base_url, None);
        provider["maxRunProviderRequests"] = json!(run_limit);
        let (_fixture, host, run) = start_delegation(doc, provider).await;
        delegate_task(server.next().await);
        for limit in 1..=2 {
            let child = server.next().await;
            assert!(!has_tool(&child, "agsdl_submit_result"));
            assert_eq!(
                child.body["messages"]
                    .to_string()
                    .contains("Reply to the parent now"),
                limit == 2
            );
            child.tool("list", json!({"limit":limit}));
        }
        let parent = server.next().await;
        assert_submission_reserved(&parent);
        submit_done(parent);
        completed(&finish(&host, &run).await);
        let rows = usage_journal(&host, &run).await;
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[1]["usage"]["request"], "delegate");
        assert_eq!(rows[2]["usage"]["request"], "delegate");
        let usage = &rows[4]["usage"];
        assert_eq!(usage["wireAttempts"], 4);
        assert_eq!(usage["remainingTurns"], turns - 4);
        assert_eq!(usage["remainingRequests"], requests - 4);
        assert_eq!(usage["runRemainingRequests"], run_limit - 4);
        close(&host).await;
    }
}

#[tokio::test]
async fn delegation_rechecks_requests_after_model_approval() {
    let mut server = Server::start().await;
    let (mut doc, provider) = reviewer_fixture(&server);
    doc["agents"]["worker"]["permissions"] = json!({
        "preset":"read-only", "reviewer":"model", "rules":[{"action":"delegate","effect":"ask"}]
    });
    doc["agents"]["worker"]["harnessSettings"]["maxProviderRequests"] = json!(3);
    let (_fixture, host, run) = start_delegation(doc, provider).await;
    delegate_task(server.next().await);
    let reviewer = server.next().await;
    assert_eq!(reviewer.body["model"], "reviewer");
    send_text(reviewer, r#"{"verdict":"APPROVE"}"#);
    let parent = server.next().await;
    assert_submission_reserved(&parent);
    submit_done(parent);
    completed(&finish(&host, &run).await);
    let rows = usage_journal(&host, &run).await;
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[1]["usage"]["request"], "review");
    assert_eq!(rows[3]["usage"]["wireAttempts"], 3);
    close(&host).await;
}

#[tokio::test]
async fn delegation_retry_cannot_spend_the_reserved_request() {
    for (requests, run_limit, rejection, failure) in [
        (
            3,
            5,
            "Unknown parameter: reasoning_effort",
            "workRequestLimit",
        ),
        (
            5,
            3,
            "max_completion_tokens must be at most 128",
            "outputLimit",
        ),
    ] {
        let mut server = Server::start().await;
        let mut doc = delegate_document("allow");
        doc["agents"]["worker"]["harnessSettings"]["maxProviderRequests"] = json!(requests);
        let mut provider = config(&server.base_url, None);
        provider["maxRunProviderRequests"] = json!(run_limit);
        let (_fixture, host, run) = start_delegation(doc, provider).await;
        delegate_task(server.next().await);
        let child = server.next().await;
        assert!(!has_tool(&child, "agsdl_submit_result"));
        child.send(
            StatusCode::BAD_REQUEST,
            json!({"error":{"message":rejection}}).to_string(),
            "application/json",
        );
        let parent = server.next().await;
        assert_submission_reserved(&parent);
        submit_done(parent);
        completed(&finish(&host, &run).await);
        let rows = usage_journal(&host, &run).await;
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[1]["usage"]["failure"], failure);
        assert_eq!(rows[1]["usage"]["chargedTokens"], 0);
        assert_eq!(rows[1]["usage"]["wireAttempts"], 1);
        assert_eq!(rows[3]["usage"]["wireAttempts"], 3);
        assert_eq!(rows[3]["usage"]["runRemainingRequests"], run_limit - 3);
        close(&host).await;
    }
}

#[tokio::test]
async fn delegation_recognizes_the_last_child_attempt_after_a_retry() {
    let mut server = Server::start().await;
    let mut doc = delegate_document("allow");
    doc["agents"]["worker"]["harnessSettings"]["maxProviderRequests"] = json!(4);
    let (_fixture, host, run) = start_delegation(doc, config(&server.base_url, None)).await;
    delegate_task(server.next().await);
    let first = server.next().await;
    assert!(!first.body["messages"]
        .to_string()
        .contains("Reply to the parent now"));
    first.send(
        StatusCode::BAD_REQUEST,
        json!({"error":{"message":"max_completion_tokens must be at most 128"}}).to_string(),
        "application/json",
    );
    let last = server.next().await;
    assert!(!has_tool(&last, "agsdl_submit_result"));
    assert_eq!(
        last.body["messages"]
            .to_string()
            .matches("Reply to the parent now")
            .count(),
        1
    );
    send_text(last, "Child done.");
    let parent = server.next().await;
    assert!(parent.body["messages"].to_string().contains("Child done."));
    submit_done(parent);
    completed(&finish(&host, &run).await);
    let rows = usage_journal(&host, &run).await;
    assert_eq!(rows.last().unwrap()["usage"]["wireAttempts"], 4);
    close(&host).await;
}

#[tokio::test]
async fn delegation_does_not_grant_an_extra_attempt_if_the_parent_ignores_submission() {
    for (turns, requests, failure) in [(3, 5, "turnLimit"), (5, 3, "workRequestLimit")] {
        let mut server = Server::start().await;
        let mut doc = delegate_document("allow");
        let settings = &mut doc["agents"]["worker"]["harnessSettings"];
        settings["maxTurns"] = json!(turns);
        settings["maxProviderRequests"] = json!(requests);
        let (_fixture, host, run) = start_delegation(doc, config(&server.base_url, None)).await;
        delegate_task(server.next().await);
        send_text(server.next().await, "Child done.");
        let parent = server.next().await;
        assert!(parent.body["messages"].to_string().contains("Child done."));
        parent.tool("list", json!({}));
        let state = tokio::select! {
            _ = server.next() => panic!("the parent and child must share the work's budget"),
            state = finish(&host, &run) => state,
        };
        assert_eq!(state["verdict"], "failed", "{state}");
        let rows = usage_journal(&host, &run).await;
        let usage = &rows.last().unwrap()["usage"];
        assert_eq!(usage["wireAttempts"], 3);
        assert_eq!(usage["failure"], failure);
        close(&host).await;
    }
}
