use super::*;

fn free_document() -> Value {
    let mut doc = document();
    doc["agents"]["worker"]
        .as_object_mut()
        .unwrap()
        .remove("results");
    doc
}

pub(super) fn with_text(request: Request, text: &str, tool: &str, arguments: Value) {
    let message = json!({"choices":[{"index":0,"delta":{"content":text}}]});
    let tool = Request::tool_response(tool, arguments);
    request.send(
        StatusCode::OK,
        format!("data: {message}\n\n{tool}"),
        "text/event-stream",
    );
}

fn activation(state: &Value, index: usize) -> &str {
    state["activations"][index]["id"].as_str().unwrap()
}

#[tokio::test]
async fn separate_turns_and_activations_survive_reopen() {
    let mut server = Server::start().await;
    let mut doc = free_document();
    let steps = &mut doc["flow"]["steps"];
    steps["second"] = steps["read"].clone();
    steps["read"]["next"] = json!("second");
    let f = Fixture::new(&doc.to_string());
    std::fs::write(f.workspace.join("memo.txt"), "coast-37").unwrap();
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    with_text(
        server.next().await,
        "Je vérifie.",
        "read",
        json!({"path":"memo.txt"}),
    );
    send_text(server.next().await, "coast-37");
    let request = server.next().await;
    let system = &run.receipt.identity.system_start_id;
    // Holding the second request open makes the in-flight read deterministic.
    let query = api::RuntimeProjectionQuery030 {
        system_start_id: system.clone(),
        source: host.source().await,
        snapshot_id: None,
    };
    let view = host.projection(query, None).await.unwrap();
    let pending = view
        .items
        .iter()
        .find_map(|item| match item {
            api::RuntimeProjectionItem030::Activation { value } if value.physical => {
                Some(&value.id)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(
        host.read_argentic_response(system, pending).await.unwrap(),
        None
    );
    let active = host.session(system, pending).await.unwrap();
    assert!(active.physical);
    assert_eq!(active.response, SessionResponseStatus::NotAccepted);
    assert_eq!(active.checkpoint, SessionCheckpointStatus::Unavailable);
    assert_eq!(active.previous_activation_id, None);
    assert_eq!(active.selector, persistence::flow030::Instance030::New);
    assert_eq!(active.model, "local/gpt-5.5#fixture");
    assert_eq!(active.model_effort.as_deref(), Some("high"));
    assert_eq!(
        active.capabilities,
        Some(host.session_capabilities()["argentic"])
    );
    with_text(request, "0", "agsdl_submit_result", json!({}));
    let state = finish(&host, &run).await;
    assert_eq!(completed(&state)["text"], "Je vérifie.\ncoast-37");
    assert_eq!(pending, activation(&state, 1));
    let first = host
        .read_argentic_response(system, activation(&state, 0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.text.as_deref(), Some("coast-37"));
    assert_eq!(first.finished_by, ArgenticFinish::TurnEnded);
    assert!(first.results.is_empty());
    close(&host).await;
    let host = f.open().await.unwrap();
    let closed = host.session(system, pending).await.unwrap();
    assert_eq!(closed.instance_id, active.instance_id);
    assert_eq!(closed.capabilities, active.capabilities);
    assert_eq!(closed.discarded, Some(true));
    assert_eq!(closed.response, SessionResponseStatus::Available);
    assert_eq!(closed.run_verdict.as_deref(), Some("succeeded"));
    assert!(!serde_json::to_string(&closed).unwrap().contains("coast-37"));
    assert_eq!(
        host.read_argentic_response(system, activation(&state, 0))
            .await
            .unwrap(),
        Some(first)
    );
    let second = host
        .read_argentic_response(system, activation(&state, 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.text.as_deref(), Some("0"));
    assert_eq!(second.finished_by, ArgenticFinish::Submit);
    assert_eq!(
        host.read_argentic_response(system, "unknown")
            .await
            .unwrap_err()
            .code,
        "CORRELATION"
    );
    assert_eq!(
        host.read_argentic_response("unknown", activation(&state, 0))
            .await
            .unwrap_err()
            .code,
        "CORRELATION"
    );
    close(&host).await;

    std::fs::write(&f.source, free_document().to_string()).unwrap();
    let host = f.open().await.unwrap();
    assert_eq!(
        host.read_argentic_response(system, activation(&state, 0))
            .await
            .unwrap_err()
            .code,
        "CORRELATION"
    );
    close(&host).await;
}

#[tokio::test]
async fn rejected_text_never_fills_a_silent_or_report_only_submission() {
    for report in [true, false] {
        let mut server = Server::start().await;
        let mut doc = free_document();
        let worker = &mut doc["agents"]["worker"];
        worker["maxCorrections"] = json!(1);
        if report {
            worker["results"] = json!({"report":{"required":true,"mediaType":"text/plain"}});
            worker["harnessSettings"]["requiredResponse"] = json!("results.report");
        }
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, false)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        with_text(
            server.next().await,
            "Rejected",
            "agsdl_submit_result",
            json!({"results":{"unknown":true}}),
        );
        let results = if report {
            json!({"report":"0"})
        } else {
            json!({})
        };
        server
            .next()
            .await
            .tool("agsdl_submit_result", json!({"results":results}));
        let state = finish(&host, &run).await;
        assert_eq!(
            completed(&state),
            json!({"text":"Rejected","results":results})
        );
        let system = &run.receipt.identity.system_start_id;
        let id = activation(&state, 0);
        let response = host
            .read_argentic_response(system, id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.finished_by, ArgenticFinish::Submit);
        assert_eq!(response.text, None);
        if report {
            assert_eq!(response.results["report"].as_str(), r#""0""#);
        } else {
            assert!(response.results.is_empty());
        }

        // A missing physical receipt must never look like the valid silence above.
        sqlx::query("UPDATE engine_flow030_work_state SET state_json=json_remove(state_json,'$.events[#-1]')")
            .execute(&host.pool).await.unwrap();
        assert_eq!(
            host.session(system, id).await.unwrap_err().code,
            "ARGENTIC_RESPONSE_INCOMPLETE"
        );
        assert_eq!(
            host.read_argentic_response(system, id)
                .await
                .unwrap_err()
                .code,
            "ARGENTIC_RESPONSE_INCOMPLETE"
        );
        close(&host).await;
    }
}

#[tokio::test]
async fn required_text_correction_keeps_both_channels_and_checks_policy() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["harnessSettings"]["requiredResponse"] = json!("text");
    doc["agents"]["worker"]["results"]["count"] =
        json!({"required":false,"schema":{"type":"number"}});
    doc["agents"]["worker"]["maxCorrections"] = json!(1);
    let mut f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    submit_done(server.next().await);
    with_text(
        server.next().await,
        " 0\n",
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"corrected"},"count":0}}),
    );
    let state = finish(&host, &run).await;
    let system = &run.receipt.identity.system_start_id;
    let id = activation(&state, 0);
    let response = host
        .read_argentic_response(system, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.finished_by, ArgenticFinish::Submit);
    assert_eq!(response.text.as_deref(), Some(" 0\n"));
    assert_eq!(response.results["count"].as_str(), "0");
    assert_eq!(
        response.results["report"].as_str(),
        r#"{"body":"corrected"}"#
    );
    close(&host).await;

    let policy = std::fs::read_to_string(&f.policy)
        .unwrap()
        .replace("workspace", "read-only");
    std::fs::write(&f.policy, &policy).unwrap();
    f.digest = digest(policy.as_bytes());
    let host = f.open().await.unwrap();
    assert_eq!(
        host.session(system, id).await.unwrap_err().code,
        "CAPTURE_CHANGED"
    );
    assert_eq!(
        host.read_argentic_response(system, id)
            .await
            .unwrap_err()
            .code,
        "CAPTURE_CHANGED"
    );
    close(&host).await;
}

#[tokio::test]
async fn failed_and_foreign_work_cannot_supply_a_response() {
    let mut server = Server::start().await;
    let mut doc = document();
    doc["agents"]["worker"]["maxCorrections"] = json!(0);
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    submit_done(server.next().await);
    let first = finish(&host, &run).await;
    completed(&first);

    let mut next = entry().unwrap();
    next.delivery_id = "another-entry".into();
    let failed = host
        .start_with_harnesses("another-start".into(), Some(next), &opt_in())
        .await
        .unwrap();
    send_text(server.next().await, "No report");
    let state = finish(&host, &failed).await;
    assert_eq!(state["activations"][0]["result"]["kind"], "failed");
    let system = &failed.receipt.identity.system_start_id;
    let session = host.session(system, activation(&state, 0)).await.unwrap();
    assert_eq!(session.failure_code.as_deref(), Some("OUTPUT_INVALID"));
    assert_eq!(session.response, SessionResponseStatus::NotAccepted);
    assert_eq!(session.checkpoint, SessionCheckpointStatus::Unavailable);
    assert_eq!(
        host.read_argentic_response(system, activation(&state, 0))
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        host.read_argentic_response(system, activation(&first, 0))
            .await
            .unwrap_err()
            .code,
        "CORRELATION"
    );
    close(&host).await;
}

#[tokio::test]
async fn session_links_only_the_same_instance_and_reports_the_latest_import_candidate() {
    let mut server = Server::start().await;
    let mut doc = free_document();
    doc["flow"] = json!({"entry":"first","steps":{
        "first":{"type":"agent","agent":"worker","instance":"alpha","next":"other"},
        "other":{"type":"agent","agent":"worker","instance":"beta","next":"last"},
        "last":{"type":"agent","agent":"worker","instance":"alpha","next":[]}
    }});
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap()
        .with_argentic_session_checkpoints();
    let run = start(&host).await;
    for text in ["first alpha", "only beta", "last alpha"] {
        send_text(server.next().await, text);
    }
    let state = finish(&host, &run).await;
    let system = &run.receipt.identity.system_start_id;
    close(&host).await;
    let host = f.open().await.unwrap();
    let first = host.session(system, activation(&state, 0)).await.unwrap();
    let other = host.session(system, activation(&state, 1)).await.unwrap();
    let last = host.session(system, activation(&state, 2)).await.unwrap();
    assert_eq!(first.instance_id, last.instance_id);
    assert_ne!(other.instance_id, last.instance_id);
    assert!(first.previous_activation_id.is_none() && other.previous_activation_id.is_none());
    assert_eq!(
        last.previous_activation_id.as_ref(),
        Some(&first.activation_id)
    );
    assert_eq!(first.checkpoint, SessionCheckpointStatus::Unavailable);
    assert_eq!(other.checkpoint, SessionCheckpointStatus::Retained);
    assert_eq!(last.checkpoint, SessionCheckpointStatus::Retained);
    assert_eq!(
        host.read_response(system, &first.activation_id)
            .await
            .unwrap()
            .unwrap()
            .text
            .as_deref(),
        Some("first alpha")
    );
    // A readable accepted response does not imply a usable retained history.
    sqlx::query("UPDATE engine_argentic_session_checkpoints SET history=x'7B7D' WHERE system_id=? AND activation_id=?")
        .bind(system).bind(&last.activation_id).execute(&host.pool).await.unwrap();
    let damaged = host.session(system, &last.activation_id).await.unwrap();
    assert_eq!(damaged.checkpoint, SessionCheckpointStatus::Unavailable);
    assert_eq!(damaged.response, SessionResponseStatus::Available);
    close(&host).await;
}
