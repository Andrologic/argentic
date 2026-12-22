use super::*;

pub(super) fn shell_available() -> bool {
    if let Err(error) = argentic_harness::tools::shell_preflight() {
        assert_ne!(
            std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
            Ok("1"),
            "{error}"
        );
        return false;
    }
    true
}

fn check_document(command: &str, failures: usize) -> Value {
    let mut doc = document();
    let worker = &mut doc["agents"]["worker"];
    worker["permissions"] = json!("workspace");
    worker["completionCheck"] = json!({"command":command,"maxFailures":failures});
    worker["maxCorrections"] = json!(0);
    doc
}

#[tokio::test]
async fn initial_prompt_and_correction_use_the_work_contract_even_without_result_keys() {
    if !shell_available() {
        return;
    }
    let mut schemas = Vec::new();
    for (check, choice) in [(false, false), (true, false), (false, true)] {
        let required = check || choice;
        let mut server = Server::start().await;
        let mut doc = check_document("true", 0);
        let worker = doc["agents"]["worker"].as_object_mut().unwrap();
        worker.remove("results");
        worker.insert("maxCorrections".into(), json!(1));
        if !check {
            worker.remove("completionCheck");
        }
        if choice {
            doc["flow"]["steps"]["read"]["next"] = json!({"done":[], "blocked":[]});
        }
        doc["flow"]["steps"]["read"]["prompt"] = json!("Finish this task.");
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, false)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        let request = server.next().await;
        let system = request.body["messages"][0]["content"].as_str().unwrap();
        assert_eq!(
            system.contains("Finish by calling agsdl_submit_result"),
            required
        );
        assert_eq!(
            system.contains("Calling agsdl_submit_result is optional"),
            !required
        );
        let tool = request.body["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["function"]["name"] == "agsdl_submit_result")
            .unwrap();
        schemas.push(tool["function"]["parameters"].clone());
        request.tool("agsdl_submit_result", json!({"results":{"unknown":true}}));
        let request = server.next().await;
        let reply = request.body["messages"].as_array().unwrap().last().unwrap();
        assert_eq!(reply["role"], "tool");
        let feedback = reply["content"].as_str().unwrap();
        assert_eq!(feedback.contains("plain text"), !required, "{feedback}");
        assert_eq!(
            feedback.starts_with("Correct the result arguments"),
            required,
            "{feedback}"
        );
        assert!(feedback.contains("/results/unknown"), "{feedback}");
        if choice {
            request.tool("agsdl_submit_result", json!({"choice":"done"}));
        } else if check {
            request.tool("agsdl_submit_result", json!({}));
        } else {
            assert!(feedback.contains("No keys are allowed in results"));
            assert!(request.body.get("tool_choice").is_none());
            send_text(request, "Done.");
        }
        completed(&finish(&host, &run).await);
        let checks: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_work_checks")
            .fetch_one(&host.pool)
            .await
            .unwrap();
        assert_eq!(checks, i64::from(check));
        close(&host).await;
    }
    assert_eq!(schemas[0], schemas[1]);
}

#[tokio::test]
async fn completion_check_corrects_then_accepts_the_new_submission() {
    if !shell_available() {
        return;
    }
    let mut server = Server::start().await;
    let doc = check_document("if test -f fixed; then printf verified; else printf 'Exit status: 0\\nstderr:\\n'; printf 'missing file' >&2; exit 7; fi", 1);
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    super::response::with_text(
        server.next().await,
        "Rejected",
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"first"}}}),
    );
    let correction = server.next().await;
    let feedback = correction.body["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["content"]
        .as_str()
        .unwrap();
    assert!(feedback.contains("missing file"), "{feedback}");
    assert!(!feedback.contains("plain text") && !feedback.contains("Correct the result arguments"));
    correction.tool("write", json!({"path":"fixed","content":"ready"}));
    super::response::with_text(
        server.next().await,
        "coast-37",
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"corrected"}}}),
    );
    let state = finish(&host, &run).await;
    let output = completed(&state);
    assert_eq!(output["text"], "Rejected\ncoast-37");
    let response = host
        .read_argentic_response(
            &run.receipt.identity.system_start_id,
            state["activations"][0]["id"].as_str().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.text.as_deref(), Some("coast-37"));
    assert_eq!(response.finished_by, ArgenticFinish::Submit);
    assert_eq!(
        response.results["report"].as_str(),
        r#"{"body":"corrected"}"#
    );
    assert_eq!(output["results"]["report"]["body"], "corrected");
    let checks: Vec<String> =
        sqlx::query_scalar("SELECT status FROM engine_flow030_work_checks ORDER BY rowid")
            .fetch_all(&host.pool)
            .await
            .unwrap();
    assert_eq!(checks, ["ended", "ended"]);
    let events = decisions(&host).await;
    assert!(events.iter().any(|raw| {
        let row: Value = serde_json::from_str(raw).unwrap();
        let receipt: Value = serde_json::from_str(row["receiptJson"].as_str().unwrap()).unwrap();
        let d = &receipt["decision"];
        d["category"] == "check"
            && d["exitCode"] == 7
            && d["stdout"] == "Exit status: 0\nstderr:\n"
            && d["stderr"] == "missing file"
    }));
    close(&host).await;
}

#[tokio::test]
async fn completion_check_honors_exempt_choices_and_failure_budget() {
    if !shell_available() {
        return;
    }
    for choice in ["checked", "exempt"] {
        let mut server = Server::start().await;
        let mut doc = check_document("exit 8", 0);
        doc["agents"]["worker"]["completionCheck"]["choices"] = json!(["checked"]);
        doc["flow"]["steps"]["read"]["next"] = json!({"checked":[], "exempt":[]});
        let f = Fixture::new(&doc.to_string());
        let host = open(&f, false)
            .await
            .with_argentic(server.config(None))
            .unwrap();
        let run = start(&host).await;
        server.next().await.tool(
            "agsdl_submit_result",
            json!({"results":{"report":{"body":"done"}},"choice":choice}),
        );
        let state = finish(&host, &run).await;
        let checks: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_work_checks")
            .fetch_one(&host.pool)
            .await
            .unwrap();
        if choice == "checked" {
            assert_eq!(checks, 1);
            assert!(state.to_string().contains("CHECK_FAILED"), "{state}");
        } else {
            assert_eq!(checks, 0);
            completed(&state);
        }
        close(&host).await;
    }
}

#[tokio::test]
async fn completion_check_refuses_unavailable_shell_and_effective_command_restrictions_before_start(
) {
    let available = argentic_harness::tools::shell_preflight().is_ok();
    for ceiling in [
        json!("read-only"),
        json!({"preset":"workspace","rules":[{"action":"shell","match":"printf *","effect":"ask"}]}),
    ] {
        let doc = check_document("true && printf ok", 1);
        let mut f = Fixture::new(&doc.to_string());
        let mut policy: Value = serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
        policy["permissions"] = ceiling;
        let bytes = serde_json::to_vec(&policy).unwrap();
        std::fs::write(&f.policy, &bytes).unwrap();
        f.digest = digest(bytes);
        let host = open(&f, false)
            .await
            .with_argentic(serde_json::from_value(config("http://127.0.0.1:1/v1", None)).unwrap())
            .unwrap();
        let err = host
            .start_with_harnesses("refused".into(), entry(), &opt_in())
            .await
            .unwrap_err();
        assert_eq!(
            err.pointer,
            if available {
                "/agents/worker/completionCheck/command"
            } else {
                "/agents/worker/permissions"
            },
            "{err:?}"
        );
        let runs: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_runs")
            .fetch_one(&host.pool)
            .await
            .unwrap();
        assert_eq!(runs, 0);
        close(&host).await;
    }
}

#[tokio::test]
async fn completion_check_refuses_an_insufficient_work_staging_budget_before_start() {
    if !shell_available() {
        return;
    }
    let mut doc = check_document("true", 0);
    doc["agents"]["worker"]["harnessSettings"]["shellWorkStageMiB"] = json!(1);
    let fixture = Fixture::new(&doc.to_string());
    let host = open(&fixture, false)
        .await
        .with_argentic(serde_json::from_value(config("http://127.0.0.1:1/v1", None)).unwrap())
        .unwrap();
    let error = host
        .start_with_harnesses("refused".into(), entry(), &opt_in())
        .await
        .unwrap_err();
    assert_eq!(error.pointer, "/agents/worker/completionCheck");
    assert!(error.message.contains("WORK_STAGING_LIMIT"), "{error:?}");
    let runs: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_runs")
        .fetch_one(&host.pool)
        .await
        .unwrap();
    assert_eq!(runs, 0);
    close(&host).await;
}

#[tokio::test]
async fn completion_check_stop_joins_the_running_shell_with_a_referenced_decision() {
    if !shell_available() {
        return;
    }
    for grace in [250, 0] {
        stop_running_check(grace).await;
    }
}

async fn stop_running_check(grace: u32) {
    let mut server = Server::start().await;
    let mut doc = check_document("printf ready > active; sleep 60 & wait", 0);
    doc["agents"]["worker"]["harnessSettings"]["cancelGraceMs"] = json!(grace);
    doc["agents"]["worker"]["harnessSettings"]["maxOutputTokens"] = json!(8192);
    let f = Fixture::new(&doc.to_string());
    let staging = f.workspace.with_file_name("staging");
    std::fs::create_dir(&staging).unwrap();
    let mut cfg = config(&server.base_url, None);
    cfg["shellStagingDirectory"] = json!(staging);
    let host = open(&f, false)
        .await
        .with_argentic(serde_json::from_value(cfg).unwrap())
        .unwrap();
    let run = start(&host).await;
    server.next().await.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"work result ".repeat(2048)}}}),
    );
    until(async || {
        std::fs::read_dir(&staging)
            .unwrap()
            .flatten()
            .any(|entry| entry.path().join("active").exists())
    })
    .await;
    // Check admission must have decoded this decision before it could launch the shell.
    let stored_state: String = sqlx::query_scalar(
        "SELECT e.decision_json ->> '$.stateJson'
         FROM engine_flow030_work_checks c JOIN engine_flow030_work_events e
           USING (system_id, invocation_id, event_id)
         WHERE c.system_id=? AND c.invocation_id=?",
    )
    .bind(&run.receipt.identity.system_start_id)
    .bind(&run.receipt.identity.flow_invocation_id)
    .fetch_one(&host.pool)
    .await
    .unwrap();
    assert!(stored_state.starts_with("@work-state/2:"));
    host.stop(EngineStopRequest {
        request_id: "stop-check".into(),
        system_start_id: run.receipt.identity.system_start_id.clone(),
        activation_id: None,
    })
    .await
    .unwrap();
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "cancelled", "{state}");
    assert_eq!(state["activations"][0]["physical"], false, "{state}");
    assert!(!f.workspace.join("active").exists());
    assert_eq!(std::fs::read_dir(staging).unwrap().count(), 0);
    let rows = usage_journal(&host, &run).await;
    let summary = rows.last().unwrap();
    assert_eq!(summary["kind"], "argentic.workUsage");
    assert_eq!(summary["usage"]["failure"], "cancelled", "grace={grace}");
    assert_eq!(summary["usage"]["wireAttempts"], 1);
    let check: (String, String) = sqlx::query_as(
        "SELECT c.status, o.settlement_json ->> '$.joinedCheckId'
         FROM engine_flow030_work_checks c JOIN engine_flow030_outbox o
         USING (system_id,invocation_id)
         WHERE o.settlement_json ->> '$.kind'='nativeJoinedGroupStop030'
           AND c.check_id=o.settlement_json ->> '$.joinedCheckId'",
    )
    .fetch_one(&host.pool)
    .await
    .unwrap();
    assert_eq!(check.0, "ended");
    assert!(!check.1.is_empty());
    close(&host).await;
    let id = &run.receipt.identity;
    let replay = persistence::replay_verify030::verify_path030(
        &f.data.join("engine.sqlite"),
        &id.system_start_id,
        &id.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
    let replay = persistence::replay_verify030::verify_path030_with_work(
        &f.data.join("engine.sqlite"),
        &id.system_start_id,
        &id.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);

    // The work verifier must require agreement with the Stop receipt.
    use sqlx::Connection;
    let path = f.data.join("engine.sqlite");
    let mut db = sqlx::SqliteConnection::connect_with(
        &sqlx::sqlite::SqliteConnectOptions::new().filename(&path),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE engine_flow030_work_checks SET status='uncertain' WHERE check_id=?")
        .bind(check.1)
        .execute(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();
    let replay = persistence::replay_verify030::verify_path030_with_work(
        &path,
        &id.system_start_id,
        &id.flow_invocation_id,
    )
    .await;
    assert_eq!(replay.divergence.unwrap().field, "work.check.status");
}

#[tokio::test]
async fn completion_check_uses_the_filtered_workspace_and_project_write_ceiling() {
    if !shell_available() {
        return;
    }
    let mut server = Server::start().await;
    let mut doc = check_document(
        "test -f visible && test ! -e secret && ! (printf forbidden > new-file)",
        0,
    );
    doc["agents"]["worker"]["permissions"] =
        json!({"preset":"workspace","rules":[{"action":"read","effect":"deny","match":"secret"}]});
    let mut f = Fixture::new(&doc.to_string());
    for name in ["visible", "secret"] {
        std::fs::write(f.workspace.join(name), name).unwrap();
    }
    let mut policy: Value = serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
    policy["readOnly"] = json!(true);
    let bytes = serde_json::to_vec(&policy).unwrap();
    std::fs::write(&f.policy, &bytes).unwrap();
    f.digest = digest(bytes);
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    submit_done(server.next().await);
    completed(&finish(&host, &run).await);
    assert!(!f.workspace.join("new-file").exists());
    close(&host).await;
}

#[tokio::test]
async fn completion_check_bounds_both_streams_before_journaling() {
    if !shell_available() {
        return;
    }
    let mut server = Server::start().await;
    let doc = check_document("printf '%065535d' 0; printf 'é' >&2", 0);
    let f = Fixture::new(&doc.to_string());
    let host = open(&f, false)
        .await
        .with_argentic(server.config(None))
        .unwrap();
    let run = start(&host).await;
    submit_done(server.next().await);
    completed(&finish(&host, &run).await);
    let row: String = sqlx::query_scalar("SELECT json_extract(ticket_json,'$.input.eventJson') FROM engine_flow030_work_events WHERE json_extract(json_extract(ticket_json,'$.input.eventJson'),'$.event.kind')='checkEnded'")
        .fetch_one(&host.pool).await.unwrap();
    let row: Value = serde_json::from_str(&row).unwrap();
    let event = &row["event"];
    assert_eq!(event["truncated"], true);
    assert_eq!(event["stdout"].as_str().unwrap().len(), 65_535);
    assert_eq!(event["stderr"], "");
    close(&host).await;
}
