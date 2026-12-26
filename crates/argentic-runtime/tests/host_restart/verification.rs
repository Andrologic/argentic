use super::*;

async fn verify(host: &mut Process, scope: &Value) -> Value {
    let report = host.result(json!({"op":"verify","query":scope})).await;
    assert_eq!(report["scope"]["systemStartId"], scope["systemStartId"]);
    assert!(report["scope"]["snapshotId"].is_string());
    assert!(report["revision"].is_string());
    assert!(!report.to_string().contains("PRIVATE"));
    report
}

async fn settled_report(host: &mut Process, scope: &Value) -> Value {
    timeout(Duration::from_secs(10), async {
        loop {
            let report = verify(host, scope).await;
            if report["status"] != "unsettled" {
                return report;
            }
            assert!(report["difference"].is_string());
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Retained journals did not settle")
}

#[tokio::test]
async fn read_only_replay_checks_active_and_settled_runs_without_disclosing_a_mismatch() {
    let temp = fixture_for_contract("agsdl-0.7.0", wait_flow(3_600_000));
    let root = temp.path();
    let mut host = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut host).await;
    let request = host.approval(&scope, None).await;
    let mut wrong = scope.clone();
    wrong["snapshotId"] = json!("foreign");
    let rejected = host.send(json!({"op":"verify","query":wrong})).await;
    assert_eq!(rejected["error"]["code"], "CORRELATION");
    let active = settled_report(&mut host, &scope).await;
    assert_eq!(active["status"], "consistent", "{active}");
    assert_eq!(active["verdict"], Value::Null);
    // The independently advancing clock may update observedAtMs.
    let reread = host.approval(&scope, None).await;
    for key in ["id", "revision", "content", "status"] {
        assert_eq!(reread[key], request[key]);
    }
    let mut response = answer(&scope, &request, "review");
    response["input"]["answer"]["comment"] = json!("PRIVATE human decision");
    host.result(response).await;
    assert_eq!(verdict(&mut host, &scope, &identity).await, "succeeded");
    let settled = settled_report(&mut host, &scope).await;
    assert_eq!(settled["status"], "consistent", "{settled}");
    assert_ne!(settled["revision"], active["revision"]);
    assert_eq!(settled["difference"], Value::Null);
    let mut db = SqliteConnection::connect_with(
        &SqliteConnectOptions::new().filename(root.join("data/engine.sqlite")),
    )
    .await
    .unwrap();
    let intact: String = sqlx::query_scalar("SELECT state_json FROM engine_flow030_runs")
        .fetch_one(&mut db)
        .await
        .unwrap();
    for (field, invalid) in [
        ("$.revision", "PRIVATE revision"),
        ("$.revision", "001"),
        ("$.verdict", "PRIVATE verdict"),
        ("$.verdict", "interrupted"),
    ] {
        sqlx::query("UPDATE engine_flow030_runs SET state_json=json_set(?, ?, ?)")
            .bind(&intact)
            .bind(field)
            .bind(invalid)
            .execute(&mut db)
            .await
            .unwrap();
        let response = host.send(json!({"op":"verify","query":scope})).await;
        assert_eq!(response["error"]["code"], "CORRELATION", "{response}");
        assert!(!response.to_string().contains("PRIVATE"));
    }
    sqlx::query("UPDATE engine_flow030_runs SET state_json=json_set(?,'$.revision','99')")
        .bind(&intact)
        .execute(&mut db)
        .await
        .unwrap();
    let modified = settled_report(&mut host, &scope).await;
    assert_eq!(modified["status"], "diverged", "{modified}");
    assert_eq!(modified["difference"], "flow");
    sqlx::query("UPDATE engine_flow030_runs SET state_json=?")
        .bind(intact)
        .execute(&mut db)
        .await
        .unwrap();
    // Change only a journal copy, leaving the operator projection intact.
    let rows = sqlx::query(
        "UPDATE engine_flow030_events SET event_json=json_set(event_json,'$.expectedRevision','PRIVATE-incorrect') WHERE event_id='start:enter'",
    ).execute(&mut db).await.unwrap();
    assert_eq!(rows.rows_affected(), 1);
    let damaged = settled_report(&mut host, &scope).await;
    assert_eq!(damaged["status"], "diverged", "{damaged}");
    assert_eq!(damaged["difference"], "flow");
    assert_eq!(damaged["verdict"], "succeeded");
    assert_eq!(damaged["revision"], settled["revision"]);
    assert_eq!(damaged, verify(&mut host, &scope).await);
    db.close().await.unwrap();
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn operator_can_import_a_continuous_checkpoint_once_under_a_new_start_key() {
    let mut server = mock_chat::Server::start().await;
    let temp = agent_fixture(&server, 10);
    let root = temp.path();
    let path = root.join("source.json");
    let mut doc: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    doc["flow"] = json!({"entry":"first","steps":{"first":{
        "type":"agent","agent":"worker","instance":"alpha","prompt":"Same mission","next":[]
    }}});
    std::fs::write(path, doc.to_string()).unwrap();
    let mut command = Process::command(root, POLICY, false);
    command.arg("--retain-checkpoints");
    let mut before = Process::spawn(command).await;
    let (identity, scope) = start(&mut before).await;
    submit(server.next().await, "PRIVATE original");
    assert_eq!(verdict(&mut before, &scope, &identity).await, "succeeded");
    let page = before.result(json!({"op":"inspect","query":scope})).await;
    let activation = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|it| it["kind"] == "activation")
        .unwrap()["value"]["id"]
        .clone();
    let previous = &identity["systemStartId"];
    let session = before
        .result(json!({"op":"session","systemStartId":previous,"activationId":activation}))
        .await;
    assert_eq!(session["checkpoint"], "retained", "{session}");
    let original = json!({"op":"response","systemStartId":previous,"activationId":activation});
    let result = before.result(original.clone()).await;
    assert!(result.to_string().contains("PRIVATE original"));
    before.result(json!({"op":"quit","approved":[]})).await;
    assert!(before.child.wait().await.unwrap().success());

    // Using an existing checkpoint does not implicitly opt into retaining
    // the new history or resuming unrelated runs on the next restart.
    let next = json!({
        "op":"startFromCheckpoint", "requestId":"follow-up",
        "entry":{"deliveryId":"entry-2","messageJson":"{\"prompt\":\"Next request\"}"},
        "checkpoint":{"systemStartId":previous,"activationId":activation}
    });
    // Reapproving different bytes is a different policy even when the
    // parsed permissions happen to be identical.
    let updated = [POLICY, b"\n"].concat();
    std::fs::write(root.join("policy.json"), &updated).unwrap();
    let mut changed_policy = Process::open(root, &updated, false).await;
    assert_eq!(
        changed_policy.send(next.clone()).await["error"]["code"],
        "ARGENTIC_SESSION_CONTEXT_CHANGED"
    );
    changed_policy
        .result(json!({"op":"quit","approved":[]}))
        .await;
    assert!(changed_policy.child.wait().await.unwrap().success());
    std::fs::write(root.join("policy.json"), POLICY).unwrap();
    let mut host = Process::open(root, POLICY, false).await;
    let mut wrong = next.clone();
    wrong["checkpoint"]["activationId"] = json!("other");
    assert_eq!(
        host.send(wrong.clone()).await["error"]["code"],
        "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE"
    );
    let response = host.result(next.clone()).await;
    let id = &response["receipt"]["identity"];
    assert_ne!(&id["systemStartId"], previous);
    let imported = json!({"systemStartId":id["systemStartId"],"source":response["source"]});
    let request = server.next_for("imported conversation").await;
    let history = request.body["messages"].to_string();
    for marker in ["Review this", "PRIVATE original", "Next request"] {
        assert_eq!(history.matches(marker).count(), 1, "{history}");
    }
    submit(request, "PRIVATE next");
    assert_eq!(verdict(&mut host, &imported, id).await, "succeeded");
    assert_eq!(host.result(next.clone()).await, response);
    assert_eq!(host.send(wrong).await["error"]["code"], "CORRELATION");
    assert_eq!(host.result(original).await, result);
    for query in [&scope, &imported] {
        let report = settled_report(&mut host, query).await;
        assert_eq!(report["status"], "consistent", "{report}");
    }
    assert!(!server.has_pending_request());
    host.child.kill().await.unwrap();
    let mut reopened = Process::open(root, POLICY, false).await;
    assert_eq!(reopened.result(next.clone()).await, response);
    let mut db = SqliteConnection::connect_with(
        &SqliteConnectOptions::new().filename(root.join("data/engine.sqlite")),
    )
    .await
    .unwrap();
    let mut damaged = next.clone();
    damaged["requestId"] = json!("fresh-import");
    damaged["entry"]["deliveryId"] = json!("entry-3");
    let system = previous.as_str().unwrap();
    let initial: String = sqlx::query_scalar(
        "SELECT event_json FROM engine_flow030_events WHERE system_id=? AND event_id='start:enter'",
    )
    .bind(system)
    .fetch_one(&mut db)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE engine_flow030_events SET event_json=json_set(event_json,'$.expectedRevision','invalid') WHERE system_id=? AND event_id='start:enter'",
    ).bind(system).execute(&mut db).await.unwrap();
    assert_eq!(verify(&mut reopened, &scope).await["status"], "diverged");
    assert_eq!(reopened.result(next.clone()).await, response);
    assert_eq!(
        reopened.send(damaged.clone()).await["error"]["code"],
        "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE"
    );
    sqlx::query(
        "UPDATE engine_flow030_events SET event_json=? WHERE system_id=? AND event_id='start:enter'",
    ).bind(initial).bind(system).execute(&mut db).await.unwrap();
    assert_eq!(verify(&mut reopened, &scope).await["status"], "consistent");
    // The history is still valid JSON, but no longer matches the original
    // provider attempt. No additional checkpoint was retained on the import.
    let changed = sqlx::query(
        "UPDATE engine_argentic_session_checkpoints SET history=CAST(replace(CAST(history AS TEXT),'PRIVATE original','PRIVATE altered') AS BLOB) WHERE length(history)>0",
    ).execute(&mut db).await.unwrap();
    assert_eq!(changed.rows_affected(), 1);
    db.close().await.unwrap();
    let session = reopened
        .result(json!({"op":"session","systemStartId":previous,"activationId":activation}))
        .await;
    assert_eq!(session["checkpoint"], "unavailable");
    // A prior receipt remains idempotent. A fresh import is refused before Start.
    assert_eq!(reopened.result(next).await, response);
    assert_eq!(
        reopened.send(damaged).await["error"]["code"],
        "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE"
    );
    assert_eq!(
        reopened
            .result(json!({"op":"runs"}))
            .await
            .as_array()
            .unwrap()
            .len(),
        2
    );
    reopened.result(json!({"op":"quit","approved":[]})).await;
    assert!(reopened.child.wait().await.unwrap().success());
    assert!(!server.has_pending_request());
}
