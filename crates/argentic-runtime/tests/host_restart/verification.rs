use super::*;

async fn verify(host: &mut Process, scope: &Value) -> Value {
    let report = host.result(json!({"op":"verify","query":scope})).await;
    assert_eq!(report["scope"]["systemStartId"], scope["systemStartId"]);
    assert!(report["scope"]["snapshotId"].is_string());
    assert!(report["revision"].is_string());
    assert!(!report.to_string().contains("PRIVATE"));
    report
}

pub(super) async fn settled_report(host: &mut Process, scope: &Value) -> Value {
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
async fn displaced_start_key_never_opens_a_second_run_or_redirects_a_command() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    // The delivery key is independent. A second Start using the vacated
    // request key would otherwise pass the delivery uniqueness check.
    let (identity, original) = start(&mut before).await;
    before.approval(&original, None).await;
    let healthy = before
        .result(json!({
            "op":"start","requestId":"other",
            "entry":{"deliveryId":"other-entry","messageJson":"{}"}
        }))
        .await;
    let other = json!({"systemStartId":healthy["receipt"]["identity"]["systemStartId"],
        "source":healthy["source"]});
    let request = before.approval(&other, None).await;
    corrupt(
        root,
        Some("engine_start030_immutable"),
        "UPDATE engine_start030_requests SET request_id='displaced',
         request_json=json_set(request_json,'$.requestId','displaced')
         WHERE request_id='start-approval-run'",
    )
    .await;

    async fn assert_isolated(host: &mut Process, other: &Value) {
        for key in ["start-approval-run", "displaced"] {
            for command in [
                json!({"op":"lookupRun","requestId":key}),
                json!({"op":"start","requestId":key,"entry":{"deliveryId":key,"messageJson":"{}"}}),
            ] {
                let reply = host.send(command).await;
                assert_eq!(reply["error"]["code"], "CORRELATION", "{reply}");
            }
        }
        let all = host.send(json!({"op":"runs"})).await;
        assert_eq!(all["error"]["code"], "CORRELATION");
        let page = host.result(json!({"op":"runs","page":{}})).await;
        assert_eq!(page["unavailableRuns"], 1);
        assert_eq!(page["nextPage"], Value::Null);
        let found = host
            .result(json!({"op":"lookupRun","requestId":"other"}))
            .await;
        assert_eq!(found["runs"], page["runs"]);
        assert_eq!(found["runs"].as_array().unwrap().len(), 1);
        assert_eq!(
            found["runs"][0]["receipt"]["identity"]["systemStartId"],
            other["systemStartId"]
        );
    }

    assert_isolated(&mut before, &other).await;
    assert_eq!(
        verify(&mut before, &original).await["difference"],
        "capture"
    );
    before.child.kill().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    assert_isolated(&mut after, &other).await;
    assert_eq!(owner_transfers(root).await, 1);
    assert_eq!(
        verdict(&mut after, &original, &identity).await,
        "interrupted"
    );
    let report = settled_report(&mut after, &original).await;
    assert_eq!(report["status"], "diverged");
    assert_eq!(report["difference"], "capture");
    assert_eq!(after.approval(&other, None).await["id"], request["id"]);
    after.result(answer(&other, &request, "still-safe")).await;
    assert_eq!(
        verdict(&mut after, &other, &healthy["receipt"]["identity"]).await,
        "succeeded"
    );
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn start_retry_needs_the_original_message_and_enter_effects() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut host = Process::open(root, POLICY, true).await;
    let original = r#"{"resources":{"n":{"value":9007199254740993.00}}}"#;
    let command = |request: &str, message: &str| {
        json!({
            "op":"start","requestId":request,
            "entry":{"deliveryId":format!("entry-{request}"),"messageJson":message}
        })
    };
    for key in ["effects", "message", "healthy"] {
        let run = host.result(command(key, original)).await;
        let scope = json!({"systemStartId":run["receipt"]["identity"]["systemStartId"],"source":run["source"]});
        host.approval(&scope, None).await;
        assert_eq!(host.result(command(key, original)).await, run);
    }
    let changed = original.replace(".00", ".0");
    corrupt(
        root, Some("engine_start030_immutable"),
        "UPDATE engine_start030_requests SET request_json=json_set(request_json,'$.entry.messageJson',
         replace(json_extract(request_json,'$.entry.messageJson'),'.00','.0')) WHERE request_id='message'",
    ).await;
    corrupt(
        root, Some("engine_start030_immutable"),
        "UPDATE engine_start030_requests SET receipt_json=json_set(receipt_json,'$.enter',
         json((SELECT receipt_json->'$.enter' FROM engine_start030_requests WHERE request_id='healthy')))
         WHERE request_id='effects'",
    ).await;
    for both in [false, true] {
        if both {
            host.child.kill().await.unwrap();
            // Matching journal copies still need the reducer's record
            // and effects belonging to this system, invocation and event.
            corrupt(
                root, None,
                "UPDATE engine_flow030_events SET receipt_json=(
                 SELECT receipt_json->'$.enter' FROM engine_start030_requests WHERE request_id='effects')
                 WHERE event_id='start:enter' AND system_id=(
                 SELECT system_id FROM engine_start030_requests WHERE request_id='effects')",
            ).await;
            host = Process::open(root, POLICY, true).await;
        }
        for key in ["effects", "message"] {
            let message = if key == "message" {
                changed.as_str()
            } else {
                original
            };
            for attempt in [
                command(key, message),
                json!({"op":"lookupRun","requestId":key}),
            ] {
                let reply = host.send(attempt).await;
                assert_eq!(
                    reply["error"]["code"], "CORRELATION",
                    "{key} {both} {reply}"
                );
            }
        }
        let page = host.result(json!({"op":"runs","page":{}})).await;
        assert_eq!(page["unavailableRuns"], 2);
        assert_eq!(page["runs"].as_array().unwrap().len(), 1);
        let ok = host.result(command("healthy", original)).await;
        assert_eq!(page["runs"][0]["receipt"], ok["receipt"]);
    }
    let ids = host.result(json!({"op":"activeRuns"})).await;
    host.result(json!({"op":"quit","approved":ids["systemStartIds"]}))
        .await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn a_missing_start_delivery_registration_never_frees_the_delivery_id() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut host = Process::open(root, POLICY, true).await;
    let (_, scope) = start(&mut host).await;
    host.approval(&scope, None).await;
    host.child.kill().await.unwrap();
    corrupt(
        root,
        Some("engine_start030_entry_retained"),
        "DELETE FROM engine_start030_entries WHERE delivery_id='entry'",
    )
    .await;
    let mut host = Process::open(root, POLICY, true).await;
    let new_start = |delivery: &str| {
        json!({
            "op":"start","requestId":"other",
            "entry":{"deliveryId":delivery,"messageJson":"{}"}
        })
    };
    let reply = host.send(new_start("entry")).await;
    assert_eq!(reply["error"]["code"], "CONFLICT", "{reply}");
    assert_eq!(reply["error"]["pointer"], "/entry/deliveryId");
    let ok = host.result(new_start("unused")).await;
    let id = &ok["receipt"]["identity"]["systemStartId"];
    assert_ne!(*id, scope["systemStartId"]);
    host.result(json!({"op":"quit","approved":[id]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn approval_preserves_literal_json_keys_through_delivery_and_replay() {
    let temp = fixture_for_contract("agsdl-0.7.0", wait_flow(3_600_000));
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let message = r#"{"resources":{"guide":{"value":{"$serde_json::private::Number":"hello","$serde_json::private::RawValue":"literal"}}}}"#;
    let run = before
        .result(json!({
            "op":"start","requestId":"literal-keys",
            "entry":{"deliveryId":"entry","messageJson":message}
        }))
        .await;
    let identity = &run["receipt"]["identity"];
    let scope = json!({"systemStartId":identity["systemStartId"],"source":run["source"]});
    let request = before.approval(&scope, None).await;
    assert_eq!(request["content"]["message"], message);
    before.child.kill().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    let restored = after.approval(&scope, None).await;
    assert_eq!(restored["id"], request["id"]);
    assert_eq!(restored["content"]["message"], message);
    let decision = answer(&scope, &request, "confirm");
    let receipt = after.result(decision.clone()).await;
    assert_eq!(verdict(&mut after, &scope, identity).await, "succeeded");
    assert_eq!(after.result(decision).await, receipt);
    assert_eq!(
        settled_report(&mut after, &scope).await["status"],
        "consistent"
    );
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn altered_approval_is_hidden_and_refused_before_answer_and_on_reopen() {
    reject_altered_approval(false).await;
    reject_altered_approval(true).await;
}

async fn reject_altered_approval(change_id: bool) {
    let temp = fixture_for_contract("agsdl-0.7.0", wait_flow(3_600_000));
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    let original = before.approval(&scope, None).await;
    assert_eq!(original["content"]["title"], "Review");
    assert_eq!(
        settled_report(&mut before, &scope).await["status"],
        "consistent"
    );

    // Simulate a damaged copy without changing the choices or the visit.
    let update = if change_id {
        "UPDATE engine_flow030_human_requests SET request_id='00000000-0000-4000-8000-000000000001'"
    } else {
        "UPDATE engine_flow030_human_requests SET payload_json=replace(payload_json,'Review','PRIVATE')"
    };
    corrupt(root, Some("engine_flow030_human_payload_immutable"), update).await;

    let redacted = before.approval(&scope, None).await;
    assert_eq!(redacted["id"] != original["id"], change_id);
    assert_eq!(redacted["content"]["title"], "Content unavailable");
    assert_eq!(redacted["content"]["choices"], json!([]));
    assert!(!redacted.to_string().contains("PRIVATE"));
    let refused = before.send(answer(&scope, &redacted, "review")).await;
    assert_eq!(refused["error"]["code"], "CORRELATION", "{refused}");
    let report = verify(&mut before, &scope).await;
    assert_eq!(report["status"], "unsettled");
    assert_eq!(report["difference"], "human");
    before.child.kill().await.unwrap();
    let mut db = fixture_connection(root).await;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_human_submissions")
        .fetch_one(&mut db)
        .await
        .unwrap();
    assert_eq!(count, 0);
    db.close().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(owner_transfers(root).await, 0);
    assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
    let report = settled_report(&mut after, &scope).await;
    assert_eq!(report["status"], "diverged");
    assert_eq!(report["difference"], "human");
    let page = after.result(json!({"op":"humans","scope":scope})).await;
    assert_eq!(page["requests"][0]["status"], "cancelled");
    assert!(!page.to_string().contains("PRIVATE"));
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn relabelled_approval_never_accepts_a_binary_decision() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (_, scope) = start(&mut before).await;
    let request = before.approval(&scope, None).await;
    assert_eq!(
        settled_report(&mut before, &scope).await["status"],
        "consistent"
    );
    corrupt(
        root,
        Some("engine_flow030_human_payload_immutable"),
        "UPDATE engine_flow030_human_requests
         SET kind='plan',payload_json=json_object('text','PRIVATE')",
    )
    .await;
    let page = before.result(json!({"op":"humans","scope":scope})).await;
    assert_eq!(page["requests"][0]["status"], "unavailable");
    assert!(page["requests"][0].get("flowJson").is_none());
    assert!(!page.to_string().contains("PRIVATE"));
    let mut input = answer(&scope, &request, "binary");
    input["input"]["answer"] = json!({"kind":"decision","decision":"yes","comment":""});
    for _ in 0..2 {
        let response = before.send(input.clone()).await;
        assert_eq!(response["error"]["code"], "CORRELATION", "{response}");
    }
    before.child.kill().await.unwrap();
    let mut db = fixture_connection(root).await;
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM engine_flow030_human_submissions),
                (SELECT count(*) FROM engine_human_answer_ids)",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    assert_eq!(counts, (0, 0));
    db.close().await.unwrap();
}

#[tokio::test]
async fn matching_resolution_copies_still_require_the_original_clock_decision() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut host = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut host).await;
    let request = host.approval(&scope, None).await;
    let mut command = answer(&scope, &request, "without-key");
    command["input"].as_object_mut().unwrap().remove("answerId");
    host.result(command).await;
    assert_eq!(verdict(&mut host, &scope, &identity).await, "succeeded");
    assert_eq!(
        settled_report(&mut host, &scope).await["status"],
        "consistent"
    );
    corrupt(
        root,
        Some("engine_flow030_human_resolution_immutable"),
        "UPDATE engine_flow030_human_requests
         SET resolution_json=json_set(resolution_json,'$.operatorCancelled',json('true'))",
    )
    .await;
    corrupt(
        root,
        Some("engine_flow030_human_proof_immutable"),
        "UPDATE engine_flow030_human_resolution_proofs
         SET resolution_json=json_set(resolution_json,'$.operatorCancelled',json('true'))",
    )
    .await;
    let page = host.result(json!({"op":"humans","scope":scope})).await;
    assert_eq!(page["requests"][0]["status"], "unavailable");
    assert!(page["requests"][0].get("flowJson").is_none());
    assert_eq!(
        settled_report(&mut host, &scope).await["difference"],
        "human"
    );
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn consumed_approval_needs_its_clock_before_transferring_the_next_visit() {
    for (contract, trigger, mutation) in [
        (
            "agsdl-0.4.0",
            Some("engine_flow030_handoff_clock_immutable"),
            "UPDATE engine_flow030_handoff_clock SET started_ms='1'
          WHERE rowid=(SELECT min(rowid) FROM engine_flow030_handoff_clock)",
        ),
        (
            "agsdl-0.7.0",
            None,
            "UPDATE engine_flow030_human_requests SET delivery='pending'
          WHERE delivery='acknowledged'",
        ),
    ] {
        let temp = fixture_for_contract(
            contract,
            json!({
                "entry":"first","steps":{
                    "first":{"type":"approval","next":{"yes":"second"}},
                    "second":{"type":"approval","next":{"yes":[]}}
                }
            }),
        );
        let root = temp.path();
        let mut before = Process::open(root, POLICY, true).await;
        let (identity, scope) = start(&mut before).await;
        let first = before.approval(&scope, None).await;
        before.result(answer(&scope, &first, "review")).await;
        before.approval(&scope, Some(&first["id"])).await;
        assert_eq!(
            settled_report(&mut before, &scope).await["status"],
            "consistent"
        );
        before.child.kill().await.unwrap();

        // The current inert Start, both inputs and the prior decision are
        // untouched. Only replay of the consumed visit can detect the gap.
        corrupt(root, trigger, mutation).await;
        let mut after = Process::open(root, POLICY, true).await;
        assert_eq!(owner_transfers(root).await, 0);
        assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
        let report = settled_report(&mut after, &scope).await;
        assert_eq!(report["status"], "diverged", "{report}");
        assert_eq!(report["difference"], "human");
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success());
    }
}

#[tokio::test]
async fn receipts_for_identical_answers_cannot_be_exchanged_between_visits() {
    reject_transposed_receipts(false).await;
    reject_transposed_receipts(true).await;
}

async fn reject_transposed_receipts(move_submissions: bool) {
    let temp = fixture_for_contract(
        "agsdl-0.7.0",
        json!({
            "entry":"first","steps":{
                "first":{"type":"approval","title":"Review","next":{"yes":"second"}},
                "second":{"type":"approval","title":"Review","next":{"yes":"last"}},
                "last":{"type":"approval","title":"Leave open","next":{"yes":[]}}
            }
        }),
    );
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    let mut submissions = Vec::new();
    let mut receipts = Vec::new();
    let mut previous = None;
    for key in ["one", "two"] {
        let request = before.approval(&scope, previous.as_ref()).await;
        previous = Some(request["id"].clone());
        let input = answer(&scope, &request, key);
        let receipt = before.result(input.clone()).await;
        assert_eq!(before.result(input.clone()).await, receipt);
        receipts.push(receipt["receipt"].as_str().unwrap().to_owned());
        submissions.push(input);
    }
    assert_ne!(receipts[0], receipts[1]);
    before.approval(&scope, previous.as_ref()).await;
    assert_eq!(
        settled_report(&mut before, &scope).await["status"],
        "consistent"
    );
    before.child.kill().await.unwrap();

    // A copy with transposed receipts still satisfies every foreign key.
    let mut db = fixture_connection(root).await;
    let mut tx = db.begin().await.unwrap();
    if move_submissions {
        // Moving the two native submissions along with their keys preserves
        // every payload digest. The clock still binds each original receipt.
        sqlx::query("PRAGMA defer_foreign_keys=ON")
            .execute(&mut *tx)
            .await
            .unwrap();
        let ddl: String = sqlx::query_scalar(
            "SELECT sql FROM sqlite_schema WHERE name='engine_flow030_human_submission_immutable'",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        sqlx::query("DROP TRIGGER engine_flow030_human_submission_immutable")
            .execute(&mut *tx)
            .await
            .unwrap();
        let tmp = "swap".to_owned();
        for (old, new) in [
            (&receipts[0], &tmp),
            (&receipts[1], &receipts[0]),
            (&tmp, &receipts[1]),
        ] {
            sqlx::query(
                "UPDATE engine_flow030_human_submissions SET receipt_id=? WHERE receipt_id=?",
            )
            .bind(new)
            .bind(old)
            .execute(&mut *tx)
            .await
            .unwrap();
        }
        sqlx::query(sqlx::AssertSqlSafe(ddl))
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    let ddl: String = sqlx::query_scalar(
        "SELECT sql FROM sqlite_schema WHERE name='engine_human_answer_id_immutable'",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    sqlx::query("DROP TRIGGER engine_human_answer_id_immutable")
        .execute(&mut *tx)
        .await
        .unwrap();
    let changed = sqlx::query(
        "UPDATE engine_human_answer_ids SET receipt_id=CASE answer_id WHEN 'one' THEN ? ELSE ? END",
    )
    .bind(&receipts[1])
    .bind(&receipts[0])
    .execute(&mut *tx)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 2);
    sqlx::query(sqlx::AssertSqlSafe(ddl))
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(sqlx::query("PRAGMA foreign_key_check")
        .fetch_optional(&mut *tx)
        .await
        .unwrap()
        .is_none());
    tx.commit().await.unwrap();
    db.close().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(owner_transfers(root).await, 0);
    assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
    let report = settled_report(&mut after, &scope).await;
    assert_eq!(report["status"], "diverged", "{report}");
    assert_eq!(report["difference"], "human");
    let page = after.result(json!({"op":"humans","scope":scope})).await;
    for row in &page["requests"].as_array().unwrap()[..2] {
        if move_submissions {
            assert_eq!(row["status"], "unavailable");
            assert!(row.get("flowJson").is_none());
            assert_eq!(row["content"]["choices"], json!([]));
        } else {
            assert_eq!(row["status"], "consumed");
        }
    }
    for input in submissions {
        let refused = after.send(input).await;
        assert_eq!(refused["error"]["code"], "CORRELATION", "{refused}");
        assert!(!receipts.iter().any(|id| refused.to_string().contains(id)));
    }
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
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
