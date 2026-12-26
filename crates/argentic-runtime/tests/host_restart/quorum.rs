use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

struct Review {
    temp: tempfile::TempDir,
    identity: Value,
    scope: Value,
    slow: Value,
    last: Value,
}

impl Review {
    fn document(timed: bool) -> tempfile::TempDir {
        let mut flow = json!({"entry":"gate","steps":{
            "gate":{"type":"approval","title":"Gate","next":{"yes":["slow","fast"]}},
            "slow":{"type":"approval","title":"Slow","next":{"yes":"join"}},
            "fast":{"type":"approval","title":"Fast","next":{"yes":"join"}},
            "join":{"type":"join","quorum":{"count":1,"accept":["yes"]},
                    "remaining":"stop","next":{"reached":"final","missed":[]}},
            "final":{"type":"approval","title":"Final","next":{"yes":[]}}
        }});
        if timed {
            flow["steps"]["slow"]["timeoutMs"] = json!(4_000);
        }
        fixture_for_contract("agsdl-0.7.0", flow)
    }

    async fn open_branches(host: &mut Process) -> (Value, Value, Value, Value) {
        let (identity, scope) = start(host).await;
        let gate = host.approval(&scope, None).await;
        host.result(answer(&scope, &gate, "gate")).await;
        // Both approvals must have a real owner before the quorum can stop one.
        let mut slow = host.approval(&scope, None).await;
        let mut fast = host.approval(&scope, Some(&slow["id"])).await;
        if slow["content"]["title"] == "Fast" {
            std::mem::swap(&mut slow, &mut fast);
        }
        assert_eq!(slow["content"]["title"], "Slow");
        assert_eq!(fast["content"]["title"], "Fast");
        (identity, scope, slow, fast)
    }

    async fn reach_quorum(timed: bool) -> (Self, Process) {
        let temp = Self::document(timed);
        let mut host = Process::open(temp.path(), POLICY, true).await;
        let (identity, scope, slow, fast) = Self::open_branches(&mut host).await;
        host.result(answer(&scope, &fast, "fast")).await;
        let last = host.approval(&scope, Some(&slow["id"])).await;
        assert_eq!(last["content"]["title"], "Final");
        let review = Self {
            temp,
            identity,
            scope,
            slow,
            last,
        };
        review.only_final(&mut host).await;
        let late = answer(&review.scope, &review.slow, "late");
        for _ in 0..2 {
            let reply = host.send(late.clone()).await;
            assert_eq!(reply["error"]["code"], "CORRELATION", "{reply}");
        }
        (review, host)
    }

    async fn only_final(&self, host: &mut Process) {
        let report = verification::settled_report(host, &self.scope).await;
        assert_eq!(report["status"], "consistent", "{report}");
        let page = host.result(json!({"op":"humans","scope":self.scope})).await;
        let requests = page["requests"].as_array().unwrap();
        assert_eq!(requests.len(), 4);
        let status = |r: &Value| &requests.iter().find(|q| q["id"] == r["id"]).unwrap()["status"];
        assert_eq!(status(&self.slow), "cancelled");
        assert_eq!(status(&self.last), "open");
        let inbox = host.result(json!({"op":"inbox"})).await;
        assert_eq!(inbox["requests"].as_array().unwrap().len(), 1, "{inbox}");
        assert_eq!(
            inbox["requests"][0]["systemStartId"],
            self.identity["systemStartId"]
        );
        assert_eq!(inbox["requests"][0]["requestId"], self.last["id"]);
        assert!(inbox.get("unavailableRequests").is_none());
    }

    async fn pass_deadline(&self) {
        // Count from the actual admission, including work and IO already elapsed.
        let flow: Value = serde_json::from_str(self.slow["flowJson"].as_str().unwrap()).unwrap();
        let clock = &flow["clock"]["value"];
        let ms = |key: &str| clock[key].as_str().unwrap().parse::<u64>().unwrap();
        let deadline = UNIX_EPOCH + Duration::from_millis(ms("openedAtMs") + ms("timeoutMs") + 1);
        sleep(
            deadline
                .duration_since(SystemTime::now())
                .unwrap_or_default(),
        )
        .await;
    }

    async fn reopen(&self) -> Process {
        let mut host = Process::open(self.temp.path(), POLICY, true).await;
        self.only_final(&mut host).await;
        host
    }

    async fn finish(&self, mut host: Process, transfers: i64) {
        host.result(answer(&self.scope, &self.last, "final")).await;
        assert_eq!(
            verdict(&mut host, &self.scope, &self.identity).await,
            "succeeded"
        );
        let report = verification::settled_report(&mut host, &self.scope).await;
        assert_eq!(report["status"], "consistent", "{report}");
        host.result(json!({"op":"quit","approved":[]})).await;
        assert!(host.child.wait().await.unwrap().success());
        assert_eq!(owner_transfers(self.temp.path()).await, transfers);
        let mut db = fixture_connection(self.temp.path()).await;
        let attempts: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM engine_flow030_human_submissions WHERE request_id=?),
                    (SELECT count(*) FROM engine_human_answer_ids WHERE answer_id='late')",
        )
        .bind(self.slow["id"].as_str().unwrap())
        .fetch_one(&mut db)
        .await
        .unwrap();
        assert_eq!(attempts, (0, 0));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_stopped_approval_cannot_interrupt_the_final_decision_at_expiry() {
    let (review, mut host) = Review::reach_quorum(true).await;
    review.pass_deadline().await;
    review.only_final(&mut host).await;
    review.finish(host, 0).await;
}

#[tokio::test]
async fn the_stopped_deadline_can_pass_offline_without_reopening_the_losing_choice() {
    let (review, mut host) = Review::reach_quorum(true).await;
    host.child.kill().await.unwrap();
    review.pass_deadline().await;
    let mut resumed = review.reopen().await;
    resumed.child.kill().await.unwrap();
    review.finish(review.reopen().await, 2).await;
}

#[tokio::test]
async fn a_joined_approval_requires_the_original_waiter_even_without_a_timeout() {
    let (review, mut host) = Review::reach_quorum(false).await;
    host.child.kill().await.unwrap();
    let root = review.temp.path();
    let mut db = fixture_connection(root).await;
    let (key, raw, state): (String, String, String) = sqlx::query_as(
        "SELECT event_id,event_json,state_json FROM engine_flow030_events
         JOIN engine_flow030_runs USING(system_id,invocation_id)
         WHERE event_id LIKE 'approval-stop:%'",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    let mut state: Value = serde_json::from_str(&state).unwrap();
    let body: Value = serde_json::from_str(&raw).unwrap();
    let waiter = body["kind"]["PhysicalEnded"]["evidence"]["native_receipt_id"]
        .as_str()
        .unwrap();
    let changed = raw.replace(
        &json!(waiter).to_string(),
        &json!(format!("{waiter}-other")).to_string(),
    );
    assert_ne!(raw, changed);
    // Keep both copies byte-identical. Only the original native Start
    // still identifies the waiting task that had to be joined.
    let retained = &mut state["events"][&key]["eventJson"];
    assert_eq!(*retained, raw);
    *retained = json!(changed);
    sqlx::query("UPDATE engine_flow030_events SET event_json=? WHERE event_id=?")
        .bind(changed)
        .bind(key)
        .execute(&mut db)
        .await
        .unwrap();
    sqlx::query("UPDATE engine_flow030_runs SET state_json=?")
        .bind(state.to_string())
        .execute(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(owner_transfers(root).await, 0);
    assert_eq!(
        verdict(&mut after, &review.scope, &review.identity).await,
        "interrupted"
    );
    let report = verification::settled_report(&mut after, &review.scope).await;
    assert_eq!(report["status"], "diverged", "{report}");
    assert_eq!(report["difference"], "flow", "{report}");
    assert_eq!(
        after.result(json!({"op":"inbox"})).await["requests"],
        json!([])
    );
}

#[tokio::test]
async fn an_untimed_approval_stopped_by_quorum_stays_cancelled_across_restart() {
    let (review, mut host) = Review::reach_quorum(false).await;
    host.child.kill().await.unwrap();
    review.finish(review.reopen().await, 1).await;
}

#[cfg(unix)]
#[tokio::test]
async fn racing_answers_release_one_final_decision_even_if_both_received_a_receipt() {
    let temp = Review::document(false);
    let mut server = local::listen(temp.path()).await;
    let mut a = local::attach(temp.path()).await;
    let mut b = local::attach(temp.path()).await;
    let (identity, scope, slow, fast) = Review::open_branches(&mut a).await;
    let first = answer(&scope, &fast, "fast");
    let second = answer(&scope, &slow, "slow");
    let (left, right) = tokio::join!(a.send(first.clone()), b.send(second.clone()));
    // Both answers can be retained before the first result closes its
    // sibling. A later submission can instead see an already stopped visit.
    assert!(
        left.get("result").is_some() || right.get("result").is_some(),
        "{left} {right}"
    );
    for (command, reply) in [(first, left), (second, right)] {
        if let Some(receipt) = reply.get("result") {
            assert_eq!(b.result(command).await, *receipt);
        } else {
            assert_eq!(reply["error"]["code"], "CORRELATION", "{reply}");
        }
    }
    let last = a.approval(&scope, None).await;
    assert_eq!(last["content"]["title"], "Final");
    let inbox = b.result(json!({"op":"inbox"})).await;
    assert_eq!(inbox["requests"].as_array().unwrap().len(), 1, "{inbox}");
    assert_eq!(inbox["requests"][0]["requestId"], last["id"]);
    b.result(answer(&scope, &last, "final")).await;
    assert_eq!(verdict(&mut a, &scope, &identity).await, "succeeded");
    let page = a.result(json!({"op":"humans","scope":scope})).await;
    assert_eq!(page["total"], "4");
    let report = verification::settled_report(&mut b, &scope).await;
    assert_eq!(report["status"], "consistent", "{report}");
    a.result(json!({"op":"quit","approved":[]})).await;
    local::clean_exit(&mut server).await;
}
