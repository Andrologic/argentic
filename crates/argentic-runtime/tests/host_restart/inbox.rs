use super::*;

async fn review(host: &mut Process, key: &str) -> (Value, Value, Value) {
    let start = host
        .result(json!({
            "op":"start","requestId":key,
            "entry":{"deliveryId":key,"messageJson":"{\"prompt\":\"Private draft\"}"}
        }))
        .await;
    let identity = start["receipt"]["identity"].clone();
    let scope = json!({"systemStartId":identity["systemStartId"],"source":start["source"]});
    let request = host.approval(&scope, None).await;
    (identity, scope, request)
}

// Exact object equality keeps private messages, choices and answers out of the list.
fn summary(key: &str, scope: &Value, request: &Value, paused: bool) -> Value {
    let flow: Value = serde_json::from_str(request["flowJson"].as_str().unwrap()).unwrap();
    let clock = &flow["clock"]["value"];
    assert!(clock["openedAtMs"].is_string());
    json!({
        "startRequestId":key, "systemStartId":scope["systemStartId"],
        "requestId":request["id"], "revision":request["revision"], "kind":"flowChoice",
        "openedAtMs":clock["openedAtMs"], "timeoutMs":clock["timeoutMs"], "paused":paused
    })
}

#[tokio::test]
async fn paused_decision_survives_an_answer_on_another_run_and_a_restart() {
    let temp = fixture_for_contract("agsdl-0.7.0", wait_flow(9_007_199_254_740_993));
    let mut host = Process::open(temp.path(), POLICY, true).await;
    let (id, scope, held) = review(&mut host, "révision-1").await;
    let (other_id, other_scope, other) = review(&mut host, "second").await;
    let mut target = scope.clone();
    target["snapshotId"] = id["snapshotId"].clone();
    let control = |action: &str| {
        json!({"op":"controlRun","input":{
            "scope":target,"requestId":action,"action":{"kind":action}
        }})
    };
    host.result(control("pauseRun")).await;
    let pending = summary("révision-1", &scope, &held, true);
    assert_eq!(pending["timeoutMs"], "9007199254740993");
    let both = host.result(json!({"op":"inbox"})).await;
    let requests = both["requests"].as_array().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests.contains(&pending));
    assert!(requests.contains(&summary("second", &other_scope, &other, false)));

    host.result(answer(&other_scope, &other, "accept-second"))
        .await;
    let remaining = json!({"requests":[pending],"nextPage":null});
    assert_eq!(host.result(json!({"op":"inbox"})).await, remaining);
    assert_eq!(
        verdict(&mut host, &other_scope, &other_id).await,
        "succeeded"
    );
    host.child.kill().await.unwrap();

    let mut host = Process::open(temp.path(), POLICY, true).await;
    assert_eq!(host.result(json!({"op":"inbox"})).await, remaining);
    host.result(answer(&scope, &held, "accept-first")).await;
    let empty = json!({"requests":[],"nextPage":null});
    assert_eq!(host.result(json!({"op":"inbox"})).await, empty);
    host.result(control("resumeRun")).await;
    assert_eq!(verdict(&mut host, &scope, &id).await, "succeeded");
    assert_eq!(host.result(json!({"op":"inbox"})).await, empty);
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn an_unverifiable_decision_does_not_hide_a_request_on_another_run() {
    let temp = fixture(json!({"entry":"review","steps":{
        "review":{"type":"approval","title":"Review","next":{"yes":[],"no":[]}}
    }}));
    let mut host = Process::open(temp.path(), POLICY, true).await;
    let (_, scope, healthy) = review(&mut host, "healthy").await;
    review(&mut host, "damaged").await;
    corrupt(
        temp.path(),
        Some("engine_flow030_human_payload_immutable"),
        "UPDATE engine_flow030_human_requests SET payload_json=replace(payload_json,'Review','PRIVATE')
         WHERE system_id=(SELECT system_id FROM engine_start030_requests WHERE request_id='damaged')",
    ).await;
    let visible = summary("healthy", &scope, &healthy, false);
    assert!(visible["timeoutMs"].is_null());
    assert_eq!(
        host.result(json!({"op":"inbox"})).await,
        json!({"requests":[visible],"nextPage":null,"unavailableRequests":1})
    );
    host.child.kill().await.unwrap();
}
