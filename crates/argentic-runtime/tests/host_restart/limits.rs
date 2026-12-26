use super::*;
use std::fs;

fn limits(root: &Path, value: Value) {
    fs::write(root.join("limits.json"), value.to_string()).unwrap();
}

fn start_another(id: &str) -> Value {
    json!({"op":"start","requestId":id,"entry":{"deliveryId":id,"messageJson":"{}"}})
}

#[test]
fn published_limits_schema_matches_the_cli_and_constrains_harnesses() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_argentic-host"))
        .arg("--limits-schema")
        .output()
        .unwrap();
    assert!(output.status.success());
    let actual = String::from_utf8(output.stdout).unwrap();
    let expected = include_str!("../../schema/host-limits.schema.json").replace("\r\n", "\n");
    assert_eq!(actual, expected);
    let schema = serde_json::from_str(&actual).unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    assert!(validator.is_valid(&json!({"agents":{"harnesses":{"claude-code":1}}})));
    assert!(!validator.is_valid(&json!({"agents":{"harnesses":{"claude":1}}})));
    assert!(!validator.is_valid(&json!({"agents":{"groups":{"team":{"limit":1,"harnesses":[]}}}})));
    let group = |name: &str, model: &str| json!({"agents":{"groups":{(name):{"limit":1,"harnesses":["codex"],"models":[model]}}}});
    assert!(validator.is_valid(&group("Équipe 1", "model A")));
    for label in ["", " untrimmed", "end\u{2009}", "bad\nname", "\u{0080}"] {
        assert!(!validator.is_valid(&group(label, "model")));
        assert!(!validator.is_valid(&group("team", label)));
    }
    let too_many = u64::from(u32::MAX) + 1;
    let mut delayed = group("team", "test");
    for (duration, valid) in [
        (json!(1), true),
        (json!(u32::MAX), true),
        (json!(0), false),
        (json!(too_many), false),
        (json!(0.5), false),
        (json!("5"), false),
    ] {
        delayed["agents"]["groups"]["team"]["retryCooldownMs"] = duration;
        assert_eq!(validator.is_valid(&delayed), valid, "{delayed}");
    }
    assert!(validator.is_valid(&json!({"maxActiveRuns":u32::MAX})));
    assert!(!validator.is_valid(&json!({"maxActiveRuns":too_many})));
    assert!(!validator.is_valid(&json!({"agents":{"harnesses":{"codex":too_many}}})));
    assert!(!validator.is_valid(&json!({"deliveryBacklog":{"messages":too_many,"bytes":1}})));
}

#[tokio::test]
async fn configured_host_limits_are_observable_and_idempotent_at_capacity() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    limits(
        root,
        json!({
            "maxInFlightStarts":2, "maxActiveRuns":1, "maxActiveWorkPerRun":3,
            "deliveryBacklog":{"messages":5,"bytes":4096},
            "agents":{"global":4, "harnesses":{"codex":2},
                "groups":{"team":{"limit":1,"harnesses":["codex","opencode"]}}}
        }),
    );
    let mut host = Process::open(root, POLICY, true).await;
    let capacity = host.result(json!({"op":"capacity"})).await;
    assert_eq!(capacity["shutdownStarted"], false);
    assert_eq!(capacity["availableStartSlots"], 2);
    assert_eq!(capacity["availableRunSlots"], 1);
    assert_eq!(capacity["maxActiveWorkPerRun"], 3);
    assert_eq!(capacity["agents"]["global"]["limit"], 4);
    assert_eq!(capacity["agents"]["harnesses"]["codex"]["limit"], 2);
    assert_eq!(capacity["agents"]["groups"]["team"]["limit"], 1);
    let (identity, scope) = start(&mut host).await;
    let request = host.approval(&scope, None).await;
    let full = host.result(json!({"op":"capacity"})).await;
    assert_eq!(full["availableRunSlots"], 0);
    assert_eq!(full["agents"]["global"]["active"], 0);
    assert_eq!(
        host.send(start_another("later")).await["error"]["code"],
        "RUN_CAPACITY"
    );
    assert_eq!(start(&mut host).await.0, identity);
    let usage = host.result(json!({"op":"usage","query":scope})).await;
    assert_eq!(usage["scope"]["snapshotId"], identity["snapshotId"]);
    assert_eq!(usage["totals"]["activations"], "0");
    assert!(usage.get("nextPage").is_none());
    let bad_cursor = host
        .send(json!({
            "op":"usage", "query":scope,
            "continuation":{"scope":usage["scope"],"cursor":"expired","offset":100}
        }))
        .await;
    assert_eq!(bad_cursor["error"]["code"], "CONFLICT", "{bad_cursor}");
    assert_eq!(bad_cursor["error"]["pointer"], "continuation");
    assert_eq!(
        usage["totals"]["metrics"]["inputTokens"]["coverage"],
        "unknown"
    );
    host.result(answer(&scope, &request, "human")).await;
    assert_eq!(verdict(&mut host, &scope, &identity).await, "succeeded");
    timeout(Duration::from_secs(10), async {
        while host.result(json!({"op":"capacity"})).await["availableRunSlots"] != 1 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let second = host.result(start_another("later")).await;
    host.result(
        json!({"op":"shutdown","approved":[second["receipt"]["identity"]["systemStartId"]]}),
    )
    .await;
    let retired = host.result(json!({"op":"capacity"})).await;
    assert_eq!(retired["shutdownStarted"], true);
    assert_eq!(retired["availableStartSlots"], 0);
    assert_eq!(retired["availableRunSlots"], 0);
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn invalid_limits_are_rejected_without_disclosing_the_configuration() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    for configuration in [
        r#"{"maxActiveRuns":0}"#,
        r#"{"deliveryBacklog":{"messages":1}}"#,
        r#"{"agents":{"harnesses":{"codex":1,"codex":9}}}"#,
        r#"{"agents":{"groups":{"team":{"limit":1,"harnesses":[]}}}}"#,
        r#"{"agents":{"groups":{"team":{"limit":1,"harnesses":["codex","codex"]}}}}"#,
        r#"{"agents":{"harnesses":{"claude":1}}}"#,
        r#"{"agents":{"groups":{"team":{"limit":1,"harnesses":["codex"],"extra":"PRIVATE_VALUE"}}}}"#,
    ] {
        fs::write(root.join("limits.json"), configuration).unwrap();
        let result = Process::command(root, POLICY, true).output().await.unwrap();
        assert!(!result.status.success(), "{configuration}");
        assert!(result.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&result.stderr).contains("PRIVATE_VALUE"));
    }
}

#[tokio::test]
async fn insufficient_work_slots_leave_parallel_approval_receipts_intact() {
    let mut flow = wait_flow(3_600_000);
    for branch in ["left", "right"] {
        flow["steps"][branch] = flow["steps"]["review"].clone();
        flow["steps"][branch]["title"] = json!(branch);
    }
    flow["steps"]["review"]["next"]["yes"] = json!(["left", "right"]);
    let temp = fixture_for_contract("agsdl-0.7.0", flow);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    let first = before.approval(&scope, None).await;
    before.result(answer(&scope, &first, "open-both")).await;
    let left = before.approval(&scope, None).await;
    let right = before.approval(&scope, Some(&left["id"])).await;
    before.child.kill().await.unwrap();
    limits(root, json!({"maxActiveWorkPerRun":1}));
    let failed = Process::command(root, POLICY, true).output().await.unwrap();
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("RUN_CAPACITY"));
    limits(root, json!({"maxActiveWorkPerRun":2}));
    let mut restored = Process::open(root, POLICY, true).await;
    restored.result(answer(&scope, &left, "left")).await;
    restored.result(answer(&scope, &right, "right")).await;
    assert_eq!(verdict(&mut restored, &scope, &identity).await, "succeeded");
    restored.result(json!({"op":"quit","approved":[]})).await;
    assert!(restored.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn a_lower_cli_ceiling_cannot_silently_discard_recoverable_approvals() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let mut pending = Vec::new();
    for id in ["one", "two"] {
        let receipt = before.result(start_another(id)).await;
        let system = &receipt["receipt"]["identity"]["systemStartId"];
        let scope = json!({"systemStartId":system, "source":receipt["source"]});
        let request = before.approval(&scope, None).await;
        pending.push((scope, request));
    }
    before.child.kill().await.unwrap();
    limits(root, json!({"maxActiveRuns":1}));
    let failed = Process::command(root, POLICY, true).output().await.unwrap();
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("RUN_CAPACITY"));
    limits(root, json!({"maxActiveRuns":2,"maxActiveWorkPerRun":1}));
    let mut restored = Process::open(root, POLICY, true).await;
    for (scope, request) in &pending {
        let open = restored.approval(scope, None).await;
        assert_eq!(open["id"], request["id"]);
        assert_eq!(open["revision"], request["revision"]);
    }
    let ids: Vec<_> = pending
        .iter()
        .map(|(scope, _)| &scope["systemStartId"])
        .collect();
    restored.result(json!({"op":"quit","approved":ids})).await;
    assert!(restored.child.wait().await.unwrap().success());
}
