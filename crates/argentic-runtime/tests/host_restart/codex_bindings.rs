//! Exercise the real standalone Codex adapter against an isolated stdio peer.
use super::*;
use std::{
    fs,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
};

const READ_ONLY: &[u8] = include_bytes!("../../examples/fixtures/cli-policy.json");
const FIRST: &str = "thread/start thread-1\nturn/start thread-1\n";

fn profile(reuse: bool) -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::create_dir(root.join("workspace")).unwrap();
    let work = |next: Value| {
        json!({
            "type":"agent","agent":"worker","instance":"new","prompt":"Submit the report.","next":next
        })
    };
    let doc = json!({
        "contract":"agsdl-0.7.0","id":"codex-restart",
        "agents":{"worker":{
            "harness":"codex","model":{"name":"synthetic-model","effort":"medium"},
            "permissions":"read-only","results":{"report":{"required":true,"schema":{
                "type":"object","required":["body"],"properties":{"body":{"type":"string"}}
            }}}
        }},
        "flow":{"entry":"first","steps":{
            "first":work(json!("review")),
            "review":{"type":"approval","title":"Continue?","timeoutMs":120000,
                      "next":{"yes":"wait","no":[]}},
            "wait":{"type":"wait","durationMs":1,"next":"second"},
            "second":work(json!([]))
        }}
    });
    fs::write(root.join("source.json"), doc.to_string()).unwrap();
    fs::write(root.join("policy.json"), READ_ONLY).unwrap();
    let home = root.join("data/native-engines/codex-v1/codex");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&home)
        .unwrap();
    let auth = home.join("auth.json");
    fs::write(&auth, b"{}").unwrap();
    fs::set_permissions(auth, fs::Permissions::from_mode(0o600)).unwrap();
    let bin = root.join("bin");
    fs::create_dir(&bin).unwrap();
    for (name, body) in [
        ("codex", include_str!("../support/codex_peer.py")),
        ("codex-code-mode-host", "#!/bin/sh\nexit 1\n"),
        ("codex-exec-server", "#!/bin/sh\nexit 1\n"),
    ] {
        let path = bin.join(name);
        fs::write(&path, body).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    if reuse {
        fs::write(bin.join("reuse"), b"").unwrap();
    }
    temp
}

async fn open(root: &Path) -> Process {
    let mut command = Process::command(root, READ_ONLY, true);
    command
        .arg("--codex")
        .current_dir(root)
        .env_clear()
        .env("HOME", root)
        .env("TMPDIR", root)
        .env("PATH", "/usr/bin:/bin")
        .env("TOKIO_WORKER_THREADS", "2")
        .env("ARGENTIC_CODEX_EXECUTABLE", root.join("bin/codex"));
    Process::spawn(command).await
}

fn events(root: &Path) -> String {
    fs::read_to_string(root.join("bin/events")).unwrap()
}

async fn cut_at_approval(root: &Path) -> (Value, Value, Value) {
    let mut host = open(root).await;
    let (identity, scope) = start(&mut host).await;
    let request = host.approval(&scope, None).await;
    host.child.kill().await.unwrap();
    assert_eq!(events(root), FIRST);
    (identity, scope, request)
}

async fn check_rejection(host: &mut Process, scope: &Value, step: &str) {
    let page = host.result(json!({"op":"inspect","query":scope})).await;
    let work = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|it| it["kind"] == "activation" && it["value"]["step"] == json!([step]))
        .unwrap();
    let session = host
        .result(json!({
            "op":"session","systemStartId":scope["systemStartId"],"activationId":work["value"]["id"]
        }))
        .await;
    assert_eq!(session["response"], "notAccepted");
    assert_eq!(
        session["executorFailureCode"], "AGENT_CORRELATION",
        "{session}"
    );
}

async fn input_usage(host: &mut Process, scope: &Value) -> Value {
    let usage = host.result(json!({"op":"usage","query":scope})).await;
    usage["totals"]["metrics"]["inputTokens"].clone()
}

async fn quit(mut host: Process) {
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn preflight_distinguishes_an_unsupported_package_from_a_missing_login() {
    let temp = profile(false);
    let root = temp.path();
    let cli = root.join("bin/codex");
    let private = root.join("data/native-engines/codex-v1/codex/auth.json");
    fs::remove_file(private).unwrap();
    for (version, code, advice) in [
        (
            "0.180.1-private-build",
            "CODEX_VERSION_UNQUALIFIED",
            "0.180.0",
        ),
        ("0.167.0", "CODEX_LOGIN_REQUIRED", "Sign in"),
    ] {
        fs::write(
            &cli,
            include_str!("../support/codex_peer.py")
                .replace("codex-cli 0.167.0", &format!("codex-cli {version}")),
        )
        .unwrap();
        let mut host = open(root).await;
        let reply = host
            .send(json!({
                "op":"preflight","entry":{"deliveryId":"check","messageJson":"{}"}
            }))
            .await;
        assert_eq!(reply["error"]["code"], code, "{reply}");
        assert!(
            reply["error"]["message"].as_str().unwrap().contains(advice),
            "{reply}"
        );
        assert!(!reply.to_string().contains("private-build"));
        assert!(!root.join("bin/events").exists());
        quit(host).await;
    }
}

async fn wait_for_peer(root: &Path, marker: &str) {
    let path = root.join("bin").join(marker);
    timeout(Duration::from_secs(10), async {
        while !path.exists() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("No {marker} signal from the Codex peer"));
}

async fn interrupt_with_late_notifications(action: &str, steer: bool) {
    let temp = profile(false);
    let root = temp.path();
    let source = root.join("source.json");
    let mut doc: Value = serde_json::from_slice(&fs::read(&source).unwrap()).unwrap();
    doc.as_object_mut().unwrap().remove("flow");
    doc["skills"] = json!({"review":{"uri":"workspace/review/SKILL.md"}});
    doc["agents"]["worker"]["skills"] = json!(["review"]);
    fs::create_dir(root.join("workspace/review")).unwrap();
    fs::write(
        root.join("workspace/review/SKILL.md"),
        "---\nname: review\ndescription: Inspect a patch\n---\nPrivate skill body\n",
    )
    .unwrap();
    fs::write(source, doc.to_string()).unwrap();
    fs::write(root.join("bin/interrupt"), b"").unwrap();
    fs::write(
        root.join("limits.json"),
        json!({"agents":{"groups":{"team":{
            "limit":2,"harnesses":["codex"],"retryCooldownMs":60000
        }}}})
        .to_string(),
    )
    .unwrap();
    let mut host = open(root).await;
    let run = host.result(json!({"op":"start","requestId":"run"})).await;
    let identity = &run["receipt"]["identity"];
    let system = &identity["systemStartId"];
    let scope =
        json!({"systemStartId":system,"source":run["source"],"snapshotId":identity["snapshotId"]});
    let delivery = |kind: &str| {
        json!({"op":"deliver","input":{
            "scope":scope,"agentName":"worker","instance":"alpha","deliveryId":kind,
            "delivery":kind,"messageJson":"{\"prompt\":\"Review the draft\"}"
        }})
    };
    host.result(delivery("queue")).await;
    wait_for_peer(root, "active").await;
    if steer {
        host.result(delivery("steer")).await;
        wait_for_peer(root, "steering").await;
    }
    let stopped = action == "stop";
    if stopped {
        host.result(json!({"op":"stop","requestId":"stop","systemStartId":system}))
            .await;
    } else {
        let page = host.result(json!({"op":"inspect","query":scope})).await;
        let id = &page["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|it| it["kind"] == "activation")
            .unwrap()["value"]["id"];
        let control = |kind: &str| {
            let mut action = json!({"kind":kind});
            if kind.ends_with("Work") {
                action["activationId"] = id.clone();
            }
            json!({"op":"controlRun","input":{"scope":scope,"requestId":kind,"action":action}})
        };
        host.result(control(action)).await;
        timeout(Duration::from_secs(10), async {
            loop {
                let row = host
                    .result(json!({
                        "op":"session","systemStartId":system,"activationId":id
                    }))
                    .await;
                if row["operator"]["kind"] == "held" {
                    break;
                }
                assert_eq!(row["operator"]["kind"], "holding", "{row}");
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Codex did not confirm the interruption");
        host.result(control(if action == "pauseRun" {
            "resumeRun"
        } else {
            "resumeWork"
        }))
        .await;
    }
    let outcome = verdict(&mut host, &scope, identity).await;
    assert_eq!(outcome, if stopped { "cancelled" } else { "succeeded" });
    host.result(json!({"op":"shutdown","approved":[system]}))
        .await;
    assert!(root.join("bin/declined").exists());
    assert_eq!(
        events(root),
        if stopped {
            FIRST.to_string()
        } else {
            format!("{FIRST}turn/start thread-1\n")
        }
    );
    let capacity = host.result(json!({"op":"capacity"})).await;
    let team = &capacity["agents"]["groups"]["team"];
    assert_eq!(team["active"], 0);
    assert!(team["cooldownRemainingMs"].as_u64().unwrap() > 0);
    let expected = if stopped {
        json!({"coverage":"partial","value":"13"})
    } else {
        json!({"coverage":"complete","value":"26"})
    };
    assert_eq!(input_usage(&mut host, &scope).await, expected);
    let report = host.result(json!({"op":"verify","query":scope})).await;
    assert_eq!(report["status"], "consistent", "{report}");
    quit(host).await;
}

#[tokio::test]
async fn interrupted_turn_declines_late_skill_and_keeps_usage_and_retry_before_resume() {
    interrupt_with_late_notifications("pauseRun", false).await;
    interrupt_with_late_notifications("interruptWork", false).await;
}

#[tokio::test]
async fn stop_observes_last_turn_signals_with_or_without_a_pending_steer() {
    interrupt_with_late_notifications("stop", false).await;
    interrupt_with_late_notifications("stop", true).await;
}

#[tokio::test]
async fn restart_allows_only_a_fresh_codex_thread_after_approval_and_wait() {
    for reuse in [false, true] {
        let temp = profile(reuse);
        let root = temp.path();
        let (identity, scope, request) = cut_at_approval(root).await;
        let mut host = open(root).await;
        assert_eq!(owner_transfers(root).await, 1);
        assert_eq!(host.approval(&scope, None).await["id"], request["id"]);
        let decision = answer(&scope, &request, "approved");
        let receipt = host.result(decision.clone()).await;
        assert_eq!(host.result(decision).await, receipt);
        let outcome = verdict(&mut host, &scope, &identity).await;
        host.result(json!({"op":"shutdown","approved":[identity["systemStartId"]]}))
            .await;
        if reuse {
            assert_eq!(outcome, "failed");
            check_rejection(&mut host, &scope, "second").await;
            assert_eq!(events(root), format!("{FIRST}thread/start thread-1\n"));
            assert_eq!(
                input_usage(&mut host, &scope).await,
                json!({"coverage":"partial","value":"13"})
            );
        } else {
            assert_eq!(outcome, "succeeded");
            assert_eq!(
                events(root),
                format!("{FIRST}thread/start thread-2\nturn/start thread-2\n")
            );
            assert_eq!(
                input_usage(&mut host, &scope).await,
                json!({"coverage":"complete","value":"26"})
            );
        }
        let report = host.result(json!({"op":"verify","query":scope})).await;
        assert_eq!(report["status"], "consistent", "{report}");
        quit(host).await;
    }
}

#[tokio::test]
async fn a_second_start_on_the_same_codex_profile_cannot_reuse_a_bound_thread() {
    let temp = profile(true);
    let root = temp.path();
    let (first, original, _) = cut_at_approval(root).await;
    let mut host = open(root).await;
    let run = host
        .result(json!({
            "op":"start","requestId":"other-start",
            "entry":{"deliveryId":"other-entry","messageJson":"{\"prompt\":\"Another review\"}"}
        }))
        .await;
    let identity = &run["receipt"]["identity"];
    assert_ne!(identity["systemStartId"], first["systemStartId"]);
    let scope = json!({"systemStartId":identity["systemStartId"],"source":run["source"]});
    assert_eq!(verdict(&mut host, &scope, identity).await, "failed");
    host.result(
        json!({"op":"shutdown","approved":[first["systemStartId"], identity["systemStartId"]]}),
    )
    .await;
    check_rejection(&mut host, &scope, "first").await;
    assert_eq!(events(root), format!("{FIRST}thread/start thread-1\n"));
    assert_eq!(input_usage(&mut host, &original).await["value"], "13");
    assert_eq!(
        input_usage(&mut host, &scope).await,
        json!({"coverage":"unknown","value":null})
    );
    quit(host).await;
}

#[tokio::test]
async fn missing_codex_evidence_interrupts_before_owner_transfer() {
    let temp = profile(false);
    let root = temp.path();
    let (identity, scope, _) = cut_at_approval(root).await;
    let mut db = fixture_connection(root).await;
    let deleted = sqlx::query("DELETE FROM engine_codex_thread_bindings")
        .execute(&mut db)
        .await
        .unwrap();
    assert_eq!(deleted.rows_affected(), 1);
    db.close().await.unwrap();
    let mut host = open(root).await;
    assert_eq!(owner_transfers(root).await, 0);
    assert_eq!(verdict(&mut host, &scope, &identity).await, "interrupted");
    assert_eq!(events(root), FIRST);
    assert_eq!(input_usage(&mut host, &scope).await["value"], "13");
    quit(host).await;
}
