use argentic_runtime::{
    harness::ArgenticConfig030,
    standalone::{Host, HostOptions},
};
#[path = "host_restart/admission.rs"]
mod admission;
#[cfg(all(target_os = "linux", target_arch = "aarch64"))]
#[path = "host_restart/codex_bindings.rs"]
mod codex_bindings;
#[path = "host_restart/inbox.rs"]
mod inbox;
#[path = "support/mock_chat.rs"]
mod mock_chat;
#[path = "host_restart/native_hold.rs"]
mod native_hold;
#[path = "host_restart/quorum.rs"]
mod quorum;
use argentic_runtime::persistence::{
    dto::EngineOwner, flow030::FlowIdentity030, replay_verify030::verify_path030,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{sqlite::SqliteConnectOptions, Connection, SqliteConnection};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::{sleep, timeout},
};

#[test]
fn version_reports_the_linked_components_without_opening_a_host() {
    let temp = tempfile::tempdir().unwrap();
    for flag in ["--version", "-V"] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_argentic-host"))
            .current_dir(temp.path())
            .arg(flag)
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            format!(
                "argentic-host {}\nargentic-core {}\nargentic-harness {}\n",
                env!("CARGO_PKG_VERSION"),
                argentic_core::VERSION,
                argentic_harness::VERSION
            )
        );
    }
    assert_eq!(temp.path().read_dir().unwrap().count(), 0);
}

struct Process {
    child: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
}

impl Process {
    async fn open(root: &Path, policy: &[u8], resume: bool) -> Self {
        Self::open_with_env(root, policy, resume, &[]).await
    }

    fn command(root: &Path, policy: &[u8], resume: bool) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_argentic-host"));
        command.args([
            "--stop-on-exit",
            "--approve-policy",
            &format!("{:x}", Sha256::digest(policy)),
        ]);
        for (flag, name) in [
            ("--data", "data"),
            ("--workspace", "workspace"),
            ("--source", "source.json"),
            ("--policy", "policy.json"),
        ] {
            command.arg(flag).arg(root.join(name));
        }
        for name in ["argentic", "claude-code", "opencode"] {
            let config = root.join(format!("{name}.json"));
            if config.exists() {
                command.arg(format!("--{name}-config")).arg(config);
            }
        }
        if resume {
            command.arg("--resume-after-restart");
        }
        let limits = root.join("limits.json");
        if limits.exists() {
            command.arg("--limits").arg(limits);
        }
        command
    }

    async fn open_with_env(root: &Path, policy: &[u8], resume: bool, env: &[(&str, &str)]) -> Self {
        let mut command = Self::command(root, policy, resume);
        command.envs(env.iter().copied());
        Self::spawn(command).await
    }

    async fn spawn(mut command: Command) -> Self {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut process = Self {
            child,
            input,
            output,
        };
        assert_eq!(process.read().await["ready"], true);
        process
    }

    async fn read(&mut self) -> Value {
        let line = timeout(Duration::from_secs(10), self.output.next_line())
            .await
            .unwrap()
            .unwrap()
            .expect("Host stdout ended");
        serde_json::from_str(&line).unwrap()
    }

    async fn send(&mut self, command: Value) -> Value {
        self.input
            .write_all(format!("{command}\n").as_bytes())
            .await
            .unwrap();
        self.read().await
    }

    async fn result(&mut self, command: Value) -> Value {
        let reply = self.send(command).await;
        reply
            .get("result")
            .unwrap_or_else(|| panic!("{reply}"))
            .clone()
    }

    async fn approval(&mut self, scope: &Value, previous: Option<&Value>) -> Value {
        let mut pages = 0;
        let mut last_count = 0;
        timeout(Duration::from_secs(10), async {
            loop {
                let page = self.result(json!({"op":"humans", "scope":scope})).await;
                let requests = page["requests"].as_array().unwrap();
                pages += 1;
                last_count = requests.len();
                if let Some(request) = requests.iter()
                    .find(|r| r["status"] == "open" && previous != Some(&r["id"]))
                {
                    return request.clone();
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("Native approval did not open after {pages} replies, {last_count} requests on the last page")
        })
    }
}

const POLICY: &[u8] = br#"{"owner":{"projectId":"project","planId":"plan","branch":"standalone"},"sourceRevision":"1","permissions":"workspace","readOnly":false}"#;

fn fixture(flow: Value) -> tempfile::TempDir {
    fixture_for_contract("agsdl-0.4.0", flow)
}

fn fixture_for_contract(contract: &str, flow: Value) -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    std::fs::create_dir(root.join("workspace")).unwrap();
    std::fs::write(
        root.join("source.json"),
        json!({
            "contract":contract, "id":"approval-recovery", "agents":{}, "flow":flow,
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(root.join("policy.json"), POLICY).unwrap();
    temp
}

async fn start(process: &mut Process) -> (Value, Value) {
    let start = process
        .result(json!({
            "op":"start","requestId":"start-approval-run",
            "entry":{"deliveryId":"entry","messageJson":"{\"prompt\":\"Review this\"}"},
        }))
        .await;
    let identity = start["receipt"]["identity"].clone();
    let scope = json!({"systemStartId":identity["systemStartId"],"source":start["source"]});
    (identity, scope)
}

fn answer(scope: &Value, request: &Value, answer_id: &str) -> Value {
    json!({"op":"answer","input":{
        "scope":scope,"requestId":request["id"],"expectedRevision":request["revision"],"answerId":answer_id,
        "answer":{"kind":"approval","choice":"yes","comment":"Approved"},
    }})
}

fn wait_flow(deadline_ms: u64) -> Value {
    json!({"entry":"review","steps":{
        "review":{"type":"approval","title":"Review","timeoutMs":deadline_ms,"next":{"yes":[],"no":[]}},
    }})
}

async fn verdict(process: &mut Process, scope: &Value, identity: &Value) -> Value {
    let mut query = scope.clone();
    query["snapshotId"] = identity["snapshotId"].clone();
    timeout(Duration::from_secs(10), async {
        loop {
            let page = process.result(json!({"op":"inspect","query":query})).await;
            if page["verdict"].is_string() {
                return page["verdict"].clone();
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Run remained unfinished")
}

async fn stage_pending_tick(database: &Path, identity: &Value) -> String {
    // Model a crash after a pure clock ticket was reserved and before its
    // decision committed. The host must settle these exact bytes on reopen.
    let mut db = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(database))
        .await
        .unwrap();
    let system = identity["systemStartId"].as_str().unwrap();
    let invocation = identity["flowInvocationId"].as_str().unwrap();
    // The real crash can already have left a ticket between reservation and commit.
    let pending: Option<String> = sqlx::query_scalar(
        "SELECT ticket_json FROM engine_flow030_clock_events
         WHERE system_id=? AND invocation_id=? AND output_json IS NULL",
    )
    .bind(system)
    .bind(invocation)
    .fetch_optional(&mut db)
    .await
    .unwrap();
    if let Some(ticket) = pending {
        db.close().await.unwrap();
        return ticket;
    }
    let (epoch, revision, head, now): (String, String, String, String) =
        sqlx::query_as("SELECT owner_epoch,revision,state_json,observed_ms FROM engine_flow030_clock WHERE system_id=? AND invocation_id=?")
            .bind(system).bind(invocation).fetch_one(&mut db).await.unwrap();
    #[derive(serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Ticket {
        identity: FlowIdentity030,
        owner: EngineOwner,
        event_id: &'static str,
        expected_revision: String,
        state_json: String,
        event_json: String,
        options_json: &'static str,
    }

    let owner = EngineOwner {
        system_start_id: system.into(),
        owner_epoch: epoch,
    };
    let event_id = "11eb930e-8bab-4a48-8032-67fda6ea1b42";
    let event_json =
        json!({"owner":owner, "eventId":event_id, "nowMs":now, "event":{"kind":"tick"}})
            .to_string();
    let ticket = serde_json::to_string(&Ticket {
        identity: serde_json::from_value(identity.clone()).unwrap(),
        owner,
        event_id,
        expected_revision: revision,
        state_json: head,
        event_json,
        options_json: r#"{"maxSliceMs":2147483647}"#,
    })
    .unwrap();
    sqlx::query("INSERT INTO engine_flow030_clock_events(system_id,invocation_id,event_id,ticket_json) VALUES(?,?,?,?)")
        .bind(system).bind(invocation).bind(event_id).bind(&ticket).execute(&mut db).await.unwrap();
    db.close().await.unwrap();
    ticket
}

#[tokio::test]
async fn start_delivery_conflicts_and_exact_retries_survive_restart() {
    let temp = fixture(wait_flow(86_400_000));
    let root = temp.path();
    let command = |request: &str, delivery: &str, message: &str| {
        json!({"op":"start","requestId":request,
            "entry":{"deliveryId":delivery,"messageJson":message}})
    };
    let mut host = Process::open(root, POLICY, false).await;
    let original = host.result(command("s1", "e1", "{}")).await;
    for restart in [false, true] {
        if restart {
            host.child.kill().await.unwrap();
            host = Process::open(root, POLICY, false).await;
        }
        for message in ["{}", r#"{"prompt":"Changed"}"#] {
            let reply = host.send(command("s2", "e1", message)).await;
            assert_eq!(reply["error"]["code"], "CONFLICT", "{reply}");
            assert_eq!(reply["error"]["pointer"], "/entry/deliveryId");
        }
        for changed in [command("s1", "e2", "{}"), command("s1", "e1", "{} ")] {
            let reply = host.send(changed).await;
            assert_eq!(reply["error"]["code"], "CORRELATION", "{reply}");
            assert_eq!(reply["error"]["pointer"], "requestId");
        }
        assert_eq!(host.result(command("s1", "e1", "{}")).await, original);
        let runs = host.result(json!({"op":"runs"})).await;
        assert_eq!(runs.as_array().unwrap().len(), 1);
        assert_eq!(runs[0]["receipt"], original["receipt"]);
    }
    // Neither rejected request reserved the other key.
    let second = host.result(command("s2", "e2", "{}")).await;
    let id = &second["receipt"]["identity"]["systemStartId"];
    assert_ne!(*id, original["receipt"]["identity"]["systemStartId"]);
    host.result(json!({"op":"quit","approved":[id]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn resuming_host_reports_interrupted_030_approval_across_views() {
    let temp = fixture_for_contract("agsdl-0.3.0", wait_flow(86_400_000));
    let root = temp.path();
    let mut before = Process::open(root, POLICY, false).await;
    let (identity, scope) = start(&mut before).await;
    let request = before.approval(&scope, None).await;
    let mut query = scope.clone();
    query["snapshotId"] = identity["snapshotId"].clone();
    let inspect = json!({"op":"inspect","query":query});
    let active = before.result(inspect.clone()).await;
    assert!(active["verdict"].is_null());
    // Replay the first page with a legacy cursor to isolate the interruption
    // from changes in the flow revision or the offset.
    let mut legacy = inspect.clone();
    legacy["continuation"] = json!({
        "scope":active["scope"], "revision":active["revision"], "offset":0
    });
    assert_eq!(before.result(legacy.clone()).await["verdict"], Value::Null);
    before.child.kill().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    let runs = after.result(json!({"op":"runs"})).await;
    assert_eq!(runs[0]["interrupted"], true);
    let humans = after.result(json!({"op":"humans","scope":scope})).await;
    assert_eq!(humans["requests"][0]["id"], request["id"]);
    assert_eq!(humans["requests"][0]["status"], "cancelled");
    let page = after.result(inspect).await;
    assert_eq!(page["verdict"], "interrupted");
    assert_eq!(page["stopping"], false);
    assert_eq!(page["terminationUncertain"], true);
    legacy["continuation"]["revision"] = page["revision"].clone();
    assert_eq!(after.send(legacy).await["error"]["code"], "CONFLICT");
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn native_approval_survives_killing_the_host() {
    let temp = fixture(json!({"entry":"review","steps":{
        "review":{"type":"approval","title":"Review","timeoutMs":86400000,"next":{"yes":"confirm","no":[]}},
        "confirm":{"type":"approval","title":"Confirm","timeoutMs":86400000,"next":{"yes":[],"no":[]}},
    }}));
    let root = temp.path();
    let mut before = Process::open(root, POLICY, false).await;
    let (identity, scope) = start(&mut before).await;
    let request = before.approval(&scope, None).await;
    before.child.kill().await.unwrap();
    let database = root.join("data/engine.sqlite");
    let pending_ticket = stage_pending_tick(&database, &identity).await;

    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(start(&mut after).await, (identity.clone(), scope.clone()));
    let reopened = after.approval(&scope, None).await;
    let facts = |r: &Value| serde_json::from_str::<Value>(r["flowJson"].as_str().unwrap()).unwrap();
    assert_eq!(reopened["id"], request["id"]);
    assert_eq!(reopened["revision"], request["revision"]);
    assert_eq!(reopened["workIds"], request["workIds"]);
    for key in ["scope", "content", "occurrences"] {
        assert_eq!(facts(&reopened)[key], facts(&request)[key]);
    }
    for key in ["openedAtMs", "timeoutMs"] {
        assert_eq!(
            facts(&reopened)["clock"]["value"][key],
            facts(&request)["clock"]["value"][key]
        );
    }
    assert!(facts(&request)["clock"]["value"]["openedAtMs"].is_string());
    assert!(!facts(&request)["clock"]["value"]["timeoutMs"].is_null());

    let submission = answer(&scope, &request, "review-answer");
    let mut wrong_scope = submission.clone();
    wrong_scope["input"]["scope"]["source"]["revision"] = "foreign".into();
    assert!(after.send(wrong_scope).await.get("error").is_some());
    let receipt = after.result(submission.clone()).await;
    let confirm = after.approval(&scope, Some(&request["id"])).await;
    after.child.kill().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(after.result(submission).await, receipt);
    assert_eq!(
        after.approval(&scope, Some(&request["id"])).await["id"],
        confirm["id"]
    );
    let submitted = answer(&scope, &confirm, "confirm-answer");
    let receipt = after.result(submitted.clone()).await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
    assert_eq!(after.result(submitted).await, receipt);
    assert_eq!(
        after.result(json!({"op":"humans","scope":scope})).await["total"],
        "2"
    );
    after.result(json!({"op":"quit","approved":[]})).await;
    assert!(after.child.wait().await.unwrap().success());

    let mut retired = Process::open(root, POLICY, false).await;
    assert_eq!(start(&mut retired).await, (identity.clone(), scope.clone()));
    retired.result(json!({"op":"quit","approved":[]})).await;
    assert!(retired.child.wait().await.unwrap().success());

    let replay = verify_path030(
        &database,
        identity["systemStartId"].as_str().unwrap(),
        identity["flowInvocationId"].as_str().unwrap(),
    )
    .await;
    assert!(replay.ok, "{replay:?}");
    let mut db = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(database))
        .await
        .unwrap();
    let (ticket, committed): (String, bool) = sqlx::query_as(
        "SELECT ticket_json,output_json IS NOT NULL FROM engine_flow030_clock_events
         WHERE system_id=? AND invocation_id=? AND ticket_json=?",
    )
    .bind(identity["systemStartId"].as_str().unwrap())
    .bind(identity["flowInvocationId"].as_str().unwrap())
    .bind(&pending_ticket)
    .fetch_one(&mut db)
    .await
    .unwrap();
    let deletion = sqlx::query("DELETE FROM engine_flow030_previous_owners WHERE system_id=?")
        .bind(identity["systemStartId"].as_str().unwrap())
        .execute(&mut db)
        .await
        .unwrap_err();
    assert_eq!(
        deletion.as_database_error().unwrap().message(),
        "retained previous flow owner"
    );
    assert_eq!(ticket, pending_ticket);
    assert!(committed);
}

#[tokio::test]
async fn restart_fills_available_slots_in_start_order_and_interrupts_the_rest() {
    let temp = fixture(wait_flow(86_400_000));
    let root = temp.path();
    let mut before = Process::open(root, POLICY, false).await;
    let mut systems = Vec::new();
    for key in ["z", "b", "a"] {
        let start = before
            .result(json!({
                "op":"start","requestId":key,
                "entry":{"deliveryId":key,"messageJson":"{}"},
            }))
            .await;
        let system = start["receipt"]["identity"]["systemStartId"]
            .as_str()
            .unwrap();
        let scope = json!({"systemStartId":system, "source":start["source"]});
        before.approval(&scope, None).await;
        systems.push(system.to_owned());
    }
    before.child.kill().await.unwrap();

    let host = Host::open_resuming(
        HostOptions::new(
            &root.join("data"),
            &root.join("workspace"),
            &root.join("source.json"),
            &root.join("policy.json"),
            &format!("{:x}", Sha256::digest(POLICY)),
        ),
        &Default::default(),
        |host| host.with_max_active_runs(std::num::NonZeroU32::new(2).unwrap()),
    )
    .await
    .unwrap();
    let mut active = host.active_runs().await.unwrap();
    active.sort();
    systems[..2].sort();
    assert_eq!(active, systems[..2]);
    let interrupted: Vec<_> = host
        .runs()
        .await
        .unwrap()
        .into_iter()
        .filter(|run| run.interrupted)
        .map(|run| run.receipt.identity.system_start_id)
        .collect();
    assert_eq!(interrupted, systems[2..]);
    host.shutdown(&active).await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test]
async fn immediate_shutdown_joins_an_adopted_approval() {
    let temp = fixture(wait_flow(86_400_000));
    let root = temp.path();
    let mut before = Process::open(root, POLICY, false).await;
    let (identity, scope) = start(&mut before).await;
    before.approval(&scope, None).await;
    before.child.kill().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    after
        .result(json!({"op":"quit","approved":[identity["systemStartId"]]}))
        .await;
    assert!(after.child.wait().await.unwrap().success());
    let replay = verify_path030(
        &root.join("data/engine.sqlite"),
        identity["systemStartId"].as_str().unwrap(),
        identity["flowInvocationId"].as_str().unwrap(),
    )
    .await;
    assert!(replay.ok, "{replay:?}");
}

#[tokio::test]
async fn an_approval_can_expire_while_the_host_is_down() {
    let deadline_ms = 2_000;
    let temp = fixture(wait_flow(deadline_ms));
    let mut before = Process::open(temp.path(), POLICY, false).await;
    let (identity, scope) = start(&mut before).await;
    let request = before.approval(&scope, None).await;
    before.child.kill().await.unwrap();
    sleep(Duration::from_millis(deadline_ms)).await;

    let mut after = Process::open(temp.path(), POLICY, true).await;
    let page = after.result(json!({"op":"humans","scope":scope})).await;
    let expired = &page["requests"][0];
    assert_eq!(expired["id"], request["id"]);
    assert_eq!(expired["status"], "expired");
    assert_eq!(verdict(&mut after, &scope, &identity).await, "failed");
    assert!(after
        .send(answer(&scope, &request, "late"))
        .await
        .get("error")
        .is_some());
}

// Host startup requires exclusive access. Await close on fixture connections
// before reopening the host so the SQLite worker has released its handles.
async fn fixture_connection(root: &Path) -> SqliteConnection {
    SqliteConnection::connect_with(
        &SqliteConnectOptions::new().filename(root.join("data/engine.sqlite")),
    )
    .await
    .unwrap()
}

// These mutations run on isolated synthetic fixtures. Restore each trigger
// before opening the host to make recovery check the data, not a schema change.
async fn corrupt(root: &Path, trigger: Option<&str>, mutation: &'static str) {
    let mut db = fixture_connection(root).await;
    // Some probes edit a live fixture. Claim the writer before reading the
    // trigger so a concurrent journal commit cannot stale our WAL snapshot.
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let restore = if let Some(name) = trigger {
        let sql: String = sqlx::query_scalar("SELECT sql FROM sqlite_schema WHERE name=?")
            .bind(name)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TRIGGER {name}")))
            .execute(&mut *tx)
            .await
            .unwrap();
        Some(sql)
    } else {
        None
    };
    let affected = sqlx::query(mutation)
        .execute(&mut *tx)
        .await
        .unwrap()
        .rows_affected();
    assert_eq!(affected, 1, "{mutation}");
    if let Some(sql) = restore {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    db.close().await.unwrap();
}

async fn owner_transfers(root: &Path) -> i64 {
    let mut db = fixture_connection(root).await;
    let count = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_previous_owners")
        .fetch_one(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();
    count
}

#[tokio::test]
async fn native_approval_rejects_divergent_entry_before_owner_transfer() {
    let temp = fixture(wait_flow(86_400_000));
    let root = temp.path();
    let mut before = Process::open(root, POLICY, false).await;
    let (identity, scope) = start(&mut before).await;
    let request = before.approval(&scope, None).await;
    before.child.kill().await.unwrap();

    let mut db = fixture_connection(root).await;
    let changed = sqlx::query(
        "UPDATE engine_flow030_events SET event_json=replace(event_json,'Review this','Old version')
         WHERE event_id='start:enter' AND instr(event_json,'Review this')>0",
    )
    .execute(&mut db)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    db.close().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(owner_transfers(root).await, 0);
    assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
    assert!(after
        .send(answer(&scope, &request, "divergent"))
        .await
        .get("error")
        .is_some());
}

#[tokio::test]
async fn a_changed_approved_policy_fences_the_previous_run() {
    let temp = fixture(wait_flow(86_400_000));
    let mut before = Process::open(temp.path(), POLICY, false).await;
    let (identity, scope) = start(&mut before).await;
    let request = before.approval(&scope, None).await;
    before.child.kill().await.unwrap();
    let mut changed = POLICY.to_vec();
    changed.push(b'\n');
    std::fs::write(temp.path().join("policy.json"), &changed).unwrap();

    let mut after = Process::open(temp.path(), &changed, true).await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
    assert!(after
        .send(answer(&scope, &request, "old-policy"))
        .await
        .get("error")
        .is_some());
}

fn agent_fixture(server: &mock_chat::Server, limit: u32) -> tempfile::TempDir {
    let temp = fixture(wait_flow(86_400_000));
    let root = temp.path();
    let mut config = mock_chat::config(&server.base_url, None);
    config["maxRunProviderRequests"] = json!(limit);
    std::fs::write(root.join("argentic.json"), config.to_string()).unwrap();
    let mut doc = mock_chat::document();
    doc["flow"] = json!({"entry":"first","steps":{
        "first":{"type":"agent","agent":"worker","instance":"alpha","prompt":"First mission","next":"review"},
        "review":{"type":"approval","title":"Review","timeoutMs":86400000,"next":{"yes":"second","no":[]}},
        "second":{"type":"agent","agent":"worker","instance":"alpha","prompt":"Second mission","next":"third"},
        "third":{"type":"agent","agent":"worker","instance":"alpha","prompt":"Third mission","next":[]}
    }});
    std::fs::write(root.join("source.json"), doc.to_string()).unwrap();
    temp
}

fn multi_fixture(server: &mock_chat::Server, limit: u32, shared: bool) -> tempfile::TempDir {
    let temp = agent_fixture(server, limit);
    let path = temp.path().join("source.json");
    let mut doc: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let steps = &mut doc["flow"]["steps"];
    steps["first"]["next"] = json!("middle");
    steps["middle"] = json!({"type":"agent","agent":"worker","instance":"alpha",
        "prompt":"Middle mission","next":"review"});
    if shared {
        for step in steps.as_object_mut().unwrap().values_mut() {
            step.as_object_mut().unwrap().remove("instance");
        }
    }
    std::fs::write(path, doc.to_string()).unwrap();
    temp
}

fn submit(request: mock_chat::Request, result: &str) {
    let stream = mock_chat::Request::tool_response(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":result}}}),
    )
    .replace(
        "data: [DONE]",
        r#"data: {"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":5}}

data: [DONE]"#,
    );
    request.send(axum::http::StatusCode::OK, stream, "text/event-stream");
}

async fn checkpoint_budget(database: &Path) -> Value {
    let mut db = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(database))
        .await
        .unwrap();
    let budget: String = sqlx::query_scalar(
        "SELECT CAST(history AS TEXT) -> '$.runBudget' FROM engine_argentic_session_checkpoints WHERE length(history)>0",
    ).fetch_one(&mut db).await.unwrap();
    db.close().await.unwrap();
    serde_json::from_str(&budget).unwrap()
}

#[tokio::test]
async fn restart_restores_argentic_conversation_once_and_preserves_wire_budget() {
    for limit in [4, 5] {
        let mut server = mock_chat::Server::start().await;
        let temp = agent_fixture(&server, limit);
        let root = temp.path();
        std::fs::write(
            root.join("workspace/memo.txt"),
            "Private memo before restart",
        )
        .unwrap();
        let mut before = Process::open(root, POLICY, true).await;
        let (identity, scope) = start(&mut before).await;
        let first = server.next().await;
        assert_eq!(first.body["reasoning_effort"], "high");
        first.send(
            axum::http::StatusCode::BAD_REQUEST,
            r#"{"error":{"message":"Unknown parameter: reasoning_effort"}}"#,
            "application/json",
        );
        let fallback = server.next().await;
        assert!(fallback.body.get("reasoning_effort").is_none());
        fallback.tool("read", json!({"path":"memo.txt"}));
        submit(server.next().await, "First result");
        let request = before.approval(&scope, None).await;
        before.child.kill().await.unwrap();

        let database = root.join("data/engine.sqlite");
        let before_budget = checkpoint_budget(&database).await;
        assert_eq!(before_budget["remaining"], limit - 3);
        let mut after = Process::open(root, POLICY, true).await;
        assert_eq!(after.approval(&scope, None).await["id"], request["id"]);
        after.result(answer(&scope, &request, "resume-alpha")).await;
        let second = server.next_for("second activation").await;
        let history = second.body["messages"].to_string();
        for marker in [
            "Review this",
            "Private memo before restart",
            "Result accepted.",
            "Second mission",
        ] {
            assert_eq!(history.matches(marker).count(), 1, "{history}");
        }
        submit(second, "Second result");
        if limit == 5 {
            let third = server.next_for("third activation").await;
            let history = third.body["messages"].to_string();
            for marker in [
                "Review this",
                "Second mission",
                "Private memo before restart",
                "Third mission",
            ] {
                assert_eq!(history.matches(marker).count(), 1, "{history}");
            }
            submit(third, "Third result");
            assert_eq!(verdict(&mut after, &scope, &identity).await, "succeeded");
        } else {
            tokio::select! {
                _ = server.receive() => panic!("sent a fifth request with a four-request cap"),
                result = verdict(&mut after, &scope, &identity) => assert_eq!(result, "failed"),
            }
        }
        let final_budget = checkpoint_budget(&database).await;
        assert_eq!(final_budget["remaining"], 0);
        assert_eq!(final_budget["limit"], limit);
        assert_eq!(
            final_budget["chargedTokens"],
            before_budget["chargedTokens"].as_u64().unwrap() + 17 * u64::from(limit - 3)
        );
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success());
        let replay = verify_path030(
            &database,
            identity["systemStartId"].as_str().unwrap(),
            identity["flowInvocationId"].as_str().unwrap(),
        )
        .await;
        assert!(replay.ok, "{replay:?}");
    }
}

#[tokio::test]
async fn restart_after_multiple_works_restores_only_the_latest_cumulative_checkpoint() {
    for (shared, limit) in [(true, 5), (false, 4)] {
        let mut server = mock_chat::Server::start().await;
        let temp = multi_fixture(&server, limit, shared);
        let root = temp.path();
        std::fs::write(root.join("workspace/memo.txt"), "Memo from first work").unwrap();
        let mut before = Process::open(root, POLICY, true).await;
        let (identity, scope) = start(&mut before).await;
        server.next().await.tool("read", json!({"path":"memo.txt"}));
        submit(server.next().await, "First result");
        submit(server.next_for("middle work").await, "Middle result");
        let request = before.approval(&scope, None).await;
        before.child.kill().await.unwrap();

        let database = root.join("data/engine.sqlite");
        let budget = checkpoint_budget(&database).await;
        assert_eq!(budget["remaining"], limit - 3);
        let mut after = Process::open(root, POLICY, true).await;
        assert_eq!(after.approval(&scope, None).await["id"], request["id"]);
        after.result(answer(&scope, &request, "resume")).await;
        for index in 4..=limit {
            let next = server.next_for("resumed work").await;
            let messages = next.body["messages"].to_string();
            for marker in [
                "Review this",
                "Memo from first work",
                "Middle mission",
                "Second mission",
            ] {
                assert_eq!(messages.matches(marker).count(), 1, "{messages}");
            }
            assert_eq!(
                messages.matches("Result accepted.").count(),
                (index - 2) as usize
            );
            submit(next, "Resumed result");
        }
        tokio::select! {
            _ = server.receive() => panic!("request beyond the run limit"),
            result = verdict(&mut after, &scope, &identity) => {
                assert_eq!(result, if limit == 5 { "succeeded" } else { "failed" });
            }
        }
        let final_budget = checkpoint_budget(&database).await;
        assert_eq!(final_budget["remaining"], 0);
        assert_eq!(
            final_budget["chargedTokens"],
            budget["chargedTokens"].as_u64().unwrap() + 17 * u64::from(limit - 3)
        );
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success());
        let replay = verify_path030(
            &database,
            identity["systemStartId"].as_str().unwrap(),
            identity["flowInvocationId"].as_str().unwrap(),
        )
        .await;
        assert!(replay.ok, "{replay:?}");
    }
}

#[tokio::test]
async fn restart_accepts_successive_works_from_two_verified_owners() {
    let mut server = mock_chat::Server::start().await;
    let temp = agent_fixture(&server, 3);
    let root = temp.path();
    let path = root.join("source.json");
    let mut doc: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let steps = &mut doc["flow"]["steps"];
    steps["second"]["next"] = json!("reviewAgain");
    steps["reviewAgain"] = steps["review"].clone();
    steps["reviewAgain"]["next"]["yes"] = json!("third");
    std::fs::write(path, doc.to_string()).unwrap();

    let mut host = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut host).await;
    for answer_id in ["first", "second"] {
        submit(server.next().await, answer_id);
        let request = host.approval(&scope, None).await;
        host.child.kill().await.unwrap();
        if answer_id == "first" {
            // The previous release could already resume one work with a budget.
            let mut db = fixture_connection(root).await;
            let changed = sqlx::query(
                "UPDATE engine_argentic_session_checkpoints SET history=CAST(json_remove(CAST(history AS TEXT),'$.restartDigest') AS BLOB)"
            ).execute(&mut db).await.unwrap();
            assert_eq!(changed.rows_affected(), 1);
            db.close().await.unwrap();
        }
        host = Process::open(root, POLICY, true).await;
        host.result(answer(&scope, &request, answer_id)).await;
    }
    let final_request = server.next().await;
    let history = final_request.body["messages"].to_string();
    for marker in ["Review this", "Second mission", "Third mission"] {
        assert_eq!(history.matches(marker).count(), 1, "{history}");
    }
    submit(final_request, "last");
    assert_eq!(verdict(&mut host, &scope, &identity).await, "succeeded");
    let budget = checkpoint_budget(&root.join("data/engine.sqlite")).await;
    assert_eq!(
        budget,
        json!({"limit":3, "remaining":0, "chargedTokens":51})
    );
}

#[tokio::test]
async fn restart_checks_the_effective_permissions_and_credential_before_transfer() {
    const KEY: &str = "ARGENTIC_RESTART_TEST_CREDENTIAL";
    for rotate_key in [true, false] {
        let mut server = mock_chat::Server::start().await;
        let temp = multi_fixture(&server, 4, false);
        let root = temp.path();
        let mut config = mock_chat::config(&server.base_url, Some(KEY));
        config["maxRunProviderRequests"] = json!(4);
        std::fs::write(root.join("argentic.json"), config.to_string()).unwrap();
        let mut before = Process::open_with_env(root, POLICY, true, &[(KEY, "fixture")]).await;
        let (identity, scope) = start(&mut before).await;
        submit(server.next().await, "First result");
        submit(server.next().await, "Middle result");
        before.approval(&scope, None).await;
        before.child.kill().await.unwrap();

        let env = if rotate_key {
            vec![(KEY, "rotated")]
        } else {
            vec![(KEY, "fixture"), ("HOME", root.to_str().unwrap())]
        };
        let mut after = Process::open_with_env(root, POLICY, true, &env).await;
        assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
        assert!(!server.has_pending_request());
        assert_eq!(owner_transfers(root).await, 0);
    }
}

#[tokio::test]
async fn incompatible_argentic_history_interrupts_before_owner_transfer() {
    for (case, mutation) in [
        ("other instance", None),
        ("missing predecessor", Some(
            "DELETE FROM engine_argentic_session_checkpoints WHERE length(history)=0")),
        ("missing predecessor journal", Some(
            "DELETE FROM engine_flow030_work_state WHERE activation_id IN
             (SELECT activation_id FROM engine_argentic_session_checkpoints WHERE length(history)=0)")),
        ("changed predecessor journal", Some(
            "UPDATE engine_flow030_work_state SET state_json=replace(state_json,'First result','Other result')
             WHERE instr(state_json,'First result')>0 AND activation_id IN
             (SELECT activation_id FROM engine_argentic_session_checkpoints WHERE length(history)=0)")),
        ("different owner", Some(
            "UPDATE engine_argentic_session_checkpoints SET owner_epoch='other' WHERE length(history)=0")),
        ("unjoined predecessor", Some(
            "UPDATE engine_flow030_events SET event_json=json_set(event_json,'$.kind.WorkResult.physical.descendants_joined',0)
             WHERE event_json ->> '$.kind.WorkResult.work.activationId' IN
               (SELECT activation_id FROM engine_argentic_session_checkpoints WHERE length(history)=0)")),
        ("overlapping starts", Some(
            "UPDATE engine_flow030_outbox SET effect_json=json_set(effect_json,'$.revision','1')
             WHERE effect_json ->> '$.kind.step[0]'='middle'")),
        ("unconfirmed MCP effect", Some(
            "INSERT INTO engine_flow030_agent_mcp_http_intents
             SELECT system_id,invocation_id,activation_id,'pending' FROM engine_argentic_session_checkpoints WHERE length(history)=0")),
        ("reset budget", Some(
            "UPDATE engine_argentic_session_checkpoints SET history=CAST(json_set(CAST(history AS TEXT),'$.runBudget.remaining',4) AS BLOB)
             WHERE length(history)>0")),
        ("missing history", Some(
            "UPDATE engine_argentic_session_checkpoints SET history=CAST(json_set(CAST(history AS TEXT),'$.messages',json('[]')) AS BLOB)
             WHERE length(history)>0")),
        ("legacy cumulative checkpoint", Some(
            "UPDATE engine_argentic_session_checkpoints SET history=CAST(json_remove(CAST(history AS TEXT),'$.restartDigest') AS BLOB)
             WHERE length(history)>0")),
    ] {
        let mut server = mock_chat::Server::start().await;
        let temp = multi_fixture(&server, 4, false);
        let root = temp.path();
        if mutation.is_none() {
            let path = root.join("source.json");
            let mut doc: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            doc["flow"]["steps"]["middle"]["instance"] = json!("beta");
            std::fs::write(path, doc.to_string()).unwrap();
        }
        eprintln!("{case} — starting host");
        let mut before = Process::open(root, POLICY, true).await;
        let (identity, scope) = start(&mut before).await;
        submit(server.next().await, "First result");
        let middle = server.next_for("middle work").await;
        assert!(middle.body["messages"].to_string().contains("Middle mission"), "{case}");
        submit(middle, "Middle result");
        let request = tokio::select! {
            _ = server.receive() => panic!("{case}: unexpected provider request before approval"),
            request = before.approval(&scope, None) => request,
        };
        before.child.kill().await.unwrap();

        if let Some(sql) = mutation {
            let mut db = fixture_connection(root).await;
            assert_eq!(sqlx::query(sql).execute(&mut db).await.unwrap().rows_affected(), 1, "{case}");
            db.close().await.unwrap();
        }
        eprintln!("{case} — reopening host");
        let mut after = Process::open(root, POLICY, true).await;
        assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted", "{case}");
        assert!(after.send(answer(&scope, &request, "refused")).await.get("error").is_some(), "{case}");
        assert!(!server.has_pending_request(), "{case}");
        assert_eq!(owner_transfers(root).await, 0, "{case}");
        after.result(json!({"op":"quit","approved":[]})).await;
        assert!(after.child.wait().await.unwrap().success(), "{case}");
    }
}

#[tokio::test]
async fn a_second_crash_during_the_next_provider_call_fences_the_run() {
    let mut server = mock_chat::Server::start().await;
    let temp = agent_fixture(&server, 4);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    submit(server.next().await, "First result");
    let request = before.approval(&scope, None).await;
    before.child.kill().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    after.result(answer(&scope, &request, "resume-alpha")).await;
    let _in_flight = server.next_for("second activation").await;
    after.child.kill().await.unwrap();

    let mut final_host = Process::open(root, POLICY, true).await;
    assert_eq!(
        verdict(&mut final_host, &scope, &identity).await,
        "interrupted"
    );
    assert!(!server.has_pending_request());
}

#[tokio::test]
async fn restart_interrupts_an_accepted_legacy_checkpoint_without_a_budget() {
    let mut server = mock_chat::Server::start().await;
    let temp = agent_fixture(&server, 3);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    submit(server.next().await, "First result");
    let request = before.approval(&scope, None).await;
    before.child.kill().await.unwrap();

    let mut db = fixture_connection(root).await;
    let changed = sqlx::query(
        "UPDATE engine_argentic_session_checkpoints SET history=CAST(json_remove(CAST(history AS TEXT),'$.runBudget') AS BLOB)
         WHERE json_type(CAST(history AS TEXT),'$.runBudget')='object'"
    ).execute(&mut db).await.unwrap();
    assert_eq!(changed.rows_affected(), 1);
    db.close().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
    assert!(after
        .send(answer(&scope, &request, "legacy-budget"))
        .await
        .get("error")
        .is_some());
    assert!(!server.has_pending_request());
    assert_eq!(owner_transfers(root).await, 0);
}

#[tokio::test]
async fn checkpoint_storage_failure_leaves_the_previous_owner_for_retry() {
    let mut server = mock_chat::Server::start().await;
    let temp = agent_fixture(&server, 3);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (_, scope) = start(&mut before).await;
    submit(server.next().await, "First result");
    let request = before.approval(&scope, None).await;
    before.child.kill().await.unwrap();

    let mut db = fixture_connection(root).await;
    let (row, event, receipt): (i64, String, String) = sqlx::query_as(
        "SELECT rowid,event_json,receipt_json FROM engine_flow030_events
         WHERE json_type(event_json, '$.kind.WorkResult.result.Completed')='object'",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    // A failed read of either column must leave the same owner available
    // for a retry once the storage is readable again.
    for (body, result) in [("{", receipt.as_str()), (event.as_str(), "{")] {
        sqlx::query("PRAGMA ignore_check_constraints=ON")
            .execute(&mut db)
            .await
            .unwrap();
        sqlx::query("UPDATE engine_flow030_events SET event_json=?,receipt_json=? WHERE rowid=?")
            .bind(body)
            .bind(result)
            .bind(row)
            .execute(&mut db)
            .await
            .unwrap();
        db.close().await.unwrap();
        let config =
            serde_json::from_slice(&std::fs::read(root.join("argentic.json")).unwrap()).unwrap();
        let error = Host::open_resuming(
            HostOptions::new(
                &root.join("data"),
                &root.join("workspace"),
                &root.join("source.json"),
                &root.join("policy.json"),
                &format!("{:x}", Sha256::digest(POLICY)),
            ),
            &["argentic".to_owned()].into(),
            |host| host.with_argentic(config),
        )
        .await
        .err()
        .expect("unreadable checkpoint evidence must abort recovery");
        assert_eq!(error.code, "STORAGE");
        assert_eq!(owner_transfers(root).await, 0);
        db = fixture_connection(root).await;
    }
    sqlx::query("UPDATE engine_flow030_events SET event_json=?,receipt_json=? WHERE rowid=?")
        .bind(event)
        .bind(receipt)
        .bind(row)
        .execute(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(after.approval(&scope, None).await["id"], request["id"]);
}

#[tokio::test]
async fn restart_interrupts_when_the_checkpoint_provider_changes() {
    let mut original = mock_chat::Server::start().await;
    let replacement = mock_chat::Server::start().await;
    let temp = agent_fixture(&original, 3);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, true).await;
    let (identity, scope) = start(&mut before).await;
    submit(original.next().await, "Private first result");
    let request = before.approval(&scope, None).await;
    before.child.kill().await.unwrap();

    let mut config = mock_chat::config(&replacement.base_url, None);
    config["maxRunProviderRequests"] = json!(3);
    std::fs::write(root.join("argentic.json"), config.to_string()).unwrap();
    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
    assert!(after
        .send(answer(&scope, &request, "changed-provider"))
        .await
        .get("error")
        .is_some());
    assert!(!replacement.has_pending_request());
}

#[tokio::test]
async fn restart_fences_an_approval_after_an_uncheckpointed_new_argentic_instance() {
    let temp = fixture(wait_flow(86_400_000));
    let root = temp.path();
    let mut server = mock_chat::Server::start().await;
    let mut config = mock_chat::config(&server.base_url, None);
    config["maxRunProviderRequests"] = json!(1);
    std::fs::write(root.join("argentic.json"), config.to_string()).unwrap();
    let mut doc = mock_chat::document();
    doc["flow"]["steps"]["read"]["next"] = json!("review");
    doc["flow"]["steps"]["review"] = wait_flow(86_400_000)["steps"]["review"].clone();
    std::fs::write(root.join("source.json"), doc.to_string()).unwrap();

    let mut before = Process::open(root, POLICY, false).await;
    let (identity, scope) = start(&mut before).await;
    server.next().await.tool(
        "agsdl_submit_result",
        json!({"results":{"report":{"body":"done"}}}),
    );
    let request = before.approval(&scope, None).await;
    before.child.kill().await.unwrap();

    let mut after = Process::open(root, POLICY, true).await;
    assert_eq!(verdict(&mut after, &scope, &identity).await, "interrupted");
    assert!(after
        .send(answer(&scope, &request, "after-restart"))
        .await
        .get("error")
        .is_some());
}

#[tokio::test]
async fn restart_fences_approvals_above_the_new_work_limit() {
    let mut flow = wait_flow(86_400_000);
    let next = flow["steps"]["review"].clone();
    flow["steps"]["review"]["next"]["yes"] = json!(["left", "right"]);
    flow["steps"]["left"] = next.clone();
    flow["steps"]["right"] = next;
    let temp = fixture(flow);
    let root = temp.path();
    let mut before = Process::open(root, POLICY, false).await;
    let (_, scope) = start(&mut before).await;
    let first = before.approval(&scope, None).await;
    before.result(answer(&scope, &first, "open-both")).await;
    timeout(Duration::from_secs(10), async {
        loop {
            let page = before.result(json!({"op":"humans", "scope":scope})).await;
            if page["requests"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r["status"] == "open")
                .count()
                == 2
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Both approvals must be waiting before restart");
    before.child.kill().await.unwrap();

    let host = Host::open_resuming(
        HostOptions::new(
            &root.join("data"),
            &root.join("workspace"),
            &root.join("source.json"),
            &root.join("policy.json"),
            &format!("{:x}", Sha256::digest(POLICY)),
        ),
        &Default::default(),
        |host| Ok(host.with_max_active_work_per_run(std::num::NonZeroU32::MIN)),
    )
    .await
    .unwrap();
    assert!(host.runs().await.unwrap()[0].interrupted);
    assert!(host.active_runs().await.unwrap().is_empty());
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
}

// File-backed AgSDL skills require a host binary that registers the confined
// content reader before starting Tokio. Exercise both stdio CLI options here.
#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[tokio::test]
async fn cli_skills_are_selected_and_activated_through_the_registered_host_reader() {
    use std::os::unix::fs::PermissionsExt;
    let temp = fixture(json!({}));
    let root = temp.path();
    let mut doc = mock_chat::document();
    doc["contract"] = json!("agsdl-0.5.0");
    doc["skills"] = json!({"review":{"uri":"workspace/review/SKILL.md"}});
    let worker = &mut doc["agents"]["worker"];
    worker["skills"] = json!(["review"]);
    worker["harness"] = json!("claude-code");
    worker["harnessSettings"] = json!({"maxTurns":5});
    worker.as_object_mut().unwrap().remove("model");
    doc["agents"]["other"] = doc["agents"]["worker"].clone();
    doc["agents"]["other"]["harness"] = json!("opencode");
    doc["agents"]["other"]["harnessSettings"] = json!({"steps":5});
    let steps = &mut doc["flow"]["steps"];
    steps["read"]["prompt"] = json!("Use skill");
    steps["check"] = steps["read"].clone();
    steps["check"]["agent"] = json!("other");
    steps["read"]["next"] = json!("check");
    std::fs::write(root.join("source.json"), doc.to_string()).unwrap();
    let skill = root.join("workspace/review");
    std::fs::create_dir(&skill).unwrap();
    std::fs::write(
        skill.join("SKILL.md"),
        "---\nname: review\ndescription: Check a patch\n---\nSkill body\n",
    )
    .unwrap();
    std::fs::write(skill.join("notes.txt"), "Skill notes").unwrap();
    for (name, binary, model) in [
        ("claude-code", "claude", "claude-sonnet-4-6"),
        ("opencode", "opencode", "local/fixture"),
    ] {
        let path = root.join(binary);
        std::fs::write(&path, include_str!("support/cli_peer.py")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        let config = json!({"models":[model],"executable":path,"apiKeyEnv":"CARGO_PKG_NAME"});
        std::fs::write(root.join(format!("{name}.json")), config.to_string()).unwrap();
    }
    let mut process = Process::open(root, POLICY, false).await;
    let entry = json!({"deliveryId":"entry","messageJson":"{}"});
    let report = process
        .result(json!({"op":"preflight","entry":entry}))
        .await;
    assert_eq!(report["runtime"]["supported"], true, "{report}");
    let run = process
        .result(json!({"op":"start","requestId":"skills","entry":entry}))
        .await;
    let identity = &run["receipt"]["identity"];
    let scope = json!({"systemStartId":identity["systemStartId"],"source":run["source"]});
    assert_eq!(verdict(&mut process, &scope, identity).await, "succeeded");
    process.result(json!({"op":"quit","approved":[]})).await;
    assert!(process.child.wait().await.unwrap().success());
}

#[path = "host_restart/waits.rs"]
mod waits;

#[path = "host_restart/entry_content.rs"]
mod entry_content;

#[path = "host_restart/limits.rs"]
mod limits;

#[path = "host_restart/verification.rs"]
mod verification;

#[cfg(unix)]
#[path = "host_restart/local.rs"]
mod local;
