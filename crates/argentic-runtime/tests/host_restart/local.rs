//! Exercise the real executable, the client proxy and raw Unix peers.
use super::*;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use tokio::net::UnixStream;

fn server(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_argentic-host"));
    command
        .current_dir(root)
        .args([
            "--serve",
            "--stop-on-exit",
            "--resume-after-restart",
            "--data",
            "data",
            "--workspace",
            "workspace",
            "--source",
            "source.json",
            "--policy",
            "policy.json",
            "--approve-policy",
            &format!("{:x}", Sha256::digest(POLICY)),
        ])
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    if root.join("argentic.json").exists() {
        command.args(["--argentic-config", "argentic.json"]);
    }
    command
}

pub(super) async fn listen(root: &Path) -> Child {
    let mut child = server(root).spawn().unwrap();
    timeout(Duration::from_secs(30), async {
        loop {
            assert_eq!(child.try_wait().unwrap(), None, "Server exited at startup");
            if let Ok(stream) = UnixStream::connect(root.join("data/engine.sock")).await {
                let mut lines = BufReader::new(stream).lines();
                let line = lines.next_line().await.unwrap().expect("missing greeting");
                let ready: Value = serde_json::from_str(&line).unwrap();
                assert_eq!(ready["ready"], true);
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Local server did not start");
    child
}

pub(super) async fn attach(root: &Path) -> Process {
    let mut child = Command::new(env!("CARGO_BIN_EXE_argentic-host"))
        .args(["--connect", "--data"])
        .arg(root.join("data"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut process = Process {
        input: child.stdin.take().unwrap(),
        output: BufReader::new(child.stdout.take().unwrap()).lines(),
        child,
    };
    assert_eq!(process.read().await["ready"], true);
    process
}

pub(super) async fn clean_exit(child: &mut Child) {
    let status = timeout(Duration::from_secs(12), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success(), "{status}");
}

async fn operator_client(root: &Path, args: &[&str], input: &str, success: bool) -> String {
    let mut child = Command::new("python3")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/operate.py"))
        .args(args)
        .args(["--host", env!("CARGO_BIN_EXE_argentic-host"), "--data"])
        .arg(root.join("data"))
        .env("PYTHONUTF8", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    if !input.is_empty() {
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .await
            .unwrap();
    }
    let out = timeout(Duration::from_secs(30), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out.status.success(), success, "{out:?}");
    String::from_utf8(out.stdout).unwrap()
}

#[path = "local/delivery.rs"]
mod delivery;

fn graphless(provider: &mock_chat::Server) -> tempfile::TempDir {
    let temp = agent_fixture(provider, 12);
    let mut doc = mock_chat::document();
    doc["contract"] = json!("agsdl-0.7.0");
    doc.as_object_mut().unwrap().remove("flow");
    std::fs::write(temp.path().join("source.json"), doc.to_string()).unwrap();
    temp
}

#[tokio::test]
async fn stop_and_server_exit_retire_graphless_runs_before_the_first_message() {
    let provider = mock_chat::Server::start().await;
    let temp = graphless(&provider);
    let root = temp.path();
    let mut host = listen(root).await;
    let mut peer = attach(root).await;
    let mut scopes = vec![];
    for request in ["idle", "paused"] {
        let run = peer.result(json!({"op":"start","requestId":request})).await;
        let identity = &run["receipt"]["identity"];
        let system = &identity["systemStartId"];
        let scope = json!({"systemStartId":system,"source":run["source"],"snapshotId":identity["snapshotId"]});
        if request == "idle" {
            let stop = json!({"op":"stop","requestId":"stop-idle","systemStartId":system});
            let receipt = peer.result(stop.clone()).await;
            assert_eq!(peer.result(stop).await, receipt);
            assert_eq!(verdict(&mut peer, &scope, identity).await, "cancelled");
        } else {
            peer.result(json!({"op":"controlRun","input":{"scope":scope,
                "requestId":"hold","action":{"kind":"pauseRun"}}}))
                .await;
            assert_eq!(
                peer.result(json!({"op":"activeRuns"})).await,
                json!({"systemStartIds":[system]})
            );
        }
        // An operator Stop is cancelled. Server retirement records a host
        // interruption in addition to the underlying reducer's Stop.
        scopes.push((
            scope,
            if request == "idle" {
                "cancelled"
            } else {
                "interrupted"
            },
        ));
    }
    // SAFETY: this is our own unreaped server process and a valid signal.
    assert_eq!(
        unsafe { libc::kill(host.id().unwrap() as libc::pid_t, libc::SIGTERM) },
        0
    );
    clean_exit(&mut host).await;
    let mut reopened = Process::open(root, POLICY, true).await;
    for (scope, expected) in scopes {
        let page = reopened.result(json!({"op":"inspect","query":scope})).await;
        assert_eq!(page["verdict"], expected, "{page}");
        assert_eq!(page["items"], json!([]));
        let report = reopened.result(json!({"op":"verify","query":scope})).await;
        assert_eq!(report["status"], "consistent", "{report}");
    }
    reopened.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut reopened.child).await;
    assert!(!provider.has_pending_request());
}

#[tokio::test]
async fn example_operator_reads_a_completed_agent_without_relaunching_it() {
    let mut provider = mock_chat::Server::start().await;
    let temp = agent_fixture(&provider, 2);
    let root = temp.path();
    std::fs::write(root.join("source.json"), mock_chat::document().to_string()).unwrap();
    let mut host = listen(root).await;
    let mut observer = attach(root).await;
    let (identity, scope) = start(&mut observer).await;
    let work = provider.next().await;
    let client = async |args: &[&str]| operator_client(root, args, "", true).await;
    let request = "start-approval-run";
    let listing = client(&["sessions", request]).await;
    let activation = listing
        .lines()
        .find_map(|line| line.strip_prefix("Activation "))
        .unwrap_or_else(|| panic!("Missing activation in {listing}"));
    let result = ["response", request, "--activation-id", activation];
    let session = ["session", request, "--activation-id", activation];
    assert!(client(&result).await.contains("Aucune réponse acceptée"));
    operator_client(root, &["response", request], "", false).await;
    operator_client(
        root,
        &["session", request, "--activation-id", "missing"],
        "",
        false,
    )
    .await;
    let report = "Résultat confidentiel de la mission";
    submit(work, report);
    assert_eq!(verdict(&mut observer, &scope, &identity).await, "succeeded");
    observer
        .result(json!({"op":"shutdown","approved":[]}))
        .await;

    for restart in [false, true] {
        if restart {
            host = listen(root).await;
            observer = attach(root).await;
        }
        let listing = client(&["sessions", request]).await;
        assert!(listing.contains(activation), "{listing}");
        let detail = client(&session).await;
        assert!(detail.contains("available"), "{detail}");
        let usage = client(&["usage", request]).await;
        for expected in [
            r#"Harnais "argentic""#,
            r#"Agent "worker""#,
            r#"Modèle "local/gpt-5.5#fixture""#,
            "inputTokens",
            "12",
            "outputTokens",
            "5",
        ] {
            assert!(usage.contains(expected), "{usage}");
        }
        for read in [listing, detail, usage] {
            assert!(!read.contains(report), "{read}");
        }
        let answer = client(&result).await;
        assert!(
            answer.contains(r#"Résultat "report""#) && answer.contains(report),
            "{answer}"
        );
        assert_eq!(
            observer
                .result(json!({"op":"runs"}))
                .await
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert!(!provider.has_pending_request());
        observer.result(json!({"op":"quit","approved":[]})).await;
        clean_exit(&mut host).await;
    }
}

#[tokio::test]
async fn example_operator_controls_are_explicit_and_retry_only_the_same_input() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    std::fs::create_dir(root.join("workspace")).unwrap();
    std::fs::write(
        root.join("source.json"),
        include_bytes!("../../examples/fixtures/deux-verifications.json"),
    )
    .unwrap();
    std::fs::write(root.join("policy.json"), POLICY).unwrap();
    let mut host = listen(root).await;
    let mut observer = attach(root).await;
    let client = async |args: &[&str], success| operator_client(root, args, "", success).await;
    client(&["status", "demo"], false).await;
    client(&["stop", "demo", "--operation-id", "empty"], false).await;
    assert_eq!(observer.result(json!({"op":"runs"})).await, json!([]));

    let entry = root.join("message.json");
    let launch = ["start", "demo", "--entry-file", entry.to_str().unwrap()];
    let message = "{\r\n\"resources\":{\"input\":{\"value\":123.00}}\r\n}";
    std::fs::write(&entry, message).unwrap();
    let first = client(&launch, true).await;
    assert_eq!(client(&launch, true).await, first);
    for changed in [
        message.replace("123.00", "123"),
        message.replace("\r\n", "\n"),
    ] {
        std::fs::write(&entry, changed).unwrap();
        client(&launch, false).await;
    }
    let runs = observer.result(json!({"op":"runs"})).await;
    assert_eq!(runs.as_array().unwrap().len(), 1);
    let identity = &runs[0]["receipt"]["identity"];
    let scope = json!({"systemStartId":identity["systemStartId"],"source":runs[0]["source"]});
    let pending = observer.approval(&scope, None).await;
    let status = ["status", "demo"];
    let active = client(&status, true).await;
    assert!(active.contains(pending["id"].as_str().unwrap()), "{active}");
    client(&["pause", "demo"], false).await;
    let pause = ["pause", "demo", "--operation-id", "pause-1"];
    let ticket = client(&pause, true).await;
    assert_eq!(client(&pause, true).await, ticket);
    client(&["resume", "demo", "--operation-id", "pause-1"], false).await;
    assert!(client(&status, true).await.contains("Exécution en pause"));
    let resume = ["resume", "demo", "--operation-id", "resume-1"];
    client(&resume, true).await;
    // A replayed pause cannot suspend the resumed execution a second time.
    assert_eq!(client(&pause, true).await, ticket);
    assert!(!client(&status, true).await.contains("Exécution en pause"));
    let stop = ["stop", "demo", "--operation-id", "stop-1"];
    client(&stop, true).await;
    assert_eq!(verdict(&mut observer, &scope, identity).await, "cancelled");
    client(&stop, true).await;
    let terminal = client(&status, true).await;
    assert!(
        terminal.contains("cancelled") && terminal.contains("décision annulée"),
        "{terminal}"
    );
    observer
        .result(json!({"op":"shutdown","approved":[]}))
        .await;
    std::fs::write(&entry, message).unwrap();
    client(&launch, false).await;
    assert_eq!(client(&["start", "demo"], true).await, first);
    assert!(client(&status, true).await.contains("cancelled"));
    observer.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut host).await;

    // A Stop key remains bound to its original run across host restarts.
    let mut host = listen(root).await;
    let mut observer = attach(root).await;
    let (other, other_scope) = start(&mut observer).await;
    let pending = observer.approval(&other_scope, None).await;
    let collision = observer
        .send(json!({"op":"stop","requestId":"stop-1",
        "systemStartId":other["systemStartId"]}))
        .await;
    assert_eq!(collision["error"]["code"], "CORRELATION", "{collision}");
    assert_eq!(collision["error"]["pointer"], "requestId", "{collision}");
    assert!(collision["error"]["message"]
        .as_str()
        .unwrap()
        .contains("another run"));
    assert_eq!(
        observer.approval(&other_scope, None).await["id"],
        pending["id"]
    );
    client(
        &["stop", "start-approval-run", "--operation-id", "stop-2"],
        true,
    )
    .await;
    assert_eq!(
        verdict(&mut observer, &other_scope, &other).await,
        "cancelled"
    );
    observer.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut host).await;
}

#[tokio::test]
async fn example_operator_answers_only_the_selected_inbox_decision() {
    let temp = fixture_for_contract(
        "agsdl-0.7.0",
        json!({
            "entry":"gate","steps":{
                "gate":{"type":"approval","title":"Gate","next":{"yes":["left","right"]}},
                "left":{"type":"approval","title":"Quartz","next":{"yes":[]}},
                "right":{"type":"approval","title":"Ambre","next":{"yes":[]}}
            }
        }),
    );
    let root = temp.path();
    let mut server = listen(root).await;
    let mut host = attach(root).await;
    let (identity, scope) = start(&mut host).await;
    let gate = host.approval(&scope, None).await;
    host.result(answer(&scope, &gate, "gate")).await;
    let first = host.approval(&scope, None).await;
    let second = host.approval(&scope, Some(&first["id"])).await;
    let id = |request: &Value| request["id"].as_str().unwrap().to_owned();
    let first_id = id(&first);
    let second_id = id(&second);

    let inbox = operator_client(root, &["inbox"], "", true).await;
    assert!(inbox.contains(&first_id) && inbox.contains(&second_id));
    assert!(!inbox.contains("Quartz") && !inbox.contains("Ambre"));
    let review = ["review", "start-approval-run", "--decision-id", &second_id];
    let receipt = operator_client(root, &review, "yes\nLu\n", true).await;
    assert!(receipt.contains(second["content"]["title"].as_str().unwrap()));
    assert!(receipt.contains(&second_id) && receipt.contains("Réponse déposée"));
    assert!(!receipt.contains(&first_id));
    assert!(!receipt.contains(first["content"]["title"].as_str().unwrap()));
    // A stale target must never redirect a previously typed choice to
    // the other open branch, even if it accepts the same input.
    let stale = operator_client(root, &review, "yes\nLu\n", false).await;
    assert!(!stale.contains(&first_id));
    let inbox = host.result(json!({"op":"inbox"})).await;
    assert_eq!(inbox["requests"].as_array().unwrap().len(), 1);
    assert_eq!(inbox["requests"][0]["requestId"], first_id);
    host.result(answer(&scope, &first, "remaining")).await;
    assert_eq!(verdict(&mut host, &scope, &identity).await, "succeeded");
    assert_eq!(
        verification::settled_report(&mut host, &scope).await["status"],
        "consistent"
    );
    host.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut server).await;
}

#[tokio::test]
async fn example_operator_detaches_without_deciding_and_reads_the_final_choice_after_shutdown() {
    let temp = fixture_for_contract("agsdl-0.7.0", wait_flow(3_600_000));
    let root = temp.path();
    let mut host = listen(root).await;
    let mut observer = attach(root).await;
    let client = async |action: &str, request: &str, input: &str, success: bool| {
        operator_client(root, &[action, request], input, success).await
    };
    let operator = async |action: &str, input: &str, success: bool| {
        client(action, "demo", input, success).await
    };
    operator("review", "", false).await;
    assert_eq!(observer.result(json!({"op":"runs"})).await, json!([]));
    let started = operator("start", "", true).await;
    assert_eq!(operator("start", "", true).await, started);
    assert!(operator("review", "\n", true)
        .await
        .contains("Choix disponibles"));
    operator("review", "unknown\n", false).await;
    let runs = observer.result(json!({"op":"runs"})).await;
    assert_eq!(runs.as_array().unwrap().len(), 1);
    let scope = json!({"systemStartId":runs[0]["receipt"]["identity"]["systemStartId"],"source":runs[0]["source"]});
    let pending = observer.approval(&scope, None).await;
    let projection = observer.result(json!({"op":"inspect","query":scope})).await["scope"].clone();
    let control = |action: &str| {
        json!({"op":"controlRun","input":{"scope":projection,
        "requestId":action,"action":{"kind":action}}})
    };
    observer.result(control("pauseRun")).await;
    let resume = async {
        timeout(Duration::from_secs(20), async {
            loop {
                let humans = observer.result(json!({"op":"humans","scope":scope})).await;
                if humans["requests"][0]["status"] == "consumed" {
                    break;
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("A paused approval must still accept a decision");
        let view = observer.result(json!({"op":"inspect","query":scope})).await;
        assert_eq!(view["paused"], true);
        assert!(view["verdict"].is_null());
        observer.result(control("resumeRun")).await;
    };
    let (review, watch, second_watch, ()) = tokio::join!(
        operator("review", "yes\nApprouvé\n", true),
        operator("watch", "", true),
        operator("watch", "", true),
        resume,
    );
    assert!(review.contains("Exécution en pause"), "{review}");
    assert!(review.contains("Échéance de la décision"), "{review}");
    for response in [review, watch, second_watch] {
        assert!(response.contains("→ \"yes\""), "{response}");
        assert!(response.contains("Verdict du workflow"), "{response}");
        assert!(response.contains("Rejeu"), "{response}");
        assert!(response.contains("costNanoUsd"), "{response}");
    }
    // The operator must see the actual JSON number, including integers
    // beyond Python's conversion limit, distinctly from quoted text.
    let big = "9".repeat(4_301);
    let message = format!(
        r#"{{"resources":{{"input":{{"mediaType":"application/json","value":{{"big":{big},"amount":123.00,"label":"123.00","tag":"\udb40\udc67"}}}}}}}}"#
    );
    observer
        .result(json!({"op":"start","requestId":"numbers",
            "entry":{"deliveryId":"numbers","messageJson":message}}))
        .await;
    let numbers = client("review", "numbers", "yes\n\n", true).await;
    for token in [
        big.as_str(),
        r#""amount":123.00"#,
        r#""label":"123.00""#,
        r#""tag":"\udb40\udc67""#,
    ] {
        assert!(numbers.contains(token), "{numbers}");
    }
    observer
        .result(json!({"op":"shutdown","approved":[]}))
        .await;
    let replayed = operator("watch", "", true).await;
    assert!(replayed.contains("→ \"yes\""), "{replayed}");
    assert!(replayed.contains("Rejeu \"consistent\""), "{replayed}");
    let final_page = observer.result(json!({"op":"humans","scope":scope})).await;
    assert_eq!(final_page["requests"][0]["id"], pending["id"]);
    assert_ne!(final_page["requests"][0]["status"], "open");
    observer.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut host).await;
}

#[tokio::test]
async fn closing_or_losing_a_client_does_not_cancel_an_approval() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut host = listen(root).await;
    let path = root.join("data/engine.sock");
    let metadata = std::fs::symlink_metadata(&path).unwrap();
    assert!(metadata.file_type().is_socket());
    assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
    let mut first = attach(root).await;
    let (identity, scope) = start(&mut first).await;
    let request = first.approval(&scope, None).await;
    let page = first.result(json!({"op":"changes","query":scope})).await;
    assert_eq!(
        page["snapshot"]["humans"]["requests"][0]["id"],
        request["id"]
    );
    drop(first.input);
    assert_eq!(first.output.next_line().await.unwrap(), None);
    clean_exit(&mut first.child).await;
    assert_eq!(host.try_wait().unwrap(), None);

    let mut observer = attach(root).await;
    let mut operator = attach(root).await;
    assert_eq!(start(&mut operator).await.0, identity);
    let retried = operator.approval(&scope, None).await;
    assert_eq!(retried["id"], request["id"]);
    assert_eq!(retried["revision"], request["revision"]);
    let sub = json!({"op":"subscribe","query":scope,"after":page["cursor"],"waitMs":6000});
    observer
        .input
        .write_all(format!("{sub}\n").as_bytes())
        .await
        .unwrap();
    let submission = answer(&scope, &request, "operator-1");
    let receipt = operator.result(submission.clone()).await;
    let delta = observer.read().await;
    assert!(
        !delta["result"]["changes"].as_array().unwrap().is_empty(),
        "{delta}"
    );
    assert_eq!(verdict(&mut operator, &scope, &identity).await, "succeeded");
    assert_eq!(receipt, operator.result(submission).await);
    let replay = observer
        .result(json!({"op":"changes","query":scope,"after":page["cursor"]}))
        .await;
    assert_eq!(
        replay["changes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|change| change["kind"] == "answerSubmitted")
            .count(),
        1
    );
    let info = observer.result(json!({"op":"capabilities"})).await;
    assert_eq!(info["allowedHarnesses"], json!([]));
    assert!(info["harnesses"].is_object());
    let latest = observer.result(json!({"op":"changes","query":scope})).await;
    let idle = json!({"op":"subscribe","query":scope,"after":latest["cursor"],"waitMs":30000});
    let mut slow = raw_peer(root).await;
    slow.get_mut()
        .write_all(format!("{idle}\n").as_bytes())
        .await
        .unwrap();
    assert_eq!(
        operator.result(json!({"op":"quit","approved":[]})).await["drained"],
        true
    );
    clean_exit(&mut host).await;
    clean_exit(&mut operator.child).await;
    clean_exit(&mut observer.child).await;
    assert!(!path.exists());
}

#[tokio::test]
async fn termination_after_bind_drains_the_whole_recovery_batch() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    // Seed via stdio so the socket can belong only to the new process.
    let mut previous = Process::open(root, POLICY, true).await;
    let mut pending = Vec::new();
    for i in 0..5 {
        let run = previous
            .result(json!({
                "op":"start","requestId":format!("start-{i}"),
                "entry":{"deliveryId":format!("entry-{i}"),"messageJson":"{}"}
            }))
            .await;
        let identity = run["receipt"]["identity"].clone();
        let scope = json!({"systemStartId":identity["systemStartId"],"source":run["source"]});
        let request = previous.approval(&scope, None).await;
        pending.push((identity, scope, request));
    }
    previous.child.kill().await.unwrap();
    let path = root.join("data/engine.sock");
    let mut child = server(root).spawn().unwrap();
    let _peer = timeout(Duration::from_secs(30), async {
        loop {
            assert!(child.try_wait().unwrap().is_none());
            if let Ok(peer) = UnixStream::connect(&path).await {
                return peer;
            }
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("Server never bound its socket");
    // Do not wait for a greeting. The socket precedes recovery.
    let pid = child.id().unwrap();
    // SAFETY: this is our own unreaped child process and a valid signal.
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
    let status = timeout(Duration::from_secs(45), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success(), "{status}");
    assert!(!path.exists());
    let mut reopened = Process::open(root, POLICY, true).await;
    for (identity, scope, request) in pending {
        assert_eq!(
            verdict(&mut reopened, &scope, &identity).await,
            "interrupted"
        );
        let page = reopened.result(json!({"op":"humans","scope":scope})).await;
        assert_eq!(page["requests"][0]["id"], request["id"]);
        assert_eq!(page["requests"][0]["status"], "cancelled");
    }
    reopened.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut reopened.child).await;
}

#[tokio::test]
async fn stale_socket_and_lost_start_reply_survive_process_restart() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut host = listen(root).await;
    let path = root.join("data/engine.sock");
    let mut writer = attach(root).await;
    let command = json!({"op":"start","requestId":"start-approval-run",
                         "entry":{"deliveryId":"entry","messageJson":"{\"prompt\":\"Review this\"}"}});
    writer
        .input
        .write_all(format!("{command}\n").as_bytes())
        .await
        .unwrap();
    drop(writer.input);
    clean_exit(&mut writer.child).await;
    // The operator never read the Start reply.
    let mut operator = attach(root).await;
    assert_eq!(
        operator
            .result(json!({"op":"runs"}))
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let (identity, scope) = start(&mut operator).await;
    let before = operator.approval(&scope, None).await;
    let page = operator.result(json!({"op":"changes","query":scope})).await;
    host.kill().await.unwrap();
    clean_exit(&mut operator.child).await;
    assert!(path.exists());
    let mut restarted = listen(root).await;
    let mut operator = attach(root).await;
    let after = operator.approval(&scope, None).await;
    assert_eq!(before["id"], after["id"]);
    assert_eq!(before["revision"], after["revision"]);
    assert_eq!(start(&mut operator).await.0, identity);
    let delta = operator
        .result(json!({"op":"changes","query":scope,"after":page["cursor"]}))
        .await;
    assert!(delta.get("snapshot").is_none());
    assert!(delta["changes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|change| change["kind"] == "ownership"));
    operator
        .result(
            json!({"op":"stop","requestId":"stop-local","systemStartId":identity["systemStartId"]}),
        )
        .await;
    assert_eq!(verdict(&mut operator, &scope, &identity).await, "cancelled");
    operator.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut restarted).await;
}

#[tokio::test]
async fn private_endpoint_refuses_collisions_and_truncated_commands() {
    use std::{fs, os::unix::fs::symlink};
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let dir = root.join("data");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.join("engine.sock");
    fs::write(&path, "keep").unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(!server(root).output().await.unwrap().status.success());
    assert_eq!(fs::read_to_string(&path).unwrap(), "keep");
    fs::rename(&path, dir.join("keep")).unwrap();
    symlink("keep", &path).unwrap();
    assert!(!server(root).output().await.unwrap().status.success());
    assert!(fs::symlink_metadata(&path)
        .unwrap()
        .file_type()
        .is_symlink());
    fs::remove_file(&path).unwrap();

    let mut host = listen(root).await;
    assert!(!server(root).output().await.unwrap().status.success());
    let mut peer = BufReader::new(UnixStream::connect(&path).await.unwrap());
    let mut line = String::new();
    peer.read_line(&mut line).await.unwrap();
    peer.get_mut()
        .write_all(b"{\"op\":\"quit\",\"approved\":[]}")
        .await
        .unwrap();
    peer.get_mut().shutdown().await.unwrap();
    assert_eq!(peer.read_line(&mut line).await.unwrap(), 0);
    let mut client = attach(root).await;
    assert_eq!(
        client.send(json!({"op":"unknown"})).await["error"]["code"],
        "INVALID_COMMAND"
    );
    assert_eq!(client.result(json!({"op":"runs"})).await, json!([]));
    fs::rename(&path, dir.join("old.sock")).unwrap();
    fs::write(&path, "replacement").unwrap();
    client.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut host).await;
    assert_eq!(fs::read_to_string(&path).unwrap(), "replacement");
}

#[tokio::test]
async fn shutdown_consent_covers_waits_and_approvals_created_by_other_clients() {
    let mut flow = wait_flow(3_600_000);
    flow["steps"]["review"]["next"]["yes"] = json!("later");
    flow["steps"]["later"] = json!({"type":"wait","durationMs":3600000,"next":[]});
    let temp = fixture_for_contract("agsdl-0.7.0", flow);
    let root = temp.path();
    let mut host = listen(root).await;
    let mut operator = attach(root).await;
    let mut producer = attach(root).await;
    let active = json!({"op":"activeRuns"});
    let (first, scope) = start(&mut producer).await;
    let prompt = producer.approval(&scope, None).await;
    producer.result(answer(&scope, &prompt, "delay")).await;
    timeout(Duration::from_secs(15), async {
        loop {
            let view = operator.result(json!({"op":"inspect","query":scope})).await;
            if view["items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["value"]["waitDeadlineMs"].is_string())
            {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Missing active wait");
    let before = operator.result(active.clone()).await;
    assert_eq!(before, json!({"systemStartIds":[first["systemStartId"]]}));
    let second = producer
        .result(json!({"op":"start","requestId":"other",
        "entry":{"deliveryId":"other","messageJson":"{}"}}))
        .await;
    let second_id = &second["receipt"]["identity"]["systemStartId"];
    producer
        .approval(
            &json!({"systemStartId":second_id,"source":second["source"]}),
            None,
        )
        .await;
    drop(producer.input);
    clean_exit(&mut producer.child).await;
    let stale = operator
        .send(json!({"op":"shutdown","approved":before["systemStartIds"]}))
        .await;
    assert_eq!(
        stale["error"]["code"], "SHUTDOWN_ACTIVITY_CHANGED",
        "{stale}"
    );
    assert_eq!(stale["shutdownStarted"], false);
    let fresh = operator.result(active.clone()).await;
    let mut expected = [
        first["systemStartId"].as_str().unwrap(),
        second_id.as_str().unwrap(),
    ];
    expected.sort();
    assert_eq!(fresh["systemStartIds"], json!(expected));
    operator
        .result(json!({"op":"shutdown","approved":fresh["systemStartIds"]}))
        .await;
    assert_eq!(operator.result(active).await, json!({"systemStartIds":[]}));
    assert_eq!(
        operator
            .result(json!({"op":"runs"}))
            .await
            .as_array()
            .unwrap()
            .len(),
        2
    );
    operator.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut host).await;
}

#[tokio::test]
async fn reconnecting_after_shutdown_reports_inspection_only_even_without_limits() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut host = listen(root).await;
    let mut client = attach(root).await;
    let capacity = client.result(json!({"op":"capacity"})).await;
    assert_eq!(capacity["shutdownStarted"], false);
    assert_eq!(capacity["availableStartSlots"], Value::Null);
    assert_eq!(capacity["availableRunSlots"], Value::Null);
    client.result(json!({"op":"shutdown","approved":[]})).await;
    drop(client.input);
    clean_exit(&mut client.child).await;

    let probe = Command::new(env!("CARGO_BIN_EXE_argentic-host"))
        .args(["--connect", "--data"])
        .arg(root.join("data"))
        .output()
        .await
        .unwrap();
    assert!(probe.status.success());
    let greeting: Value = serde_json::from_slice(&probe.stdout).unwrap();
    assert_eq!(greeting["ready"], true);
    assert_eq!(greeting["shutdownStarted"], true);
    let mut observer = attach(root).await;
    let retired = observer.result(json!({"op":"capacity"})).await;
    assert_eq!(
        observer.result(json!({"op":"activeRuns"})).await,
        json!({"systemStartIds":[]})
    );
    assert_eq!(retired["shutdownStarted"], true);
    assert_eq!(retired["availableStartSlots"], 0);
    assert_eq!(retired["availableRunSlots"], 0);
    assert_eq!(observer.result(json!({"op":"runs"})).await, json!([]));
    observer.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut host).await;
}

async fn raw_peer(root: &Path) -> BufReader<UnixStream> {
    let mut socket = BufReader::new(
        UnixStream::connect(root.join("data/engine.sock"))
            .await
            .unwrap(),
    );
    let mut greeting = String::new();
    socket.read_line(&mut greeting).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&greeting).unwrap()["ready"],
        true
    );
    socket
}

#[tokio::test]
async fn subscriptions_release_disconnected_clients_and_honor_half_closes() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut host = listen(root).await;
    let mut client = attach(root).await;
    let (identity, scope) = start(&mut client).await;
    let request = client.approval(&scope, None).await;
    client.result(answer(&scope, &request, "saturated")).await;
    assert_eq!(verdict(&mut client, &scope, &identity).await, "succeeded");
    // A live clock or pending handoff could legitimately release all waiters
    // during the test. Freeze this run and keep observation available.
    client.result(json!({"op":"shutdown","approved":[]})).await;
    let after = client.result(json!({"op":"changes","query":scope})).await["cursor"].clone();
    let long = json!({"op":"subscribe","query":scope,"after":after,"waitMs":30000});
    let short = json!({"op":"subscribe","query":scope,"after":after,"waitMs":25});
    let mut sockets = Vec::new();
    // Whichever subscription is scheduled last must be rejected. Probing
    // with a short poll can itself take the final slot from a long poll.
    for _ in 0..25 {
        let mut peer = raw_peer(root).await;
        peer.get_mut()
            .write_all(format!("{long}\n").as_bytes())
            .await
            .unwrap();
        sockets.push(peer);
    }
    {
        use futures::{stream::FuturesUnordered, StreamExt};
        let mut replies: FuturesUnordered<_> = sockets
            .iter_mut()
            .map(|socket| async move {
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                serde_json::from_str::<Value>(&line).unwrap()
            })
            .collect();
        let rejection = timeout(Duration::from_secs(3), replies.next())
            .await
            .expect("waiter budget was not applied")
            .unwrap();
        assert_eq!(rejection["error"]["code"], "CAPACITY");
    }
    assert_eq!(
        client.send(short.clone()).await["error"]["code"],
        "CAPACITY"
    );
    assert_eq!(
        client
            .result(json!({"op":"runs"}))
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    drop(sockets);
    timeout(Duration::from_secs(3), async {
        loop {
            let response = client.send(short.clone()).await;
            if response["result"]["cursor"] == after {
                break;
            }
            assert_eq!(response["error"]["code"], "CAPACITY");
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("disconnected observers retained all permits");
    let mut peer = raw_peer(root).await;
    peer.get_mut()
        .write_all(format!("{short}\n").as_bytes())
        .await
        .unwrap();
    peer.get_mut().shutdown().await.unwrap();
    let mut line = String::new();
    peer.read_line(&mut line).await.unwrap();
    let ack: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(ack["result"]["cursor"], after);
    client.result(json!({"op":"quit","approved":[]})).await;
    clean_exit(&mut host).await;
}

#[tokio::test]
async fn saturated_server_does_not_report_a_successful_empty_connection() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut host = listen(root).await;
    let mut sockets = Vec::new();
    for _ in 0..32 {
        sockets.push(raw_peer(root).await);
    }
    let output = Command::new(env!("CARGO_BIN_EXE_argentic-host"))
        .args(["--connect", "--data"])
        .arg(root.join("data"))
        .stdin(Stdio::null())
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let mut last = sockets.pop().unwrap();
    last.get_mut()
        .write_all(b"{\"op\":\"quit\",\"approved\":[]}\n")
        .await
        .unwrap();
    clean_exit(&mut host).await;
}

#[tokio::test]
async fn follow_reissues_the_cursor_and_detaches_without_stopping_the_host() {
    let temp = fixture(wait_flow(3_600_000));
    let root = temp.path();
    let mut host = listen(root).await;
    let mut client = attach(root).await;
    let (_, scope) = start(&mut client).await;
    let request = client.approval(&scope, None).await;
    let mut follow = Command::new(env!("CARGO_BIN_EXE_argentic-host"))
        .args(["--connect", "--follow", "--data"])
        .arg(root.join("data"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(follow.stdout.take().unwrap()).lines();
    let mut input = follow.stdin.take().unwrap();
    let command = json!({"op":"subscribe","waitMs":100,"query":scope});
    input
        .write_all(format!("{command}\n").as_bytes())
        .await
        .unwrap();
    drop(input);
    let next = |line: Option<String>| serde_json::from_str::<Value>(&line.unwrap()).unwrap();
    timeout(Duration::from_secs(10), async {
        assert_eq!(next(lines.next_line().await.unwrap())["ready"], true);
        let page = next(lines.next_line().await.unwrap());
        assert_eq!(page["result"]["snapshot"]["reason"], "initial");
        let mut applied = page["result"]["cursor"].clone();
        loop {
            let update = next(lines.next_line().await.unwrap());
            assert!(update["result"].get("snapshot").is_none());
            if update["result"]["changes"] == json!([]) {
                assert_eq!(applied, update["result"]["cursor"]);
                break;
            }
            applied = update["result"]["cursor"].clone();
        }
        client.result(answer(&scope, &request, "follow")).await;
        loop {
            let delta = next(lines.next_line().await.unwrap());
            if delta["result"]["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|change| change["kind"] == "answerDecided")
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    follow.kill().await.unwrap();
    assert_eq!(host.try_wait().unwrap(), None);
    client
        .result(json!({"op":"quit","approved":[scope["systemStartId"]]}))
        .await;
    clean_exit(&mut host).await;
}
