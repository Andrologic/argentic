use super::*;

#[cfg(unix)]
#[tokio::test]
async fn cancellation_interrupts_then_joins_real_descendant() {
    supervised_session("cancel").await;
    supervised_session("cancel-auth").await;
}

#[cfg(unix)]
#[tokio::test]
async fn startup_stalls_fail_and_join_app_server_without_work_timeout() {
    tokio::join!(
        supervised_session("stall-account/read"),
        supervised_session("stall-thread/resume")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn stalled_first_turn_fails_and_joins_app_server_without_work_timeout() {
    tokio::join!(
        supervised_session("stall-turn-write"),
        supervised_session("stall-turn/start")
    );
}

#[cfg(unix)]
async fn supervised_session(mode: &str) {
    use crate::agsdl_host_flow030::FlowWorkAttempt030;
    use crate::tasks::StreamTasks;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let workspace = root.join("workspace");
    let bootstrap = root.join("bootstrap");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::create_dir(&bootstrap).unwrap();
    let profile = profile::Profile {
        mcp: None,
        runtime: None,
        executable: root.join("bin/codex"),
        directory: root.join("profile"),
        home: root.join("profile/home"),
        bootstrap: bootstrap.clone(),
        digest: "fixture".into(),
    };
    let source = root.join("ordinary.json");
    let settings = profile
        .settings_with_auth(&workspace, true, mode.contains("-auth").then_some(&source))
        .unwrap();
    let pidfile = root.join("child.pid");
    let mut command = crate::process::background_tokio_command("python3");
    command
        .arg("-u")
        .arg("-c")
        .arg(SERVER)
        .arg(settings.to_string())
        .arg(&bootstrap)
        .arg(mode)
        .arg(&pidfile)
        .arg(root.join("ordinary.json"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let process = ContainedBackgroundProcess::spawn(command).unwrap();
    let config = std::future::ready(Ok::<_, std::io::Error>(crate::test_context::context(
        root.join("config"),
    )))
    .await
    .unwrap();
    let (config, frozen) = auth_inputs(config, &root, mode.contains("-auth"));
    let executor = CodexExecutor030::new(config);
    let key = ("run".into(), "instance".into());
    if mode == "stall-thread/resume" {
        executor
            .threads
            .lock()
            .await
            .insert(key.clone(), "thread".into());
    }
    let tasks = StreamTasks::default();
    let attempt = FlowWorkAttempt030::registry_fixture030("codex-test");
    let parent = format!(
        "flow030:{}:{}",
        attempt.identity().system_start_id,
        attempt.start_effect_id()
    );
    let cancel = CancellationToken::new();
    let task_cancel = cancel.clone();
    let task_registry = tasks.clone();
    let task_parent = parent.clone();
    let stall_write = mode == "stall-turn-write";
    let (send_result, result) = tokio::sync::oneshot::channel();
    tasks
        .start_agent030(parent, &attempt, async move {
            let owned = task_registry.own_process(&task_parent, process).unwrap();
            let sink: AdapterSink030 =
                Arc::new(|_, _| Box::pin(async { panic!("unexpected event") }));
            let mission = if stall_write {
                // The fake app-server stopped reading after thread/start.
                "a".repeat(1024 * 1024)
            } else {
                "mission".into()
            };
            let result = executor
                .drive(
                    owned,
                    &profile,
                    workspace.to_str().unwrap(),
                    true,
                    "fixture",
                    &frozen,
                    &key,
                    "instructions",
                    &mission,
                    &BTreeMap::from([("note".into(), "data".into())]),
                    &sink,
                    &task_cancel,
                    None,
                )
                .await;
            let _ = send_result.send(result);
        })
        .unwrap();
    let pid: i32 = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Ok(text) = std::fs::read_to_string(&pidfile) {
                if let Ok(pid) = text.parse() {
                    break pid;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // SAFETY: Signal zero checks the fixture PID without delivering a signal.
    assert_eq!(unsafe { libc::kill(pid, 0) }, 0);
    if mode == "cancel-auth" {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !root.join("ordinary.json.attested").exists() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }
    if !mode.starts_with("stall-") {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        cancel.cancel();
    }
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(40), result)
        .await
        .expect("Codex session remained blocked")
        .unwrap();
    if matches!(mode, "stall-turn/start" | "stall-turn-write") {
        let failure = outcome.unwrap_err();
        assert_eq!(failure.code, "NATIVE_UNCERTAIN");
        let expected = if mode == "stall-turn-write" {
            "The turn request may have been sent"
        } else {
            "Codex did not confirm that the turn started"
        };
        assert_eq!(failure.message, expected);
        assert!(!pidfile.with_extension("pid.interrupted").exists());
    } else if mode.starts_with("stall-") {
        assert_eq!(outcome.unwrap_err().code, "CODEX_START_FAILED");
    } else {
        outcome.unwrap();
        assert!(pidfile.with_extension("pid.interrupted").exists());
    }
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        tasks.join_agent030(&attempt, false),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        // SAFETY: Signal zero checks the fixture PID without delivering a signal.
        unsafe { libc::kill(pid, 0) },
        -1,
        "process survived physical join"
    );
}
