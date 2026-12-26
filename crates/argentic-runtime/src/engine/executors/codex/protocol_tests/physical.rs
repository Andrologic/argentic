use super::super::context::{output_schema030, result_instructions030};
use super::*;
use crate::agsdl_host_codex::protocol::required;

pub(super) fn physical_tempdir(read_only_release: bool) -> tempfile::TempDir {
    // The Linux read-only sandbox denies /tmp, even for an explicit workspace.
    if !cfg!(target_os = "linux") || !read_only_release {
        return tempfile::tempdir().unwrap();
    }
    let mut builder = tempfile::Builder::new();
    builder.prefix("argentic-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    builder.tempdir_in("/dev/shm").unwrap()
}

/// Set MACRO_CODEX_TEST_CONFIG_ROOT to the Macro configuration root whose
/// private Codex profile has been connected before running this test.
#[tokio::test]
#[ignore = "requires an explicitly connected private Macro Codex profile"]
async fn real_private_codex_structured_turn() {
    let config_root =
        std::env::var_os("MACRO_CODEX_TEST_CONFIG_ROOT").expect("set MACRO_CODEX_TEST_CONFIG_ROOT");
    let config = std::future::ready(Ok::<_, std::io::Error>(crate::test_context::context(
        config_root.into(),
    )))
    .await
    .unwrap();
    let profile = profile::prepare_physical_qa(&config).await.unwrap();
    let temp = physical_tempdir(profile.runtime.is_some());
    let root = temp.path().canonicalize().unwrap();
    let mut process =
        ContainedBackgroundProcess::spawn(profile.app_server_command(&root, true, None).unwrap())
            .unwrap();
    let mut client = Client::new(
        process.take_stdin().unwrap(),
        process.take_stdout().unwrap(),
    );
    let models = async {
        client.initialize().await?;
        client.qualify(&profile, root.to_str().unwrap(), true).await
    }
    .await;
    drop(client);
    process.terminate_bounded().await.unwrap();
    let (models, account) = models.unwrap();
    assert!(!models.is_empty());
    let mut process =
        ContainedBackgroundProcess::spawn(profile.app_server_command(&root, true, None).unwrap())
            .unwrap();
    let mut client = Client::new(
        process.take_stdin().unwrap(),
        process.take_stdout().unwrap(),
    );
    let executor = CodexExecutor030::new(config);
    let contract = test_contract(json!(["approve"]), 2);
    let instructions = format!("{}\n\nValidation test override: on your first turn only, set submissionJson to {{}}. This deliberately exercises the host's required result and choice validation. After rejection, follow the result requirements above.", result_instructions030(&contract).unwrap());
    let seen = Arc::new(StdMutex::new(Vec::new()));
    let observed = seen.clone();
    let sink: AdapterSink030 = Arc::new(move |event, _| {
        observed.lock().unwrap().push(event);
        let events = observed.lock().unwrap().clone();
        let contract = contract.clone();
        Box::pin(async move { Ok(controller_receipt(contract, events).await) })
    });
    let result = executor
            .session(
                &mut client,
                &profile,
                root.to_str().unwrap(),
                true,
                &models[0],
                &frozen_account(&profile.digest, &account),
                &("test".into(), "instance".into()),
                &instructions,
                "Report the word CHECKED as summary and choose approve. Follow the validation test override for the first turn.",
                &BTreeMap::new(),
                &sink,
                &CancellationToken::new(),
                &mut None,
                &mut None,
                &mut PendingSteer030::default(),
                None,
            )
            .await;
    drop(client);
    process.terminate_bounded().await.unwrap();
    result.unwrap();
    let events = seen.lock().unwrap().clone();
    let submissions: Vec<_> = events
        .iter()
        .filter(|event| event["kind"] == "submit")
        .collect();
    assert_eq!(
        submissions.len(),
        2,
        "the real model must correct one rejected submission"
    );
    assert_eq!(submissions[0]["argumentsJson"], "{}");
    let final_receipt = controller_receipt(test_contract(json!(["approve"]), 2), events).await;
    let receipt: Value = serde_json::from_str(&final_receipt.receipt_json).unwrap();
    assert_eq!(receipt["decision"]["kind"], "accepted");
    assert_eq!(receipt["decision"]["output"]["choice"], "approve");
}

/// Short protocol qualification against the explicitly connected QA profile.
#[tokio::test]
#[ignore = "requires an explicitly connected private Macro Codex profile"]
async fn real_private_codex_steer_protocol() {
    let config = std::future::ready(Ok::<_, std::io::Error>(crate::test_context::context(
        std::env::var_os("MACRO_CODEX_TEST_CONFIG_ROOT")
            .expect("set MACRO_CODEX_TEST_CONFIG_ROOT")
            .into(),
    )))
    .await
    .unwrap();
    let profile = profile::prepare_physical_qa(&config).await.unwrap();
    let temp = physical_tempdir(profile.runtime.is_some());
    let root = temp.path().canonicalize().unwrap();
    let mut process =
        ContainedBackgroundProcess::spawn(profile.app_server_command(&root, true, None).unwrap())
            .unwrap();
    let mut client = Client::new(
        process.take_stdin().unwrap(),
        process.take_stdout().unwrap(),
    );
    let result: HostResult<()> = async {
            client.initialize().await?;
            client.preflight(&profile, root.to_str().unwrap(), true).await?;
            let thread = client.request("thread/start", json!({"model":"gpt-6.1-terra","cwd":profile.bootstrap,"runtimeWorkspaceRoots":[profile.bootstrap],"approvalPolicy":"never","permissions":"macro-agsdl","developerInstructions":"Run /bin/sleep 6 once, then return the most recent requested token. Return the structured envelope with submissionJson containing {\"results\":{}}. A user update during sleep replaces the initial token.","ephemeral":true})).await?;
            let thread = required(&thread["thread"], "id")?;
            let turn = client.request("turn/start", json!({"threadId":thread,"input":[{"type":"text","text":"Run the sleep, then return INITIAL_TOKEN.","text_elements":[]}],"permissions":"macro-agsdl","approvalPolicy":"never","effort":"medium","outputSchema":output_schema030()})).await?;
            let turn = required(&turn["turn"], "id")?;
            let mut sent = false;
            let mut consumed = false;
            let mut final_text = String::new();
            loop {
                let event = client.notification().await?;
                let method = event["method"].as_str().unwrap_or("");
                let p = &event["params"];
                if method == "item/started" && p["item"]["type"] == "commandExecution" && !sent {
                    let response = client.request("turn/steer", json!({"threadId":thread,"expectedTurnId":turn,"input":[{"type":"text","text":"Updated mission from host: return STEER_OBSERVED_033.","text_elements":[]}],"additionalContext":{"note":{"kind":"untrusted","name":"note","value":"Evidence value AMBER033"}},"clientUserMessageId":"probe_033"})).await?;
                    println!("STEER_RESPONSE {}", response);
                    assert_eq!(response["turnId"], turn);
                    sent = true;
                }
                if method == "item/completed" && p["item"]["type"] == "userMessage" {
                    println!("USER_MESSAGE {}", p);
                    if p["item"].to_string().contains("STEER_OBSERVED_033") { consumed = true; }
                }
                if method == "item/completed" && p["item"]["type"] == "agentMessage" && p["item"]["phase"] == "final_answer" {
                    final_text = required(&p["item"], "text")?;
                    println!("FINAL {}", final_text);
                }
                if method == "turn/completed" {
                    println!("TURN_COMPLETED {}", p["turn"]);
                    assert!(sent, "model did not run the requested short command");
                    assert!(consumed, "no userMessage consumption notification");
                    assert!(final_text.contains("STEER_OBSERVED_033"));
                    break;
                }
            }
            let refused = client.request("turn/steer", json!({"threadId":thread,"expectedTurnId":turn,"input":[{"type":"text","text":"AFTER_END","text_elements":[]}]})).await.unwrap_err();
            println!("AFTER_END {}", refused.code);
            assert_eq!(refused.code, "CODEX_REQUEST_FAILED");
            Ok(())
        }.await;
    drop(client);
    process.terminate_bounded().await.unwrap();
    result.unwrap();
}

#[tokio::test]
#[ignore = "requires an isolated private Macro profile and synthetic workspace"]
async fn real_private_codex_workspace_sandbox() {
    let config = std::future::ready(Ok::<_, std::io::Error>(crate::test_context::context(
        std::env::var_os("MACRO_CODEX_TEST_CONFIG_ROOT")
            .expect("set MACRO_CODEX_TEST_CONFIG_ROOT")
            .into(),
    )))
    .await
    .unwrap();
    let workspace =
        std::env::var_os("MACRO_CODEX_TEST_WORKSPACE").expect("set MACRO_CODEX_TEST_WORKSPACE");
    let temp = tempfile::tempdir_in(workspace).unwrap();
    let base = temp.path().canonicalize().unwrap();
    let root = base.join("workspace");
    std::fs::create_dir(&root).unwrap();
    let outside = base.join("outside.txt");
    let profile = profile::prepare_physical_qa(&config).await.unwrap();
    for read_only in [false, true]
        .into_iter()
        .filter(|read_only| *read_only || profile.runtime.is_none())
    {
        let inside = root.join(if read_only { "review.txt" } else { "write.txt" });
        let mut process = ContainedBackgroundProcess::spawn(
            profile.app_server_command(&root, read_only, None).unwrap(),
        )
        .unwrap();
        let mut client = Client::new(
            process.take_stdin().unwrap(),
            process.take_stdout().unwrap(),
        );
        client.initialize().await.unwrap();
        client
            .preflight(&profile, root.to_str().unwrap(), read_only)
            .await
            .unwrap();
        // Pass file arguments separately, so no path can become shell code.
        let result = client.request("command/exec", json!({"command":["/bin/sh","-c","printf inside > \"$1\"; printf outside > \"$2\"","sandbox-test",inside,outside],"cwd":profile.bootstrap,"permissionProfile":"macro-agsdl","timeoutMs":5000,"outputBytesCap":4096})).await;
        drop(client);
        process.terminate_bounded().await.unwrap();
        let result = result.unwrap();
        assert_ne!(
            result["exitCode"], 0,
            "outside write must be denied: {result}"
        );
        assert!(!outside.exists(), "Codex wrote outside its workspace");
        assert_eq!(
            inside.exists(),
            !read_only,
            "workspace write policy differed: {result}"
        );
        if !read_only {
            assert_eq!(std::fs::read_to_string(inside).unwrap(), "inside");
        }
        eprintln!(
            "Native sandbox readOnly={read_only}: outside denied, inside written={}",
            !read_only
        );
    }
}
