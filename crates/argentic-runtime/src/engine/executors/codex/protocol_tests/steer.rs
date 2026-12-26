use super::*;

async fn steer_test_pool(
    attempt: &crate::agsdl_host_flow030::FlowWorkAttempt030,
    effect: &crate::persistence::flow030::FlowEffect030,
) -> sqlx::SqlitePool {
    use crate::persistence::flow030::{Activation030, FlowState030, SteerRecord030};
    let FlowEffectKind030::Steer {
        work,
        delivery_activation_id,
        message_json,
        ..
    } = &effect.kind
    else {
        unreachable!();
    };
    let mut state = FlowState030::new(attempt.identity().clone());
    let target = Activation030 {
        id: work.activation_id.clone(),
        step: None,
        agent: Some(attempt.agent().into()),
        selector: None,
        delivery: "queue".into(),
        instance_id: work.agent_instance_id.clone(),
        sender: None,
        context: vec![],
        phase: "running".into(),
        physical: true,
        physical_wait_groups: vec![],
        start_effect_id: Some(work.start_effect_id.clone()),
        stop_effect_id: None,
        input_json: "{}".into(),
        message_json: None,
        item_json: None,
        occurrence: None,
        producer: None,
        result: None,
    };
    state.activations.push(target.clone());
    state.activations.push(Activation030 {
        id: delivery_activation_id.clone(),
        delivery: "steer".into(),
        phase: "steering".into(),
        physical: false,
        start_effect_id: None,
        message_json: Some(message_json.clone()),
        ..target
    });
    for id in [effect.id.as_str(), "steer-followup"] {
        state.steer_deliveries.push(SteerRecord030 {
            effect_id: id.into(),
            work: work.clone(),
            delivery_activation_id: delivery_activation_id.clone(),
            status: "pending".into(),
            resolved_event_id: None,
            reason: None,
        });
    }
    let pool = crate::sqlite::memory().await.unwrap();
    let identity = &state.identity;
    sqlx::query("INSERT INTO engine_flow030_runs VALUES(?,?,?,?,'{}','{}',?)")
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .bind(&identity.snapshot_id)
        .bind(&identity.epoch)
        .bind(serde_json::to_string(&state).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO engine_flow030_events VALUES(?,?, 'wire-admission', '{}', '{}',NULL)")
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .execute(&pool)
        .await
        .unwrap();
    pool
}

#[tokio::test]
async fn owned_steer_waits_for_consumption_and_lost_ack_is_never_replayed() {
    use crate::agsdl_host_flow030::FlowWorkAttempt030;
    use crate::persistence::flow030::{FlowEffect030, WorkRef030};
    use crate::tasks::StreamTasks;
    const WAIT: std::time::Duration = std::time::Duration::from_secs(10);
    for mode in [
        "steer",
        "steer-uncertain",
        "steer-late-040",
        "steer-failed-040",
        "steer-stop-040",
        "steer-obsolete-040",
        "steer-malformed-040",
        "steer-malformed-receipt-040",
        "steer-incomplete-item-040",
        "steer-ambiguous-error-040",
        "steer-null-error-040",
        "steer-invalid-params-040",
        "steer-content-040",
        "steer-oversized-040",
        "steer-correction-040",
    ] {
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
        let wire = root.join("steer-wire");
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let mut command = crate::process::background_tokio_command("python3");
        command
            .arg("-u")
            .arg("-c")
            .arg(SERVER)
            .arg(profile.settings(&workspace, true).unwrap().to_string())
            .arg(&bootstrap)
            .arg(mode)
            .arg(&wire)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let process = ContainedBackgroundProcess::spawn(command).unwrap();
        let executor = CodexExecutor030::new(
            std::future::ready(Ok::<_, std::io::Error>(crate::test_context::context(
                root.join("config"),
            )))
            .await
            .unwrap(),
        );
        let tasks = StreamTasks::default();
        let attempt = FlowWorkAttempt030::registry_fixture030("steer-codex");
        let mut effect = FlowEffect030 { id:"steer-test".into(), identity:attempt.identity().clone(), revision:"2".into(), kind:FlowEffectKind030::Steer { work:WorkRef030 {activation_id:attempt.work().activation_id.clone(),start_effect_id:attempt.start_effect_id().into(),agent_instance_id:attempt.work().agent_instance_id.clone()},delivery_activation_id:"nudge".into(),message_json:"{\"prompt\":\"Update the changelog\",\"resources\":{\"note\":{\"value\":\"untrusted\"}}}".into(),occurrence:None,sender:None } };
        if matches!(mode, "steer-content-040" | "steer-oversized-040") {
            let FlowEffectKind030::Steer { message_json, .. } = &mut effect.kind else {
                unreachable!()
            };
            *message_json = if mode == "steer-content-040" {
                r#"{"prompt":42}"#.into()
            } else {
                json!({"prompt": "\x1b".repeat(350_000)}).to_string()
            };
        }
        let steer_pool = if mode.ends_with("-040") {
            Some(steer_test_pool(&attempt, &effect).await)
        } else {
            None
        };
        let new_gate = || {
            steer_pool.as_ref().map(|pool| {
                crate::agsdl_host_steer030::SteerGate030::new(
                    Arc::new(tokio::sync::Mutex::new(())),
                    pool.clone(),
                    tokio::time::Instant::now() + WAIT,
                )
            })
        };
        let (sender, inbox) = crate::agsdl_host_steer030::channel030();
        let parent = format!(
            "flow030:{}:{}",
            attempt.identity().system_start_id,
            attempt.start_effect_id()
        );
        let registry = tasks.clone();
        let target = attempt.clone();
        let seen = Arc::new(StdMutex::new(Vec::new()));
        let observed = seen.clone();
        let (done, result) = tokio::sync::oneshot::channel();
        let admission = Arc::new(tokio::sync::Mutex::new(()));
        let claimed = if mode.ends_with("-040") {
            None
        } else {
            Some(admission.clone().lock_owned().await)
        };
        tasks
            .start_agent030(parent.clone(), &attempt, async move {
                let owned = registry.own_process(&parent, process).unwrap();
                let sink: AdapterSink030 = Arc::new(move |event, _| {
                    let admission = admission.clone();
                    observed.lock().unwrap().push(event);
                    let events = observed.lock().unwrap().clone();
                    Box::pin(async move {
                        let _admission = admission.lock().await;
                        Ok(controller_receipt(test_contract(json!(["approve"]), 2), events).await)
                    })
                });
                let outcome = executor
                    .drive(
                        owned,
                        &profile,
                        workspace.to_str().unwrap(),
                        true,
                        "fixture",
                        &frozen_account("fixture", &fixture_account_digest()),
                        &("run".into(), "instance".into()),
                        "instructions",
                        "mission",
                        &BTreeMap::from([("note".into(), "data".into())]),
                        &sink,
                        &task_cancel,
                        Some(SteerContext030 {
                            retry: Default::default(),
                            operator: None,
                            inbox,
                            tasks: registry,
                            attempt: target,
                            document: if mode.ends_with("-040") {
                                json!({"contract":argentic_core::AGSDL_040})
                            } else {
                                json!({})
                            },
                            approvals: None,
                            policy: {
                                let p = crate::permissions::normalize_requested(
                                    crate::permissions::RequestedPermissions::Preset(
                                        crate::permissions::Preset::ReadOnly,
                                    ),
                                    crate::permissions::PathContext {
                                        workspace: workspace.clone(),
                                        home: root.clone(),
                                    },
                                )
                                .unwrap();
                                crate::permissions::EffectivePolicy::new(p.clone(), p.clone(), p)
                            },
                            root: workspace.to_str().unwrap().into(),
                            auto_plan: false,
                            sources: None,
                            skills: Vec::new(),
                        }),
                    )
                    .await;
                let _ = done.send(outcome);
            })
            .unwrap();
        let active_turn = |turn| {
            let marker = wire.with_extension(format!("active-{turn}"));
            async move {
                tokio::time::timeout(WAIT, async {
                    while !marker.is_file() {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("{mode}: fake Codex did not start turn {turn}"));
            }
        };
        if steer_pool.is_some() {
            // Start the delivery deadline once the peer has acknowledged
            // its turn. Process startup is outside this protocol window.
            active_turn(1).await;
        }
        let receipt = tokio::time::timeout(WAIT, async {
                let (receipt, ()) = tokio::join!(sender.deliver_with_gate(&effect, &attempt, new_gate()), async {
                    if mode == "steer-stop-040" {
                        let mut buffered = effect.clone();
                        buffered.id = "buffered-unsent".into();
                        let mut unsent = Box::pin(sender.deliver(&buffered, &attempt));
                        while !wire.is_file() {
                            tokio::select! {
                                reply = &mut unsent => panic!("Offer resolved before stop: {}", reply.is_ok()),
                                _ = tokio::time::sleep(std::time::Duration::from_millis(5)) => (),
                            }
                        }
                        cancel.cancel();
                        assert!(!unsent.await.unwrap().consumed());
                    }
                });
                receipt
            })
            .await
            .unwrap();
        drop(claimed);
        if matches!(mode, "steer-content-040" | "steer-oversized-040") {
            std::fs::write(&wire, "content settled").unwrap();
        }
        if mode == "steer-correction-040" {
            let mut followup = effect;
            followup.id = "steer-followup".into();
            active_turn(2).await;
            let second = tokio::time::timeout(
                WAIT,
                sender.deliver_with_gate(&followup, &attempt, new_gate()),
            )
            .await
            .unwrap()
            .unwrap();
            if !second.consumed() {
                let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), result).await;
                panic!(
                    "Follow-up was not delivered: {outcome:?}, {:?}",
                    seen.lock().unwrap()
                );
            }
        }
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), result)
            .await
            .unwrap()
            .unwrap();
        tasks.join_agent030(&attempt, false).await.unwrap();
        if matches!(
            mode,
            "steer-malformed-040"
                | "steer-content-040"
                | "steer-oversized-040"
                | "steer-invalid-params-040"
        ) {
            let code = match mode {
                "steer-malformed-040" => "UNCERTAIN",
                "steer-invalid-params-040" => "CORRELATION",
                _ => "CONTENT_UNAVAILABLE",
            };
            assert_eq!(receipt.err().unwrap().code, code);
            outcome.unwrap();
            assert!(seen.lock().unwrap().iter().any(|e| e["kind"] == "submit"));
        } else if mode == "steer-failed-040" {
            assert!(receipt.unwrap().consumed());
            assert_eq!(outcome.unwrap_err().code, "CODEX_TURN_FAILED");
        } else if mode == "steer-stop-040" {
            assert!(receipt.unwrap().consumed());
            assert!(wire.with_extension("interrupted").is_file());
            outcome.unwrap();
            assert!(seen.lock().unwrap().is_empty());
        } else if mode != "steer-uncertain" {
            assert!(receipt.unwrap().consumed());
            outcome.unwrap();
            assert_eq!(
                seen.lock()
                    .unwrap()
                    .iter()
                    .filter(|e| e["kind"] == "submit")
                    .count(),
                if mode == "steer-correction-040" { 2 } else { 1 }
            );
        } else {
            assert_eq!(receipt.err().unwrap().code, "UNCERTAIN");
            assert_eq!(outcome.unwrap_err().code, "UNCERTAIN");
            assert!(!seen.lock().unwrap().iter().any(|e| e["kind"] == "submit"));
        }
    }
}
