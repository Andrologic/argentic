use super::*;

#[tokio::test]
async fn operator_schedule_crash_during_approval_start() {
    let boundaries: &[_] = if exhaustive() {
        &[
            "supervisor.host.selected",
            "approval.claim",
            "effect.admission",
            "effect.claim.commit",
            "effect.claim.ack",
            "effect.handoff.commit",
            "effect.handoff.ack",
            "approval.admission",
            "approval.clock.reserve",
            "approval.clock.ack",
            "clock.reserved",
            "clock.commit",
            "clock.ack",
        ]
    } else {
        &["effect.claim.ack", "approval.clock.ack", "clock.ack"]
    };
    for &boundary in boundaries {
        let f = Fixture::with_document(document(
            json!({
                "approval":{"type":"approval","timeoutMs":1000,"next":{"yes":[],"no":[]}}
            }),
            "approval",
        ))
        .await;
        let scope = operator_scope(&f).await;
        let runtime = f.host.flow030();
        runtime.human_runtime().virtual_clock().await.unwrap();
        let tasks = StreamTasks::default();
        let gap = arm(&f, boundary);
        start(&f, &tasks, Arc::new(ScheduledAgent::default())).await;
        reached(&gap, boundary).await;
        runtime
            .supervisors
            .crash_operator_fixture(&scope.system_start_id)
            .await;

        let db = f._temp.path().join("run.db");
        let reopened = crate::sqlite::open_file(&db).await.unwrap();
        crate::api::interrupt_previous_runs(&reopened)
            .await
            .unwrap();
        assert_eq!(
            operator_view(&f, &scope).await.verdict.as_deref(),
            Some("interrupted"),
            "{boundary}"
        );
        journal(&f).await;
        // The same durable interruption and its binding are visible on the
        // next restart, regardless of what happened before revocation.
        let reopened_again = crate::sqlite::open_file(&db).await.unwrap();
        crate::api::interrupt_previous_runs(&reopened_again)
            .await
            .unwrap();
        journal(&f).await;
    }
}

#[tokio::test]
async fn operator_schedule_crash_during_input_commit() {
    let exhaustive = exhaustive();
    let schedule = [
        ("operator.dispatch", true),
        ("operator.admission", true),
        ("operator.commit", true),
        ("operator.ack", true),
        ("operator.return", true),
        ("delivery.dispatch", false),
        ("delivery.admission", false),
        ("delivery.commit", false),
        ("delivery.ack", false),
    ];
    for (boundary, pause) in schedule {
        if !exhaustive && !boundary.ends_with(".ack") {
            continue;
        }
        let f = Arc::new(
            Fixture::with_document(json!({
                "contract":"agsdl-0.4.0","id":"crash-during-input",
                "agents":{"worker":{"harness":"codex","permissions":"read-only"}}
            }))
            .await,
        );
        let scope = operator_scope(&f).await;
        let tasks = StreamTasks::default();
        let dispatch = arm(&f, "supervisor.pass");
        start(&f, &tasks, Arc::new(ScheduledAgent::default())).await;
        reached(&dispatch, "supervisor.pass").await;
        let gate = arm(&f, boundary);
        let caller = tokio::spawn({
            let (f, scope) = (f.clone(), scope.clone());
            async move {
                if pause {
                    operator_control(&f, &scope, "pause", Action::PauseRun)
                        .await
                        .unwrap();
                } else {
                    deliver_operator(&f, &scope, "delivery", "queue")
                        .await
                        .unwrap();
                }
            }
        });
        reached(&gate, boundary).await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        let runtime = f.host.flow030();
        runtime
            .supervisors
            .crash_operator_fixture(&scope.system_start_id)
            .await;
        let db = f._temp.path().join("run.db");
        let reopened = crate::sqlite::open_file(&db).await.unwrap();
        crate::api::interrupt_previous_runs(&reopened)
            .await
            .unwrap();
        let view = operator_view(&f, &scope).await;
        assert_eq!(view.verdict.as_deref(), Some("interrupted"));
        assert_eq!(
            view.interrupted_while_paused,
            pause && matches!(boundary, "operator.ack" | "operator.return")
        );
        journal(&f).await;
    }
}

#[tokio::test]
async fn operator_schedule_crash_during_stop() {
    for stop_path in STOP_PATHS {
        let exhaustive = exhaustive();
        for boundary in [
            "stop.admission",
            "stop.commit",
            "stop.ack",
            "stopWork.admission",
            "stopWork.commit",
            "stopWork.ack",
        ] {
            if !exhaustive && !boundary.ends_with(".ack") {
                continue;
            }
            let f = Arc::new(
                Fixture::with_document(document(
                    json!({
                        "work":{"type":"agent","agent":"worker","timeoutMs":10000}
                    }),
                    "work",
                ))
                .await,
            );
            let scope = operator_scope(&f).await;
            let tasks = StreamTasks::default();
            let agent = Arc::new(ScheduledAgent::default());
            start(&f, &tasks, agent.clone()).await;
            tokio::time::timeout(WAIT, agent.running.notified())
                .await
                .unwrap();

            let gap = arm(&f, boundary);
            let request = tokio::spawn({
                let (f, tasks) = (f.clone(), tasks.clone());
                async move { stop(&f, &tasks, stop_path).await }
            });
            reached(&gap, boundary).await;
            if boundary.starts_with("stop.") {
                request.abort();
                assert!(request.await.unwrap_err().is_cancelled());
            } else {
                request.await.unwrap();
            }
            f.host
                .flow030()
                .supervisors
                .crash_operator_fixture(&scope.system_start_id)
                .await;
            let db = f._temp.path().join("run.db");
            let reopened = crate::sqlite::open_file(&db).await.unwrap();
            crate::api::interrupt_previous_runs(&reopened)
                .await
                .unwrap();
            let view = operator_view(&f, &scope).await;
            let verdict = match boundary {
                "stop.admission" | "stop.commit" => Some("interrupted"),
                "stopWork.ack" => Some("cancelled"),
                _ => None,
            };
            assert_eq!(view.verdict.as_deref(), verdict, "{boundary}");
            assert_eq!(view.stopping, verdict.is_none(), "{boundary}");
            journal(&f).await;
        }
    }
}

#[tokio::test]
async fn operator_schedule_stop_before_agent_failure_publication() {
    for stop_path in STOP_PATHS {
        let f = Fixture::with_document(document(
            json!({
                "work":{"type":"agent","agent":"worker","timeoutMs":10000}
            }),
            "work",
        ))
        .await;
        let tasks = StreamTasks::default();
        let agent = Arc::new(ScheduledAgent::default());
        start(&f, &tasks, agent.clone()).await;
        tokio::time::timeout(WAIT, agent.running.notified())
            .await
            .unwrap();

        let runtime = f.host.flow030();
        let pass = arm(&f, "supervisor.pass");
        runtime.supervisors.wake(&f.identity.system_start_id);
        reached(&pass, "supervisor.pass").await;
        stop(&f, &tasks, stop_path).await;

        let rejected = arm(&f, "work.failure.rejected");
        agent.fail.notify_one();
        reached(&rejected, "work.failure.rejected").await;
        rejected.release();
        pass.release();
        stopped(&f).await;
    }
}

#[tokio::test]
async fn operator_schedule_recovery_commit_is_idempotent() {
    for boundary in ["recovery.commit", "recovery.ack"] {
        let f = Arc::new(
            Fixture::with_document(document(
                json!({
                    "approval":{"type":"approval","next":{"yes":[],"no":[]}}
                }),
                "approval",
            ))
            .await,
        );
        let scope = operator_scope(&f).await;
        let db = f._temp.path().join("run.db");
        let gap = arm(&f, boundary);
        let recovering = tokio::spawn({
            let f = f.clone();
            let db = db.clone();
            async move {
                let reopened = crate::sqlite::open_file(&db).await.unwrap();
                flow::RECOVERY_TEST_HOST030
                    .scope(
                        f.host.as_ref().clone(),
                        crate::api::interrupt_previous_runs(&reopened),
                    )
                    .await
                    .unwrap();
            }
        });
        reached(&gap, boundary).await;
        recovering.abort();
        assert!(recovering.await.unwrap_err().is_cancelled());
        let reopened = crate::sqlite::open_file(&db).await.unwrap();
        crate::api::interrupt_previous_runs(&reopened)
            .await
            .unwrap();
        let count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM engine_flow030_interruption_clock")
                .fetch_one(&reopened)
                .await
                .unwrap();
        assert_eq!(count, 1);
        assert_eq!(
            operator_view(&f, &scope).await.verdict.as_deref(),
            Some("interrupted")
        );
        journal(&f).await;
    }
}

#[tokio::test]
async fn operator_schedule_crash_at_work_and_retirement_boundaries() {
    if !exhaustive() {
        return;
    }
    for boundary in [
        "work.reserve.commit",
        "work.ack",
        "supervisor.joined",
        "work.join.reserved",
        "work.join.evaluated",
        "supervisor.retirement",
        "supervisor.clock.return",
    ] {
        let f = Fixture::with_document(document(
            json!({
                "work":{"type":"agent","agent":"worker","timeoutMs":10000,"onError":"handler"},
                "handler":{"type":"agent","agent":"worker"}
            }),
            "work",
        ))
        .await;
        let scope = operator_scope(&f).await;
        let runtime = f.host.flow030();
        runtime.human_runtime().virtual_clock().await.unwrap();
        let tasks = StreamTasks::default();
        let agent = Arc::new(ScheduledAgent::default());
        start(&f, &tasks, agent.clone()).await;
        tokio::time::timeout(WAIT, agent.running.notified())
            .await
            .unwrap();

        let activation = inspect(&f).await.state.activations.remove(0);
        let parent = format!(
            "flow030:{}:{}",
            scope.system_start_id,
            activation.start_effect_id.unwrap()
        );
        let gap = arm(&f, boundary);
        if boundary == "supervisor.clock.return" {
            runtime.supervisors.wake(&scope.system_start_id);
        } else {
            agent.fail.notify_one();
        }
        reached(&gap, boundary).await;
        runtime
            .supervisors
            .crash_operator_fixture(&scope.system_start_id)
            .await;
        // The simulated process loss also drops the synthetic owned executor.
        if matches!(
            boundary,
            "work.reserve.commit" | "work.ack" | "supervisor.clock.return"
        ) {
            tasks.cancel_owned(&parent).await.unwrap();
        }
        let db = f._temp.path().join("run.db");
        let reopened = crate::sqlite::open_file(&db).await.unwrap();
        crate::api::interrupt_previous_runs(&reopened)
            .await
            .unwrap();
        assert_eq!(
            operator_view(&f, &scope).await.verdict.as_deref(),
            Some("interrupted"),
            "{boundary}"
        );
        journal(&f).await;
    }
}

#[tokio::test]
async fn operator_schedule_stop_after_rolled_back_input() {
    let mut failures = Vec::new();
    for boundary in ["operator.commit", "delivery.commit", "stop.commit"] {
        let f = Arc::new(
            Fixture::with_document(json!({
                "contract":"agsdl-0.4.0","id":"rollback-input",
                "agents":{"worker":{"harness":"codex","permissions":"read-only"}}
            }))
            .await,
        );
        let scope = operator_scope(&f).await;
        let tasks = StreamTasks::default();
        let dispatch = arm(&f, "supervisor.pass");
        start(&f, &tasks, Arc::new(ScheduledAgent::default())).await;
        reached(&dispatch, "supervisor.pass").await;
        // Ensure the graphless run has entered before aborting a second input.
        deliver_operator(&f, &scope, "initial", "queue")
            .await
            .unwrap();
        let gate = arm(&f, boundary);
        let caller = tokio::spawn({
            let f = f.clone();
            async move {
                match boundary {
                    "operator.commit" => {
                        operator_control(&f, &scope, "pause", Action::PauseRun)
                            .await
                            .unwrap();
                    }
                    "delivery.commit" => {
                        deliver_operator(&f, &scope, "delivery", "queue")
                            .await
                            .unwrap();
                    }
                    _ => {
                        flow::request_system_stop030(
                            f.host.flow030(),
                            &f.pool,
                            &EngineStopRequest {
                                system_start_id: f.identity.system_start_id.clone(),
                                request_id: "aborted-stop".into(),
                                activation_id: None,
                            },
                        )
                        .await
                        .unwrap();
                    }
                }
            }
        });
        reached(&gate, boundary).await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());

        let result = flow::request_system_stop030(
            f.host.flow030(),
            &f.pool,
            &EngineStopRequest {
                system_start_id: f.identity.system_start_id.clone(),
                request_id: "new-stop".into(),
                activation_id: None,
            },
        )
        .await;
        dispatch.release();
        match result {
            Ok(_) => {
                f.host
                    .flow030()
                    .supervisors
                    .wake(&f.identity.system_start_id);
                stopped(&f).await;
            }
            Err(error) => {
                failures.push((boundary, error.code));
                f.host
                    .flow030()
                    .supervisors
                    .crash_operator_fixture(&f.identity.system_start_id)
                    .await;
            }
        }
    }
    assert!(
        failures.is_empty(),
        "Stop was fenced after rollback: {failures:?}"
    );
}
