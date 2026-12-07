use super::*;

#[tokio::test]
async fn operator_pause_defers_a_pending_start_and_stop_withdraws_it() {
    use crate::api::OperatorAction as Action;
    for stop in [false, true] {
        let document = json!({"contract":"agsdl-0.4.0","id":"operator-pending-start",
            "agents":{"worker":{"harness":"codex","permissions":"read-only"}},
            "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}});
        let f = Fixture::with_document(document).await;
        let scope = operator_scope(&f).await;
        let trace = f._temp.path().join("trace.jsonl");
        std::fs::write(
            trace.with_extension("jsonl.script"),
            json!([envelope(json!({"results":{}}))]).to_string(),
        )
        .unwrap();
        let tasks = StreamTasks::default();
        let registry = f.host.flow030().supervisor_registry();
        registry.reserve(&scope.system_start_id).unwrap();
        let paused = operator_control(&f, &scope, "pause", Action::PauseRun)
            .await
            .unwrap();
        assert_eq!(
            operator_control(&f, &scope, "pause", Action::PauseRun)
                .await
                .unwrap(),
            paused
        );
        start_operator_supervisor(&f, Arc::new(executor(&f, &trace, None)), &tasks);
        let view = operator_view(&f, &scope).await;
        assert!(view.paused);
        assert!(view.operator_works.is_empty());
        assert!(requests(&trace, "turn/start").is_empty());
        if stop {
            f.host
                .request_stop(
                    &f.pool,
                    &tasks,
                    &EngineStopRequest {
                        system_start_id: scope.system_start_id.clone(),
                        request_id: "stop".into(),
                        activation_id: None,
                    },
                )
                .await
                .unwrap();
        } else {
            operator_control(&f, &scope, "resume", Action::ResumeRun)
                .await
                .unwrap();
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            registry.wait(&scope.system_start_id),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!operator_view(&f, &scope).await.paused);
        assert_eq!(
            operator_view(&f, &scope).await.verdict.as_deref(),
            Some(if stop { "cancelled" } else { "succeeded" })
        );
        assert_eq!(
            operator_control(&f, &scope, "pause", Action::PauseRun)
                .await
                .unwrap(),
            paused
        );
        assert_eq!(
            operator_control(&f, &scope, "new-pause", Action::PauseRun)
                .await
                .unwrap_err()
                .code,
            "OPERATOR_TRANSITION"
        );
        assert_eq!(requests(&trace, "turn/start").len(), usize::from(!stop));
    }
}

#[tokio::test]
async fn operator_pause_defers_delivery_and_routing_while_approval_expires() {
    check_operator_pause_approval(false).await;
}

#[tokio::test]
async fn operator_pause_settles_its_clock_ticket_before_a_parallel_approval_answer() {
    check_operator_pause_approval(true).await;
}

async fn check_operator_pause_approval(answer: bool) {
    use crate::api::{OperatorAction as Action, OperatorWorkState, RuntimeProjectionItem030};
    for stop in [false, true].into_iter().filter(|stop| !answer || !stop) {
        let document = json!({"contract":"agsdl-0.4.0","id":"operator-approval-deadline",
        "agents":{"seed":{"harness":"codex","permissions":"read-only"},"worker":{"harness":"codex","permissions":"read-only"}},
        "flow":{"entry":"seed","steps":{
            "seed":{"type":"agent","agent":"seed","next":["work","queued","approval"]},
            "work":{"type":"agent","agent":"worker","delivery":"queue"},
            "queued":{"type":"agent","agent":"worker","delivery":"queue"},
            "approval":{"type":"approval","timeoutMs":800,"next":{"yes":[],"no":[]},"onError":"expired"},
            "expired":{"type":"agent","agent":"seed"}
        }}});
        let f = Fixture::with_document(document).await;
        let scope = operator_scope(&f).await;
        let tasks = StreamTasks::default();
        let clock = f
            .host
            .flow030()
            .human_runtime()
            .virtual_clock()
            .await
            .unwrap();
        let agent = Arc::new(PausableAgent::default());
        let registry = f.host.flow030().supervisor_registry();
        registry.reserve(&scope.system_start_id).unwrap();
        start_operator_supervisor(&f, agent.clone(), &tasks);
        let (approval_id, _) = operator_wait(async || {
            sqlx::query_as::<_, (String, String)>("SELECT request_id,deadline_json FROM engine_flow030_human_requests WHERE kind='approval' AND resolution_json IS NULL").fetch_optional(&f.pool).await.unwrap()
        }).await;
        let held_id = operator_view(&f, &scope)
            .await
            .items
            .into_iter()
            .find_map(|item| match item {
                RuntimeProjectionItem030::Activation { value }
                    if value.step == Some(vec!["work".into()]) =>
                {
                    Some(value.id)
                }
                _ => None,
            })
            .unwrap();
        if answer {
            // Queue the pause, then reacquire dispatch before the supervisor
            // can pump the clock ticket. The product entry point must settle it.
            let dispatch = registry
                .dispatcher(&scope.system_start_id)
                .unwrap()
                .lock
                .unwrap();
            let gate = dispatch.lock().await;
            let pause = operator_control(&f, &scope, "pause", Action::PauseRun);
            tokio::pin!(pause);
            assert!(futures::poll!(&mut pause).is_pending());
            let block = dispatch.lock();
            tokio::pin!(block);
            assert!(futures::poll!(&mut block).is_pending());
            drop(gate);
            pause.await.unwrap();
            let _block = block.await;
            let pending: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM engine_flow030_clock_events WHERE output_json IS NULL
                 AND json_extract(ticket_json ->> '$.eventJson', '$.event.kind')='operatorHold'",
            )
            .fetch_one(&f.pool)
            .await
            .unwrap();
            assert_eq!(pending, 1);
            clock.advance_to(799).unwrap();
            let evaluation_clock = clock.clone();
            f.host
                .start_lease()
                .await
                .unwrap()
                .clock_jobs030()
                .approval_check_probe(Arc::new(move |raw, _| {
                    let job: crate::agsdl_host_route030::HostRouteJob030 =
                        serde_json::from_str(raw).unwrap();
                    let request: Value = serde_json::from_str(&job.input_json).unwrap();
                    if request["operation"] != "humanClock" {
                        return;
                    }
                    let clock: crate::agsdl_host_clock030::HostClockInput030 =
                        serde_json::from_value(request["input"].clone()).unwrap();
                    let event: Value = serde_json::from_str(&clock.event_json).unwrap();
                    if event["event"]["kind"] == "operatorHold" {
                        evaluation_clock.advance_to(801).unwrap();
                    }
                }));
            let receipt = f
                .host
                .submit_person(
                    &f.pool,
                    crate::api::HumanSubmission {
                        answer_id: None,
                        scope: crate::persistence::public030::HumanScope030 {
                            system_start_id: scope.system_start_id.clone(),
                            source: scope.source.clone(),
                        },
                        request_id: approval_id.clone(),
                        expected_revision: "0".into(),
                        answer: crate::agsdl_host_human030::HumanAnswer030::Approval {
                            choice: "yes".into(),
                            comment: "Before the deadline".into(),
                        },
                    },
                )
                .await
                .unwrap();
            let accepted: bool = sqlx::query_scalar(
                "SELECT accepted FROM engine_flow030_human_submissions WHERE receipt_id=?",
            )
            .bind(receipt.receipt)
            .fetch_one(&f.pool)
            .await
            .unwrap();
            assert!(accepted);
            assert_eq!(
                crate::agsdl_host_clock030::Clock030::now_ms(clock.as_ref()),
                801
            );
        } else {
            operator_control(&f, &scope, "pause", Action::PauseRun)
                .await
                .unwrap();
        }
        operator_wait(async || {
            (operator_view(&f, &scope).await.operator_works.get(&held_id)
                == Some(&OperatorWorkState::Held))
            .then_some(())
        })
        .await;
        assert_eq!(
            operator_control(
                &f,
                &scope,
                "bad-resume",
                Action::ResumeWork {
                    activation_id: held_id
                }
            )
            .await
            .unwrap_err()
            .code,
            "OPERATOR_TRANSITION"
        );
        deliver_operator(&f, &scope, "delayed", "queue")
            .await
            .unwrap();

        let human_scope = crate::persistence::public030::HumanScope030 {
            system_start_id: scope.system_start_id.clone(),
            source: scope.source.clone(),
        };
        let humans = f.host.human_page(&f.pool, human_scope, None).await.unwrap();
        if !answer {
            let human = humans
                .requests
                .iter()
                .find(|r| r.id == approval_id)
                .unwrap();
            let facts: Value = serde_json::from_str(human.flow_json.as_deref().unwrap()).unwrap();
            assert_eq!(facts["clock"]["value"]["timeoutMs"], "800");
        }
        clock.advance_to(801).unwrap();
        registry.wake(&scope.system_start_id);
        operator_wait(async || {
            let page = operator_view(&f, &scope).await;
            page.items
                .iter()
                .any(|item| {
                    matches!(item, RuntimeProjectionItem030::Activation {value}
                if value.step == Some(vec!["approval".into()]) && value.phase == "deferred")
                })
                .then_some(())
        })
        .await;
        assert_eq!(agent.starts.lock().unwrap().as_slice(), ["seed", "work"]);
        let view = operator_view(&f, &scope).await;
        assert!(view.paused && view.verdict.is_none());
        assert!(view.items.iter().any(|item| matches!(item, RuntimeProjectionItem030::Activation {value}
            if value.phase == "deferred" && value.message.as_ref().is_some_and(|m| m.message_json.contains("delayed")))));
        let code: Option<String> = sqlx::query_scalar("SELECT resolution_json ->> '$.failure' FROM engine_flow030_human_requests WHERE request_id=?")
            .bind(approval_id).fetch_one(&f.pool).await.unwrap();
        assert_eq!(code.as_deref(), (!answer).then_some("APPROVAL_TIMEOUT"));

        if stop {
            f.host
                .request_stop(
                    &f.pool,
                    &tasks,
                    &EngineStopRequest {
                        system_start_id: scope.system_start_id.clone(),
                        request_id: "stop".into(),
                        activation_id: None,
                    },
                )
                .await
                .unwrap();
        } else {
            operator_control(&f, &scope, "resume-run", Action::ResumeRun)
                .await
                .unwrap();
            if !answer {
                operator_wait(async || {
                    agent
                        .starts
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|step| step == "expired")
                        .then_some(())
                })
                .await;
                assert_eq!(
                    agent.starts.lock().unwrap().as_slice(),
                    ["seed", "work", "expired"]
                );
            }
            agent.finish_work.notify_one();
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            registry.wait(&scope.system_start_id),
        )
        .await
        .unwrap()
        .unwrap();
        let page = operator_view(&f, &scope).await;
        assert_eq!(
            page.verdict.as_deref(),
            Some(if stop { "cancelled" } else { "succeeded" })
        );
        assert!(!page.paused && page.operator_works.is_empty());
        assert_eq!(
            agent.starts.lock().unwrap().as_slice(),
            if stop {
                &["seed", "work"][..]
            } else if answer {
                &["seed", "work", "queued", "message"][..]
            } else {
                &["seed", "work", "expired", "queued", "message"][..]
            }
        );
    }
}

#[tokio::test]
async fn operator_resume_routes_a_join_failure_with_the_original_result_evidence() {
    use crate::api::OperatorAction as Action;
    use crate::persistence::flow030::FlowEffectKind030;
    for approval in [false, true] {
        let work = if approval {
            json!({"type":"approval","timeoutMs":800,"next":{"yes":"join","no":"join"}})
        } else {
            json!({"type":"agent","agent":"worker","instance":"new","next":"join"})
        };
        let f = Fixture::with_document(json!({
            "contract":"agsdl-0.4.0","id":"deferred-branch-failure",
            "agents":{"worker":{"harness":"codex","permissions":"read-only"}},
            "flow":{"entry":"seed","steps":{
                "seed":{"type":"agent","agent":"worker","next":["work","sibling"]},
                "work":work,
                "sibling":{"type":"agent","agent":"worker","instance":"new","next":"join"},
                "join":{"type":"join","next":[],"onError":"handler"},
                "handler":{"type":"agent","agent":"worker"}
            }}
        }))
        .await;
        let scope = operator_scope(&f).await;
        let tasks = StreamTasks::default();
        let registry = f.host.flow030().supervisor_registry();
        registry.reserve(&scope.system_start_id).unwrap();
        let agent = Arc::new(PausableAgent {
            disconnect_on_hold: true,
            ..Default::default()
        });
        let clock = f
            .host
            .flow030()
            .human_runtime()
            .virtual_clock()
            .await
            .unwrap();
        start_operator_supervisor(&f, agent.clone(), &tasks);
        let inspect = async || {
            crate::agsdl_host_flow030::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
                .await
                .unwrap()
                .flow
        };
        let activation_id = if approval {
            operator_wait(async || sqlx::query_scalar::<_, String>(
                "SELECT work_ids_json ->> '$[0]' FROM engine_flow030_human_requests WHERE kind='approval'",
            ).fetch_optional(&f.pool).await.unwrap()).await
        } else {
            operator_wait(async || {
                inspect()
                    .await
                    .state
                    .activations
                    .into_iter()
                    .find(|a| {
                        a.step.as_deref() == Some(&["work".into()])
                            && a.phase == "running"
                            && a.physical
                    })
                    .map(|a| a.id)
            })
            .await
        };
        operator_wait(async || {
            agent
                .starts
                .lock()
                .unwrap()
                .iter()
                .any(|step| step == "sibling")
                .then_some(())
        })
        .await;
        operator_control(&f, &scope, "pause", Action::PauseRun)
            .await
            .unwrap();
        if approval {
            clock.advance_to(801).unwrap();
            registry.wake(&scope.system_start_id);
        }
        let origin = operator_wait(async || {
            let state = inspect().await.state;
            let deferred = state
                .activations
                .iter()
                .any(|a| a.id == activation_id && a.phase == "deferred");
            (deferred && state.operator_holds.values().all(|hold| hold.ready)).then(|| {
                state
                    .events
                    .into_iter()
                    .find_map(|(id, record)| {
                        let event: Value = serde_json::from_str(&record.event_json).unwrap();
                        (event.pointer("/kind/WorkResult/work/activationId")
                            == Some(&json!(activation_id))
                            && event.pointer("/kind/WorkResult/result/Failed").is_some())
                        .then_some(id)
                    })
                    .expect("original result event")
            })
        })
        .await;
        assert!(!agent.starts.lock().unwrap().contains(&"handler".into()));
        let resumed = operator_control(&f, &scope, "resume", Action::ResumeRun)
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            registry.wait(&scope.system_start_id),
        )
        .await
        .unwrap()
        .unwrap();
        let done = inspect().await;
        assert_eq!(done.state.verdict.as_deref(), Some("succeeded"));
        assert!(agent.starts.lock().unwrap().contains(&"handler".into()));
        assert!(done.effects.iter().any(|row| {
            let effect: crate::persistence::flow030::FlowEffect030 = serde_json::from_value(row["effect"].clone()).unwrap();
            resumed.effect_ids.contains(&effect.id) && matches!(effect.kind,
                FlowEffectKind030::Failure {activation_id: id, origin_event_id: Some(event), counted: true, ..}
                    if id == activation_id && event == origin)
        }));
        let replay = crate::persistence::replay_verify030::verify_path030(
            &f._temp.path().join("run.db"),
            &scope.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{:?}", replay.divergence);
    }
}

#[tokio::test]
async fn operator_resume_routes_join_failure_from_a_steer_settled_during_pause() {
    use crate::api::OperatorAction as Action;
    use crate::persistence::flow030::FlowEffectKind030;

    let f = Fixture::with_document(json!({
        "contract":"agsdl-0.4.0","id":"deferred-steer-failure",
        "agents":{"worker":{"harness":"codex","permissions":"read-only"}},
        "flow":{"entry":"seed","steps":{
            "seed":{"type":"agent","agent":"worker","next":["work","nudge","sibling"]},
            "work":{"type":"agent","agent":"worker"},
            "nudge":{"type":"agent","agent":"worker","delivery":"steer","next":"join"},
            "sibling":{"type":"agent","agent":"worker","instance":"new","next":"join"},
            "join":{"type":"join","next":[],"onError":"handler"},
            "handler":{"type":"agent","agent":"worker"}
        }}
    }))
    .await;
    let scope = operator_scope(&f).await;
    let tasks = StreamTasks::default();
    let registry = f.host.flow030().supervisor_registry();
    registry.reserve(&scope.system_start_id).unwrap();
    let steer = Arc::new(DeferredSteer::default());
    let agent = Arc::new(PausableAgent {
        deferred_steer: Some(steer.clone()),
        ..Default::default()
    });
    start_operator_supervisor(&f, agent.clone(), &tasks);
    tokio::time::timeout(std::time::Duration::from_secs(10), steer.sent.notified())
        .await
        .unwrap();
    operator_wait(async || {
        let view = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
            .await
            .unwrap();
        view.flow
            .state
            .activations
            .iter()
            .any(|activation| {
                activation.step.as_deref() == Some(&["sibling".into()])
                    && matches!(
                        activation.result,
                        Some(crate::persistence::flow030::WorkResultRecord030::Completed { .. })
                    )
            })
            .then_some(())
    })
    .await;
    let dispatch = registry
        .dispatcher(&scope.system_start_id)
        .unwrap()
        .lock
        .unwrap();
    let gate = dispatch.lock().await;
    let pause = operator_control(&f, &scope, "pause", Action::PauseRun);
    tokio::pin!(pause);
    assert!(futures::poll!(&mut pause).is_pending());
    let block = dispatch.lock();
    tokio::pin!(block);
    assert!(futures::poll!(&mut block).is_pending());
    drop(gate);
    let paused = pause.await.unwrap();
    let block = block.await;
    let runtime = f.host.flow030();
    let view = flow::inspect_run(runtime, &f.host, &f.pool, &f.owner)
        .await
        .unwrap();
    let pause_event: Value =
        serde_json::from_str(&view.flow.state.events[&paused.event_id].event_json).unwrap();
    runtime
        .begin_event_commit(&crate::persistence::flow030::FlowEvent030 {
            identity: f.identity.clone(),
            event_id: paused.event_id.clone(),
            expected_revision: pause_event["expectedRevision"].as_str().unwrap().into(),
            kind: crate::persistence::flow030::FlowEventKind030::Operator(
                serde_json::from_value(pause_event["kind"]["Operator"].clone()).unwrap(),
            ),
        })
        .unwrap();
    steer.report.notify_one();
    // The native steer settles independently of the dispatcher. It must
    // reconcile the durable Pause before committing its own evidence.
    operator_wait(async || {
        let view = flow::inspect_run(runtime, &f.host, &f.pool, &f.owner)
            .await
            .unwrap();
        (view.flow.state.steer_deliveries[0].status == "failed").then_some(())
    })
    .await;
    runtime.available(&f.identity).unwrap();
    drop(block);
    let (activation_id, origin_event_id) = operator_wait(async || {
        let view = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
            .await
            .unwrap();
        let state = &view.flow.state;
        let delivery = state.steer_deliveries.first()?;
        (delivery.status == "failed" && state.operator_holds.values().all(|hold| hold.ready)).then(
            || {
                assert_eq!(delivery.reason.as_deref(), Some("HARNESS_REFUSED"));
                (
                    delivery.delivery_activation_id.clone(),
                    delivery.resolved_event_id.clone().unwrap(),
                )
            },
        )
    })
    .await;
    assert!(!agent
        .starts
        .lock()
        .unwrap()
        .iter()
        .any(|step| step == "handler"));
    let resume = operator_control(&f, &scope, "resume", Action::ResumeRun)
        .await
        .unwrap();
    agent.finish_work.notify_one();
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        registry.wait(&scope.system_start_id),
    )
    .await
    .unwrap()
    .unwrap();
    let done = flow::inspect_run(f.host.flow030(), &f.host, &f.pool, &f.owner)
        .await
        .unwrap()
        .flow;
    assert_eq!(done.state.verdict.as_deref(), Some("succeeded"));
    assert!(agent
        .starts
        .lock()
        .unwrap()
        .iter()
        .any(|step| step == "handler"));
    assert!(done.effects.iter().any(|row| {
        let effect: crate::persistence::flow030::FlowEffect030 = serde_json::from_value(row["effect"].clone()).unwrap();
        resume.effect_ids.contains(&effect.id) && matches!(effect.kind,
            FlowEffectKind030::Failure {activation_id: id, origin_event_id: Some(origin), counted: true, ..}
                if id == activation_id && origin == origin_event_id)
    }));
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &scope.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

#[tokio::test]
async fn operator_stop_supersedes_the_exact_pending_pause_clock_ticket() {
    use crate::api::OperatorAction as Action;
    let f = Fixture::with_document(json!({
        "contract":"agsdl-0.4.0","id":"stop-before-pause-clock",
        "agents":{"worker":{"harness":"codex","permissions":"read-only"}},
        "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker","timeoutMs":1000}}}
    }))
    .await;
    let scope = operator_scope(&f).await;
    let tasks = StreamTasks::default();
    let registry = f.host.flow030().supervisor_registry();
    registry.reserve(&scope.system_start_id).unwrap();
    let agent = Arc::new(PausableAgent::default());
    start_operator_supervisor(&f, agent.clone(), &tasks);
    operator_wait(async || (!agent.starts.lock().unwrap().is_empty()).then_some(())).await;

    // After Pause commits, another waiter holds dispatch before the supervisor
    // can evaluate the reserved ticket. Stop is independent of dispatch.
    let dispatch = registry
        .dispatcher(&scope.system_start_id)
        .unwrap()
        .lock
        .unwrap();
    let gate = dispatch.lock().await;
    let pause = operator_control(&f, &scope, "pause", Action::PauseRun);
    tokio::pin!(pause);
    assert!(futures::poll!(&mut pause).is_pending());
    let block = dispatch.lock();
    tokio::pin!(block);
    assert!(futures::poll!(&mut block).is_pending());
    drop(gate);
    pause.await.unwrap();
    let block = block.await;
    let (ticket, raw): (String, String) = sqlx::query_as(
        "SELECT event_id,ticket_json FROM engine_flow030_clock_events WHERE output_json IS NULL
         AND json_extract(ticket_json ->> '$.eventJson', '$.event.kind')='operatorHold'",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    f.host
        .request_stop(
            &f.pool,
            &tasks,
            &EngineStopRequest {
                system_start_id: scope.system_start_id.clone(),
                request_id: "stop".into(),
                activation_id: None,
            },
        )
        .await
        .unwrap();
    drop(block);
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        registry.wait(&scope.system_start_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        operator_view(&f, &scope).await.verdict.as_deref(),
        Some("cancelled")
    );
    let stop_receipt: String = sqlx::query_scalar(
        "SELECT receipt_json FROM engine_flow030_system_stop_requests WHERE request_id='stop'",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    let stop_receipt: Value = serde_json::from_str(&stop_receipt).unwrap();
    assert_eq!(
        stop_receipt["supersededClockTicket"],
        json!(crate::agsdl_host_flow030::SupersededClockTicket030::new(
            &ticket, &raw
        ))
    );
    let verify = async || {
        crate::persistence::replay_verify030::verify_path030(
            &f._temp.path().join("run.db"),
            &scope.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await
    };
    let replay = verify().await;
    assert!(replay.ok, "{:?}", replay.divergence);

    sqlx::query("DROP TRIGGER engine_flow030_clock_ticket_immutable")
        .execute(&f.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE engine_flow030_clock_events SET ticket_json=? WHERE event_id=?")
        .bind(format!("{raw} "))
        .bind(ticket)
        .execute(&f.pool)
        .await
        .unwrap();
    let replay = verify().await;
    assert!(!replay.ok, "Replay accepted a different clock ticket");
}

#[tokio::test]
async fn operator_stop_preserves_an_accepted_approval_that_has_not_routed() {
    let f = Fixture::with_document(json!({
        "contract":"agsdl-0.4.0","id":"stop-before-approval-result",
        "agents":{"worker":{"harness":"codex","permissions":"read-only"}},
        "flow":{"entry":"approval","steps":{
            "approval":{"type":"approval","next":{"yes":"handler","no":"handler"}},
            "handler":{"type":"agent","agent":"worker"}
        }}
    }))
    .await;
    let scope = operator_scope(&f).await;
    let tasks = StreamTasks::default();
    let registry = f.host.flow030().supervisor_registry();
    registry.reserve(&scope.system_start_id).unwrap();
    let agent = Arc::new(PausableAgent::default());
    start_operator_supervisor(&f, agent.clone(), &tasks);
    let id = operator_wait(async || {
        sqlx::query_scalar::<_, String>(
            "SELECT request_id FROM engine_flow030_human_requests WHERE kind='approval'",
        )
        .fetch_optional(&f.pool)
        .await
        .unwrap()
    })
    .await;
    let dispatch = registry
        .dispatcher(&scope.system_start_id)
        .unwrap()
        .lock
        .unwrap();
    let block = dispatch.lock().await;
    let receipt = f
        .host
        .submit_person(
            &f.pool,
            crate::api::HumanSubmission {
                answer_id: None,
                scope: crate::persistence::public030::HumanScope030 {
                    system_start_id: scope.system_start_id.clone(),
                    source: scope.source.clone(),
                },
                request_id: id,
                expected_revision: "0".into(),
                answer: crate::agsdl_host_human030::HumanAnswer030::Approval {
                    choice: "yes".into(),
                    comment: "Reviewed".into(),
                },
            },
        )
        .await
        .unwrap();
    let accepted: bool = sqlx::query_scalar(
        "SELECT accepted FROM engine_flow030_human_submissions WHERE receipt_id=?",
    )
    .bind(receipt.receipt)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert!(accepted);
    f.host
        .request_stop(
            &f.pool,
            &tasks,
            &EngineStopRequest {
                system_start_id: scope.system_start_id.clone(),
                request_id: "stop".into(),
                activation_id: None,
            },
        )
        .await
        .unwrap();
    drop(block);
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        registry.wait(&scope.system_start_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        operator_view(&f, &scope).await.verdict.as_deref(),
        Some("cancelled")
    );
    assert!(agent.starts.lock().unwrap().is_empty());
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &scope.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_stop_during_clock_retirement_preserves_the_prior_result() {
    let f = Fixture::with_document(json!({
        "contract":"agsdl-0.4.0","id":"stop-during-clock-retirement",
        "agents":{"worker":{"harness":"codex","permissions":"read-only"}},
        "flow":{"entry":"work","steps":{
            "work":{"type":"agent","agent":"worker","timeoutMs":10000,"next":"handler"},
            "handler":{"type":"agent","agent":"worker"}
        }}
    }))
    .await;
    let scope = operator_scope(&f).await;
    let tasks = StreamTasks::default();
    let registry = f.host.flow030().supervisor_registry();
    registry.reserve(&scope.system_start_id).unwrap();
    let trace = f._temp.path().join("trace.jsonl");
    std::fs::write(
        trace.with_extension("jsonl.script"),
        json!([envelope(json!({"results":{}}))]).to_string(),
    )
    .unwrap();

    let (retiring, wait_for_retirement) = tokio::sync::oneshot::channel();
    let retiring = std::sync::Mutex::new(Some(retiring));
    let (release, stop_committed) = std::sync::mpsc::sync_channel(1);
    let stop_committed = std::sync::Mutex::new(stop_committed);
    f.host
        .start_lease()
        .await
        .unwrap()
        .clock_jobs030()
        .approval_check_probe(Arc::new(move |raw, _| {
            let job: crate::agsdl_host_route030::HostRouteJob030 =
                serde_json::from_str(raw).unwrap();
            let request: Value = serde_json::from_str(&job.input_json).unwrap();
            if request["operation"] == "humanClock" {
                let clock: crate::agsdl_host_clock030::HostClockInput030 =
                    serde_json::from_value(request["input"].clone()).unwrap();
                let event: Value = serde_json::from_str(&clock.event_json).unwrap();
                if event["event"]["kind"] == "retire" {
                    if let Some(signal) = retiring.lock().unwrap().take() {
                        signal.send(()).unwrap();
                        stop_committed
                            .lock()
                            .unwrap()
                            .recv_timeout(std::time::Duration::from_secs(10))
                            .unwrap();
                    }
                }
            }
        }));
    start_operator_supervisor(&f, Arc::new(executor(&f, &trace, None)), &tasks);
    tokio::time::timeout(std::time::Duration::from_secs(10), wait_for_retirement)
        .await
        .unwrap()
        .unwrap();
    f.host
        .request_stop(
            &f.pool,
            &tasks,
            &EngineStopRequest {
                system_start_id: scope.system_start_id.clone(),
                request_id: "stop".into(),
                activation_id: None,
            },
        )
        .await
        .unwrap();
    release.send(()).unwrap();

    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        registry.wait(&scope.system_start_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        operator_view(&f, &scope).await.verdict.as_deref(),
        Some("cancelled")
    );
    assert_eq!(requests(&trace, "turn/start").len(), 1);
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &scope.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

#[tokio::test]
async fn supervisor_cancels_an_unadmitted_approval_when_stop_wins_before_dispatch() {
    let f = Fixture::with_document(json!({
        "contract":"agsdl-0.4.0","id":"stop-before-approval-admission",
        "agents":{},
        "flow":{"entry":"approval","steps":{
            "approval":{"type":"approval","next":{"yes":[],"no":[]}}
        }}
    }))
    .await;
    let scope = operator_scope(&f).await;
    let tasks = StreamTasks::default();
    let runtime = f.host.flow030();
    let registry = runtime.supervisor_registry();
    registry.reserve(&scope.system_start_id).unwrap();
    let stopped = flow::request_system_stop030(
        runtime,
        &f.pool,
        &EngineStopRequest {
            system_start_id: scope.system_start_id.clone(),
            request_id: "stop".into(),
            activation_id: None,
        },
    )
    .await
    .unwrap();
    // Dispatch sees the durable Stop before the caller's cleanup can run.
    assert!(
        stopped
            .control()
            .read(&f.pool)
            .await
            .unwrap()
            .state
            .activations[0]
            .physical
    );

    let clock = crate::agsdl_host_human_executor030::HumanClockRuntime030 {
        app: f.host.as_ref().clone(),
        pool: f.pool.clone(),
        tasks: tasks.clone(),
        identity: f.identity.clone(),
    };
    assert!(
        crate::agsdl_host_runtime030::RuntimeClock030::next_wake(&clock)
            .await
            .unwrap()
            .is_none()
    );

    start_operator_supervisor(&f, Arc::new(PausableAgent::default()), &tasks);
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        registry.wait(&scope.system_start_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        operator_view(&f, &scope).await.verdict.as_deref(),
        Some("cancelled")
    );
    let replay = crate::persistence::replay_verify030::verify_path030(
        &f._temp.path().join("run.db"),
        &scope.system_start_id,
        &f.identity.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{:?}", replay.divergence);
}
