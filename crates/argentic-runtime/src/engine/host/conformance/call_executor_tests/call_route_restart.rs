//! Native HTTP transport and a process exiting without cleanup at a commit boundary.
use super::*;
use crate::{api::StreamTasks, host::HostContext};
use axum::{http::StatusCode, response::IntoResponse, routing::post, Json, Router};

struct UnavailablePolicy {
    malformed: bool,
}
impl crate::host::PolicySource for UnavailablePolicy {
    fn lock_ceiling(&self) -> crate::host::PolicyFuture<'_, crate::host::HostPolicyLease> {
        Box::pin(async move {
            if self.malformed {
                // A policy provider can fail to parse its own input before deciding.
                serde_json::from_str::<Value>("{")?;
            }
            Err(crate::persistence::failure(
                "STORAGE",
                "policy",
                "test read failed",
            ))
        })
    }

    fn lock_project<'a>(
        &'a self,
        _: &'a str,
    ) -> crate::host::PolicyFuture<'a, crate::host::ProjectPolicyLease> {
        panic!("host policy unavailable")
    }
}

struct NoAgentActions;
impl crate::host::ActionPolicySource for NoAgentActions {
    fn lock_current<'a>(
        &'a self,
        _: &'a StartCapture030,
        _: &'a Value,
    ) -> crate::host::PolicyFuture<'a, crate::host::ActionPolicyLease> {
        panic!("this run has no agent")
    }
}

fn authorize_peer(context: HostContext) -> HostContext {
    context.with_mcp_http(Arc::new(|_, server, _, _, names| {
        assert_eq!(server, "peer");
        assert!(names.is_empty());
        Some(Default::default())
    }))
}

async fn capture_from(pool: &sqlx::SqlitePool) -> StartCapture030 {
    let raw: String = sqlx::query_scalar("SELECT capture_json FROM engine_start030_requests")
        .fetch_one(pool)
        .await
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

async fn crash_before_route(root: &Path) -> ! {
    let cut = std::env::var(CRASH_BOUNDARY).unwrap();
    if cut == "resume" {
        let path =
            std::path::PathBuf::from(std::fs::read_to_string(root.join("database")).unwrap());
        let pool = crate::sqlite::open_file(&path).await.unwrap();
        let capture = capture_from(&pool).await;
        let (config, policy) =
            crate::test_context::context_with_policy(path.parent().unwrap().join("config"));
        policy.workspace().await;
        let engine = crate::Engine::new();
        let hook = engine.flow030().install_operator_test_hook("call.terminal");
        let tasks = StreamTasks::default();
        let recovered = engine
            .recover_call_routes(
                &pool,
                &authorize_peer(config),
                &tasks,
                std::slice::from_ref(&capture),
                Arc::new(NoAgentActions),
            )
            .await
            .unwrap();
        assert_eq!(recovered, [capture.identity]);
        tokio::time::timeout(Duration::from_secs(15), hook.reached())
            .await
            .unwrap();
        std::process::exit(0);
    }
    let addr = std::env::var(CRASH_PEER).unwrap();
    let project = root.join("project");
    std::fs::create_dir(&project).unwrap();
    let mut document = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"restart-route",
        "agents":{},"mcpServers":{"peer":{"url":format!("http://{addr}/mcp")}},
        "flow":{"entry":"build","steps":{
            "build":{"type":"call","mcp":{"server":"peer","tool":"build"},"next":"ship"},
            "ship":{"type":"call","mcp":{"server":"peer","tool":"ship"}}
        }}
    });
    let steps = &mut document["flow"]["steps"];
    if matches!(cut.as_str(), "chain" | "second" | "fork") {
        steps["build"]["next"] = json!("check");
        steps["check"] =
            json!({"type":"call","mcp":{"server":"peer","tool":"check"},"next":"pack"});
        steps["pack"] = json!({"type":"call","mcp":{"server":"peer","tool":"pack"},"next":"ship"});
        if cut == "fork" {
            steps["check"]["next"] = json!(["pack", "ship"]);
            steps["pack"].as_object_mut().unwrap().remove("next");
        }
    }
    if cut == "unused" {
        document["compositions"] = json!({
            "unused":{"entry":"local","outputs":["done"],"steps":{
                "local":{"type":"call","command":"printf unused","next":{"output":"done"}}
            }}
        });
    }
    std::fs::write(project.join("agsdl.json"), document.to_string()).unwrap();
    let f = Fixture::new_in(
        if cut == "unused" {
            r#"{"entry":{},"timeline":[],"mcpOnly":true}"#
        } else {
            r#"{"entry":{},"timeline":[]}"#
        },
        false,
        Some(&project),
        tempfile::tempdir_in(root).unwrap(),
    )
    .await;
    let boundary = match cut.as_str() {
        "call.received" => "call.received",
        "call.terminal" | "stopped" | "chain" | "second" | "fork" | "unused" => "call.terminal",
        _ => unreachable!(),
    };
    let hook = f.host.flow030().install_nth_operator_test_hook(
        boundary,
        if matches!(cut.as_str(), "second" | "fork") {
            2
        } else {
            1
        },
    );
    let config = authorize_peer(f.config.clone());
    let _tasks = start_calls(
        &f,
        config.clone(),
        Arc::new(NativeCallTransport030 {
            config,
            humans: None,
        }),
    );
    // The second boundary includes two durable launches and an intervening route.
    let seconds = if matches!(cut.as_str(), "second" | "fork") {
        30
    } else {
        15
    };
    tokio::time::timeout(Duration::from_secs(seconds), hook.reached())
        .await
        .unwrap_or_else(|_| panic!("missing crash boundary {cut}"));
    if cut == "stopped" {
        flow::request_system_stop030(
            f.host.flow030(),
            &f.pool,
            &EngineStopRequest {
                system_start_id: "system".into(),
                request_id: STOP.into(),
                activation_id: None,
            },
        )
        .await
        .unwrap();
    }
    std::fs::write(
        root.join("database"),
        f._temp.path().join("run.db").as_os_str().as_encoded_bytes(),
    )
    .unwrap();
    std::process::exit(0);
}

#[tokio::test]
async fn entry_call_routes_once_across_process_restart() {
    if let Some(root) = std::env::var_os(CRASH_ROOT) {
        crash_before_route(Path::new(&root)).await;
    }
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let app = Router::new().route(
        "/mcp",
        post(move |Json(message): Json<Value>| {
            let recorded = recorded.clone();
            async move {
                let result = match message["method"].as_str().unwrap() {
                    "initialize" => {
                        json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}}})
                    }
                    "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
                    "tools/call" => {
                        recorded
                            .lock()
                            .unwrap()
                            .push(message["params"]["name"].as_str().unwrap().to_owned());
                        json!({"content":[{"type":"text","text":"done"}]})
                    }
                    method => panic!("unexpected MCP method {method}"),
                };
                Json(json!({"jsonrpc":"2.0","id":message["id"],"result":result})).into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    #[derive(Debug, PartialEq)]
    enum Case {
        Resume,
        SameGeneration,
        ThreeRestarts,
        Fork,
        NoHttp,
        DuplicateApproval,
        ReplayUnavailable,
        DamagedHistory(&'static str),
        LostGeneration,
        RouteUnavailable,
        Stop,
        StoppedBeforeCrash,
        RestartAgain,
        PolicyUnavailable,
        MalformedPolicy,
        UnusedComposition,
        ReceiptUnavailable,
        ClockUnavailable,
        HumanReadUnavailable,
        RawOnly,
        PolicyDenied,
        ForeignCapture,
        Corrupt(&'static str),
    }
    use Case::*;
    let cases = [
        MalformedPolicy,
        UnusedComposition,
        SameGeneration,
        ThreeRestarts,
        Fork,
        NoHttp,
        DuplicateApproval,
        ReplayUnavailable,
        LostGeneration,
        RouteUnavailable,
        DamagedHistory("UPDATE engine_flow030_call_recovery SET physical_end=NULL WHERE call_id=(SELECT call_id FROM engine_flow030_calls ORDER BY rowid LIMIT 1)"),
        DamagedHistory("UPDATE engine_flow030_route_source_attestations SET capture_sha256='foreign'"),
        DamagedHistory("UPDATE engine_flow030_route_source_attestations SET source_json='{}'"),
        DamagedHistory("UPDATE engine_flow030_preparations SET generation='other'"),
        DamagedHistory("UPDATE engine_flow030_preparations SET result_json=json_set(result_json,'$.provenance[0].prompt','other')"),
        DamagedHistory("UPDATE engine_flow030_occurrence_provenance SET provenance_json=json_set(provenance_json,'$.prompt','other')"),
        DamagedHistory("UPDATE engine_flow030_outbox SET status='pending',settlement_json=NULL WHERE settlement_json ->> '$.kind'='nativeRoutePrepared030'"),
        DamagedHistory("UPDATE engine_flow030_outbox SET status='uncertain' WHERE status='pending'"),
        DamagedHistory("UPDATE engine_flow030_clock_works SET retired=0 WHERE retired=1"),
        DamagedHistory("UPDATE engine_flow030_handoff_clock SET started_ms='99999999' WHERE rowid=(SELECT min(rowid) FROM engine_flow030_handoff_clock)"),
        DamagedHistory("INSERT INTO engine_flow030_human_requests(system_id,invocation_id,request_id,kind,work_ids_json,payload_json,opened_ms,deadline_json,delivery) VALUES('system','flow','old','ask','[]','{}','1','{}','acknowledged')"),
        DamagedHistory("INSERT INTO engine_flow030_work_admissions SELECT system_id,invocation_id,activation_id,start_effect_id,'owner','generation','capture','{}','{}','{}','{}' FROM engine_flow030_calls ORDER BY rowid LIMIT 1"),
        DamagedHistory("INSERT INTO engine_flow030_occurrence_provenance SELECT system_id,invocation_id,native_receipt_id,0,'1',provenance_json FROM engine_flow030_occurrence_provenance"),
        Resume,
        Stop,
        StoppedBeforeCrash,
        RestartAgain,
        PolicyUnavailable,
        ReceiptUnavailable,
        ClockUnavailable,
        HumanReadUnavailable,
        RawOnly,
        PolicyDenied,
        ForeignCapture,
        Corrupt("UPDATE engine_flow030_call_recovery SET physical_end=NULL"),
        Corrupt("UPDATE engine_flow030_call_recovery SET executor_json=json_set(executor_json,'$.identity.requestId','other:2')"),
        Corrupt("UPDATE engine_flow030_call_recovery SET executor_json=json_set(executor_json,'$.identity.requestId',call_id || ':999')"),
        Corrupt("UPDATE engine_flow030_calls SET received_json=json_set(received_json,'$.physical.receiptId','other')"),
        Corrupt("UPDATE engine_flow030_owners SET generation='other'"),
        Corrupt("UPDATE engine_flow030_outbox SET status='uncertain' WHERE status='pending'"),
    ];
    for case in cases {
        let boundary = match case {
            ThreeRestarts | LostGeneration => "chain",
            SameGeneration | DamagedHistory(_) | DuplicateApproval | NoHttp | RouteUnavailable
            | ReplayUnavailable | Stop | PolicyDenied => "second",
            Fork => "fork",
            UnusedComposition => "unused",
            RawOnly => "call.received",
            StoppedBeforeCrash => "stopped",
            _ => "call.terminal",
        };
        calls.lock().unwrap().clear();
        let directory = tempfile::tempdir().unwrap();
        let test = concat!(
            module_path!(),
            "::entry_call_routes_once_across_process_restart"
        );
        let path = run_crashed_host(directory.path(), test, Some(addr), Some(boundary)).await;
        let chain = ["build", "check", "pack", "ship"];
        let mut completed = if matches!(boundary, "second" | "fork") {
            2
        } else {
            1
        };
        if boundary == "chain" {
            let cuts = if case == ThreeRestarts { 3 } else { 2 };
            while completed < cuts {
                assert_eq!(*calls.lock().unwrap(), chain[..completed]);
                run_crashed_host(directory.path(), test, Some(addr), Some("resume")).await;
                completed += 1;
            }
        }
        let prefix = &chain[..completed];
        assert_eq!(*calls.lock().unwrap(), prefix);
        let pool = crate::sqlite::open_file(&path).await.unwrap();
        let mut capture = capture_from(&pool).await;
        if case == ForeignCapture {
            capture.identity.snapshot_id = "another-snapshot".into();
        }
        let (config, policy) =
            crate::test_context::context_with_policy(path.parent().unwrap().join("config"));
        if case != PolicyDenied {
            policy.workspace().await;
        }
        let config = if case == NoHttp {
            config
        } else {
            authorize_peer(config)
        };
        if case == LostGeneration {
            sqlx::query("DROP TRIGGER engine_flow030_previous_owner_immutable")
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query("UPDATE engine_flow030_previous_owners SET generation='other'")
                .execute(&pool)
                .await
                .unwrap();
        }
        if let Corrupt(mutation) | DamagedHistory(mutation) = case {
            for (table, trigger) in [
                ("route_source_attestations", "route_source_immutable"),
                ("handoff_clock", "handoff_clock_immutable"),
                ("preparations", "preparation_immutable"),
                ("occurrence_provenance", "occurrence_provenance_immutable"),
            ] {
                if mutation.starts_with(&format!("UPDATE engine_flow030_{table} ")) {
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "DROP TRIGGER engine_flow030_{trigger}"
                    )))
                    .execute(&pool)
                    .await
                    .unwrap();
                }
            }
            if mutation.starts_with("UPDATE engine_flow030_calls ") {
                // Simulate damaged storage in this disposable database only.
                sqlx::query("DROP TRIGGER engine_flow030_call_progress")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            assert_eq!(
                sqlx::query(sqlx::AssertSqlSafe(mutation))
                    .execute(&pool)
                    .await
                    .unwrap()
                    .rows_affected(),
                1
            );
        }
        let mut engine = crate::Engine::new();
        let gap = matches!(case, Stop | RestartAgain).then(|| {
            engine
                .flow030()
                .install_operator_test_hook("supervisor.pass")
        });
        let tasks = StreamTasks::default();
        if matches!(
            case,
            PolicyUnavailable
                | MalformedPolicy
                | ReceiptUnavailable
                | ClockUnavailable
                | HumanReadUnavailable
                | RouteUnavailable
                | ReplayUnavailable
        ) {
            let unavailable = if matches!(case, PolicyUnavailable | MalformedPolicy) {
                HostContext::new(
                    path.parent().unwrap().join("config"),
                    Arc::new(UnavailablePolicy {
                        malformed: case == MalformedPolicy,
                    }),
                )
            } else if case == ReplayUnavailable {
                sqlx::query("ALTER TABLE engine_flow030_handoff_clock RENAME COLUMN started_ms TO unavailable_started")
                    .execute(&pool).await.unwrap();
                config.clone()
            } else if case == RouteUnavailable {
                sqlx::query("ALTER TABLE engine_flow030_preparations RENAME COLUMN result_json TO unavailable_result")
                    .execute(&pool).await.unwrap();
                config.clone()
            } else if case == ReceiptUnavailable {
                // Make the sealed reader's SELECT fail without changing the receipt.
                sqlx::query("ALTER TABLE engine_flow030_calls RENAME COLUMN attempt_json TO unavailable_attempt")
                    .execute(&pool).await.unwrap();
                config.clone()
            } else if case == HumanReadUnavailable {
                // Only the post-transfer human replay reads this column.
                sqlx::query("ALTER TABLE engine_flow030_human_submissions RENAME COLUMN accepted TO unavailable_accepted")
                    .execute(&pool).await.unwrap();
                config.clone()
            } else {
                sqlx::query("CREATE TRIGGER reject_clock BEFORE INSERT ON engine_flow030_clock BEGIN SELECT RAISE(ABORT, 'clock unavailable'); END")
                    .execute(&pool).await.unwrap();
                config.clone()
            };
            let error = engine
                .recover_call_routes(
                    &pool,
                    &unavailable,
                    &tasks,
                    std::slice::from_ref(&capture),
                    Arc::new(NoAgentActions),
                )
                .await
                .unwrap_err();
            let expected = if case == MalformedPolicy {
                "CORRELATION"
            } else {
                "STORAGE"
            };
            assert_eq!(error.code, expected, "{case:?}");
            let counts: (i64, i64) = sqlx::query_as(
                "SELECT (SELECT count(*) FROM engine_flow030_previous_owners),
                        (SELECT count(*) FROM engine_flow030_interruptions)",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            let transferred = matches!(
                case,
                ClockUnavailable | HumanReadUnavailable | ReplayUnavailable
            );
            assert_eq!(counts, (i64::from(transferred), 0), "{case:?}");
            assert_eq!(*calls.lock().unwrap(), prefix, "{case:?}");
            if case == ReplayUnavailable {
                sqlx::query("ALTER TABLE engine_flow030_handoff_clock RENAME COLUMN unavailable_started TO started_ms")
                    .execute(&pool).await.unwrap();
            }
            if case == RouteUnavailable {
                sqlx::query("ALTER TABLE engine_flow030_preparations RENAME COLUMN unavailable_result TO result_json")
                    .execute(&pool).await.unwrap();
            }
            if case == ReceiptUnavailable {
                sqlx::query("ALTER TABLE engine_flow030_calls RENAME COLUMN unavailable_attempt TO attempt_json")
                    .execute(&pool).await.unwrap();
            }
            if case == ClockUnavailable {
                sqlx::query("DROP TRIGGER reject_clock")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            if case == HumanReadUnavailable {
                sqlx::query("ALTER TABLE engine_flow030_human_submissions RENAME COLUMN unavailable_accepted TO accepted")
                    .execute(&pool).await.unwrap();
            }
            engine = crate::Engine::new();
        }
        let approved = if case == DuplicateApproval {
            vec![capture.clone(), capture.clone()]
        } else {
            vec![capture.clone()]
        };
        let recovered = engine
            .recover_call_routes(&pool, &config, &tasks, &approved, Arc::new(NoAgentActions))
            .await
            .unwrap();
        if case == StoppedBeforeCrash {
            assert!(recovered.is_empty());
            let state = engine
                .request_stop(
                    &pool,
                    &tasks,
                    &EngineStopRequest {
                        system_start_id: "system".into(),
                        request_id: STOP.into(),
                        activation_id: None,
                    },
                )
                .await
                .unwrap();
            assert!(matches!(state, PublicStopState::Confirmed { .. }));
            assert_eq!(*calls.lock().unwrap(), prefix, "{case:?}");
            pool.close().await;
            let replay = crate::persistence::replay_verify030::verify_path030_with_work(
                &path, "system", "flow",
            )
            .await;
            assert!(replay.ok, "{:?}", replay.divergence);
            continue;
        }
        if !matches!(
            case,
            Resume
                | SameGeneration
                | ThreeRestarts
                | RouteUnavailable
                | ReplayUnavailable
                | Stop
                | RestartAgain
                | PolicyUnavailable
                | MalformedPolicy
                | UnusedComposition
                | ReceiptUnavailable
                | ClockUnavailable
                | HumanReadUnavailable
        ) {
            assert!(recovered.is_empty(), "{case:?}");
            let interrupted: i64 =
                sqlx::query_scalar("SELECT count(*) FROM engine_flow030_interruptions")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(interrupted, 1);
            assert_eq!(*calls.lock().unwrap(), prefix, "{case:?}");
            pool.close().await;
            continue;
        }
        assert_eq!(recovered, [capture.identity.clone()], "{case:?}");
        if let Some(gap) = gap {
            tokio::time::timeout(Duration::from_secs(10), gap.reached())
                .await
                .unwrap();
            assert_eq!(*calls.lock().unwrap(), prefix, "{case:?}");
            if case == Stop {
                engine
                    .request_stop(
                        &pool,
                        &tasks,
                        &EngineStopRequest {
                            system_start_id: "system".into(),
                            request_id: "stop-after-transfer".into(),
                            activation_id: None,
                        },
                    )
                    .await
                    .unwrap();
                gap.release();
            } else {
                engine
                    .flow030()
                    .supervisors
                    .crash_operator_fixture("system")
                    .await;
                engine = crate::Engine::new();
                assert_eq!(
                    engine
                        .recover_call_routes(
                            &pool,
                            &config,
                            &tasks,
                            &[capture],
                            Arc::new(NoAgentActions)
                        )
                        .await
                        .unwrap(),
                    recovered,
                );
            }
        }
        tokio::time::timeout(
            Duration::from_secs(15),
            engine.flow030().supervisors.wait("system"),
        )
        .await
        .unwrap()
        .unwrap();
        let verdict: String =
            sqlx::query_scalar("SELECT state_json ->> '$.verdict' FROM engine_flow030_runs")
                .fetch_one(&pool)
                .await
                .unwrap();
        if case == Stop {
            assert_eq!(verdict, "cancelled");
            assert_eq!(*calls.lock().unwrap(), prefix, "{case:?}");
        } else {
            let expected: &[&str] = if completed == 1 {
                &["build", "ship"]
            } else {
                &chain
            };
            assert_eq!(*calls.lock().unwrap(), expected);
            assert_eq!(verdict, "succeeded");
            let starts: Vec<(String, String)> = sqlx::query_as(
                "SELECT attempt_json ->> '$.ownerEpoch', attempt_json ->> '$.generation'
                 FROM engine_flow030_calls ORDER BY rowid",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(starts.len(), expected.len());
            assert_eq!(starts[0], ("owner".into(), "generation".into()));
            for (i, pair) in starts.windows(2).enumerate() {
                let transfer = case == ThreeRestarts || i + 1 == completed;
                assert_eq!(pair[0].0 != pair[1].0, transfer);
                assert_eq!(pair[0].1 != pair[1].1, transfer);
            }
        }
        pool.close().await;
        let replay =
            crate::persistence::replay_verify030::verify_path030_with_work(&path, "system", "flow")
                .await;
        assert!(replay.ok, "{:?}", replay.divergence);
    }
    server.abort();
}
