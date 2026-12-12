//! Native HTTP transport and a process exiting without cleanup at a commit boundary.
use super::*;
use crate::{api::StreamTasks, host::HostContext};
use axum::{http::StatusCode, response::IntoResponse, routing::post, Json, Router};

struct UnavailablePolicy;
impl crate::host::PolicySource for UnavailablePolicy {
    fn lock_ceiling(&self) -> crate::host::PolicyFuture<'_, crate::host::HostPolicyLease> {
        Box::pin(async {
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

async fn crash_before_route(root: &Path) -> ! {
    let addr = std::env::var(CRASH_PEER).unwrap();
    let project = root.join("project");
    std::fs::create_dir(&project).unwrap();
    let document = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"restart-route",
        "agents":{},"mcpServers":{"peer":{"url":format!("http://{addr}/mcp")}},
        "flow":{"entry":"build","steps":{
            "build":{"type":"call","mcp":{"server":"peer","tool":"build"},"next":"ship"},
            "ship":{"type":"call","mcp":{"server":"peer","tool":"ship"}}
        }}
    });
    std::fs::write(project.join("agsdl.json"), document.to_string()).unwrap();
    let f = Fixture::new_in(
        r#"{"entry":{},"timeline":[]}"#,
        false,
        Some(&project),
        tempfile::tempdir_in(root).unwrap(),
    )
    .await;
    let cut = std::env::var(CRASH_BOUNDARY).unwrap();
    let boundary = match cut.as_str() {
        "call.received" => "call.received",
        "call.terminal" | "stopped" => "call.terminal",
        _ => unreachable!(),
    };
    let hook = f.host.flow030().install_operator_test_hook(boundary);
    let config = authorize_peer(f.config.clone());
    let _tasks = start_calls(
        &f,
        config.clone(),
        Arc::new(NativeCallTransport030 {
            config,
            humans: None,
        }),
    );
    tokio::time::timeout(Duration::from_secs(15), hook.reached())
        .await
        .unwrap();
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
        Corrupt(&'static str),
    }
    use Case::*;
    let cases = [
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
            RawOnly => "call.received",
            StoppedBeforeCrash => "stopped",
            _ => "call.terminal",
        };
        calls.lock().unwrap().clear();
        let directory = tempfile::tempdir().unwrap();
        let path = run_crashed_host(
            directory.path(),
            concat!(
                module_path!(),
                "::entry_call_routes_once_across_process_restart"
            ),
            Some(addr),
            Some(boundary),
        )
        .await;
        assert_eq!(*calls.lock().unwrap(), ["build"]);
        let pool = crate::sqlite::open_file(&path).await.unwrap();
        let raw: String = sqlx::query_scalar("SELECT capture_json FROM engine_start030_requests")
            .fetch_one(&pool)
            .await
            .unwrap();
        let mut capture: StartCapture030 = serde_json::from_str(&raw).unwrap();
        if case == ForeignCapture {
            capture.identity.snapshot_id = "another-snapshot".into();
        }
        let (config, policy) =
            crate::test_context::context_with_policy(path.parent().unwrap().join("config"));
        if case != PolicyDenied {
            policy.workspace().await;
        }
        let config = authorize_peer(config);
        if let Corrupt(mutation) = case {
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
            PolicyUnavailable | ReceiptUnavailable | ClockUnavailable | HumanReadUnavailable
        ) {
            let unavailable = if case == PolicyUnavailable {
                HostContext::new(
                    path.parent().unwrap().join("config"),
                    Arc::new(UnavailablePolicy),
                )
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
            assert_eq!(error.code, "STORAGE", "{case:?}");
            let counts: (i64, i64) = sqlx::query_as(
                "SELECT (SELECT count(*) FROM engine_flow030_previous_owners),
                        (SELECT count(*) FROM engine_flow030_interruptions)",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            let transferred = matches!(case, ClockUnavailable | HumanReadUnavailable);
            assert_eq!(counts, (i64::from(transferred), 0), "{case:?}");
            assert_eq!(*calls.lock().unwrap(), ["build"]);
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
        let recovered = engine
            .recover_call_routes(
                &pool,
                &config,
                &tasks,
                std::slice::from_ref(&capture),
                Arc::new(NoAgentActions),
            )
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
            assert_eq!(*calls.lock().unwrap(), ["build"]);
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
                | Stop
                | RestartAgain
                | PolicyUnavailable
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
            assert_eq!(*calls.lock().unwrap(), ["build"]);
            pool.close().await;
            continue;
        }
        assert_eq!(recovered, [capture.identity.clone()], "{case:?}");
        if let Some(gap) = gap {
            tokio::time::timeout(Duration::from_secs(10), gap.reached())
                .await
                .unwrap();
            assert_eq!(*calls.lock().unwrap(), ["build"]);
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
            assert_eq!(*calls.lock().unwrap(), ["build"]);
        } else {
            assert_eq!(*calls.lock().unwrap(), ["build", "ship"]);
            assert_eq!(verdict, "succeeded");
            let starts: Vec<(String, String)> = sqlx::query_as(
                "SELECT attempt_json ->> '$.ownerEpoch', attempt_json ->> '$.generation'
                 FROM engine_flow030_calls ORDER BY rowid",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(starts.len(), 2);
            assert_eq!(starts[0], ("owner".into(), "generation".into()));
            assert_ne!(starts[0].0, starts[1].0);
            assert_ne!(starts[0].1, starts[1].1);
        }
        pool.close().await;
        let replay =
            crate::persistence::replay_verify030::verify_path030_with_work(&path, "system", "flow")
                .await;
        assert!(replay.ok, "{:?}", replay.divergence);
    }
    server.abort();
}
