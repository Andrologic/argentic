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

/// Read-only layers that allow only the named peer tools.
fn exact_tools(tools: &[&str]) -> Value {
    let rules: Vec<_> = tools
        .iter()
        .map(|tool| json!({"action":"mcp","match":format!("peer/{tool}"),"effect":"allow"}))
        .collect();
    json!({"preset":"read-only","rules":rules})
}

async fn set_exact_policy(policy: &crate::test_context::Policy, tools: &[&str]) {
    let layer = || serde_json::from_value(exact_tools(tools)).unwrap();
    policy.set_ceiling(layer()).await;
    policy.set_project(layer()).await;
    policy.set_project_read_only(true);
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
    if matches!(cut.as_str(), "resume" | "resume-received" | "retirement") {
        let path =
            std::path::PathBuf::from(std::fs::read_to_string(root.join("database")).unwrap());
        let pool = crate::sqlite::open_file(&path).await.unwrap();
        let capture = capture_from(&pool).await;
        let (config, policy) =
            crate::test_context::context_with_policy(path.parent().unwrap().join("config"));
        policy.workspace().await;
        let engine = crate::Engine::new();
        let hook = engine
            .flow030()
            .install_operator_test_hook(match cut.as_str() {
                "resume-received" => "call.received",
                "retirement" => "clock.reserved",
                _ => "call.terminal",
            });
        let tasks = StreamTasks::default();
        let config = authorize_peer(config);
        if cut == "retirement" {
            tokio::select! {
                _ = hook.reached() => std::process::exit(0),
                result = engine.recover_call_routes(&pool, &config, &tasks, std::slice::from_ref(&capture), Arc::new(NoAgentActions)) =>
                    panic!("retirement not reserved: {result:?}"),
            }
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
    if matches!(cut.as_str(), "chain" | "received-chain" | "second" | "fork") {
        steps["build"]["next"] = json!("check");
        steps["check"] =
            json!({"type":"call","mcp":{"server":"peer","tool":"check"},"next":"pack"});
        steps["pack"] = json!({"type":"call","mcp":{"server":"peer","tool":"pack"},"next":"ship"});
        if cut == "received-chain" {
            // Only a normalized tool failure may reach pack. The next restart
            // must also accept that consumed route in the historical prefix.
            steps["check"]["mcp"]["tool"] = json!("reject");
            steps["check"]["next"] = json!({"passed":[],"failed":"pack"});
        }
        if cut == "fork" {
            steps["check"]["next"] = json!(["pack", "ship"]);
            steps["pack"].as_object_mut().unwrap().remove("next");
        }
    }
    if cut == "received-fork" {
        steps["build"]["next"] = json!(["check", "ship"]);
        steps["check"] = json!({"type":"call","mcp":{"server":"peer","tool":"check"}});
    }
    if cut == "timed" {
        steps["build"]["timeoutMs"] = json!(30000);
    }
    if cut == "unused" {
        document["compositions"] = json!({
            "unused":{"entry":"local","outputs":["done"],"steps":{
                "local":{"type":"call","command":"printf unused","next":{"output":"done"}}
            }}
        });
    }
    std::fs::write(project.join("agsdl.json"), document.to_string()).unwrap();
    let mut fixture = json!({"entry":{},"timeline":[]});
    if cut == "unused" {
        fixture["mcpOnly"] = json!(true);
    }
    if cut == "exact" {
        fixture["capturedPermissions"] = json!({
            "agsdlHostPermissions":exact_tools(&["build", "ship"]),"readOnly":true
        });
    }
    let f = Fixture::new_in(
        &fixture.to_string(),
        false,
        Some(&project),
        tempfile::tempdir_in(root).unwrap(),
    )
    .await;
    let boundary = match cut.as_str() {
        "call.received" | "received-chain" | "received-stop" | "received-fork" | "timed" => {
            "call.received"
        }
        AFTER_END_RECORD => AFTER_END_RECORD,
        "call.terminal" | "stopped" | "chain" | "second" | "fork" | "unused" | "exact" => {
            "call.terminal"
        }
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
    let config = if cut == "exact" {
        let (config, policy) = crate::test_context::context_with_policy(f.config.root().to_owned());
        set_exact_policy(&policy, &["build", "ship"]).await;
        config
    } else {
        f.config.clone()
    };
    let config = authorize_peer(config);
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
    if matches!(cut.as_str(), "stopped" | "received-stop") {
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

async fn peer() -> (
    Arc<Mutex<Vec<String>>>,
    std::net::SocketAddr,
    tokio::task::JoinHandle<()>,
) {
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
                        if message["params"]["name"] == "build" {
                            json!({"structuredContent":{"n":9007199254740993_u64},"content":[{"type":"text","text":"unused"}]})
                        } else if message["params"]["name"] == "reject" {
                            json!({"isError":true,"content":[{"type":"text","text":"check failed"}]})
                        } else {
                            json!({"content":[{"type":"text","text":"done"}]})
                        }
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
    (calls, addr, server)
}

#[tokio::test]
async fn entry_call_routes_once_across_process_restart() {
    if let Some(root) = std::env::var_os(CRASH_ROOT) {
        crash_before_route(Path::new(&root)).await;
    }
    let (calls, addr, server) = peer().await;
    #[derive(Debug, PartialEq)]
    enum Case {
        Resume,
        SameGeneration,
        ThreeRestarts,
        ReceivedChain,
        PendingRetirement,
        ReceivedStop,
        AuthoredExpiry,
        ReceivedFork,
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
        JoinOnly,
        PolicyDenied,
        ExactTools,
        ExactToolWithdrawn,
        ForeignCapture,
        Corrupt(&'static str),
    }
    use Case::*;
    let cases = [
        MalformedPolicy,
        UnusedComposition,
        SameGeneration,
        ThreeRestarts,
        ReceivedChain,
        PendingRetirement,
        ReceivedStop,
        AuthoredExpiry,
        ReceivedFork,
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
        JoinOnly,
        PolicyDenied,
        ExactTools,
        ExactToolWithdrawn,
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
            ReceivedChain => "received-chain",
            PendingRetirement => "call.received",
            ReceivedStop => "received-stop",
            AuthoredExpiry => "timed",
            ReceivedFork => "received-fork",
            ThreeRestarts | LostGeneration => "chain",
            SameGeneration | DamagedHistory(_) | DuplicateApproval | NoHttp | RouteUnavailable
            | ReplayUnavailable | Stop | PolicyDenied => "second",
            Fork => "fork",
            UnusedComposition => "unused",
            ExactTools | ExactToolWithdrawn => "exact",
            JoinOnly => AFTER_END_RECORD,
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
        let check = if case == ReceivedChain {
            "reject"
        } else {
            "check"
        };
        let chain = ["build", check, "pack", "ship"];
        let mut completed = if matches!(boundary, "second" | "fork") {
            2
        } else {
            1
        };
        if case == PendingRetirement {
            run_crashed_host(directory.path(), test, Some(addr), Some("retirement")).await;
        }
        if case == ReceivedChain {
            for _ in 0..2 {
                assert_eq!(*calls.lock().unwrap(), chain[..completed]);
                run_crashed_host(directory.path(), test, Some(addr), Some("resume-received")).await;
                completed += 1;
            }
        }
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
        match case {
            PolicyDenied => (),
            ExactTools => set_exact_policy(&policy, &["build", "ship"]).await,
            // The completed Call stays authorized, but its successor does not.
            ExactToolWithdrawn => set_exact_policy(&policy, &["build"]).await,
            _ => policy.workspace().await,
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
        if case == AuthoredExpiry {
            let start: String =
                sqlx::query_scalar("SELECT admitted_ms FROM engine_flow030_clock_works")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            engine
                .flow030()
                .humans
                .virtual_clock()
                .await
                .unwrap()
                .advance_to(start.parse::<u64>().unwrap() + 30_000)
                .unwrap();
        }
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
                // Presentation replay needs the accepted submission before
                // ownership can transfer, even on a route with no decisions.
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
            let transferred = matches!(case, ClockUnavailable | ReplayUnavailable);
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
        if matches!(case, StoppedBeforeCrash | ReceivedStop) {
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
                | ExactTools
                | SameGeneration
                | ThreeRestarts
                | ReceivedChain
                | PendingRetirement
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
            if matches!(case, ReceivedFork | AuthoredExpiry) {
                let raw: bool = sqlx::query_scalar(
                    "SELECT status='received' AND receipt_json IS NULL FROM engine_flow030_calls",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                assert!(raw);
            }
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
                let transfer = matches!(case, ThreeRestarts | ReceivedChain) || i + 1 == completed;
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

#[tokio::test]
async fn received_call_requires_an_intact_join_and_an_unexpired_clock() {
    if let Some(root) = std::env::var_os(CRASH_ROOT) {
        crash_before_route(Path::new(&root)).await;
    }
    let (calls, addr, server) = peer().await;
    let test = concat!(
        module_path!(),
        "::received_call_requires_an_intact_join_and_an_unexpired_clock"
    );
    let directory = tempfile::tempdir().unwrap();
    let path = run_crashed_host(directory.path(), test, Some(addr), Some("call.received")).await;
    let pool = crate::sqlite::open_file(&path).await.unwrap();
    let capture = capture_from(&pool).await;
    let root = path.parent().unwrap();
    let (config, policy) = crate::test_context::context_with_policy(root.join("config"));
    let config = authorize_peer(config);
    let tasks = StreamTasks::default();
    let (raw, started, budget): (String, String, String) = sqlx::query_as(
        "SELECT received_json, admitted_ms, timeout_json FROM engine_flow030_calls
         JOIN engine_flow030_call_recovery USING(call_id)
         JOIN engine_flow030_clock_works USING(system_id,invocation_id,activation_id)
         WHERE status='received' AND receipt_json IS NULL AND physical_end='transportJoined'
           AND length(executor_json ->> '$.receivedSha256')=64 AND retired=0",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let started: u64 = started.parse().unwrap();
    let budget: u64 = budget.parse().unwrap();
    assert_eq!(*calls.lock().unwrap(), ["build"]);

    // Take independent copies of the real crash, including the WAL. Each
    // rejection must leave the raw receipt unpublished and fence that copy.
    policy.workspace().await;
    let mutations = [
        "denied",
        "expired",
        "backwards",
        "UPDATE engine_flow030_call_recovery SET physical_end=NULL",
        "UPDATE engine_flow030_call_recovery SET physical_end='linuxReaper'",
        "UPDATE engine_flow030_call_recovery SET executor_json=json_remove(executor_json,'$.receivedSha256')",
        "UPDATE engine_flow030_call_recovery SET executor_json=json_set(executor_json,'$.identity.requestId',call_id || ':3')",
        "UPDATE engine_flow030_call_recovery SET executor_json=json_set(executor_json,'$.identity.server','other')",
        "UPDATE engine_flow030_calls SET received_json=json_set(received_json,'$.end.event.text','changed')",
        "UPDATE engine_flow030_calls SET received_json=json_set(received_json,'$.physical.receiptId','other')",
        "UPDATE engine_flow030_calls SET prepared_json=json_set(prepared_json,'$.tool','ship')",
        "UPDATE engine_flow030_owners SET generation='other'",
        "UPDATE engine_flow030_outbox SET settlement_json='{}'",
        "UPDATE engine_flow030_clock_works SET retired=1",
        "UPDATE engine_flow030_clock_works SET snapshot_json='{}'",
        "INSERT INTO engine_flow030_call_causes SELECT call_id,'{}' FROM engine_flow030_calls",
        "INSERT INTO engine_flow030_clock_controls SELECT system_id,invocation_id,activation_id,'timeout','TIMEOUT',admitted_ms,0 FROM engine_flow030_clock_works",
        "INSERT INTO engine_flow030_clock_events SELECT system_id,invocation_id,'pending','{}',NULL FROM engine_flow030_clock",
    ];
    for (i, mutation) in mutations.into_iter().enumerate() {
        let copy = root.join(format!("case-{i}.db"));
        sqlx::query("VACUUM INTO ?")
            .bind(copy.to_str().unwrap())
            .execute(&pool)
            .await
            .unwrap();
        let db = crate::sqlite::open_file(&copy).await.unwrap();
        let engine = crate::Engine::new();
        let context = match mutation {
            "denied" => {
                authorize_peer(crate::test_context::context_with_policy(root.join("config")).0)
            }
            "expired" | "backwards" => {
                let now = if mutation == "expired" {
                    started + budget
                } else {
                    started - 1
                };
                engine
                    .flow030()
                    .humans
                    .virtual_clock()
                    .await
                    .unwrap()
                    .advance_to(now)
                    .unwrap();
                config.clone()
            }
            sql => {
                if sql.starts_with("UPDATE engine_flow030_calls ") {
                    sqlx::query("DROP TRIGGER engine_flow030_call_progress")
                        .execute(&db)
                        .await
                        .unwrap();
                }
                assert_eq!(
                    sqlx::query(sqlx::AssertSqlSafe(sql))
                        .execute(&db)
                        .await
                        .unwrap()
                        .rows_affected(),
                    1
                );
                config.clone()
            }
        };
        let recovered = engine
            .recover_call_routes(
                &db,
                &context,
                &tasks,
                std::slice::from_ref(&capture),
                Arc::new(NoAgentActions),
            )
            .await
            .unwrap();
        assert!(recovered.is_empty(), "{mutation}");
        let fenced: bool = sqlx::query_scalar(
            "SELECT status='received' AND receipt_json IS NULL
             AND NOT EXISTS(SELECT 1 FROM engine_flow030_previous_owners)
             AND EXISTS(SELECT 1 FROM engine_flow030_interruptions)
             AND NOT EXISTS(SELECT 1 FROM engine_flow030_events WHERE event_id LIKE 'call:%')
             FROM engine_flow030_calls",
        )
        .fetch_one(&db)
        .await
        .unwrap();
        assert!(fenced, "{mutation}");
        assert_eq!(*calls.lock().unwrap(), ["build"], "{mutation}");
        db.close().await;
    }

    // Policy read errors and failures between result application and transfer
    // are retryable on the very same database.
    let mut faults = pool.acquire().await.unwrap();
    for fault in [
        "policy",
        "retirement",
        "transfer",
        "ignored-retirement",
        "ignored-history",
        "ignored-owner",
        "ignored-outbox",
        "ignored-terminal",
        "ignored-event",
        "ignored-effect",
        "ignored-state",
    ] {
        let context = match fault {
            "policy" => HostContext::new(
                root.join("config"),
                Arc::new(UnavailablePolicy { malformed: true }),
            ),
            _ => {
                let trigger = match fault {
                    "retirement" => "CREATE TRIGGER reject_write BEFORE INSERT ON engine_flow030_clock_events BEGIN SELECT RAISE(ABORT,'clock'); END",
                    "transfer" => "CREATE TRIGGER reject_write BEFORE INSERT ON engine_flow030_previous_owners BEGIN SELECT RAISE(ABORT,'transfer'); END",
                    "ignored-retirement" => "CREATE TRIGGER reject_write BEFORE INSERT ON engine_flow030_clock_events BEGIN SELECT RAISE(IGNORE); END",
                    "ignored-history" => "CREATE TRIGGER reject_write BEFORE INSERT ON engine_flow030_previous_owners BEGIN SELECT RAISE(IGNORE); END",
                    "ignored-owner" => "CREATE TRIGGER reject_write BEFORE UPDATE OF owner_epoch ON engine_flow030_owners BEGIN SELECT RAISE(IGNORE); END",
                    "ignored-outbox" => "CREATE TRIGGER reject_write BEFORE UPDATE OF owner_epoch ON engine_flow030_outbox BEGIN SELECT RAISE(IGNORE); END",
                    "ignored-terminal" => "CREATE TRIGGER reject_write BEFORE UPDATE OF receipt_json ON engine_flow030_calls BEGIN SELECT RAISE(IGNORE); END",
                    "ignored-event" => "CREATE TRIGGER reject_write BEFORE INSERT ON engine_flow030_events BEGIN SELECT RAISE(IGNORE); END",
                    "ignored-effect" => "CREATE TRIGGER reject_write BEFORE INSERT ON engine_flow030_outbox BEGIN SELECT RAISE(IGNORE); END",
                    "ignored-state" => "CREATE TRIGGER reject_write BEFORE UPDATE OF state_json ON engine_flow030_runs BEGIN SELECT RAISE(IGNORE); END",
                    _ => unreachable!(),
                };
                sqlx::query(trigger).execute(&mut *faults).await.unwrap();
                config.clone()
            }
        };
        let error = crate::Engine::new()
            .recover_call_routes(
                &pool,
                &context,
                &tasks,
                std::slice::from_ref(&capture),
                Arc::new(NoAgentActions),
            )
            .await
            .expect_err(fault);
        assert_eq!(
            error.code,
            if fault == "policy" {
                "CORRELATION"
            } else {
                "STORAGE"
            },
            "{fault}"
        );
        let unchanged: bool = sqlx::query_scalar(
            "SELECT status='received' AND received_json=? AND receipt_json IS NULL
             AND NOT EXISTS(SELECT 1 FROM engine_flow030_interruptions)
             AND NOT EXISTS(SELECT 1 FROM engine_flow030_previous_owners)
             AND NOT EXISTS(SELECT 1 FROM engine_flow030_clock_events WHERE output_json IS NULL)
             AND NOT EXISTS(SELECT 1 FROM engine_flow030_events WHERE event_id LIKE 'call:%')
             FROM engine_flow030_calls",
        )
        .bind(&raw)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(unchanged, "{fault}");
        assert_eq!(*calls.lock().unwrap(), ["build"]);
        if fault != "policy" {
            sqlx::query("DROP TRIGGER reject_write")
                .execute(&mut *faults)
                .await
                .unwrap();
        }
    }
    drop(faults);
    let engine = crate::Engine::new();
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
    assert_eq!(recovered, [capture.identity]);
    tokio::time::timeout(
        Duration::from_secs(15),
        engine.flow030().supervisors.wait("system"),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(*calls.lock().unwrap(), ["build", "ship"]);
    let published: bool = sqlx::query_scalar(
        "SELECT status='terminal' AND received_json=? AND receipt_json ->> '$.received' = received_json
         AND receipt_json ->> '$.result.outputJson' = '{\"outcome\":\"passed\",\"data\":{\"n\":9007199254740993}}'
         AND (SELECT count(*) FROM engine_flow030_events WHERE event_id='call:' || call_id || ':terminal')=1
         AND (SELECT count(*) FROM engine_flow030_preparations)=1 FROM engine_flow030_calls ORDER BY rowid LIMIT 1"
    ).bind(raw).fetch_one(&pool).await.unwrap();
    assert!(published);
    pool.close().await;
    let replay =
        crate::persistence::replay_verify030::verify_path030_with_work(&path, "system", "flow")
            .await;
    assert!(replay.ok, "{:?}", replay.divergence);
    server.abort();
}
