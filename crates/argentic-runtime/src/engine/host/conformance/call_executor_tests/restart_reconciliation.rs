use super::*;
use crate::{
    api::{RuntimeProjectionQuery030, StopResolution},
    engine::calls::executor::{CallTransport030, NativeCallTransport030},
    persistence::{dto::EngineStopRequest, public::PublicStopState},
};
use std::{path::Path, time::Duration};

const CRASH_ROOT: &str = "ARGENTIC_CALL_STOP_CRASH_ROOT";
const STOP: &str = "stop-before-crash";

#[cfg(target_os = "linux")]
struct WitnessProcess(std::path::PathBuf);

#[cfg(target_os = "linux")]
impl CallTransport030 for WitnessProcess {
    fn start(
        &self,
        _: crate::engine::calls::native::CommandGrant,
        _: crate::engine::calls::PreparedCall030,
        _: StartCapture030,
        attempt: crate::engine::calls::CallAttempt030,
        _: crate::engine::calls::native::Control,
        recovery: crate::engine::calls::executor::CallRecovery,
    ) -> crate::engine::calls::native::Result<
        BoxFuture<'static, Result<crate::persistence::call_protocol030::CallEnd030>>,
    > {
        let mut command = tokio::process::Command::new("/bin/sh");
        command.stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .current_dir(&self.0).args([
            "-c",
            "touch entered; for i in $(seq 1 400); do test -e release && exit 0; sleep .05; done",
        ]);
        let process = crate::process::ContainedBackgroundProcess::spawn_with_reap_witness(
            command,
            &self.0,
            attempt.call_id(),
        )
        .map_err(|error| crate::engine::calls::native::CallError::transport(error.to_string()))?;
        Ok(Box::pin(async move {
            recovery
                .record_local(&attempt, process.recovery_identity())
                .await?;
            // Leave this process and its supervisor alive when the fixture host
            // exits. Only the OS supervisor can record the subsequent reap.
            let _retained = process;
            std::future::pending().await
        }))
    }
}

async fn wait_for_file(path: &Path) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("missing {}", path.display()));
}

async fn crash(root: &Path, remote: Option<std::net::SocketAddr>) -> ! {
    let f = match remote {
        Some(addr) => {
            let project = root.join("project");
            std::fs::create_dir(&project).unwrap();
            let doc = json!({
                "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"crash-remote",
                "agents":{},"mcpServers":{"peer":{"url":format!("http://{addr}/mcp")}},
                "flow":{"entry":"check","steps":{"check":{"type":"call","mcp":{"server":"peer","tool":"blocked"}}}}
            });
            std::fs::write(project.join("agsdl.json"), doc.to_string()).unwrap();
            Fixture::new_in(
                r#"{"entry":{},"timeline":[]}"#,
                false,
                Some(&project),
                tempfile::tempdir_in(root).unwrap(),
            )
            .await
        }
        None => {
            let mut doc = document(json!({"type":"call","command":"true"}));
            doc["contract"] = json!("agsdl-0.4.0");
            Fixture::new_in(
                &json!({"document":doc,"entry":{},"timeline":[]}).to_string(),
                false,
                None,
                tempfile::tempdir_in(root).unwrap(),
            )
            .await
        }
    };
    let config = f
        .config
        .clone()
        .with_mcp_http(Arc::new(|_, _, _, _, names| {
            assert!(names.is_empty());
            Some(Default::default())
        }));
    let transport: Arc<dyn CallTransport030> = match remote {
        Some(_) => Arc::new(NativeCallTransport030 {
            config: config.clone(),
            humans: None,
        }),
        #[cfg(target_os = "linux")]
        None => Arc::new(WitnessProcess(root.to_owned())),
        #[cfg(not(target_os = "linux"))]
        None => unreachable!("the Linux reap witness requires Linux"),
    };
    let _tasks = start_calls(&f, config, transport);
    wait_for_file(&root.join("entered")).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let executor: Option<String> =
                sqlx::query_scalar("SELECT executor_json FROM engine_flow030_call_recovery")
                    .fetch_optional(&f.pool)
                    .await
                    .unwrap();
            let expected = if remote.is_some() {
                "mcpHttp"
            } else {
                "localProcess"
            };
            if executor.as_deref().is_some_and(|json| {
                serde_json::from_str::<Value>(json).unwrap()["kind"] == expected
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // Commit the real Stop and exit before its caller can signal or join any
    // owned task. Exiting skips Drop and Tokio cancellation handlers.
    flow::request_system_stop030(
        f.host.flow030(),
        &f.pool,
        &EngineStopRequest {
            system_start_id: f.owner.system_start_id.clone(),
            request_id: STOP.into(),
            activation_id: None,
        },
    )
    .await
    .unwrap();
    std::fs::write(
        root.join("database"),
        f._temp.path().join("run.db").as_os_str().as_encoded_bytes(),
    )
    .unwrap();
    std::process::exit(0);
}

async fn run_crashed_host(
    root: &Path,
    test: &str,
    remote: Option<std::net::SocketAddr>,
) -> std::path::PathBuf {
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
    let test = test.split_once("::").unwrap().1;
    child
        .args(["--exact", test, "--nocapture"])
        .env(CRASH_ROOT, root)
        .kill_on_drop(true);
    if let Some(addr) = remote {
        child.env("ARGENTIC_CALL_STOP_CRASH_PEER", addr.to_string());
    }
    let output = tokio::time::timeout(Duration::from_secs(40), child.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::read_to_string(root.join("database"))
        .unwrap()
        .into()
}

async fn open_after_exit(
    path: &Path,
) -> (crate::Engine, sqlx::SqlitePool, RuntimeProjectionQuery030) {
    let pool = crate::sqlite::open_file(path).await.unwrap();
    let no_call_receipt: bool = sqlx::query_scalar(
        "SELECT status='launched' AND received_json IS NULL FROM engine_flow030_calls",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(no_call_receipt);
    let source: String = sqlx::query_scalar("SELECT source_json FROM engine_flow030_runs")
        .fetch_one(&pool)
        .await
        .unwrap();
    let query = RuntimeProjectionQuery030 {
        system_start_id: "system".into(),
        source: serde_json::from_str(&source).unwrap(),
        snapshot_id: None,
    };
    crate::api::interrupt_previous_runs(&pool).await.unwrap();
    let host = crate::Engine::new();
    host.recover_pending_stops(&pool).await.unwrap();
    (host, pool, query)
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn local_call_reconciles_after_the_orphan_reaper_confirms_end() {
    if let Some(root) = std::env::var_os(CRASH_ROOT) {
        crash(Path::new(&root), None).await;
    }
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let root = directory.path();
    let path = run_crashed_host(
        root,
        concat!(
            module_path!(),
            "::local_call_reconciles_after_the_orphan_reaper_confirms_end"
        ),
        None,
    )
    .await;
    let (host, pool, query) = open_after_exit(&path).await;
    let page = host
        .runtime_projection(&pool, query.clone(), None)
        .await
        .unwrap();
    assert!(page.stopping && page.termination_uncertain);
    std::fs::write(root.join("release"), "").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            host.recover_pending_stops(&pool).await.unwrap();
            let page = host
                .runtime_projection(&pool, query.clone(), None)
                .await
                .unwrap();
            if !page.stopping {
                assert_eq!(page.verdict.as_deref(), Some("cancelled"));
                assert!(!page.termination_uncertain);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    pool.close().await;
    let replay =
        crate::persistence::replay_verify030::verify_path030(&path, "system", "flow").await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

#[tokio::test]
async fn remote_call_crash_is_resolved_only_by_operator_attestation() {
    if let Some(root) = std::env::var_os(CRASH_ROOT) {
        let addr = std::env::var("ARGENTIC_CALL_STOP_CRASH_PEER")
            .unwrap()
            .parse()
            .unwrap();
        crash(Path::new(&root), Some(addr)).await;
    }
    use axum::{http::StatusCode, response::IntoResponse, routing::post, Router};
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let entered = root.join("entered");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let app = Router::new().route("/mcp", post(
            move |headers: axum::http::HeaderMap, axum::Json(message): axum::Json<Value>| {
                let entered = entered.clone();
                async move {
                    match message["method"].as_str().unwrap() {
                        "initialize" => (
                            [("mcp-session-id", "fixture-session")],
                            axum::Json(json!({"jsonrpc":"2.0","id":message["id"],
                                "result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}}}})),
                        ).into_response(),
                        "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                        "tools/call" => {
                            assert_eq!(headers["mcp-session-id"], "fixture-session");
                            std::fs::write(entered, message["id"].as_str().unwrap()).unwrap();
                            std::future::pending::<axum::response::Response>().await
                        }
                        method => panic!("unexpected MCP method {method}"),
                    }
                }
            },
        ));
        axum::serve(listener, app).await.unwrap();
    });
    let path = run_crashed_host(
        root,
        concat!(
            module_path!(),
            "::remote_call_crash_is_resolved_only_by_operator_attestation"
        ),
        Some(addr),
    )
    .await;
    let (host, pool, query) = open_after_exit(&path).await;
    let executor: String =
        sqlx::query_scalar("SELECT executor_json FROM engine_flow030_call_recovery")
            .fetch_one(&pool)
            .await
            .unwrap();
    let executor: Value = serde_json::from_str(&executor).unwrap();
    let native_call_id: String = sqlx::query_scalar("SELECT call_id FROM engine_flow030_calls")
        .fetch_one(&pool)
        .await
        .unwrap();
    let wire_request_id = std::fs::read_to_string(root.join("entered")).unwrap();
    assert_eq!(executor["identity"]["requestId"], wire_request_id);
    assert_eq!(wire_request_id, format!("{native_call_id}:2"));
    assert_eq!(executor["identity"]["sessionId"], "fixture-session");

    let page = host
        .runtime_projection(&pool, query.clone(), None)
        .await
        .unwrap();
    assert!(page.stopping && page.termination_uncertain);
    assert!(page.verdict.is_none());
    let resolution = StopResolution {
        system_start_id: "system".into(),
        stop_request_id: STOP.into(),
        operator: "fixture-operator".into(),
        attestation: "Server administrator checked the blocked request".into(),
    };
    let mut wrong = resolution.clone();
    wrong.stop_request_id = "another-request".into();
    assert!(host.resolve_stop(&pool, wrong).await.is_err());
    assert_eq!(
        host.resolve_stop(&pool, resolution.clone()).await.unwrap(),
        resolution
    );
    pool.close().await;

    let (host, pool, query) = open_after_exit(&path).await;
    assert_eq!(
        host.resolve_stop(&pool, resolution.clone()).await.unwrap(),
        resolution
    );
    let mut changed = resolution.clone();
    changed.attestation = "Changed evidence".into();
    assert_eq!(
        host.resolve_stop(&pool, changed).await.unwrap_err().code,
        "CONFLICT"
    );
    let page = host.runtime_projection(&pool, query, None).await.unwrap();
    assert!(!page.stopping && page.termination_uncertain);
    assert!(page.verdict.is_none());
    assert_eq!(page.stop_resolution.as_deref(), Some(&resolution));
    let stop = host
        .ensure_stop(&pool, &crate::tasks::StreamTasks::default(), "system")
        .await
        .unwrap();
    assert!(matches!(stop, PublicStopState::OperatorAttested { request_id } if request_id == STOP));
    let physical_ends: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM engine_flow030_events WHERE event_json LIKE '%PhysicalEnded%'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(physical_ends, 0);
    pool.close().await;
    server.abort();
}
