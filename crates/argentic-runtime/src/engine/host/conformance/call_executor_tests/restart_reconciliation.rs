use super::*;
use crate::{
    api::{RuntimeProjectionQuery030, StopResolution},
    engine::calls::executor::{CallTransport030, NativeCallTransport030},
    persistence::{dto::EngineStopRequest, public::PublicStopState},
};
use std::{path::Path, time::Duration};

const CRASH_ROOT: &str = "ARGENTIC_CALL_STOP_CRASH_ROOT";
const STOP: &str = "stop-before-crash";

const CRASH_PEER: &str = "ARGENTIC_CALL_STOP_CRASH_PEER";
const CRASH_BOUNDARY: &str = "ARGENTIC_CALL_STOP_CRASH_BOUNDARY";
const BEFORE_END_RECORD: &str = "call.before_transport_end_record";
const AFTER_END_RECORD: &str = "call.transport_joined";

#[cfg(target_os = "linux")]
fn private_data(root: &Path) -> std::path::PathBuf {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
    root.join(OsStr::from_bytes(b"private-data-\xff"))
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
            let script = r#"(
                setsid --wait /bin/sh -c '
                    exec 9>alive
                    flock -x 9 || exit 1
                    echo ready > entered
                    for i in $(seq 1 400); do test -e release && exit 0; sleep .05; done
                    exit 1
                ' &
                wait
            ) &
            wait"#;
            let mut doc = document(json!({"type":"call","command":script}));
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
    #[cfg(target_os = "linux")]
    let config = if remote.is_none() {
        use std::os::unix::fs::DirBuilderExt;
        let data = private_data(root);
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&data)
            .unwrap();
        config.with_private_data_root(data)
    } else {
        config
    };
    let boundary = std::env::var(CRASH_BOUNDARY).ok().map(|name| {
        let boundary = match name.as_str() {
            BEFORE_END_RECORD => BEFORE_END_RECORD,
            AFTER_END_RECORD => AFTER_END_RECORD,
            _ => panic!("unknown crash boundary {name}"),
        };
        f.host.flow030().install_operator_test_hook(boundary)
    });
    // Let the owned transport reach the chosen crash boundary without the
    // supervisor racing the fixture to cancel it after the Stop commits.
    let _stop_claim = f
        .host
        .flow030()
        .install_operator_test_hook("call.before_stop_claim");
    let transport: Arc<dyn CallTransport030> = Arc::new(NativeCallTransport030 {
        config: config.clone(),
        humans: None,
    });
    let _tasks = start_calls(&f, config, transport);
    let entered = if remote.is_some() {
        root.join("entered")
    } else {
        f._temp.path().join("workspace/entered")
    };
    wait_for_file(&entered).await;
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
    // Commit the real Stop, then exit without running Drop or Tokio
    // cancellation handlers.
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
    if let Some(boundary) = boundary {
        std::fs::write(root.join("stop-committed"), "").unwrap();
        if remote.is_none() {
            std::fs::write(f._temp.path().join("workspace/release"), "").unwrap();
        }
        tokio::time::timeout(Duration::from_secs(15), boundary.reached())
            .await
            .expect("transport did not reach the crash boundary");
    }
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
    boundary: Option<&str>,
) -> std::path::PathBuf {
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
    let test = test.split_once("::").unwrap().1;
    child
        .args(["--exact", test, "--nocapture"])
        .env(CRASH_ROOT, root)
        .kill_on_drop(true);
    if let Some(addr) = remote {
        child.env(CRASH_PEER, addr.to_string());
    }
    if let Some(boundary) = boundary {
        child.env(CRASH_BOUNDARY, boundary);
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
fn bwrap() -> Option<&'static str> {
    ["/usr/bin/bwrap", "/bin/bwrap", "/usr/local/bin/bwrap"]
        .into_iter()
        .find(|path| Path::new(path).is_file())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn local_call_reconciles_after_the_orphan_reaper_confirms_end() {
    if let Some(root) = std::env::var_os(CRASH_ROOT) {
        crash(Path::new(&root), None).await;
    }
    if bwrap().is_none() {
        assert_ne!(std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(), Ok("1"));
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let path = run_crashed_host(
        root,
        concat!(
            module_path!(),
            "::local_call_reconciles_after_the_orphan_reaper_confirms_end"
        ),
        None,
        None,
    )
    .await;
    let (host, pool, query) = open_after_exit(&path).await;
    let page = host
        .runtime_projection(&pool, query.clone(), None)
        .await
        .unwrap();
    assert!(page.stopping && page.termination_uncertain);
    let tasks = crate::tasks::StreamTasks::default();
    let (observed, recovered) = tokio::join!(
        host.ensure_stop(&pool, &tasks, "system"),
        host.recover_pending_stops(&pool),
    );
    recovered.unwrap();
    assert!(matches!(
        observed.unwrap(),
        PublicStopState::Uncertain { .. }
    ));
    use std::os::unix::fs::PermissionsExt;
    let reap = private_data(root).join("call-reap");
    assert_eq!(reap.metadata().unwrap().permissions().mode() & 0o777, 0o700);
    let witness = std::fs::read_dir(&reap)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(std::fs::read(&witness).unwrap(), Vec::<u8>::new());
    let workspace = path.parent().unwrap().join("workspace");
    // A namespace PID cannot be queried in the host's /proc.
    let alive = std::fs::File::open(workspace.join("alive")).unwrap();
    assert!(matches!(
        alive.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    std::fs::write(workspace.join("release"), "").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while std::fs::read(&witness).unwrap() != [1] {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    alive.try_lock().expect("orphan still holds its lock");
    let error = host.resolve_stop(&pool, resolution()).await.unwrap_err();
    assert_eq!(error.code, "STALE_REFERENCE");
    let page = host.runtime_projection(&pool, query, None).await.unwrap();
    assert_eq!(page.verdict.as_deref(), Some("cancelled"));
    assert!(!page.stopping && !page.termination_uncertain && page.stop_resolution.is_none());
    assert!(!witness.exists());
    pool.close().await;
    let replay =
        crate::persistence::replay_verify030::verify_path030(&path, "system", "flow").await;
    assert!(replay.ok, "{:?}", replay.divergence);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn local_call_recovers_after_reap_before_end_record_commit() {
    if let Some(root) = std::env::var_os(CRASH_ROOT) {
        crash(Path::new(&root), None).await;
    }
    if bwrap().is_none() {
        assert_ne!(std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(), Ok("1"));
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let path = run_crashed_host(
        root,
        concat!(
            module_path!(),
            "::local_call_recovers_after_reap_before_end_record_commit"
        ),
        None,
        Some(BEFORE_END_RECORD),
    )
    .await;

    let pool = crate::sqlite::open_file(&path).await.unwrap();
    let end: Option<String> =
        sqlx::query_scalar("SELECT physical_end FROM engine_flow030_call_recovery")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(end, None);
    pool.close().await;
    let reap = private_data(root).join("call-reap");
    let witness = std::fs::read_dir(&reap)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(std::fs::read(&witness).unwrap(), [1]);

    let (host, pool, query) = open_after_exit(&path).await;
    let page = host.runtime_projection(&pool, query, None).await.unwrap();
    assert_eq!(page.verdict.as_deref(), Some("cancelled"));
    let end: String = sqlx::query_scalar("SELECT physical_end FROM engine_flow030_call_recovery")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(end, "linuxReaper");
    assert!(!witness.exists());
}

async fn remote_crash(
    test: &str,
    joined: bool,
) -> (
    tempfile::TempDir,
    std::path::PathBuf,
    tokio::task::JoinHandle<()>,
) {
    if let Some(root) = std::env::var_os(CRASH_ROOT) {
        let addr = std::env::var(CRASH_PEER).unwrap().parse().unwrap();
        crash(Path::new(&root), Some(addr)).await;
    }
    use axum::{http::StatusCode, response::IntoResponse, routing::post, Router};
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let entered = root.join("entered");
    let committed = root.join("stop-committed");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let app = Router::new().route("/mcp", post(
            move |headers: axum::http::HeaderMap, axum::Json(message): axum::Json<Value>| {
                let entered = entered.clone();
                let committed = committed.clone();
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
                            if joined {
                                wait_for_file(&committed).await;
                                axum::Json(json!({"jsonrpc":"2.0","id":message["id"],
                                    "result":{"content":[]}})).into_response()
                            } else {
                                std::future::pending::<axum::response::Response>().await
                            }
                        }
                        method => panic!("unexpected MCP method {method}"),
                    }
                }
            },
        ));
        axum::serve(listener, app).await.unwrap();
    });
    let path = run_crashed_host(root, test, Some(addr), joined.then_some(AFTER_END_RECORD)).await;
    (directory, path, server)
}

fn resolution() -> StopResolution {
    StopResolution {
        system_start_id: "system".into(),
        stop_request_id: STOP.into(),
        operator: "fixture-operator".into(),
        attestation: "Server administrator checked the blocked request".into(),
    }
}

#[tokio::test]
async fn remote_call_crash_is_resolved_only_by_operator_attestation() {
    let (dir, path, server) = remote_crash(
        concat!(
            module_path!(),
            "::remote_call_crash_is_resolved_only_by_operator_attestation"
        ),
        false,
    )
    .await;
    let root = dir.path();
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
    let resolution = resolution();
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

#[tokio::test]
async fn remote_call_crash_recovers_after_transport_joined() {
    let (_dir, path, server) = remote_crash(
        concat!(
            module_path!(),
            "::remote_call_crash_recovers_after_transport_joined"
        ),
        true,
    )
    .await;
    let (host, pool, query) = open_after_exit(&path).await;
    let proof: (String, Option<String>) = sqlx::query_as(
        "SELECT physical_end, executor_json ->> '$.identity.sessionId'
         FROM engine_flow030_call_recovery",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(proof, ("transportJoined".into(), None));
    let page = host.runtime_projection(&pool, query, None).await.unwrap();
    assert_eq!(page.verdict.as_deref(), Some("cancelled"));
    assert!(!page.stopping && !page.termination_uncertain);
    pool.close().await;
    let replay =
        crate::persistence::replay_verify030::verify_path030(&path, "system", "flow").await;
    assert!(replay.ok, "{:?}", replay.divergence);

    let pool = crate::sqlite::open_file(&path).await.unwrap();
    sqlx::raw_sql(crate::sqlite::changes_rollback_sql())
        .execute(&pool)
        .await
        .unwrap();
    // Reproduce a standalone-016 journal opened directly by read-only replay.
    sqlx::raw_sql(
        "DROP TABLE engine_flow030_private_mcp;
         DELETE FROM argentic_schema_migrations WHERE id='017-private-mcp';
         UPDATE argentic_schema_revision SET revision='standalone-016';",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let replay =
        crate::persistence::replay_verify030::verify_path030(&path, "system", "flow").await;
    assert!(replay.ok, "{:?}", replay.divergence);
    server.abort();
}

#[tokio::test]
async fn corrupt_call_recovery_quarantines_even_if_the_proof_is_later_repaired() {
    let (_dir, path, server) = remote_crash(
        concat!(
            module_path!(),
            "::corrupt_call_recovery_quarantines_even_if_the_proof_is_later_repaired"
        ),
        false,
    )
    .await;
    let pool = crate::sqlite::open_file(&path).await.unwrap();
    let corrupt = if cfg!(target_os = "linux") {
        r#"{"kind":"localProcess","identity":{"privateReapWitness":true}}"#
    } else {
        "[]"
    };
    sqlx::query("UPDATE engine_flow030_call_recovery SET executor_json=?")
        .bind(corrupt)
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let (host, pool, query) = open_after_exit(&path).await;
    let quarantined: String = sqlx::query_scalar("SELECT system_id FROM engine_stop_quarantine")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(quarantined, "system");
    sqlx::query(
        "UPDATE engine_flow030_call_recovery SET executor_json=NULL,physical_end='transportJoined'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let tasks = crate::tasks::StreamTasks::default();
    let request = EngineStopRequest {
        system_start_id: "system".into(),
        request_id: STOP.into(),
        activation_id: None,
    };
    assert_eq!(
        host.request_stop(&pool, &tasks, &request)
            .await
            .unwrap_err()
            .code,
        "STOP_RECOVERY_QUARANTINED"
    );
    assert_eq!(
        host.ensure_stop(&pool, &tasks, "system")
            .await
            .unwrap_err()
            .code,
        "STOP_RECOVERY_QUARANTINED"
    );
    host.recover_pending_stops(&pool).await.unwrap();
    let page = host
        .runtime_projection(&pool, query.clone(), None)
        .await
        .unwrap();
    assert!(page.stopping && page.termination_uncertain && page.verdict.is_none());

    let resolution = resolution();
    assert_eq!(
        host.resolve_stop(&pool, resolution.clone()).await.unwrap(),
        resolution
    );
    let page = host.runtime_projection(&pool, query, None).await.unwrap();
    assert!(!page.stopping && page.termination_uncertain && page.verdict.is_none());
    assert_eq!(page.stop_resolution.as_deref(), Some(&resolution));
    server.abort();
}

#[path = "call_route_restart.rs"]
mod call_route_restart;
