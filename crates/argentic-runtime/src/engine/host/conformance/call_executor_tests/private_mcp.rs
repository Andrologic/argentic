use super::*;
use crate::{
    engine::projection::{RuntimeProjectionQuery030, RuntimeProjectionScope030},
    host::{
        McpHttpSecret, McpPrivateBearer, McpPrivateDecision, McpPrivateHost, McpPrivateLease,
        McpPrivateRequest, PolicyFuture,
    },
};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, post},
    Json, Router,
};
use rustls::pki_types::PrivatePkcs8KeyDer;
use std::{
    net::SocketAddr,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
};
use tokio_rustls::{server::TlsStream, TlsAcceptor};

const TOKEN: &str = "private-test-token-A3he9Tx";
const SESSION: &str = "private-test-session-e03b";
const WAIT: Duration = Duration::from_secs(15);
type Reply = oneshot::Sender<McpPrivateDecision>;

struct NativeHost {
    cards: mpsc::UnboundedSender<(McpPrivateRequest, Reply)>,
    allowed: Arc<tokio::sync::Mutex<bool>>,
}
impl McpPrivateHost for NativeHost {
    fn request<'a>(
        &'a self,
        request: &'a McpPrivateRequest,
    ) -> PolicyFuture<'a, McpPrivateDecision> {
        Box::pin(async move {
            let (send, receive) = oneshot::channel();
            if self.cards.send((request.clone(), send)).is_err() {
                return Ok(McpPrivateDecision::Unavailable);
            }
            Ok(receive.await.unwrap_or(McpPrivateDecision::Declined))
        })
    }

    fn lock_current<'a>(
        &'a self,
        _: &'a McpPrivateRequest,
    ) -> PolicyFuture<'a, Option<McpPrivateLease>> {
        Box::pin(async {
            let guard = self.allowed.clone().lock_owned().await;
            Ok((*guard).then(|| McpPrivateLease::new(guard)))
        })
    }
}

struct Https(TcpListener, TlsAcceptor);
impl axum::serve::Listener for Https {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (socket, addr) = self.0.accept().await.unwrap();
            if let Ok(stream) = self.1.accept(socket).await {
                return (stream, addr);
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

#[derive(Clone, Default)]
struct PeerState {
    requests: Arc<std::sync::Mutex<Vec<String>>>,
    lose_result: Arc<AtomicBool>,
    invalid_result: bool,
    tool_blocked: Option<Arc<tokio::sync::Notify>>,
    revoke_after_initialize: Option<Arc<tokio::sync::Mutex<bool>>>,
}

async fn rpc(State(state): State<PeerState>, headers: HeaderMap, content: Bytes) -> Response {
    assert_eq!(headers["authorization"], format!("Bearer {TOKEN}"));
    let message: Value = serde_json::from_slice(&content).unwrap();
    let method = message["method"].as_str().unwrap();
    state.requests.lock().unwrap().push(method.to_owned());
    let result = match method {
        "initialize" => {
            if let Some(policy) = &state.revoke_after_initialize {
                // Starting at the next HTTP boundary this mutex has a queued revoker.
                let policy = policy.clone();
                tokio::spawn(async move {
                    *policy.lock().await = false;
                });
                tokio::task::yield_now().await;
            }
            json!({"protocolVersion":"2025-11-25","capabilities":{}})
        }
        "notifications/initialized" => return StatusCode::NO_CONTENT.into_response(),
        "tools/call" if state.lose_result.load(Ordering::SeqCst) => {
            return StatusCode::ACCEPTED.into_response();
        }
        "tools/call" if state.invalid_result => json!({"structuredContent":null}),
        "tools/call" => {
            assert_eq!(message["params"]["name"], "mutate");
            if let Some(blocked) = &state.tool_blocked {
                blocked.notify_one();
                std::future::pending::<()>().await;
            }
            json!({"isError":false,"content":[{"type":"text","text":TOKEN}],"structuredContent":{"secret":TOKEN}})
        }
        _ => panic!("Unexpected private MCP method {method}"),
    };
    (
        [("mcp-session-id", SESSION)],
        Json(json!({"jsonrpc":"2.0","id":message["id"],"result":result})),
    )
        .into_response()
}

async fn start_peer(
    state: PeerState,
) -> (
    SocketAddr,
    reqwest::Certificate,
    tokio::task::JoinHandle<()>,
) {
    let signer = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::default();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "Argentic MCP test CA");
    ca_params
        .key_usages
        .push(rcgen::KeyUsagePurpose::KeyCertSign);
    let ca = rcgen::Issuer::new(ca_params.clone(), &signer);
    let ca_cert = ca_params.self_signed(&signer).unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["127.0.0.1".into()])
        .unwrap()
        .signed_by(&key, &ca)
        .unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![cert.der().clone()],
        PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
    .unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    let app = Router::new()
        .route(
            "/mcp",
            post(rpc).merge(delete(
                |State(state): State<PeerState>, headers: HeaderMap| async move {
                    assert_eq!(headers["authorization"], format!("Bearer {TOKEN}"));
                    state.requests.lock().unwrap().push("DELETE".into());
                    StatusCode::INTERNAL_SERVER_ERROR
                },
            )),
        )
        .with_state(state);
    let task = tokio::spawn(async move {
        axum::serve(Https(socket, TlsAcceptor::from(Arc::new(config))), app)
            .await
            .unwrap();
    });
    (
        addr,
        reqwest::Certificate::from_der(ca_cert.der()).unwrap(),
        task,
    )
}

fn scope(f: &Fixture) -> RuntimeProjectionScope030 {
    RuntimeProjectionScope030 {
        system_start_id: f.owner.system_start_id.clone(),
        source: serde_json::from_value(f.plan.source.clone()).unwrap(),
        snapshot_id: f.identity.snapshot_id.clone(),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Scenario {
    Supplied,
    Vault,
    Declined,
    Expired,
    RevokedBeforeSend,
    RevokedAfterInitialize,
    DestinationDenied,
    Stopped,
    Restarted,
    RestartAfterReservation,
    RestartAfterReceipt,
    LostResult,
    InvalidResult,
    StopAfterDispatch,
    DeadlineAfterResult,
}

async fn check_scenario(scenario: Scenario) {
    let allowed = Arc::new(tokio::sync::Mutex::new(true));
    let state = PeerState {
        revoke_after_initialize: (scenario == Scenario::RevokedAfterInitialize)
            .then(|| allowed.clone()),
        invalid_result: scenario == Scenario::InvalidResult,
        tool_blocked: (scenario == Scenario::StopAfterDispatch).then(Default::default),
        ..Default::default()
    };
    state
        .lose_result
        .store(scenario == Scenario::LostResult, Ordering::SeqCst);
    let (addr, test_root, peer) = start_peer(state.clone()).await;
    let project = tempfile::tempdir().unwrap();
    let url = format!("https://{addr}/mcp");
    let doc = json!({
        "projectFormat":"agsdl-project-2","contract":"agsdl-0.5.0","id":"private-flow","agents":{},
        "mcpServers":{"private":{"url":url}}, "secrets":{"file":"requirements.json"},
        "flow":{"entry":"first","steps":{
            "first":{"type":"call","mcp":{"server":"private","tool":"mutate","requestSecret":true},
                "answerTimeoutMs": if scenario == Scenario::Expired { 200 } else { 10_000 }}
        }}
    });
    let mut doc = doc;
    if scenario == Scenario::RestartAfterReceipt {
        doc["flow"]["steps"]["first"]["next"] = json!("second");
        doc["flow"]["steps"]["second"] = json!({
            "type":"call","mcp":{"server":"private","tool":"follow_up","requestSecret":true}
        });
    }
    if scenario == Scenario::DeadlineAfterResult {
        doc["flow"]["steps"]["first"]["timeoutMs"] = json!(10_000);
    }
    std::fs::write(project.path().join("agsdl.json"), doc.to_string()).unwrap();
    std::fs::write(
        project.path().join("requirements.json"),
        r#"{"private":["TOKEN"]}"#,
    )
    .unwrap();
    let f = Fixture::new_with_project(r#"{"entry":{},"timeline":[]}"#, false, Some(project.path()))
        .await;
    let deadline = if scenario == Scenario::DeadlineAfterResult {
        let runtime = f.host.flow030();
        let clock = runtime.human_runtime().virtual_clock().await.unwrap();
        Some((
            clock,
            runtime.install_operator_test_hook("call.before_transport_end_record"),
        ))
    } else {
        None
    };
    let (cards, mut prompts) = mpsc::unbounded_channel();
    let broker = Arc::new(NativeHost {
        cards,
        allowed: allowed.clone(),
    });
    let qualified =
        crate::engine::qualification::qualify_product030(&doc, None, None, f.config.harnesses())
            .unwrap();
    let mut expected_steps = vec!["/flow/steps/first"];
    if scenario == Scenario::RestartAfterReceipt {
        expected_steps.push("/flow/steps/second");
    }
    assert_eq!(
        qualified.mcp_servers["private"].private_call_steps,
        expected_steps
    );
    let allow_destination = Arc::new(AtomicBool::new(true));
    let expected = url.clone();
    let permits = allow_destination.clone();
    let mut config = f
        .config
        .clone()
        .with_mcp_private(broker)
        .with_mcp_http(Arc::new(move |_, server, url, addresses, names| {
            assert_eq!(server, "private");
            assert_eq!(url.as_str(), expected);
            assert_eq!(addresses, [addr]);
            assert_eq!(names, ["TOKEN"]);
            permits.load(Ordering::SeqCst).then(|| {
                std::collections::BTreeMap::from([("TOKEN".into(), McpHttpSecret::Bearer)])
            })
        }));
    config.mcp_test_root = Some(test_root);
    if scenario == Scenario::Vault {
        config = config.with_mcp_secrets(Arc::new(|_, _, _| {
            Some(std::collections::BTreeMap::from([(
                "TOKEN".into(),
                TOKEN.into(),
            )]))
        }));
    }
    let reserved = (scenario == Scenario::RestartAfterReservation)
        .then(|| f.host.flow030().install_operator_test_hook("call.reserved"));
    let received = (scenario == Scenario::RestartAfterReceipt)
        .then(|| f.host.flow030().install_operator_test_hook("call.received"));
    let tasks = start_calls(
        &f,
        config.clone(),
        Arc::new(crate::engine::calls::executor::NativeCallTransport030 {
            config: config.clone(),
            humans: None,
        }),
    );
    if let Some(reserved) = reserved {
        tokio::time::timeout(WAIT, reserved.reached())
            .await
            .unwrap();
        let recovery = crate::Engine::new_wal();
        let lease = recovery.start_lease().await.unwrap();
        let rows = flow::recovery::candidate_rowids(&f.pool).await.unwrap();
        assert_eq!(rows.len(), 1);
        let capture = flow::recovery::candidate(&f.pool, rows[0])
            .await
            .unwrap()
            .unwrap();
        assert!(flow::recovery::adopt(
            &recovery,
            &lease,
            &f.pool,
            &capture,
            flow::recovery::Profile::Standalone(None),
            async |_, _, _, _| Ok(Some(())),
        )
        .await
        .unwrap()
        .is_none());
        crate::api::interrupt_previous_runs(&f.pool).await.unwrap();
        reserved.release();
        let _ = tokio::time::timeout(
            WAIT,
            f.host.flow030().supervisors.wait(&f.owner.system_start_id),
        )
        .await
        .unwrap();
        assert!(prompts.try_recv().is_err());
        assert!(state.requests.lock().unwrap().is_empty());
        peer.abort();
        return;
    }
    let mut card_id = None;
    if scenario != Scenario::Vault {
        let response = tokio::time::timeout(WAIT, prompts.recv()).await.unwrap();
        let Some((request, mut reply)) = response else {
            let completion = f
                .host
                .flow030()
                .supervisors
                .wait(&f.owner.system_start_id)
                .await;
            let states = sqlx::query_as::<_, (String, Option<String>)>(
                "SELECT status, received_json FROM engine_flow030_calls",
            )
            .fetch_all(&f.pool)
            .await;
            panic!("{scenario:?} ended before the card: {completion:?}, calls: {states:?}");
        };
        assert_eq!(request.system_start_id, f.owner.system_start_id);
        assert_eq!(request.flow_invocation_id, f.identity.flow_invocation_id);
        assert_eq!(request.owner_epoch, f.owner.owner_epoch);
        assert_eq!(request.source, scope(&f).source);
        assert_eq!(request.step, ["first"]);
        assert_eq!(request.tool, "mutate");
        assert_eq!(request.url, url);
        assert_eq!(request.addresses, [addr]);
        assert!(state.requests.lock().unwrap().is_empty());
        if scenario == Scenario::Supplied {
            // Prepared, launched and private prompt opened. Intent and result
            // are still absent while the host waits for this decision.
            let recorded: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM engine_run_changes
                 WHERE system_id=? AND activation_id=? AND kind='call' AND request_id IS NULL",
            )
            .bind(&request.system_start_id)
            .bind(&request.activation_id)
            .fetch_one(&f.pool)
            .await
            .unwrap();
            assert_eq!(recorded, 3);
        }
        card_id = Some(request.call_id);
        match scenario {
            Scenario::Stopped => {
                crate::engine::flow::stop::request(
                    f.host.flow030(),
                    &f.pool,
                    &tasks,
                    &EngineStopRequest {
                        system_start_id: f.owner.system_start_id.clone(),
                        request_id: "stop-private".into(),
                        activation_id: None,
                    },
                )
                .await
                .unwrap();
                tokio::time::timeout(WAIT, reply.closed()).await.unwrap();
            }
            Scenario::Restarted => {
                crate::api::interrupt_previous_runs(&f.pool).await.unwrap();
                assert!(reply
                    .send(McpPrivateDecision::Supplied(
                        McpPrivateBearer::from_token(TOKEN).unwrap()
                    ))
                    .is_ok());
            }
            Scenario::Expired => {
                tokio::time::timeout(WAIT, reply.closed()).await.unwrap();
            }
            Scenario::Declined => assert!(reply.send(McpPrivateDecision::Declined).is_ok()),
            _ => {
                if scenario == Scenario::RevokedBeforeSend {
                    *allowed.lock().await = false;
                } else if scenario == Scenario::DestinationDenied {
                    allow_destination.store(false, Ordering::SeqCst);
                }
                assert!(reply
                    .send(McpPrivateDecision::Supplied(
                        McpPrivateBearer::from_token(TOKEN).unwrap()
                    ))
                    .is_ok());
            }
        }
    }
    if let Some(received) = received {
        tokio::time::timeout(WAIT, received.reached())
            .await
            .unwrap();
        f.host
            .flow030()
            .supervisors
            .crash_operator_fixture(&f.identity.system_start_id)
            .await;
        f.pool.close().await;
        let pool = crate::sqlite::open_file(&f._temp.path().join("run.db"))
            .await
            .unwrap();
        let recovery = crate::Engine::new();
        let rows = flow::recovery::candidate_rowids(&pool).await.unwrap();
        assert_eq!(rows.len(), 1);
        let capture = flow::recovery::candidate(&pool, rows[0])
            .await
            .unwrap()
            .unwrap();
        let tasks = crate::api::StreamTasks::default();
        let resumed = recovery
            .recover_call_routes(&pool, &config, &tasks, &[capture], Arc::new(NoAgentActions))
            .await
            .unwrap();
        assert_eq!(resumed, std::slice::from_ref(&f.identity));
        let (next, answer) = tokio::time::timeout(WAIT, prompts.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.step, ["second"]);
        assert_eq!(next.tool, "follow_up");
        assert!(answer.send(McpPrivateDecision::Declined).is_ok());
        tokio::time::timeout(
            WAIT,
            recovery
                .flow030()
                .supervisors
                .wait(&f.identity.system_start_id),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            *state.requests.lock().unwrap(),
            [
                "initialize",
                "notifications/initialized",
                "tools/call",
                "DELETE"
            ]
        );
        pool.close().await;
        peer.abort();
        return;
    }
    if let Some(blocked) = &state.tool_blocked {
        tokio::time::timeout(WAIT, blocked.notified())
            .await
            .unwrap();
        let recovery = crate::Engine::new_wal();
        let lease = recovery.start_lease().await.unwrap();
        for row in flow::recovery::candidate_rowids(&f.pool).await.unwrap() {
            let capture = flow::recovery::candidate(&f.pool, row)
                .await
                .unwrap()
                .unwrap();
            assert!(flow::recovery::adopt(
                &recovery,
                &lease,
                &f.pool,
                &capture,
                flow::recovery::Profile::Standalone(None),
                async |_, _, _, _| Ok(Some(())),
            )
            .await
            .unwrap()
            .is_none());
        }
        // The peer is still waiting before sending its HTTP response headers.
        tokio::time::timeout(
            Duration::from_secs(3),
            crate::engine::flow::stop::request(
                f.host.flow030(),
                &f.pool,
                &tasks,
                &EngineStopRequest {
                    system_start_id: f.owner.system_start_id.clone(),
                    request_id: "stop-dispatched-private".into(),
                    activation_id: None,
                },
            ),
        )
        .await
        .expect("Stop waited for remote HTTP response headers")
        .unwrap();
    }
    if let Some((clock, boundary)) = deadline {
        tokio::time::timeout(WAIT, boundary.reached())
            .await
            .unwrap();
        let broker = f
            .host
            .flow030()
            .humans
            .broker(&f.host, &f.pool, &f.identity)
            .await
            .unwrap();
        {
            let _operation = broker.operation.lock().await;
            clock.advance_to(10_001).unwrap();
            broker.tick(&f.host).await.unwrap();
            let tick = broker
                .pump(&f.host, &CancellationToken::new())
                .await
                .unwrap()
                .unwrap();
            let receipt: Value = serde_json::from_str(&tick.receipt_json).unwrap();
            assert_eq!(receipt["expiredWorkIds"].as_array().unwrap().len(), 1);
        }
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM engine_flow030_clock_controls WHERE reason='TIMEOUT'",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert_eq!(
            count, 0,
            "A confirmed MCP result was still subject to the deadline"
        );
        boundary.release();
    }
    if matches!(
        scenario,
        Scenario::LostResult | Scenario::InvalidResult | Scenario::StopAfterDispatch
    ) {
        let error = tokio::time::timeout(
            WAIT,
            f.host.flow030().supervisors.wait(&f.owner.system_start_id),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.code, "MCP_TERMINATION_UNCERTAIN");
        crate::api::interrupt_previous_runs(&f.pool).await.unwrap();
        let projection = f
            .host
            .runtime_projection(
                &f.pool,
                RuntimeProjectionQuery030 {
                    system_start_id: f.owner.system_start_id.clone(),
                    source: scope(&f).source,
                    snapshot_id: Some(f.identity.snapshot_id.clone()),
                },
                None,
            )
            .await
            .unwrap();
        assert!(projection.termination_uncertain);
    } else if scenario == Scenario::Restarted {
        let _ = tokio::time::timeout(
            WAIT,
            f.host.flow030().supervisors.wait(&f.owner.system_start_id),
        )
        .await
        .unwrap();
    } else {
        let runtime = f.host.flow030();
        tokio::time::timeout(WAIT, runtime.supervisors.wait(&f.owner.system_start_id))
            .await
            .unwrap()
            .unwrap();
        let view = flow::inspect_run(runtime, &f.host, &f.pool, &f.owner)
            .await
            .unwrap()
            .flow;
        assert!(view
            .state
            .activations
            .iter()
            .all(|activation| !activation.physical));
        if matches!(
            scenario,
            Scenario::Supplied | Scenario::Vault | Scenario::DeadlineAfterResult
        ) {
            assert_eq!(view.state.verdict.as_deref(), Some("succeeded"));
            let output = serde_json::to_value(&view.state.activations[0].result).unwrap();
            let output: Value =
                serde_json::from_str(output["outputJson"].as_str().unwrap()).unwrap();
            assert_eq!(output, json!({"outcome":"passed","data":{}}));
        } else if scenario == Scenario::Expired {
            assert!(
                matches!(&view.state.activations[0].result, Some(WorkResultRecord030::Failed { error }) if error.code == "TIMEOUT")
            );
        }
    }
    let call_id = match card_id {
        Some(id) => id,
        None => sqlx::query_scalar("SELECT call_id FROM engine_flow030_private_mcp")
            .fetch_one(&f.pool)
            .await
            .unwrap(),
    };
    let status = f
        .host
        .private_mcp_status(&f.pool, &scope(&f), &call_id)
        .await
        .unwrap()
        .unwrap();
    let mut wrong_scope = scope(&f);
    wrong_scope.source.source_sha256.push_str("different");
    assert!(f
        .host
        .private_mcp_status(&f.pool, &wrong_scope, &call_id)
        .await
        .unwrap()
        .is_none());
    let requests = state.requests.lock().unwrap().clone();
    match scenario {
        Scenario::Supplied | Scenario::Vault | Scenario::DeadlineAfterResult => {
            assert_eq!(
                requests,
                [
                    "initialize",
                    "notifications/initialized",
                    "tools/call",
                    "DELETE"
                ]
            );
            assert_eq!(status.outcome.as_deref(), Some("passed"));
            assert!(status.may_have_dispatched);
        }
        Scenario::LostResult | Scenario::InvalidResult | Scenario::StopAfterDispatch => {
            assert_eq!(
                requests,
                ["initialize", "notifications/initialized", "tools/call"]
            );
            assert!(status.may_have_dispatched);
            assert_eq!(status.outcome, None);
        }
        Scenario::RevokedAfterInitialize => {
            assert_eq!(requests, ["initialize"]);
            assert!(!status.may_have_dispatched);
        }
        _ => {
            assert!(requests.is_empty(), "{scenario:?}: {requests:?}");
            assert!(!status.may_have_dispatched);
            assert_eq!(status.outcome, None);
        }
    }
    if matches!(scenario, Scenario::Stopped | Scenario::Restarted) {
        assert_eq!(status.prompt_state, "interrupted");
    }
    for name in ["run.db", "run.db-wal"] {
        if let Ok(bytes) = std::fs::read(f._temp.path().join(name)) {
            for private in [TOKEN, SESSION] {
                assert!(!bytes
                    .windows(private.len())
                    .any(|window| window == private.as_bytes()));
            }
        }
    }
    if scenario == Scenario::DeadlineAfterResult {
        f.pool.close().await;
        let replay = crate::persistence::replay_verify030::verify_path030(
            &f._temp.path().join("run.db"),
            &f.identity.system_start_id,
            &f.identity.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{replay:?}");
    }
    peer.abort();
}

#[tokio::test]
async fn private_mcp_resumes_with_status_even_if_session_close_fails() {
    check_scenario(Scenario::Supplied).await;
    check_scenario(Scenario::Vault).await;
}

#[tokio::test]
async fn private_mcp_does_not_send_without_current_consent() {
    for scenario in [
        Scenario::Declined,
        Scenario::Expired,
        Scenario::RevokedBeforeSend,
        Scenario::RevokedAfterInitialize,
        Scenario::DestinationDenied,
        Scenario::Stopped,
        Scenario::Restarted,
    ] {
        check_scenario(scenario).await;
    }
}

#[tokio::test]
async fn private_mcp_restarts_after_receipt_without_repeating_the_tool() {
    check_scenario(Scenario::RestartAfterReceipt).await;
}

#[tokio::test]
async fn private_mcp_does_not_replay_a_lost_tool_result() {
    check_scenario(Scenario::LostResult).await;
}

#[tokio::test]
async fn private_mcp_stop_does_not_wait_for_tool_response_headers() {
    check_scenario(Scenario::StopAfterDispatch).await;
}

#[tokio::test]
async fn private_mcp_confirmed_status_survives_deadline_before_settlement() {
    check_scenario(Scenario::DeadlineAfterResult).await;
}

#[tokio::test]
async fn private_mcp_malformed_result_remains_indeterminate() {
    check_scenario(Scenario::InvalidResult).await;
}

#[tokio::test]
async fn private_mcp_restart_fences_a_call_reserved_before_outbox_claim() {
    check_scenario(Scenario::RestartAfterReservation).await;
}

#[test]
fn private_mcp_qualification_keeps_opt_in_at_the_call() {
    let source = json!({
        "contract":"agsdl-0.5.0","id":"private-qualification","agents":{},
        "mcpServers":{
            "secure":{"url":"https://example.invalid/mcp"},
            "local":{"url":"http://127.0.0.1:8080/mcp"}
        },
        "flow":{"entry":"first","steps":{
            "first":{"type":"call","mcp":{"server":"secure","tool":"mutate","requestSecret":true},"next":"second"},
            "second":{"type":"call","mcp":{"server":"local","tool":"read","requestSecret":false}}
        }}
    });
    let config = crate::test_context::context(std::path::PathBuf::new());
    let qualify = |source: &Value| {
        crate::engine::qualification::qualify_product030(source, None, None, config.harnesses())
            .unwrap()
    };
    let report = qualify(&source);
    assert!(report.blocking_diagnostic().is_none());
    assert_eq!(
        report.mcp_servers["secure"].private_call_steps,
        ["/flow/steps/first"]
    );
    assert!(report.mcp_servers["local"].private_call_steps.is_empty());

    for declaration in [
        json!({"url":"http://127.0.0.1:8080/mcp"}),
        json!({"url":"https://example.invalid/mcp?token=forbidden"}),
        json!({"command":["unused"]}),
    ] {
        let mut doc = source.clone();
        doc["mcpServers"]["secure"] = declaration;
        let report = qualify(&doc);
        let diagnostic = report.blocking_diagnostic().unwrap();
        assert_eq!(diagnostic.code, "MCP_PRIVATE_ENDPOINT");
        assert_eq!(diagnostic.pointer, "/flow/steps/first/mcp/requestSecret");
    }
}
