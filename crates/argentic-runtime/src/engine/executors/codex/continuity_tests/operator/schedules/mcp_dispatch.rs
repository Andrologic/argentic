use super::*;
use crate::{
    agsdl_host_action_approval030::AgentActionHumans030,
    agsdl_host_calls::raw_mcp,
    host::{ActionPolicyLease, ActionPolicySource, PolicyFuture},
};
use std::{path::PathBuf, sync::Mutex as StdMutex};
use tokio::sync::RwLock;

struct CurrentPolicy(Arc<RwLock<bool>>);

impl ActionPolicySource for CurrentPolicy {
    fn lock_current<'a>(
        &'a self,
        _: &'a StartCapture030,
        payload: &'a Value,
    ) -> PolicyFuture<'a, ActionPolicyLease> {
        Box::pin(async move {
            assert_eq!(payload["nativeRequest"]["params"]["server"], "issues");
            assert_eq!(payload["nativeRequest"]["params"]["tool"], "check");
            let lease = self.0.clone().read_owned().await;
            Ok(ActionPolicyLease::new(*lease, lease))
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum Transport {
    Http,
    Stdio,
}

#[derive(Clone, Copy, Debug)]
enum Contender {
    Revocation,
    Stop(StopPath),
}

#[derive(Clone)]
struct Peer {
    sent: PathBuf,
    reply: PathBuf,
}

impl Peer {
    async fn http(self) -> (raw_mcp::ServerTransport, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = axum::Router::new()
            .route("/", axum::routing::post(http_reply))
            .with_state(self);
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let http = raw_mcp::HttpServer {
            test_root: None,
            url: format!("http://{addr}/").parse().unwrap(),
            addresses: vec![addr],
            headers: Default::default(),
            secret_values: vec![],
            tool_schema: None,
        };
        (raw_mcp::ServerTransport::Http(http), task)
    }

    fn stdio(&self) -> raw_mcp::ServerTransport {
        let workspace = self.sent.parent().unwrap();

        #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
        let grant = crate::agsdl_host_calls::tests::grant(workspace);
        #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
        let grant = crate::agsdl_host_calls::CommandGrant {
            workspace: workspace.to_owned(),
            environment: Default::default(),
            sandbox: crate::agsdl_host_confinement::SandboxPolicy::from_authorized_ceilings(
                "mcp-stdio-fixture".into(),
                &[Default::default()],
            )
            .unwrap(),
        };
        raw_mcp::ServerTransport::Stdio(raw_mcp::StdioServer {
            grant,
            program: "/bin/sh".into(),
            arguments: vec![
                "-c".into(),
                crate::test_context::mcp::STDIO_TOOL_SCRIPT.into(),
                "mcp-fixture".into(),
                self.sent.to_str().unwrap().into(),
                self.reply.to_str().unwrap().into(),
            ],
            secret_values: vec![],
        })
    }

    async fn start(
        &self,
        transport: Transport,
    ) -> (raw_mcp::Session, Option<tokio::task::JoinHandle<()>>) {
        let (wire, http) = match transport {
            Transport::Http => {
                let (wire, task) = self.clone().http().await;
                (wire, Some(task))
            }
            Transport::Stdio => (self.stdio(), None),
        };
        let session = raw_mcp::start_test_stdio(raw_mcp::CapturedServer {
            document_name: "issues".into(),
            capture_digest: "test".into(),
            protocol: raw_mcp::Protocol::Legacy,
            transport: wire,
        })
        .unwrap();
        (session, http)
    }

    async fn sent(&self) {
        operator_wait(async || self.sent.exists().then_some(())).await;
    }
}

async fn http_reply(
    axum::extract::State(peer): axum::extract::State<Peer>,
    axum::Json(message): axum::Json<Value>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let result = match message["method"].as_str().unwrap() {
        "initialize" => json!({"protocolVersion":"2025-06-18"}),
        "notifications/initialized" => return axum::http::StatusCode::ACCEPTED.into_response(),
        "tools/call" => {
            assert_eq!(message["params"]["name"], "check");
            std::fs::write(&peer.sent, b"sent").unwrap();
            tokio::time::timeout(WAIT, async move {
                while !peer.reply.exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            json!({"content":[]})
        }
        method => panic!("Unexpected request {method}"),
    };
    axum::Json(json!({"jsonrpc":"2.0","id":message["id"],"result":result})).into_response()
}

struct Agent {
    approvals: Option<Arc<AgentActionHumans030>>,
    budget: Option<std::time::Duration>,
    session: StdMutex<Option<raw_mcp::Session>>,
    arguments: Value,
    expected_reply: Option<ExpectedReply>,
}

#[derive(Clone, Copy)]
enum ExpectedReply {
    Success,
    Refused,
    BudgetExpired,
    StdioUnavailable,
}

impl AgentExecutor030 for Agent {
    fn prepare(
        &self,
        work: crate::agsdl_host_work_admission030::PreparedEffectiveAgentWork030,
    ) -> HostResult<crate::agsdl_host_work_admission030::AttestedWorkPolicy030> {
        AttestedWorkPolicy030::from_codex(work)
    }

    fn run(
        &self,
        work: AgentWork030,
        events: WorkEventSink030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, HostResult<()>> {
        let approvals = self.approvals.clone();
        let session = self.session.lock().unwrap().take().unwrap();
        let expected_reply = self.expected_reply;
        let budget = self.budget;
        let arguments = self.arguments.clone();
        Box::pin(async move {
            let (reply, retired, closed) = crate::agsdl_host_codex030::mcp::call_test_session(
                &work,
                approvals.map(|port| port as _),
                &cancel,
                session,
                budget,
                arguments,
            )
            .await?;
            closed?;
            if let Some(expected_reply) = expected_reply {
                match expected_reply {
                    ExpectedReply::Success => assert_eq!(reply, Some(json!({"content":[]}))),
                    ExpectedReply::Refused => assert!(reply.is_none(), "{reply:?}"),
                    ExpectedReply::StdioUnavailable => {
                        assert!(retired, "bridge must retire the stdio session and join its shutdown before close");
                        let reply = reply.expect("Codex receives a tool error");
                        assert_eq!(reply["isError"], true);
                        assert_eq!(reply["content"][0]["text"], "MCP server is unavailable");
                    }
                    ExpectedReply::BudgetExpired => {
                        let reply = reply.expect("Codex receives a tool error");
                        assert_eq!(reply["isError"], true);
                        assert_eq!(
                            reply["content"][0]["text"],
                            "Remote MCP tool budget expired"
                        );
                    }
                }
                events
                    .emit(
                        json!({"kind":"submit","callId":"mcp","argumentsJson":"{\"results\":{}}"}),
                        &cancel,
                    )
                    .await?;
            } else {
                cancel.cancelled().await;
            }
            Ok(())
        })
    }
}

async fn submit_yes(f: &Fixture) {
    let request = operator_wait(async || {
        sqlx::query_scalar::<_, String>(
            "SELECT request_id FROM engine_flow030_human_requests WHERE kind='ask'",
        )
        .fetch_optional(&f.pool)
        .await
        .unwrap()
    })
    .await;
    let source = operator_scope(f).await.source;
    f.host
        .submit_person(
            &f.pool,
            crate::api::HumanSubmission {
                answer_id: None,
                scope: crate::persistence::public030::HumanScope030 {
                    system_start_id: f.identity.system_start_id.clone(),
                    source,
                },
                request_id: request,
                expected_revision: "0".into(),
                answer: crate::api::HumanAnswer030::Decision {
                    decision: "yes".into(),
                    comment: String::new(),
                },
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn operator_schedule_mcp_http_ask_handoff() {
    handoff_schedules(Transport::Http, true).await;
}

#[tokio::test]
async fn operator_schedule_mcp_stdio_ask_handoff() {
    handoff_schedules(Transport::Stdio, true).await;
}

#[tokio::test]
async fn operator_schedule_mcp_http_allow_handoff() {
    handoff_schedules(Transport::Http, false).await;
}

#[tokio::test]
async fn operator_schedule_mcp_stdio_allow_handoff() {
    handoff_schedules(Transport::Stdio, false).await;
}

async fn handoff_schedules(transport: Transport, ask: bool) {
    let contenders: &[_] = if exhaustive() {
        &[
            Contender::Stop(StopPath::Public),
            Contender::Stop(StopPath::Internal),
            Contender::Revocation,
        ]
    } else {
        &[Contender::Stop(StopPath::Public), Contender::Revocation]
    };
    for &contender in contenders {
        if ask {
            for point in ["mcp.approval.resolved", "mcp.approval.policy"] {
                schedule(transport, contender, point, ask).await;
            }
        } else if matches!(contender, Contender::Revocation) {
            continue;
        }
        for point in [
            "mcp.dispatch.before",
            "mcp.dispatch.handed_off",
            "mcp.dispatch.wait",
        ] {
            schedule(transport, contender, point, ask).await;
        }
    }
}

#[tokio::test]
async fn stdio_ping_delivery_timeout_retires_the_upstream() {
    stdio_delivery_timeout_retires_the_upstream(true).await;
}

#[tokio::test]
async fn stdio_tool_dispatch_timeout_retires_the_upstream() {
    stdio_delivery_timeout_retires_the_upstream(false).await;
}

async fn stdio_delivery_timeout_retires_the_upstream(ping: bool) {
    let f = Fixture::with_document(document(
        json!({"work":{"type":"agent","agent":"worker"}}),
        "work",
    ))
    .await;
    let workspace = f._temp.path().join("workspace").canonicalize().unwrap();
    let peer = Peer {
        sent: workspace.join("mcp-sent"),
        reply: workspace.join("mcp-reply"),
    };
    let raw_mcp::ServerTransport::Stdio(mut stdio) = peer.stdio() else {
        unreachable!()
    };
    stdio.arguments = vec![
        "-c".into(),
        r#"
IFS= read -r initialize
printf '%s\n' '{"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2025-11-25"}}'
IFS= read -r initialized
if [ "$1" = ping ]; then
    IFS= read -r call
    printf '{"jsonrpc":"2.0","id":"%0256000d","method":"ping"}\n' 0
fi
exec /bin/sleep 60
"#
        .into(),
        "mcp-fixture".into(),
        if ping { "ping" } else { "dispatch" }.into(),
    ];
    let session = raw_mcp::start_test_stdio(raw_mcp::CapturedServer {
        document_name: "issues".into(),
        capture_digest: "test".into(),
        protocol: raw_mcp::Protocol::Legacy,
        transport: raw_mcp::ServerTransport::Stdio(stdio),
    })
    .unwrap();
    let tasks = StreamTasks::default();
    start(
        &f,
        &tasks,
        Arc::new(Agent {
            approvals: None,
            budget: None,
            session: StdMutex::new(Some(session)),
            arguments: if ping {
                json!({})
            } else {
                json!({"text":"x".repeat(256_000)})
            },
            expected_reply: Some(ExpectedReply::StdioUnavailable),
        }),
    )
    .await;
    tokio::time::timeout(
        WAIT,
        f.host
            .flow030()
            .supervisors
            .wait(&f.identity.system_start_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        inspect(&f).await.state.verdict.as_deref(),
        Some("succeeded")
    );
}

#[tokio::test]
async fn operator_schedule_mcp_http_budget_expires_before_handoff() {
    budget_before_handoff(Transport::Http).await;
}

#[tokio::test]
async fn operator_schedule_mcp_stdio_ignores_remote_budget() {
    budget_before_handoff(Transport::Stdio).await;
}

async fn budget_before_handoff(transport: Transport) {
    let f = Fixture::with_document(document(
        json!({"work":{"type":"agent","agent":"worker"}}),
        "work",
    ))
    .await;
    let workspace = f._temp.path().join("workspace").canonicalize().unwrap();
    let peer = Peer {
        sent: workspace.join("mcp-sent"),
        reply: workspace.join("mcp-reply"),
    };
    let (session, http) = peer.start(transport).await;
    let gap = arm(&f, "mcp.dispatch.before");
    let tasks = StreamTasks::default();
    let remote = matches!(transport, Transport::Http);
    start(
        &f,
        &tasks,
        Arc::new(Agent {
            approvals: None,
            budget: Some(std::time::Duration::from_millis(5)),
            session: StdMutex::new(Some(session)),
            arguments: json!({}),
            expected_reply: Some(if remote {
                ExpectedReply::BudgetExpired
            } else {
                ExpectedReply::Success
            }),
        }),
    )
    .await;
    reached(&gap, "mcp.dispatch.before").await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    gap.release();
    if !remote {
        peer.sent().await;
        std::fs::write(&peer.reply, b"reply").unwrap();
    }
    tokio::time::timeout(
        WAIT,
        f.host
            .flow030()
            .supervisors
            .wait(&f.identity.system_start_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(peer.sent.exists(), !remote);
    assert_eq!(
        inspect(&f).await.state.verdict.as_deref(),
        Some("succeeded")
    );
    if let Some(http) = http {
        http.abort();
        assert!(http.await.unwrap_err().is_cancelled());
    }
}

struct AcknowledgeAfterExpiry;

impl crate::agsdl_host_action_approval030::CommandApprovals030 for AcknowledgeAfterExpiry {
    fn answer<'a>(
        &'a self,
        _: &'a crate::agsdl_host_flow030::FlowWorkAttempt030,
        _: Value,
        cancel: &'a CancellationToken,
        respond: crate::agsdl_host_action_approval030::Respond030<'a>,
    ) -> BoxFuture<'a, HostResult<()>> {
        Box::pin(async move {
            respond(true).await?;
            tokio::time::timeout(WAIT, cancel.cancelled()).await.expect(
                "the tool budget must expire while the approval acknowledgement is pending",
            );
            Ok(())
        })
    }
}

#[tokio::test]
async fn operator_schedule_mcp_http_budget_interrupts_the_active_codex_turn() {
    budget_interrupts_turn(false).await;
    budget_interrupts_turn(true).await;
}

#[tokio::test]
async fn codex_mcp_checks_project_revocation_between_calls() {
    use crate::test_context::mcp::{Peer, REQUIREMENTS};

    let peer = Peer::start().await;
    let project = tempfile::tempdir().unwrap();
    let document = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"agent-mcp-revocation",
        "mcpServers":peer.servers(),
        "secrets":{"file":"requirements.json"},
        "agents":{"worker":{"harness":"codex","permissions":{"preset":"read-only","rules":[
            {"action":"mcp","match":"*/check","effect":"allow"}
        ]},"mcpServers":["first","second"]}},
        "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}
    });
    std::fs::write(project.path().join("agsdl.json"), document.to_string()).unwrap();
    std::fs::write(project.path().join("requirements.json"), REQUIREMENTS).unwrap();
    let mut f = Fixture::from_project(project.path()).await;
    f.config = peer.configure(f.config);
    f.policy.workspace().await;
    let trace = f._temp.path().join("mcp.jsonl");
    let mut scripted = envelope(json!({"results":{}}));
    scripted["_mcp"] = json!({
        "first":{"tools":["check"],"calls":{"check":"first"}},
        "second":{"tools":["check"],"calls":{"check":null}}
    });
    std::fs::write(
        trace.with_extension("jsonl.script"),
        json!([scripted]).to_string(),
    )
    .unwrap();

    let waiting = arm(&f, "mcp.dispatch.wait");
    let tasks = StreamTasks::default();
    start(&f, &tasks, Arc::new(executor(&f, &trace, None))).await;
    reached(&waiting, "mcp.dispatch.wait").await;
    operator_wait(async || (!peer.calls().is_empty()).then_some(())).await;
    let first = [("first".into(), "check".into())];
    assert_eq!(peer.calls(), first);
    tokio::time::timeout(WAIT, f.policy.set_project(serde_json::from_value(json!({
        "preset":"workspace","rules":[{"action":"mcp","match":"second/check","effect":"deny"}]
    })).unwrap())).await.expect("project policy update blocked by the first response");
    waiting.release();

    tokio::time::timeout(
        WAIT,
        f.host
            .flow030()
            .supervisors
            .wait(&f.identity.system_start_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        inspect(&f).await.state.verdict.as_deref(),
        Some("succeeded")
    );
    assert_eq!(peer.calls(), first);
}

#[tokio::test]
async fn codex_cancels_an_open_mcp_question_without_closing_the_post() {
    cancellation_scenario("matching").await;
}

#[tokio::test]
async fn codex_mcp_rejects_cancellation_with_bad_token() {
    cancellation_scenario("bad-token").await;
}

#[tokio::test]
async fn codex_mcp_ignores_cancellation_on_another_server() {
    cancellation_scenario("wrong-server").await;
}

#[tokio::test]
async fn codex_mcp_ignores_cancellation_with_wrong_id_type() {
    cancellation_scenario("wrong-type").await;
}

#[tokio::test]
async fn codex_mcp_cancellation_is_inert_without_question_opt_in() {
    cancellation_scenario("disabled").await;
}

async fn cancellation_scenario(scenario: &str) {
    use crate::test_context::mcp::Peer as HttpPeer;
    let enabled = scenario != "disabled";
    let peer = HttpPeer::start().await;
    peer.set_tools(
        "first",
        vec![json!({"name":"ask-day","inputSchema":{"type":"object"}})],
    );
    peer.set_tools(
        "second",
        vec![json!({"name":"check","inputSchema":{"type":"object"}})],
    );
    let project = tempfile::tempdir().unwrap();
    let document = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"agent-mcp-cancel",
        "mcpServers":peer.servers(),"secrets":{"file":"requirements.json"},
        "agents":{"worker":{"harness":"codex","permissions":{"preset":"read-only","rules":[
            {"action":"mcp","match":"first/ask-day","effect":"allow"},
            {"action":"mcp","match":"second/check","effect":"allow"}
        ]},"mcpServers":["first","second"]}},
        "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}
    });
    std::fs::write(project.path().join("agsdl.json"), document.to_string()).unwrap();
    std::fs::write(
        project.path().join("requirements.json"),
        crate::test_context::mcp::REQUIREMENTS,
    )
    .unwrap();
    let mut f = Fixture::from_project(project.path()).await;
    f.config = peer.configure(f.config).with_agent_mcp_questions(enabled);
    f.policy.workspace().await;
    let trace = f._temp.path().join("mcp.jsonl");
    let mut scripted = envelope(json!({"results":{}}));
    scripted["_mcp"] = json!({
        "first":{"tools":["ask-day"],"calls":{},"cancelQuestion":scenario},
        "second":{"tools":["check"],"calls":{}}
    });
    let matching = scenario == "matching";
    scripted["_waitForSteer"] = json!(matching);
    // Without opt-in the server's question is refused immediately. Hold the
    // call after dispatch so the notification still targets an active POST.
    let gap = (!enabled).then(|| arm(&f, "mcp.dispatch.wait"));
    std::fs::write(
        trace.with_extension("jsonl.script"),
        json!([scripted]).to_string(),
    )
    .unwrap();
    let tasks = StreamTasks::default();
    let agent = executor(&f, &trace, None).with_approvals(Arc::new(AcknowledgeAfterExpiry));
    start(&f, &tasks, Arc::new(agent)).await;
    let request_id = if let Some(gap) = &gap {
        reached(gap, "mcp.dispatch.wait").await;
        None
    } else {
        Some(operator_wait(async || {
            sqlx::query_scalar::<_, String>(
                "SELECT request_id FROM engine_flow030_human_requests WHERE kind='question' AND resolution_json IS NULL",
            ).fetch_optional(&f.pool).await.unwrap()
        }).await)
    };
    std::fs::write(trace.with_extension("jsonl.cancel"), "").unwrap();
    if !matching {
        operator_wait(async || {
            trace
                .with_extension("jsonl.notified")
                .exists()
                .then_some(())
        })
        .await;
        if let Some(gap) = gap {
            gap.release();
        } else {
            // Prove the original question still works end-to-end. Merely
            // reading its status could race asynchronous withdrawal.
            f.host
                .submit_person(
                    &f.pool,
                    crate::api::HumanSubmission {
                        answer_id: None,
                        scope: crate::persistence::public030::HumanScope030 {
                            system_start_id: f.identity.system_start_id.clone(),
                            source: operator_scope(&f).await.source,
                        },
                        request_id: request_id.clone().unwrap(),
                        expected_revision: "0".into(),
                        answer: crate::api::HumanAnswer030::Question {
                            answer_json: json!({"action":"decline"}).to_string(),
                        },
                    },
                )
                .await
                .unwrap();
        }
    }
    let outcome = tokio::time::timeout(
        WAIT,
        f.host
            .flow030()
            .supervisors
            .wait(&f.identity.system_start_id),
    )
    .await
    .unwrap();
    assert_eq!(peer.calls(), [("first".into(), "ask-day".into())]);
    let replies: Vec<_> = peer
        .messages
        .lock()
        .unwrap()
        .iter()
        .filter(|m| m["id"] == "question-day")
        .cloned()
        .collect();
    if matching {
        // A client crash closing the POST can also interrupt the turn.
        // Require evidence that Codex received the cancellation's HTTP 202.
        assert!(
            trace.with_extension("jsonl.notified").exists(),
            "Codex did not observe HTTP 202"
        );
        assert_eq!(outcome.unwrap_err().code, "MCP_TERMINATION_UNCERTAIN");
        let (withdrawn, retained): (bool, bool) = sqlx::query_as(
            "SELECT json_extract(q.resolution_json, '$.withdrawn'), EXISTS(
                SELECT 1 FROM engine_flow030_agent_mcp_http_intents i
                WHERE i.system_id=q.system_id AND i.invocation_id=q.invocation_id
                  AND i.activation_id=json_extract(q.work_ids_json, '$[0]')
                  AND i.attempt_id=json_extract(q.payload_json, '$.nativeCallId')
             ) FROM engine_flow030_human_requests q
             WHERE q.system_id=? AND q.invocation_id=? AND q.request_id=? AND q.kind='question'",
        )
        .bind(&f.identity.system_start_id)
        .bind(&f.identity.flow_invocation_id)
        .bind(request_id.unwrap())
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert!(withdrawn);
        assert!(retained, "missing HTTP intent for the cancelled tool call");
        assert!(replies.is_empty());
    } else {
        outcome.unwrap();
        assert_eq!(
            inspect(&f).await.state.verdict.as_deref(),
            Some("succeeded")
        );
        assert_eq!(replies.len(), 1);
        if enabled {
            assert_eq!(replies[0]["result"], json!({"action":"decline"}));
        } else {
            assert_eq!(replies[0]["error"]["code"], -32601);
            let questions: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM engine_flow030_human_requests WHERE kind='question'",
            )
            .fetch_one(&f.pool)
            .await
            .unwrap();
            assert_eq!(questions, 0);
        }
    }
}

async fn budget_interrupts_turn(ask: bool) {
    use crate::test_context::mcp::Peer as HttpPeer;

    let peer = HttpPeer::start().await;
    let project = tempfile::tempdir().unwrap();
    let document = json!({
        "projectFormat":"agsdl-project-1","contract":"agsdl-0.4.0","id":"agent-mcp-budget",
        "mcpServers":{"first":peer.servers()["first"]},
        "secrets":{"file":"requirements.json"},
        "agents":{"worker":{"harness":"codex","permissions":{"preset":"read-only","reviewer":"person","rules":[
            {"action":"mcp","match":"first/blocked","effect":if ask { "ask" } else { "allow" }}
        ]},"mcpServers":["first"]}},
        "flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}
    });
    std::fs::write(project.path().join("agsdl.json"), document.to_string()).unwrap();
    std::fs::write(
        project.path().join("requirements.json"),
        r#"{"first":["FIRST_TOKEN"]}"#,
    )
    .unwrap();
    let mut f = Fixture::from_project(project.path()).await;
    f.config = peer
        .configure(f.config.clone())
        .with_remote_mcp_tool_budget_ms(std::num::NonZeroU64::new(500).unwrap());
    f.policy.workspace().await;
    let trace = f._temp.path().join("mcp.jsonl");
    let mut scripted = envelope(json!({"results":{}}));
    scripted["_mcp"] = json!({"first":{
        "tools":["blocked"],"calls":{"blocked":null},"budgetExpired":true
    }});
    scripted["_waitForSteer"] = json!(true);
    std::fs::write(
        trace.with_extension("jsonl.script"),
        json!([scripted]).to_string(),
    )
    .unwrap();

    let dispatched = arm(&f, "mcp.dispatch.wait");
    let interrupted = arm(&f, "codex.interrupt.sent");
    let tasks = StreamTasks::default();
    let agent = executor(&f, &trace, None);
    let agent = if ask {
        agent.with_approvals(Arc::new(AcknowledgeAfterExpiry))
    } else {
        agent
    };
    start(&f, &tasks, Arc::new(agent)).await;
    reached(&dispatched, "mcp.dispatch.wait").await;
    operator_wait(async || (!peer.calls().is_empty()).then_some(())).await;
    assert!(requests(&trace, "turn/interrupt").is_empty());
    dispatched.release();

    // The host bounds its wait for Codex to read stdin. Observe the actual
    // flushed request instead of depending on when the fake peer logs it.
    let joined = f
        .host
        .flow030()
        .supervisors
        .wait(&f.identity.system_start_id);
    tokio::pin!(joined);
    tokio::select! {
        _ = reached(&interrupted, "codex.interrupt.sent") => (),
        result = &mut joined => panic!("Supervisor ended before writing turn/interrupt (ask={ask}): {result:?}; requests: {:?}", requests(&trace, "turn/interrupt")),
    }
    let params = interrupted
        .take_payload()
        .expect("flushed interrupt params");
    assert_eq!(params["turnId"], "turn1");
    interrupted.release();
    let error = tokio::time::timeout(WAIT, joined)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "MCP_TERMINATION_UNCERTAIN");
    assert!(
        requests(&trace, "turn/interrupt").is_empty(),
        "fake Codex must leave the flushed interrupt unread"
    );
    assert_eq!(peer.calls(), [("first".into(), "blocked".into())]);
}

async fn schedule(transport: Transport, contender: Contender, point: &'static str, ask: bool) {
    let f = Arc::new(
        Fixture::with_document(document(
            json!({"work":{"type":"agent","agent":"worker"}}),
            "work",
        ))
        .await,
    );
    let workspace = f._temp.path().join("workspace").canonicalize().unwrap();
    let peer = Peer {
        sent: workspace.join("mcp-sent"),
        reply: workspace.join("mcp-reply"),
    };
    let (session, http) = peer.start(transport).await;
    let policy = Arc::new(RwLock::new(true));
    let approval = Arc::new(AgentActionHumans030 {
        host: f.host.as_ref().clone(),
        pool: f.pool.clone(),
        policy: Arc::new(CurrentPolicy(policy.clone())),
    });
    let tasks = StreamTasks::default();
    let gate_held = matches!(point, "mcp.dispatch.before" | "mcp.dispatch.handed_off");
    let policy_held = gate_held || point == "mcp.approval.policy";
    let sent_before = matches!(point, "mcp.dispatch.handed_off" | "mcp.dispatch.wait");
    let will_send = sent_before
        || match contender {
            Contender::Revocation => policy_held,
            Contender::Stop(_) => gate_held,
        };
    let gap = arm(&f, point);
    let ack = (ask && point == "mcp.dispatch.wait").then(|| arm(&f, "mcp.approval.acknowledged"));
    start(
        &f,
        &tasks,
        Arc::new(Agent {
            approvals: ask.then_some(approval),
            budget: matches!(transport, Transport::Stdio).then_some(std::time::Duration::ZERO),
            session: StdMutex::new(Some(session)),
            arguments: json!({}),
            expected_reply: matches!(contender, Contender::Revocation).then_some(if will_send {
                ExpectedReply::Success
            } else {
                ExpectedReply::Refused
            }),
        }),
    )
    .await;
    if ask {
        submit_yes(&f).await;
    }
    reached(&gap, point).await;
    if let Some(ack) = ack {
        reached(&ack, "mcp.approval.acknowledged").await;
        ack.release();
    }
    assert_eq!(
        f.host.flow030().mcp_dispatch_holds_gate(),
        gate_held,
        "{transport:?} {contender:?} {point}, ask={ask}"
    );
    if sent_before {
        peer.sent().await;
    } else {
        assert!(!peer.sent.exists(), "{transport:?} {point}");
    }

    let change = match contender {
        Contender::Revocation => {
            assert_eq!(
                policy.try_write().is_err(),
                policy_held,
                "{transport:?} {point}"
            );
            tokio::spawn(async move { *policy.write().await = false })
        }
        Contender::Stop(path) => {
            let admission = arm(&f, "stop.admission");
            let change = tokio::spawn({
                let (f, tasks) = (f.clone(), tasks.clone());
                async move { stop(&f, &tasks, path).await }
            });
            reached(&admission, "stop.admission").await;
            admission.release();
            change
        }
    };
    let blocked = match contender {
        Contender::Revocation => policy_held,
        Contender::Stop(_) => gate_held,
    };
    // The winning transition must commit before the schedule resumes.
    let mut change = Some(change);
    if !blocked {
        tokio::time::timeout(WAIT, change.take().unwrap())
            .await
            .unwrap()
            .unwrap();
    }
    if point == "mcp.dispatch.before" {
        let sent = arm(&f, "mcp.dispatch.handed_off");
        gap.release();
        reached(&sent, "mcp.dispatch.handed_off").await;
        peer.sent().await;
        assert!(
            f.host.flow030().mcp_dispatch_holds_gate(),
            "{transport:?} {contender:?} at handoff, ask={ask}"
        );
        sent.release();
    } else {
        gap.release();
    }
    if let Some(change) = change {
        tokio::time::timeout(WAIT, change).await.unwrap().unwrap();
    }

    match contender {
        Contender::Revocation => {
            std::fs::write(&peer.reply, b"reply").unwrap();
            tokio::time::timeout(
                WAIT,
                f.host
                    .flow030()
                    .supervisors
                    .wait(&f.identity.system_start_id),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                inspect(&f).await.state.verdict.as_deref(),
                Some("succeeded")
            );
            journal(&f).await;
        }
        Contender::Stop(_) if will_send && matches!(transport, Transport::Http) => {
            let error = tokio::time::timeout(
                WAIT,
                f.host
                    .flow030()
                    .supervisors
                    .wait(&f.identity.system_start_id),
            )
            .await
            .unwrap()
            .unwrap_err();
            assert_eq!(error.code, "MCP_TERMINATION_UNCERTAIN", "{point}");
            let stopping: bool = sqlx::query_scalar(
                "SELECT json_extract(state_json, '$.stopping') FROM engine_flow030_runs",
            )
            .fetch_one(&f.pool)
            .await
            .unwrap();
            assert!(stopping);
            journal(&f).await;
        }
        Contender::Stop(_) => stopped(&f).await,
    }
    assert_eq!(
        peer.sent.exists(),
        will_send,
        "{transport:?} {contender:?} {point}"
    );
    if let Some(http) = http {
        http.abort();
        assert!(http.await.unwrap_err().is_cancelled());
    }
}
