//! Filtered per-work MCP sessions. The Codex adapter also uses a private loopback listener.
use crate::{agsdl_host_action_approval030::CommandApprovals030, harness::AgentWork030};
use crate::{
    agsdl_host_call_executor030::{agent_mcp_grant, mcp_server, remote_mcp, NoHuman},
    agsdl_host_calls::{raw_mcp, CallIdentity, Control, PhysicalEvidence},
    agsdl_host_flow030::FlowWorkAttempt030,
    host::{HostContext, HostPolicyLease, ProjectPolicyLease},
    permissions::{
        evaluate_effective, evaluate_requested, may_equip_mcp, normalize_requested, ActionRequest,
        Effect, ExecutionPurpose, PathContext,
    },
    persistence::{failure, Result},
};
use axum::{
    body::to_bytes,
    extract::{Path, Request, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, Mutex},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

pub(crate) const TOKEN_ENV: &str = "ARGENTIC_MCP_BRIDGE_TOKEN";
const MAX_CATALOGUE_TOOLS: usize = 256;
const MAX_CATALOGUE_BYTES: usize = 1_000_000;

#[derive(Clone, Copy)]
pub(crate) enum MissingApproval {
    OmitTool,
    FailDiscovery,
}

#[derive(Clone)]
pub(crate) struct SessionConfig {
    pub(crate) servers: Value,
    token: String,
}

impl SessionConfig {
    pub(crate) fn token(&self) -> &str {
        &self.token
    }
}

pub(crate) struct Equipment {
    state: Arc<Bridge>,
    server: Option<JoinHandle<std::io::Result<()>>>,
    config: Option<SessionConfig>,
}

struct Bridge {
    stop: CancellationToken,
    termination_uncertain: AtomicBool,
    auth: String,
    work: FlowWorkAttempt030,
    host: HostContext,
    project_id: String,
    paths: PathContext,
    remote_tool_budget: Option<Duration>,
    approvals: Option<Arc<dyn CommandApprovals030>>,
    admission: crate::agsdl_host_flow030::operator030::AgentOperator030,
    upstreams: BTreeMap<String, Upstream>,
}

struct Upstream {
    session: Mutex<UpstreamSession>,
    tools: BTreeMap<String, (Effect, Value)>,
    identity: CallIdentity,
}

enum Dispatch {
    HandedOff(raw_mcp::PendingToolCall, Option<Instant>),
    BudgetExpired(Value),
    StdioDeliveryTimedOut,
}

struct UpstreamSession {
    wire: Option<raw_mcp::Session>,
    cleanup: Option<JoinHandle<bool>>,
}

impl UpstreamSession {
    fn retire_wire(&mut self) {
        // Keep the shutdown join handle in the slot. If the agent drops this
        // call, Equipment::close still checks its evidence.
        let wire = self.wire.take().expect("active MCP session");
        self.cleanup = Some(tokio::spawn(shutdown_wire(wire)));
    }

    async fn shutdown(&mut self) -> bool {
        if let Some(task) = &mut self.cleanup {
            let uncertain = task.await.unwrap_or(true);
            self.cleanup = None;
            return uncertain;
        }
        match self.wire.take() {
            Some(wire) => shutdown_wire(wire).await,
            None => false,
        }
    }
}

async fn shutdown_wire(wire: raw_mcp::Session) -> bool {
    let remote_uncertain = wire.is_remote() && wire.tool_in_flight();
    let (evidence, error) = wire.shutdown(false).await;
    remote_uncertain
        || error.is_some()
        || matches!(
            evidence,
            PhysicalEvidence::Local {
                leader_reaped: false,
                ..
            } | PhysicalEvidence::Local {
                tree_termination_succeeded: false,
                ..
            } | PhysicalEvidence::Local {
                streams_joined: false,
                ..
            }
        )
}

impl Equipment {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn discover(
        context: &HostContext,
        work: &AgentWork030,
        document: &Value,
        agent: &Value,
        scope: &Value,
        read_only: bool,
        authored_budget: bool,
        approvals: Option<Arc<dyn CommandApprovals030>>,
        missing_approval: MissingApproval,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        let mut state = Bridge::new(
            context,
            work,
            (!authored_budget)
                .then(|| Duration::from_millis(context.remote_mcp_tool_budget_ms().get())),
            approvals,
            cancel,
            String::new(),
        );
        let result = async {
            let mut catalogue_tools = 0;
            let mut catalogue_bytes = 0;
            for name in agent["mcpServers"].as_array().into_iter().flatten() {
                let name = name.as_str().ok_or_else(|| {
                    mcp_error("MCP_CORRELATION", "Invalid captured MCP server name")
                })?;
                if !may_equip_mcp(&work.policy, name)
                    .map_err(|_| mcp_error("MCP_POLICY", "Invalid MCP permission ceiling"))?
                {
                    continue;
                }
                let server = &document["mcpServers"][name];
                let control = state.control();
                drop(state.admit(&control).await?);
                let session = if let Some(url) = server["url"].as_str() {
                    remote_mcp(context, &work.capture, name, url)
                        .map_err(transport_error)?
                        .start(&control)
                        .await
                        .map_err(transport_error)?
                } else {
                    raw_mcp::require_stdio().map_err(transport_error)?;
                    let grant = agent_mcp_grant(context, &work.capture, scope, name, read_only)?;
                    let server =
                        mcp_server(context, grant, &work.capture, name).map_err(transport_error)?;
                    #[cfg(test)]
                    state.admission.test_yield("mcp.discovery.prepared").await;
                    let _admission = state.admit(&control).await?;
                    #[cfg(test)]
                    state.admission.test_yield("mcp.discovery.spawn").await;
                    raw_mcp::start(server).map_err(transport_error)?
                };
                let upstream = Upstream::new(session, &work.attempt);
                let upstream = state.upstreams.entry(name.to_owned()).or_insert(upstream);
                let mut session = upstream.session.lock().await;
                let session = session.wire.as_mut().expect("owned discovery session");
                session
                    .initialize(Arc::new(NoHuman), &upstream.identity, &control)
                    .await
                    .map_err(transport_error)?;
                let listed = session
                    .list_tools(&NoHuman, &upstream.identity, &control)
                    .await
                    .map_err(transport_error)?;
                let mut seen = std::collections::BTreeSet::new();
                for tool in listed {
                    let invalid =
                        || mcp_error("MCP_TOOL_LIST", "MCP tool name or schema is invalid");
                    let tool_name = tool["name"].as_str().ok_or_else(invalid)?;
                    if !seen.insert(tool_name.to_owned()) || !tool["inputSchema"].is_object() {
                        return Err(invalid());
                    }
                    let request = ActionRequest::Mcp {
                        server: name.to_owned(),
                        tool: Some(tool_name.to_owned()),
                    };
                    let decision =
                        evaluate_effective(&work.policy, &request, ExecutionPurpose::Agent)
                            .map_err(|_| invalid())?;
                    match decision.effect {
                        Effect::Deny => continue,
                        Effect::Ask if state.approvals.is_none() => match missing_approval {
                            MissingApproval::OmitTool => continue,
                            MissingApproval::FailDiscovery => {
                                return Err(mcp_error(
                                    "MCP_APPROVAL_UNAVAILABLE",
                                    "Host MCP action approvals are unavailable",
                                ));
                            }
                        },
                        Effect::Allow | Effect::Ask => {}
                    }
                    catalogue_tools += 1;
                    catalogue_bytes += tool.to_string().len();
                    if catalogue_tools > MAX_CATALOGUE_TOOLS
                        || catalogue_bytes > MAX_CATALOGUE_BYTES
                    {
                        return Err(mcp_error(
                            "MCP_TOOL_LIST",
                            "The combined MCP tool catalogue exceeds the provider input bound",
                        ));
                    }
                    upstream
                        .tools
                        .insert(tool_name.to_owned(), (decision.effect, tool));
                }
            }
            Ok(())
        }
        .await;
        let equipment = Self {
            state: Arc::new(state),
            server: None,
            config: None,
        };
        if let Err(error) = result {
            equipment.close().await?;
            return Err(error);
        }
        Ok(equipment)
    }

    pub(crate) fn tools(&self) -> impl Iterator<Item = (&str, &str, &Value)> {
        self.state.upstreams.iter().flat_map(|(server, upstream)| {
            upstream
                .tools
                .iter()
                .map(move |(name, (_, tool))| (server.as_str(), name.as_str(), tool))
        })
    }

    pub(crate) async fn call(&self, server: &str, tool: &str, arguments: Value) -> Option<Value> {
        let upstream = self.state.upstreams.get(server)?;
        self.state
            .call(
                upstream,
                server,
                &json!({"name":tool,"arguments":arguments}),
            )
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start(
        context: &HostContext,
        work: &AgentWork030,
        document: &Value,
        agent: &Value,
        scope: &Value,
        read_only: bool,
        authored_budget: bool,
        approvals: Option<Arc<dyn CommandApprovals030>>,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        let token = uuid::Uuid::new_v4().to_string();
        let mut equipment = Self::discover(
            context,
            work,
            document,
            agent,
            scope,
            read_only,
            authored_budget,
            approvals,
            MissingApproval::FailDiscovery,
            cancel,
        )
        .await?;
        let state = Arc::get_mut(&mut equipment.state).expect("new MCP equipment");
        state.auth = format!("Bearer {token}");
        let result = async {
            if state
                .upstreams
                .values()
                .all(|upstream| upstream.tools.is_empty())
            {
                return Ok(None);
            }
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .map_err(|_| {
                    mcp_error("MCP_BRIDGE_UNAVAILABLE", "Cannot bind private MCP listener")
                })?;
            let addr = listener.local_addr().map_err(|_| {
                mcp_error(
                    "MCP_BRIDGE_UNAVAILABLE",
                    "Cannot read private MCP listener address",
                )
            })?;
            let servers: BTreeMap<_, _> = state
                .upstreams
                .iter()
                .filter(|(_, upstream)| !upstream.tools.is_empty())
                .map(|(name, upstream)| {
                    (
                        name,
                        json!({
                            "url": format!("http://{addr}/{name}"),
                            "bearer_token_env_var": TOKEN_ENV,
                            "enabled_tools": upstream.tools.keys().collect::<Vec<_>>(),
                            "default_tools_approval_mode": "approve",
                            "required": true,
                            "startup_timeout_sec": 10.0,
                            // Codex requires a finite duration. Argentic owns the
                            // work clock, human waits and remote tool budget.
                            "tool_timeout_sec": f64::from(u32::MAX),
                        }),
                    )
                })
                .collect();
            Ok(Some((
                listener,
                SessionConfig {
                    servers: json!(servers),
                    token,
                },
            )))
        }
        .await;
        match result {
            Ok(Some((listener, config))) => {
                let stop = equipment.state.stop.clone();
                let router = Router::new()
                    .route("/{server}", post(handle))
                    .with_state(equipment.state.clone());
                equipment.server = Some(tokio::spawn(async move {
                    axum::serve(listener, router)
                        .with_graceful_shutdown(stop.cancelled_owned())
                        .await
                }));
                equipment.config = Some(config);
                Ok(equipment)
            }
            Ok(None) => Ok(equipment),
            Err(error) => {
                equipment.close().await?;
                Err(error)
            }
        }
    }

    pub(crate) fn config(&self) -> Option<&SessionConfig> {
        self.config.as_ref()
    }

    pub(crate) fn turn_cancel(&self) -> &CancellationToken {
        &self.state.stop
    }

    pub(crate) async fn close(mut self) -> Result<()> {
        self.state.stop.cancel();
        let mut uncertain = false;
        for upstream in self.state.upstreams.values() {
            uncertain |= upstream.session.lock().await.shutdown().await;
        }
        if let Some(mut server) = self.server.take() {
            if tokio::time::timeout(Duration::from_secs(5), &mut server)
                .await
                .is_err()
            {
                server.abort();
                let _ = server.await;
            }
        }
        if uncertain || self.state.termination_uncertain.load(Ordering::Relaxed) {
            return Err(mcp_error(
                "MCP_TERMINATION_UNCERTAIN",
                "Agent MCP tool termination could not be confirmed",
            ));
        }
        Ok(())
    }
}

impl Drop for Equipment {
    fn drop(&mut self) {
        self.state.stop.cancel();
        if let Some(server) = self.server.as_ref() {
            server.abort();
        }
    }
}

impl Upstream {
    fn new(session: raw_mcp::Session, attempt: &FlowWorkAttempt030) -> Self {
        let identity = CallIdentity {
            system_id: attempt.identity().system_start_id.clone(),
            run_id: attempt.identity().flow_invocation_id.clone(),
            group_id: String::new(),
            work_id: attempt.work().activation_id.clone(),
            epoch: attempt.owner().owner_epoch.clone(),
            effect_id: attempt.start_effect_id().to_owned(),
            provider_attempt_id: None,
            native_call_id: uuid::Uuid::new_v4().to_string(),
        };
        Self {
            session: Mutex::new(UpstreamSession {
                wire: Some(session),
                cleanup: None,
            }),
            tools: BTreeMap::new(),
            identity,
        }
    }
}

impl Bridge {
    fn new(
        host: &HostContext,
        work: &AgentWork030,
        remote_tool_budget: Option<Duration>,
        approvals: Option<Arc<dyn CommandApprovals030>>,
        cancel: &CancellationToken,
        auth: String,
    ) -> Self {
        Self {
            stop: cancel.child_token(),
            termination_uncertain: AtomicBool::new(false),
            auth,
            work: work.attempt.clone(),
            host: host.clone(),
            project_id: work.capture.source.owner.project_id.clone(),
            paths: work
                .policy
                .policies()
                .next()
                .expect("captured agent policy")
                .context()
                .clone(),
            remote_tool_budget,
            approvals,
            admission: work.operator.clone(),
            upstreams: BTreeMap::new(),
        }
    }

    fn control(&self) -> Control {
        Control {
            stop: self.stop.clone(),
            machine_timeout: CancellationToken::new(),
        }
    }

    async fn admit(&self, control: &Control) -> Result<tokio::sync::OwnedMutexGuard<()>> {
        let admission =
            self.admission.admit_turn().await?.ok_or_else(|| {
                mcp_error("STOP_PENDING", "Agent work cannot admit an MCP request")
            })?;
        control.check().map_err(transport_error)?;
        Ok(admission)
    }

    async fn dispatch(
        &self,
        session: &mut UpstreamSession,
        tool: &str,
        args: &str,
        control: &Control,
    ) -> Result<Dispatch> {
        let wire = session.wire.as_mut().expect("active MCP session");
        let deadline = self
            .remote_tool_budget
            .filter(|_| wire.is_remote())
            .and_then(|budget| Instant::now().checked_add(budget));
        #[cfg(test)]
        self.admission.test_yield("mcp.dispatch.before").await;
        let pending = match wire.dispatch_tool(tool, args, control, deadline).await {
            Ok(pending) => pending,
            Err(error) if error.code == raw_mcp::TOOL_BUDGET_EXPIRED => {
                return Ok(Dispatch::BudgetExpired(self.budget_expired(wire)));
            }
            Err(error) if stdio_delivery_timed_out(wire, &error) => {
                session.retire_wire();
                return Ok(Dispatch::StdioDeliveryTimedOut);
            }
            Err(error) => {
                self.stop_if_remote_uncertain(wire);
                return Err(mcp_error(
                    &error.code,
                    "Cannot deliver the admitted MCP tool call",
                ));
            }
        };
        #[cfg(test)]
        self.admission.test_yield("mcp.dispatch.handed_off").await;
        Ok(Dispatch::HandedOff(pending, deadline))
    }

    fn stop_if_remote_uncertain(&self, session: &raw_mcp::Session) -> bool {
        let uncertain = session.is_remote() && session.tool_in_flight();
        if uncertain {
            self.termination_uncertain.store(true, Ordering::Relaxed);
            // Close bridge admission and wake the Codex driver's interrupt path.
            self.stop.cancel();
        }
        uncertain
    }

    fn budget_expired(&self, session: &raw_mcp::Session) -> Value {
        let message = if self.stop_if_remote_uncertain(session) {
            "MCP_TERMINATION_UNCERTAIN: remote MCP tool budget expired before termination could be confirmed"
        } else {
            "Remote MCP tool budget expired"
        };
        mcp_tool_error(message)
    }

    async fn call(&self, upstream: &Upstream, server: &str, params: &Value) -> Option<Value> {
        let control = self.control();
        control.check().ok()?;
        let tool = params["name"].as_str()?;
        let (effect, _) = upstream.tools.get(tool)?;
        let arguments = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));
        if !arguments.is_object() {
            return None;
        }
        let arguments_json = arguments.to_string();
        let mut session = tokio::select! {
            biased;
            _ = self.stop.cancelled() => return None,
            lock = upstream.session.lock() => lock,
        };
        let Some(wire) = session.wire.as_mut() else {
            return Some(mcp_tool_error("MCP server is unavailable"));
        };
        if wire.tool_in_flight() || wire.guard_secrets(&arguments_json).is_err() {
            return None;
        }
        let (effect, policy) = tokio::select! {
            biased;
            _ = self.stop.cancelled() => return None,
            policy = lock_tool_policy(&self.host, &self.project_id, &self.paths, server, tool, *effect) => policy.ok()?,
        };
        if effect == Effect::Deny {
            return None;
        }
        if effect == Effect::Ask {
            // The broker reacquires current policy before delivery. Drop these
            // guards before invoking it or waiting on a person.
            drop(policy);
            let approvals = self.approvals.as_ref()?;
            let (handed_off, dispatched) = oneshot::channel();
            let args = arguments_json.as_str();
            let control = &control;
            let payload = json!({"nativeRequest":{
                "id": uuid::Uuid::new_v4().to_string(),
                "method":"mcp/tool/requestApproval",
                "params":{"reason":format!("Allow MCP tool {server}/{tool}?"),"server":server,"tool":tool,"arguments":arguments}
            }});
            let answer = approvals.answer(
                &self.work,
                payload,
                &self.stop,
                Box::new(move |yes| {
                    Box::pin(async move {
                        // The broker holds the policy lease and Stop's gate
                        // while handing off the approved request.
                        if yes {
                            let dispatch = self.dispatch(&mut session, tool, args, control).await?;
                            let _ = handed_off.send((session, dispatch));
                        }
                        Ok(())
                    })
                }),
            );
            #[cfg(test)]
            let answer = async {
                let result = answer.await;
                self.admission.test_yield("mcp.approval.acknowledged").await;
                result
            };
            let reply = async {
                let (mut session, dispatch) = dispatched.await.ok()?;
                let reply = self.finish(&mut session, upstream, dispatch, control).await;
                Some((session, reply))
            };
            // Enforce the tool deadline even while the broker records its
            // acknowledgement. Hold the session lock until both futures settle.
            let (answer, received) = tokio::join!(answer, reply);
            answer.ok()?;
            let (_session, reply) = received?;
            return reply;
        }

        let admission = self.admit(&control).await.ok()?;
        #[cfg(test)]
        let admission = self.admission.track_mcp_gate(admission);
        let sent = self
            .dispatch(&mut session, tool, &arguments_json, &control)
            .await;
        drop(admission);
        drop(policy);
        self.finish(&mut session, upstream, sent.ok()?, &control)
            .await
    }

    async fn finish(
        &self,
        session: &mut UpstreamSession,
        upstream: &Upstream,
        dispatch: Dispatch,
        control: &Control,
    ) -> Option<Value> {
        let (pending, deadline) = match dispatch {
            Dispatch::HandedOff(pending, deadline) => (pending, deadline),
            Dispatch::BudgetExpired(error) => return Some(error),
            Dispatch::StdioDeliveryTimedOut => return Some(self.retirement_result(session).await),
        };
        let wire = session.wire.as_mut().expect("dispatched MCP session");
        #[cfg(test)]
        self.admission.test_yield("mcp.dispatch.wait").await;
        if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
            return Some(self.budget_expired(wire));
        }
        let result = wire.finish_tool_call(pending, &NoHuman, &upstream.identity, control);
        let receipt = if let Some(deadline) = deadline {
            match tokio::time::timeout_at(deadline, result).await {
                Ok(result) if Instant::now() < deadline => result,
                _ => return Some(self.budget_expired(wire)),
            }
        } else {
            result.await
        };
        match receipt {
            Ok(receipt) => serde_json::from_str(&receipt.raw_result_json).ok(),
            Err(error) if stdio_delivery_timed_out(wire, &error) => {
                session.retire_wire();
                Some(self.retirement_result(session).await)
            }
            Err(_) => {
                self.stop_if_remote_uncertain(wire);
                None
            }
        }
    }

    async fn retirement_result(&self, session: &mut UpstreamSession) -> Value {
        let message = if session.shutdown().await {
            self.termination_uncertain.store(true, Ordering::Relaxed);
            "MCP_TERMINATION_UNCERTAIN: MCP server is unavailable and local cleanup could not be confirmed"
        } else {
            "MCP server is unavailable"
        };
        mcp_tool_error(message)
    }
}

fn stdio_delivery_timed_out(
    wire: &raw_mcp::Session,
    error: &crate::agsdl_host_calls::CallError,
) -> bool {
    !wire.is_remote()
        && error.code == "TIMEOUT"
        && error.detail == raw_mcp::DELIVERY_TIMEOUT_MESSAGE
}

fn mcp_tool_error(message: &str) -> Value {
    json!({"isError":true,"content":[{"type":"text","text":message}]})
}

async fn lock_tool_policy(
    host: &HostContext,
    project_id: &str,
    paths: &PathContext,
    server: &str,
    tool: &str,
    captured: Effect,
) -> Result<(Effect, (HostPolicyLease, ProjectPolicyLease))> {
    // Use the same ceiling -> project -> operator order as the approval broker.
    let (ceiling, project) = host.lock_ceiling_and_project(project_id).await?;
    let request = ActionRequest::Mcp {
        server: server.into(),
        tool: Some(tool.into()),
    };
    let mut effect = captured;
    for permissions in [ceiling.permissions(), &project.agsdl_host_permissions] {
        let invalid = |_| mcp_error("MCP_POLICY", "Invalid current MCP policy");
        let policy = normalize_requested(permissions.clone(), paths.clone()).map_err(invalid)?;
        effect = effect.max(evaluate_requested(&policy, &request).map_err(invalid)?);
    }
    Ok((effect, (ceiling, project)))
}

async fn handle(
    State(state): State<Arc<Bridge>>,
    Path(server): Path<String>,
    request: Request,
) -> Response {
    if request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        != Some(&state.auth)
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(upstream) = state
        .upstreams
        .get(&server)
        .filter(|upstream| !upstream.tools.is_empty())
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let body = tokio::select! {
        biased;
        _ = state.stop.cancelled() => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        body = to_bytes(request.into_body(), raw_mcp::MAX_MCP_MESSAGE_BYTES) => body,
    };
    let Some(message) = body
        .as_deref()
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(bytes).ok())
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if message["jsonrpc"] != "2.0" {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let method = message["method"].as_str().unwrap_or("");
    let Some(id) = message
        .get("id")
        .filter(|id| id.is_number() || id.is_string())
    else {
        return StatusCode::ACCEPTED.into_response();
    };
    let result = match method {
        "initialize" => {
            let requested = message["params"]["protocolVersion"].as_str().unwrap_or("");
            let version = match requested {
                "2025-03-26" | "2025-06-18" | "2025-11-25" => requested,
                _ => "2025-11-25",
            };
            Some(json!({"protocolVersion":version,"capabilities":{"tools":{}},"serverInfo":{"name":"Argentic","version":"1"}}))
        }
        "ping" => Some(json!({})),
        "tools/list" => Some(json!({"tools":upstream.tools.values().map(|(_,tool)| tool).collect::<Vec<_>>()})),
        "resources/list" => Some(json!({"resources":[]})),
        "resources/templates/list" => Some(json!({"resourceTemplates":[]})),
        "prompts/list" => Some(json!({"prompts":[]})),
        "tools/call" => Some(state.call(upstream, &server, &message["params"]).await
            .unwrap_or_else(|| json!({"isError":true,"content":[{"type":"text","text":"MCP call refused or unavailable"}]}))),
        _ => None,
    };
    let reply = match result {
        Some(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
        None => {
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method unavailable"}})
        }
    };
    Json(reply).into_response()
}

fn transport_error(
    error: crate::agsdl_host_calls::CallError,
) -> crate::persistence::dto::EngineFailure {
    // Only the transport's fixed deadline messages are safe to publish.
    let detail = error.detail.as_str();
    let message = if error.code == "TIMEOUT"
        && matches!(
            detail,
            raw_mcp::INITIALIZATION_TIMEOUT_MESSAGE | raw_mcp::DISCOVERY_TIMEOUT_MESSAGE
        ) {
        detail
    } else {
        "Cannot connect or discover tools for the admitted MCP server"
    };
    mcp_error(&error.code, message)
}

fn mcp_error(code: &str, message: &str) -> crate::persistence::dto::EngineFailure {
    failure(code, "/mcpServers", message)
}

#[cfg(all(test, unix))]
pub(crate) async fn call_test_session(
    work: &AgentWork030,
    approvals: Option<Arc<dyn CommandApprovals030>>,
    cancel: &CancellationToken,
    session: raw_mcp::Session,
    budget: Option<Duration>,
    arguments: Value,
) -> Result<(Option<Value>, bool, Result<()>)> {
    let effect = if approvals.is_some() {
        Effect::Ask
    } else {
        Effect::Allow
    };
    let paths = work.policy.policies().next().unwrap().context();
    let (host, policy) = crate::test_context::context_with_policy(paths.workspace.clone());
    policy.workspace().await;
    let mut state = Bridge::new(&host, work, budget, approvals, cancel, String::new());
    let mut upstream = Upstream::new(session, &work.attempt);
    upstream.tools.insert("check".into(), (effect, Value::Null));
    state.upstreams.insert("issues".into(), upstream);
    let equipment = Equipment {
        state: Arc::new(state),
        server: None,
        config: None,
    };
    let upstream = &equipment.state.upstreams["issues"];
    upstream
        .session
        .lock()
        .await
        .wire
        .as_mut()
        .unwrap()
        .initialize(
            Arc::new(NoHuman),
            &upstream.identity,
            &equipment.state.control(),
        )
        .await
        .map_err(transport_error)?;
    let result = equipment
        .state
        .call(
            upstream,
            "issues",
            &json!({"name":"check","arguments":arguments}),
        )
        .await;
    let retired = {
        let session = upstream.session.lock().await;
        session.wire.is_none() && session.cleanup.is_none()
    };
    Ok((result, retired, equipment.close().await))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        host::{PolicyFuture, PolicySource},
        permissions::RequestedPermissions,
    };
    use tokio::sync::RwLock;

    struct CurrentPolicy {
        ceiling: Arc<RwLock<RequestedPermissions>>,
        project: Arc<RwLock<RequestedPermissions>>,
    }

    impl PolicySource for CurrentPolicy {
        fn lock_ceiling(&self) -> PolicyFuture<'_, HostPolicyLease> {
            Box::pin(async move {
                let guard = self.ceiling.clone().read_owned().await;
                Ok(HostPolicyLease::new(guard.clone(), "test".into(), guard))
            })
        }

        fn lock_project<'a>(&'a self, _: &'a str) -> PolicyFuture<'a, ProjectPolicyLease> {
            Box::pin(async move {
                let guard = self.project.clone().read_owned().await;
                Ok(ProjectPolicyLease::new(Value::Null, guard.clone(), guard))
            })
        }
    }

    #[tokio::test]
    async fn current_mcp_effect_respects_both_locked_policy_layers() {
        let dir = tempfile::tempdir().unwrap();
        let paths = PathContext {
            workspace: dir.path().to_owned(),
            home: dir.path().to_owned(),
        };
        let ask = serde_json::from_value(json!({
            "preset": "workspace",
            "rules": [{"action":"mcp","match":"issues/check","effect":"ask"}]
        }))
        .unwrap();
        let workspace = serde_json::from_value::<RequestedPermissions>(json!("workspace")).unwrap();
        let deny = serde_json::from_value(json!("read-only")).unwrap();
        let policy = Arc::new(CurrentPolicy {
            ceiling: Arc::new(RwLock::new(workspace.clone())),
            project: Arc::new(RwLock::new(workspace.clone())),
        });
        let host = HostContext::new(paths.workspace.clone(), policy.clone());
        let lock =
            |captured| lock_tool_policy(&host, "project", &paths, "issues", "check", captured);
        let (effect, lease) = lock(Effect::Allow).await.unwrap();
        assert_eq!(effect, Effect::Allow);
        assert!(policy.ceiling.try_write().is_err());
        assert!(policy.project.try_write().is_err());
        drop(lease);

        *policy.ceiling.try_write().unwrap() = ask;
        assert_eq!(lock(Effect::Allow).await.unwrap().0, Effect::Ask);
        *policy.project.try_write().unwrap() = deny;
        assert_eq!(lock(Effect::Allow).await.unwrap().0, Effect::Deny);
        *policy.ceiling.try_write().unwrap() = workspace.clone();
        *policy.project.try_write().unwrap() = workspace;
        assert_eq!(lock(Effect::Ask).await.unwrap().0, Effect::Ask);
    }
}
