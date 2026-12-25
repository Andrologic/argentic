//! Filtered per-work MCP sessions. The Codex adapter also uses a private loopback listener.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
use crate::agsdl_host_argentic030::mcp_stdio;
use crate::{
    engine::calls::executor::{agent_mcp_grant, mcp_server, remote_mcp, NoHuman},
    engine::calls::native::{raw_mcp, CallIdentity, Control, PhysicalEvidence},
    engine::flow::FlowWorkAttempt030,
    host::{HostContext, HostPolicyLease, ProjectPolicyLease},
    permissions::{
        evaluate_effective, evaluate_requested, may_equip_mcp, normalize_requested,
        requested_may_equip_mcp, ActionRequest, Effect, EffectivePolicy, ExecutionPurpose,
        PathContext,
    },
    persistence::{failure, Result},
};
use crate::{
    engine::human::action_approval::{CommandApprovals030, PrepareMcp030, Respond030},
    harness::AgentWork030,
};
use argentic_harness::{providers::ToolCall, tools::ApprovalSource};
use axum::{
    body::to_bytes,
    extract::{Path, Request, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde_json::{json, Value};
use sqlx::Connection;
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
const LINUX_STDIO_TOOL_TIMEOUT: Duration = Duration::from_secs(30);
const MCP_UNAVAILABLE: &str = "MCP server is unavailable";
const NETWORK_BUDGET_EXHAUSTED: &str = "Local MCP tool exceeded its network budget";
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
    captured_policy: EffectivePolicy,
    remote_tool_budget: Option<Duration>,
    approvals: Option<Arc<dyn CommandApprovals030>>,
    questions: bool,
    admission: crate::engine::flow::operator::AgentOperator030,
    upstreams: BTreeMap<String, Upstream>,
}

// Scoped to one upstream of one agent attempt. JSON encoding distinguishes
// a numeric request ID from a string with the same spelling.
#[derive(Default)]
struct ActiveCalls(std::sync::Mutex<BTreeMap<String, CancellationToken>>);

struct CallRegistration<'a> {
    calls: &'a ActiveCalls,
    key: String,
}

impl ActiveCalls {
    fn register(&self, id: &Value, stop: CancellationToken) -> Option<CallRegistration<'_>> {
        let key = id.to_string();
        let mut calls = self.0.lock().unwrap();
        if calls.contains_key(&key) {
            return None;
        }
        calls.insert(key.clone(), stop);
        Some(CallRegistration { calls: self, key })
    }

    fn cancel(&self, id: &Value) {
        if !(id.is_string() || id.is_number()) {
            return;
        }
        let stop = self.0.lock().unwrap().get(&id.to_string()).cloned();
        if let Some(stop) = stop {
            stop.cancel();
        }
    }
}

impl Drop for CallRegistration<'_> {
    fn drop(&mut self) {
        self.calls.0.lock().unwrap().remove(&self.key);
    }
}

struct Upstream {
    active: ActiveCalls,
    session: Mutex<UpstreamSession>,
    tools: ToolCatalogue,
    identity: CallIdentity,
}

type ToolCatalogue = BTreeMap<String, (Effect, Value)>;

#[derive(Default)]
struct CatalogueBudget {
    tools: usize,
    bytes: usize,
}

fn tool_effect(
    policy: &EffectivePolicy,
    server: &str,
    tool: &str,
    has_approval: bool,
    missing_approval: MissingApproval,
) -> Result<Option<Effect>> {
    let request = ActionRequest::Mcp {
        server: server.to_owned(),
        tool: Some(tool.to_owned()),
    };
    let decision = evaluate_effective(policy, &request, ExecutionPurpose::Agent)
        .map_err(|_| mcp_error("MCP_TOOL_LIST", "MCP tool name or schema is invalid"))?;
    match decision.effect {
        Effect::Deny => Ok(None),
        Effect::Ask if !has_approval => match missing_approval {
            MissingApproval::OmitTool => Ok(None),
            MissingApproval::FailDiscovery => Err(mcp_error(
                "MCP_APPROVAL_UNAVAILABLE",
                "Host MCP action approvals are unavailable",
            )),
        },
        effect => Ok(Some(effect)),
    }
}

fn admit_catalogue(
    policy: &EffectivePolicy,
    server: &str,
    listed: Vec<Value>,
    has_approval: bool,
    missing_approval: MissingApproval,
    budget: &mut CatalogueBudget,
) -> Result<ToolCatalogue> {
    let mut seen = std::collections::BTreeSet::new();
    let mut catalogue = BTreeMap::new();
    for tool in listed {
        let invalid = || mcp_error("MCP_TOOL_LIST", "MCP tool name or schema is invalid");
        let name = tool["name"].as_str().ok_or_else(invalid)?;
        if !seen.insert(name.to_owned()) || !tool["inputSchema"].is_object() {
            return Err(invalid());
        }
        let Some(effect) = tool_effect(policy, server, name, has_approval, missing_approval)?
        else {
            continue;
        };
        budget.tools += 1;
        budget.bytes += tool.to_string().len();
        if budget.tools > MAX_CATALOGUE_TOOLS || budget.bytes > MAX_CATALOGUE_BYTES {
            return Err(mcp_error(
                "MCP_TOOL_LIST",
                "The combined MCP tool catalogue exceeds the provider input bound",
            ));
        }
        catalogue.insert(name.to_owned(), (effect, tool));
    }
    Ok(catalogue)
}

enum Dispatch {
    HandedOff {
        pending: raw_mcp::PendingToolCall,
        deadline: Option<Instant>,
        intent: Option<String>,
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        network: Option<argentic_harness::tools::linux_mcp::ToolNetwork>,
    },
    BudgetExpired(Value),
    StdioRetired(&'static str),
    ResourceLimit(
        argentic_harness::tools::ResourceError,
        Option<argentic_harness::tools::ResourceEvent>,
    ),
}

struct UpstreamSession {
    wire: Option<raw_mcp::Session>,
    cleanup: Option<JoinHandle<bool>>,
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
fn read_scope_matches(
    expected: &Value,
    guards: &mcp_stdio::PolicyGuards,
    paths: &PathContext,
) -> bool {
    mcp_stdio::live_layers(guards, paths)
        .is_ok_and(|layers| mcp_stdio::read_scope(&layers) == *expected)
}

impl UpstreamSession {
    fn check_read_scope(
        &mut self,
        _guards: &(HostPolicyLease, ProjectPolicyLease),
        _paths: &PathContext,
    ) -> bool {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        if let Some(expected) = self
            .wire
            .as_ref()
            .and_then(raw_mcp::Session::linux_read_scope)
        {
            if !read_scope_matches(expected, _guards, _paths) {
                self.retire_wire();
                return false;
            }
        }
        true
    }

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
        questions: bool,
        missing_approval: MissingApproval,
        cancel: &CancellationToken,
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        linux: Option<&mcp_stdio::Launcher>,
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
        state.questions = context.agent_mcp_questions && questions;
        let result = async {
            let mut budget = CatalogueBudget::default();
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
                    #[cfg(not(all(
                        target_os = "linux",
                        any(target_arch = "aarch64", target_arch = "x86_64")
                    )))]
                    let linux: Option<()> = None;
                    if linux.is_none() {
                        raw_mcp::require_stdio().map_err(transport_error)?;
                    }
                    let grant = agent_mcp_grant(context, &work.capture, scope, name, read_only)?;
                    let server =
                        mcp_server(context, grant, &work.capture, name).map_err(transport_error)?;
                    #[cfg(test)]
                    state.admission.test_yield("mcp.discovery.prepared").await;
                    #[cfg(all(
                        target_os = "linux",
                        any(target_arch = "aarch64", target_arch = "x86_64")
                    ))]
                    if let Some(launcher) = linux {
                        let guards = tokio::select! {
                            biased;
                            error = control.cancelled() => return Err(transport_error(error)),
                            guards = context.lock_ceiling_and_project(&state.project_id) => guards?,
                        };
                        #[cfg(test)]
                        state.admission.test_yield("mcp.discovery.spawn").await;
                        launcher
                            .start(
                                context,
                                &work.capture,
                                &state.paths,
                                server,
                                work.policy.fingerprint(),
                                guards,
                                state.stop.clone(),
                                state.admission.clone(),
                            )
                            .await
                            .map_err(|error| {
                                transport_error(control.check().err().unwrap_or(error))
                            })?
                    } else {
                        state.start_native_stdio(server, &control).await?
                    }
                    #[cfg(not(all(
                        target_os = "linux",
                        any(target_arch = "aarch64", target_arch = "x86_64")
                    )))]
                    state.start_native_stdio(server, &control).await?
                };
                let upstream = Upstream::new(session, &work.attempt);
                let upstream = state.upstreams.entry(name.to_owned()).or_insert(upstream);
                let mut session = upstream.session.lock().await;
                let session = session.wire.as_mut().expect("owned discovery session");
                session
                    .initialize_agent(state.questions, &upstream.identity, &control)
                    .await
                    .map_err(transport_error)?;
                let listed = session
                    .list_tools(&NoHuman, &upstream.identity, &control)
                    .await
                    .map_err(transport_error)?;
                upstream.tools = admit_catalogue(
                    &work.policy,
                    name,
                    listed,
                    state.approvals.is_some(),
                    missing_approval,
                    &mut budget,
                )?;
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

    pub(crate) fn has_servers(&self) -> bool {
        !self.state.upstreams.is_empty()
    }

    pub(crate) async fn search_tools(
        &self,
        only_server: Option<&str>,
        matches: impl Fn(&str, &str, &Value) -> bool,
        limit: usize,
    ) -> Result<Vec<(String, String, Value)>> {
        let mut budget = CatalogueBudget::default();
        let mut results = Vec::new();
        let control = self.state.control();
        for (server, upstream) in &self.state.upstreams {
            if only_server.is_some_and(|name| !server.eq_ignore_ascii_case(name)) {
                continue;
            }
            let listed = {
                let mut session = tokio::select! {
                    biased;
                    error = control.cancelled() => return Err(transport_error(error)),
                    guard = upstream.session.lock() => guard,
                };
                let guards = tokio::select! {
                    biased;
                    error = control.cancelled() => return Err(transport_error(error)),
                    result = self.state.host.lock_ceiling_and_project(&self.state.project_id) => result?,
                };
                let invalid = |_| mcp_error("MCP_POLICY", "Invalid current MCP policy");
                if !requested_may_equip_mcp(guards.0.permissions(), server).map_err(invalid)?
                    || !requested_may_equip_mcp(&guards.1.agsdl_host_permissions, server)
                        .map_err(invalid)?
                    || !session.check_read_scope(&guards, &self.state.paths)
                {
                    continue;
                }
                drop(guards);
                drop(self.state.admit(&control).await?);
                let Some(wire) = session.wire.as_mut() else {
                    continue;
                };
                let linux = wire.is_linux_stdio();
                match wire
                    .list_tools(&NoHuman, &upstream.identity, &control)
                    .await
                {
                    Ok(listed) => listed,
                    Err(error) if linux => {
                        session.retire_wire();
                        if argentic_harness::tools::ResourceError::from_message(&error.detail)
                            .is_some()
                        {
                            return Err(transport_error(error));
                        }
                        continue;
                    }
                    Err(error) => return Err(transport_error(error)),
                }
            };
            let admitted = admit_catalogue(
                &self.state.captured_policy,
                server,
                listed,
                self.state.approvals.is_some(),
                MissingApproval::OmitTool,
                &mut budget,
            )?;
            for (name, (effect, definition)) in admitted {
                if results.len() == limit || !matches(server, &name, &definition) {
                    continue;
                }
                let (live, _) = tokio::select! {
                    biased;
                    error = control.cancelled() => return Err(transport_error(error)),
                    policy = lock_tool_policy(&self.state.host, &self.state.project_id, &self.state.paths, server, &name, effect) => policy?,
                };
                if live == Effect::Allow || (live == Effect::Ask && self.state.approvals.is_some())
                {
                    results.push((server.clone(), name, definition));
                }
            }
        }
        Ok(results)
    }

    pub(crate) async fn call(
        &self,
        server: &str,
        tool: &str,
        arguments: Value,
        selected: Option<(&Value, &AtomicBool)>,
        model_call: &ToolCall,
    ) -> Option<Value> {
        let upstream = self.state.upstreams.get(server)?;
        self.state
            .call(
                upstream,
                server,
                &json!({"name":tool,"arguments":arguments}),
                selected,
                Some(model_call),
                self.state.control(),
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
        let questions = approvals.is_some();
        let mut equipment = Self::discover(
            context,
            work,
            document,
            agent,
            scope,
            read_only,
            authored_budget,
            approvals,
            questions,
            MissingApproval::FailDiscovery,
            cancel,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            None,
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

    pub(crate) async fn stop_sessions(&self) -> Result<()> {
        self.state.stop.cancel();
        let mut uncertain = false;
        for upstream in self.state.upstreams.values() {
            uncertain |= upstream.session.lock().await.shutdown().await;
        }
        if uncertain || self.state.termination_uncertain.load(Ordering::Relaxed) {
            return Err(mcp_error(
                "MCP_TERMINATION_UNCERTAIN",
                "Agent MCP tool termination could not be confirmed",
            ));
        }
        Ok(())
    }

    pub(crate) async fn close(mut self) -> Result<()> {
        let result = self.stop_sessions().await;
        if let Some(mut server) = self.server.take() {
            if tokio::time::timeout(Duration::from_secs(5), &mut server)
                .await
                .is_err()
            {
                server.abort();
                let _ = server.await;
            }
        }
        result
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
            active: ActiveCalls::default(),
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
            captured_policy: work.policy.clone(),
            remote_tool_budget,
            approvals,
            questions: false,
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

    async fn start_native_stdio(
        &self,
        server: raw_mcp::CapturedServer,
        control: &Control,
    ) -> Result<raw_mcp::Session> {
        let _admission = self.admit(control).await?;
        #[cfg(test)]
        self.admission.test_yield("mcp.discovery.spawn").await;
        raw_mcp::start(server).map_err(transport_error)
    }

    async fn dispatch(
        &self,
        session: &mut UpstreamSession,
        tool: &str,
        args: &str,
        control: &Control,
        _model_call: Option<&ToolCall>,
    ) -> Result<Dispatch> {
        let wire = session.wire.as_mut().expect("active MCP session");
        let deadline = self
            .remote_tool_budget
            .filter(|_| wire.is_remote())
            .and_then(|budget| Instant::now().checked_add(budget));
        #[cfg(test)]
        self.admission.test_yield("mcp.dispatch.before").await;
        let intent = wire.is_remote().then(|| uuid::Uuid::new_v4().to_string());
        let journal_deadline = Instant::now() + crate::sqlite::BUSY_TIMEOUT;
        let preparation = intent.as_deref().map(|intent| raw_mcp::PrepareHttpHandoff {
            deadline: journal_deadline,
            record: Box::pin(async move {
                self.record_http_intent(intent).await.map_err(|_| {
                    crate::engine::calls::native::CallError::new(
                        "MCP_INTENT_UNAVAILABLE",
                        "Could not record the MCP HTTP tool dispatch",
                    )
                })?;
                #[cfg(test)]
                self.admission.test_yield("mcp.dispatch.intent").await;
                Ok(())
            }),
        });
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        let network = _model_call.and_then(|call| wire.begin_linux_tool(call));
        let sent = wire
            .dispatch_tool(tool, args, control, deadline, preparation)
            .await;
        if let Some((error, limits)) = wire.resource_error() {
            session.retire_wire();
            return Ok(Dispatch::ResourceLimit(error, limits));
        }
        if sent.is_err() && !wire.tool_in_flight() {
            if let Some(intent) = &intent {
                let cleanup_deadline =
                    deadline.map_or(journal_deadline, |budget| budget.min(journal_deadline));
                tokio::select! {
                    biased;
                    _ = control.cancelled() => (),
                    _ = self.clear_http_intent(intent, cleanup_deadline) => (),
                }
            }
        }
        let pending = match sent {
            Ok(pending) => pending,
            Err(error) if error.code == raw_mcp::TOOL_BUDGET_EXPIRED => {
                return Ok(Dispatch::BudgetExpired(self.budget_expired(wire)));
            }
            Err(error) if wire.is_linux_stdio() || stdio_delivery_timed_out(wire, &error) => {
                let message = MCP_UNAVAILABLE;
                #[cfg(all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                ))]
                let message = if network
                    .as_ref()
                    .is_some_and(|network| network.exhausted().is_cancelled())
                {
                    NETWORK_BUDGET_EXHAUSTED
                } else {
                    message
                };
                session.retire_wire();
                return Ok(Dispatch::StdioRetired(message));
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
        Ok(Dispatch::HandedOff {
            pending,
            deadline,
            intent,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            network,
        })
    }

    async fn record_http_intent(&self, intent: &str) -> Result<()> {
        let pool = self.admission.work_store();
        let mut connection = pool.acquire().await?;
        sqlx::query("PRAGMA synchronous=FULL")
            .execute(&mut *connection)
            .await?;
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(crate::sqlite::AGENT_MCP_HTTP_INTENTS_SCHEMA)
            .execute(&mut *tx)
            .await?;
        #[cfg(test)]
        self.admission.test_yield("mcp.dispatch.schema").await;
        let identity = self.work.identity();
        let inserted = sqlx::query(
            "INSERT INTO engine_flow030_agent_mcp_http_intents
                (system_id,invocation_id,activation_id,attempt_id)
             SELECT system_id,invocation_id,?,?
             FROM engine_flow030_owners WHERE system_id=? AND invocation_id=?
                AND owner_epoch=? AND generation=? AND status='live'",
        )
        .bind(&self.work.work().activation_id)
        .bind(intent)
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .bind(&self.work.owner().owner_epoch)
        .bind(self.work.generation())
        .execute(&mut *tx)
        .await?;
        if inserted.rows_affected() != 1 {
            return Err(mcp_error(
                "MCP_INTENT_UNAVAILABLE",
                "Remote MCP work is no longer live",
            ));
        }
        tx.commit().await?;
        Ok(())
    }

    async fn clear_http_intent(&self, intent: &str, deadline: Instant) {
        let pool = self.admission.work_store();
        let identity = self.work.identity();
        let clear = sqlx::query(
            "DELETE FROM engine_flow030_agent_mcp_http_intents
             WHERE system_id=? AND invocation_id=? AND activation_id=? AND attempt_id=?",
        )
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .bind(&self.work.work().activation_id)
        .bind(intent)
        .execute(&pool);
        // A failed cleanup leaves conservative evidence. It does not retry the tool.
        let _ = tokio::time::timeout_at(deadline, clear).await;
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

    async fn matches_selection(
        &self,
        upstream: &Upstream,
        session: &mut UpstreamSession,
        tool: &str,
        (advertised, stale): (&Value, &AtomicBool),
        control: &Control,
    ) -> bool {
        let Ok(admission) = self.admit(control).await else {
            return false;
        };
        drop(admission);
        let Some(wire) = session.wire.as_mut() else {
            return false;
        };
        let linux = wire.is_linux_stdio();
        let listed = wire.list_tools(&NoHuman, &upstream.identity, control).await;
        if linux && listed.is_err() {
            session.retire_wire();
        }
        let matches = listed.is_ok_and(|tools| {
            let mut matching = tools.iter().filter(|definition| definition["name"] == tool);
            matching.next() == Some(advertised) && matching.next().is_none()
        });
        if !matches {
            stale.store(true, Ordering::Relaxed);
        }
        matches
    }

    async fn call(
        &self,
        upstream: &Upstream,
        server: &str,
        params: &Value,
        selected: Option<(&Value, &AtomicBool)>,
        model_call: Option<&ToolCall>,
        control: Control,
    ) -> Option<Value> {
        control.check().ok()?;
        let tool = params["name"].as_str()?;
        let effect = if selected.is_some() {
            tool_effect(
                &self.captured_policy,
                server,
                tool,
                self.approvals.is_some(),
                MissingApproval::OmitTool,
            )
            .ok()??
        } else {
            upstream.tools.get(tool)?.0
        };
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
            _ = control.stop.cancelled() => return None,
            lock = upstream.session.lock() => lock,
        };
        let Some(wire) = session.wire.as_mut() else {
            return Some(mcp_tool_error(MCP_UNAVAILABLE));
        };
        if wire.tool_in_flight() || wire.guard_secrets(&arguments_json).is_err() {
            return None;
        }
        let current_policy = || {
            lock_tool_policy(
                &self.host,
                &self.project_id,
                &self.paths,
                server,
                tool,
                effect,
            )
        };
        if let Some(selection @ (_, stale)) = selected {
            let (live, leases) = tokio::select! {
                biased;
                _ = control.stop.cancelled() => return None,
                policy = current_policy() => policy.ok()?,
            };
            if live == Effect::Deny
                || (live == Effect::Ask && self.approvals.is_none())
                || !session.check_read_scope(&leases, &self.paths)
            {
                stale.store(true, Ordering::Relaxed);
                return None;
            }
            drop(leases);
            if !self
                .matches_selection(upstream, &mut session, tool, selection, &control)
                .await
            {
                return Some(stale_selection());
            }
        }
        let (effect, policy) = tokio::select! {
            biased;
            _ = control.stop.cancelled() => return None,
            policy = current_policy() => policy.ok()?,
        };
        if effect == Effect::Deny || !session.check_read_scope(&policy, &self.paths) {
            return None;
        }
        let admitted = (server, tool, effect);
        if effect == Effect::Ask {
            // The broker reacquires current policy before delivery. Drop these
            // guards before invoking it or waiting on a person.
            let person_required = requires_person(&policy);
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
            // Direct tools were advertised from the startup catalogue. Bind
            // automatic review (including escalation) to that definition just
            // as deferred calls are bound to the latest search result.
            let direct_stale = AtomicBool::new(false);
            let reviewed_tool = match selected {
                None if self.captured_policy.reviewer()
                    == Some(crate::permissions::Reviewer::Model) =>
                {
                    Some((&upstream.tools.get(tool)?.1, &direct_stale))
                }
                _ => selected,
            };
            let needs_prepare = reviewed_tool.is_some()
                || session
                    .wire
                    .as_ref()
                    .is_some_and(raw_mcp::Session::is_linux_stdio);
            let session = std::sync::Mutex::new(Some((session, !needs_prepare)));
            let slot = &session;
            let prepare = needs_prepare.then(|| -> PrepareMcp030<'_> {
                Box::new(move |source| {
                    Box::pin(async move {
                        let Some((mut session, _)) = slot.lock().unwrap().take() else {
                            return false;
                        };
                        let Ok((live, leases)) = current_policy().await else {
                            return false;
                        };
                        if live == Effect::Deny
                            || (source == ApprovalSource::Model && requires_person(&leases))
                            || !session.check_read_scope(&leases, &self.paths)
                        {
                            if let Some((_, stale)) = selected {
                                stale.store(true, Ordering::Relaxed);
                            }
                            return false;
                        }
                        drop(leases);
                        let ready = match reviewed_tool {
                            Some(selection) => {
                                self.matches_selection(
                                    upstream,
                                    &mut session,
                                    tool,
                                    selection,
                                    control,
                                )
                                .await
                            }
                            None => true,
                        };
                        // The catalogue refresh can itself outlive a policy change.
                        if ready && source == ApprovalSource::Model {
                            let Ok((live, leases)) = current_policy().await else {
                                return false;
                            };
                            if live == Effect::Deny
                                || requires_person(&leases)
                                || !session.check_read_scope(&leases, &self.paths)
                            {
                                return false;
                            }
                        }
                        *slot.lock().unwrap() = Some((session, ready));
                        ready
                    })
                })
            });
            let respond: Respond030<'_> = Box::new(move |yes| {
                Box::pin(async move {
                    // The broker holds the policy lease and Stop's gate for the
                    // final handoff. No catalogue round trip runs under that gate.
                    if yes {
                        let prepared = slot.lock().unwrap().take();
                        if let Some((mut session, true)) = prepared {
                            let dispatch = self
                                .dispatch(&mut session, tool, args, control, model_call)
                                .await?;
                            let _ = handed_off.send((session, dispatch));
                        }
                    }
                    Ok(())
                })
            });
            let answer = approvals.answer_mcp(
                &self.work,
                payload,
                &control.stop,
                person_required,
                prepare,
                respond,
            );
            #[cfg(test)]
            let answer = async {
                let result = answer.await;
                self.admission.test_yield("mcp.approval.acknowledged").await;
                result
            };
            let reply = async {
                let (mut session, dispatch) = dispatched.await.ok()?;
                let reply = self
                    .finish(&mut session, upstream, dispatch, control, admitted)
                    .await;
                Some((session, reply))
            };
            // Enforce the tool deadline even while the broker records its
            // acknowledgement. Hold the session lock until both futures settle.
            let (answer, received) = tokio::join!(answer, reply);
            answer.ok()?;
            if selected.is_some_and(|(_, stale)| stale.load(Ordering::Relaxed)) {
                return Some(stale_selection());
            }
            if direct_stale.load(Ordering::Relaxed) {
                return Some(mcp_tool_error(
                    "MCP tool catalogue changed or is unavailable. Restart the work to refresh the catalogue.",
                ));
            }
            let (_session, reply) = received?;
            return reply;
        }

        let admission = self.admit(&control).await.ok()?;
        #[cfg(test)]
        let admission = self.admission.track_mcp_gate(admission);
        let sent = self
            .dispatch(&mut session, tool, &arguments_json, &control, model_call)
            .await;
        drop(admission);
        drop(policy);
        self.finish(&mut session, upstream, sent.ok()?, &control, admitted)
            .await
    }

    fn question_port(
        &self,
        _wire: &raw_mcp::Session,
        (server, tool, effect): (&str, &str, Effect),
        deadline: tokio::sync::watch::Sender<Option<Instant>>,
    ) -> crate::engine::human::executor::CallHumans030 {
        use crate::engine::calls::native::CallError;
        let host = self.host.clone();
        let project = self.project_id.clone();
        let paths = self.paths.clone();
        let operator = self.admission.clone();
        let server = server.to_owned();
        let tool = tool.to_owned();
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        let scope = _wire.linux_read_scope().cloned().map(Arc::new);
        // An answer is a new outbound message. Recheck the admitted tool and
        // hold the live leases only through handoff, never across human input.
        let admission: raw_mcp::ToolAdmission = Arc::new(move |_| {
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            let scope = scope.clone();
            let (host, project, paths, operator, server, tool) = (
                host.clone(),
                project.clone(),
                paths.clone(),
                operator.clone(),
                server.clone(),
                tool.clone(),
            );
            Box::pin(async move {
                let refused = || CallError::new("MCP_POLICY", "MCP answer is no longer authorized");
                let (live, leases) =
                    lock_tool_policy(&host, &project, &paths, &server, &tool, effect)
                        .await
                        .map_err(|_| refused())?;
                if live > effect {
                    return Err(refused());
                }
                #[cfg(all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                ))]
                if scope
                    .as_ref()
                    .is_some_and(|expected| !read_scope_matches(expected, &leases, &paths))
                {
                    // A failed handoff retires the Linux process in finish.
                    return Err(refused());
                }
                let gate = operator
                    .admit_turn()
                    .await
                    .map_err(|_| refused())?
                    .ok_or_else(refused)?;
                Ok(Box::new((leases, gate)) as Box<dyn Send>)
            })
        });
        crate::engine::human::executor::CallHumans030 {
            app: self.admission.human_host(),
            pool: self.admission.work_store(),
            identity: self.work.identity().clone(),
            agent: Some(crate::engine::human::executor::AgentQuestion {
                attempt: self.work.clone(),
                admission,
                deadline,
                withdrawn: Default::default(),
                opened: Default::default(),
            }),
        }
    }

    async fn finish(
        &self,
        session: &mut UpstreamSession,
        upstream: &Upstream,
        dispatch: Dispatch,
        control: &Control,
        admitted: (&str, &str, Effect),
    ) -> Option<Value> {
        let Dispatch::HandedOff {
            pending,
            deadline,
            intent,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            network,
        } = dispatch
        else {
            return Some(match dispatch {
                Dispatch::BudgetExpired(error) => error,
                Dispatch::StdioRetired(message) => self.retirement_result(session, message).await,
                Dispatch::ResourceLimit(error, limits) => {
                    self.resource_retirement(session, error, limits).await
                }
                Dispatch::HandedOff { .. } => unreachable!(),
            });
        };
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        let exhausted = network
            .as_ref()
            .map(|network| network.exhausted())
            .unwrap_or_default();
        #[cfg(not(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        )))]
        let exhausted = CancellationToken::new();
        let wire = session.wire.as_mut().expect("dispatched MCP session");
        #[cfg(test)]
        self.admission.test_yield("mcp.dispatch.wait").await;
        if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
            return Some(self.budget_expired(wire));
        }
        let linux = wire.is_linux_stdio();
        let mut identity = upstream.identity.clone();
        identity.native_call_id = intent
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        identity.provider_attempt_id = Some(self.work.provider_attempt_id().into());
        let limit = deadline.or_else(|| linux.then(|| Instant::now() + LINUX_STDIO_TOOL_TIMEOUT));
        let (clock, mut observed) = tokio::sync::watch::channel(limit);
        let humans = self
            .questions
            .then(|| self.question_port(wire, admitted, clock.clone()));
        let port = humans.as_ref().map_or(
            &NoHuman as &dyn crate::engine::calls::native::HostPort,
            |port| port,
        );
        let result = wire.finish_tool_call(pending, port, &identity, control);
        #[cfg(test)]
        if linux {
            self.admission
                .test_yield("mcp.dispatch.timeout_armed")
                .await;
        }
        let timeout = async {
            loop {
                let current = *observed.borrow_and_update();
                tokio::select! {
                    biased;
                    _ = observed.changed() => continue,
                    _ = async { match current {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }} => break,
                }
            }
        };
        let outcome = tokio::select! {
            biased;
            _ = exhausted.cancelled(), if linux => Some(Err(crate::engine::calls::native::CallError::new(
                "MCP_NETWORK_BUDGET", NETWORK_BUDGET_EXHAUSTED,
            ))),
            _ = timeout, if limit.is_some() => None,
            result = result => Some(result),
        };
        let timed_out = outcome.is_none() || clock.borrow().is_some_and(|at| Instant::now() >= at);
        if timed_out || matches!(outcome, Some(Err(_))) {
            if let Some(port) = &humans {
                if let Err(error) = port.withdraw_open_question().await {
                    tracing::warn!(code = %error.code, "Cannot withdraw MCP question");
                }
            }
        }
        let receipt = if timed_out {
            if deadline.is_some() {
                return Some(self.budget_expired(wire));
            }
            Err(crate::engine::calls::native::CallError::new(
                "TIMEOUT",
                "Local MCP tool timed out",
            ))
        } else {
            outcome.expect("completed tool call")
        };
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        drop(network);
        if let Some((error, limits)) = wire.resource_error() {
            session.retire_wire();
            return Some(self.resource_retirement(session, error, limits).await);
        }
        if exhausted.is_cancelled() {
            session.retire_wire();
            return Some(
                self.retirement_result(session, NETWORK_BUDGET_EXHAUSTED)
                    .await,
            );
        }
        if let Some(intent) = &intent {
            if !wire.tool_in_flight() {
                self.clear_http_intent(intent, Instant::now() + crate::sqlite::BUSY_TIMEOUT)
                    .await;
            }
        }
        match receipt {
            Ok(receipt) => {
                let (server, tool, effect) = admitted;
                let current = tokio::select! {
                    biased;
                    _ = control.cancelled() => return None,
                    current = lock_tool_policy(&self.host, &self.project_id, &self.paths, server, tool, effect) => current,
                };
                if let Ok((current, guards)) = current {
                    if session.check_read_scope(&guards, &self.paths) && current <= effect {
                        return argentic_core::durable_json::value(&receipt.raw_result_json).ok();
                    }
                }
                Some(mcp_tool_error(
                    "MCP reply discarded because permissions changed",
                ))
            }
            Err(error) if wire.is_linux_stdio() || stdio_delivery_timed_out(wire, &error) => {
                let message = if linux && error.code == "TIMEOUT" {
                    "Local MCP tool timed out"
                } else {
                    MCP_UNAVAILABLE
                };
                session.retire_wire();
                Some(self.retirement_result(session, message).await)
            }
            Err(_) => {
                self.stop_if_remote_uncertain(wire);
                None
            }
        }
    }

    async fn retirement_result(&self, session: &mut UpstreamSession, message: &str) -> Value {
        if session.shutdown().await {
            self.termination_uncertain.store(true, Ordering::Relaxed);
            mcp_tool_error(&format!(
                "MCP_TERMINATION_UNCERTAIN: {message}. Local cleanup could not be confirmed"
            ))
        } else {
            mcp_tool_error(message)
        }
    }

    async fn resource_retirement(
        &self,
        session: &mut UpstreamSession,
        error: argentic_harness::tools::ResourceError,
        limits: Option<argentic_harness::tools::ResourceEvent>,
    ) -> Value {
        let mut reply = self.retirement_result(session, &error.to_string()).await;
        reply["code"] = json!(error.code());
        reply["workResources"] = json!(limits);
        reply
    }
}

fn stdio_delivery_timed_out(
    wire: &raw_mcp::Session,
    error: &crate::engine::calls::native::CallError,
) -> bool {
    !wire.is_remote()
        && error.code == "TIMEOUT"
        && error.detail == raw_mcp::DELIVERY_TIMEOUT_MESSAGE
}

fn mcp_tool_error(message: &str) -> Value {
    json!({"isError":true,"content":[{"type":"text","text":message}]})
}

fn stale_selection() -> Value {
    mcp_tool_error(
        "MCP tool catalogue changed or is unavailable. Search again before calling this tool.",
    )
}

fn requires_person(leases: &(HostPolicyLease, ProjectPolicyLease)) -> bool {
    use crate::permissions::{RequestedPermissions, Reviewer};
    [leases.0.permissions(), &leases.1.agsdl_host_permissions].iter().any(|layer| {
        matches!(layer, RequestedPermissions::Object(object) if object.reviewer == Some(Reviewer::Person))
    })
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
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .and_then(|raw| argentic_core::durable_json::value(raw).ok())
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if message["jsonrpc"] != "2.0" {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let method = message["method"].as_str().unwrap_or("");
    if method == "notifications/cancelled" && message.get("id").is_none() {
        upstream.active.cancel(&message["params"]["requestId"]);
        return StatusCode::ACCEPTED.into_response();
    }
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
            Some(
                json!({"protocolVersion":version,"capabilities":{"tools":{}},"serverInfo":{"name":"Argentic","version":"1"}}),
            )
        }
        "ping" => Some(json!({})),
        "tools/list" => {
            Some(json!({"tools":upstream.tools.values().map(|(_,tool)| tool).collect::<Vec<_>>()}))
        }
        "resources/list" => Some(json!({"resources":[]})),
        "resources/templates/list" => Some(json!({"resourceTemplates":[]})),
        "prompts/list" => Some(json!({"prompts":[]})),
        "tools/call" => {
            // Axum may drop the request on disconnect. Cancel only this call
            // and let its owner finish withdrawal under the upstream lock.
            // stop_sessions joins the same lock before retiring the transport.
            let reply = if state.questions {
                let mut control = state.control();
                control.stop = state.stop.child_token();
                let Some(_registration) = upstream.active.register(id, control.stop.clone()) else {
                    return Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32600,"message":"Duplicate active request ID"}})).into_response();
                };
                let _cancel_on_disconnect = control.stop.clone().drop_guard();
                let params = message["params"].clone();
                let owner = state.clone();
                tokio::spawn(async move {
                    let upstream = owner.upstreams.get(&server)?;
                    owner
                        .call(upstream, &server, &params, None, None, control)
                        .await
                })
                .await
                .ok()
                .flatten()
            } else {
                state
                    .call(
                        upstream,
                        &server,
                        &message["params"],
                        None,
                        None,
                        state.control(),
                    )
                    .await
            };
            Some(reply.unwrap_or_else(|| json!({"isError":true,"content":[{"type":"text","text":"MCP call refused or unavailable"}]})))
        }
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
    error: crate::engine::calls::native::CallError,
) -> crate::persistence::dto::EngineFailure {
    // Only the transport's fixed deadline messages are safe to publish.
    let detail = error.detail.as_str();
    if let Some(resource) = argentic_harness::tools::ResourceError::from_message(detail) {
        return mcp_error(resource.code(), &resource.to_string());
    }
    if error.code == "MCP_SANDBOX_UNAVAILABLE" {
        tracing::debug!(detail, "Local MCP sandbox startup failed");
        return mcp_error(&error.code, "Cannot start the local MCP sandbox");
    }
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
            None,
            None,
            equipment.state.control(),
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

    #[test]
    fn codex_cancellation_is_scoped_to_the_active_upstream_and_typed_id() {
        let first = ActiveCalls::default();
        let other = ActiveCalls::default();
        let parent = CancellationToken::new();
        let call = parent.child_token();
        let sibling = parent.child_token();
        let registration = first.register(&json!(7), call.clone()).unwrap();
        let _sibling = first.register(&json!("7"), sibling.clone()).unwrap();
        assert!(first.register(&json!(7), parent.child_token()).is_none());
        other.cancel(&json!(7));
        assert!(!call.is_cancelled());
        first.cancel(&json!(7));
        assert!(call.is_cancelled());
        assert!(!sibling.is_cancelled());
        assert!(!parent.is_cancelled());
        drop(registration);
        first.cancel(&json!(7));
        let next = parent.child_token();
        let _next = first.register(&json!(7), next.clone()).unwrap();
        assert!(!next.is_cancelled());
    }

    #[test]
    fn sandbox_failure_excludes_host_diagnostics() {
        let error = transport_error(crate::engine::calls::native::CallError::new(
            "MCP_SANDBOX_UNAVAILABLE",
            "Bubblewrap could not open /host/private/workspace",
        ));
        assert_eq!(error.code, "MCP_SANDBOX_UNAVAILABLE");
        assert_eq!(error.message, "Cannot start the local MCP sandbox");
    }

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
                Ok(ProjectPolicyLease::new(
                    Default::default(),
                    guard.clone(),
                    guard,
                ))
            })
        }
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    #[tokio::test]
    async fn mcp_answer_rechecks_read_scope_even_when_tool_stays_allowed() {
        let dir = tempfile::tempdir().unwrap();
        let paths = PathContext {
            workspace: dir.path().to_owned(),
            home: dir.path().to_owned(),
        };
        let workspace = serde_json::from_value::<RequestedPermissions>(json!("workspace")).unwrap();
        let policy = Arc::new(CurrentPolicy {
            ceiling: Arc::new(RwLock::new(workspace.clone())),
            project: Arc::new(RwLock::new(workspace.clone())),
        });
        let host = HostContext::new(paths.workspace.clone(), policy.clone());
        let lock = || lock_tool_policy(&host, "project", &paths, "issues", "check", Effect::Allow);
        let (_, leases) = lock().await.unwrap();
        let scope = mcp_stdio::read_scope(&mcp_stdio::live_layers(&leases, &paths).unwrap());
        assert!(read_scope_matches(&scope, &leases, &paths));
        drop(leases);

        for layer in [&policy.ceiling, &policy.project] {
            *layer.try_write().unwrap() = serde_json::from_value(json!({
                "preset":"workspace",
                "rules":[{"action":"read","match":"secret.txt","effect":"deny"}]
            }))
            .unwrap();
            let (effect, leases) = lock().await.unwrap();
            assert_eq!(effect, Effect::Allow);
            assert!(!read_scope_matches(&scope, &leases, &paths));
            drop(leases);
            *layer.try_write().unwrap() = workspace.clone();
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
