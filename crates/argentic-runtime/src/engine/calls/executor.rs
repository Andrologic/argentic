//! Host-owned calls use the existing confined process and captured MCP transports.
use crate::{
    agsdl_host_confinement::{FileAccess, OsCeiling, PathScope, SandboxPolicy},
    engine::calls::authority::NativeCallAuthority030,
    engine::calls::native::{self as transport, raw_mcp, CommandGrant, Control, PhysicalEvidence},
    engine::calls::{self as calls, CallAttempt030, CallEvent030, JoinedCall030, PreparedCall030},
    engine::flow::{self as flow, NativeDispatchInspection030},
    engine::host::HostState,
    engine::mcp_http::{self as http, RemoteMcp},
    engine::runtime::HostExecutor030,
    host::{HostContext, HostPolicyLease, ProjectPolicyLease},
    permissions::{requested_allows_exact_mcp, Preset, RequestedPermissions},
    persistence::{
        dto::EngineOwner, failure, flow030::FlowEffect030, start030::StartCapture030, Result,
    },
    source::{McpDeclarations, Snapshot},
    tasks::StreamTasks,
};
use futures::future::BoxFuture;
use serde_json::Value;
use sqlx::{Connection, SqlitePool};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
use tokio_util::sync::CancellationToken;

pub(crate) struct CallExecutor030 {
    pub config: HostContext,
    pub pool: SqlitePool,
    pub tasks: StreamTasks,
    pub owner: EngineOwner,
    pub transport: std::sync::Arc<dyn CallTransport030>,
}
pub(crate) struct StartedCall030 {
    pub attempt: CallAttempt030,
    pub cancel: CancellationToken,
    pub timeout: CancellationToken,
    pub request_id: String,
    pub result: tokio::sync::oneshot::Receiver<Result<Option<JoinedCall030>>>,
}
impl HostExecutor030 for CallExecutor030 {
    fn start(
        &self,
        app: HostState,
        inspection: NativeDispatchInspection030,
        effect: FlowEffect030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<Option<StartedCall030>>> {
        let transport = self.transport.clone();
        let (config, pool, tasks, owner) = (
            self.config.clone(),
            self.pool.clone(),
            self.tasks.clone(),
            self.owner.clone(),
        );
        Box::pin(async move {
            let host = app.clone();
            let authority = NativeCallAuthority030::capture(&host, &owner)
                .await?
                .with_harnesses(config.harnesses());
            let broker = host.start_lease().await?.call_data030()?;
            let attempt = calls::reserve_call030(&pool, &authority, &effect).await?;
            #[cfg(test)]
            host.flow030().operator_test_yield("call.reserved").await;
            match calls::prepare_call030(&pool, &authority, &broker, &attempt, &cancel).await? {
                calls::CallPreparation030::Ready => (),
                calls::CallPreparation030::Failed { .. } => return Ok(None),
                calls::CallPreparation030::Diagnostic { .. } => {
                    return Err(failure(
                        "UNCERTAIN",
                        "call",
                        "Call preparation has a diagnostic",
                    ))
                }
            }
            drop(authority);
            #[cfg(test)]
            host.flow030().operator_test_yield("call.claim").await;
            let claim =
                flow::claim_expected(host.flow030(), &host, &pool, &effect.identity, &effect.id)
                    .await?
                    .ok_or_else(|| failure("STALE_REFERENCE", "call", "Call Start changed"))?;
            if claim.effect() != &effect {
                return Err(failure("CORRELATION", "call", "Claimed Call Start differs"));
            }
            let request_id = claim.request_id();
            let (send, result) = tokio::sync::oneshot::channel();
            let timeout = CancellationToken::new();
            let machine_timeout = timeout.clone();
            let (owned_attempt, owned_cancel) = (attempt.clone(), cancel.clone());
            let (clock_ready, wait_clock) = tokio::sync::oneshot::channel();
            let remote_mcp_budget_ms = config.remote_mcp_tool_budget_ms();
            let worker_app = app.clone();
            let clock_pool = pool.clone();
            let clock_owner = owner.clone();
            claim
                .handoff_host(&tasks, async move {
                    let host = worker_app.clone();
                    let result = async {
                        let remote_mcp = wait_clock.await.map_err(|_| {
                            failure("INTERRUPTED", "clock", "Clock admission failed")
                        })?;
                        let authority = NativeCallAuthority030::capture(&host, &owner)
                            .await?
                            .with_harnesses(config.harnesses());
                        let control = Control {
                            stop: owned_cancel,
                            machine_timeout,
                        };
                        let prepared = prepared(&pool, &owned_attempt).await?;
                        // Keep approved configuration leases until the synchronous spawn.
                        let project_id = &inspection.capture.source.owner.project_id;
                        let (global, project) = lock_call_policy(&config, project_id).await?;
                        let grant =
                            CallPermission::new(&inspection.capture, CallTarget::of(&prepared))
                                .and_then(|permission| {
                                    let access = require_current_call_policy(
                                        &permission,
                                        &global,
                                        &project,
                                    )?;
                                    let grant = grant(
                                        config.root(),
                                        &inspection.capture,
                                        &prepared,
                                        access,
                                    )?;
                                    Ok((grant, permission))
                                });
                        #[cfg(test)]
                        host.flow030()
                            .operator_test_yield("call.before_launch")
                            .await;
                        let started = calls::launch_native030(
                            &pool,
                            &authority,
                            &owned_attempt,
                            &control,
                            || {
                                control
                                    .check()
                                    .and_then(|_| {
                                        grant.map_err(|e| {
                                            transport::CallError::new(&e.code, e.message)
                                        })
                                    })
                                    .and_then(|(grant, permission)| {
                                        transport.start(
                                            grant,
                                            prepared.clone(),
                                            inspection.capture.clone(),
                                            owned_attempt.clone(),
                                            control.clone(),
                                            CallRecovery {
                                                pool: pool.clone(),
                                                admission: host
                                                    .run_admission_lock(&owner.system_start_id),
                                                admit_tool: remote_tool_admission(
                                                    host.clone(),
                                                    pool.clone(),
                                                    owner.clone(),
                                                    owned_attempt.clone(),
                                                    config.clone(),
                                                    project_id.clone(),
                                                    permission,
                                                ),
                                            },
                                        )
                                    })
                            },
                        )
                        .await;
                        drop(project);
                        drop(global);
                        // A Stop can win the preparation/launch race. It authorizes no IO.
                        let end = match started {
                            Ok(Some(Ok(started))) => {
                                let end = started.await?;
                                #[cfg(test)]
                                host.flow030()
                                    .operator_test_yield("call.before_transport_end_record")
                                    .await;
                                let joined =
                                    JoinedCall030::from_native(owned_attempt, end, control);
                                // Only HTTP tools can resume from a raw receipt.
                                // Hash it before contending with Stop for admission.
                                let digest = match joined.end() {
                                    calls::protocol::CallEnd030::Returned {
                                        event: CallEvent030::ToolReturned { .. },
                                    } if remote_mcp => {
                                        Some(calls::protocol::joined_digest(&joined, &prepared)?)
                                    }
                                    _ => None,
                                };
                                let admission = host.run_admission_lock(
                                    &joined.attempt().identity().system_start_id,
                                );
                                let guard = admission.lock().await;
                                record_transport_end(&pool, &joined, digest).await?;
                                drop(guard);
                                #[cfg(test)]
                                host.flow030()
                                    .operator_test_yield("call.transport_joined")
                                    .await;
                                return Ok(Some(joined));
                            }
                            Ok(None) => crate::persistence::call_protocol030::CallEnd030::TimedOut,
                            Ok(Some(Err(_))) => {
                                crate::persistence::call_protocol030::CallEnd030::Returned {
                                    event: CallEvent030::StartFailed,
                                }
                            }
                            Err(error) if error.code == "STORAGE" => return Err(error),
                            Err(error) => {
                                if !control.stop.is_cancelled() {
                                    let state =
                                        flow::inspect_run(host.flow030(), &host, &pool, &owner)
                                            .await?
                                            .flow
                                            .state;
                                    let work = owned_attempt.work();
                                    // A branch Stop takes effect before the supervisor signals it.
                                    if !state.stopping
                                        && !state.activations.iter().any(|a| {
                                            a.id == work.activation_id
                                                && a.start_effect_id.as_ref()
                                                    == Some(&work.start_effect_id)
                                                && a.instance_id == work.agent_instance_id
                                                && a.stop_effect_id.is_some()
                                        })
                                    {
                                        return Err(error);
                                    }
                                }
                                let clock = host
                                    .flow030()
                                    .humans
                                    .broker(&host, &pool, owned_attempt.identity())
                                    .await?;
                                match calls::stop_before_launch030(
                                    &pool,
                                    &authority,
                                    &owned_attempt,
                                    Some((&host, &clock)),
                                )
                                .await?
                                {
                                    calls::CallSettlement030::Terminal { .. } => return Ok(None),
                                    calls::CallSettlement030::Diagnostic { .. } => {
                                        return Err(failure(
                                            "UNCERTAIN",
                                            "call",
                                            "Call completion has a diagnostic",
                                        ));
                                    }
                                }
                            }
                        };
                        let joined = JoinedCall030::from_native(owned_attempt, end, control);
                        Ok(Some(joined))
                    }
                    .await;
                    host.flow030().supervisors.wake(&owner.system_start_id);
                    let _ = send.send(result);
                    #[cfg(test)]
                    host.flow030()
                        .operator_test_yield("call.worker_finished")
                        .await;
                })
                .await?;
            #[cfg(test)]
            host.flow030()
                .operator_test_yield("call.clock_admission")
                .await;
            let admitted = async {
                let human = host
                    .flow030()
                    .humans
                    .broker(&host, &clock_pool, &effect.identity)
                    .await?;
                let _operation = human.operation.lock().await;
                let remote_mcp = human
                    .admit_call(&host, &effect.id, remote_mcp_budget_ms)
                    .await?;
                human.pump(&host, &CancellationToken::new()).await?;
                Ok::<_, crate::persistence::dto::EngineFailure>(remote_mcp)
            }
            .await;
            match admitted {
                Ok(remote_mcp) => {
                    let _ = clock_ready.send(remote_mcp);
                }
                Err(error) => {
                    // The handoff is durable but the worker never had permission to launch.
                    drop(clock_ready);
                    if !matches!(tasks.cancel_owned(&request_id).await, Ok(true)) {
                        return Err(failure(
                            "UNCERTAIN",
                            "call",
                            "Call ownership cleanup did not complete",
                        ));
                    }
                    if flow::inspect_run(host.flow030(), &host, &clock_pool, &clock_owner)
                        .await?
                        .flow
                        .state
                        .stopping
                    {
                        let authority =
                            NativeCallAuthority030::capture(&host, &clock_owner).await?;
                        match calls::stop_before_launch030(&clock_pool, &authority, &attempt, None)
                            .await?
                        {
                            calls::CallSettlement030::Terminal { .. } => return Ok(None),
                            _ => {
                                return Err(failure(
                                    "UNCERTAIN",
                                    "call",
                                    "Call completion has a diagnostic",
                                ))
                            }
                        }
                    }
                    return Err(error);
                }
            }
            Ok(Some(StartedCall030 {
                attempt,
                cancel,
                timeout,
                request_id,
                result,
            }))
        })
    }
}

async fn prepared(pool: &SqlitePool, attempt: &CallAttempt030) -> Result<PreparedCall030> {
    let raw: String = sqlx::query_scalar(
        "SELECT prepared_json FROM engine_flow030_calls WHERE call_id=? AND status='prepared'",
    )
    .bind(attempt.call_id())
    .fetch_one(pool)
    .await?;
    Ok(serde_json::from_str(&raw)?)
}

/// What a call step reaches, as written in the retained source.
#[derive(Clone, Copy)]
enum CallTarget<'a> {
    Command,
    Mcp { server: &'a str, tool: &'a str },
}

impl<'a> CallTarget<'a> {
    fn of(prepared: &'a PreparedCall030) -> Self {
        match prepared {
            PreparedCall030::Command { .. } => Self::Command,
            PreparedCall030::Mcp { server, tool, .. } => Self::Mcp { server, tool },
        }
    }
}

/// How the current policy admitted a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CallAccess {
    /// Every layer is the `workspace` preset over a writable project.
    Workspace,
    /// An exact rule admitted one remote MCP tool. It grants no local access.
    ExactRemoteMcp,
}

/// The captured side of a call's authority, reused for every live check.
struct CallPermission {
    captured: RequestedPermissions,
    writable: bool,
    /// Server and tool of a call to a declared HTTP server.
    remote: Option<(String, String)>,
}

impl CallPermission {
    fn new(capture: &StartCapture030, target: CallTarget<'_>) -> Result<Self> {
        let private: Value = serde_json::from_str(&capture.private_capture_json)?;
        let captured: Value = serde_json::from_str(
            private["callPermissionsJson"]
                .as_str()
                .ok_or_else(|| failure("PERMISSION", "call", "Call permissions missing"))?,
        )?;
        let permissions = serde_json::from_value(captured["agsdlHostPermissions"].clone())
            .map_err(|_| failure("PERMISSION", "call", "Call permissions are invalid"))?;
        let remote = match target {
            // A read-only project does not restrict a remote tool, but any
            // other run mode, such as planning, still refuses every call.
            CallTarget::Mcp { server, tool } if captured["mode"] == "Implement" => {
                let document = argentic_core::durable_json::value(&capture.authored_source)?;
                document["mcpServers"][server]["url"]
                    .is_string()
                    .then(|| (server.to_owned(), tool.to_owned()))
            }
            _ => None,
        };
        Ok(Self {
            captured: permissions,
            writable: !crate::tool_policy::agsdl_native_read_only(&captured),
            remote,
        })
    }
}

/// Admit a call against the captured host ceiling and both live ones.
///
/// Every layer must be the `workspace` preset over a writable project, or, for
/// a remote MCP tool only, each layer must grant that tool and at least one of
/// them must name it exactly.
fn require_current_call_policy(
    permission: &CallPermission,
    global: &HostPolicyLease,
    project: &ProjectPolicyLease,
) -> Result<CallAccess> {
    let layers = [
        &permission.captured,
        global.permissions(),
        &project.agsdl_host_permissions,
    ];
    let workspace = |layer: &RequestedPermissions| {
        matches!(layer, RequestedPermissions::Preset(Preset::Workspace))
    };
    if permission.writable && !project.tools.read_only && layers.iter().all(|l| workspace(l)) {
        return Ok(CallAccess::Workspace);
    }
    if let Some((server, tool)) = &permission.remote {
        let exact = |layer: &RequestedPermissions| {
            requested_allows_exact_mcp(layer, server, tool).unwrap_or(false)
        };
        if layers.iter().all(|l| workspace(l) || exact(l)) && layers.iter().any(|l| exact(l)) {
            return Ok(CallAccess::ExactRemoteMcp);
        }
    }
    Err(failure(
        "PERMISSION",
        "call",
        "Calls require host and project workspace permissions, or an exact rule for a remote MCP tool",
    ))
}

async fn lock_call_policy(
    config: &HostContext,
    project_id: &str,
) -> Result<(HostPolicyLease, ProjectPolicyLease)> {
    config
        .lock_ceiling_and_project(project_id)
        .await
        .map_err(|_| {
            failure(
                "PERMISSION",
                "call",
                "Host or project permissions unavailable",
            )
        })
}

pub(crate) fn qualify_restart(
    config: &HostContext,
    capture: &StartCapture030,
    policy: &(HostPolicyLease, ProjectPolicyLease),
) -> Result<()> {
    check_workspace(&captured_call_scope(capture)?)?;
    let document = argentic_core::durable_json::value(&capture.authored_source)?;
    let registry = argentic_core::durable_json::value(&capture.registry_json)?;
    let capabilities = registry["hostCapabilities"]
        .as_array()
        .ok_or_else(flow::refused)?;
    // No endpoint consent, secret lookup or transport is acquired here. The
    // native executor still obtains its grant for each new physical launch.
    if crate::engine::qualification::product_diagnostic030(
        &document,
        Some(&capture.compiled_plan_json),
        config.harnesses(),
    )
    .is_some()
    {
        return Err(flow::refused());
    }
    // Match Start qualification. Uninstantiated compositions contribute no
    // executable steps and require no transport capabilities.
    let plan: crate::persistence::flow030::FlowPlan030 =
        serde_json::from_str(&capture.compiled_plan_json)?;
    if !plan.steps.iter().any(|step| step.r#type == "call") {
        let permission = CallPermission::new(capture, CallTarget::Command)?;
        require_current_call_policy(&permission, &policy.0, &policy.1)?;
    }
    for step in &plan.steps {
        if step.r#type != "call" {
            continue;
        }
        let call = argentic_core::durable_json::value(&step.declaration_json)?;
        // Recovery can reach any step, so one refused target refuses the run.
        let target = match (call["mcp"]["server"].as_str(), call["mcp"]["tool"].as_str()) {
            (Some(server), Some(tool)) => CallTarget::Mcp { server, tool },
            _ => CallTarget::Command,
        };
        let permission = CallPermission::new(capture, target)?;
        require_current_call_policy(&permission, &policy.0, &policy.1)?;
        let required = if let Some(server) = call["mcp"]["server"].as_str() {
            let declaration = &document["mcpServers"][server];
            if let Some(url) = declaration["url"].as_str() {
                if config.mcp_http().is_none() || http::endpoint(url).is_err() {
                    return Err(flow::refused());
                }
            } else if !declaration["command"].is_array() || raw_mcp::require_stdio().is_err() {
                return Err(flow::refused());
            }
            "call.mcp"
        } else {
            "call.command"
        };
        let mut matching = capabilities.iter().filter(|c| c["name"] == required);
        if !matching.next().is_some_and(|c| c["support"] == "native") || matching.next().is_some() {
            return Err(flow::refused());
        }
    }
    Ok(())
}

/// Calls have no agent permissions to borrow. [CallPermission] holds the
/// captured host ceiling that must admit them.
fn captured_call_scope(capture: &StartCapture030) -> Result<Value> {
    let private: Value = serde_json::from_str(&capture.private_capture_json)?;
    Ok(serde_json::from_str(
        private["callScopeJson"]
            .as_str()
            .ok_or_else(|| failure("PERMISSION", "call", "Call scope missing"))?,
    )?)
}

fn grant(
    data: &Path,
    capture: &StartCapture030,
    prepared: &PreparedCall030,
    access: CallAccess,
) -> Result<CommandGrant> {
    let scope = captured_call_scope(capture)?;
    let mcp = match prepared {
        PreparedCall030::Mcp { server, .. } => Some(server.as_str()),
        PreparedCall030::Command { .. } => None,
    };
    workspace_grant(data, capture, &scope, mcp, access == CallAccess::Workspace)
}

pub(crate) fn agent_mcp_grant(
    config: &HostContext,
    capture: &StartCapture030,
    scope: &Value,
    server: &str,
    read_only: bool,
) -> Result<CommandGrant> {
    workspace_grant(config.root(), capture, scope, Some(server), !read_only)
}

fn check_workspace(scope: &Value) -> Result<PathBuf> {
    let root = PathBuf::from(
        scope["root"]
            .as_str()
            .ok_or_else(|| failure("PERMISSION", "call", "Workspace missing"))?,
    );
    let canonical = root
        .canonicalize()
        .map_err(|_| failure("PERMISSION", "call", "Workspace unavailable"))?;
    let identity = crate::content_io::admitted::workspace_root_identity(&canonical)
        .map_err(|_| failure("PERMISSION", "call", "Workspace identity unavailable"))?
        .observation_key()
        .ok_or_else(|| failure("PERMISSION", "call", "Workspace identity unavailable"))?;
    if canonical != root || scope["rootIdentity"] != identity {
        return Err(failure(
            "PERMISSION",
            "call",
            "Workspace changed since capture",
        ));
    }
    Ok(root)
}

fn workspace_grant(
    data: &Path,
    capture: &StartCapture030,
    scope: &Value,
    mcp: Option<&str>,
    writable: bool,
) -> Result<CommandGrant> {
    let root = check_workspace(scope)?;
    let mut read = vec![PathScope::Subtree(root.clone())];
    let mut write = Vec::new();
    if writable {
        write.push(PathScope::Subtree(root.clone()));
    }
    let mut block = Vec::new();
    if let Some(server) = mcp {
        if let Some(project) = RetainedMcp::open(data, capture, scope, server)? {
            if root.starts_with(&project.snapshot.root) || project.snapshot.root.starts_with(&root)
            {
                return Err(failure(
                    "PERMISSION",
                    "call",
                    "Workspace overlaps the retained project",
                ));
            }
            for (name, path) in project.files {
                project.snapshot.verify_member(&name)?;
                read.push(PathScope::Literal(path.clone()));
                read.extend(
                    path.ancestors()
                        .skip(1)
                        .take_while(|path| path.starts_with(&project.snapshot.root))
                        .map(|path| PathScope::Literal(path.to_owned())),
                );
            }
            block.push(PathScope::Subtree(project.snapshot.root));
        }
    }
    // Explicit native runtime dependencies. User home and application profiles
    // are outside these roots; the environment inherits no credentials.
    if cfg!(unix) {
        read.insert(0, PathScope::Literal(PathBuf::from("/")));
        for path in [
            "/bin",
            "/usr/bin",
            "/usr/lib",
            "/System/Library",
            "/private/var/select",
        ] {
            if Path::new(path).exists() {
                read.push(PathScope::Subtree(Path::new(path).canonicalize().map_err(
                    |_| failure("PERMISSION", "call", "Runtime directory unavailable"),
                )?));
            }
        }
        read.push(PathScope::Literal(PathBuf::from("/dev/null")));
        write.push(PathScope::Literal(PathBuf::from("/dev/null")));
    }
    let sandbox = SandboxPolicy::from_authorized_ceilings(
        capture.source.source_sha256.clone(),
        &[OsCeiling {
            read: FileAccess {
                allow: read,
                block: vec![],
            },
            write: FileAccess {
                allow: write,
                block,
            },
            network: false,
        }],
    )
    .map_err(|message| failure("HOST_CAPABILITY", "call", &message))?;
    Ok(CommandGrant {
        workspace: root,
        environment: BTreeMap::from([("PATH".into(), "/usr/bin:/bin".into())]),
        sandbox,
    })
}

fn remote_tool_admission(
    host: HostState,
    pool: SqlitePool,
    owner: EngineOwner,
    attempt: CallAttempt030,
    config: HostContext,
    project_id: String,
    permission: CallPermission,
) -> raw_mcp::ToolAdmission {
    let permission = std::sync::Arc::new(permission);
    std::sync::Arc::new(move |identity| {
        let (host, pool, owner, attempt, config, project_id, permission) = (
            host.clone(),
            pool.clone(),
            owner.clone(),
            attempt.clone(),
            config.clone(),
            project_id.clone(),
            permission.clone(),
        );
        Box::pin(async move {
            let admit = async {
                let authority = NativeCallAuthority030::capture(&host, &owner).await?;
                let policy = lock_call_policy(&config, &project_id).await?;
                require_current_call_policy(&permission, &policy.0, &policy.1)?;
                let gate = host
                    .run_admission_lock(&owner.system_start_id)
                    .lock_owned()
                    .await;
                let mut db = pool.acquire().await?;
                let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
                crate::persistence::call_protocol030::admit_remote_tool_tx(
                    &mut tx, &authority, &attempt,
                )
                .await?;
                if let Some(identity) = identity {
                    record_executor_tx(
                        &mut tx,
                        &attempt,
                        serde_json::json!({"kind":"mcpHttp","identity":identity}),
                    )
                    .await?;
                }
                tx.commit().await?;
                let guard: Box<dyn Send> = Box::new((gate, policy));
                Ok::<_, crate::persistence::dto::EngineFailure>(guard)
            };
            admit
                .await
                .map_err(|e| transport::CallError::new(&e.code, e.message))
        })
    })
}

pub(super) async fn record_executor_tx(
    tx: &mut sqlx::SqliteConnection,
    attempt: &CallAttempt030,
    executor: Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO engine_flow030_call_recovery(call_id,executor_json) VALUES(?,?)
         ON CONFLICT(call_id) DO UPDATE SET executor_json=excluded.executor_json
         WHERE physical_end IS NULL",
    )
    .bind(attempt.call_id())
    .bind(executor.to_string())
    .execute(tx)
    .await?;
    Ok(())
}

pub(crate) struct CallRecovery {
    pub pool: SqlitePool,
    admission: std::sync::Arc<tokio::sync::Mutex<()>>,
    pub admit_tool: raw_mcp::ToolAdmission,
}

impl CallRecovery {
    pub(crate) async fn record_local(
        &self,
        attempt: &CallAttempt030,
        identity: Value,
    ) -> Result<()> {
        let _admission = self.admission.lock().await;
        let mut db = self.pool.acquire().await?;
        sqlx::query("PRAGMA synchronous=FULL")
            .execute(&mut *db)
            .await?;
        let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
        record_executor_tx(
            &mut tx,
            attempt,
            serde_json::json!({"kind":"localProcess","identity":identity}),
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn record_transport_end(
    pool: &SqlitePool,
    joined: &JoinedCall030,
    digest: Option<String>,
) -> Result<()> {
    // Bind the later raw receipt to the native join before handing it to the
    // supervisor. A join alone still carries no recoverable result.
    let mut db = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous=FULL")
        .execute(&mut *db)
        .await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    let executor: Option<Option<String>> = sqlx::query_scalar(
        "INSERT INTO engine_flow030_call_recovery(call_id,physical_end) VALUES(?,'transportJoined')
         ON CONFLICT(call_id) DO UPDATE SET physical_end=excluded.physical_end,
             executor_json=CASE WHEN executor_json ->> '$.kind'='mcpHttp' AND ?2 IS NOT NULL
                 THEN json_set(json_remove(executor_json,'$.identity.sessionId'),'$.receivedSha256',?2)
                 ELSE json_remove(executor_json,'$.identity.sessionId') END
         WHERE physical_end IS NULL
         RETURNING executor_json",
    )
    .bind(joined.attempt().call_id())
    .bind(digest)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    #[cfg(target_os = "linux")]
    if let Some(executor) = executor.flatten() {
        crate::persistence::call_protocol030::clean_reap_witness(&executor);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = executor;
    Ok(())
}

/// start is synchronous under native admission. The future owns every resource
/// it starts and returns only after physical cleanup, even on cancellation.
pub(crate) trait CallTransport030: Send + Sync {
    fn start(
        &self,
        grant: CommandGrant,
        prepared: PreparedCall030,
        capture: StartCapture030,
        attempt: CallAttempt030,
        control: Control,
        recovery: CallRecovery,
    ) -> transport::Result<
        BoxFuture<'static, Result<crate::persistence::call_protocol030::CallEnd030>>,
    >;
}
pub(crate) struct NativeCallTransport030 {
    pub config: HostContext,
    pub humans: Option<std::sync::Arc<dyn transport::HostPort>>,
}
impl CallTransport030 for NativeCallTransport030 {
    fn start(
        &self,
        grant: CommandGrant,
        prepared: PreparedCall030,
        capture: StartCapture030,
        attempt: CallAttempt030,
        control: Control,
        recovery: CallRecovery,
    ) -> transport::Result<
        BoxFuture<'static, Result<crate::persistence::call_protocol030::CallEnd030>>,
    > {
        let private = argentic_core::durable_json::value(attempt.declaration_json())
            .map_err(|_| transport::CallError::transport("Invalid retained Call declaration"))?
            ["mcp"]["requestSecret"]
            == true;
        if private && !matches!(&prepared, PreparedCall030::Mcp { .. }) {
            return Err(transport::CallError::new(
                "MCP_PRIVATE_ENDPOINT",
                "Private MCP requires HTTPS",
            ));
        }
        #[cfg_attr(not(target_os = "linux"), allow(unused_mut))]
        let mut started = start_transport(
            &self.config,
            grant,
            &prepared,
            &capture,
            attempt.call_id(),
            private,
        )?;
        let humans = self
            .humans
            .clone()
            .unwrap_or_else(|| std::sync::Arc::new(NoHuman));
        Ok(Box::pin(async move {
            if let Some(identity) = started.local_identity() {
                if let Err(error) = recovery.record_local(&attempt, identity).await {
                    started.join_after_record_error().await?;
                    return Err(error);
                }
                #[cfg(target_os = "linux")]
                if let StartedTransport::Command(process, _) = &mut started {
                    // The recovery row now owns cleanup. Dropping the child must
                    // leave the witness available until the end proof commits.
                    process.retain_reap_witness();
                }
            }
            if private {
                let (
                    StartedTransport::RemoteMcp(remote),
                    PreparedCall030::Mcp {
                        tool,
                        arguments_json,
                        ..
                    },
                ) = (started, &prepared)
                else {
                    return Err(failure(
                        "MCP_PRIVATE_ENDPOINT",
                        "call",
                        "Private MCP requires HTTPS",
                    ));
                };
                return crate::engine::mcp_private::run(
                    *remote,
                    tool,
                    arguments_json,
                    &attempt,
                    &control,
                    recovery.pool,
                    recovery.admit_tool,
                )
                .await;
            }
            run_transport(
                started,
                &prepared,
                &attempt,
                &control,
                humans,
                recovery.admit_tool,
            )
            .await
        }))
    }
}

pub(crate) enum StartedTransport {
    Command(
        Box<crate::process::ContainedBackgroundProcess>,
        Box<SandboxPolicy>,
    ),
    Mcp(Box<raw_mcp::Session>),
    RemoteMcp(Box<RemoteMcp>),
}
impl StartedTransport {
    fn local_identity(&self) -> Option<Value> {
        match self {
            Self::Command(process, _) => Some(process.recovery_identity()),
            Self::Mcp(session) => session.local_recovery_identity(),
            Self::RemoteMcp(_) => None,
        }
    }

    async fn join_after_record_error(self) -> Result<()> {
        let joined = match self {
            Self::Command(mut process, _) => process.terminate_bounded().await.is_ok(),
            Self::Mcp(session) => session.shutdown(false).await.1.is_none(),
            Self::RemoteMcp(_) => unreachable!("only started local processes record an identity"),
        };
        if !joined {
            return Err(failure(
                "UNCERTAIN",
                "call",
                "Failed to join local Call after a storage error",
            ));
        }
        Ok(())
    }
}

fn start_transport(
    config: &HostContext,
    grant: CommandGrant,
    prepared: &PreparedCall030,
    capture: &StartCapture030,
    containment_id: &str,
    private: bool,
) -> transport::Result<StartedTransport> {
    match prepared {
        PreparedCall030::Command { command, .. } => {
            let program = Path::new("/bin/sh");
            let args = ["-c".into(), command.clone()];
            #[cfg(all(test, target_os = "linux"))]
            let fixture = tests::call_bwrap_fixture(&grant, program, &args);
            #[cfg(not(all(test, target_os = "linux")))]
            let fixture = None;
            let command = match fixture {
                Some(command) => command,
                None => grant
                    .sandbox
                    .command(program, &args, &grant.workspace, &grant.environment)
                    .map_err(transport::CallError::transport)?,
            };
            #[cfg(target_os = "linux")]
            let child = match config.private_data_root() {
                Some(root) => crate::process::ContainedBackgroundProcess::spawn_with_reap_witness(
                    command,
                    root,
                    &grant.sandbox,
                    containment_id,
                ),
                None => crate::process::ContainedBackgroundProcess::spawn_attributed(
                    command,
                    containment_id,
                ),
            };
            #[cfg(not(target_os = "linux"))]
            let child = crate::process::ContainedBackgroundProcess::spawn_attributed(
                command,
                containment_id,
            );
            let child = child.map_err(|e| transport::CallError::transport(e.to_string()))?;
            Ok(StartedTransport::Command(
                Box::new(child),
                Box::new(grant.sandbox),
            ))
        }
        PreparedCall030::Mcp { server, .. } => {
            let document: Value = argentic_core::durable_json::value(&capture.authored_source)
                .map_err(|_| transport::CallError::transport("MCP document is invalid"))?;
            if let Some(url) = document["mcpServers"][server]["url"].as_str() {
                let remote = remote_mcp(config, capture, server, url)?;
                Ok(StartedTransport::RemoteMcp(Box::new(remote)))
            } else {
                if private {
                    return Err(transport::CallError::new(
                        "MCP_PRIVATE_ENDPOINT",
                        "Private MCP requires HTTPS",
                    ));
                }
                raw_mcp::require_stdio()?;
                raw_mcp::start_attributed(
                    mcp_server(config, grant, capture, server)?,
                    Some(containment_id),
                )
                .map(|session| StartedTransport::Mcp(Box::new(session)))
            }
        }
    }
}

struct RetainedMcp {
    snapshot: Snapshot,
    files: BTreeMap<String, PathBuf>,
    names: Vec<String>,
}

impl RetainedMcp {
    fn open(
        data: &Path,
        capture: &StartCapture030,
        scope: &Value,
        server: &str,
    ) -> Result<Option<Self>> {
        let Some(snapshot) = Snapshot::from_capture(data, capture)? else {
            return Ok(None);
        };
        let mut declarations: McpDeclarations = serde_json::from_value(scope["projectMcp"].clone())
            .map_err(|_| {
                failure(
                    "CORRELATION",
                    "projectSnapshot",
                    "Retain and bind the project MCP declarations before Start",
                )
            })?;
        let mut files = BTreeMap::new();
        for name in declarations.files.remove(server).unwrap_or_default() {
            files.insert(name.clone(), snapshot.root.join(name));
        }
        Ok(Some(Self {
            snapshot,
            files,
            names: declarations.secrets.remove(server).unwrap_or_default(),
        }))
    }

    fn file(&self, argument: &str) -> Option<&Path> {
        if argument.contains('\\') {
            return None;
        }
        let mut parts = Vec::new();
        for part in Path::new(argument).components() {
            match part {
                std::path::Component::Normal(part) => parts.push(part.to_str()?),
                std::path::Component::CurDir => (),
                std::path::Component::ParentDir => {
                    parts.pop()?;
                }
                _ => return None,
            }
        }
        self.files.get(&parts.join("/")).map(PathBuf::as_path)
    }
}

fn retained_mcp(
    config: &HostContext,
    capture: &StartCapture030,
    server: &str,
) -> transport::Result<Option<RetainedMcp>> {
    let private: Value = serde_json::from_str(&capture.private_capture_json)
        .map_err(|_| transport::CallError::transport("MCP capture is invalid"))?;
    let scope: Value = serde_json::from_str(private["callScopeJson"].as_str().unwrap_or(""))
        .map_err(|_| transport::CallError::transport("MCP scope is invalid"))?;
    RetainedMcp::open(config.root(), capture, &scope, server)
        .map_err(|error| transport::CallError::new(&error.code, error.message))
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub(crate) fn stage_linux_mcp_assets(
    config: &HostContext,
    capture: &StartCapture030,
    server: &str,
    parent: Option<&Path>,
) -> transport::Result<Option<(tempfile::TempDir, PathBuf)>> {
    use std::os::unix::fs::PermissionsExt;
    let Some(project) = retained_mcp(config, capture, server)? else {
        return Ok(None);
    };
    let failed = |error: std::io::Error| {
        if matches!(error.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT)) {
            let limit = argentic_harness::tools::ResourceError::WorkStagingLimit;
            transport::CallError::new(limit.code(), limit.to_string())
        } else {
            transport::CallError::transport("Cannot stage retained MCP assets")
        }
    };
    let directory = match parent {
        Some(parent) => tempfile::tempdir_in(parent),
        None => tempfile::tempdir(),
    }
    .map_err(failed)?;
    for (name, path) in &project.files {
        project
            .snapshot
            .verify_member(name)
            .map_err(|error| transport::CallError::new(&error.code, error.message))?;
        let destination = directory.path().join(name);
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent).map_err(failed)?;
        }
        // The retained tree is immutable and owner-controlled through spawn.
        std::fs::copy(path, &destination).map_err(failed)?;
        let mode = if project.snapshot.executable(path) {
            0o500
        } else {
            0o400
        };
        std::fs::set_permissions(destination, std::fs::Permissions::from_mode(mode))
            .map_err(failed)?;
    }
    Ok(Some((directory, project.snapshot.root)))
}

pub(crate) fn remote_mcp(
    config: &HostContext,
    capture: &StartCapture030,
    server: &str,
    url: &str,
) -> transport::Result<RemoteMcp> {
    Ok(RemoteMcp {
        config: config.clone(),
        source: capture.source.clone(),
        server: server.to_owned(),
        url: http::endpoint(url)?,
        names: retained_mcp(config, capture, server)?
            .map(|project| project.names)
            .unwrap_or_default(),
    })
}

pub(crate) fn server_secrets(
    config: &HostContext,
    source: &crate::persistence::dto::EngineSourceRevision,
    server: &str,
    names: &[String],
) -> transport::Result<BTreeMap<String, String>> {
    if names.is_empty() {
        return Ok(BTreeMap::new());
    }
    if names
        .iter()
        .any(|name| crate::source::mcp_secret_is_reserved(name))
    {
        return Err(transport::CallError::new(
            "MCP_SECRET_RESERVED",
            "MCP secret name is reserved by the launcher",
        ));
    }
    let unavailable = || {
        transport::CallError::new(
            "MCP_SECRETS_UNAVAILABLE",
            "MCP server secrets are unavailable",
        )
    };
    let secrets = config
        .mcp_secrets(source, server, names)
        .ok_or_else(unavailable)?;
    if secrets.len() != names.len()
        || names.iter().any(|name| !secrets.contains_key(name))
        || secrets.values().any(|value| value.as_bytes().contains(&0))
    {
        return Err(unavailable());
    }
    Ok(secrets)
}

pub(crate) fn mcp_server(
    config: &HostContext,
    mut grant: CommandGrant,
    capture: &StartCapture030,
    server: &str,
) -> transport::Result<raw_mcp::CapturedServer> {
    let project = retained_mcp(config, capture, server)?;
    let document: Value = argentic_core::durable_json::value(&capture.authored_source)
        .map_err(|e| transport::CallError::transport(e.to_string()))?;
    let command = document["mcpServers"][server]["command"]
        .as_array()
        .ok_or_else(|| {
            transport::CallError::transport("Only local stdio MCP servers are supported")
        })?;
    let program = command
        .first()
        .and_then(Value::as_str)
        .ok_or_else(|| transport::CallError::transport("MCP program missing"))?;
    let program = if let Some(project) = &project {
        if let Some(path) = project.file(program) {
            if !project.snapshot.executable(path) {
                return Err(transport::CallError::transport(
                    "Retained MCP program is not executable",
                ));
            }
            if !project
                .snapshot
                .allows_shebang(path)
                .map_err(|error| transport::CallError::new(&error.code, error.message))?
            {
                return Err(transport::CallError::transport(
                    "Retained MCP program requires an absolute shebang interpreter",
                ));
            }
            path.to_owned()
        } else if matches!(program, "sh" | "/bin/sh")
            && command
                .get(1)
                .and_then(Value::as_str)
                .and_then(|script| project.file(script))
                .is_some()
        {
            // The system shell may interpret only a declared retained script.
            PathBuf::from("/bin/sh")
        } else {
            return Err(transport::CallError::transport(
                "Project MCP requires a retained executable or /bin/sh with a declared script",
            ));
        }
    } else if Path::new(program).is_absolute() {
        PathBuf::from(program)
    } else if program.contains('/') {
        grant.workspace.join(program)
    } else {
        ["/usr/bin", "/bin"]
            .iter()
            .map(|dir| Path::new(dir).join(program))
            .find(|path| path.is_file())
            .ok_or_else(|| {
                transport::CallError::transport("MCP executable not found in the confined PATH")
            })?
    };
    let arguments = command
        .iter()
        .skip(1)
        .map(|v| {
            v.as_str()
                .ok_or_else(|| transport::CallError::transport("MCP argument is not text"))
                .and_then(|argument| {
                    match project.as_ref().and_then(|project| project.file(argument)) {
                        Some(path) => path.to_str().map(str::to_owned).ok_or_else(|| {
                            transport::CallError::transport("MCP asset path is not UTF-8")
                        }),
                        None => Ok(argument.to_owned()),
                    }
                })
        })
        .collect::<transport::Result<Vec<_>>>()?;
    let mut secret_values = Vec::new();
    if let Some(project) = project.filter(|project| !project.names.is_empty()) {
        if project
            .names
            .iter()
            .any(|name| grant.environment.contains_key(name))
        {
            return Err(transport::CallError::new(
                "MCP_SECRET_RESERVED",
                "MCP secret name is reserved by the launcher",
            ));
        }
        let secrets = server_secrets(config, &capture.source, server, &project.names)?;
        secret_values.extend(secrets.values().filter(|value| !value.is_empty()).cloned());
        grant.environment.extend(secrets);
    }
    Ok(raw_mcp::CapturedServer {
        document_name: server.to_owned(),
        capture_digest: capture.source.source_sha256.clone(),
        protocol: raw_mcp::Protocol::Legacy,
        transport: raw_mcp::ServerTransport::Stdio(raw_mcp::StdioServer {
            program,
            arguments,
            grant,
            secret_values,
        }),
    })
}
pub(crate) async fn run_transport(
    started: StartedTransport,
    prepared: &PreparedCall030,
    attempt: &CallAttempt030,
    control: &Control,
    humans: std::sync::Arc<dyn transport::HostPort>,
    admit_tool: raw_mcp::ToolAdmission,
) -> Result<crate::persistence::call_protocol030::CallEnd030> {
    use crate::persistence::call_protocol030::CallEnd030;
    let started = match started {
        StartedTransport::RemoteMcp(remote) => match remote.start(control).await {
            Ok(mut session) => {
                session.set_tool_admission(admit_tool);
                session.set_tool_request_scope(attempt.call_id());
                StartedTransport::Mcp(Box::new(session))
            }
            Err(_) if control.stop.is_cancelled() => return Ok(CallEnd030::Stopped),
            Err(_) => {
                return Ok(CallEnd030::Returned {
                    event: CallEvent030::StartFailed,
                })
            }
        },
        other => other,
    };
    let (event, call_failure, evidence) = match started {
        StartedTransport::RemoteMcp(_) => unreachable!(),
        StartedTransport::Command(child, policy) => {
            let (receipt, failure, evidence) =
                transport::run_command(*child, &policy, control, None).await;
            let event = receipt.map(|r| CallEvent030::CommandReceipt {
                stdout: r.stdout,
                stderr: r.stderr,
                exit_code: r.exit_code_json.parse().unwrap_or(1),
            });
            (event, failure, evidence)
        }
        StartedTransport::Mcp(mut session) => {
            let PreparedCall030::Mcp {
                tool,
                arguments_json,
                ..
            } = prepared
            else {
                unreachable!()
            };
            let identity = transport::CallIdentity {
                system_id: attempt.identity().system_start_id.clone(),
                run_id: attempt.identity().flow_invocation_id.clone(),
                group_id: String::new(),
                work_id: attempt.work().activation_id.clone(),
                epoch: attempt.generation().into(),
                effect_id: attempt.effect().id.clone(),
                provider_attempt_id: None,
                native_call_id: attempt.call_id().into(),
            };
            let result = session
                .call(tool, arguments_json, humans, &identity, control)
                .await;
            let tool_in_flight = session.tool_in_flight();
            let (mut evidence, cleanup) = session.shutdown(result.is_ok()).await;
            if let PhysicalEvidence::Remote {
                termination_proven, ..
            } = &mut evidence
            {
                *termination_proven = !tool_in_flight && cleanup.is_none();
            }
            match result {
                Ok(r) => (
                    Some(CallEvent030::ToolReturned {
                        is_error: r.is_error,
                        text: r.text,
                        structured_content_json: r.structured_content_json,
                    }),
                    cleanup,
                    evidence,
                ),
                Err(error) if error.code == "STORAGE" => {
                    return Err(failure("STORAGE", "call", &error.detail));
                }
                Err(error) => (None, cleanup.or(Some(error)), evidence),
            }
        }
    };
    if !matches!(
        evidence,
        PhysicalEvidence::Local {
            leader_reaped: true,
            tree_termination_succeeded: true,
            streams_joined: true,
            ..
        } | PhysicalEvidence::Remote {
            response_received: true,
            ..
        } | PhysicalEvidence::Remote {
            termination_proven: true,
            ..
        }
    ) {
        let code = if matches!(evidence, PhysicalEvidence::Remote { .. }) {
            "MCP_TERMINATION_UNCERTAIN"
        } else {
            "UNCERTAIN"
        };
        return Err(failure(
            code,
            "call",
            "Call termination could not be confirmed",
        ));
    }
    if control.stop.is_cancelled() {
        return Ok(CallEnd030::Stopped);
    }
    Ok(CallEnd030::Returned {
        event: if call_failure
            .as_ref()
            .is_some_and(|error| error.code == "OUTPUT_INVALID")
            && matches!(prepared, PreparedCall030::Command { .. })
        {
            CallEvent030::OutputInvalid
        } else if call_failure.is_some() {
            CallEvent030::StartFailed
        } else {
            event.unwrap_or(CallEvent030::StartFailed)
        },
    })
}

// The transport's human callbacks fail explicitly until lot 3.2. No implicit
// approval/decline, fixed watchdog or historical work protocol is introduced.
pub(crate) struct NoHuman;
#[async_trait::async_trait]
impl transport::HostPort for NoHuman {
    fn supports_human_requests(&self) -> bool {
        false
    }
    #[cfg(test)]
    async fn claim(&self, _: &transport::CallRequest) -> transport::Result<transport::ClaimedCall> {
        Err(no_human())
    }
    #[cfg(test)]
    fn launch_gate(&self) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        std::sync::Arc::new(tokio::sync::Mutex::new(()))
    }
    #[cfg(test)]
    async fn authorize_launch(
        &self,
        _: &transport::CallRequest,
        _: &str,
    ) -> transport::Result<transport::LaunchGrant> {
        Err(no_human())
    }
    #[cfg(test)]
    async fn finish(&self, _: &str, _: &transport::Completion) -> transport::Result<()> {
        Err(no_human())
    }
    async fn human_open(
        &self,
        _: &transport::CallIdentity,
        _: &str,
        _: &str,
    ) -> transport::Result<transport::HumanTicket> {
        Err(no_human())
    }
    async fn human_answer(&self, _: &str) -> transport::Result<transport::HumanReply> {
        Err(no_human())
    }
    async fn human_close(&self, _: &str, _: &transport::Result<String>) -> transport::Result<()> {
        Err(no_human())
    }
}
fn no_human() -> transport::CallError {
    transport::CallError::new(
        "HOST_CAPABILITY",
        "MCP human requests are not supported in this run",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // Exercise the real transport and reaper on Linux without enabling Linux
    // Command Calls in production. The crash fixture runs in its own test binary.
    #[cfg(target_os = "linux")]
    pub(super) fn call_bwrap_fixture(
        grant: &CommandGrant,
        program: &Path,
        args: &[String],
    ) -> Option<tokio::process::Command> {
        let bwrap = std::env::var_os("ARGENTIC_CALL_STOP_BWRAP")?;
        let mut command = crate::process::background_tokio_command(bwrap);
        command
            .env_clear()
            .args([
                "--unshare-user",
                "--unshare-net",
                "--unshare-ipc",
                "--unshare-uts",
            ])
            .args(["--ro-bind", "/usr", "/usr", "--ro-bind", "/bin", "/bin"])
            .args([
                "--ro-bind",
                "/lib",
                "/lib",
                "--ro-bind-try",
                "/lib64",
                "/lib64",
            ])
            .args(["--dev", "/dev", "--proc", "/proc", "--bind"])
            .arg(&grant.workspace)
            .args([
                "/workspace",
                "--chdir",
                "/workspace",
                "--setenv",
                "PATH",
                "/usr/bin:/bin",
            ])
            .args([
                "/bin/sh",
                "-c",
                "printf 'MACRO_SEATBELT_STARTED_V1\n'; exec \"$@\"",
                "fixture",
            ])
            .arg(program)
            .args(args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        Some(command)
    }

    fn permission(captured: serde_json::Value, target: CallTarget<'_>) -> CallPermission {
        permission_in("Implement", captured, target)
    }

    fn permission_in(
        mode: &str,
        captured: serde_json::Value,
        target: CallTarget<'_>,
    ) -> CallPermission {
        let mut permissions = crate::test_context::captured_permissions();
        permissions["mode"] = mode.into();
        permissions["agsdlHostPermissions"] = captured;
        let capture = serde_json::from_value(serde_json::json!({
            "identity":{"systemStartId":"s","flowInvocationId":"f","snapshotId":"n","epoch":"e"},
            "source":{"owner":{"projectId":"project","planId":"p","branch":"b"},
                "revision":"1","sourceSha256":"0"},
            "versions":{"snapshot":"s","contract":"c","compiler":"c","runtime":"r",
                "registry":"r","profile":"p"},
            "authoredSource":r#"{"mcpServers":{"docs":{"url":"https://docs.example/mcp"},
                "local":{"command":["/bin/server"]}}}"#,
            "compiledPlanJson":"{}","registryJson":"{}",
            "privateCaptureJson":serde_json::json!({
                "callPermissionsJson":permissions.to_string()}).to_string(),
        }))
        .unwrap();
        CallPermission::new(&capture, target).unwrap()
    }

    const SEARCH: CallTarget<'static> = CallTarget::Mcp {
        server: "docs",
        tool: "search",
    };

    fn rules(preset: &str, rules: serde_json::Value) -> serde_json::Value {
        serde_json::json!({"preset":preset,"rules":rules})
    }

    /// Apply one policy to the captured, host and project layers.
    async fn admit(
        layers: [serde_json::Value; 3],
        read_only: bool,
        target: CallTarget<'_>,
    ) -> Option<CallAccess> {
        let root = tempfile::tempdir().unwrap();
        let (config, policy) = crate::test_context::context_with_policy(root.path().to_owned());
        let [captured, host, project] = layers;
        policy
            .set_ceiling(serde_json::from_value(host).unwrap())
            .await;
        policy
            .set_project(serde_json::from_value(project).unwrap())
            .await;
        policy.set_project_read_only(read_only);
        let (global, project) = lock_call_policy(&config, "project").await.unwrap();
        require_current_call_policy(&permission(captured, target), &global, &project).ok()
    }

    #[tokio::test]
    async fn exact_remote_mcp_rule_is_required_through_every_ceiling() {
        use serde_json::json;
        let exact = rules(
            "read-only",
            json!([{"action":"mcp","match":"docs/search","effect":"allow"}]),
        );
        let same = |layer: &serde_json::Value| [layer.clone(), layer.clone(), layer.clone()];
        let granted = Some(CallAccess::ExactRemoteMcp);
        assert_eq!(admit(same(&exact), true, SEARCH).await, granted);
        assert_eq!(admit(same(&exact), false, SEARCH).await, granted);
        // A broader workspace layer keeps its rights under an exact layer.
        for at in 0..3 {
            let mut layers = same(&json!("workspace"));
            layers[at] = exact.clone();
            assert_eq!(admit(layers, true, SEARCH).await, granted, "{at}");
        }

        for target in [
            CallTarget::Command,
            CallTarget::Mcp {
                server: "docs",
                tool: "write",
            },
            CallTarget::Mcp {
                server: "other",
                tool: "search",
            },
        ] {
            assert_eq!(admit(same(&exact), false, target).await, None);
        }
        // A local server never uses the exact rule, even when one names it.
        let local = rules(
            "workspace",
            json!([{"action":"mcp","match":"local/search","effect":"allow"}]),
        );
        let target = CallTarget::Mcp {
            server: "local",
            tool: "search",
        };
        assert_eq!(admit(same(&local), false, target).await, None);

        let allow = json!({"action":"mcp","match":"docs/search","effect":"allow"});
        let refused = [
            json!("read-only"),
            json!("full"),
            rules("workspace", json!([])),
            rules("workspace", json!([{"action":"mcp","effect":"allow"}])),
            rules(
                "read-only",
                json!([{"action":"mcp","match":"docs","effect":"allow"}]),
            ),
            rules(
                "read-only",
                json!([{"action":"mcp","match":"docs/*","effect":"allow"}]),
            ),
            rules(
                "read-only",
                json!([{"action":"mcp","match":"docs/search","effect":"ask"}]),
            ),
            rules(
                "read-only",
                json!([{"action":"network","match":"docs/search","effect":"allow"}]),
            ),
            rules(
                "read-only",
                json!([allow, {"action":"mcp","match":"docs/*","effect":"deny"}]),
            ),
            rules(
                "read-only",
                json!([{"action":"mcp","match":"docs","effect":"ask"}, allow]),
            ),
            rules(
                "read-only",
                json!([{"action":"mcp","effect":"deny"}, allow]),
            ),
            rules(
                "read-only",
                json!([allow, {"action":"mcp","match":"","effect":"allow"}]),
            ),
        ];
        for layer in refused {
            for at in 0..3 {
                let mut layers = same(&exact);
                layers[at] = layer.clone();
                assert_eq!(admit(layers, false, SEARCH).await, None, "{at}: {layer}");
            }
        }
    }

    #[tokio::test]
    async fn workspace_calls_keep_requiring_a_writable_project_in_implement_mode() {
        use serde_json::json;
        let workspace = || [json!("workspace"), json!("workspace"), json!("workspace")];
        let local = CallTarget::Mcp {
            server: "local",
            tool: "search",
        };
        for target in [CallTarget::Command, local, SEARCH] {
            assert_eq!(
                admit(workspace(), false, target).await,
                Some(CallAccess::Workspace)
            );
            assert_eq!(admit(workspace(), true, target).await, None);
        }
        let exact = rules(
            "read-only",
            json!([{"action":"mcp","match":"docs/search","effect":"allow"}]),
        );
        assert!(permission_in("Plan", exact.clone(), SEARCH)
            .remote
            .is_none());
        assert!(permission_in("Implement", exact, SEARCH).remote.is_some());
    }

    #[tokio::test]
    async fn remote_handoff_policy_requires_both_current_workspace_grants() {
        let root = tempfile::tempdir().unwrap();
        let (config, policy) = crate::test_context::context_with_policy(root.path().to_owned());
        let permission = permission("workspace".into(), SEARCH);
        policy
            .set_project(RequestedPermissions::Preset(Preset::Workspace))
            .await;
        let (global, project) = lock_call_policy(&config, "project").await.unwrap();
        assert!(require_current_call_policy(&permission, &global, &project).is_err());
        drop((global, project));

        policy.workspace().await;
        let (global, project) = lock_call_policy(&config, "project").await.unwrap();
        assert!(require_current_call_policy(&permission, &global, &project).is_ok());
        let mut revoke =
            std::pin::pin!(policy.set_project(RequestedPermissions::Preset(Preset::ReadOnly)));
        assert!(futures::poll!(&mut revoke).is_pending());
        drop((global, project));
        revoke.await;

        let (global, project) = lock_call_policy(&config, "project").await.unwrap();
        assert!(require_current_call_policy(&permission, &global, &project).is_err());
    }
}
