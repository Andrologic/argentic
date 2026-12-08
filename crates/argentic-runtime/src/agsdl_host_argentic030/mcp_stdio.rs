use super::admission::compile_layer;
use crate::{
    engine::calls::executor::stage_linux_mcp_assets,
    engine::calls::native::{raw_mcp, CallError},
    engine::flow::operator::AgentOperator030,
    host::{HostContext, HostPolicyLease, ProjectPolicyLease},
    permissions::{
        normalize_requested, requested_may_equip_mcp, Action, NormalizedPolicy, PathContext,
    },
    persistence::start030::StartCapture030,
};
use argentic_harness::{
    config::Settings,
    tools::{linux_mcp, Registry, ResourceError, WorkResources},
};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc};
use tokio_util::sync::CancellationToken;

pub(crate) struct Launcher {
    pub registry: Arc<Registry>,
    pub settings: Settings,
    pub resources: Arc<WorkResources>,
}

pub(crate) type PolicyGuards = (HostPolicyLease, ProjectPolicyLease);

pub(crate) fn live_layers(
    guards: &PolicyGuards,
    paths: &PathContext,
) -> Result<[NormalizedPolicy; 2], String> {
    let normalize = |policy| {
        normalize_requested(policy, paths.clone())
            .map_err(|_| "Invalid current stdio MCP policy".to_owned())
    };
    Ok([
        normalize(guards.0.permissions().clone())?,
        normalize(guards.1.agsdl_host_permissions.clone())?,
    ])
}

pub(crate) fn read_scope(policies: &[NormalizedPolicy]) -> Value {
    Value::Array(policies.iter().map(|policy| {
        json!({
            "preset": policy.preset(),
            "outside": policy.outside(),
            "outsideDeny": policy.explicitly_denies_outside_reads(),
            "directories": policy.directories(),
            "rules": policy.rules().iter().filter(|rule| rule.action == Action::Read).collect::<Vec<_>>(),
        })
    }).collect())
}

fn sandbox_lease(
    guards: PolicyGuards,
    layers: &[NormalizedPolicy],
    server: &str,
) -> Result<linux_mcp::PolicyLease, String> {
    for permissions in [guards.0.permissions(), &guards.1.agsdl_host_permissions] {
        if !requested_may_equip_mcp(permissions, server).unwrap_or(false) {
            return Err("Local MCP server is no longer admitted".into());
        }
    }
    let policies = layers
        .iter()
        .map(compile_layer)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.message)?;
    Ok(linux_mcp::PolicyLease {
        policies,
        guard: Box::new(guards),
    })
}

impl Launcher {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start(
        &self,
        context: &HostContext,
        capture: &StartCapture030,
        paths: &PathContext,
        mut captured: raw_mcp::CapturedServer,
        policy_digest: String,
        guards: PolicyGuards,
        cancel: CancellationToken,
        admission: AgentOperator030,
    ) -> Result<raw_mcp::Session, CallError> {
        let raw_mcp::ServerTransport::Stdio(config) = &mut captured.transport else {
            return Err(CallError::transport("Expected a captured stdio MCP server"));
        };
        let name = &captured.document_name;
        let layers = live_layers(&guards, paths).map_err(CallError::transport)?;
        let read_scope_at_launch = read_scope(&layers);
        let live = sandbox_lease(guards, &layers, name).map_err(CallError::transport)?;
        let assets = {
            let context = context.clone();
            let capture = capture.clone();
            let name = name.clone();
            let resources = self.resources.clone();
            tokio::task::spawn_blocking(move || {
                let parent = resources.staging_path().map_err(|error| {
                    CallError::new(
                        ResourceError::WorkResourceUnavailable.code(),
                        error.to_string(),
                    )
                })?;
                stage_linux_mcp_assets(&context, &capture, &name, parent)
            })
            .await
            .map_err(|_| CallError::transport("Cannot stage retained MCP assets"))??
        };
        let assets = assets.map(|(directory, root)| {
            let translate = |path: &Path| {
                path.strip_prefix(&root)
                    .ok()
                    .map(|name| Path::new("/mcp").join(name))
            };
            if let Some(program) = translate(&config.program) {
                config.program = program;
            }
            for argument in &mut config.arguments {
                if let Some(path) = translate(Path::new(argument)) {
                    *argument = path.to_string_lossy().into_owned();
                }
            }
            directory
        });
        let refresh: linux_mcp::LivePolicy = Arc::new({
            let context = context.clone();
            let project = capture.source.owner.project_id.clone();
            let paths = paths.clone();
            let server = name.clone();
            let expected = read_scope_at_launch.clone();
            move || {
                let (context, project, paths, server, expected) = (
                    context.clone(),
                    project.clone(),
                    paths.clone(),
                    server.clone(),
                    expected.clone(),
                );
                Box::pin(async move {
                    let guards = context
                        .lock_ceiling_and_project(&project)
                        .await
                        .map_err(|error| error.code)?;
                    let layers = live_layers(&guards, &paths)?;
                    if read_scope(&layers) != expected {
                        return Err("Local MCP read policy changed after startup".into());
                    }
                    sandbox_lease(guards, &layers, &server)
                })
            }
        });
        let runtime = tokio::runtime::Handle::current();
        let process = self
            .registry
            .start_linux_mcp(
                linux_mcp::Command {
                    program: std::mem::take(&mut config.program),
                    arguments: std::mem::take(&mut config.arguments),
                    environment: std::mem::take(&mut config.grant.environment),
                    assets,
                },
                self.settings.clone(),
                live,
                refresh,
                cancel,
                move || {
                    runtime.block_on(async move {
                        admission
                            .admit_turn()
                            .await
                            .map_err(|error| std::io::Error::other(error.code))?
                            .ok_or_else(|| {
                                std::io::Error::other("Agent work cannot admit an MCP server")
                            })
                    })
                },
            )
            .await
            .map_err(|message| {
                let code = ResourceError::from_message(&message)
                    .map_or("MCP_SANDBOX_UNAVAILABLE", ResourceError::code);
                CallError::new(code, message)
            })?;
        raw_mcp::start_linux_stdio(
            process,
            captured.document_name,
            captured.protocol,
            std::mem::take(&mut config.secret_values),
            policy_digest,
            read_scope_at_launch,
        )
        .await
    }
}
