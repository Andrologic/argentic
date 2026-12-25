//! An explicit read-only direct-call grant is independent of every agent
//! policy. Nothing in an authored document or in a shell glob can mint one.
use super::*;
use crate::{
    permissions::{Action, Effect, Outside, Reviewer},
    persistence::{dto::EngineFailure, flow030::FlowPlan030},
};

fn denied() -> EngineFailure {
    failure(
        "PERMISSION",
        "call.command",
        "Missing or incompatible exact command approval",
    )
}

/// Whether one layer keeps a plain workspace-wide read ceiling, the only one a
/// read-only mount can enforce. Exact MCP allows do not change that ceiling:
/// they grant nothing to a command. Any file, shell or network rule, any MCP
/// restriction and any directory make the layer unsupported.
fn mountable_read_only(layer: &RequestedPermissions) -> bool {
    match layer {
        RequestedPermissions::Preset(preset) => {
            matches!(preset, Preset::ReadOnly | Preset::Workspace)
        }
        RequestedPermissions::Object(layer) => {
            layer.preset == Some(Preset::ReadOnly)
                && layer.directories.is_empty()
                && matches!(layer.outside, None | Some(Outside::Deny))
                && matches!(layer.reviewer, None | Some(Reviewer::Person))
                && layer.rules.iter().all(|rule| {
                    rule.action == Action::Mcp
                        && rule.effect == Effect::Allow
                        && rule
                            .pattern
                            .as_deref()
                            .and_then(|pattern| pattern.split_once('/'))
                            .is_some_and(|(server, tool)| {
                                requested_allows_exact_mcp(
                                    &RequestedPermissions::Object(layer.clone()),
                                    server,
                                    tool,
                                )
                                .unwrap_or(false)
                            })
                })
        }
    }
}

struct Approval {
    workspace: PathBuf,
    identity: String,
    restricted: bool,
}

impl Approval {
    fn new(scope: &Value, restricted: bool) -> Result<Self> {
        Ok(Self {
            workspace: check_workspace(scope)?,
            identity: scope["rootIdentity"]
                .as_str()
                .ok_or_else(denied)?
                .to_owned(),
            restricted,
        })
    }
}

/// Any one of the three lists selects exact approval, even an empty one.
fn exact_mode(private: &Value, global: &HostPolicyLease, project: &ProjectPolicyLease) -> bool {
    private.get("linuxReadOnlyCommands").is_some()
        || global.read_only_commands.is_some()
        || project.read_only_commands.is_some()
}

fn approved<'a>(
    capture: &StartCapture030,
    commands: impl Iterator<Item = &'a str>,
    global: &HostPolicyLease,
    project: &ProjectPolicyLease,
) -> Result<Approval> {
    let private = argentic_core::durable_json::value(&capture.private_capture_json)?;
    let frozen = private.get("linuxReadOnlyCommands");
    if !exact_mode(&private, global, project) {
        let permission = CallPermission::new(capture, CallTarget::Command)?;
        require_current_call_policy(&permission, global, project)?;
        return Approval::new(&captured_call_scope(capture)?, false);
    }
    let decode = |key: &str| {
        argentic_core::durable_json::value(private[key].as_str().ok_or_else(denied)?)
            .map_err(|_| denied())
    };
    let permissions = decode("callPermissionsJson")?;
    let scope = decode("callScopeJson")?;
    // Never flatten file rules, ask regions or directory exclusions to the
    // workspace-wide ceiling of the mount.
    let captured_ceiling: RequestedPermissions =
        serde_json::from_value(permissions["agsdlHostPermissions"].clone())
            .map_err(|_| denied())?;
    if !mountable_read_only(&captured_ceiling)
        || !mountable_read_only(global.permissions())
        || !mountable_read_only(&project.agsdl_host_permissions)
        || scope["projectId"] != capture.source.owner.project_id
    {
        return Err(denied());
    }
    let captured: Vec<String> =
        serde_json::from_value(frozen.cloned().ok_or_else(denied)?).map_err(|_| denied())?;
    let host = global.read_only_commands.as_ref().ok_or_else(denied)?;
    let project = project.read_only_commands.as_ref().ok_or_else(denied)?;
    for command in commands {
        if command.is_empty()
            || command.contains('\0')
            || ![&captured, host, project]
                .iter()
                .all(|list| list.iter().any(|item| item == command))
        {
            return Err(denied());
        }
    }
    Approval::new(&scope, true)
}

pub(super) fn grant(
    capture: &StartCapture030,
    command: &str,
    global: &HostPolicyLease,
    project: &ProjectPolicyLease,
) -> Result<CommandGrant> {
    let Approval {
        workspace,
        identity,
        restricted,
    } = approved(capture, std::iter::once(command), global, project)?;
    let sandbox = SandboxPolicy::linux_call(
        capture.source.source_sha256.clone(),
        &workspace,
        &identity,
        restricted.then_some(command),
    )
    .map_err(|message| failure("HOST_CAPABILITY", "call", &message))?;
    Ok(CommandGrant {
        workspace,
        environment: BTreeMap::from([("PATH".into(), "/usr/bin:/bin".into())]),
        sandbox,
    })
}

fn commands(capture: &StartCapture030) -> Result<Vec<String>> {
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    let mut commands = Vec::new();
    for step in plan.steps.iter().filter(|s| s.r#type == "call") {
        let call = argentic_core::durable_json::value(&step.declaration_json)?;
        if let Some(command) = call.get("command") {
            commands.push(command.as_str().ok_or_else(denied)?.to_owned());
        }
    }
    Ok(commands)
}

pub(crate) fn qualify(
    capture: &StartCapture030,
    global: &HostPolicyLease,
    project: &ProjectPolicyLease,
) -> Result<bool> {
    let commands = commands(capture)?;
    if commands.is_empty() {
        return Ok(false);
    }
    Ok(approved(
        capture,
        commands.iter().map(String::as_str),
        global,
        project,
    )?
    .restricted)
}

/// Check exact approvals before attaching a run. Without any list, attachment
/// keeps its previous contract: dispatch refuses the step, so its `onError`
/// and the other steps of the run still apply.
pub(crate) async fn check_start(config: &HostContext, capture: &StartCapture030) -> Result<()> {
    let commands = commands(capture)?;
    if !commands.is_empty() {
        let private = argentic_core::durable_json::value(&capture.private_capture_json)?;
        let (global, project) = lock_call_policy(config, &capture.source.owner.project_id).await?;
        if !exact_mode(&private, &global, &project) {
            return Ok(());
        }
        approved(
            capture,
            commands.iter().map(String::as_str),
            &global,
            &project,
        )?;
    }
    Ok(())
}
