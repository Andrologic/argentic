//! An explicit read-only direct-call grant is independent of every agent
//! policy. Nothing in an authored document or in a shell glob can mint one.
use super::*;
use crate::persistence::{dto::EngineFailure, flow030::FlowPlan030};

fn denied() -> EngineFailure {
    failure(
        "PERMISSION",
        "call.command",
        "Missing or incompatible exact command approval",
    )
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

fn approved<'a>(
    capture: &StartCapture030,
    commands: impl Iterator<Item = &'a str>,
    global: &HostPolicyLease,
    project: &ProjectPolicyLease,
) -> Result<Approval> {
    let private = argentic_core::durable_json::value(&capture.private_capture_json)?;
    let frozen = private.get("linuxReadOnlyCommands");
    if frozen.is_none()
        && global.read_only_commands.is_none()
        && project.read_only_commands.is_none()
    {
        require_current_call_policy(global, project)?;
        return Approval::new(&captured_call_scope(capture)?, false);
    }
    let decode = |key: &str| {
        argentic_core::durable_json::value(private[key].as_str().ok_or_else(denied)?)
            .map_err(|_| denied())
    };
    let permissions = decode("callPermissionsJson")?;
    let scope = decode("callScopeJson")?;
    // Only plain presets have a known workspace-wide read ceiling. Never
    // flatten custom rules, ask regions or directory exclusions to that ceiling.
    let compatible = |p: &RequestedPermissions| {
        matches!(
            p,
            RequestedPermissions::Preset(Preset::ReadOnly | Preset::Workspace)
        )
    };
    if !compatible(global.permissions())
        || !compatible(&project.agsdl_host_permissions)
        || !matches!(
            permissions["agsdlHostPermissions"].as_str(),
            Some("read-only" | "workspace")
        )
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

pub(crate) async fn check_start(config: &HostContext, capture: &StartCapture030) -> Result<()> {
    let commands = commands(capture)?;
    if !commands.is_empty() {
        let (global, project) = lock_call_policy(config, &capture.source.owner.project_id).await?;
        approved(
            capture,
            commands.iter().map(String::as_str),
            &global,
            &project,
        )?;
    }
    Ok(())
}
