use super::{admission, missing, ArgenticConfig030};
use crate::{
    harness::HarnessObservation030,
    persistence::{failure, Result},
};
use argentic_harness::{config::Settings, providers::contains_credential, tools::Registry};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc};
use tokio_util::sync::CancellationToken;

pub(super) fn qualify_workspace(
    config: &ArgenticConfig030,
    document: &Value,
    workspace: &Path,
    private: &Path,
    ceiling: &crate::permissions::RequestedPermissions,
    read_only: bool,
    observation: &mut HarnessObservation030,
) -> Result<()> {
    use crate::permissions::{normalize_requested, EffectivePolicy, PathContext};
    let mut qualified = false;
    for (name, agent) in document["agents"].as_object().into_iter().flatten() {
        if agent["harness"] != "argentic" {
            continue;
        }
        let Some(command) = agent
            .pointer("/completionCheck/command")
            .and_then(Value::as_str)
        else {
            continue;
        };
        let pointer = admission::agent_pointer(name);
        let at = format!("{pointer}/permissions");
        let context = PathContext {
            workspace: workspace.into(),
            home: std::env::var_os("HOME")
                .or_else(|| std::env::var_os("USERPROFILE"))
                .ok_or_else(|| missing("home"))?
                .into(),
        };
        let normalize = |requested| {
            normalize_requested(requested, context.clone())
                .map_err(|error| failure("PERMISSION", &at, &error.detail))
        };
        let agent_policy = normalize(serde_json::from_value(agent["permissions"].clone())?)?;
        let host = normalize(ceiling.clone())?;
        let policy = EffectivePolicy::new(agent_policy, host.clone(), host);
        let compiled = admission::compile_policy(&policy)?;
        qualify_command(&policy, &compiled, command, &pointer)?;
        if !admission::admit_shell(&compiled, false, &pointer, config.shell_network)? {
            return Err(admission::unsupported(
                &at,
                "this completion-check shell policy",
            ));
        }
        let extra = admission::extra_roots(
            &policy,
            &private.canonicalize().map_err(|_| missing("privateRoot"))?,
            true,
            &pointer,
        )?;
        let settings = config.settings(
            &super::settings(agent),
            &format!("{pointer}/harnessSettings"),
        )?;
        let roots = std::iter::once(workspace)
            .chain(extra.iter().map(|root| root.as_path()))
            .collect::<Vec<_>>();
        argentic_harness::tools::qualify_check_resources(
            &settings,
            &compiled,
            &roots,
            read_only,
            config.shell_staging_directory.as_deref(),
        )
        .map_err(|detail| {
            failure(
                "HARNESS_CAPABILITY",
                &format!("{pointer}/completionCheck"),
                &detail,
            )
        })?;
        qualified = true;
    }
    if qualified {
        observation.capabilities.push(json!({"name":"completion-check","support":"native","evidenceJson":observation.evidence.to_string()}));
    }
    Ok(())
}

pub(super) fn qualify_command(
    policy: &crate::permissions::EffectivePolicy,
    compiled: &[argentic_harness::policy::Policy],
    command: &str,
    pointer: &str,
) -> Result<()> {
    use crate::permissions::{evaluate_effective, ActionRequest, Effect, ExecutionPurpose};
    let at = format!("{pointer}/completionCheck/command");
    let refused = || {
        failure("HARNESS_CAPABILITY", &at, "Completion check requires an unconditional shell grant for the command and its subcommands")
    };
    let commands = argentic_harness::policy::subcommands(command).map_err(|_| refused())?;
    for text in std::iter::once(command).chain(commands) {
        let request = ActionRequest::Shell {
            command: text.into(),
        };
        if evaluate_effective(policy, &request, ExecutionPurpose::CompletionCheck)
            .map_err(|_| refused())?
            .effect
            != Effect::Allow
        {
            return Err(refused());
        }
    }
    if compiled
        .iter()
        .any(|layer| layer.shell_effect(command) != argentic_harness::policy::Effect::Allow)
    {
        return Err(refused());
    }
    Ok(())
}

pub(crate) struct CompletionShell {
    pub(super) workers: tokio_util::task::TaskTracker,
    registry: Arc<Registry>,
    settings: Settings,
    credentials: Vec<String>,
    pub(crate) attempt_id: String,
}

impl CompletionShell {
    pub(super) fn new(
        registry: Arc<Registry>,
        settings: Settings,
        credentials: &[&str],
        attempt_id: &str,
    ) -> Self {
        Self {
            workers: tokio_util::task::TaskTracker::new(),
            registry,
            settings,
            credentials: credentials.iter().map(|key| (*key).to_owned()).collect(),
            attempt_id: attempt_id.into(),
        }
    }

    // The host joins this worker even if the submitting provider future is dropped during Stop.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn run_owned(
        self: Arc<Self>,
        owner: crate::tasks::CleanupOwner,
        id: String,
        command: String,
        timeout_ms: u64,
        limit: usize,
        read_only: bool,
        cancelled: &CancellationToken,
    ) -> Result<Value> {
        let token = cancelled.child_token();
        let _stop_on_drop = token.clone().drop_guard();
        let (send, receive) = tokio::sync::oneshot::channel();
        let workers = self.workers.clone();
        owner
            .spawn(workers.track_future(async move {
                let result = self
                    .run(id, command, timeout_ms, limit, read_only, token)
                    .await;
                let ended = !result
                    .as_ref()
                    .is_err_and(|error| error.code == "UNCERTAIN");
                let _ = send.send(result);
                if ended {
                    Ok(())
                } else {
                    Err("Completion-check physical end was not confirmed".into())
                }
            }))
            .map_err(|detail| failure("UNCERTAIN", "completionCheck", &detail))?;
        receive
            .await
            .map_err(|_| failure("UNCERTAIN", "completionCheck", "Check owner was lost"))?
    }

    async fn run(
        &self,
        id: String,
        command: String,
        timeout_ms: u64,
        limit: usize,
        read_only: bool,
        cancel: CancellationToken,
    ) -> Result<Value> {
        let mut outcome = self
            .registry
            .completion_check(
                id.clone(),
                command,
                timeout_ms,
                read_only,
                cancel,
                &self.settings,
            )
            .await
            .map_err(|error| {
                let code = if error.physical_end_confirmed {
                    "HARNESS_REFUSED"
                } else {
                    "UNCERTAIN"
                };
                // Shell diagnostics may contain untrusted workspace text or credentials.
                failure(
                    code,
                    "completionCheck",
                    "Confined completion check could not finish",
                )
            })?;
        let exit_code = outcome.exit_code();
        let mut remaining = limit;
        for stream in [&mut outcome.stdout, &mut outcome.stderr] {
            if self
                .credentials
                .iter()
                .any(|key| contains_credential(stream, key))
            {
                *stream = "Credential removed from check output".into();
            }
            if stream.len() > remaining {
                stream.truncate(stream.floor_char_boundary(remaining));
                outcome.truncated = true;
            }
            remaining -= stream.len();
        }
        Ok(
            json!({"kind":"checkEnded","checkId":id,"physicalState":"ended","exitCode":exit_code,"stdout":outcome.stdout,"stderr":outcome.stderr,"truncated":outcome.truncated}),
        )
    }
}
