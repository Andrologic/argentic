//! Resolve the captured AgSDL inputs once, before exposing tools to any agent.
use super::{admitted_root, missing, port, required, review};
use crate::{
    agsdl_host_content030::Sources030,
    agsdl_host_work::{captured_work_contract030, CapturedWorkPlan030},
    harness::AgentWork030,
    host::HostContext,
    persistence::{
        failure,
        flow030::{FlowEffectKind030, FlowPlan030},
        Result,
    },
};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

pub(super) struct WorkInput {
    pub definition: Value,
    pub instance: String,
    pub continuous: bool,
    pub sources: Sources030,
    pub mission: String,
    pub mission_origin: review::Origin,
    pub reference: Option<String>,
    pub instructions: String,
    pub submission_required: bool,
    pub contract: Value,
    pub root: (std::path::PathBuf, cap_std::fs::Dir),
    pub private: Value,
    pub writable: bool,
}

impl WorkInput {
    pub async fn resolve(
        host: &HostContext,
        work: &AgentWork030,
        plan: &FlowPlan030,
        mut definition: Value,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        let agent = work.attempt.agent();
        let FlowEffectKind030::Start {
            work: reference,
            step,
            input_json,
            message_json,
            sender,
            ..
        } = &work.effect.kind
        else {
            return Err(missing("effect"));
        };
        let mut declaration: Value = step
            .as_ref()
            .map(|address| {
                let step = plan
                    .steps
                    .iter()
                    .find(|step| &step.address == address)
                    .ok_or_else(|| missing("step"))?;
                Ok::<_, crate::persistence::dto::EngineFailure>(argentic_core::durable_json::value(
                    &step.declaration_json,
                )?)
            })
            .transpose()?
            .unwrap_or_default();
        let instance = reference
            .agent_instance_id
            .clone()
            .ok_or_else(|| missing("instance"))?;
        let continuous = declaration["instance"] != "new";
        let mut input: Value = argentic_core::durable_json::value(input_json)?;
        let mut message: Value = message_json
            .as_deref()
            .map(argentic_core::durable_json::value)
            .transpose()?
            .unwrap_or_default();
        let mut sources = Sources030::new(
            host,
            &work.capture,
            agent,
            &work.policy,
            cancel,
            &work.tasks,
            &work.attempt,
        )
        .await?;
        if let Some(instructions) = definition.get_mut("instructions") {
            sources
                .prompt(
                    instructions,
                    crate::content::ContentUsage::Instructions,
                    "/agent/instructions",
                )
                .await?;
        }
        if let Some(resources) = definition.get_mut("resources") {
            sources.resources(resources, "/agent/resources").await?;
        }
        sources.message(&mut input, "/input").await?;
        sources.message(&mut message, "/message").await?;
        sources.message(&mut declaration, "/step").await?;
        let mission = message
            .get("prompt")
            .or_else(|| declaration.get("prompt"))
            .or_else(|| message.is_null().then(|| input.get("prompt")).flatten());
        let mission_origin = review::Origin::from_prompt(
            mission,
            sender.is_some(),
            message.get("prompt").is_none() && declaration.get("prompt").is_some(),
        );
        let mission = port::mission_text(mission, sender.as_ref())?;
        let reference = port::reference_text([
            ("agent", &definition),
            ("input", &input),
            ("step", &declaration),
            ("message", &message),
        ]);
        let instructions = definition
            .get("instructions")
            .map(port::prompt_text)
            .transpose()?
            .unwrap_or_default();
        let captured_contract = captured_work_contract030(
            &CapturedWorkPlan030 {
                system_start_id: &work.capture.identity.system_start_id,
                source: &work.capture.source,
                versions: &work.capture.versions,
                compiled_plan_json: &work.capture.compiled_plan_json,
            },
            work.attempt.work(),
            agent,
        )?;
        let submission_required =
            argentic_core::calculation::work_requires_submission(&captured_contract)
                .map_err(|error| failure(&error.code, &error.pointer, &error.message))?;
        let contract: Value = argentic_core::durable_json::value(&captured_contract)?;
        let agent_policy = work
            .policy
            .policies()
            .next()
            .ok_or_else(|| missing("policy"))?;
        let workspace = &agent_policy.context().workspace;
        let root = admitted_root(&work.capture, workspace)?;
        let private: Value = serde_json::from_str(&work.capture.private_capture_json)?;
        let captured_tools: Value =
            serde_json::from_str(required(&private, "callPermissionsJson")?)?;
        let project = host
            .lock_execution_tools(&work.capture.source.owner.project_id)
            .await?;
        let writable = !crate::tool_policy::agsdl_native_read_only(&captured_tools)
            && !project.tools.read_only;
        drop(project);
        Ok(Self {
            definition,
            instance,
            continuous,
            sources,
            mission,
            mission_origin,
            reference,
            instructions,
            submission_required,
            contract,
            root,
            private,
            writable,
        })
    }
}
