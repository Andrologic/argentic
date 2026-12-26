//! Host-selected CLI agents. Each work has its own tool authority even when
//! the CLI resumes an existing conversation.
mod bridge;
mod config;
mod equipment;
mod protocol;
mod run;
#[cfg(test)]
mod tests;

use super::{admission, missing, registry_agent, required};
use crate::{
    harness::{
        AgentExecutor030, AgentExecutorContext030, AgentWork030, AttestedWorkPolicy030,
        CommandApprovals030, HarnessAdapter030, HarnessObservation030,
        PreparedEffectiveAgentWork030, WorkEventSink030,
    },
    host::HostContext,
    permissions::{Action, Effect, EffectivePolicy, Preset, Reviewer},
    persistence::{dto::EngineFailure, failure, Result},
};
use argentic_harness::{policy::Policy, tools::ShellNetwork};
pub use config::CliConfig030;
use futures::future::BoxFuture;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CliHarness030 {
    ClaudeCode,
    OpenCode,
}

impl CliHarness030 {
    pub fn name(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::OpenCode => "opencode",
        }
    }

    fn adapter_id(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code-print-v1",
            Self::OpenCode => "opencode-run-v2",
        }
    }

    fn versions(self) -> &'static str {
        match self {
            Self::ClaudeCode => ">=2.1.358 <2.2.0",
            Self::OpenCode => ">=2.6.7 <2.7.0",
        }
    }
}

fn cli_error(message: &str) -> EngineFailure {
    failure("CLI_HARNESS_FAILED", "harness", message)
}

fn stopped() -> EngineFailure {
    failure("STOPPED", "harness", "CLI agent execution stopped")
}

#[derive(Clone)]
pub struct CliAdapter030 {
    kind: CliHarness030,
    config: CliConfig030,
    module: Arc<str>,
}

impl CliAdapter030 {
    pub fn new(kind: CliHarness030, config: CliConfig030) -> Result<Self> {
        config.validate(kind)?;
        // The bundled modules describe each standalone CLI with its built-in
        // tools. This host supplies Argentic's file tools and sandbox instead.
        // Keep the upstream module intact for callers without this adapter.
        let mut module: Value = serde_json::from_str(
            argentic_core::harness_module(kind.name()).expect("bundled CLI module"),
        )?;
        let native: Value = serde_json::from_str(
            argentic_core::harness_module("argentic").expect("bundled Argentic module"),
        )?;
        module["harnessVersions"] = json!(kind.versions());
        for action in ["read", "write", "shell", "network", "mcp"] {
            module["permissions"][action] = native["permissions"][action].clone();
        }
        for property in ["directories", "reviewer.person", "skills", "mcpServers"] {
            module["properties"][property] = native["properties"][property].clone();
        }
        for property in [
            "plan",
            "planFirst.auto",
            "planFirst.ask",
            "delivery.steer",
            "reviewer.model",
        ] {
            module["properties"][property] = json!({"support":"absent"});
        }
        if kind == CliHarness030::ClaudeCode {
            let settings = &mut module["settings"]["properties"];
            settings
                .as_object_mut()
                .unwrap()
                .retain(|field, _| field == "maxTurns");
        }
        Ok(Self {
            kind,
            config,
            module: module.to_string().into(),
        })
    }

    fn turns(&self, agent: &Value, pointer: &str) -> Result<u32> {
        let field = match self.kind {
            CliHarness030::ClaudeCode => "maxTurns",
            CliHarness030::OpenCode => "steps",
        };
        let limit = self.config.max_turns.unwrap_or(40);
        let Some(settings) = agent.get("harnessSettings") else {
            return Ok(limit);
        };
        let invalid = || {
            failure(
                "HARNESS_SETTINGS",
                &format!("{pointer}/harnessSettings"),
                &format!("This profile accepts only {field} between 1 and {limit}"),
            )
        };
        let settings = settings.as_object().ok_or_else(invalid)?;
        if settings.is_empty() {
            return Ok(limit);
        }
        if settings.len() != 1 {
            return Err(invalid());
        }
        settings
            .get(field)
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .filter(|n| (1..=limit).contains(n))
            .ok_or_else(invalid)
    }

    fn evidence(&self, entry: &Value, version: &str) -> Result<Value> {
        let evidence = argentic_core::durable_json::value(required(entry, "evidenceJson")?)?;
        if evidence["adapterId"] != self.adapter_id()
            || evidence["configDigest"] != self.config_digest()?
            || evidence["version"] != version
        {
            return Err(config::changed());
        }
        Ok(evidence)
    }
}

impl HarnessAdapter030 for CliAdapter030 {
    fn id(&self) -> &str {
        self.kind.name()
    }
    fn adapter_id(&self) -> &str {
        self.kind.adapter_id()
    }

    fn session_capabilities(&self) -> Option<crate::harness::SessionCapabilities> {
        Some(crate::harness::SessionCapabilities::CLI)
    }
    fn module_json(&self) -> &str {
        &self.module
    }

    fn qualify_agent(&self, agent: &Value, pointer: &str) -> Result<()> {
        if agent["plan"] == true || matches!(agent["planFirst"].as_str(), Some("auto" | "ask")) {
            return Err(admission::unsupported(
                pointer,
                "planning in the selected CLI profile",
            ));
        }
        if !agent["completionCheck"].is_null() {
            return Err(admission::unsupported(
                &format!("{pointer}/completionCheck"),
                "CLI completion checks",
            ));
        }
        if agent
            .pointer("/permissions/reviewer")
            .is_some_and(|r| r == "model")
        {
            return Err(admission::unsupported(
                &format!("{pointer}/permissions/reviewer"),
                "CLI model review",
            ));
        }
        admission::qualify(agent, pointer, ShellNetwork::Intercept)?;
        let model = match agent.pointer("/model/name") {
            Some(value) => value.as_str(),
            None => self.config.default_model(),
        }
        .filter(|name| self.config.models.iter().any(|m| m == name))
        .ok_or_else(|| {
            failure(
                "MODEL_UNAVAILABLE",
                &format!("{pointer}/model/name"),
                "Select a configured CLI model",
            )
        })?;
        if let Some(effort) = agent.pointer("/model/effort") {
            if !self
                .config
                .model_efforts
                .get(model)
                .is_some_and(|levels| levels.iter().any(|level| effort == level))
            {
                return Err(failure(
                    "MODEL_UNAVAILABLE",
                    &format!("{pointer}/model/effort"),
                    "The configured CLI model does not advertise this effort",
                ));
            }
        }
        self.turns(agent, pointer)?;
        Ok(())
    }

    fn validate_document(&self, document: &Value, location: Option<&url::Url>) -> Result<()> {
        admission::validate_document(document, location)
    }

    fn validate_observation(
        &self,
        document: &Value,
        scope: &Value,
        _: &HarnessObservation030,
    ) -> Result<()> {
        crate::agsdl_host_content030::qualify_harness_skill_folders(document, scope, self.id())
    }

    fn supports_mcp_equipment(&self) -> bool {
        true
    }

    fn observe<'a>(
        &'a self,
        _: &'a HostContext,
        scope: &'a Value,
        _: bool,
    ) -> BoxFuture<'a, Result<HarnessObservation030>> {
        Box::pin(async move {
            let workspace = Path::new(required(scope, "root")?);
            let (version, evidence) = self.identify(workspace).await?;
            let evidence_json = evidence.to_string();
            let capabilities = [
                "result-submission",
                "continuity",
                "permission-enforcement",
                "contained-stop",
                "response-attribution",
                "instructions",
                "resources",
                "skills",
                "mcpServers",
                "model.name",
                "model.effort",
                "instance.new",
                "delivery.queue",
                "harness-settings",
                "reviewer.person",
                "answer-timeout",
                "directories",
            ]
            .into_iter()
            .map(|name| {
                json!({"name":name,
                "support":if name == "resources" {"approximate"} else {"native"},
                "evidenceJson":evidence_json})
            })
            .collect();
            Ok(HarnessObservation030 {
                version,
                models: self.config.catalogue(),
                default_model: self.config.default_model().map(str::to_owned),
                capabilities,
                version_receipt: required(&evidence, "binaryDigest")?.to_owned(),
                fingerprint: evidence.clone(),
                evidence,
            })
        })
    }

    fn executor(&self, context: AgentExecutorContext030<'_>) -> Result<Arc<dyn AgentExecutor030>> {
        Ok(Arc::new(Executor {
            host: context.host.clone(),
            adapter: self.clone(),
            approvals: context.approvals,
            sessions: Arc::default(),
        }))
    }
}

#[derive(Clone)]
struct Executor {
    host: HostContext,
    adapter: CliAdapter030,
    approvals: Arc<dyn CommandApprovals030>,
    // Scoped to one supervisor. The reducer serializes works of a single instance.
    // A vacant key is new. An occupied key with None has an in-flight
    // process or a session that could no longer be verified.
    sessions: Arc<Mutex<BTreeMap<String, Option<protocol::Session>>>>,
}

struct ToolPolicy {
    layers: Vec<Policy>,
    writes: bool,
    shell: bool,
    extra: Vec<PathBuf>,
}

impl Executor {
    fn tool_policy(&self, policy: &EffectivePolicy, pointer: &str) -> Result<ToolPolicy> {
        let reviewer = policy.reviewer();
        if reviewer == Some(Reviewer::Model) {
            return Err(admission::unsupported(pointer, "CLI model review"));
        }
        let layers = admission::compile_policy(policy)?;
        let shell = admission::admit_shell(
            &layers,
            reviewer == Some(Reviewer::Person),
            pointer,
            ShellNetwork::Intercept,
        )?;
        let private = self
            .host
            .root()
            .canonicalize()
            .map_err(|_| missing("privateRoot"))?;
        let extra = admission::extra_roots(policy, &private, shell, pointer)?;
        // Avoid offering writes when one layer rules them out entirely.
        // The registry still checks the exact target at dispatch.
        let writes = policy.policies().all(|layer| {
            matches!(layer.preset(), Some(Preset::Workspace | Preset::Full))
                || layer
                    .rules()
                    .iter()
                    .any(|rule| rule.action == Action::Write && rule.effect != Effect::Deny)
        });
        Ok(ToolPolicy {
            layers,
            writes,
            shell,
            extra,
        })
    }
}

impl AgentExecutor030 for Executor {
    fn prepare(&self, work: PreparedEffectiveAgentWork030) -> Result<AttestedWorkPolicy030> {
        if work.harness() != self.adapter.id() {
            return Err(config::changed());
        }
        let agent = work.agent();
        let pointer = admission::agent_pointer(agent);
        let registry: Value = serde_json::from_str(work.registry_json())?;
        let entry = registry_agent(&registry["agents"], agent)?;
        let observed = crate::engine::work::admission::qualified_observation030(
            &registry,
            agent,
            self.adapter.id(),
            self.adapter.adapter_id(),
        )?;
        self.adapter
            .evidence(entry, required(observed, "version")?)?;
        let mut definition = work.document()["agents"][agent].clone();
        if let Some(model) = entry.get("modelOverride") {
            definition["model"] = model.clone();
        }
        self.adapter.qualify_agent(&definition, &pointer)?;
        self.adapter
            .validate_document(work.document(), work.document_location())?;
        self.tool_policy(work.policy(), &pointer)?;
        let contract = argentic_core::durable_json::value(work.contract_json())?;
        if !contract["completionCheck"].is_null()
            || matches!(contract["planFirst"].as_str(), Some("ask" | "auto"))
        {
            return Err(admission::unsupported(
                &pointer,
                "planning or completion checks in the CLI profile",
            ));
        }
        AttestedWorkPolicy030::new(
            work,
            self.adapter.adapter_id(),
            30_000.try_into().unwrap(),
            65_536.try_into().unwrap(),
            false,
        )
    }

    fn run(
        &self,
        work: AgentWork030,
        events: WorkEventSink030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        let this = self.clone();
        Box::pin(async move { this.execute(work, events, cancel).await })
    }
}
