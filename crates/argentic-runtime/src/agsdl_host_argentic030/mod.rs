//! The native controller owns admission, result validation and physical joins.
mod admission;
mod approval;
mod completion;
mod config;
pub(crate) use completion::CompletionShell;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub(crate) mod mcp_stdio;
mod port;
mod prompt;
pub(crate) mod publication;
mod review;
#[cfg(any(test, feature = "dev-support"))]
pub use review::evaluate_reviews;
pub(crate) mod session;
mod tools;

pub use config::ArgenticConfig030;

use crate::{
    agsdl_host_content030::Sources030,
    agsdl_host_work::{captured_work_contract030, CapturedWorkPlan030},
    harness::{
        AgentExecutor030, AgentExecutorContext030, AgentWork030, AttestedWorkPolicy030,
        HarnessAdapter030, HarnessObservation030, PreparedEffectiveAgentWork030, WorkEventSink030,
    },
    host::HostContext,
    permissions::Reviewer,
    persistence::{
        failure,
        flow030::{FlowEffectKind030, FlowPlan030},
        Result,
    },
};
use argentic_harness::{
    policy::{Action, Effect, Zone},
    providers::{HttpClient, Message, ModelName, RunRequestBudget},
    r#loop::{Event, Failure, Harness, PlanMode, ToolChoiceCache, Work, WorkPort},
    tools::{Registry, WorkResources},
};
use futures::future::BoxFuture;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{atomic::AtomicBool, Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

const ADAPTER: &str = "argentic-chat-completions";
const VERSION: &str = argentic_harness::VERSION;

pub struct ArgenticAdapter030(Arc<ArgenticConfig030>);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_argentic_modules_support_the_linked_harness() {
        let direct: Value = serde_json::from_str(argentic_harness::MODULE_JSON).unwrap();
        let embedded: Value =
            serde_json::from_str(argentic_core::harness_module("argentic").unwrap()).unwrap();
        for field in ["name", "version", "contract", "harnessVersions"] {
            assert_eq!(direct[field], embedded[field], "{field}");
        }
        assert_eq!(direct["name"], "argentic");
        assert_eq!(direct["contract"], argentic_core::AGSDL_040);
        semver::Version::parse(direct["version"].as_str().unwrap()).unwrap();
        let version = semver::Version::parse(VERSION).unwrap();
        let range = direct["harnessVersions"]
            .as_str()
            .unwrap()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(", ");
        assert!(semver::VersionReq::parse(&range).unwrap().matches(&version));
        // The adapter and the direct loop intentionally have different capabilities.
        assert_ne!(
            direct["properties"]["resources"],
            embedded["properties"]["resources"]
        );
    }

    fn responses_config() -> Value {
        json!({"providers":{"local":{"protocol":"openai-responses",
            "baseUrl":"https://example.test/v1","models":["gpt-5.4"]}},
            "defaultModel":"local/gpt-5.4"})
    }

    #[test]
    fn provider_failure_uses_the_selected_protocol_and_omits_raw_error_text() {
        use argentic_harness::providers::ProviderError;

        for (protocol, label) in [
            ("chat-completions", "Chat Completions"),
            ("anthropic-messages", "Anthropic Messages"),
            ("openai-responses", "OpenAI Responses"),
        ] {
            let mut value = responses_config();
            value["providers"]["local"]["protocol"] = json!(protocol);
            let config: ArgenticConfig030 = serde_json::from_value(value).unwrap();
            let model = "local/gpt-5.4".parse().unwrap();
            let error = provider_failure(
                config.protocol_label(&model),
                ProviderError::Http {
                    status: 401,
                    message: "private details".into(),
                },
            );
            assert_eq!(error.code, "ARGENTIC_PROVIDER");
            assert_eq!(error.message, format!("{label}: returned HTTP 401"));
        }
    }

    #[test]
    fn configured_model_windows_override_the_provider_default() {
        let mut value = responses_config();
        let provider = &mut value["providers"]["local"];
        provider["models"] = json!(["gpt-5.4", "gpt-5.4#short"]);
        provider["contextWindowTokens"] = json!(8192);
        let legacy: ArgenticConfig030 = serde_json::from_value(value.clone()).unwrap();
        let base = "local/gpt-5.4".parse().unwrap();
        let variant = "local/gpt-5.4#short".parse().unwrap();
        assert_eq!(legacy.context_window(&variant), Some(8192));

        value["providers"]["local"]["modelContextWindowTokens"] = json!({});
        let empty: ArgenticConfig030 = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(legacy.fingerprint().unwrap(), empty.fingerprint().unwrap());

        value["providers"]["local"]["modelContextWindowTokens"] = json!({"gpt-5.4#short":4096});
        let config: ArgenticConfig030 = serde_json::from_value(value.clone()).unwrap();
        config.validate().unwrap();
        assert_eq!(config.context_window(&base), Some(8192));
        assert_eq!(config.context_window(&variant), Some(4096));
        assert_ne!(config.fingerprint().unwrap(), legacy.fingerprint().unwrap());

        for invalid in [json!({"gpt-5.4#unknown":4096}), json!({"gpt-5.4":0})] {
            value["providers"]["local"]["modelContextWindowTokens"] = invalid;
            let config: ArgenticConfig030 = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(
                config.validate().unwrap_err().code,
                "ARGENTIC_PROVIDER_CONFIG"
            );
        }
    }

    #[test]
    fn h14_inline_think_configuration_overrides_the_provider_per_model() {
        let mut value = responses_config();
        let provider = &mut value["providers"]["local"];
        provider["models"] = json!(["gpt-5.4", "gpt-5.4#raw"]);
        provider["stripInlineThink"] = json!(true);
        provider["modelStripInlineThink"] = json!({"gpt-5.4#raw":false});
        let config: ArgenticConfig030 = serde_json::from_value(value.clone()).unwrap();
        config.validate().unwrap();
        assert!(config.strip_inline_think(&"local/gpt-5.4".parse().unwrap()));
        assert!(!config.strip_inline_think(&"local/gpt-5.4#raw".parse().unwrap()));
    }

    #[test]
    fn required_response_selects_only_visible_text_or_a_required_text_result() {
        let adapter =
            ArgenticAdapter030::new(serde_json::from_value(responses_config()).unwrap()).unwrap();
        let mut agent = json!({
            "permissions":"read-only",
            "results":{
                "note":{"mediaType":"text/markdown","required":true},
                "extra":{"mediaType":"text/plain","required":false},
                "data":{"mediaType":"application/json","required":true},
                "file":{"mediaType":"image/png","required":true}
            },
            "harnessSettings":{"maxTurns":5}
        });
        for channel in ["text", "results.note"] {
            agent["harnessSettings"]["requiredResponse"] = json!(channel);
            adapter.qualify_agent(&agent, "/agents/worker").unwrap();
            assert_eq!(settings(&agent), json!({"maxTurns":5}));
        }
        for channel in [
            json!(true),
            json!(null),
            json!(""),
            json!("results."),
            json!("note"),
            json!("results.missing"),
            json!("results.extra"),
            json!("results.data"),
            json!("results.file"),
        ] {
            agent["harnessSettings"]["requiredResponse"] = channel;
            let error = adapter.qualify_agent(&agent, "/agents/worker").unwrap_err();
            assert_eq!(error.code, "HARNESS_SETTINGS");
            assert_eq!(
                error.pointer,
                "/agents/worker/harnessSettings/requiredResponse"
            );
        }
    }

    #[test]
    fn h14_project_cannot_enable_textual_tool_recovery() {
        let mut config = responses_config();
        config["settings"]["recoverTextualToolCalls"] = json!(true);
        let adapter = ArgenticAdapter030::new(serde_json::from_value(config).unwrap()).unwrap();
        let agent =
            json!({"permissions":"read-only","harnessSettings":{"recoverTextualToolCalls":true}});
        let error = adapter.qualify_agent(&agent, "/agents/worker").unwrap_err();
        assert_eq!(error.code, "HARNESS_SETTINGS");
        assert_eq!(
            error.pointer,
            "/agents/worker/harnessSettings/recoverTextualToolCalls"
        );
        assert!(error.message.contains("host or user"));
    }

    #[test]
    fn responses_rejects_host_token_limits_below_the_protocol_minimum() {
        for limit in ["maxOutputTokens", "maxTotalTokens"] {
            let mut config = responses_config();
            config["settings"] = json!({limit: 15});
            let error = ArgenticAdapter030::new(serde_json::from_value(config).unwrap())
                .err()
                .expect("the host should reject a Responses limit below 16");
            assert_eq!(error.code, "HARNESS_SETTINGS");
            assert_eq!(error.pointer, format!("/settings/{limit}"));
        }
    }

    #[test]
    fn responses_qualification_checks_project_token_limits_for_the_selected_protocol() {
        let mut config = responses_config();
        config["providers"]["chat"] = json!({"protocol":"chat-completions",
            "baseUrl":"https://example.test/v1","models":["gpt-5.4"]});
        let adapter = ArgenticAdapter030::new(serde_json::from_value(config).unwrap()).unwrap();
        for limit in ["maxOutputTokens", "maxTotalTokens"] {
            let mut agent = json!({"permissions":"read-only","harnessSettings":{limit:15}});
            let error = adapter.qualify_agent(&agent, "/agents/worker").unwrap_err();
            assert_eq!(error.code, "HARNESS_SETTINGS");
            assert_eq!(
                error.pointer,
                format!("/agents/worker/harnessSettings/{limit}")
            );
            agent["harnessSettings"][limit] = json!(16);
            adapter.qualify_agent(&agent, "/agents/worker").unwrap();
            agent["harnessSettings"][limit] = json!(15);
            agent["model"] = json!({"name":"chat/gpt-5.4"});
            adapter.qualify_agent(&agent, "/agents/worker").unwrap();
        }
    }

    #[test]
    fn anthropic_messages_rejects_catalogues_without_native_thinking_mapping() {
        let mut config = json!({"providers":{"local":{"protocol":"anthropic-messages",
            "baseUrl":"https://example.test","models":["claude-sonnet-4-6"],
            "reasoningCatalog":"openrouter"}}});
        let error = ArgenticAdapter030::new(serde_json::from_value(config.clone()).unwrap())
            .err()
            .expect("the host should reject OpenRouter reasoning for Messages");
        assert_eq!(error.pointer, "/providers/local/reasoningCatalog");
        config["providers"]["local"]["reasoningCatalog"] = json!("Anthropic");
        let adapter = ArgenticAdapter030::new(serde_json::from_value(config).unwrap()).unwrap();
        assert_eq!(
            adapter.0.catalogue().unwrap()[0]["efforts"],
            json!(["none", "low", "medium", "high"])
        );
        let mut agent = json!({"permissions":"read-only",
            "model":{"name":"local/claude-sonnet-4-6","effort":"high"}});
        adapter.qualify_agent(&agent, "/agents/worker").unwrap();
        agent["model"]["effort"] = json!("max");
        assert_eq!(
            adapter
                .qualify_agent(&agent, "/agents/worker")
                .unwrap_err()
                .pointer,
            "/agents/worker/model/effort"
        );
    }
}

impl ArgenticAdapter030 {
    pub fn new(config: ArgenticConfig030) -> Result<Self> {
        let settings = config.validate()?;
        WorkResources::reap_leftovers(&settings).map_err(|error| {
            failure(
                "WORK_RESOURCE_UNAVAILABLE",
                "/settings/shellCgroupRoot",
                &error.to_string(),
            )
        })?;
        Ok(Self(Arc::new(config)))
    }
}

impl HarnessAdapter030 for ArgenticAdapter030 {
    fn id(&self) -> &str {
        "argentic"
    }

    fn adapter_id(&self) -> &str {
        ADAPTER
    }

    fn module_json(&self) -> &str {
        argentic_core::harness_module(self.id()).expect("bundled Argentic module")
    }

    fn qualify_agent(&self, agent: &Value, pointer: &str) -> Result<()> {
        admission::qualify(agent, pointer, self.0.shell_network)?;
        let name = match agent.pointer("/model/name") {
            Some(name) => name.as_str(),
            None => self.0.default_model.as_deref(),
        }
        .ok_or_else(|| config::invalid_model(&format!("{pointer}/model/name")))?;
        let models = self.0.catalogue()?;
        let model = models
            .iter()
            .find(|model| model["name"] == name)
            .ok_or_else(|| config::invalid_model(&format!("{pointer}/model/name")))?;
        if let Some(effort) = agent.pointer("/model/effort") {
            if !model["efforts"]
                .as_array()
                .is_some_and(|values| values.contains(effort))
            {
                return Err(failure(
                    "MODEL_UNAVAILABLE",
                    &format!("{pointer}/model/effort"),
                    "The configured model's reasoning catalogue does not advertise this effort",
                ));
            }
        }
        let model: ModelName = name
            .parse()
            .map_err(|_| config::invalid_model(&format!("{pointer}/model/name")))?;
        self.0.settings_for_model(
            &model,
            &settings(agent),
            &format!("{pointer}/harnessSettings"),
        )?;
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

    fn qualify_workspace(
        &self,
        document: &Value,
        workspace: &Path,
        private: &Path,
        ceiling: &crate::permissions::RequestedPermissions,
        read_only: bool,
        observation: &mut HarnessObservation030,
    ) -> Result<()> {
        completion::qualify_workspace(
            &self.0,
            document,
            workspace,
            private,
            ceiling,
            read_only,
            observation,
        )
    }

    fn observe<'a>(
        &'a self,
        _: &'a HostContext,
        _: &'a Value,
        _: bool,
    ) -> BoxFuture<'a, Result<HarnessObservation030>> {
        Box::pin(async move {
            let models = self.0.catalogue()?;
            let digest = self.0.fingerprint()?;
            let evidence = json!({"kind":"host-configured-argentic","adapterId":ADAPTER,"version":VERSION,"configDigest":digest});
            let mut capabilities: Vec<_> = [
                "result-submission",
                "continuity",
                "permission-enforcement",
                "contained-stop",
                "response-attribution",
                "instructions",
                "model.name",
                "instance.new",
                "delivery.queue",
                "delivery.steer",
                "harness-settings",
                "reviewer.person",
                "reviewer.model",
                "plan",
                "planFirst.auto",
                "planFirst.ask",
                "answer-timeout",
                "resources",
                "skills",
                "mcpServers",
                "directories",
            ]
            .into_iter()
            .map(|name| json!({"name":name,"support":"native","evidenceJson":evidence.to_string()}))
            .collect();
            capabilities.push(json!({"name":"model.effort","support":"approximate","evidenceJson":evidence.to_string()}));
            Ok(HarnessObservation030 {
                version: VERSION.into(),
                models,
                default_model: self.0.default_model.clone(),
                capabilities,
                version_receipt: digest,
                fingerprint: evidence.clone(),
                evidence,
            })
        })
    }

    fn executor(&self, context: AgentExecutorContext030<'_>) -> Result<Arc<dyn AgentExecutor030>> {
        let run_requests = self
            .0
            .max_run_provider_requests
            .map(RunRequestBudget::new)
            .unwrap_or_default();
        let http = HttpClient::for_counted_run()
            .map_err(|error| provider_failure("Provider HTTP client", error))?;
        Ok(Arc::new(Executor {
            host: context.host.clone(),
            config: self.0.clone(),
            http,
            run_requests,
            sessions: Arc::default(),
            tool_choices: ToolChoiceCache::default(),
            resume_consumed: Arc::default(),
            policies: Arc::default(),
            toolboxes: Arc::default(),
            approvals: context.approvals,
            has_mcp_equipment: context.document["agents"]
                .as_object()
                .is_some_and(|agents| {
                    agents.values().any(|agent| {
                        agent["harness"] == "argentic"
                            && agent["mcpServers"]
                                .as_array()
                                .is_some_and(|servers| !servers.is_empty())
                    })
                }),
        }))
    }

    fn supports_mcp_equipment(&self) -> bool {
        true
    }

    fn supports_host_approval(&self) -> bool {
        // Standalone approval steps use the host, independently of agent tools.
        true
    }
}

#[derive(Clone)]
struct Executor {
    host: HostContext,
    config: Arc<ArgenticConfig030>,
    http: HttpClient,
    run_requests: RunRequestBudget,
    // The Host creates one executor per run. The reducer serializes works
    // with the same instance ID and waits for the previous owner to join.
    sessions: Arc<session::IdleSessions>,
    tool_choices: ToolChoiceCache,
    resume_consumed: Arc<AtomicBool>,
    policies: Arc<Mutex<PolicyCache>>,
    toolboxes: Arc<Mutex<ToolboxCache>>,
    approvals: Arc<dyn crate::harness::CommandApprovals030>,
    has_mcp_equipment: bool,
}

type ToolboxCache = BTreeMap<([u8; 32], bool, bool), argentic_harness::tools::Toolbox>;
type PolicyCache = BTreeMap<String, Arc<[argentic_harness::policy::Policy]>>;

impl Executor {
    fn policies(
        &self,
        policy: &crate::permissions::EffectivePolicy,
    ) -> Result<Arc<[argentic_harness::policy::Policy]>> {
        let key = policy.fingerprint();
        let mut cache = self.policies.lock().unwrap();
        if let Some(compiled) = cache.get(&key) {
            return Ok(compiled.clone());
        }
        let compiled: Arc<[_]> = admission::compile_policy(policy)?.into();
        // Live policy can be edited during a long run. Bound the cache and
        // keep active registries valid through their own Arc.
        if cache.len() == 64 {
            cache.clear();
        }
        cache.insert(key, compiled.clone());
        Ok(compiled)
    }

    fn toolbox(
        &self,
        schema: Value,
        writes: bool,
        shell: bool,
    ) -> Result<argentic_harness::tools::Toolbox> {
        use sha2::{Digest, Sha256};
        let key = (
            Sha256::digest(serde_json::to_vec(&schema)?).into(),
            writes,
            shell,
        );
        let mut cache = self.toolboxes.lock().unwrap();
        if let Some(toolbox) = cache.get(&key) {
            return Ok(toolbox.clone());
        }
        let mut toolbox =
            argentic_harness::tools::Toolbox::new(schema).map_err(|_| missing("toolRegistry"))?;
        if writes {
            toolbox = toolbox.with_writes();
        }
        if shell {
            toolbox = toolbox.with_shell();
        }
        if cache.len() == 64 {
            cache.clear();
        }
        cache.insert(key, toolbox.clone());
        Ok(toolbox)
    }

    fn verify_evidence(&self, entry: &Value) -> Result<()> {
        let evidence: Value = serde_json::from_str(required(entry, "evidenceJson")?)?;
        if evidence["configDigest"] != self.config.fingerprint()? || evidence["version"] != VERSION
        {
            return Err(failure(
                "HARNESS_REFUSED",
                "harness",
                "The captured Argentic configuration changed",
            ));
        }
        Ok(())
    }
}

impl AgentExecutor030 for Executor {
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    fn supports_operator_hold(&self) -> bool {
        !self.has_mcp_equipment
    }

    fn prepare(&self, work: PreparedEffectiveAgentWork030) -> Result<AttestedWorkPolicy030> {
        let registry: Value = serde_json::from_str(work.registry_json())?;
        let agent = work.agent();
        let pointer = admission::agent_pointer(agent);
        let entry = registry_agent(&registry["agents"], agent)?;
        self.verify_evidence(entry)?;
        let mut definition = work.document()["agents"][agent].clone();
        if let Some(model) = entry.get("modelOverride") {
            // The registry and compiled plan bind the replacement before
            // dispatch, while the authenticated authored declaration stays intact.
            definition["model"] = model.clone();
        }
        ArgenticAdapter030(self.config.clone()).qualify_agent(&definition, &pointer)?;
        admission::validate_document(work.document(), work.document_location())?;
        let reviewer = work.policy().reviewer();
        let policies = self.policies(work.policy())?;
        let shell = admission::admit_shell(
            &policies,
            reviewer == Some(Reviewer::Model)
                || reviewer == Some(Reviewer::Person) && self.config.person_review_available,
            &pointer,
            self.config.shell_network,
        )?;
        admission::extra_roots(
            work.policy(),
            &self
                .host
                .root()
                .canonicalize()
                .map_err(|_| missing("privateRoot"))?,
            shell,
            &pointer,
        )?;
        let contract: Value = argentic_core::durable_json::value(work.contract_json())?;
        if let Some(command) = contract
            .pointer("/completionCheck/command")
            .and_then(Value::as_str)
        {
            completion::qualify_command(work.policy(), &policies, command, &pointer)?;
        }
        AttestedWorkPolicy030::new_with_response(
            work,
            ADAPTER,
            30_000.try_into().unwrap(),
            65_536.try_into().unwrap(),
            contract["planFirst"] == "ask",
            admission::required_response(&definition, &pointer)?,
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

impl Executor {
    async fn execute(
        &self,
        mut work: AgentWork030,
        events: WorkEventSink030,
        cancel: CancellationToken,
    ) -> Result<()> {
        let plan: FlowPlan030 = serde_json::from_str(&work.capture.compiled_plan_json)?;
        let document: Value = argentic_core::durable_json::value(&plan.document_json)?;
        let agent = work.attempt.agent();
        let frozen = plan
            .agents
            .iter()
            .find(|entry| entry["agentName"] == agent)
            .ok_or_else(|| missing("agent"))?;
        self.verify_evidence(frozen)?;
        let agent_model_name = required(frozen, "modelName")?;
        let model: ModelName = agent_model_name
            .parse()
            .map_err(|_| config::invalid_model("model"))?;
        let (provider, api_key) = self.config.provider(&model, self.http.clone())?;
        let provider_credential = session::credential::ProviderCredential {
            root: self.host.root(),
            value: api_key.as_deref(),
        };
        let credential = config::screened_credential(api_key.as_deref());
        let protocol = self.config.protocol_label(&model);
        let mut definition = document["agents"][agent].clone();
        let mut settings =
            self.config
                .settings_for_model(&model, &settings(&definition), "harnessSettings")?;
        let stop_cleanup_ms = self.config.stop_cleanup_ms();
        let stop_cleanup = std::time::Duration::from_millis(u64::from(stop_cleanup_ms));
        settings.cap_cancel_grace(stop_cleanup_ms / 2);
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
            &self.host,
            &work.capture,
            agent,
            &work.policy,
            &cancel,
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
        let schema = submission_schema(&definition, &contract);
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
        let project = self
            .host
            .lock_execution_tools(&work.capture.source.owner.project_id)
            .await?;
        let writable = !crate::tool_policy::agsdl_native_read_only(&captured_tools)
            && !project.tools.read_only;
        drop(project);
        let policies = self.policies(&work.policy)?;
        let reviewer = work.policy.reviewer();
        let person = self
            .config
            .person_review_available
            .then(|| self.approvals.clone());
        let shell = admission::admit_shell(
            &policies,
            reviewer == Some(Reviewer::Model)
                || reviewer == Some(Reviewer::Person) && person.is_some(),
            &admission::agent_pointer(agent),
            self.config.shell_network,
        )?;
        let (usage, usage_writer) = port::UsageJournal::new(&work);
        let usage = Arc::new(usage);
        let model_reviewer = if reviewer == Some(Reviewer::Model) {
            // The compiled name includes the host default or a run-specific override.
            let name = self
                .config
                .reviewer_model
                .as_deref()
                .unwrap_or(agent_model_name);
            let model = name
                .parse()
                .map_err(|_| config::invalid_model("/reviewerModel"))?;
            let (provider, reviewer_credential) =
                match self.config.provider(&model, self.http.clone()) {
                    Ok((provider, credential)) => (
                        Some(provider),
                        config::screened_credential(credential.as_deref()),
                    ),
                    Err(_) => (None, None),
                };
            Some(Arc::new(review::ModelReviewer {
                reasoning_effort: self.config.reviewer_effort(&model),
                model,
                model_name: name.into(),
                provider,
                person: person.clone(),
                authorization: self.approvals.clone(),
                operator: work.operator.clone(),
                events: events.clone(),
                usage: usage.clone(),
                policy_digest: work.policy.fingerprint(),
                credentials: credential
                    .iter()
                    .cloned()
                    .chain(reviewer_credential)
                    .collect(),
                recent: Mutex::default(),
                budget: Mutex::default(),
                mission: mission.clone(),
                mission_origin,
                delivered_steer: Mutex::default(),
            }))
        } else {
            None
        };
        let approvals: Option<Arc<dyn crate::harness::CommandApprovals030>> = match &model_reviewer
        {
            Some(reviewer) => Some(reviewer.clone()),
            None if reviewer == Some(Reviewer::Person) => person.clone(),
            _ => None,
        };
        let extra = admission::extra_roots(
            &work.policy,
            &self
                .host
                .root()
                .canonicalize()
                .map_err(|_| missing("privateRoot"))?,
            shell,
            &admission::agent_pointer(agent),
        )?;
        let mut roots = vec![root];
        for path in &extra {
            roots.push((path.clone(), open_extra_root(path)?));
        }
        let toolbox = self.toolbox(schema, writable, shell)?;
        let mut registry = Registry::with_toolbox(roots, policies.clone(), toolbox)
            .map_err(|_| missing("toolRegistry"))?;
        let resources = Arc::new(WorkResources::with_reporter(&settings, {
            let attempt = work.attempt.clone();
            move |event| {
                crate::agsdl_host_diagnostics030::report(json!({
                    "kind": "argentic.workResources",
                    "identity": attempt.identity(),
                    "activationId": attempt.work().activation_id,
                    "resource": event,
                }));
            }
        }));
        registry = registry.with_work_resources(resources.clone());
        if writable {
            registry = registry.with_publication_journal(Arc::new(publication::Journal::new(
                &work,
                cancel.clone(),
            )));
        }
        let local_mcp = definition["mcpServers"].as_array().is_some_and(|servers| {
            servers
                .iter()
                .filter_map(Value::as_str)
                .any(|name| document["mcpServers"][name].get("command").is_some())
        });
        #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
        if local_mcp
            && definition["mcpServers"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .any(|name| {
                    document["mcpServers"][name].get("command").is_some()
                        && crate::permissions::may_equip_mcp(&work.policy, name).unwrap_or(false)
                })
        {
            resources.admit().map_err(|error| {
                failure(
                    argentic_harness::tools::ResourceError::WorkResourceUnavailable.code(),
                    "/mcpServers",
                    &error.to_string(),
                )
            })?;
        }
        let linux_mcp = cfg!(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        )) && local_mcp;
        if shell || linux_mcp {
            registry = registry.with_shell_network(self.config.shell_network);
            if let Some(directory) = &self.config.shell_staging_directory {
                registry = registry.with_shell_staging_directory(directory.clone());
            }
        }
        let (network, network_requests) = tokio::sync::mpsc::channel(1);
        let tool_approvals = Arc::new(approval::ToolApprovals {
            network,
            approvals: approvals.clone(),
            person: person.clone(),
            live_policy: self.approvals.clone(),
            attempt: work.attempt.clone(),
            sequence: std::sync::atomic::AtomicU64::new(0),
            credential: credential.clone(),
            model: model_reviewer.is_some(),
        });
        registry = registry.with_authorizer(tool_approvals.clone());
        let skills = sources.skills().await?;
        let sources = Arc::new(tokio::sync::Mutex::new(sources));
        let scope: Value = serde_json::from_str(required(&private, "callScopeJson")?)?;
        let authored_budget = plan.steps.iter().any(|step| {
            Some(&step.address) == work.attempt.work().step.as_ref()
                && step.timeout_ms_json.is_some()
        });
        let plan_mode = match contract["planFirst"].as_str() {
            Some("auto") => PlanMode::Auto,
            Some("ask") => PlanMode::Ask,
            _ if definition["plan"] == true => PlanMode::Progress,
            _ => PlanMode::Off,
        };
        let inbox = std::mem::replace(&mut work.steer, crate::agsdl_host_steer030::channel030().1);
        let mut port = port::Port::new(
            events,
            &work,
            inbox,
            person,
            sources.clone(),
            credential.clone(),
            usage,
            definition["harnessSettings"]["requiredResponse"] == "text",
        );
        let context = self.host.clone();
        let work_store = work.operator.work_store();
        let checkpoint_enabled = continuous && self.host.argentic_session_checkpoints;
        let provider_digest = if continuous {
            provider_credential.live_digest()
        } else {
            None
        };
        // The current admission has already built its own policy and tools.
        // A checkpoint contributes only conversation to the matching instance.
        let history = if continuous {
            let restored = if let Some(resume) = session::SessionResume::from_capture(&private)? {
                resume
                    .take_history(
                        &work_store,
                        &work.attempt,
                        &work.capture.source,
                        &self.resume_consumed,
                        &provider_credential,
                    )
                    .await?
            } else {
                None
            };
            match restored {
                Some(messages) => messages,
                None => session::IdleHistory::take(&self.sessions, &instance, provider_digest)?,
            }
        } else {
            Vec::new()
        };
        let work_cancel = cancel.child_token();
        let reapers = work.operator.argentic_reapers();
        #[cfg(test)]
        let cleanup_operator = work.operator.clone();
        let overview_policy =
            if prompt::path_effect(&policies, Action::Read, workspace, Zone::Workspace)
                == Effect::Allow
            {
                tokio::select! {
                    biased;
                    _ = work_cancel.cancelled() => None,
                    result = tool_approvals.workspace_policy(&work.capture, workspace) => result?,
                }
            } else {
                None
            };
        let guidance = json!({"choices":contract["choices"],"instructionsByChoice":contract["instructionsByChoice"],
            "defaultInstructions":contract["defaultInstructions"]});
        let workspace = workspace.to_path_buf();
        let equipment_cancel = work_cancel.clone();
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        let launcher = if linux_mcp {
            Some(mcp_stdio::Launcher {
                registry: registry
                    .linux_mcp_registry()
                    .map_err(|error| failure("MCP_SANDBOX_UNAVAILABLE", "/mcpServers", &error))?,
                settings: settings.clone(),
                resources: resources.clone(),
            })
        } else {
            None
        };
        let questions = self.config.person_review_available;
        let setup = Box::pin(async move {
            crate::agsdl_host_agent_mcp030::Equipment::discover(
                &context,
                &work,
                &document,
                &definition,
                &scope,
                !writable,
                authored_budget,
                approvals,
                questions,
                crate::agsdl_host_agent_mcp030::MissingApproval::OmitTool,
                &equipment_cancel,
                #[cfg(all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                ))]
                launcher.as_ref(),
            )
            .await
        });
        let system = prompt::SystemPrompt {
            config: &self.config,
            instructions: &instructions,
            workspace: &workspace,
            extra_roots: &extra,
            policies: &policies,
            writes: writable,
            shell,
            shell_network: argentic_harness::tools::shell_network_allowed(
                &policies,
                self.config.shell_network,
            ),
            plan_mode,
            submission_required,
            submission: &guidance,
        }
        .render();
        let context_window = self.config.context_window(&model);
        let skill_definitions = tools::Tools::skills_definition(&skills);
        // Keep three quarters of the context for the mission, history and response.
        // Match the harness estimate of three bytes per token.
        let budget = context_window.unwrap_or(32_768) as usize / 4 * 3;
        let mcp_budget = budget
            .saturating_sub(system.len())
            .saturating_sub(Harness::base_tool_bytes(&registry, plan_mode, true))
            .saturating_sub(
                skill_definitions
                    .iter()
                    .map(|tool| tool.estimated_bytes())
                    .sum(),
            );
        let tools = Arc::new(tools::Tools::new(
            sources,
            skills,
            setup,
            work_cancel.clone(),
            credential.clone(),
            self.config.defer_mcp_tools,
            mcp_budget,
        ));
        let mut credentials = credential.iter().map(String::as_str).collect::<Vec<_>>();
        if let Some(reviewer) = &model_reviewer {
            credentials.extend(reviewer.credentials.iter().map(String::as_str));
        }
        let registry = Arc::new(
            registry
                .with_repository_credentials(&credentials)
                .with_extensions(skill_definitions, tools.clone())
                .map_err(|_| missing("toolRegistry"))?,
        );
        let workspace_names = match overview_policy {
            Some(policy) => registry
                .workspace_names(policy, &work_cancel)
                .await
                .unwrap_or_else(|_| {
                    if !work_cancel.is_cancelled() {
                        crate::agsdl_host_diagnostics030::report(json!({
                            "kind": "argentic.workspaceOverviewUnavailable",
                            "identity": port.attempt().identity(),
                            "activationId": port.attempt().work().activation_id,
                        }));
                    }
                    None
                }),
            None => None,
        };
        let check_workers = (!contract["completionCheck"].is_null()).then(|| {
            let shell = CompletionShell::new(
                registry.clone(),
                settings.clone(),
                &credentials,
                port.attempt().provider_attempt_id(),
            );
            let workers = shell.workers.clone();
            port.set_completion_shell(shell);
            workers
        });
        let project = registry.project_instructions(&work_cancel).await;
        if let Some((file, _)) = &project {
            port.event(Event::ProjectInstructionsLoaded { file }, &work_cancel)
                .await
                .map_err(|error| failure("ARGENTIC_WORK_FAILED", "work", &error.to_string()))?;
        }
        let workspace_overview = workspace_names
            .as_deref()
            .map(|names| prompt::workspace_overview(names, &credentials));
        let mission_messages = 1 + usize::from(reference.is_some());
        let repository_context =
            prompt::repository_context(project.clone(), workspace_overview).map(Message::User);
        let initial_context = 1 + usize::from(repository_context.is_some());
        let mut messages = Vec::with_capacity(history.len() + initial_context + mission_messages);
        messages.push(Message::System(system));
        messages.extend(repository_context);
        messages.extend(history);
        if let Some(reference) = reference {
            messages.push(Message::User(reference));
        }
        messages.push(Message::User(mission));
        let (_send, steer) = tokio::sync::mpsc::channel(1);
        let mut harness = Harness::new(provider, registry, settings)
            .with_project_instructions(project)
            .with_run_request_budget(Some(self.run_requests.clone()))
            .with_inline_think_stripping(self.config.strip_inline_think(&model))
            .with_tool_choice_cache(self.tool_choices.clone())
            .with_provider_credential(credential)
            .with_context_window(context_window)
            .with_protected_prefix_len(initial_context)
            .with_mission_message_count(mission_messages)
            .with_plan(plan_mode)
            .with_delegation()
            .with_hook(Arc::new(port.clone()));
        if let Some(reviewer) = model_reviewer {
            harness = harness.with_hook(reviewer);
        }
        let (report, deadline) = {
            let run = harness.run(
                Work {
                    model,
                    reasoning_effort: frozen["modelEffort"].as_str().map(str::to_owned),
                    messages,
                    submission_required,
                    max_corrections: u32::MAX,
                },
                &port,
                steer,
                work_cancel,
            );
            let done = CancellationToken::new();
            let reviews = tool_approvals.serve_network(network_requests, done.clone());
            let run = async {
                let _done = done.drop_guard();
                run.await
            };
            let run = async { tokio::join!(run, reviews).0 };
            tokio::pin!(run);
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    let deadline = tokio::time::Instant::now() + stop_cleanup;
                    (run.await, Some(deadline))
                }
                report = &mut run => (report, None),
            }
        };
        // Provider usage is final once the run returns; record it before reaping.
        let journal = port.usage_journal();
        if let Some(usage) = report.usage {
            journal.work(usage);
        }
        let attempt = port.attempt().clone();
        let context = self.host.clone();
        let cleanup_attempt = attempt.clone();
        let overdue = Arc::new(AtomicBool::new(false));
        let timed_out = overdue.clone();
        let retire_resources = Arc::downgrade(&resources);
        let mut cleanup = reapers.spawn(async move {
            let ((), mcp_end) = tokio::join!(
                async {
                    #[cfg(test)]
                    cleanup_operator
                        .test_yield("argentic.cleanup.workers")
                        .await;
                    report.physical_end.wait_for_workers().await;
                    if let Some(workers) = check_workers {
                        workers.close();
                        workers.wait().await;
                    }
                    context.report_argentic_publication(&cleanup_attempt, &report);
                },
                tools.close(),
            );
            // Work staging and synthetic Git caches may block on deletion.
            let registry_end =
                tokio::task::spawn_blocking(move || drop((harness, tools, resources)))
                    .await
                    .map_err(|_| missing("toolRegistry"));
            let outcome = registry_end.and(mcp_end);
            if timed_out.load(std::sync::atomic::Ordering::Acquire) {
                crate::agsdl_host_diagnostics030::report(json!({
                    "kind": "argentic.stopReaperFinished",
                    "identity": cleanup_attempt.identity(),
                    "activationId": cleanup_attempt.work().activation_id,
                    "joined": outcome.is_ok(),
                }));
            }
            (report, outcome)
        });
        // A delayed usage record must not prevent the supervisor from observing
        // physical cleanup within its Stop budget.
        let join_workers = async {
            // A normally completed run can take as long as it needs to reap.
            // Keep listening for Stop during that wait.
            if let Some(deadline) = deadline {
                (tokio::time::timeout_at(deadline, &mut cleanup).await, true)
            } else {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => (tokio::time::timeout(stop_cleanup, &mut cleanup).await, true),
                    result = &mut cleanup => (Ok(result), false),
                }
            }
        };
        let ((joined, stopping), ()) = tokio::join!(
            join_workers,
            journal.finish(usage_writer, &cancel, deadline, stop_cleanup),
        );
        let (report, cleanup) = match joined {
            Ok(result) => result.map_err(|error| {
                if stopping {
                    stop_uncertain()
                } else {
                    failure(
                        "ARGENTIC_WORK_FAILED",
                        "work",
                        &format!("Argentic cleanup failed: {error}"),
                    )
                }
            })?,
            Err(_) => {
                overdue.store(true, std::sync::atomic::Ordering::Release);
                reapers.spawn_blocking(move || {
                    if let Some(resources) = retire_resources.upgrade() {
                        resources.kill();
                    }
                });
                crate::agsdl_host_diagnostics030::report(json!({
                    "kind": "argentic.stopCleanupDeadline",
                    "identity": attempt.identity(),
                    "activationId": attempt.work().activation_id,
                    "deadlineMs": stop_cleanup_ms,
                }));
                return Err(stop_uncertain());
            }
        };
        let publication = report.publication_summary();
        if checkpoint_enabled
            && cleanup.is_ok()
            && report.outcome.is_ok()
            && publication.failed_operations == 0
        {
            let staged = tokio::select! {
                biased;
                _ = cancel.cancelled() => Ok(()),
                result = session::stage_checkpoint(
                    &work_store,
                    port.attempt(),
                    report.messages.get(initial_context..).unwrap_or_default(),
                    &self.run_requests,
                    &provider_credential,
                ) => result,
            };
            if staged.is_err() {
                crate::agsdl_host_diagnostics030::report(json!({
                    "kind": "argentic.sessionCheckpointUnavailable",
                    "identity": port.attempt().identity(),
                    "activationId": port.attempt().work().activation_id,
                }));
            }
        }
        // A failed cleanup still keeps the in-process conversation.
        if continuous {
            let idle = session::IdleHistory::sleep(
                report.messages.into_iter().skip(initial_context).collect(),
            );
            self.sessions
                .lock()
                .unwrap()
                .insert(instance, (provider_digest, idle));
        }
        cleanup?;
        match report.outcome {
            Ok(_) | Err(Failure::PlanRejected) => Ok(()),
            Err(Failure::Cancelled) if cancel.is_cancelled() || port.controller_ended() => Ok(()),
            Err(Failure::Port(code)) if code == "STORAGE" => Err(failure(
                "STORAGE",
                "work",
                "Execution storage operation failed",
            )),
            Err(Failure::Provider(error)) => Err(provider_failure(protocol, error)),
            Err(error @ Failure::ReviewDenialLimit) => {
                Err(failure("REVIEW_DENIAL_LIMIT", "work", &error.to_string()))
            }
            Err(error) => Err(failure("ARGENTIC_WORK_FAILED", "work", &error.to_string())),
        }
    }
}

fn stop_uncertain() -> crate::persistence::dto::EngineFailure {
    failure(
        crate::engine::runtime::ARGENTIC_STOP_CLEANUP_UNCERTAIN,
        "work",
        "Argentic could not confirm physical cleanup within the Stop budget",
    )
}

fn provider_failure(
    protocol: &str,
    error: argentic_harness::providers::ProviderError,
) -> crate::persistence::dto::EngineFailure {
    use argentic_harness::providers::ProviderError;
    let detail = match error {
        ProviderError::Http { status, .. } => format!("returned HTTP {status}"),
        ProviderError::Transport(_) => "transport failed".into(),
        ProviderError::Invalid(_) => "returned an invalid request or response".into(),
        ProviderError::ContextWindowExceeded
        | ProviderError::ContextBudgetExceeded { .. }
        | ProviderError::OutputLimitExceeded { .. }
        | ProviderError::Stream { .. }
        | ProviderError::Interrupted { .. }
        | ProviderError::TurnTimeout
        | ProviderError::RequestLimit
        | ProviderError::RunRequestLimit
        | ProviderError::ResponseTooLarge => error.to_string(),
        ProviderError::Cancelled => "was cancelled".into(),
    };
    failure(
        "ARGENTIC_PROVIDER",
        "provider",
        &format!("{protocol}: {detail}"),
    )
}

fn open_extra_root(path: &Path) -> Result<cap_std::fs::Dir> {
    use crate::content_io::admitted::{open_root_capability, workspace_root_identity};
    let identity = workspace_root_identity(path).map_err(|_| missing("additionalRoot"))?;
    let directory =
        open_root_capability(path, Some(identity)).map_err(|_| missing("additionalRoot"))?;
    if path.canonicalize().as_deref().ok() != Some(path) {
        return Err(missing("additionalRoot"));
    }
    Ok(directory)
}

fn admitted_root(
    capture: &crate::persistence::start030::StartCapture030,
    workspace: &Path,
) -> Result<(std::path::PathBuf, cap_std::fs::Dir)> {
    use crate::content_io::admitted::{open_root_capability, workspace_root_identity};
    let private: Value = serde_json::from_str(&capture.private_capture_json)?;
    let scope: Value = serde_json::from_str(required(&private, "callScopeJson")?)?;
    let identity = workspace_root_identity(workspace).map_err(|_| missing("workspace"))?;
    if identity.observation_key().as_deref() != scope["rootIdentity"].as_str() {
        return Err(missing("workspaceIdentity"));
    }
    let directory =
        open_root_capability(workspace, Some(identity)).map_err(|_| missing("workspace"))?;
    Ok((workspace.to_path_buf(), directory))
}

fn submission_schema(agent: &Value, contract: &Value) -> Value {
    let mut results = serde_json::Map::new();
    let mut required = Vec::new();
    for (name, result) in agent["results"].as_object().into_iter().flatten() {
        let media = result["mediaType"].as_str().unwrap_or("application/json");
        let mut schema = if argentic_core::is_json_media(media) {
            result.get("schema").cloned().unwrap_or_else(|| json!({}))
        } else {
            json!({"type":"string"})
        };
        if let (Some(schema), Some(description)) =
            (schema.as_object_mut(), result.get("description"))
        {
            schema.insert("description".into(), description.clone());
        }
        results.insert(name.clone(), schema);
        if result["required"] == true {
            required.push(name);
        }
    }
    let mut envelope = json!({"type":"object","additionalProperties":false,"required":[],
        "properties":{"results":{"type":"object","additionalProperties":false,"properties":results,"required":required}}});
    let required_fields = envelope["required"].as_array_mut().unwrap();
    if !required.is_empty() {
        required_fields.push(json!("results"));
    }
    if contract["choices"].is_array() {
        required_fields.push(json!("choice"));
        envelope["properties"]["choice"] = json!({"type":"string","enum":contract["choices"]});
    }
    if agent["instructs"] == true {
        envelope["properties"]["instructions"] =
            json!({"anyOf":[{"type":"string"},{"type":"array","items":{"type":"string"}}]});
    }
    envelope
}

fn registry_agent<'a>(agents: &'a Value, agent: &str) -> Result<&'a Value> {
    agents
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["agentName"] == agent)
        .ok_or_else(|| missing("agent"))
}

fn settings(agent: &Value) -> Value {
    let mut settings = agent
        .get("harnessSettings")
        .cloned()
        .unwrap_or_else(|| json!({}));
    // This per-agent contract is enforced by the host controller, not a loop setting.
    if let Some(fields) = settings.as_object_mut() {
        fields.remove("requiredResponse");
    }
    settings
}

fn required<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    value[name].as_str().ok_or_else(|| missing(name))
}

fn missing(field: &str) -> crate::persistence::dto::EngineFailure {
    failure(
        "CORRELATION",
        field,
        "Required Argentic work input is absent or invalid",
    )
}
