//! Compiler input and report types.

use super::{EngineEntry, EngineSourceRevision, JsonText, McpServerQualification};
use crate::{
    capture::ModelOverride,
    persistence::{
        dto::EngineVersions,
        flow030::{Address030, Handler030, Join030, Route030, Scope030, Step030},
    },
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// The compiler output and the engine generation that produced it.
#[derive(Debug, Clone)]
pub struct Compilation {
    /// Opaque engine generation used to correlate native Start.
    pub generation: String,
    /// Static validation, runtime qualification and the compiled plan, if available.
    pub report: CompileReport,
}

/// A native compiler registry. Observations describe the host's catalogue and
/// carry no authority to start work.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompileRegistry {
    /// Registry format identifier.
    pub format: String,
    /// Opaque version of the captured observations.
    pub version: String,
    /// Harness module declarations available to the compiler.
    pub modules: Vec<RegistryModule>,
    /// Installation and model observations by harness.
    pub harnesses: Vec<HarnessCatalogue>,
    /// The observed settings of each authored agent.
    pub agents: Vec<RegistryAgent>,
    /// Optional host capability observations.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_capabilities: Option<Vec<RegistryCapability>>,
}

impl CompileRegistry {
    /// Initialize an empty registry with the native compiler format and caller's version.
    pub fn new(version: impl Into<String>) -> Self {
        Self {
            format: "macro-agsdl-registry/030".into(),
            version: version.into(),
            modules: Vec::new(),
            harnesses: Vec::new(),
            agents: Vec::new(),
            host_capabilities: None,
        }
    }
}

/// A harness module in the native compiler registry.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RegistryModule {
    /// Registered harness name.
    pub harness: String,
    /// Edition-specific module declaration.
    pub module_json: JsonText,
}

/// A host or harness capability observation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RegistryCapability {
    /// Capability identifier.
    pub name: String,
    /// Advertised support level.
    pub support: CapabilitySupport,
    /// Opaque, capability-specific evidence.
    pub evidence_json: JsonText,
}

/// Support level advertised by the observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CapabilitySupport {
    /// Implemented by the runtime.
    Native,
    /// Implemented with documented limitations.
    Approximate,
    /// Unavailable.
    Absent,
}

/// Descriptive installation and model catalogue for a harness.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HarnessCatalogue {
    /// Harness identifier.
    pub harness: String,
    /// Version reported by the installed harness.
    pub version: Option<String>,
    /// Whether the harness was found.
    pub installation: HarnessInstallation,
    /// Native adapter identifier, if any.
    pub adapter_id: Option<String>,
    /// Whether the observation qualifies for native execution.
    pub qualified: bool,
    /// Observed capabilities.
    pub capabilities: Vec<RegistryCapability>,
    /// Advertised models.
    pub models: Vec<HarnessModel>,
    /// Default model name, if advertised.
    pub default_model: Option<String>,
}

/// Whether a harness installation could be located.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HarnessInstallation {
    /// The harness was found.
    Available,
    /// The harness was absent from the search path.
    Missing,
}

/// A model and its advertised effort levels.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HarnessModel {
    /// Model identifier.
    pub name: String,
    /// Supported effort levels.
    pub efforts: Vec<String>,
    /// The default effort when the caller leaves it unset.
    pub default_effort: Option<String>,
    /// Whether Codex selected this as its default model, when reported.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_default: Option<bool>,
}

/// An agent declaration and the exact observations used to qualify it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RegistryAgent {
    /// Authored agent name.
    pub agent_name: String,
    /// Authored agent declaration, bound by exact comparison.
    pub agent_declaration_json: JsonText,
    /// Harness-specific settings, excluding credentials.
    pub settings_json: JsonText,
    /// Captured permissions receipt.
    pub permissions_json: JsonText,
    /// Captured workspace scope receipt.
    pub scope_json: JsonText,
    /// Adapter-specific qualification evidence.
    pub evidence_json: JsonText,
    /// Capture provenance receipt.
    pub provenance_json: JsonText,
    /// Optional model chosen by the host for this run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_override: Option<ModelOverride>,
}

/// The compiler's static and native runtime assessments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(deny_unknown_fields)]
pub struct CompileReport {
    /// Authored document validity.
    #[serde(rename = "static")]
    pub static_assessment: StaticAssessment,
    /// Qualification against the captured registry.
    pub runtime: RuntimeAssessment,
    /// Compiled graph, when compilation reached that stage.
    pub plan: Option<CompiledPlan>,
    /// Exact compiler encoding used for the native capture.
    pub compiled_plan_json: Option<JsonText>,
    /// Whether the registered native product runtime can execute the plan.
    pub product_runtime_available: bool,
    /// Exact input registry encoding retained for native Start.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub captured_registry_json: Option<JsonText>,
    /// Validation for an explicitly supplied Start entry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entry_validation: Option<EntryValidation>,
    /// Validation of a native delivery ticket, when supplied.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery_validation: Option<DeliveryValidation>,
    /// Correlation with a native call ticket, when supplied.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call_validation: Option<CallValidation>,
}

impl CompileReport {
    /// AgSDL edition used for the compiled plan, when present.
    pub fn edition(&self) -> Option<&str> {
        self.plan
            .as_ref()
            .map(|plan| plan.versions.contract.as_str())
    }

    /// The exact captured registry decoded into registry records.
    pub fn captured_registry(&self) -> crate::persistence::Result<Option<CompileRegistry>> {
        self.captured_registry_json
            .as_ref()
            .map(|registry| serde_json::from_str(registry.as_str()).map_err(Into::into))
            .transpose()
    }
}

/// An assembled compiled plan with typed source, edition, agents and graph.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledPlan {
    /// Native compiled plan format identifier.
    pub format: String,
    /// AgSDL contract and native component versions.
    pub versions: EngineVersions,
    /// Authenticated input revision.
    pub source: EngineSourceRevision,
    /// Authored document as captured by the compiler.
    pub document_json: JsonText,
    /// Captured schema-bound run input, if the authored edition declares one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_input_json: Option<JsonText>,
    /// Effective model and harness observations for the plan's agents.
    pub agents: Vec<CompiledAgent>,
    /// Entry step, when the document declares a flow.
    pub entry: Option<Address030>,
    /// Compiled flow and composition scopes.
    pub scopes: Vec<Scope030>,
    /// Compiled steps.
    pub steps: Vec<Step030>,
    /// Compiled graph routes in reduction order.
    pub routes: Vec<Route030>,
    /// Join definitions.
    pub joins: Vec<Join030>,
    /// Failure handlers.
    pub handlers: Vec<Handler030>,
    /// Exact schema contracts for graphless agent submission, keyed by agent name.
    pub graphless_submission_contracts: BTreeMap<String, JsonText>,
}

/// A qualified agent with the model resolved during compilation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(deny_unknown_fields)]
pub struct CompiledAgent {
    /// Exact registry observation correlated to the authored agent.
    #[serde(flatten)]
    pub observation: RegistryAgent,
    /// Observed harness identifier.
    pub harness: String,
    /// Installed harness version.
    pub harness_version: String,
    /// Qualified native adapter.
    pub adapter_id: String,
    /// Effective model name.
    pub model_name: String,
    /// Effective model effort, when supported.
    pub model_effort: Option<String>,
}

/// Static validation of an authored document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct StaticAssessment {
    /// Whether the document passed validation.
    pub valid: bool,
    /// The compiler's diagnostics in report order.
    pub diagnostics: Vec<CompileDiagnostic>,
}

/// Native qualification of a document against a registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(deny_unknown_fields)]
pub struct RuntimeAssessment {
    /// Runtime profile identifier.
    pub profile: String,
    /// Version of the observed registry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub registry_version: Option<String>,
    /// Identity of the source assessed by the compiler.
    pub source: EngineSourceRevision,
    /// Whether the runtime can support the plan.
    pub supported: bool,
    /// Capability diagnostics in report order.
    pub diagnostics: Vec<CompileDiagnostic>,
    /// Checks deferred to native admission.
    pub unassessed: Vec<String>,
}

/// A compiler finding with an authored location when available.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct CompileDiagnostic {
    /// Stable compiler diagnostic code.
    pub code: String,
    /// Assembled JSON pointer, when supplied by the compiler.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pointer: Option<String>,
    /// Source path, when the compiler reports a path instead of a pointer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Human-readable diagnostic text.
    pub message: String,
    /// Reported severity. Some runtime diagnostics omit it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub severity: Option<DiagnosticSeverity>,
    /// Flow step address, when the finding concerns a step.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<Vec<String>>,
}

impl CompileDiagnostic {
    /// Location suitable for looking up the original source component.
    pub fn location(&self) -> &str {
        self.pointer
            .as_deref()
            .or(self.path.as_deref())
            .unwrap_or("")
    }
}

/// Compiler diagnostic severity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum DiagnosticSeverity {
    /// Blocks validation or qualification.
    Error,
    /// A finding that allows compilation to continue.
    Warning,
}

/// Validation of a Start entry message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(deny_unknown_fields)]
pub struct EntryValidation {
    /// Original message text, if an entry was supplied.
    pub message_json: Option<JsonText>,
    /// Whether the entry passed the compile-time checks.
    pub valid: bool,
    /// Whether the entry matches the required message shape.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shape_valid: Option<bool>,
    /// Checks left to native admission. Absent on a bounded refusal report.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unassessed: Option<Vec<String>>,
}

/// Message addressed to an agent in a native delivery check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliveryValidationInput {
    /// Authored name of the receiving agent.
    pub agent_name: String,
    /// Original delivery message.
    pub message_json: JsonText,
}

/// Compile-time validation of a native delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(deny_unknown_fields)]
pub struct DeliveryValidation {
    /// Native delivery ticket echoed for correlation.
    ///
    /// The raw compiler entry point also echoes malformed tickets.
    pub input: Value,
    /// Whether the delivery passed the compile-time checks.
    pub valid: bool,
    /// Whether the message matches the required shape.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shape_valid: Option<bool>,
    /// Checks left to native admission, if assessed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unassessed: Option<Vec<String>>,
}

impl DeliveryValidation {
    /// Decode the echoed delivery ticket, which can be malformed on rejection.
    pub fn delivery(&self) -> crate::persistence::Result<DeliveryValidationInput> {
        Ok(serde_json::from_value(self.input.clone())?)
    }
}

/// Correlation with a native call ticket. Native routing prepares actual calls.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct CallValidation {
    /// Opaque ticket echoed from the native call adapter.
    pub input: Value,
    /// Placeholder left null by the compiler.
    pub prepared: Option<()>,
}

/// The standalone host's compile result with descriptive MCP qualification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(deny_unknown_fields)]
pub struct PreflightReport {
    /// Static and runtime compiler output, in the existing flat wire envelope.
    #[serde(flatten)]
    pub compilation: CompileReport,
    /// Server qualification by authored MCP server name.
    pub mcp_qualification: BTreeMap<String, McpServerQualification>,
}

/// Compile-time checks to perform in addition to compiling the authored document.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CompileChecks {
    /// Omit this field for no Start check. Supply Some(None) to check a Start without an entry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_entry: Option<Option<EngineEntry>>,
    /// Optional native delivery to validate against the document.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery_input: Option<DeliveryValidationInput>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{api::EngineSourceOwner, Engine};
    use sha2::{Digest, Sha256};

    #[tokio::test]
    async fn typed_registry_preserves_entry_number_tokens_in_compile_report() {
        let authored = r#"{"contract":"agsdl-0.3.0","id":"typed","agents":{}}"#;
        let source = EngineSourceRevision {
            owner: EngineSourceOwner {
                project_id: "project".into(),
                plan_id: "plan".into(),
                branch: "main".into(),
            },
            revision: "1".into(),
            source_sha256: format!("{:x}", Sha256::digest(authored)),
        };
        let engine = Engine::default();
        let registry = CompileRegistry::new("registry-1");
        // Even a rejected entry must echo the original bytes intact.
        let number = r#"{"data":9007199254740993123456789.0012300e+99}"#;
        let checks = CompileChecks {
            start_entry: Some(Some(EngineEntry {
                delivery_id: "entry".into(),
                message_json: number.into(),
            })),
            delivery_input: None,
        };
        let report = engine
            .compile_document_with_harnesses(
                source,
                authored.into(),
                &registry,
                &checks,
                &crate::harness::HarnessRegistry030::with_codex(),
            )
            .await
            .unwrap()
            .report;
        let entry = report.entry_validation.unwrap();
        assert_eq!(
            entry.message_json.unwrap().fragment().unwrap().get(),
            number
        );
    }
}
