use super::{admission, approvals, CodexExecutor030};
use crate::{
    api::{self, CodexObservation},
    harness::{
        AgentExecutor030, AgentExecutorContext030, HarnessAdapter030, HarnessObservation030,
    },
    host::HostContext,
    persistence::{failure, Result},
};
use futures::future::BoxFuture;
use serde_json::{json, Value};
use std::sync::Arc;

pub(crate) struct CodexAdapter030(String);

impl CodexAdapter030 {
    pub(crate) fn new() -> Self {
        Self(approvals::module030())
    }
}

impl HarnessAdapter030 for CodexAdapter030 {
    fn id(&self) -> &str {
        "codex"
    }
    fn adapter_id(&self) -> &str {
        api::CODEX_ADAPTER
    }
    fn session_capabilities(&self) -> Option<crate::harness::SessionCapabilities> {
        Some(crate::harness::SessionCapabilities::CODEX)
    }
    fn module_json(&self) -> &str {
        &self.0
    }

    fn qualify_agent(&self, agent: &Value, pointer: &str) -> Result<()> {
        admission::codex_permissions030(&agent["permissions"], &format!("{pointer}/permissions"))?;
        if agent["planFirst"] == "ask" {
            return Err(failure(
                "HARNESS_CAPABILITY",
                &format!("{pointer}/planFirst"),
                "agsdl.execution.codexPlanAsk030",
            ));
        }
        Ok(())
    }

    fn validate_document(&self, document: &Value, location: Option<&url::Url>) -> Result<()> {
        admission::validate_codex_document_at030(document, location)
    }

    fn observe<'a>(
        &'a self,
        host: &'a HostContext,
        scope: &'a Value,
        read_only: bool,
    ) -> BoxFuture<'a, Result<HarnessObservation030>> {
        Box::pin(async move {
            if let Some(observed) = api::observe_codex(host, scope, read_only).await? {
                return Ok(observation(&observed));
            }
            let status = api::codex_status(host).await;
            // Return fixed operator guidance, never the executable's raw
            // version, output, private paths or account information.
            let message = match status.code.as_str() {
                "CODEX_NOT_INSTALLED" => "Select the native executable of an official Codex package with ARGENTIC_CODEX_EXECUTABLE",
                "CODEX_PLATFORM_UNQUALIFIED" => "This Codex profile requires Linux ARM64 or macOS ARM64",
                "CODEX_VERSION_UNQUALIFIED" => "Use Codex 0.167.x, or exactly 0.171.0 or 0.180.0 with the read-only profile on ARM64",
                "CODEX_PACKAGE_INCOMPLETE" => "Install the complete official Codex package with its matching native helpers",
                "CODEX_PROFILE_UNQUALIFIED" => "Check the private Codex profile and its read-only policy. On Linux keep host data and workspace outside /tmp",
                "CODEX_SANDBOX_UNQUALIFIED" => "The native Codex tool sandbox could not be verified on this host",
                "CODEX_AUTH_VERSION_UNQUALIFIED" => "External Codex authentication requires exactly 0.167.0. Use the private login for other qualified versions",
                "CODEX_LOGIN_REQUIRED" => "Sign in to the private Codex profile for this data directory",
                _ => "The private Codex profile is unavailable. Check the native profile requirements in HOST.md",
            };
            Err(failure(&status.code, "engine", message))
        })
    }

    fn validate_observation(
        &self,
        document: &Value,
        scope: &Value,
        observed: &HarnessObservation030,
    ) -> Result<()> {
        validate_captured_observation(
            document,
            scope,
            &observed.version,
            !observed.models.is_empty(),
        )
    }

    fn executor(&self, context: AgentExecutorContext030<'_>) -> Result<Arc<dyn AgentExecutor030>> {
        Ok(Arc::new(
            CodexExecutor030::new(context.host.clone())
                .with_mcp_equipment(context.document)
                .with_approvals(context.approvals),
        ))
    }

    fn supports_host_approval(&self) -> bool {
        // Workflow approvals run in the host, including with a read-only
        // Codex profile. Native tool requests keep their separate checks.
        cfg!(all(
            any(target_os = "macos", target_os = "linux"),
            target_arch = "aarch64"
        ))
    }
    fn supports_mcp_equipment(&self) -> bool {
        true
    }

    fn opt_in_error(&self) -> crate::persistence::dto::EngineFailure {
        failure(
            "CODEX_OPT_IN_REQUIRED",
            "source",
            "Explicit Codex opt-in is required for preflight or Start",
        )
    }
}

pub(crate) fn validate_observation(
    document: &Value,
    scope: &Value,
    observed: &CodexObservation,
) -> Result<()> {
    let document_location = crate::capture::document_location(scope)?;
    admission::validate_codex_document_at030(document, document_location.as_ref())?;
    validate_captured_observation(
        document,
        scope,
        &observed.version,
        !observed.models.is_empty(),
    )
}

fn validate_captured_observation(
    document: &Value,
    scope: &Value,
    version: &str,
    has_models: bool,
) -> Result<()> {
    crate::agsdl_host_content030::qualify_harness_skill_folders(document, scope, "codex")?;
    if !crate::api::qualified_codex_version(version) || !has_models {
        return Err(failure(
            "CODEX_VERSION_UNQUALIFIED",
            "/agents",
            "Codex observation is outside the qualified version or catalogue",
        ));
    }
    Ok(())
}

pub(crate) fn observation(observed: &CodexObservation) -> HarnessObservation030 {
    let adapter = crate::agsdl_host_codex::ADAPTER;
    let evidence = json!({"adapterId":adapter,"version":observed.version,"profileDigest":observed.profile.digest,"accountDigest":observed.account_digest,"kind":"native-codex"});
    let evidence_json = evidence.to_string();
    let capabilities = ["result-submission", "continuity", "permission-enforcement", "contained-stop", "response-attribution", "instructions", "resources", "model.name", "model.effort", "instance.new", "delivery.queue", "delivery.steer", "answer-timeout", "reviewer.person", "planFirst.auto", "completion-check", "skills", "mcpServers", "harness-settings"]
        .into_iter().filter(|name| match *name {
            "completion-check" => cfg!(all(target_os = "macos", target_arch = "aarch64")),
            "skills" => observed.version == "0.167.0" && crate::content_io::file_helper::qualified_platform(),
            _ => true,
        }).map(|name| json!({"name":name,"support":if matches!(name, "resources" | "planFirst.auto") {"approximate"} else {"native"},"evidenceJson":evidence_json})).collect::<Vec<_>>();
    let default = observed
        .models
        .iter()
        .find(|model| model.is_default == Some(true))
        .map(|model| model.name.clone());
    let models = observed.models.iter().map(|model| json!({"name":model.name,"efforts":model.efforts,"defaultEffort":model.default_effort})).collect::<Vec<_>>();
    HarnessObservation030 {
        version: observed.version.clone(),
        models,
        default_model: default,
        capabilities,
        evidence,
        version_receipt: observed.profile.digest.clone(),
        fingerprint: json!({"profile":observed.profile.identity(),"accountDigest":observed.account_digest,"models":observed.models,"version":observed.version}),
    }
}
