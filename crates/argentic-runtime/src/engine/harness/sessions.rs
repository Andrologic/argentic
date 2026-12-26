//! Adapter session operations and the subset attested for one frozen plan.
use super::{HarnessAdapter030, HarnessObservation030, HarnessRegistry030, Registration};
use crate::{
    engine::work::admission::qualified_observation030,
    persistence::{failure, Result},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const PROFILE: &str = "argentic.session.v1";

/// Session operations exposed by a host adapter. A registered profile is an
/// upper bound. An installation, document or policy can further restrict it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionCapabilities {
    /// Isolate the history of each `instance: new` activation.
    pub new_instance: bool,
    /// Preserve shared or named instance history within one live supervisor.
    pub continuity: bool,
    /// Serialize successive work on the same instance.
    pub queue: bool,
    /// Attempt delivery to a running turn with the AgSDL queue fallback.
    pub steer: bool,
    /// Interrupt and resume work under the same live operator and supervisor.
    pub operator_hold: bool,
    /// Stop the local work and join its contained descendants.
    pub contained_stop: bool,
    /// Support restoring a verified checkpoint after process exit. This
    /// requires retained evidence for the particular activation.
    pub restart_checkpoint: bool,
    /// Change the model of an existing instance without another Start.
    pub change_model: bool,
    /// Identify the final turn and validated results in the work journal.
    pub accepted_response: bool,
}

impl SessionCapabilities {
    pub(crate) const CLI: Self = Self {
        new_instance: true,
        continuity: true,
        queue: true,
        steer: false,
        operator_hold: false,
        contained_stop: true,
        restart_checkpoint: false,
        change_model: false,
        accepted_response: true,
    };
    pub(crate) const CODEX: Self = Self {
        steer: true,
        operator_hold: true,
        ..Self::CLI
    };
    pub(crate) const ARGENTIC: Self = Self {
        restart_checkpoint: true,
        ..Self::CODEX
    };

    /// Older captures and extensions without a declared profile stay unknown.
    pub(crate) fn retained(observation: &Value) -> Result<Option<Self>> {
        let Some(profile) = native(observation, PROFILE) else {
            return Ok(None);
        };
        let evidence = profile["evidenceJson"].as_str().ok_or_else(mismatch)?;
        Ok(Some(serde_json::from_str(evidence)?))
    }
}

impl HarnessRegistry030 {
    /// Only bundled executors can attest that a joined `new` instance has
    /// neither state nor a provider allowance that a later Start must inherit.
    pub(crate) fn require_discardable(
        &self,
        registry: &Value,
        agent: &str,
        harness: &str,
    ) -> Result<()> {
        let registration = self.0.get(harness).ok_or_else(mismatch)?;
        if !matches!(registration, Registration::Codex(_) | Registration::Cli(_)) {
            return Err(mismatch());
        }
        let adapter = registration.adapter();
        let observed = qualified_observation030(registry, agent, harness, adapter.adapter_id())?;
        let profile = SessionCapabilities::retained(observed)?.ok_or_else(mismatch)?;
        let supported = adapter.session_capabilities().ok_or_else(mismatch)?;
        if [profile, supported]
            .iter()
            .any(|s| !s.new_instance || !s.contained_stop || !s.accepted_response)
            || [
                "instance.new",
                "contained-stop",
                "response-attribution",
                "result-submission",
            ]
            .iter()
            .any(|name| native(observed, name).is_none())
        {
            return Err(mismatch());
        }
        Ok(())
    }

    /// Recheck local installation evidence before changing owners. Do not
    /// launch a CLI, recover a provider session or spend a provider request.
    pub(crate) async fn check_discardable_installation(
        &self,
        host: &crate::host::HostContext,
        workspace: &std::path::Path,
        harness: &str,
        frozen: &Value,
    ) -> Result<()> {
        match self.0.get(harness) {
            Some(Registration::Cli(cli)) => cli.check_wait_installation(workspace, frozen).await,
            Some(Registration::Codex(_)) => {
                let version = frozen["harnessVersion"]
                    .as_str()
                    .ok_or_else(mismatch)?
                    .to_owned();
                let evidence = argentic_core::durable_json::value(
                    frozen["evidenceJson"].as_str().ok_or_else(mismatch)?,
                )?;
                let host = host.clone();
                let profile = tokio::task::spawn_blocking(move || {
                    crate::agsdl_host_codex::profile::prepare(&host, &version)
                })
                .await
                .map_err(|_| mismatch())??;
                let account = evidence["accountDigest"]
                    .as_str()
                    .and_then(|s| {
                        s.strip_prefix(crate::agsdl_host_codex::protocol::ACCOUNT_DIGEST_PREFIX)
                    })
                    .ok_or_else(mismatch)?;
                if evidence["kind"] != "native-codex"
                    || evidence["adapterId"] != frozen["adapterId"]
                    || evidence["version"] != frozen["harnessVersion"]
                    || evidence["profileDigest"] != profile.digest
                    || account.len() != 64
                    || !account
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                {
                    return Err(mismatch());
                }
                Ok(())
            }
            _ => Err(mismatch()),
        }
    }

    /// Compile against the intersection of installed capabilities and adapter
    /// support. Keep the profile inside the versioned registry so re-opening a
    /// database never requires a live CLI or a fresh provider observation.
    pub(crate) fn qualify_sessions(
        &self,
        adapter: &dyn HarnessAdapter030,
        document: &Value,
        observation: &mut HarnessObservation030,
    ) -> Result<()> {
        let caps = &mut observation.capabilities;
        if caps.iter().any(|entry| entry["name"] == PROFILE) {
            return Err(mismatch());
        }
        let Some(mut profile) = adapter.session_capabilities() else {
            return Ok(());
        };
        for (name, enabled) in [
            ("instance.new", &mut profile.new_instance),
            ("continuity", &mut profile.continuity),
            ("delivery.queue", &mut profile.queue),
            ("delivery.steer", &mut profile.steer),
            ("contained-stop", &mut profile.contained_stop),
        ] {
            if !*enabled {
                caps.retain(|entry| entry["name"] != name);
            } else {
                *enabled = caps
                    .iter()
                    .any(|entry| entry["name"] == name && entry["support"] == "native");
            }
        }
        // The supervisor installs a single operator gate for all its executors.
        // A CLI or an executor with MCP equipment disables holds for the run.
        profile.operator_hold &= document["contract"]
            .as_str()
            .is_some_and(argentic_core::uses_040_flow)
            && document["agents"].as_object().is_some_and(|agents| {
                agents.values().all(|agent| {
                    !agent["mcpServers"]
                        .as_array()
                        .is_some_and(|servers| !servers.is_empty())
                        && agent["harness"]
                            .as_str()
                            .and_then(|id| self.get(id))
                            .and_then(|a| a.session_capabilities())
                            .is_some_and(|s| s.operator_hold)
                })
            });
        caps.push(json!({"name":PROFILE,"support":"native","evidenceJson":serde_json::to_string(&profile)?}));
        Ok(())
    }
}

fn mismatch() -> crate::persistence::dto::EngineFailure {
    failure("CORRELATION", "harness", "Inconsistent session observation")
}

pub(crate) fn captured_observation<'a>(registry: &'a Value, agent: &Value) -> Result<&'a Value> {
    let observed = qualified_observation030(
        registry,
        agent["agentName"].as_str().ok_or_else(mismatch)?,
        agent["harness"].as_str().ok_or_else(mismatch)?,
        agent["adapterId"].as_str().ok_or_else(mismatch)?,
    )?;
    if observed["version"] != agent["harnessVersion"] {
        return Err(mismatch());
    }
    Ok(observed)
}

fn native<'a>(observation: &'a Value, name: &str) -> Option<&'a Value> {
    observation["capabilities"]
        .as_array()?
        .iter()
        .find(|entry| entry["name"] == name && entry["support"] == "native")
}

/// Dynamic messages lack an authored step for the compiler to qualify.
pub(crate) fn require_delivery(
    registry_json: &str,
    agents: &[Value],
    agent: &str,
    delivery: &str,
) -> Result<()> {
    let frozen = agents
        .iter()
        .find(|entry| entry["agentName"] == agent)
        .ok_or_else(mismatch)?;
    let registry = argentic_core::durable_json::value(registry_json)?;
    let observation = captured_observation(&registry, frozen)?;
    let capability = format!("delivery.{delivery}");
    if native(observation, &capability).is_none() {
        return Err(failure(
            "HARNESS_CAPABILITY",
            "delivery",
            &format!("The captured adapter lacks native support for {capability}"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::{CliAdapter030, CliHarness030};
    use std::sync::Arc;

    #[test]
    fn public_registration_cannot_mint_or_replace_the_native_recovery_profile() {
        use crate::agsdl_host_codex030::registration::CodexAdapter030;
        let mut bundled = HarnessRegistry030::with_codex();
        let adapter = bundled.get("codex").unwrap();
        let mut observed = crate::agsdl_host_codex030::registration::observation(
            &crate::api::synthetic_codex_observation(),
        );
        bundled
            .qualify_sessions(adapter, &json!({}), &mut observed)
            .unwrap();
        let mut evidence = json!({
            "harnesses":[{"harness":"codex","adapterId":adapter.adapter_id(),"installation":"available",
                "qualified":true,"capabilities":observed.capabilities}],
            "agents":[{"agentName":"writer"}],
        });
        let capable = |registry: &HarnessRegistry030, evidence: &Value| {
            registry
                .require_discardable(evidence, "writer", "codex")
                .is_ok()
        };
        assert!(capable(&bundled, &evidence));
        let same_identity = Arc::new(CodexAdapter030::new());
        assert!(bundled.register(same_identity.clone()).is_err());
        assert!(capable(&bundled, &evidence));
        let mut custom = HarnessRegistry030::default();
        custom.register(same_identity).unwrap();
        assert!(!capable(&custom, &evidence));
        evidence["harnesses"][0]["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|cap| cap["name"] != "contained-stop");
        assert!(!capable(&bundled, &evidence));
    }

    #[test]
    fn session_profile_intersects_native_evidence_and_run_wide_hold_support() {
        let mut registry = HarnessRegistry030::with_codex();
        let cli = CliAdapter030::new(
            CliHarness030::OpenCode,
            serde_json::from_value(json!({"models":["local/fixture"]})).unwrap(),
        )
        .unwrap();
        registry.register(Arc::new(cli)).unwrap();
        let profile = |id: &str, doc: &Value, installed_steer: bool| {
            let adapter = registry.get(id).unwrap();
            let mut observed = crate::agsdl_host_codex030::registration::observation(
                &crate::api::synthetic_codex_observation(),
            );
            if !installed_steer {
                observed
                    .capabilities
                    .retain(|entry| entry["name"] != "delivery.steer");
            }
            registry
                .qualify_sessions(adapter, doc, &mut observed)
                .unwrap();
            let frozen = json!({"capabilities":observed.capabilities});
            let profile = SessionCapabilities::retained(&frozen).unwrap().unwrap();
            assert_eq!(native(&frozen, "delivery.steer").is_some(), profile.steer);
            assert!(registry
                .qualify_sessions(adapter, doc, &mut observed)
                .is_err());
            profile
        };
        let mut doc = json!({"contract":"agsdl-0.4.0","agents":{"a":{"harness":"codex"}}});
        assert_eq!(profile("codex", &doc, true), SessionCapabilities::CODEX);
        assert!(!profile("codex", &doc, false).steer);
        doc["agents"]["a"]["mcpServers"] = json!(["tools"]);
        assert!(!profile("codex", &doc, true).operator_hold);
        doc["agents"]["a"]
            .as_object_mut()
            .unwrap()
            .remove("mcpServers");
        doc["agents"]["b"] = json!({"harness":"opencode"});
        assert!(!profile("codex", &doc, true).operator_hold);
        assert_eq!(profile("opencode", &doc, true), SessionCapabilities::CLI);
    }
}
