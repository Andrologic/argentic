//! Synthetic harness identity and admission checks for native conformance tests.
use crate::persistence::{
    failure,
    flow030::{FlowEffect030, FlowEffectKind030},
    Result,
};

const ADAPTER: &str = "macro-example030-qa/1";
const VERSION: &str = "1.0.0";
/// Issued by the adapter itself, not deserialized from a registry or IPC.
pub(crate) struct ExampleObservation030 {
    _private: (),
}

pub(crate) struct ExampleAdapter030;

/// Synthetic test admission has no external effects. Recheck the captured
/// owner/scope and exact pinned declaration in SQL callers.
pub(crate) fn qualify_synthetic_call030(
    capture: &crate::persistence::start030::StartCapture030,
    effect: &FlowEffect030,
    declaration: &str,
) -> Result<()> {
    let denied = || {
        failure(
            "AUTHORITY",
            "call",
            "Synthetic call is outside native QA capture",
        )
    };
    if effect.identity != capture.identity {
        return Err(denied());
    }
    let private: serde_json::Value = serde_json::from_str(&capture.private_capture_json)?;
    let scope: serde_json::Value =
        serde_json::from_str(private["callScopeJson"].as_str().ok_or_else(denied)?)?;
    scope["root"].as_str().ok_or_else(denied)?;
    if scope["sourceOwner"] != serde_json::to_value(&capture.source.owner)?
        || scope["projectId"].as_str() != Some(&capture.source.owner.project_id)
    {
        return Err(denied());
    }
    let _: serde_json::Value =
        serde_json::from_str(private["callPermissionsJson"].as_str().ok_or_else(denied)?)?;
    let plan: crate::persistence::flow030::FlowPlan030 =
        serde_json::from_str(&capture.compiled_plan_json)?;
    let FlowEffectKind030::Start {
        step: Some(address),
        agent: None,
        ..
    } = &effect.kind
    else {
        return Err(denied());
    };
    if plan
        .steps
        .iter()
        .filter(|s| {
            s.address == *address && s.r#type == "call" && s.declaration_json == declaration
        })
        .count()
        != 1
    {
        return Err(denied());
    }
    let call: serde_json::Value = serde_json::from_str(declaration)?;
    if !(call["command"].is_string() ^ call["mcp"].is_object())
        || !crate::engine::fixtures::scenario::PinnedScenario030::recognizes_document(
            &capture.authored_source,
        )?
    {
        return Err(denied());
    }
    Ok(())
}

impl ExampleAdapter030 {
    pub(crate) fn observe() -> ExampleObservation030 {
        ExampleObservation030 { _private: () }
    }
}

#[allow(clippy::too_many_arguments)]
impl ExampleObservation030 {
    pub(crate) fn adapter_id(&self) -> &'static str {
        ADAPTER
    }
    pub(crate) fn version(&self) -> &'static str {
        VERSION
    }

    /// Build transport observations from this adapter and the native source
    /// lock. The later 036 writer still obtains and checks actual 03 policy.
    pub(crate) fn registry(
        &self,
        document: &serde_json::Value,
        authored_source: &str,
        source_sha256: &str,
        scope: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        use sha2::{Digest, Sha256};
        if format!("{:x}", Sha256::digest(authored_source.as_bytes())) != source_sha256
            || argentic_core::durable_json::value(authored_source)? != *document
        {
            return Err(failure(
                "CORRELATION",
                "example",
                "Native example source differs",
            ));
        }
        let agents = document
            .get("agents")
            .and_then(serde_json::Value::as_object)
            .ok_or_else(|| failure("CORRELATION", "example", "Example agents are absent"))?;
        if !crate::engine::fixtures::scenario::PinnedScenario030::recognizes_document(
            authored_source,
        )? || agents.is_empty()
            || agents.values().any(|agent| {
                agent.get("harness").and_then(serde_json::Value::as_str) != Some("example")
            })
        {
            return Err(failure(
                "HARNESS_REFUSED",
                "example",
                "Example declarations are outside the pinned QA scenarios",
            ));
        }
        // This module describes the pinned conformance language. Only the
        // separately observed capabilities qualify this in-process QA adapter.
        let module = if document["contract"]
            .as_str()
            .is_some_and(argentic_core::uses_040_flow)
        {
            include_str!("../../../../tests/fixtures/conformance-040/modules/example/module.json")
        } else {
            include_str!("../../../../tests/fixtures/conformance/modules/example/module.json")
        };
        let evidence = serde_json::json!({"adapterId":ADAPTER,"sourceSha256":source_sha256,"kind":"native-example-qa"}).to_string();
        let capabilities = [
            "result-submission",
            "continuity",
            "permission-enforcement",
            "contained-stop",
            "response-attribution",
            "resources",
            "delivery.queue",
            "delivery.steer",
            "instance.new",
            "answer-timeout",
            "planFirst.ask",
            "reviewer.person",
        ]
        .iter()
        .map(|name| {
            let capability_evidence = match *name {
                "delivery.queue" => serde_json::json!({
                    "adapterId":ADAPTER, "sourceSha256":source_sha256,
                    "kind":"host-reducer-queue"
                })
                .to_string(),
                "instance.new" => serde_json::json!({
                    "adapterId":ADAPTER, "sourceSha256":source_sha256,
                    "kind":"native-example-qa", "instance":"fresh-per-work"
                })
                .to_string(),
                _ => evidence.clone(),
            };
            serde_json::json!({"name":name,"support":"native","evidenceJson":capability_evidence})
        })
        .collect::<Vec<_>>();
        let observed = agents.iter().map(|(name, agent)| {
            serde_json::json!({"agentName":name,"agentDeclarationJson":agent.to_string(),"settingsJson":"{}",
                "permissionsJson":serde_json::json!({"requested":agent["permissions"],"authority":"native-03-at-handoff"}).to_string(),
                "scopeJson":scope.to_string(),"evidenceJson":evidence,
                "provenanceJson":serde_json::json!({"sourceSha256":source_sha256,"agent":name}).to_string()})
        }).collect::<Vec<_>>();
        Ok(
            serde_json::json!({"modules":[{"harness":"example","moduleJson":module}],
            "harnesses":[{"harness":"example","version":VERSION,"installation":"available","adapterId":ADAPTER,
                "qualified":true,"capabilities":capabilities,
                "models":[{"name":"in-process-example","efforts":[],"defaultEffort":null}],"defaultModel":"in-process-example"}],
            "agents":observed, "hostCapabilities":[{"name":"call.command","support":"native","evidenceJson":evidence},{"name":"call.mcp","support":"native","evidenceJson":evidence},{"name":"approval","support":"native","evidenceJson":evidence}]}),
        )
    }
}
