//! Native calculations bind the compiler to captured source and registry bytes.
//! They authenticate the component, not its semantics against a compromised host.
#[cfg(test)]
use crate::persistence::validate_json;
use crate::persistence::{dto::EngineSourceRevision, failure, Result};
use argentic_core::{SourceBudget, GRAPH_LIMIT_CODE};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
#[cfg(test)]
use std::collections::{BTreeMap, VecDeque};
#[cfg(test)]
use std::sync::Mutex;
#[cfg(test)]
use tokio::sync::{oneshot, Notify};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HostCompileJob {
    pub ticket: String,
    pub generation: String,
    pub source: EngineSourceRevision,
    pub authored_source: String,
    pub registry_json: String,
}
pub(crate) struct CompileReceipt {
    pub generation: String,
    pub result_json: String,
}
#[cfg(test)]
struct Pending {
    job: HostCompileJob,
    issued: bool,
    reply: oneshot::Sender<Result<CompileReceipt>>,
}
#[cfg(test)]
#[derive(Default)]
struct Queue {
    closed: bool,
    ready: VecDeque<String>,
    pending: BTreeMap<String, Pending>,
    // Only jobs actually delivered to JS can reply after their waiter expires.
    // Together with pending, these retain at most the mailbox's 32 captures.
    expired: BTreeMap<String, HostCompileJob>,
}
#[derive(Default)]
pub(crate) struct CompileBroker {
    #[cfg(test)]
    queue: Mutex<Queue>,
    #[cfg(test)]
    available: Notify,
    pub(crate) native: crate::engine::work::evaluation::Bounded<32>,
}
#[cfg(test)]
struct TicketGuard<'a> {
    broker: &'a CompileBroker,
    ticket: String,
}
#[cfg(test)]
impl Drop for TicketGuard<'_> {
    fn drop(&mut self) {
        let mut queue = self.broker.queue.lock().expect("compiler queue");
        if let Some(pending) = queue.pending.remove(&self.ticket) {
            if pending.issued && !queue.closed {
                queue.expired.insert(self.ticket.clone(), pending.job);
            }
        }
        queue.ready.retain(|ticket| ticket != &self.ticket);
    }
}
impl CompileBroker {
    pub(crate) fn close(&self) {
        self.native.close();
        #[cfg(test)]
        {
            let mut queue = self.queue.lock().expect("compiler queue");
            queue.closed = true;
            queue.ready.clear();
            queue.expired.clear();
            for (_, pending) in std::mem::take(&mut queue.pending) {
                let _ = pending.reply.send(Err(failure(
                    "RUNTIME_UNAVAILABLE",
                    "",
                    "Compiler host was revoked",
                )));
            }
            self.available.notify_waiters();
        }
    }
    #[cfg(test)]
    pub(crate) async fn compile(
        &self,
        generation: &str,
        source: EngineSourceRevision,
        authored_source: String,
        registry_json: String,
    ) -> Result<CompileReceipt> {
        validate_input(
            &source,
            &authored_source,
            &registry_json,
            &SourceBudget::default(),
        )?;
        let ticket = uuid::Uuid::new_v4().to_string();
        let (reply, receiver) = oneshot::channel();
        {
            let mut queue = self.queue.lock().expect("compiler queue");
            if queue.closed || queue.pending.len() + queue.expired.len() >= 32 {
                return Err(failure(
                    "RUNTIME_UNAVAILABLE",
                    "",
                    "Compiler is unavailable or busy",
                ));
            }
            let job = HostCompileJob {
                ticket: ticket.clone(),
                generation: generation.into(),
                source,
                authored_source,
                registry_json,
            };
            queue.pending.insert(
                ticket.clone(),
                Pending {
                    job,
                    issued: false,
                    reply,
                },
            );
            queue.ready.push_back(ticket.clone());
        }
        let _ticket_guard = TicketGuard {
            broker: self,
            ticket: ticket.clone(),
        };
        self.available.notify_one();
        let received = tokio::time::timeout(std::time::Duration::from_secs(30), receiver).await;
        // The guard retires an issued ticket on timeout or cancellation. Its late
        // reply is checked but can never become authority for another Start.
        received
            .map_err(|_| {
                failure(
                    "RUNTIME_UNAVAILABLE",
                    "",
                    "Compiler did not acknowledge its ticket",
                )
            })?
            .map_err(|_| failure("RUNTIME_UNAVAILABLE", "", "Compiler ticket was lost"))?
    }
    pub(crate) async fn compile_native(
        &self,
        generation: &str,
        source: EngineSourceRevision,
        authored_source: String,
        registry_json: String,
        cancelled: &tokio_util::sync::CancellationToken,
        available: argentic_core::calculation::AvailableHarnesses,
    ) -> Result<CompileReceipt> {
        let budget = SourceBudget::default();
        let registry = validate_input(&source, &authored_source, &registry_json, &budget)?;
        #[cfg(test)]
        if self.queue.lock().expect("compiler queue").closed {
            return Err(failure(
                "RUNTIME_UNAVAILABLE",
                "",
                "Native calculation could not produce a result",
            ));
        }
        let job = HostCompileJob {
            ticket: uuid::Uuid::new_v4().to_string(),
            generation: generation.into(),
            source,
            authored_source,
            registry_json,
        };
        #[cfg(any(test, feature = "dev-support"))]
        let raw_job = {
            // The test probe receives a serialized copy of the original ticket.
            budget
                .bytes(
                    (job.authored_source.len() + job.registry_json.len()) * 12 + 4096,
                    "/source",
                )
                .map_err(native_limit)?;
            serde_json::to_string(&job)?
        };
        #[cfg(not(any(test, feature = "dev-support")))]
        let raw_job = String::new();
        let source_json = serde_json::to_string(&job.source)?;
        let authored_source = std::sync::Arc::new(job.authored_source);
        let captured_authored = authored_source.clone();
        let registry_json = job.registry_json;
        let registry_bytes = registry_json.len();
        let compute_budget = budget.clone();
        let result_json = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            self.native.run(
                failure("RUNTIME_UNAVAILABLE", "", "Compiler is unavailable or busy"),
                failure("RUNTIME_UNAVAILABLE", "", "Compiler host was revoked"),
                cancelled,
                raw_job,
                move || {
                    argentic_core::calculation::compile_with_harnesses(
                        &captured_authored,
                        &source_json,
                        &registry_json,
                        crate::native_numbers::normalize,
                        &compute_budget,
                        &available,
                    )
                    .map_err(|error| {
                        if error.code == GRAPH_LIMIT_CODE {
                            native_limit(error)
                        } else if matches!(error.code.as_str(), "INPUT_INVALID" | "INPUT_LIMIT") {
                            failure(&error.code, &error.pointer, &error.message)
                        } else {
                            failure(
                                "RUNTIME_UNAVAILABLE",
                                "",
                                "Native calculation could not produce a result",
                            )
                        }
                    })
                },
            ),
        )
        .await
        .map_err(|_| {
            failure(
                "RUNTIME_UNAVAILABLE",
                "",
                "Compiler did not acknowledge its ticket",
            )
        })??;
        if result_json.len() > 8_000_000 {
            return Err(failure(
                "INPUT_LIMIT",
                "/compiler",
                "Compiler result exceeds its limit",
            ));
        }
        check_json(&result_json, "/compiler", &budget)?;
        validate_result(
            &job.source,
            &authored_source,
            &registry,
            registry_bytes,
            &argentic_core::durable_json::value(&result_json)?,
            &budget,
        )?;
        Ok(CompileReceipt {
            generation: generation.into(),
            result_json,
        })
    }
    #[cfg(test)]
    pub(crate) async fn next(&self) -> Result<HostCompileJob> {
        loop {
            let wake = self.available.notified();
            {
                let mut queue = self.queue.lock().expect("compiler queue");
                if queue.closed {
                    return Err(failure(
                        "RUNTIME_UNAVAILABLE",
                        "",
                        "Compiler host was revoked",
                    ));
                }
                while let Some(ticket) = queue.ready.pop_front() {
                    if let Some(pending) = queue.pending.get_mut(&ticket) {
                        pending.issued = true;
                        return Ok(pending.job.clone());
                    }
                }
            }
            wake.await;
        }
    }
    #[cfg(test)]
    pub(crate) fn complete(
        &self,
        generation: &str,
        ticket: &str,
        result_json: String,
    ) -> Result<()> {
        if result_json.len() > 8_000_000 {
            return Err(failure(
                "CORRELATION",
                "compiler",
                "Compiler result exceeds its limit",
            ));
        }
        validate_json(&result_json)?;
        let result: Value = argentic_core::durable_json::value(&result_json)?;
        let mut queue = self.queue.lock().expect("compiler queue");
        let job = queue
            .pending
            .get(ticket)
            .map(|pending| &pending.job)
            .or_else(|| queue.expired.get(ticket))
            .ok_or_else(|| failure("CORRELATION", "ticket", "Compiler ticket is absent"))?;
        if queue.closed {
            return Err(failure(
                "CORRELATION",
                "compiler",
                "Compiler result does not describe its native ticket",
            ));
        }
        if job.generation != generation {
            return Err(failure(
                "CORRELATION",
                "compiler",
                "Compiler ticket generation has changed",
            ));
        }
        validate_result(
            &job.source,
            &job.authored_source,
            &serde_json::from_str(&job.registry_json)?,
            job.registry_json.len(),
            &result,
            &SourceBudget::default(),
        )?;
        if let Some(pending) = queue.pending.remove(ticket) {
            let _ = pending.reply.send(Ok(CompileReceipt {
                generation: generation.into(),
                result_json,
            }));
        } else {
            // Acknowledge only this known, fully correlated late response so JS
            // can keep serving the mailbox. No receiver or admission is restored.
            queue.expired.remove(ticket);
        }
        Ok(())
    }
}

const INPUT_LIMIT: usize = 4_000_000;

fn native_limit(
    error: argentic_core::calculation::Failure,
) -> crate::persistence::dto::EngineFailure {
    failure(&error.code, &error.pointer, &error.message)
}

fn native_json_failure(
    error: argentic_core::calculation::Failure,
) -> crate::persistence::dto::EngineFailure {
    if error.code == GRAPH_LIMIT_CODE {
        native_limit(error)
    } else {
        failure("CORRELATION", "", "Invalid execution data")
    }
}

fn check_json(raw: &str, pointer: &str, budget: &SourceBudget) -> Result<()> {
    argentic_core::check_source_json(raw, pointer, budget).map_err(native_json_failure)?;
    // The host parses this checked text once more to correlate the receipt.
    budget
        .json_input(raw.as_bytes(), pointer)
        .map_err(native_limit)
}

fn validate_input(
    source: &EngineSourceRevision,
    authored_source: &str,
    registry_json: &str,
    budget: &SourceBudget,
) -> Result<Value> {
    for (raw, pointer) in [(authored_source, "/source"), (registry_json, "/registry")] {
        if raw.len() > INPUT_LIMIT {
            return Err(failure(
                "INPUT_LIMIT",
                pointer,
                "Compiler input exceeds 4,000,000 bytes",
            ));
        }
    }
    let identity_bytes = source.owner.project_id.len()
        + source.owner.plan_id.len()
        + source.owner.branch.len()
        + source.revision.len()
        + source.source_sha256.len();
    if identity_bytes > INPUT_LIMIT {
        return Err(failure(
            "INPUT_LIMIT",
            "/source",
            "Compiler source identity exceeds 4,000,000 bytes",
        ));
    }
    budget
        .work(identity_bytes.div_ceil(8), "/source")
        .map_err(native_limit)?;
    budget
        .bytes(identity_bytes * 24 + 512, "/source")
        .map_err(native_limit)?;
    check_json(registry_json, "/registry", budget)?;
    budget
        .work(authored_source.len().div_ceil(256), "/source")
        .map_err(native_limit)?;
    if format!("{:x}", Sha256::digest(authored_source.as_bytes())) != source.source_sha256 {
        return Err(failure(
            "CORRELATION",
            "source",
            "Compiler input does not match the native capture",
        ));
    }
    let registry: Value = serde_json::from_str(registry_json)?;
    if registry
        .get("version")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        return Err(failure(
            "CORRELATION",
            "registry",
            "Captured registry version is absent",
        ));
    }
    Ok(registry)
}

fn validate_result(
    source: &EngineSourceRevision,
    authored_source: &str,
    registry: &Value,
    registry_bytes: usize,
    result: &Value,
    budget: &SourceBudget,
) -> Result<()> {
    if result.get("runtime").and_then(|v| v.get("registryVersion")) != registry.get("version")
        || result.get("runtime").and_then(|v| v.get("source"))
            != Some(&serde_json::to_value(source)?)
    {
        return Err(failure(
            "CORRELATION",
            "compiler",
            "Compiler result does not describe its native ticket",
        ));
    }
    if let Some(input) = registry.get("callInput") {
        if result.pointer("/callValidation/input") != Some(input) {
            return Err(failure(
                "CORRELATION",
                "call",
                "Call validation differs from its native input ticket",
            ));
        }
    }
    if let Some(input) = registry.get("toolPolicyInput") {
        if result.pointer("/toolPolicy/input") != Some(input)
            || !matches!(
                result
                    .pointer("/toolPolicy/decision")
                    .and_then(Value::as_str),
                Some("allow" | "ask" | "deny")
            )
        {
            return Err(failure(
                "CORRELATION",
                "policy",
                "Tool policy does not describe its native invocation ticket",
            ));
        }
    }
    if let Some(input) = registry.get("deliveryInput") {
        if result.pointer("/deliveryValidation/input") != Some(input) {
            return Err(failure(
                "CORRELATION",
                "message",
                "Delivery validation differs from its native ticket",
            ));
        }
    }
    if let Some(entry) = registry.get("startEntry") {
        let expected_message = entry.get("messageJson").unwrap_or(&Value::Null);
        if result.pointer("/entryValidation/messageJson") != Some(expected_message) {
            return Err(failure(
                "CORRELATION",
                "entry",
                "Entry validation differs from the native ticket",
            ));
        }
    }
    if registry.get("format").and_then(Value::as_str) == Some("macro-native-registry-observation/1")
        && result
            .pointer("/runtime/supported")
            .and_then(Value::as_bool)
            == Some(true)
    {
        let captured_json = result
            .get("capturedRegistryJson")
            .and_then(Value::as_str)
            .ok_or_else(|| failure("CORRELATION", "registry", "Compiled registry is absent"))?;
        check_json(captured_json, "/registry", budget)?;
        let captured: Value = serde_json::from_str(captured_json)?;
        if captured.get("version") != registry.get("version")
            || captured.get("models") != registry.get("models")
        {
            return Err(failure(
                "CORRELATION",
                "registry",
                "Compiled registry changed native observations",
            ));
        }
        let observed = registry
            .get("configurations")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                failure(
                    "CORRELATION",
                    "registry",
                    "Native configurations are absent",
                )
            })?;
        let configurations = captured
            .get("configurations")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                failure(
                    "CORRELATION",
                    "registry",
                    "Compiled configurations are absent",
                )
            })?;
        if configurations.len() != observed.len() {
            return Err(failure(
                "CORRELATION",
                "registry",
                "Configuration observations changed",
            ));
        }
        for (native, compiled) in observed.iter().zip(configurations) {
            for field in [
                "agentName",
                "effectiveSettingsJson",
                "permissionsJson",
                "scopeJson",
                "verifiedRequirementsJson",
            ] {
                if native.get(field) != compiled.get(field) {
                    return Err(failure(
                        "CORRELATION",
                        "registry",
                        "Compiled configuration changed native authority",
                    ));
                }
            }
        }
    }
    if let Some(plan_json) = result.get("compiledPlanJson").and_then(Value::as_str) {
        check_json(plan_json, "/compiler", budget)?;
        let plan: Value = serde_json::from_str(plan_json)?;
        if plan.get("source") != Some(&serde_json::to_value(source)?)
            || plan.pointer("/versions/registry") != registry.get("version")
        {
            return Err(failure(
                "CORRELATION",
                "compiler",
                "Compiled plan contradicts the captured source or registry",
            ));
        }
        let document = plan
            .get("documentJson")
            .and_then(Value::as_str)
            .ok_or_else(|| failure("CORRELATION", "compiler", "Compiled document is absent"))?;
        if plan.get("format").and_then(Value::as_str) != Some("macro-agsdl-compiled-plan/2") {
            return Err(failure(
                "CORRELATION",
                "compiler",
                "Unsupported compiled plan edition",
            ));
        }
        let same_document = argentic_core::source_document_tokens_equal(
            document,
            authored_source,
            "/source",
            budget,
        )
        .map_err(native_json_failure)?;
        if !same_document {
            return Err(failure(
                "CORRELATION",
                "compiler",
                "Compiled document differs from captured source",
            ));
        }
        match plan.get("format").and_then(Value::as_str) {
            Some("macro-agsdl-compiled-plan/2") => {
                budget
                    .json_input(authored_source.as_bytes(), "/source")
                    .map_err(native_limit)?;
                let authored: Value = argentic_core::durable_json::value(authored_source)?;
                let captured = result
                    .get("capturedRegistryJson")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        failure("CORRELATION", "registry", "Compiled registry is absent")
                    })?;
                check_json(captured, "/registry", budget)?;
                let captured_json = captured;
                let captured: Value = serde_json::from_str(captured_json)?;
                let ignored = [
                    "startEntry",
                    "deliveryInput",
                    "callInput",
                    "toolPolicyInput",
                    "callPermissions",
                    "callScope",
                ];
                budget
                    .work(registry_bytes.div_ceil(16), "/registry")
                    .map_err(native_limit)?;
                let mut same_registry = registry.as_object().zip(captured.as_object()).is_some_and(
                    |(registry, captured)| {
                        registry
                            .iter()
                            .filter(|(key, _)| !ignored.contains(&key.as_str()))
                            .eq(captured.iter())
                    },
                );
                // The native decoder may change a decimal's spelling, such
                // as 1.0 to 1. Preserve exact numeric equality in that case.
                if !same_registry {
                    if let Some(fields) = registry.as_object() {
                        budget
                            .bytes(registry_bytes * 4 + fields.len() * 96, "/registry")
                            .map_err(native_limit)?;
                        let observed: std::collections::BTreeMap<_, _> = fields
                            .iter()
                            .filter(|(key, _)| !ignored.contains(&key.as_str()))
                            .collect();
                        let observed = serde_json::to_string(&observed)?;
                        same_registry = argentic_core::source_json_equal(
                            captured_json,
                            &observed,
                            "/registry",
                            budget,
                        )
                        .map_err(native_json_failure)?;
                    }
                }
                let contract = authored.get("contract").and_then(Value::as_str);
                if !contract.is_some_and(argentic_core::supports_contract)
                    || registry.get("format").and_then(Value::as_str)
                        != Some("macro-agsdl-registry/030")
                    || plan.pointer("/versions/snapshot").and_then(Value::as_str) != Some("2")
                    || plan.pointer("/versions/contract").and_then(Value::as_str) != contract
                    || plan.pointer("/versions/profile").and_then(Value::as_str)
                        != Some("macro-agsdl-030-v1")
                    || result.pointer("/runtime/profile").and_then(Value::as_str)
                        != Some("macro-agsdl-030-v1")
                    || !same_registry
                {
                    return Err(failure(
                        "CORRELATION",
                        "compiler",
                        "Compiled 0.3 plan or native observations contradict their ticket",
                    ));
                }
                let observed_agents = registry
                    .get("agents")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        failure(
                            "CORRELATION",
                            "registry",
                            "Native agent observations are absent",
                        )
                    })?;
                let compiled_agents =
                    plan.get("agents")
                        .and_then(Value::as_array)
                        .ok_or_else(|| {
                            failure("CORRELATION", "compiler", "Compiled agents are absent")
                        })?;
                let authored_agents = authored
                    .get("agents")
                    .and_then(Value::as_object)
                    .ok_or_else(|| {
                        failure("CORRELATION", "compiler", "Authored agents are absent")
                    })?;
                budget
                    .work(
                        (compiled_agents.len() + observed_agents.len()) * 16,
                        "/agents",
                    )
                    .map_err(native_limit)?;
                budget
                    .bytes(
                        (compiled_agents.len() + observed_agents.len()) * 96,
                        "/agents",
                    )
                    .map_err(native_limit)?;
                let observed: std::collections::HashMap<_, _> = observed_agents
                    .iter()
                    .filter_map(|item| Some((item.get("agentName")?.as_str()?, item)))
                    .collect();
                let mut seen = std::collections::HashSet::new();
                if compiled_agents.len() != observed_agents.len()
                    || observed.len() != observed_agents.len()
                    || (compiled_agents.len() != authored_agents.len()
                        && (authored.get("flow").is_none()
                            || plan["steps"].as_array().is_none_or(|steps| {
                                steps.iter().any(|step| {
                                    step["type"] == "agent"
                                        && step["agent"]
                                            .as_str()
                                            .is_none_or(|name| !observed.contains_key(name))
                                })
                            })))
                    || compiled_agents.iter().any(|agent| {
                        let Some(name) = agent
                            .get("agentName")
                            .and_then(Value::as_str)
                            .filter(|name| !name.is_empty())
                        else {
                            return true;
                        };
                        !seen.insert(name)
                            || !authored_agents.contains_key(name)
                            || observed.get(name).is_none_or(|observed| {
                                observed.get("modelOverride") != agent.get("modelOverride")
                                    || [
                                        "agentDeclarationJson",
                                        "settingsJson",
                                        "permissionsJson",
                                        "scopeJson",
                                        "evidenceJson",
                                        "provenanceJson",
                                    ]
                                    .iter()
                                    .any(|field| {
                                        observed.get(*field).is_none()
                                            || observed.get(*field) != agent.get(*field)
                                    })
                            })
                    })
                {
                    return Err(failure(
                        "CORRELATION",
                        "compiler",
                        "Compiled agents changed native capture evidence",
                    ));
                }
                for agent in compiled_agents {
                    let name = agent["agentName"].as_str().expect("validated agent name");
                    let declaration = agent["agentDeclarationJson"].as_str().ok_or_else(|| {
                        failure("CORRELATION", "agent", "Agent declaration is absent")
                    })?;
                    budget
                        .bytes(declaration.len() * 8 + 256, "/agents")
                        .map_err(native_limit)?;
                    let authored = serde_json::to_string(&authored_agents[name])?;
                    if !argentic_core::source_json_equal(declaration, &authored, "/agents", budget)
                        .map_err(native_json_failure)?
                    {
                        return Err(failure(
                            "CORRELATION",
                            "agent",
                            "Agent declaration differs from the authored source",
                        ));
                    }
                }
            }
            _ => {
                return Err(failure(
                    "CORRELATION",
                    "compiler",
                    "Unknown compiled plan format",
                ))
            }
        }
    } else if result
        .pointer("/runtime/supported")
        .and_then(Value::as_bool)
        == Some(true)
    {
        return Err(failure(
            "CORRELATION",
            "compiler",
            "Supported assessment has no compiled plan",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    fn source() -> EngineSourceRevision {
        EngineSourceRevision {
            owner: crate::persistence::dto::EngineSourceOwner {
                project_id: "project".into(),
                plan_id: "plan".into(),
                branch: "feature/fixture".into(),
            },
            revision: "1".into(),
            source_sha256: format!("{:x}", Sha256::digest(b"{\"n\":9007199254740993}")),
        }
    }
    fn result(job: &HostCompileJob) -> String {
        serde_json::json!({"runtime":{"registryVersion":"registry","source":job.source,"supported":false},"compiledPlanJson":null}).to_string()
    }
    #[tokio::test]
    async fn compiler_requires_observations_only_for_agents_a_flow_can_start() {
        use serde_json::json;

        let mut document = json!({
            "contract":"agsdl-0.4.0", "id":"fixture",
            "agents":{
                "worker":{"harness":"codex","permissions":"read-only"},
                "unused":{"harness":"argentic","permissions":"read-only"}
            },
            "flow":{"entry":"run","steps":{"run":{"type":"agent","agent":"worker","prompt":"Go."}}}
        });
        let compile = |document: Value| async move {
            let raw = document.to_string();
            let mut source = source();
            source.source_sha256 = format!("{:x}", Sha256::digest(raw.as_bytes()));
            let tmp = tempfile::tempdir().unwrap();
            let scope = json!({"root":tmp.path(),"rootIdentity":"synthetic:root",
                "projectId":source.owner.project_id,"sourceOwner":source.owner});
            let (codex, agents) = crate::capture::codex_registry(
                &document,
                &source.source_sha256,
                &scope,
                &crate::api::synthetic_codex_observation(),
            )
            .unwrap();
            let registry = json!({
                "format":"macro-agsdl-registry/030","version":"fixture",
                "modules":[
                    {"harness":"codex","moduleJson":crate::api::codex_module()},
                    {"harness":"argentic","moduleJson":argentic_core::harness_module("argentic").unwrap()}
                ],
                "harnesses":[codex],"agents":agents,"hostCapabilities":[],
                "startEntry":if document.get("flow").is_some() { json!({"deliveryId":"entry","messageJson":"{}"}) } else { Value::Null }
            });
            crate::Engine::new()
                .compile_document_json(source, raw, registry.to_string())
                .await
                .unwrap()
                .report
        };
        let report = compile(document.clone()).await;
        assert!(report.runtime.supported, "{:?}", report.runtime.diagnostics);
        let plan = report.plan.unwrap();
        assert_eq!(plan.agents.len(), 1);
        assert_eq!(plan.agents[0].observation.agent_name, "worker");
        assert!(plan.document_json.as_str().contains("unused"));

        document["flow"]["steps"]["run"]["agent"] = json!("unused");
        let report = compile(document.clone()).await;
        assert!(!report.runtime.supported);
        assert!(report
            .runtime
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.pointer.as_deref() == Some("/agents/unused")));

        document.as_object_mut().unwrap().remove("flow");
        let report = compile(document).await;
        assert!(!report.runtime.supported);
    }

    #[tokio::test]
    async fn compiled_030_plan_keeps_source_profile_and_native_observations_bound_to_ticket() {
        let authored = r#"{"contract":"agsdl-0.3.0","id":"fixture","n":9007199254740993,"agents":{"worker":{}}}"#;
        let captured_registry = r#"{"format":"macro-agsdl-registry/030","version":"registry","harnesses":[],"agents":[{"agentName":"worker","agentDeclarationJson":"{}","settingsJson":"{}","permissionsJson":"{\"p\":1}","scopeJson":"{\"s\":1}","evidenceJson":"{\"e\":1}","provenanceJson":"{\"c\":1}"}],"hostCapabilities":[{"name":"approval","support":"native","evidenceJson":"{\"proof\":true}"}]}"#;
        let mut registry: Value = serde_json::from_str(captured_registry).unwrap();
        registry["startEntry"] = Value::Null;
        registry["callScope"] = serde_json::json!({"root":"/synthetic"});
        let registry = registry.to_string();
        let mut source = source();
        source.source_sha256 = format!("{:x}", Sha256::digest(authored.as_bytes()));
        let broker = Arc::new(CompileBroker::default());
        let worker = broker.clone();
        let captured_source = source.clone();
        let pending = tokio::spawn(async move {
            worker
                .compile("generation", captured_source, authored.into(), registry)
                .await
        });
        let job = broker.next().await.unwrap();
        let plan = serde_json::json!({
            "format":"macro-agsdl-compiled-plan/2",
            "source":source,
            "versions":{"snapshot":"2","contract":"agsdl-0.3.0","registry":"registry","profile":"macro-agsdl-030-v1"},
            "documentJson":authored,
            "agents":serde_json::from_str::<Value>(captured_registry).unwrap()["agents"],
        });
        let mut response = serde_json::json!({
            "runtime":{"registryVersion":"registry","source":job.source,"supported":true,"profile":"macro-agsdl-030-v1"},
            "capturedRegistryJson":captured_registry,
            "entryValidation":{"messageJson":null,"valid":false},
            "compiledPlanJson":plan.to_string(),
        });
        let mut wrong = plan.clone();
        wrong["format"] = "macro-agsdl-compiled-plan/1".into();
        response["compiledPlanJson"] = wrong.to_string().into();
        assert!(broker
            .complete("generation", &job.ticket, response.to_string())
            .is_err());
        wrong = plan.clone();
        wrong["documentJson"] = authored
            .replace("9007199254740993", "9007199254740993.0")
            .into();
        response["compiledPlanJson"] = wrong.to_string().into();
        assert!(broker
            .complete("generation", &job.ticket, response.to_string())
            .is_err());
        wrong = plan.clone();
        wrong["versions"]["contract"] = "agsdl-0.2.0".into();
        response["compiledPlanJson"] = wrong.to_string().into();
        assert!(broker
            .complete("generation", &job.ticket, response.to_string())
            .is_err());
        response["compiledPlanJson"] = plan.to_string().into();
        wrong = plan.clone();
        wrong["agents"][0]["provenanceJson"] = "{\"c\":2}".into();
        response["compiledPlanJson"] = wrong.to_string().into();
        assert!(broker
            .complete("generation", &job.ticket, response.to_string())
            .is_err());
        response["compiledPlanJson"] = plan.to_string().into();
        response["capturedRegistryJson"] = captured_registry.replace("native", "absent").into();
        assert!(broker
            .complete("generation", &job.ticket, response.to_string())
            .is_err());
        response["capturedRegistryJson"] = captured_registry.into();
        broker
            .complete("generation", &job.ticket, response.to_string())
            .unwrap();
        assert_eq!(
            pending.await.unwrap().unwrap().result_json,
            response.to_string()
        );
    }
    #[tokio::test]
    async fn compiler_ticket_correlates_native_source_generation_and_registry() {
        let broker = Arc::new(CompileBroker::default());
        let task = broker.clone();
        let pending = tokio::spawn(async move {
            task.compile(
                "generation",
                source(),
                "{\"n\":9007199254740993}".into(),
                "{\"version\":\"registry\"}".into(),
            )
            .await
        });
        let job = broker.next().await.unwrap();
        assert!(broker
            .complete("foreign", &job.ticket, result(&job))
            .is_err());
        let mut wrong: Value = serde_json::from_str(&result(&job)).unwrap();
        wrong["runtime"]["source"]["revision"] = Value::String("2".into());
        assert!(broker
            .complete("generation", &job.ticket, wrong.to_string())
            .is_err());
        broker
            .complete("generation", &job.ticket, result(&job))
            .unwrap();
        let receipt = pending.await.unwrap().unwrap();
        assert_eq!(receipt.generation, "generation");
        assert_eq!(receipt.result_json, result(&job));
        assert!(broker
            .complete("generation", &job.ticket, result(&job))
            .is_err());
    }
    #[tokio::test]
    async fn host_loss_closes_pending_compilation_without_replay() {
        let broker = Arc::new(CompileBroker::default());
        let task = broker.clone();
        let pending = tokio::spawn(async move {
            task.compile(
                "generation",
                source(),
                "{\"n\":9007199254740993}".into(),
                "{\"version\":\"registry\"}".into(),
            )
            .await
        });
        let job = broker.next().await.unwrap();
        broker.close();
        assert!(pending.await.unwrap().is_err());
        assert!(broker.next().await.is_err());
        assert!(broker
            .complete("generation", &job.ticket, result(&job))
            .is_err());
    }
    #[tokio::test]
    async fn compiler_rejects_rounded_source_before_enqueuing() {
        let broker = CompileBroker::default();
        assert!(broker
            .compile(
                "generation",
                source(),
                "{\"n\":9007199254740992}".into(),
                "{\"version\":\"registry\"}".into()
            )
            .await
            .is_err());
        assert!(broker.queue.lock().unwrap().pending.is_empty());
    }
    #[tokio::test]
    async fn issued_cancelled_ticket_checks_late_reply_without_recreating_a_receipt() {
        let broker = Arc::new(CompileBroker::default());
        let task = broker.clone();
        let pending = tokio::spawn(async move {
            task.compile(
                "generation",
                source(),
                "{\"n\":9007199254740993}".into(),
                "{\"version\":\"registry\"}".into(),
            )
            .await
        });
        let job = broker.next().await.unwrap();
        pending.abort();
        assert!(matches!(pending.await, Err(error) if error.is_cancelled()));
        assert!(broker.queue.lock().unwrap().pending.is_empty());
        assert_eq!(broker.queue.lock().unwrap().expired.len(), 1);
        assert!(broker
            .complete("generation", "unknown", result(&job))
            .is_err());
        assert!(broker
            .complete("foreign", &job.ticket, result(&job))
            .is_err());
        let mut wrong: Value = serde_json::from_str(&result(&job)).unwrap();
        wrong["runtime"]["source"]["revision"] = "foreign".into();
        assert!(broker
            .complete("generation", &job.ticket, wrong.to_string())
            .is_err());
        wrong = serde_json::from_str(&result(&job)).unwrap();
        wrong["runtime"]["registryVersion"] = "foreign".into();
        assert!(broker
            .complete("generation", &job.ticket, wrong.to_string())
            .is_err());
        broker
            .complete("generation", &job.ticket, result(&job))
            .unwrap();
        assert!(broker.queue.lock().unwrap().expired.is_empty());
        assert!(broker.queue.lock().unwrap().pending.is_empty());
        assert!(broker
            .complete("generation", &job.ticket, result(&job))
            .is_err());
        let task = broker.clone();
        let next = tokio::spawn(async move {
            task.compile(
                "generation",
                source(),
                "{\"n\":9007199254740993}".into(),
                "{\"version\":\"registry\"}".into(),
            )
            .await
        });
        let next_job = broker.next().await.unwrap();
        broker
            .complete("generation", &next_job.ticket, result(&next_job))
            .unwrap();
        assert_eq!(next.await.unwrap().unwrap().result_json, result(&next_job));
    }

    #[tokio::test]
    async fn expired_issued_captures_share_the_mailbox_bound_and_close_with_the_generation() {
        let broker = Arc::new(CompileBroker::default());
        for _ in 0..32 {
            let task = broker.clone();
            let pending = tokio::spawn(async move {
                task.compile(
                    "generation",
                    source(),
                    "{\"n\":9007199254740993}".into(),
                    "{\"version\":\"registry\"}".into(),
                )
                .await
            });
            broker.next().await.unwrap();
            pending.abort();
            assert!(matches!(pending.await, Err(error) if error.is_cancelled()));
        }
        assert_eq!(broker.queue.lock().unwrap().expired.len(), 32);
        assert!(broker
            .compile(
                "generation",
                source(),
                "{\"n\":9007199254740993}".into(),
                "{\"version\":\"registry\"}".into()
            )
            .await
            .is_err());
        broker.close();
        assert!(broker.queue.lock().unwrap().expired.is_empty());
    }
}
