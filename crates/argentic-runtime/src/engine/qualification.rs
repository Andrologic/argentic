//! Existing native runtime capability refusals, independent of source capture.
use crate::{
    permissions::{requested_may_equip_mcp, RequestedPermissions},
    persistence::{failure, Result},
};
use argentic_core::durable_json as exact_json;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(schemars::JsonSchema, Debug, Clone, PartialEq, Eq, serde::Deserialize, Serialize)]
#[schemars(deny_unknown_fields)]
pub struct Diagnostic {
    pub code: String,
    pub pointer: String,
    pub message: String,
}

#[derive(
    schemars::JsonSchema, Debug, Clone, Default, PartialEq, Eq, serde::Deserialize, Serialize,
)]
#[serde(rename_all = "camelCase")]
#[schemars(deny_unknown_fields)]
pub struct McpServerQualification {
    /// Authored JSON pointers to call steps, including composition definitions.
    pub direct_call_steps: Vec<String>,
    /// Direct calls that may request a token at execution time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub private_call_steps: Vec<String>,
    /// Names of agents eligible to discover this server.
    pub agent_equipment: Vec<String>,
    /// Endpoint or transport availability diagnostic, if any.
    pub diagnostic: Option<Diagnostic>,
}

impl McpServerQualification {
    pub fn is_used(&self) -> bool {
        !self.direct_call_steps.is_empty() || !self.agent_equipment.is_empty()
    }

    pub fn blocking_diagnostic(&self) -> Option<&Diagnostic> {
        self.diagnostic.as_ref().filter(|_| self.is_used())
    }
}

#[derive(
    schemars::JsonSchema, Debug, Clone, Default, PartialEq, Eq, serde::Deserialize, Serialize,
)]
#[serde(rename_all = "camelCase")]
pub struct ProductQualification {
    /// The first blocking product capability issue outside MCP.
    pub product_diagnostic: Option<Diagnostic>,
    pub mcp_servers: BTreeMap<String, McpServerQualification>,
}

impl ProductQualification {
    pub fn blocking_diagnostic(&self) -> Option<&Diagnostic> {
        self.mcp_servers
            .values()
            .find_map(McpServerQualification::blocking_diagnostic)
            .or(self.product_diagnostic.as_ref())
    }
}

fn supported_contract(document: &Value) -> bool {
    document["contract"]
        .as_str()
        .is_some_and(argentic_core::supports_contract)
}

pub(crate) fn declared_steps030(document: &Value) -> impl Iterator<Item = (String, &Value)> {
    let flow = document
        .pointer("/flow/steps")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .map(|(name, step)| {
            (
                format!("/flow/steps/{}", name.replace('~', "~0").replace('/', "~1")),
                step,
            )
        });
    let bodies = document
        .get("compositions")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .flat_map(|(composition, body)| {
            body.get("steps")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(move |(name, step)| {
                    (
                        format!(
                            "/compositions/{}/steps/{}",
                            composition.replace('~', "~0").replace('/', "~1"),
                            name.replace('~', "~0").replace('/', "~1")
                        ),
                        step,
                    )
                })
        });
    flow.chain(bodies)
}

pub(crate) fn private_mcp_endpoint(server: &Value) -> Option<url::Url> {
    let url = crate::engine::mcp_http::endpoint(server["url"].as_str()?).ok()?;
    (url.scheme() == "https" && url.query().is_none()).then_some(url)
}

pub(crate) fn mcp_endpoint_diagnostic(name: &str, server: &Value) -> Option<Diagnostic> {
    let error = crate::engine::mcp_http::endpoint(server["url"].as_str()?).err()?;
    let name = name.replace('~', "~0").replace('/', "~1");
    Some(Diagnostic {
        code: error.code,
        pointer: format!("/mcpServers/{name}/url"),
        message: error.detail,
    })
}

pub(crate) fn qualify_product030(
    document: &Value,
    compiled: Option<&str>,
    host_permissions: Option<&RequestedPermissions>,
    harnesses: &crate::harness::HarnessRegistry030,
) -> Result<ProductQualification> {
    if !supported_contract(document) {
        return Ok(ProductQualification::default());
    }
    let mut mcp_servers: BTreeMap<_, _> = document["mcpServers"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, declaration)| {
            (
                name.clone(),
                McpServerQualification {
                    diagnostic: mcp_endpoint_diagnostic(name, declaration),
                    ..Default::default()
                },
            )
        })
        .collect();
    for (pointer, step) in declared_steps030(document) {
        if step["type"] == "call" {
            if let Some(report) = step["mcp"]["server"]
                .as_str()
                .and_then(|name| mcp_servers.get_mut(name))
            {
                if step["mcp"]["requestSecret"] == true {
                    let server = step["mcp"]["server"]
                        .as_str()
                        .expect("qualified server key");
                    if private_mcp_endpoint(&document["mcpServers"][server]).is_none() {
                        report.diagnostic = Some(Diagnostic {
                            code: "MCP_PRIVATE_ENDPOINT".into(),
                            pointer: format!("{pointer}/mcp/requestSecret"),
                            message: "Private MCP calls require HTTPS without query parameters"
                                .into(),
                        });
                    }
                    report.private_call_steps.push(pointer.clone());
                }
                report.direct_call_steps.push(pointer);
            }
        }
    }
    for (agent_name, agent) in document["agents"].as_object().into_iter().flatten() {
        let Some(servers) = agent["mcpServers"].as_array() else {
            continue;
        };
        if !agent["harness"]
            .as_str()
            .and_then(|id| harnesses.get(id))
            .is_some_and(|adapter| adapter.supports_mcp_equipment())
            || servers.is_empty()
        {
            continue;
        }
        let pointer = format!(
            "/agents/{}/permissions",
            agent_name.replace('~', "~0").replace('/', "~1")
        );
        let invalid = || {
            failure(
                "HARNESS_CAPABILITY",
                &pointer,
                "Agent MCP permissions are invalid",
            )
        };
        let requested = match serde_json::from_value(agent["permissions"].clone()) {
            Ok(requested) => requested,
            // The product diagnostic below reports unsupported agent permissions.
            Err(_) => continue,
        };
        for name in servers.iter().filter_map(Value::as_str) {
            let Some(report) = mcp_servers.get_mut(name) else {
                continue;
            };
            if !requested_may_equip_mcp(&requested, name).map_err(|_| invalid())? {
                continue;
            }
            if let Some(host) = host_permissions {
                if !requested_may_equip_mcp(host, name).map_err(|_| invalid())? {
                    continue;
                }
            }
            report.agent_equipment.push(agent_name.clone());
        }
    }
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    let mut linux_stdio = None;
    for (name, report) in &mut mcp_servers {
        report.agent_equipment.sort();
        if report.diagnostic.is_some() || document["mcpServers"][name].get("url").is_some() {
            continue;
        }
        let transport = crate::engine::calls::native::raw_mcp::require_stdio();
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        let transport = if report.direct_call_steps.is_empty()
            && !report.agent_equipment.is_empty()
            && report
                .agent_equipment
                .iter()
                .all(|agent| document["agents"][agent]["harness"] == "argentic")
        {
            linux_stdio
                .get_or_insert_with(|| {
                    argentic_harness::tools::linux_mcp::preflight().map_err(|detail| {
                        tracing::debug!(detail, "Local MCP sandbox qualification failed");
                        crate::engine::calls::native::CallError::new(
                            "MCP_SANDBOX_UNAVAILABLE",
                            "Cannot start the local MCP sandbox",
                        )
                    })
                })
                .clone()
        } else {
            transport
        };
        report.diagnostic = transport.err().map(|error| Diagnostic {
            code: error.code,
            pointer: format!("/mcpServers/{}", name.replace('~', "~0").replace('/', "~1")),
            message: error.detail,
        });
    }
    Ok(ProductQualification {
        product_diagnostic: product_diagnostic030(document, compiled, harnesses),
        mcp_servers,
    })
}

pub(crate) fn product_slice030(authored: &str, compiled: Option<&str>) -> Option<Diagnostic> {
    let document = exact_json::value(authored).ok()?;
    match qualify_product030(
        &document,
        compiled,
        None,
        &crate::harness::HarnessRegistry030::with_codex(),
    ) {
        Ok(report) => report.blocking_diagnostic().cloned(),
        Err(error) => Some(Diagnostic {
            code: error.code,
            pointer: error.pointer,
            message: error.message,
        }),
    }
}

pub(crate) fn product_diagnostic030(
    document: &Value,
    compiled: Option<&str>,
    harnesses: &crate::harness::HarnessRegistry030,
) -> Option<Diagnostic> {
    if !supported_contract(document) {
        return None;
    }
    let issue = |pointer: String, message: &str| {
        Some(Diagnostic {
            code: "UNSUPPORTED_030_FEATURE".into(),
            pointer,
            message: message.into(),
        })
    };
    for (name, agent) in document.get("agents")?.as_object()? {
        let pointer = format!(
            "/agents/{}",
            crate::engine::work::admission::pointer_token030(name)
        );
        let id = agent["harness"].as_str().unwrap_or_default();
        let Some(adapter) = harnesses.get(id) else {
            let error = crate::harness::missing_executor(name, id);
            return issue(error.pointer, &error.message);
        };
        if let Err(refusal) = adapter.qualify_agent(agent, &pointer) {
            return issue(refusal.pointer, &refusal.message);
        }
    }
    for (pointer, step) in declared_steps030(document) {
        if !matches!(
            step.get("type").and_then(Value::as_str),
            Some("agent" | "call" | "approval" | "join" | "compose")
        ) {
            return issue(pointer, "agsdl.execution.codexStepType030");
        }
        if let Some(limit) = step.get("maxVisits") {
            if exact_json::positive_integer(&limit.to_string()).is_none() {
                return issue(
                    format!("{pointer}/maxVisits"),
                    "agsdl.execution.codexVisitBounds030",
                );
            }
        }
    }
    let plan = exact_json::value(compiled?).ok()?;
    for step in plan.get("steps")?.as_array()? {
        let pointer = format!(
            "/flow/steps/{}",
            step.get("address")?
                .as_array()?
                .last()?
                .as_str()?
                .replace('~', "~0")
                .replace('/', "~1")
        );
        if !matches!(
            step.get("type").and_then(Value::as_str),
            Some("agent" | "call" | "approval" | "join" | "compose")
        ) {
            return issue(
                pointer,
                "Only agent, call, approval and join steps are supported for this run.",
            );
        }
    }
    None
}
