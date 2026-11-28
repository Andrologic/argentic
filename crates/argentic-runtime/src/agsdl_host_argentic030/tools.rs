use argentic_harness::{
    providers::{contains_credential, redact_credential_values, ToolCall, ToolDefinition},
    tools::{Extensions, Page, ToolOutput, SKILL},
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::{Mutex, OnceCell};
use tokio_util::sync::CancellationToken;

use crate::{
    agsdl_host_agent_mcp030::Equipment,
    agsdl_host_content030::Sources030,
    content::{LoadedSkill, SkillDescriptor},
    persistence::{failure, Result as HostResult},
};

pub(super) struct Tools {
    sources: Arc<Mutex<Sources030>>,
    skills: Vec<SkillDescriptor>,
    loaded: Mutex<BTreeMap<String, LoadedSkill>>,
    setup: Mutex<Option<futures::future::BoxFuture<'static, HostResult<Equipment>>>>,
    mcp: OnceCell<McpTools>,
    failure: std::sync::Mutex<Option<crate::persistence::dto::EngineFailure>>,
    cancel: CancellationToken,
    credential: Option<String>,
}

struct McpTools {
    equipment: Equipment,
    catalogue: BTreeMap<String, McpTool>,
}

struct McpTool {
    server: String,
    name: String,
    definition: ToolDefinition,
}

fn mcp_alias(server: &str, tool: &str) -> String {
    // Preserve readable aliases when neither component can contain a separator.
    if server.len() + tool.len() <= 57
        && server
            .bytes()
            .chain(tool.bytes())
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return format!("mcp__{server}__{tool}");
    }
    let mut digest = Sha256::new();
    digest.update((server.len() as u64).to_be_bytes());
    digest.update(server.as_bytes());
    digest.update(tool.as_bytes());
    format!("mcp_pair_{}", URL_SAFE_NO_PAD.encode(digest.finalize()))
}

#[cfg(test)]
#[test]
fn mcp_aliases_distinguish_pairs_across_rediscovery() {
    let long = "outils".repeat(40);
    let pairs = [
        ("a__b", "c"),
        ("a", "b__c"),
        ("a_", "b"),
        ("a", "_b"),
        ("a", long.as_str()),
        ("a", "révision"),
    ];
    let first: BTreeMap<_, _> = pairs
        .iter()
        .map(|&(server, tool)| (mcp_alias(server, tool), (server, tool)))
        .collect();
    assert_eq!(first.len(), pairs.len());
    for (server, tool) in pairs.into_iter().rev() {
        let alias = mcp_alias(server, tool);
        assert_eq!(first[&alias], (server, tool));
        assert!((1..=64).contains(&alias.len()));
        assert!(alias
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte)));
    }
    assert_eq!(mcp_alias("first", "check"), "mcp__first__check");
}

const SKILL_OUTPUT_MAX_BYTES: usize = 50 * 1024;
const SKILL_RESOURCE_MAX_LINES: usize = 2000;

fn skill_resource_limit_error() -> String {
    format!(
        "INPUT_LIMIT: Skill resources must fit within {SKILL_OUTPUT_MAX_BYTES} bytes and {SKILL_RESOURCE_MAX_LINES} lines."
    )
}

fn skill_resource_page(text: String, credential: Option<&str>) -> Result<Page, String> {
    fn fits(text: &str) -> bool {
        text.len() <= SKILL_OUTPUT_MAX_BYTES && text.lines().count() <= SKILL_RESOURCE_MAX_LINES
    }
    if !fits(&text) {
        return Err(skill_resource_limit_error());
    }

    let mut text = Value::String(text);
    if let Some(key) = credential {
        redact_credential_values(&mut text, key);
    }
    let Value::String(text) = text else {
        unreachable!("credential screening preserves the value type");
    };
    if !fits(&text) {
        return Err(skill_resource_limit_error());
    }
    Ok(Page {
        text,
        next_cursor: None,
        overflow: None,
    })
}

#[test]
fn skill_resources_that_do_not_fit_are_rejected() {
    for text in ["x".repeat(60 * 1024), "x\n".repeat(2001)] {
        assert!(matches!(
            skill_resource_page(text, None),
            Err(error) if error.starts_with("INPUT_LIMIT:")
        ));
    }
}

#[test]
fn skill_resources_fit_without_artifacts_and_keep_credential_screening() {
    let text = "é".repeat(SKILL_OUTPUT_MAX_BYTES / 2);
    let page = skill_resource_page(text.clone(), None).unwrap();
    assert_eq!(page.text, text);
    assert!(page.next_cursor.is_none());
    assert!(page.overflow.is_none());

    let text = "x\n".repeat(SKILL_RESOURCE_MAX_LINES);
    assert_eq!(skill_resource_page(text.clone(), None).unwrap().text, text);

    let key = "[credential-placeholder]";
    let text = format!("prefix {key} suffix");
    let page = skill_resource_page(text, Some(key)).unwrap();
    assert_eq!(page.text, "prefix \n suffix");
    let text = format!("{}{key}suffix", "x\n".repeat(SKILL_RESOURCE_MAX_LINES - 1));
    assert!(matches!(
        skill_resource_page(text, Some(key)),
        Err(error) if error.starts_with("INPUT_LIMIT:")
    ));
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SkillArguments {
    name: Option<String>,
    path: Option<String>,
}

impl Tools {
    pub fn new(
        sources: Arc<Mutex<Sources030>>,
        skills: Vec<SkillDescriptor>,
        setup: futures::future::BoxFuture<'static, HostResult<Equipment>>,
        cancel: CancellationToken,
        credential: Option<String>,
    ) -> Self {
        Self {
            sources,
            skills,
            loaded: Mutex::new(BTreeMap::new()),
            setup: Mutex::new(Some(setup)),
            mcp: OnceCell::new(),
            failure: std::sync::Mutex::new(None),
            cancel,
            credential,
        }
    }

    pub async fn close(self) -> HostResult<()> {
        match self.mcp.into_inner() {
            Some(mcp) => mcp.equipment.close().await,
            None => self.failure.into_inner().unwrap().map_or(Ok(()), Err),
        }
    }

    fn catalogue_mcp(equipment: &Equipment) -> HostResult<BTreeMap<String, McpTool>> {
        let mut mcp = BTreeMap::new();
        for (server, name, tool) in equipment.tools() {
            let alias = mcp_alias(server, name);
            if mcp.contains_key(&alias) {
                return Err(failure(
                    "MCP_TOOL_LIST",
                    "/mcpServers",
                    "MCP tools have a conflicting provider alias",
                ));
            }
            let description = tool["description"].as_str().unwrap_or_default();
            mcp.insert(
                alias.clone(),
                McpTool {
                    server: server.to_owned(),
                    name: name.to_owned(),
                    definition: ToolDefinition {
                        name: alias,
                        description: format!("MCP {server}/{name}. {description}"),
                        parameters: tool["inputSchema"].clone(),
                    },
                },
            );
        }
        Ok(mcp)
    }

    fn catalogue(&self) -> Vec<Value> {
        self.skills
            .iter()
            .map(|skill| json!({"key":skill.key,"name":skill.name,"description":skill.description}))
            .collect()
    }

    pub fn skills_definition(&self) -> Vec<ToolDefinition> {
        if self.skills.is_empty() {
            return Vec::new();
        }
        vec![ToolDefinition {
            name: SKILL.into(),
            description: format!(
                "List the selected AgSDL skills, activate one by its key, or read a relative file from an activated skill by providing its key and path (a literal relative file name such as notes#2.md, not URI-encoded). The catalogue and companion files must fit within {SKILL_OUTPUT_MAX_BYTES} UTF-8 bytes. Companion files must also fit within {SKILL_RESOURCE_MAX_LINES} lines. Skills grant no permissions. Selected skills: {}",
                json!(self.catalogue())
            ),
            parameters: json!({
                "type":"object","properties":{"name":{"type":"string"},"path":{"type":"string"}},
                "additionalProperties":false
            }),
        }]
    }
}

#[async_trait::async_trait]
impl Extensions for Tools {
    async fn prepare(&self) -> Result<(), String> {
        let Some(setup) = self.setup.lock().await.take() else {
            return Ok(());
        };
        let result = async {
            let equipment = setup.await?;
            match Self::catalogue_mcp(&equipment) {
                Ok(catalogue) => Ok(McpTools {
                    equipment,
                    catalogue,
                }),
                Err(error) => {
                    equipment.close().await?;
                    Err(error)
                }
            }
        }
        .await;
        match result {
            Ok(tools) => self
                .mcp
                .set(tools)
                .map_err(|_| "MCP equipment already initialized".into()),
            Err(error) => {
                let code = error.code.clone();
                *self.failure.lock().unwrap() = Some(error);
                Err(code)
            }
        }
    }

    fn definitions(&self) -> Vec<ToolDefinition> {
        self.mcp
            .get()
            .into_iter()
            .flat_map(|mcp| mcp.catalogue.values())
            .map(|tool| tool.definition.clone())
            .collect()
    }

    async fn execute(
        &self,
        call: &ToolCall,
        cancel: &CancellationToken,
        output: &ToolOutput,
    ) -> Result<Page, String> {
        if call.name != SKILL {
            if self
                .credential
                .as_deref()
                .is_some_and(|key| contains_credential(&call.arguments, key))
            {
                return Err("MCP arguments contain a configured provider credential".into());
            }
            let mcp = self.mcp.get().ok_or("MCP equipment is unavailable")?;
            let tool = mcp
                .catalogue
                .get(&call.name)
                .ok_or("Unknown or denied MCP tool")?;
            let arguments =
                serde_json::from_str(&call.arguments).map_err(|_| "Invalid MCP arguments")?;
            let reply = mcp
                .equipment
                .call(&tool.server, &tool.name, arguments)
                .await;
            if mcp.equipment.turn_cancel().is_cancelled() {
                self.cancel.cancel();
            }
            let mut reply = reply.ok_or("MCP call denied, cancelled or unavailable")?;
            if let Some(key) = &self.credential {
                redact_credential_values(&mut reply, key);
            }
            return output
                .one_shot(&reply.to_string(), &call.id)
                .map_err(|error| error.to_string());
        }
        if self.skills.is_empty() {
            return Err("No skill is selected for this work".into());
        }
        let args: SkillArguments =
            serde_json::from_str(&call.arguments).map_err(|_| "Invalid skill arguments")?;
        let Some(name) = args.name else {
            if args.path.is_some() {
                return Err("A skill key is required to read a skill resource".into());
            }
            let mut catalogue = json!(self.catalogue());
            if let Some(key) = &self.credential {
                redact_credential_values(&mut catalogue, key);
            }
            let text = catalogue.to_string();
            if text.len() > SKILL_OUTPUT_MAX_BYTES {
                return Err(format!(
                    "INPUT_LIMIT: The skill catalogue exceeds {SKILL_OUTPUT_MAX_BYTES} UTF-8 bytes. Activate a skill directly by its key from the tool description."
                ));
            }
            return Ok(Page {
                text,
                next_cursor: None,
                overflow: None,
            });
        };
        let skill = self
            .skills
            .iter()
            .find(|skill| skill.key == name)
            .ok_or("Skill is not selected for this work")?;
        let serve = async {
            let sources = self.sources.lock().await;
            let mut loaded = self.loaded.lock().await;
            if let Some(path) = args.path {
                let active = loaded
                    .get(&name)
                    .ok_or("Activate the skill before reading its files")?;
                let text = sources
                    .skill_resource(skill, active, &path)
                    .await
                    .map_err(|error| {
                        if error.code == "INPUT_LIMIT" {
                            skill_resource_limit_error()
                        } else {
                            format!("{}: Could not read skill resource", error.code)
                        }
                    })?;
                return skill_resource_page(text, self.credential.as_deref());
            }
            let active = sources
                .load_skill(skill)
                .await
                .map_err(|error| format!("{}: Skill activation failed", error.code))?;
            // The shared resolver bounds the entire selected set at discovery.
            let text = active.instructions.clone();
            loaded.insert(name, active);
            Ok(Page {
                text,
                next_cursor: None,
                overflow: None,
            })
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("Skill call cancelled".into()),
            result = serve => result,
        }
    }
}
