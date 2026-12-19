use argentic_harness::{
    providers::{contains_credential, redact_credential_values, ToolCall, ToolDefinition},
    tools::{Extensions, Page, ToolOutput, SKILL},
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use futures::FutureExt;
use serde::{ser::SerializeMap, Deserialize, Serialize, Serializer};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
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
    setup: Mutex<Option<Setup>>,
    mcp: OnceCell<McpTools>,
    dynamic_definitions: bool,
    failure: std::sync::Mutex<Option<crate::persistence::dto::EngineFailure>>,
    cancel: CancellationToken,
    credential: Option<String>,
}

struct Setup {
    started: bool,
    future: futures::future::BoxFuture<'static, HostResult<McpTools>>,
}

struct McpTools {
    equipment: Equipment,
    catalogue: BTreeMap<String, McpTool>,
    deferred: Option<std::sync::Mutex<DeferredCatalogue>>,
}

struct McpTool {
    server: String,
    name: String,
    definition: ToolDefinition,
}

#[derive(Default)]
struct DeferredCatalogue {
    pending: Option<Vec<Arc<SelectedTool>>>,
    shown: Vec<Arc<SelectedTool>>,
    revision: u64,
}

impl DeferredCatalogue {
    fn refresh(&mut self) {
        let pending = self.pending.take();
        let changed = pending.is_some();
        if let Some(next) = pending {
            self.shown = next;
        }
        let count = self.shown.len();
        self.shown
            .retain(|selected| !selected.stale.load(Ordering::Relaxed));
        if changed || self.shown.len() != count {
            self.revision += 1;
        }
    }
}

struct SelectedTool {
    tool: McpTool,
    advertised: Value,
    stale: AtomicBool,
}

const MCP_SEARCH: &str = "mcp_search";
const MCP_SEARCH_LIMIT: usize = 4;
const MCP_DESCRIPTION_BYTES: usize = 768;

fn search_definition() -> ToolDefinition {
    ToolDefinition {
        name: MCP_SEARCH.into(),
        description: "Find up to four MCP tools by name, description, or exact server/tool. Matching tool schemas become available in the next request. Search again if a tool disappears or changes.".into(),
        parameters: json!({"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchArguments {
    query: String,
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

fn mcp_result_page(reply: &Value, output: &ToolOutput, scope: &str) -> Result<Page, String> {
    struct StatusFirst<'a>(&'a Value);

    impl Serialize for StatusFirst<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            if let Some((fields, status)) = self
                .0
                .as_object()
                .and_then(|fields| fields.get("isError").map(|status| (fields, status)))
            {
                let mut map = serializer.serialize_map(Some(fields.len()))?;
                map.serialize_entry("isError", status)?;
                for (key, value) in fields.iter().filter(|(key, _)| key.as_str() != "isError") {
                    map.serialize_entry(key, value)?;
                }
                map.end()
            } else {
                self.0.serialize(serializer)
            }
        }
    }

    // The preview can end mid-document. Keep the explicit status in its prefix.
    let text = serde_json::to_string(&StatusFirst(reply)).map_err(|error| error.to_string())?;
    output
        .one_shot(&text, scope)
        .map_err(|error| error.to_string())
}

#[test]
fn mcp_preview_keeps_explicit_status_before_long_content() {
    for is_error in [true, false] {
        let reply = json!({
            "content": [{"type": "text", "text": "é".repeat(30 * 1024)}],
            "isError": is_error,
        });
        let page = mcp_result_page(&reply, &ToolOutput::default(), "mcp-call").unwrap();
        assert!(page
            .text
            .starts_with(&format!(r#"{{"isError":{is_error},"content":["#)));
        assert!(page.next_cursor.is_none());
        let full = std::fs::read(page.overflow.unwrap().path()).unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&full).unwrap(), reply);
    }
}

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
        defer_mcp_tools: Option<bool>,
        mcp_budget: usize,
    ) -> Self {
        let discovery = async move {
            let equipment = setup.await?;
            match Self::catalogue_mcp(&equipment, defer_mcp_tools, mcp_budget) {
                Ok(catalogue) => Ok(McpTools {
                    equipment,
                    deferred: catalogue.is_none().then(std::sync::Mutex::default),
                    catalogue: catalogue.unwrap_or_default(),
                }),
                Err(error) => {
                    equipment.close().await?;
                    Err(error)
                }
            }
        };
        // Prepare and close can poll the same parked discovery. Catch a panic
        // inside its future so the slot never retains a poisoned future.
        let future = Box::pin(async move {
            AssertUnwindSafe(discovery)
                .catch_unwind()
                .await
                .unwrap_or_else(|_| {
                    Err(failure(
                        "MCP_TERMINATION_UNCERTAIN",
                        "/mcpServers",
                        "MCP discovery panicked before termination could be confirmed",
                    ))
                })
        });
        Self {
            sources,
            skills,
            loaded: Mutex::new(BTreeMap::new()),
            setup: Mutex::new(Some(Setup {
                started: false,
                future,
            })),
            mcp: OnceCell::new(),
            dynamic_definitions: defer_mcp_tools != Some(false),
            failure: std::sync::Mutex::new(None),
            cancel,
            credential,
        }
    }

    pub async fn close(&self) -> HostResult<()> {
        let setup = self.setup.lock().await.take().filter(|setup| setup.started);
        if let Some(setup) = setup {
            // Stop dropped prepare before discovery completed. Resume the
            // cancelled discovery so it can close and join any sessions it opened.
            self.cancel.cancel();
            return setup.future.await?.equipment.close().await;
        }
        match self.mcp.get() {
            Some(mcp) => mcp.equipment.stop_sessions().await,
            None => self.failure.lock().unwrap().clone().map_or(Ok(()), Err),
        }
    }

    fn catalogue_mcp(
        equipment: &Equipment,
        defer: Option<bool>,
        budget: usize,
    ) -> HostResult<Option<BTreeMap<String, McpTool>>> {
        if defer == Some(true) {
            return Ok(None);
        }
        let mut bytes = 0usize;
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
            let definition = ToolDefinition {
                name: alias.clone(),
                description: format!("MCP {server}/{name}. {description}"),
                parameters: tool["inputSchema"].clone(),
            };
            if defer.is_none() {
                bytes += definition.estimated_bytes();
                if bytes > budget {
                    return Ok(None);
                }
            }
            mcp.insert(
                alias,
                McpTool {
                    server: server.to_owned(),
                    name: name.to_owned(),
                    definition,
                },
            );
        }
        Ok(Some(mcp))
    }

    async fn search_mcp(&self, mcp: &McpTools, arguments: &str) -> Result<Page, String> {
        let deferred = mcp.deferred.as_ref().ok_or("MCP search is unavailable")?;
        let args: SearchArguments =
            serde_json::from_str(arguments).map_err(|_| "Invalid MCP search arguments")?;
        let query = args.query.trim().to_ascii_lowercase();
        if query.is_empty() || query.len() > 256 {
            return Err("The MCP search query must contain between 1 and 256 bytes".into());
        }
        let matches = |server: &str, name: &str, tool: &Value| {
            let matched = if query.contains('/') {
                format!("{server}/{name}").eq_ignore_ascii_case(&query)
            } else {
                name.to_ascii_lowercase().contains(&query)
                    || tool["description"].as_str().is_some_and(|description| {
                        description.to_ascii_lowercase().contains(&query)
                    })
            };
            matched
                && !self
                    .credential
                    .as_deref()
                    .is_some_and(|key| contains_credential(&tool.to_string(), key))
        };
        let mut results = Vec::new();
        let only_server = query.split_once('/').map(|(server, _)| server);
        for (server, name, advertised) in mcp
            .equipment
            .search_tools(only_server, matches, MCP_SEARCH_LIMIT)
            .await
            .map_err(|error| {
                if argentic_harness::tools::ResourceError::from_message(&error.message).is_some() {
                    error.message
                } else {
                    error.code
                }
            })?
        {
            let alias = mcp_alias(&server, &name);
            let description = advertised["description"].as_str().unwrap_or_default();
            let mut description = format!(
                "MCP {server}/{name}. {}",
                &description[..description.floor_char_boundary(MCP_DESCRIPTION_BYTES)]
            );
            description.truncate(description.floor_char_boundary(MCP_DESCRIPTION_BYTES));
            results.push(Arc::new(SelectedTool {
                tool: McpTool {
                    server,
                    name,
                    definition: ToolDefinition {
                        name: alias,
                        description,
                        parameters: advertised["inputSchema"].clone(),
                    },
                },
                advertised,
                stale: AtomicBool::new(false),
            }));
        }
        let aliases: Vec<_> = results
            .iter()
            .map(|selected| &selected.tool.definition.name)
            .collect();
        let text = json!({"matchingTools":aliases,"note":"Matching tool schemas are available in the next request."}).to_string();
        deferred.lock().unwrap().pending = Some(results);
        Ok(Page {
            text,
            next_cursor: None,
            overflow: None,
        })
    }

    fn catalogue(skills: &[SkillDescriptor]) -> Vec<Value> {
        skills
            .iter()
            .map(|skill| json!({"key":skill.key,"name":skill.name,"description":skill.description}))
            .collect()
    }

    pub fn skills_definition(skills: &[SkillDescriptor]) -> Vec<ToolDefinition> {
        if skills.is_empty() {
            return Vec::new();
        }
        vec![ToolDefinition {
            name: SKILL.into(),
            description: format!(
                "List the selected AgSDL skills, activate one by its key, or read a relative file from an activated skill by providing its key and path (a literal relative file name such as notes#2.md, not URI-encoded). The catalogue and companion files must fit within {SKILL_OUTPUT_MAX_BYTES} UTF-8 bytes. Companion files must also fit within {SKILL_RESOURCE_MAX_LINES} lines. Skills grant no permissions. Selected skills: {}",
                json!(Self::catalogue(skills))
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
    async fn prepare(&self, _cancel: &CancellationToken) -> Result<(), String> {
        // Discovery already uses the runtime's work token, the parent of
        // the harness token, so Stop also reaches the equipment during close.
        let mut slot = self.setup.lock().await;
        let Some(setup) = slot.as_mut() else {
            return Ok(());
        };
        setup.started = true;
        let result = setup.future.as_mut().await;
        *slot = None;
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
        let Some(mcp) = self.mcp.get() else {
            return Vec::new();
        };
        if let Some(deferred) = &mcp.deferred {
            if !mcp.equipment.has_servers() {
                return Vec::new();
            }
            let mut catalogue = deferred.lock().unwrap();
            catalogue.refresh();
            return std::iter::once(search_definition())
                .chain(
                    catalogue
                        .shown
                        .iter()
                        .map(|selected| selected.tool.definition.clone()),
                )
                .collect();
        }
        mcp.catalogue
            .values()
            .map(|tool| tool.definition.clone())
            .collect()
    }

    fn definitions_change_between_turns(&self) -> bool {
        self.dynamic_definitions
    }

    fn definition_revision(&self) -> Option<u64> {
        let mcp = self.mcp.get()?;
        let Some(deferred) = &mcp.deferred else {
            return Some(0);
        };
        let mut catalogue = deferred.lock().unwrap();
        catalogue.refresh();
        Some(catalogue.revision)
    }

    async fn execute(
        &self,
        call: &ToolCall,
        cancel: &CancellationToken,
        output: &ToolOutput,
    ) -> Result<Page, String> {
        if matches!(call.name.as_str(), "bash" | "Bash" | "exec_command") {
            return Err("Unknown tool. If shell is available, use shell with command and optional timeout_ms.".into());
        }
        if call.name != SKILL {
            if self
                .credential
                .as_deref()
                .is_some_and(|key| contains_credential(&call.arguments, key))
            {
                return Err("MCP arguments contain a configured provider credential".into());
            }
            let mcp = self.mcp.get().ok_or("MCP equipment is unavailable")?;
            if call.name == MCP_SEARCH {
                return self.search_mcp(mcp, &call.arguments).await;
            }
            let selection = mcp.deferred.as_ref().and_then(|deferred| {
                deferred
                    .lock()
                    .unwrap()
                    .shown
                    .iter()
                    .find(|selected| {
                        selected.tool.definition.name == call.name
                            && !selected.stale.load(Ordering::Relaxed)
                    })
                    .cloned()
            });
            let tool = if mcp.deferred.is_some() {
                &selection
                    .as_ref()
                    .ok_or("Search for this MCP tool before calling it")?
                    .tool
            } else {
                mcp.catalogue
                    .get(&call.name)
                    .ok_or("Unknown or denied MCP tool")?
            };
            let arguments =
                serde_json::from_str(&call.arguments).map_err(|_| "Invalid MCP arguments")?;
            let verified = selection
                .as_ref()
                .map(|selected| (&selected.advertised, &selected.stale));
            let reply = mcp
                .equipment
                .call(&tool.server, &tool.name, arguments, verified, call)
                .await;
            if mcp.equipment.turn_cancel().is_cancelled() {
                self.cancel.cancel();
            }
            let mut reply = reply.ok_or("MCP call denied, cancelled or unavailable")?;
            if let Some(key) = &self.credential {
                redact_credential_values(&mut reply, key);
            }
            return mcp_result_page(&reply, output, &call.id);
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
            let mut catalogue = json!(Self::catalogue(&self.skills));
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        content::ContentContext,
        permissions::{
            normalize_requested, EffectivePolicy, ExecutionPurpose, PathContext, Preset,
            RequestedPermissions,
        },
    };
    use std::time::Duration;

    fn discovery_fixture(
        root: &std::path::Path,
        setup: futures::future::BoxFuture<'static, HostResult<Equipment>>,
        cancel: CancellationToken,
    ) -> Tools {
        let document = json!({"agents":{"worker":{"harness":"argentic"}}});
        let authored = document.to_string();
        let root = root.canonicalize().unwrap();
        let policy = normalize_requested(
            RequestedPermissions::Preset(Preset::ReadOnly),
            PathContext {
                workspace: root.clone(),
                home: root.clone(),
            },
        )
        .unwrap();
        let context = ContentContext::capture(
            "capture".into(),
            format!("{:x}", Sha256::digest(authored.as_bytes())),
            authored,
            None,
            "worker".into(),
            EffectivePolicy::new(policy.clone(), policy.clone(), policy),
            ExecutionPurpose::Agent,
            cancel.clone(),
            Arc::new(|_| Box::pin(async { panic!("unexpected content approval") })),
        )
        .unwrap();
        let private = root.join("private");
        let sources = Sources030::from_context(context, document, root, private).unwrap();
        Tools::new(
            Arc::new(Mutex::new(sources)),
            vec![],
            setup,
            cancel,
            None,
            Some(false),
            0,
        )
    }

    #[tokio::test]
    async fn close_does_not_repoll_panicked_discovery() {
        let temp = tempfile::tempdir().unwrap();
        let cancel = CancellationToken::new();
        let tools = discovery_fixture(
            temp.path(),
            Box::pin(async { panic!("fixture discovery panic") }),
            cancel.clone(),
        );
        // Mirror the harness catching a panic from extension preparation.
        let _ = AssertUnwindSafe(tools.prepare(&cancel))
            .catch_unwind()
            .await;
        let error = tools.close().await.unwrap_err();
        assert_eq!(error.code, "MCP_TERMINATION_UNCERTAIN");
    }

    #[tokio::test]
    async fn close_resumes_discovery_after_short_stop_grace() {
        let temp = tempfile::tempdir().unwrap();
        let cancel = CancellationToken::new();
        let discovery_cancel = cancel.clone();
        let (release, released) = tokio::sync::oneshot::channel();
        let tools = discovery_fixture(
            temp.path(),
            Box::pin(async move {
                discovery_cancel.cancelled().await;
                released.await.unwrap();
                Err(failure(
                    "CANCELLED",
                    "/mcpServers",
                    "Fixture cleanup finished",
                ))
            }),
            cancel.clone(),
        );
        cancel.cancel();
        assert!(
            tokio::time::timeout(Duration::from_millis(1), tools.prepare(&cancel))
                .await
                .is_err()
        );
        release.send(()).unwrap();
        let error = tools.close().await.unwrap_err();
        assert_eq!(error.code, "CANCELLED");
    }
}
