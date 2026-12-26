//! Only terminal events from the selected session can complete a work.
//! Intermediate assistant messages, tool output and reasoning never become the reply.
use super::{
    bridge::{wire_name, Bridge},
    cli_error, CliHarness030, Result,
};
use crate::engine::harness_config::{isolated_command, private_home};
use argentic_harness::tools::Registry;
use serde_json::{json, Value};
use std::{path::Path, process::Stdio, sync::Arc};
use tokio::process::Command;

pub(super) struct Session {
    pub home: Arc<tempfile::TempDir>,
    pub id: Option<String>,
    claude_cost: Option<u64>,
    pub credential_digest: Option<[u8; 32]>,
    pub reusable: bool,
}

impl Session {
    pub fn new(credential_digest: Option<[u8; 32]>) -> Result<Self> {
        let home = private_home().map_err(|_| cli_error("Cannot create the private CLI home"))?;
        std::fs::create_dir(home.path().join("work"))
            .map_err(|_| cli_error("Cannot create the CLI working directory"))?;
        Ok(Self {
            home: Arc::new(home),
            id: None,
            claude_cost: Some(0),
            credential_digest,
            reusable: true,
        })
    }
}

pub(super) struct Launch<'a> {
    pub kind: CliHarness030,
    pub retry: &'a crate::engine::runtime::admission::RetrySignal,
    pub executable: &'a Path,
    pub model: &'a str,
    pub effort: Option<&'a str>,
    pub version: &'a str,
    pub key: Option<&'a str>,
    pub endpoint: Option<&'a str>,
    pub turns: u32,
    pub tools: Vec<String>,
}

impl Launch<'_> {
    pub fn tool_names(kind: CliHarness030, registry: &Registry) -> Vec<String> {
        registry
            .definitions()
            .map(|(_, tool)| match kind {
                CliHarness030::ClaudeCode => format!("mcp__argentic__{}", wire_name(&tool.name)),
                CliHarness030::OpenCode => format!("argentic_{}", wire_name(&tool.name)),
            })
            .collect()
    }

    pub fn command(&self, session: &Session, bridge: &Bridge) -> Result<Command> {
        let home = session.home.path();
        let mut command = isolated_command(self.executable, home);
        command.current_dir(home.join("work")).stdin(Stdio::piped());
        match self.kind {
            CliHarness030::ClaudeCode => {
                let mcp = json!({"mcpServers":{"argentic":{"type":"http","url":bridge.url,
                    "headers":{"Authorization":"Bearer ${ARGENTIC_MCP_BRIDGE_TOKEN}"}}}});
                command
                    .env("ARGENTIC_MCP_BRIDGE_TOKEN", &bridge.token)
                    .env(
                        "ANTHROPIC_API_KEY",
                        self.key
                            .ok_or_else(|| cli_error("Missing Claude API key"))?,
                    )
                    .env("ENABLE_TOOL_SEARCH", "false")
                    .args([
                        "--bare",
                        "--print",
                        "--output-format",
                        "stream-json",
                        "--verbose",
                        "--model",
                        self.model,
                        "--disable-slash-commands",
                        "--setting-sources",
                        "",
                        "--permission-mode",
                        "dontAsk",
                        "--strict-mcp-config",
                        "--mcp-config",
                        &mcp.to_string(),
                        "--tools",
                        "",
                        "--allowedTools",
                    ])
                    .args(&self.tools)
                    .args(["--max-turns", &self.turns.to_string()]);
                if let Some(url) = self.endpoint {
                    command.env("ANTHROPIC_BASE_URL", url);
                }
                if let Some(effort) = self.effort {
                    command.args(["--effort", effort]);
                }
                if let Some(id) = &session.id {
                    command.args(["--resume", id]);
                }
            }
            CliHarness030::OpenCode => {
                let (provider, model) = self
                    .model
                    .split_once('/')
                    .ok_or_else(|| cli_error("Invalid OpenCode model"))?;
                let mut rules = vec![json!({"action":"*","resource":"*","effect":"deny"})];
                rules.extend(
                    self.tools
                        .iter()
                        .map(|name| json!({"action":name,"resource":"*","effect":"allow"})),
                );
                let mut server = bridge.connection();
                server["type"] = json!("remote");
                server["oauth"] = json!(false);
                server["codemode"] = json!(false);
                let mut config = json!({
                    "agents":{"argentic":{"mode":"primary","steps":self.turns,"permissions":rules}},
                    "mcp":{"servers":{"argentic":server}},
                    "compaction":{"background":false}
                });
                if let Some(url) = self.endpoint {
                    config["providers"][provider] = json!({
                        "name":provider,"package":"@ai-sdk/openai-compatible",
                        "settings":{"baseURL":url},
                        "models":{(model):{"name":model,"capabilities":{"tools":true}}}
                    });
                }
                if let Some(key) = self.key {
                    command.env("ARGENTIC_PROVIDER_KEY", key);
                    config["providers"][provider]["env"] = json!(["ARGENTIC_PROVIDER_KEY"]);
                }
                let selection = match self.effort {
                    Some(effort) => format!("{}#{effort}", self.model),
                    None => self.model.to_owned(),
                };
                command
                    .env("OPENCODE_CONFIG_CONTENT", config.to_string())
                    .args([
                        "run",
                        "--standalone",
                        "--format",
                        "json",
                        "--title",
                        "Argentic work",
                        "--agent",
                        "argentic",
                        "--model",
                        &selection,
                    ]);
                if let Some(id) = &session.id {
                    command.args(["--session", id]);
                }
            }
        }
        Ok(command)
    }
}

#[derive(Default)]
pub(super) struct Output {
    session: Option<String>,
    initialized: bool,
    active_step: Option<String>,
    text: String,
    finished: bool,
}

fn malformed() -> crate::persistence::dto::EngineFailure {
    cli_error("Invalid, incomplete or uncorrelated CLI response")
}

// Claude resolves family aliases before emitting its init event. Explicit
// model IDs must still match exactly, even within the same family.
fn claude_model_matches(requested: &str, observed: &str) -> bool {
    if requested == observed {
        return true;
    }
    let family = requested.strip_suffix("[1m]").unwrap_or(requested);
    if !matches!(family, "sonnet" | "opus" | "haiku" | "fable") {
        return false;
    }
    let observed = observed.strip_suffix("[1m]").unwrap_or(observed);
    observed
        .strip_prefix(&format!("claude-{family}-"))
        .is_some_and(|version| {
            version
                .split('-')
                .all(|segment| !segment.is_empty() && segment.bytes().all(|b| b.is_ascii_digit()))
        })
}

impl Output {
    fn correlate(&mut self, value: &Value, previous: Option<&str>) -> Result<()> {
        let id = value
            .as_str()
            .filter(|id| {
                !id.is_empty()
                    && id.len() <= 128
                    && id
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
                    && !id.starts_with('-')
            })
            .ok_or_else(malformed)?;
        if previous.is_some_and(|expected| id != expected)
            || self
                .session
                .as_deref()
                .is_some_and(|expected| id != expected)
        {
            return Err(malformed());
        }
        self.session.get_or_insert_with(|| id.to_owned());
        Ok(())
    }

    pub fn frame(
        &mut self,
        input: &[u8],
        launch: &Launch<'_>,
        session: &mut Session,
        usage: &mut crate::engine::usage::ReportedUsage,
    ) -> Result<()> {
        let previous = session.id.as_deref();
        let frame = std::str::from_utf8(input)
            .ok()
            .and_then(|line| argentic_core::durable_json::value(line).ok())
            .ok_or_else(malformed)?;
        let kind = frame["type"].as_str().ok_or_else(malformed)?;
        if self.finished || kind == "error" {
            return Err(malformed());
        }
        match launch.kind {
            CliHarness030::ClaudeCode => {
                self.correlate(&frame["session_id"], previous)?;
                match kind {
                    "system" if frame["subtype"] == "init" => {
                        let tools = frame["tools"].as_array().ok_or_else(malformed)?;
                        if self.initialized
                            || frame["permissionMode"] != "dontAsk"
                            || !frame["model"]
                                .as_str()
                                .is_some_and(|model| claude_model_matches(launch.model, model))
                            || frame["claude_code_version"] != launch.version
                            || tools.len() != launch.tools.len()
                            || !launch
                                .tools
                                .iter()
                                .all(|name| tools.iter().any(|tool| tool == name))
                            || !frame["mcp_servers"].as_array().is_some_and(|servers| {
                                servers.len() == 1
                                    && servers[0]["name"] == "argentic"
                                    && servers[0]["status"] == "connected"
                            })
                        {
                            return Err(cli_error(
                                "Claude Code did not confirm the requested model and tool profile",
                            ));
                        }
                        self.initialized = true;
                    }
                    "system" if self.initialized && frame["subtype"] == "api_retry" => {
                        // Only the correlated CLI event can affect admission.
                        // The host chooses the delay, independently of this payload.
                        if let (Some(attempt), Some(max), Some(_)) = (
                            frame["attempt"].as_u64(),
                            frame["max_retries"].as_u64(),
                            frame["retry_delay_ms"].as_u64(),
                        ) {
                            if (1..=max).contains(&attempt) {
                                launch.retry.report();
                            }
                        }
                    }
                    "assistant" => usage.claude_message(&frame["message"]),
                    "result" => {
                        if !self.initialized {
                            return Err(malformed());
                        }
                        // Failed terminal results (including a turn ceiling)
                        // can report work already spent. No text is accepted.
                        if frame["subtype"]
                            .as_str()
                            .is_some_and(|s| s == "success" || s.starts_with("error_"))
                        {
                            usage.claude(&frame, &mut session.claude_cost);
                        }
                        if frame["subtype"] != "success"
                            || frame["is_error"] != false
                            || frame["terminal_reason"] != "completed"
                            || !matches!(
                                frame["stop_reason"].as_str(),
                                Some("end_turn" | "stop_sequence")
                            )
                        {
                            return Err(cli_error(
                                "Claude Code did not finish the turn successfully",
                            ));
                        }
                        self.text = frame["result"].as_str().ok_or_else(malformed)?.to_owned();
                        self.finished = true;
                    }
                    _ => {}
                }
            }
            CliHarness030::OpenCode => {
                self.correlate(&frame["sessionID"], previous)?;
                // OpenCode emits retry at the frame root. It suppresses
                // the duplicate step_start on a retry of the same message.
                // Discard any visible prefix from the abandoned attempt.
                if kind == "retry" {
                    let step = frame["messageID"].as_str().ok_or_else(malformed)?;
                    if self.active_step.as_deref() != Some(step)
                        || !frame["attempt"].as_u64().is_some_and(|n| n > 0)
                        || frame["nextRetryAt"].as_u64().is_none()
                        || frame.get("part").is_some()
                    {
                        return Err(malformed());
                    }
                    self.text.clear();
                    usage.missed_attempt();
                    launch.retry.report();
                    return Ok(());
                }
                let part = &frame["part"];
                if part["sessionID"] != frame["sessionID"] {
                    return Err(malformed());
                }
                let step = part["messageID"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(malformed)?;
                if kind == "step_start" && self.active_step.is_none() {
                    self.active_step = Some(step.to_owned());
                    self.text.clear();
                    return Ok(());
                }
                if self.active_step.as_deref() != Some(step) {
                    return Err(malformed());
                }
                match kind {
                    "text" => self
                        .text
                        .push_str(part["text"].as_str().ok_or_else(malformed)?),
                    "tool_use" if launch.tools.iter().any(|name| part["tool"] == *name) => {}
                    "reasoning" => {}
                    "step_finish" => {
                        self.active_step = None;
                        usage.opencode(part);
                        match part["reason"].as_str() {
                            Some("stop") => self.finished = true,
                            Some("tool-calls") => {}
                            _ => {
                                return Err(cli_error(
                                    "OpenCode did not finish the step successfully",
                                ))
                            }
                        }
                    }
                    _ => return Err(malformed()),
                }
            }
        }
        Ok(())
    }

    pub fn finish(self, session: &mut Session) -> Result<String> {
        if !self.finished {
            return Err(malformed());
        }
        session.id = self.session;
        Ok(self.text)
    }
}

#[cfg(test)]
mod tests {
    use super::claude_model_matches;

    #[test]
    fn only_a_family_alias_can_expand_to_a_different_claude_id() {
        assert!(claude_model_matches("sonnet", "claude-sonnet-5-6"));
        assert!(claude_model_matches("opus[1m]", "claude-opus-4-7[1m]"));
        assert!(!claude_model_matches("sonnet", "claude-opus-5-6"));
        assert!(!claude_model_matches("sonnet", "claude-sonnet-something"));
        assert!(!claude_model_matches(
            "claude-sonnet-4-6",
            "claude-sonnet-5-6"
        ));
    }
}
