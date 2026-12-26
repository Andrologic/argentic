//! Dedicated captured-server transport for AgSDL030. Existing UI clients keep
//! their formatting, connection selection and timeout behavior unchanged.
//! Raw JSON tokens never pass through a floating-point representation.
pub(crate) const MAX_MCP_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const MCP_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const INITIALIZATION_TIMEOUT_MESSAGE: &str = "MCP initialization timed out";
pub(crate) const DISCOVERY_TIMEOUT_MESSAGE: &str = "MCP tool discovery timed out";
pub(crate) const DELIVERY_TIMEOUT_MESSAGE: &str = "MCP request delivery timed out";
pub(crate) const TOOL_HANDOFF_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const MAX_SSE_RETRY_MS: u64 = 30_000;
const MAX_SSE_RESUMES_WITHOUT_PROGRESS: usize = 3;
pub(crate) const TOOL_BUDGET_EXPIRED: &str = "MCP_TOOL_BUDGET_EXPIRED";
const HTTP_SESSION_CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

use std::{
    collections::{BTreeMap, VecDeque},
    net::SocketAddr,
    path::PathBuf,
    process::Stdio,
    time::Duration,
};

use argentic_core::durable_json::{self, JsonFragment};
use serde::Serialize;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    sync::{oneshot, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use crate::agsdl_host_calls::{
    CallError, CallIdentity, CommandGrant, Control, HostPort, HumanReply, HumanTicket,
    PhysicalEvidence, Result,
};
use crate::process::ContainedBackgroundProcess;

#[derive(Clone, Copy)]
pub(crate) enum Protocol {
    Legacy,
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "Native capture currently selects legacy MCP; transport tests exercise modern MCP"
        )
    )]
    Modern,
}

/// Resolved native capture. Callers must authorize every frozen IP, including
/// private/loopback endpoints, before constructing this value. No proxy, redirect,
/// DNS rebinding, reconnect, automatic retry or global UI lookup occurs here.
pub(crate) struct HttpServer {
    pub url: url::Url,
    pub addresses: Vec<SocketAddr>,
    #[cfg(test)]
    pub test_root: Option<reqwest::Certificate>,
    pub headers: reqwest::header::HeaderMap,
    pub secret_values: Vec<String>,
    /// Captured tools/list schema, bound by the native host to this exact tool.
    pub tool_schema: Option<(String, String)>,
}
pub(crate) struct StdioServer {
    pub program: PathBuf,
    pub arguments: Vec<String>,
    pub grant: CommandGrant,
    pub secret_values: Vec<String>,
}
pub(crate) enum ServerTransport {
    Stdio(StdioServer),
    Http(HttpServer),
}
pub(crate) struct CapturedServer {
    pub document_name: String,
    pub capture_digest: String,
    pub protocol: Protocol,
    pub transport: ServerTransport,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct McpReceipt {
    pub is_error: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub structured_content_json: Option<String>,
    pub text: String,
    pub raw_result_json: String,
}

/// Reject ambiguous envelopes; preserve each value's original JSON bytes.
fn object(json: &str) -> Result<BTreeMap<String, JsonFragment<'_>>> {
    durable_json::object(json).map_err(|e| CallError::transport(format!("Invalid MCP object: {e}")))
}
fn string(value: &JsonFragment<'_>) -> Result<String> {
    serde_json::from_str(value.get())
        .map_err(|e| CallError::transport(format!("Invalid MCP string: {e}")))
}
fn encode<T: Serialize>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(|e| CallError::transport(e.to_string()))
}

pub(crate) fn receipt(raw: String) -> Result<McpReceipt> {
    let fields = object(&raw)?;
    let is_error = fields
        .get("isError")
        .map(|v| serde_json::from_str::<bool>(v.get()))
        .transpose()
        .map_err(|_| CallError::transport("MCP isError is not a boolean"))?
        .unwrap_or(false);
    let structured_content_json = fields.get("structuredContent").map(|v| v.get().to_owned());
    let mut texts = Vec::new();
    if let Some(content) = fields.get("content") {
        let blocks = durable_json::array(content.get())
            .map_err(|e| CallError::transport(format!("Invalid MCP content: {e}")))?;
        for block in blocks {
            let item = object(block)?;
            // MCP requires a type on every content block.
            let kind = item
                .get("type")
                .map(|v| string(v))
                .transpose()?
                .ok_or_else(|| CallError::transport("MCP content block has no type"))?;
            if kind == "text" {
                texts.push(string(
                    item.get("text")
                        .ok_or_else(|| CallError::transport("Missing MCP text"))?,
                )?);
            }
        }
    }
    if !fields.contains_key("content") && structured_content_json.is_none() {
        return Err(CallError::transport(
            "MCP result has neither content nor structuredContent",
        ));
    }
    Ok(McpReceipt {
        is_error,
        structured_content_json,
        text: texts.join("\n"),
        raw_result_json: raw,
    })
}

enum ToolResult {
    Continue {
        extra: String,
        requests: Option<Vec<String>>,
    },
    Complete(McpReceipt),
}

fn tool_result(raw: &str, can_continue: bool) -> Result<ToolResult> {
    let fields = object(raw)?;
    if fields.contains_key("task") {
        return Err(CallError::new(
            "UNCERTAIN",
            "MCP task termination is unavailable",
        ));
    }
    match fields
        .get("resultType")
        .map(|v| string(v))
        .transpose()?
        .as_deref()
    {
        Some("input_required") => {
            if !can_continue {
                return Err(CallError::new(
                    "UNCERTAIN",
                    "Unsupported MCP continuation or interaction limit exceeded",
                ));
            }
            let state = fields.get("requestState").map(|v| string(v)).transpose()?;
            if state.as_ref().is_some_and(|s| s.len() > 128 * 1024) {
                return Err(CallError::transport(
                    "MCP requestState exceeds the 128 KiB limit",
                ));
            }
            let requests = fields
                .get("inputRequests")
                .map(|v| object(v.get()))
                .transpose()?;
            if state.is_none() && requests.as_ref().is_none_or(|r| r.is_empty()) {
                return Err(CallError::transport(
                    "MCP input_required has no state or prompts",
                ));
            }
            let mut extra = String::new();
            if let Some(value) = fields.get("requestState") {
                extra.push_str(&format!(",\"requestState\":{}", value.get()));
            }
            let requests = requests.filter(|r| !r.is_empty());
            if let Some(requests) = &requests {
                for request in requests.values() {
                    let fields = object(request.get())?;
                    if fields
                        .get("method")
                        .map(|v| string(v))
                        .transpose()?
                        .as_deref()
                        != Some("elicitation/create")
                    {
                        return Err(CallError::transport(
                            "Only MCP form elicitation is supported",
                        ));
                    }
                    let params = object(
                        fields
                            .get("params")
                            .ok_or_else(|| {
                                CallError::transport("MCP elicitation has no parameters")
                            })?
                            .get(),
                    )?;
                    if !params.contains_key("requestedSchema")
                        || params
                            .get("mode")
                            .map(|v| string(v))
                            .transpose()?
                            .is_some_and(|m| m != "form")
                    {
                        return Err(CallError::transport(
                            "Only MCP form elicitation is supported",
                        ));
                    }
                }
            }
            Ok(ToolResult::Continue {
                extra,
                requests: requests.map(|entries| entries.into_keys().collect()),
            })
        }
        Some("task") => Err(CallError::new(
            "UNCERTAIN",
            "MCP task requires a captured task completion adapter; remote effect may remain active",
        )),
        None | Some("complete") => receipt(raw.to_owned())
            .map(ToolResult::Complete)
            .map_err(|_| CallError::transport("Malformed MCP tool result")),
        Some(_) => Err(CallError::transport("Unknown MCP resultType")),
    }
}

fn header_value(value: &str) -> String {
    let bytes = value.as_bytes();
    let wrap = bytes.first().is_some_and(|b| matches!(b, b' ' | b'\t'))
        || bytes.last().is_some_and(|b| matches!(b, b' ' | b'\t'))
        || bytes.iter().any(|b| *b < 0x20 || *b > 0x7e)
        || (value.starts_with("=?base64?") && value.ends_with("?="));
    if wrap {
        use base64::Engine;
        format!(
            "=?base64?{}?=",
            base64::engine::general_purpose::STANDARD.encode(value)
        )
    } else {
        value.to_owned()
    }
}

fn parameter_headers(schema: &str, arguments: &str) -> Result<reqwest::header::HeaderMap> {
    use serde_json::Value;
    fn visit(
        value: &Value,
        allowed: bool,
        path: &mut Vec<String>,
        found: &mut Vec<(Vec<String>, String, String)>,
        seen: &mut std::collections::HashSet<String>,
    ) -> Result<()> {
        match value {
            Value::Object(map) => {
                if let Some(annotation) = map.get("x-mcp-header") {
                    let name = annotation
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| CallError::transport("Invalid MCP header annotation"))?;
                    if !allowed || path.is_empty() || !seen.insert(name.to_ascii_lowercase()) {
                        return Err(CallError::transport(
                            "Invalid or duplicate MCP header annotation",
                        ));
                    }
                    let header = format!("mcp-param-{name}");
                    reqwest::header::HeaderName::from_bytes(header.as_bytes())
                        .map_err(|_| CallError::transport("Invalid MCP header name"))?;
                    let kind = map
                        .get("type")
                        .and_then(Value::as_str)
                        .filter(|s| matches!(*s, "string" | "integer" | "boolean"))
                        .ok_or_else(|| {
                            CallError::transport(
                                "MCP header annotation must target a primitive type",
                            )
                        })?;
                    found.push((path.clone(), header, kind.into()));
                }
                for (key, child) in map {
                    if key == "properties" && allowed {
                        let properties = child.as_object().ok_or_else(|| {
                            CallError::transport("MCP schema properties must be an object")
                        })?;
                        for (name, schema) in properties {
                            path.push(name.clone());
                            visit(schema, true, path, found, seen)?;
                            path.pop();
                        }
                    } else if key != "x-mcp-header" {
                        visit(child, false, path, found, seen)?;
                    }
                }
            }
            Value::Array(items) => {
                for child in items {
                    visit(child, false, path, found, seen)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    let schema: Value =
        durable_json::value(schema).map_err(|e| CallError::transport(e.to_string()))?;
    let args: Value =
        durable_json::value(arguments).map_err(|e| CallError::transport(e.to_string()))?;
    let mut found = Vec::new();
    visit(
        &schema,
        true,
        &mut Vec::new(),
        &mut found,
        &mut std::collections::HashSet::new(),
    )?;
    let mut headers = reqwest::header::HeaderMap::new();
    for (path, name, kind) in found {
        let mut value = &args;
        for key in path {
            match value.get(&key) {
                Some(next) => value = next,
                None => {
                    value = &Value::Null;
                    break;
                }
            }
        }
        if value.is_null() {
            continue;
        }
        let text = match kind.as_str() {
            "string" => value.as_str().map(str::to_owned),
            "boolean" => value.as_bool().map(|v| v.to_string()),
            "integer" => value
                .as_i64()
                .filter(|n| n.unsigned_abs() <= 9_007_199_254_740_991)
                .map(|n| n.to_string()),
            _ => None,
        }
        .ok_or_else(|| {
            CallError::transport("MCP annotated argument is not a supported safe primitive")
        })?;
        let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| CallError::transport("Invalid MCP header name"))?;
        let value = reqwest::header::HeaderValue::from_str(&header_value(&text))
            .map_err(|_| CallError::transport("Invalid MCP header value"))?;
        headers.insert(name, value);
    }
    Ok(headers)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HttpToolIdentity {
    pub(crate) server: String,
    pub(crate) request_id: String,
    pub(crate) session_id: Option<String>,
    pub(crate) protocol_version: Option<&'static str>,
}

/// Acquires the native admission guard retained until the HTTP body is handed off.
pub(crate) type ToolAdmission = std::sync::Arc<
    dyn Fn(Option<HttpToolIdentity>) -> futures::future::BoxFuture<'static, Result<Box<dyn Send>>>
        + Send
        + Sync,
>;

pub(crate) struct Session {
    server: String,
    protocol: Protocol,
    next_id: u64,
    tool_in_flight: bool,
    tool_admission: Option<ToolAdmission>,
    tool_request_scope: Option<String>,
    secret_values: Vec<String>,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    linux_read_scope: Option<serde_json::Value>,
    wire: Wire,
}
enum StdioProcess {
    Native(ContainedBackgroundProcess),
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    Linux(Box<argentic_harness::tools::linux_mcp::Process>),
}

enum Wire {
    Stdio {
        process: StdioProcess,
        stdin: tokio::process::ChildStdin,
        stdout: BufReader<tokio::process::ChildStdout>,
        partial: Vec<u8>,
        stderr: tokio::task::JoinHandle<std::io::Result<()>>,
        policy_digest: String,
        profile_digest: String,
    },
    Http(HttpWire),
}
struct HttpWire {
    client: reqwest::Client,
    url: url::Url,
    headers: reqwest::header::HeaderMap,
    session: Option<String>,
    version: Option<&'static str>,
    responses: VecDeque<Body>,
    tool_schema: Option<(String, String)>,
    parameter_headers: reqwest::header::HeaderMap,
    listener_failure: Option<ListenerFailure>,
    listener: Option<tokio::task::JoinHandle<()>>,
    listener_stop: Option<CancellationToken>,
    sse_retry_cap_ms: u64,
    private: bool,
}
type PostResponse = futures::future::BoxFuture<'static, reqwest::Result<reqwest::Response>>;
type ListenerFailure = watch::Receiver<Option<CallError>>;

pub(crate) struct PendingToolCall {
    base: String,
    id: String,
    response: Option<PostResponse>,
}

struct Body {
    response: reqwest::Response,
    buffer: Vec<u8>,
    sse: bool,
    framing: SseFraming,
    eof: bool,
    last_event_id: Option<String>,
    retry_ms: u64,
    resume_attempts: usize,
}

pub(crate) fn require_stdio() -> Result<()> {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        Ok(())
    } else {
        Err(CallError::new(
            "MCP_STDIO_UNAVAILABLE",
            "Confined local MCP requires macOS ARM64",
        ))
    }
}

pub(crate) fn start(server: CapturedServer) -> Result<Session> {
    start_attributed(server, None)
}

pub(crate) fn start_attributed(
    server: CapturedServer,
    containment_id: Option<&str>,
) -> Result<Session> {
    if matches!(&server.transport, ServerTransport::Stdio(_)) {
        require_stdio()?;
    }
    start_with_stdio(server, containment_id, |config| {
        config.grant.sandbox.command(
            &config.program,
            &config.arguments,
            &config.grant.workspace,
            &config.grant.environment,
        )
    })
}

/// Linux exercises the real stdio protocol and process ownership with a local
/// test peer. The production spawn still requires the qualified sandbox.
#[cfg(all(test, unix))]
pub(crate) fn start_test_stdio(server: CapturedServer) -> Result<Session> {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        return start(server);
    }
    start_with_stdio(server, None, |config| {
        let mut command = crate::process::background_tokio_command("/bin/sh");
        command
            .args([
                "-c",
                "printf 'MACRO_SEATBELT_STARTED_V1\n'; exec \"$@\"",
                "mcp-test",
            ])
            .arg(&config.program)
            .args(&config.arguments)
            .current_dir(&config.grant.workspace)
            .env_clear()
            .envs(&config.grant.environment)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        Ok(command)
    })
}

fn start_with_stdio(
    server: CapturedServer,
    containment_id: Option<&str>,
    stdio: impl FnOnce(&StdioServer) -> std::result::Result<tokio::process::Command, String>,
) -> Result<Session> {
    if server.document_name.is_empty() || server.capture_digest.is_empty() {
        return Err(CallError::new(
            "CORRELATION",
            "MCP server is not a captured document definition",
        ));
    }
    let secret_values;
    let wire = match server.transport {
        ServerTransport::Stdio(config) => {
            let mut command = stdio(&config).map_err(CallError::transport)?;
            secret_values = config.secret_values;
            let policy = &config.grant.sandbox;
            command.stdin(Stdio::piped());
            let process = match containment_id {
                Some(id) => ContainedBackgroundProcess::spawn_attributed(command, id),
                None => ContainedBackgroundProcess::spawn(command),
            };
            let mut process = process.map_err(|e| CallError::transport(e.to_string()))?;
            let stdin = process.take_stdin().expect("piped MCP stdin");
            let stdout = process.take_stdout().expect("piped MCP stdout");
            let stderr = process.take_stderr().expect("piped MCP stderr");
            stdio_wire(
                StdioProcess::Native(process),
                (stdin, stdout, stderr),
                policy.policy_digest().into(),
                policy.profile_digest().into(),
            )
        }
        ServerTransport::Http(config) => {
            if !matches!(config.url.scheme(), "http" | "https")
                || !config.url.username().is_empty()
                || config.url.password().is_some()
                || config.url.fragment().is_some()
                || config.addresses.is_empty()
            {
                return Err(CallError::transport(
                    "MCP endpoint must have an authorized HTTP URL and frozen addresses",
                ));
            }
            let host = config
                .url
                .host_str()
                .ok_or_else(|| CallError::transport("MCP endpoint has no host"))?;
            let port = config
                .url
                .port_or_known_default()
                .ok_or_else(|| CallError::transport("MCP endpoint has no port"))?;
            if config
                .addresses
                .iter()
                .any(|address| address.port() != port)
            {
                return Err(CallError::new(
                    "CORRELATION",
                    "Captured MCP address port differs from endpoint",
                ));
            }
            if let Ok(literal) = host
                .trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<std::net::IpAddr>()
            {
                if config
                    .addresses
                    .iter()
                    .any(|address| address.ip() != literal)
                {
                    return Err(CallError::new(
                        "CORRELATION",
                        "MCP IP literal differs from captured addresses",
                    ));
                }
            }
            let mut pinned = config.addresses;
            for address in &mut pinned {
                address.set_port(0);
            }
            let builder = reqwest::Client::builder()
                .connect_timeout(HTTP_CONNECT_TIMEOUT)
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .resolve_to_addrs(host, &pinned);
            #[cfg(test)]
            let builder = match config.test_root {
                Some(root) => builder.add_root_certificate(root),
                None => builder,
            };
            let client = builder
                .build()
                .map_err(|e| CallError::transport(e.to_string()))?;
            secret_values = config.secret_values;
            let mut headers = config.headers;
            let reserved: Vec<_> = headers
                .keys()
                .filter(|name| !can_set_header(name))
                .cloned()
                .collect();
            for name in reserved {
                headers.remove(name);
            }
            Wire::Http(HttpWire {
                client,
                url: config.url,
                headers,
                session: None,
                version: match server.protocol {
                    Protocol::Legacy => None,
                    Protocol::Modern => Some("2026-07-28"),
                },
                responses: VecDeque::new(),
                tool_schema: config.tool_schema,
                parameter_headers: Default::default(),
                listener_failure: None,
                listener: None,
                listener_stop: None,
                sse_retry_cap_ms: MAX_SSE_RETRY_MS,
                private: false,
            })
        }
    };
    Ok(Session::new(
        server.document_name,
        server.protocol,
        secret_values,
        wire,
    ))
}

fn stdio_wire(
    process: StdioProcess,
    (stdin, stdout, mut diagnostics): (
        tokio::process::ChildStdin,
        tokio::process::ChildStdout,
        tokio::process::ChildStderr,
    ),
    policy_digest: String,
    profile_digest: String,
) -> Wire {
    let stderr = tokio::spawn(async move {
        // Drain diagnostics without retaining secrets or server log output.
        let mut buffer = [0; 8192];
        while diagnostics.read(&mut buffer).await? != 0 {}
        Ok(())
    });
    Wire::Stdio {
        process,
        stdin,
        stdout: BufReader::new(stdout),
        partial: Vec::new(),
        stderr,
        policy_digest,
        profile_digest,
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub(crate) async fn start_linux_stdio(
    mut process: argentic_harness::tools::linux_mcp::Process,
    server: String,
    protocol: Protocol,
    secret_values: Vec<String>,
    policy_digest: String,
    read_scope: serde_json::Value,
) -> Result<Session> {
    use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
    let pipes = (|| {
        let (stdin, stdout, stderr) = process.take_pipes()?;
        Ok::<_, std::io::Error>((
            ChildStdin::from_std(stdin)?,
            ChildStdout::from_std(stdout)?,
            ChildStderr::from_std(stderr)?,
        ))
    })();
    let pipes = match pipes {
        Ok(pipes) => pipes,
        Err(error) => {
            process.close().await.map_err(|_| {
                CallError::new(
                    "MCP_TERMINATION_UNCERTAIN",
                    "Local MCP process cleanup could not be confirmed",
                )
            })?;
            return Err(CallError::transport(error.to_string()));
        }
    };
    let wire = stdio_wire(
        StdioProcess::Linux(Box::new(process)),
        pipes,
        policy_digest,
        "argentic-linux-bwrap-seccomp-landlock".into(),
    );
    let mut session = Session::new(server, protocol, secret_values, wire);
    session.linux_read_scope = Some(read_scope);
    Ok(session)
}

pub(crate) fn can_set_header(name: &reqwest::header::HeaderName) -> bool {
    !name.as_str().starts_with("mcp-")
        && !matches!(
            name.as_str(),
            "host"
                | "content-length"
                | "accept"
                | "content-type"
                | "last-event-id"
                | "connection"
                | "transfer-encoding"
                | "upgrade"
                | "proxy-authorization"
                | "proxy-connection"
                | "te"
                | "trailer"
                | "expect"
                | "keep-alive"
        )
}

async fn discovery<T>(
    operation: impl std::future::Future<Output = Result<T>>,
    timeout_message: &'static str,
) -> Result<T> {
    tokio::time::timeout(MCP_DISCOVERY_TIMEOUT, operation)
        .await
        .map_err(|_| CallError::new("TIMEOUT", timeout_message))?
}

impl Session {
    pub(crate) fn resource_error(
        &mut self,
    ) -> Option<(
        argentic_harness::tools::ResourceError,
        Option<argentic_harness::tools::ResourceEvent>,
    )> {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        if let Wire::Stdio {
            process: StdioProcess::Linux(process),
            ..
        } = &mut self.wire
        {
            return Some((process.resource_error()?, process.resource_limits()));
        }
        None
    }

    fn new(server: String, protocol: Protocol, secret_values: Vec<String>, wire: Wire) -> Self {
        Self {
            server,
            protocol,
            next_id: 1,
            tool_in_flight: false,
            tool_admission: None,
            tool_request_scope: None,
            secret_values,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            linux_read_scope: None,
            wire,
        }
    }

    pub(crate) fn local_recovery_identity(&self) -> Option<serde_json::Value> {
        match &self.wire {
            Wire::Stdio {
                process: StdioProcess::Native(process),
                ..
            } => Some(process.recovery_identity()),
            _ => None,
        }
    }

    pub(crate) fn is_linux_stdio(&self) -> bool {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        return matches!(
            self.wire,
            Wire::Stdio {
                process: StdioProcess::Linux(_),
                ..
            }
        );
        #[cfg(not(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        )))]
        false
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(crate) fn begin_linux_tool(
        &self,
        call: &argentic_harness::providers::ToolCall,
    ) -> Option<argentic_harness::tools::linux_mcp::ToolNetwork> {
        match &self.wire {
            Wire::Stdio {
                process: StdioProcess::Linux(process),
                ..
            } => process.begin_tool(call),
            _ => None,
        }
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(crate) fn linux_read_scope(&self) -> Option<&serde_json::Value> {
        self.linux_read_scope.as_ref()
    }

    async fn attest_stdio(&mut self) -> std::io::Result<()> {
        let Wire::Stdio {
            process, stdout, ..
        } = &mut self.wire
        else {
            return Ok(());
        };
        match process {
            StdioProcess::Native(_) => crate::agsdl_host_confinement::attest(stdout).await,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            StdioProcess::Linux(_) => {
                let mut marker = [0; b"Landlock: applied\n".len()];
                stdout.read_exact(&mut marker).await?;
                if marker != *b"Landlock: applied\n" {
                    return Err(std::io::Error::other(
                        "Linux Landlock startup attestation mismatch",
                    ));
                }
                Ok(())
            }
        }
    }

    pub(crate) async fn initialize(
        &mut self,
        host: std::sync::Arc<dyn HostPort>,
        identity: &CallIdentity,
        control: &Control,
    ) -> Result<()> {
        discovery(
            self.initialize_session(host, identity, control, false),
            INITIALIZATION_TIMEOUT_MESSAGE,
        )
        .await
    }

    // Agent questions belong exclusively to an in-flight tools/call. Never
    // attach a session-wide GET listener or accept questions during discovery.
    pub(crate) async fn initialize_agent(
        &mut self,
        questions: bool,
        identity: &CallIdentity,
        control: &Control,
    ) -> Result<()> {
        discovery(
            self.initialize_session(
                std::sync::Arc::new(crate::engine::calls::executor::NoHuman),
                identity,
                control,
                questions,
            ),
            INITIALIZATION_TIMEOUT_MESSAGE,
        )
        .await
    }

    async fn initialize_session(
        &mut self,
        host: std::sync::Arc<dyn HostPort>,
        identity: &CallIdentity,
        control: &Control,
        agent_questions: bool,
    ) -> Result<()> {
        tokio::select! {
            biased;
            error = control.cancelled() => return Err(error),
            result = self.attest_stdio() => result.map_err(|error| CallError::transport(format!("Sandbox startup not attested: {error}")))?,
        }
        let startup = match self.protocol {
            Protocol::Legacy => {
                let capabilities = if agent_questions || host.supports_human_requests() {
                    r#"{"elicitation":{"form":{}}}"#
                } else {
                    "{}"
                };
                let parameters = format!(
                    r#"{{"protocolVersion":"2025-11-25","capabilities":{capabilities},"clientInfo":{{"name":"Macro AgSDL","version":"0.3.0"}}}}"#
                );
                self.rpc("initialize", &parameters, host.as_ref(), identity, control)
                    .await?
            }
            Protocol::Modern => {
                self.rpc("server/discover", "{}", host.as_ref(), identity, control)
                    .await?
            }
        };
        let startup = object(&startup)?;
        let version = match self.protocol {
            Protocol::Legacy => startup
                .get("protocolVersion")
                .map(|v| string(v))
                .transpose()?
                .ok_or_else(|| CallError::transport("MCP handshake omitted protocolVersion"))?,
            Protocol::Modern => {
                let versions: Vec<String> = serde_json::from_str(
                    startup
                        .get("supportedVersions")
                        .ok_or_else(|| {
                            CallError::transport("MCP discovery omitted supportedVersions")
                        })?
                        .get(),
                )
                .map_err(|e| CallError::transport(e.to_string()))?;
                if !versions.iter().any(|v| v == "2026-07-28") {
                    return Err(CallError::transport(
                        "Captured server does not support modern MCP",
                    ));
                }
                "2026-07-28".into()
            }
        };
        match self.protocol {
            Protocol::Legacy
                if ![
                    "2024-10-07",
                    "2024-11-05",
                    "2025-03-26",
                    "2025-06-18",
                    "2025-11-25",
                ]
                .contains(&version.as_str()) =>
            {
                return Err(CallError::transport(
                    "Unsupported legacy MCP protocol version",
                ))
            }
            Protocol::Modern if version != "2026-07-28" => {
                return Err(CallError::transport(
                    "Captured modern MCP server negotiated another era",
                ))
            }
            _ => {}
        }
        if let Wire::Http(http) = &mut self.wire {
            http.version = Some(match version.as_str() {
                "2024-10-07" => "2024-10-07",
                "2024-11-05" => "2024-11-05",
                "2025-03-26" => "2025-03-26",
                "2025-06-18" => "2025-06-18",
                "2025-11-25" => "2025-11-25",
                _ => "2026-07-28",
            });
        }
        if matches!(self.protocol, Protocol::Legacy) {
            self.send(
                r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
                control,
            )
            .await?;
        }
        if matches!(self.protocol, Protocol::Legacy) && host.supports_human_requests() {
            if let Wire::Http(http) = &mut self.wire {
                http.start_listener(
                    host.clone(),
                    identity.clone(),
                    control.clone(),
                    self.server.clone(),
                    self.secret_values.clone(),
                    self.tool_admission.clone(),
                );
            }
        }
        Ok(())
    }

    pub(crate) fn guard_secrets(&self, raw: &str) -> Result<()> {
        if self.secret_values.is_empty() {
            return Ok(());
        }
        reject_secret_echo(raw, &self.secret_values)
    }

    pub(crate) fn is_remote(&self) -> bool {
        matches!(self.wire, Wire::Http(_))
    }

    pub(crate) async fn list_tools(
        &mut self,
        host: &dyn HostPort,
        identity: &CallIdentity,
        control: &Control,
    ) -> Result<Vec<serde_json::Value>> {
        discovery(
            self.list_tool_pages(host, identity, control),
            DISCOVERY_TIMEOUT_MESSAGE,
        )
        .await
    }

    async fn list_tool_pages(
        &mut self,
        host: &dyn HostPort,
        identity: &CallIdentity,
        control: &Control,
    ) -> Result<Vec<serde_json::Value>> {
        use serde_json::json;
        let mut tools = Vec::new();
        let mut params = "{}".to_owned();
        let mut bytes = 0;
        for _ in 0..64 {
            let raw = self
                .rpc("tools/list", &params, host, identity, control)
                .await?;
            self.guard_secrets(&raw)?;
            bytes += raw.len();
            let invalid = || {
                CallError::new(
                    "MCP_TOOL_LIST",
                    "MCP tool discovery returned an invalid or oversized list",
                )
            };
            if bytes > MAX_MCP_MESSAGE_BYTES {
                return Err(invalid());
            }
            let mut page = durable_json::value(&raw).map_err(|_| invalid())?;
            let batch = page["tools"].as_array_mut().ok_or_else(invalid)?;
            tools.append(batch);
            if tools.len() > 1024 {
                return Err(invalid());
            }
            if page["nextCursor"].is_null() {
                return Ok(tools);
            }
            let cursor = page["nextCursor"].as_str().ok_or_else(invalid)?;
            params = json!({"cursor":cursor}).to_string();
        }
        Err(CallError::new(
            "MCP_TOOL_LIST",
            "MCP tool discovery exceeded the page limit",
        ))
    }

    pub(crate) async fn call(
        &mut self,
        tool: &str,
        args: &str,
        host: std::sync::Arc<dyn HostPort>,
        identity: &CallIdentity,
        control: &Control,
    ) -> Result<McpReceipt> {
        object(args)?;
        self.initialize(host.clone(), identity, control).await?;
        let pending = self.dispatch_tool(tool, args, control, None, None).await?;
        self.finish_tool_call(pending, host.as_ref(), identity, control)
            .await
    }

    pub(crate) fn set_private_admission(&mut self, admission: ToolAdmission, call_id: &str) {
        let Wire::Http(http) = &mut self.wire else {
            unreachable!("private credential requires HTTP");
        };
        http.private = true;
        self.set_tool_admission(admission);
        self.set_tool_request_scope(call_id);
    }

    /// Keep only the terminal status of a private call. No server-controlled
    /// output, including an echo of the authorization header, leaves the session.
    pub(crate) async fn call_private(
        &mut self,
        tool: &str,
        args: &str,
        host: std::sync::Arc<dyn HostPort>,
        identity: &CallIdentity,
        control: &Control,
    ) -> Result<bool> {
        self.initialize(host.clone(), identity, control).await?;
        let pending = self.dispatch_tool(tool, args, control, None, None).await?;
        let raw = match self
            .receive_tool(
                pending.id,
                pending.response,
                host.as_ref(),
                identity,
                control,
            )
            .await
        {
            Err(error) if error.code == "MCP_RPC_ERROR" => return Ok(true),
            result => result?,
        };
        let ToolResult::Complete(result) = tool_result(&raw, false)? else {
            return Err(CallError::transport(
                "Private MCP call did not return a terminal result",
            ));
        };
        if result
            .structured_content_json
            .as_deref()
            .is_some_and(|json| !json.trim_start().starts_with('{'))
        {
            return Err(CallError::transport(
                "Private MCP structuredContent is not an object",
            ));
        }
        self.tool_in_flight = false;
        Ok(result.is_error)
    }

    pub(crate) fn set_sse_retry_cap_ms(&mut self, cap_ms: std::num::NonZeroU64) {
        if let Wire::Http(http) = &mut self.wire {
            http.sse_retry_cap_ms = cap_ms.get().min(MAX_SSE_RETRY_MS);
        }
    }

    pub(crate) fn set_tool_admission(&mut self, admission: ToolAdmission) {
        self.tool_admission = Some(admission);
    }
    pub(crate) fn set_tool_request_scope(&mut self, call_id: &str) {
        self.tool_request_scope = Some(call_id.to_owned());
    }

    /// Delivers the stdio frame or hands the HTTP body to the connection.
    /// The caller can release its admission guards before collecting the reply.
    pub(crate) async fn dispatch_tool(
        &mut self,
        tool: &str,
        args: &str,
        control: &Control,
        budget_deadline: Option<Instant>,
        before_send: Option<PrepareHttpHandoff<'_>>,
    ) -> Result<PendingToolCall> {
        object(args)?;
        if matches!(self.protocol, Protocol::Modern) {
            if let Wire::Http(http) = &mut self.wire {
                let (captured_tool, schema) = http.tool_schema.as_ref().ok_or_else(|| {
                    CallError::new(
                        "CORRELATION",
                        "Modern MCP HTTP requires the captured tool schema",
                    )
                })?;
                if captured_tool != tool {
                    return Err(CallError::new(
                        "CORRELATION",
                        "MCP schema belongs to a different tool",
                    ));
                }
                http.parameter_headers = parameter_headers(schema, args)?;
            }
        }
        let base = format!("\"name\":{},\"arguments\":{args}", encode(&tool)?);
        let (id, response) = self
            .handoff_tool(
                &format!("{{{base}}}"),
                control,
                budget_deadline,
                before_send,
            )
            .await?;
        Ok(PendingToolCall { base, id, response })
    }

    async fn handoff_tool(
        &mut self,
        params: &str,
        control: &Control,
        budget_deadline: Option<Instant>,
        before_send: Option<PrepareHttpHandoff<'_>>,
    ) -> Result<(String, Option<PostResponse>)> {
        let (id, message) = self.rpc_request("tools/call", params)?;
        let response = match &self.wire {
            Wire::Http(http) => {
                let delivery = HttpDelivery {
                    admission: self.tool_admission.as_ref(),
                    control,
                    listener_failure: http.listener_failure.as_ref(),
                    budget_deadline,
                };
                let identity = self.tool_admission.as_ref().map(|_| HttpToolIdentity {
                    server: self.server.clone(),
                    request_id: id.clone(),
                    session_id: (!http.private)
                        .then_some(http.session.as_ref())
                        .flatten()
                        .filter(|session| {
                            !self
                                .secret_values
                                .iter()
                                .any(|secret| session.contains(secret))
                        })
                        .cloned(),
                    protocol_version: http.version,
                });
                Some(
                    delivery
                        .handoff(
                            http.post(&message)?,
                            message,
                            Some(&mut self.tool_in_flight),
                            before_send,
                            identity,
                        )
                        .await?,
                )
            }
            Wire::Stdio { .. } => {
                self.send_stdio_handoff(&message, control, budget_deadline)
                    .await?;
                None
            }
        };
        Ok((id, response))
    }

    pub(crate) async fn finish_tool_call(
        &mut self,
        pending: PendingToolCall,
        host: &dyn HostPort,
        identity: &CallIdentity,
        control: &Control,
    ) -> Result<McpReceipt> {
        let mut delivery = self
            .receive_tool(pending.id, pending.response, host, identity, control)
            .await;
        let mut human = None;
        let mut continuations = 0;
        loop {
            // Acknowledge the previous answer only once the next result is a
            // valid MCP result that this call accepts.
            let secrets = &self.secret_values;
            let mut completed = false;
            let accepted = delivery.and_then(|raw| {
                let result = tool_result(
                    &raw,
                    matches!(self.protocol, Protocol::Modern) && continuations < 4,
                )?;
                completed = matches!(result, ToolResult::Complete(_));
                if !secrets.is_empty() {
                    match &result {
                        ToolResult::Continue {
                            requests: Some(_), ..
                        } => reject_secret_echo(&raw, secrets)?,
                        ToolResult::Continue { .. } => {}
                        ToolResult::Complete(result) => {
                            reject_secret_echo(&result.raw_result_json, secrets)?;
                            if secrets.iter().any(|secret| result.text.contains(secret)) {
                                return Err(secret_echo());
                            }
                        }
                    }
                }
                Ok((raw, result))
            });
            if completed {
                self.tool_in_flight = false;
            }
            let (raw, result) = complete_human(host, human.take(), accepted).await?;
            match result {
                ToolResult::Continue {
                    mut extra,
                    requests,
                } => {
                    continuations += 1;
                    if requests.is_some() {
                        human = Some(
                            wait_human(host, identity, &self.server, &raw, control, None).await?,
                        );
                    }
                    let base = &pending.base;
                    let params = (|| {
                        if let (Some((_, answer)), Some(requests)) = (&human, requests) {
                            let answers_map = object(&answer.body)?;
                            if answers_map.len() != requests.len()
                                || requests.iter().any(|id| !answers_map.contains_key(id))
                            {
                                return Err(CallError::new(
                                    "CORRELATION",
                                    "MCP form answers do not match requests",
                                ));
                            }
                            extra.push_str(&format!(",\"inputResponses\":{}", answer.body));
                        }
                        Ok(format!("{{{base}{extra}}}"))
                    })();
                    delivery = async {
                        let (id, response) =
                            self.handoff_tool(&params?, control, None, None).await?;
                        self.receive_tool(id, response, host, identity, control)
                            .await
                    }
                    .await;
                }
                ToolResult::Complete(result) => return Ok(result),
            }
        }
    }

    async fn receive_tool(
        &mut self,
        id: String,
        response: Option<PostResponse>,
        host: &dyn HostPort,
        identity: &CallIdentity,
        control: &Control,
    ) -> Result<String> {
        if let Some(response) = response {
            let Wire::Http(http) = &mut self.wire else {
                unreachable!("HTTP response requires an HTTP session");
            };
            http.receive_post(response, control).await?;
        }
        self.receive_rpc(&id, "tools/call", host, identity, control)
            .await
    }

    async fn send_human_reply(
        &mut self,
        message: String,
        control: &Control,
        agent: Option<&ToolAdmission>,
    ) -> Result<()> {
        let Wire::Http(http) = &mut self.wire else {
            let _guard = match agent {
                Some(admit) => Some(admit(None).await?),
                None => None,
            };
            return self.send_stdio_handoff(&message, control, None).await;
        };
        let delivery = HttpDelivery {
            admission: agent.or(self.tool_admission.as_ref()),
            control,
            listener_failure: http.listener_failure.as_ref(),
            budget_deadline: None,
        };
        let response = delivery
            .handoff(
                http.post(&message)?,
                message,
                Some(&mut self.tool_in_flight),
                None,
                None,
            )
            .await?;
        http.receive_post(response, control).await
    }

    async fn send_stdio_handoff(
        &mut self,
        message: &str,
        control: &Control,
        budget_deadline: Option<Instant>,
    ) -> Result<()> {
        control.check()?;
        let deadline = handoff_deadline(budget_deadline)?;
        // A partial stdio write may already have reached the process.
        self.tool_in_flight = true;
        tokio::select! {
            biased;
            error = control.cancelled() => Err(error),
            _ = tokio::time::sleep_until(deadline) => Err(handoff_timeout(budget_deadline)),
            sent = self.wire.send(message) => sent,
        }
    }

    async fn send(&mut self, message: &str, control: &Control) -> Result<()> {
        control.check()?;
        if let Wire::Http(http) = &mut self.wire {
            if http.private {
                let delivery = HttpDelivery {
                    admission: self.tool_admission.as_ref(),
                    control,
                    listener_failure: None,
                    budget_deadline: None,
                };
                let response = delivery
                    .handoff(http.post(message)?, message.to_owned(), None, None, None)
                    .await?;
                return http.receive_post(response, control).await;
            }
        }
        let listener = self.wire.listener_failure();
        tokio::select! {
            biased;
            error = control.cancelled() => Err(error),
            error = listener_error(listener.as_ref()) => Err(error),
            sent = self.wire.send(message) => sent,
        }
    }
    async fn rpc(
        &mut self,
        method: &str,
        params: &str,
        host: &dyn HostPort,
        identity: &CallIdentity,
        control: &Control,
    ) -> Result<String> {
        let (id, message) = self.rpc_request(method, params)?;
        let result = async {
            self.send(&message, control).await?;
            self.receive_rpc(&id, method, host, identity, control).await
        }
        .await;
        if let Some((error, _)) = self.resource_error() {
            return Err(CallError::new(error.code(), error.to_string()));
        }
        result
    }

    fn rpc_request(&mut self, method: &str, params: &str) -> Result<(String, String)> {
        let id = match (&self.tool_request_scope, method) {
            (Some(call_id), "tools/call") => format!("{call_id}:{}", self.next_id),
            _ => self.next_id.to_string(),
        };
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| CallError::transport("MCP request identity overflow"))?;
        let params = if matches!(self.protocol, Protocol::Modern) {
            use std::fmt::Write as _;
            const META: &str = r#"{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{"elicitation":{"form":{}}},"io.modelcontextprotocol/clientInfo":{"name":"Macro AgSDL","version":"0.3.0"}}"#;
            let mut fields = object(params)?;
            let meta = durable_json::at_path(META, &[])
                .expect("static JSON")
                .expect("the empty path selects the root");
            fields.insert("_meta".into(), meta);
            let mut encoded = String::from("{");
            for (name, value) in fields {
                write!(encoded, "{}:{},", encode(&name)?, value.get())
                    .expect("writing to a String");
            }
            encoded.pop(); // The metadata guarantees at least one member.
            encoded.push('}');
            encoded
        } else {
            params.to_owned()
        };
        let message = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":{},\"method\":{},\"params\":{params}}}",
            encode(&id)?,
            encode(&method)?
        );
        Ok((id, message))
    }

    async fn receive_rpc(
        &mut self,
        id: &str,
        method: &str,
        host: &dyn HostPort,
        identity: &CallIdentity,
        control: &Control,
    ) -> Result<String> {
        let listener = self.wire.listener_failure();
        let mut queued = std::collections::VecDeque::new();
        let mut questioned = false;
        let mut allow_resume = true;
        loop {
            let raw = tokio::select! {
                biased;
                error = control.cancelled() => return Err(error),
                error = listener_error(listener.as_ref()) => return Err(error),
                raw = async {
                    match queued.pop_front() {
                        Some(frame) => Ok(frame),
                        None => self.wire.receive_frame(allow_resume).await,
                    }
                } => raw?,
            };
            let fields = object(&raw)?;
            if fields
                .get("jsonrpc")
                .map(|v| string(v))
                .transpose()?
                .as_deref()
                != Some("2.0")
            {
                return Err(CallError::transport("Invalid MCP JSON-RPC version"));
            }
            if let Some(method) = fields.get("method") {
                let method = string(method)?;
                if let Some(request_id) = fields.get("id") {
                    if matches!(self.protocol, Protocol::Modern)
                        || matches!(&self.wire, Wire::Http(http) if http.private)
                    {
                        return Err(CallError::transport(
                            "Modern MCP forbids server-initiated requests",
                        ));
                    }
                    let human = if method == "elicitation/create"
                        && host.supports_human_requests()
                        && !questioned
                    {
                        if !self.secret_values.is_empty() {
                            reject_secret_echo(&raw, &self.secret_values)?;
                        }
                        let monitor = if host.agent_reply_admission().is_some() {
                            questioned = true;
                            Some((&mut self.wire, &mut queued, request_id.get()))
                        } else {
                            None
                        };
                        match wait_human(host, identity, &self.server, &raw, control, monitor).await
                        {
                            Err(error) if questioned && error.code == "HOST_CAPABILITY" => None,
                            Err(error) if questioned && error.code == "MCP_QUESTION_WITHDRAWN" => {
                                allow_resume = false;
                                continue;
                            }
                            result => {
                                if questioned {
                                    allow_resume = false;
                                }
                                Some(result?)
                            }
                        }
                    } else {
                        None
                    };
                    let delivery = match legacy_reply(
                        &method,
                        &human,
                        "Method not supported by this captured call",
                    ) {
                        Ok(response) => {
                            let message = format!(
                                "{{\"jsonrpc\":\"2.0\",\"id\":{},{response}}}",
                                request_id.get()
                            );
                            if human.is_some() {
                                self.send_human_reply(
                                    message,
                                    control,
                                    host.agent_reply_admission(),
                                )
                                .await
                            } else if matches!(self.wire, Wire::Stdio { .. }) {
                                // An automatic reply is not a tool dispatch. Keep
                                // the dispatch state unless the write failed and
                                // may have reached the process only in part.
                                let in_flight = self.tool_in_flight;
                                let sent = self.send_stdio_handoff(&message, control, None).await;
                                if sent.is_ok() {
                                    self.tool_in_flight = in_flight;
                                }
                                sent
                            } else {
                                self.send(&message, control).await
                            }
                        }
                        Err(error) => Err(error),
                    };
                    complete_human(host, human, delivery).await?;
                }
                continue;
            }
            if fields.get("id").map(|v| string(v)).transpose()?.as_deref() != Some(id) {
                return Err(CallError::new(
                    "CORRELATION",
                    "MCP response belongs to another request",
                ));
            }
            if let Wire::Http(http) = &mut self.wire {
                // Each request owns its POST response. A server may leave the
                // SSE connection open after delivering the matching result.
                http.responses.pop_front();
            }
            if let Some(error) = fields.get("error") {
                let error = object(error.get())?;
                if fields.contains_key("result")
                    || error
                        .get("code")
                        .is_none_or(|v| serde_json::from_str::<i64>(v.get()).is_err())
                    || error.get("message").is_none_or(|v| string(v).is_err())
                {
                    return Err(CallError::transport("Malformed MCP JSON-RPC error"));
                }
                if method == "tools/call" {
                    self.tool_in_flight = false;
                    if matches!(&self.wire, Wire::Http(http) if http.private) {
                        return Err(CallError::new(
                            "MCP_RPC_ERROR",
                            "Private MCP tool returned an error",
                        ));
                    }
                }
                return Err(CallError::transport("MCP returned a JSON-RPC error"));
            }
            return fields
                .get("result")
                .map(|v| v.get().to_owned())
                .ok_or_else(|| CallError::transport("MCP response has no result"));
        }
    }

    pub(crate) fn tool_in_flight(&self) -> bool {
        self.tool_in_flight
    }

    pub(crate) async fn close_private(&mut self, control: &Control) {
        let Wire::Http(http) = &mut self.wire else {
            unreachable!()
        };
        http.responses.clear();
        if http.session.is_some() {
            let close = async {
                let admission = self.tool_admission.as_ref().expect("private admission");
                let _lease = admission(None).await?;
                control.check()?;
                http.request(reqwest::Method::DELETE)
                    .send()
                    .await
                    .map_err(|_| CallError::transport("Private MCP session close failed"))
            };
            tokio::select! {
                biased;
                _ = control.cancelled() => (),
                _ = tokio::time::timeout(HTTP_SESSION_CLOSE_TIMEOUT, close) => (),
            }
        }
    }

    pub(crate) async fn shutdown(self, received: bool) -> (PhysicalEvidence, Option<CallError>) {
        match self.wire {
            Wire::Http(mut http) => {
                if let Some(stop) = &http.listener_stop {
                    stop.cancel();
                }
                let mut failure = None;
                if let Some(listener) = http.listener.take() {
                    if let Err(reason) = join_session_task(listener).await {
                        failure = Some(CallError::new(
                            "UNCERTAIN",
                            format!("MCP listener {reason}"),
                        ));
                    }
                }
                // Session cleanup is independent of whether a tool stopped.
                http.responses.clear();
                if http.session.is_some() && !http.private {
                    let _ = tokio::time::timeout(
                        HTTP_SESSION_CLOSE_TIMEOUT,
                        http.request(reqwest::Method::DELETE).send(),
                    )
                    .await;
                }
                (
                    PhysicalEvidence::Remote {
                        response_received: received,
                        termination_proven: false,
                    },
                    failure,
                )
            }
            Wire::Stdio {
                process,
                stdin,
                stdout,
                stderr,
                policy_digest,
                profile_digest,
                ..
            } => {
                drop(stdin);
                drop(stdout);
                let ended = match process {
                    StdioProcess::Native(mut process) => {
                        process.terminate_bounded().await.map(|_| ())
                    }
                    #[cfg(all(
                        target_os = "linux",
                        any(target_arch = "aarch64", target_arch = "x86_64")
                    ))]
                    StdioProcess::Linux(process) => process.close().await,
                };
                let drained = join_session_task(stderr)
                    .await
                    .and_then(|result| result.map_err(|_| "read failed"));
                let evidence = PhysicalEvidence::Local {
                    policy_digest,
                    profile_digest,
                    leader_reaped: ended.is_ok(),
                    tree_termination_succeeded: ended.is_ok(),
                    streams_joined: drained.is_ok(),
                };
                let failure = if let Err(error) = ended {
                    Some(CallError::new(
                        "UNCERTAIN",
                        format!(
                            "MCP local process cleanup was not attested ({})",
                            crate::process::process_error_diagnostic(&error)
                        ),
                    ))
                } else {
                    drained
                        .err()
                        .map(|reason| CallError::new("UNCERTAIN", format!("MCP stderr {reason}")))
                };
                (evidence, failure)
            }
        }
    }
}

// A completed join consumes its result even on cancellation or failure.
// Only a timed-out join still owns a task to abort and await.
async fn join_session_task<T>(
    mut task: tokio::task::JoinHandle<T>,
) -> std::result::Result<T, &'static str> {
    match tokio::time::timeout(Duration::from_secs(5), &mut task).await {
        Ok(done) => done.map_err(|_| "task failed"),
        Err(_) => {
            task.abort();
            let _ = task.await;
            Err("task timed out")
        }
    }
}

fn reject_secret_echo(raw: &str, secrets: &[String]) -> Result<()> {
    use serde_json::Value;
    fn contains(value: &Value, secrets: &[String]) -> bool {
        let matches = |value: &str| secrets.iter().any(|secret| value.contains(secret));
        match value {
            Value::String(value) => matches(value),
            Value::Array(items) => items.iter().any(|value| contains(value, secrets)),
            Value::Object(fields) => fields
                .iter()
                .any(|(key, value)| matches(key) || contains(value, secrets)),
            _ => false,
        }
    }
    // Inspect both raw and decoded text (e.g. an escaped Unicode string).
    // Fail before processing server requests or building a durable receipt.
    let value = durable_json::value(raw)
        .map_err(|_| CallError::transport("Invalid secret-bearing MCP message"))?;
    if secrets.iter().any(|secret| raw.contains(secret)) || contains(&value, secrets) {
        return Err(secret_echo());
    }
    Ok(())
}

fn secret_echo() -> CallError {
    CallError::transport("MCP message echoed a server secret")
}

type PendingHuman = (HumanTicket, HumanReply);

fn legacy_reply(method: &str, human: &Option<PendingHuman>, unsupported: &str) -> Result<String> {
    if let Some((_, reply)) = human {
        object(&reply.body)?;
        Ok(format!("\"result\":{}", reply.body))
    } else if method == "ping" {
        Ok("\"result\":{}".into())
    } else {
        Ok(format!(
            "\"error\":{{\"code\":-32601,\"message\":{}}}",
            encode(&unsupported)?
        ))
    }
}

async fn wait_human(
    host: &dyn HostPort,
    identity: &CallIdentity,
    server: &str,
    raw: &str,
    control: &Control,
    monitor: Option<(&mut Wire, &mut std::collections::VecDeque<String>, &str)>,
) -> Result<PendingHuman> {
    control.check()?;
    let ticket = host.human_open(identity, server, raw).await?;
    let answer = tokio::select! {
        biased;
        error = control.cancelled() => Err(error),
        error = async {
            if let Some((wire, queued, request_id)) = monitor {
                let withdrawn = || CallError::new("MCP_QUESTION_WITHDRAWN", "Server ended the question");
                // Notifications are ignored by receive_rpc too. Preserve requests
                // for normal rejection and stop reading at the final response.
                let mut remaining = MAX_MCP_MESSAGE_BYTES;
                loop {
                    let frame = match wire.receive_frame(false).await {
                        Ok(frame) => frame,
                        Err(error) => return error,
                    };
                    let fields = match object(&frame) {
                        Ok(fields) => fields,
                        Err(error) => return error,
                    };
                    let terminal = !fields.contains_key("method");
                    if !terminal && !fields.contains_key("id") &&
                        fields.get("method").and_then(|v| string(v).ok()).as_deref()==Some("notifications/cancelled") {
                        if let (Ok(message),Ok(id)) = (durable_json::value(&frame),durable_json::value(request_id)) {
                            if message["jsonrpc"]=="2.0" && message["params"]["requestId"]==id {
                                return withdrawn();
                            }
                        }
                    }
                    if terminal || fields.contains_key("id") {
                        if queued.len() >= 32 || frame.len() > remaining {
                            return CallError::transport("Too many pending MCP frames");
                        }
                        remaining -= frame.len();
                        queued.push_back(frame);
                        if terminal { return withdrawn(); }
                    }
                    tokio::task::yield_now().await;
                }
            }
            std::future::pending().await
        } => Err(error),
        answer = host.human_answer(&ticket.id) => answer,
    };
    match answer {
        Ok(reply) => Ok((ticket, reply)),
        Err(error) => {
            host.human_close(&ticket.id, &Err(error.clone())).await?;
            Err(error)
        }
    }
}

async fn complete_human<T>(
    host: &dyn HostPort,
    human: Option<PendingHuman>,
    delivery: Result<T>,
) -> Result<T> {
    if let Some((ticket, reply)) = human {
        let outcome = match &delivery {
            Ok(_) => {
                reply.acknowledge.await?;
                Ok(reply.body)
            }
            Err(error) => Err(error.clone()),
        };
        host.human_close(&ticket.id, &outcome).await?;
    }
    delivery
}

impl Drop for HttpWire {
    fn drop(&mut self) {
        if let Some(listener) = self.listener.take() {
            listener.abort();
        }
    }
}
impl HttpWire {
    fn request(&self, method: reqwest::Method) -> reqwest::RequestBuilder {
        let mut request = self
            .client
            .request(method, self.url.clone())
            .headers(self.headers.clone());
        if let Some(version) = self.version {
            request = request.header("mcp-protocol-version", version);
        }
        if let Some(session) = &self.session {
            let mut value =
                reqwest::header::HeaderValue::from_str(session).expect("validated response header");
            value.set_sensitive(self.private);
            request = request.header("mcp-session-id", value);
        }
        request
    }

    fn post(&self, message: &str) -> Result<reqwest::RequestBuilder> {
        let mut request = self
            .request(reqwest::Method::POST)
            .header("accept", "application/json, text/event-stream")
            .header("content-type", "application/json");
        if self.version == Some("2026-07-28") {
            let message_fields = object(message)?;
            if let Some(method) = message_fields.get("method") {
                let method = string(method)?;
                request = request.header("mcp-method", &method);
                if method == "tools/call" {
                    request = request.headers(self.parameter_headers.clone());
                    let params = object(
                        message_fields
                            .get("params")
                            .ok_or_else(|| CallError::transport("MCP call has no params"))?
                            .get(),
                    )?;
                    let name = string(
                        params
                            .get("name")
                            .ok_or_else(|| CallError::transport("MCP call has no name"))?,
                    )?;
                    let bytes = name.as_bytes();
                    let wrap = bytes.first().is_some_and(|b| matches!(b, b' ' | b'\t'))
                        || bytes.last().is_some_and(|b| matches!(b, b' ' | b'\t'))
                        || bytes.iter().any(|b| *b < 0x20 || *b > 0x7e)
                        || (name.starts_with("=?base64?") && name.ends_with("?="));
                    let name = if wrap {
                        use base64::Engine;
                        format!(
                            "=?base64?{}?=",
                            base64::engine::general_purpose::STANDARD.encode(name)
                        )
                    } else {
                        name
                    };
                    request = request.header("mcp-name", name);
                }
            }
        }
        Ok(request)
    }

    async fn receive_post(&mut self, response: PostResponse, control: &Control) -> Result<()> {
        let response = tokio::select! {
            biased;
            error = control.cancelled() => return Err(error),
            error = listener_error(self.listener_failure.as_ref()) => return Err(error),
            response = response => response.map_err(|e| CallError::transport(e.to_string()))?,
        };
        self.accept_response(response)
    }

    fn accept_response(&mut self, response: reqwest::Response) -> Result<()> {
        if !response.status().is_success() {
            return Err(CallError::transport(format!(
                "Captured MCP HTTP returned {} without replay",
                response.status()
            )));
        }
        if let Some(session) = response
            .headers()
            .get("mcp-session-id")
            .filter(|_| self.version != Some("2026-07-28"))
        {
            let session = session
                .to_str()
                .map_err(|_| CallError::transport("Invalid MCP session header"))?;
            if self.private
                && self
                    .headers
                    .get(reqwest::header::AUTHORIZATION)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.strip_prefix("Bearer "))
                    .is_some_and(|token| session.contains(token))
            {
                return Err(CallError::transport(
                    "MCP session echoed its private credential",
                ));
            }
            if self
                .session
                .as_deref()
                .is_some_and(|previous| previous != session)
            {
                return Err(CallError::new(
                    "CORRELATION",
                    "MCP server changed its captured session",
                ));
            }
            self.session = Some(session.into());
        }
        if response.status() == reqwest::StatusCode::ACCEPTED
            || response.status() == reqwest::StatusCode::NO_CONTENT
        {
            return Ok(());
        }
        let kind = response
            .headers()
            .get("content-type")
            .and_then(|h| h.to_str().ok())
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let sse = match kind {
            "application/json" => false,
            "text/event-stream" => true,
            _ => return Err(CallError::transport("Unsupported MCP HTTP content type")),
        };
        self.responses.push_back(Body {
            response,
            buffer: Vec::new(),
            sse,
            framing: SseFraming::default(),
            eof: false,
            last_event_id: None,
            retry_ms: 1000,
            resume_attempts: 0,
        });
        Ok(())
    }

    fn start_listener(
        &mut self,
        host: std::sync::Arc<dyn HostPort>,
        identity: CallIdentity,
        control: Control,
        server: String,
        secret_values: Vec<String>,
        admission: Option<ToolAdmission>,
    ) {
        if self.listener.is_some() {
            return;
        }
        let client = self.client.clone();
        let url = self.url.clone();
        let headers = self.headers.clone();
        let session = self.session.clone();
        let retry_cap_ms = self.sse_retry_cap_ms;
        let version = self
            .version
            .expect("initialized legacy session negotiated a version");
        let stop = control.stop.child_token();
        self.listener_stop = Some(stop.clone());
        let control = Control {
            stop,
            machine_timeout: control.machine_timeout,
        };
        let (tx, rx) = watch::channel(None);
        self.listener_failure = Some(rx);
        self.listener = Some(tokio::spawn(async move {
            let mut cursor: Option<String> = None;
            let mut delay = 1000u64;
            let mut resume_attempts = 0;
            let delivery = HttpDelivery {
                admission: admission.as_ref(),
                control: &control,
                listener_failure: None,
                budget_deadline: None,
            };
            loop {
                let mut request = client
                    .get(url.clone())
                    .headers(headers.clone())
                    .header("accept", "text/event-stream")
                    .header("mcp-protocol-version", version);
                if let Some(session) = &session {
                    request = request.header("mcp-session-id", session);
                }
                if let Some(id) = &cursor {
                    request = request.header("last-event-id", id);
                }
                let response = tokio::select! {
                    biased;
                    _ = control.cancelled() => break,
                    response = request.send() => match response { Ok(response) => response, Err(_) => break },
                };
                if response.status() == reqwest::StatusCode::METHOD_NOT_ALLOWED {
                    break;
                }
                let content_type = response
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim();
                if !response.status().is_success() || content_type != "text/event-stream" {
                    break;
                }
                let mut body = Body {
                    response,
                    buffer: Vec::new(),
                    sse: true,
                    framing: SseFraming::default(),
                    eof: false,
                    last_event_id: cursor.clone(),
                    retry_ms: delay,
                    resume_attempts,
                };
                loop {
                    let message = tokio::select! {
                        biased;
                        _ = control.cancelled() => return,
                        message = body.next(true) => message,
                    };
                    match message {
                        Ok(Some(message)) => {
                            let result = process_listener_message(
                                &client,
                                &url,
                                &headers,
                                session.as_deref(),
                                version,
                                host.as_ref(),
                                &identity,
                                &server,
                                &message,
                                &secret_values,
                                &delivery,
                            )
                            .await;
                            if let Err(error) = result {
                                tx.send_replace(Some(error));
                                return;
                            }
                        }
                        Ok(None) => break,
                        Err(error) => {
                            tx.send_replace(Some(error));
                            return;
                        }
                    }
                }
                cursor = match body.next_resume() {
                    Ok(Some(id)) => Some(id),
                    // The independent GET only delivers notifications. A
                    // live POST retains its own resumption limit and result.
                    Ok(None) | Err(_) => break,
                };
                delay = body.retry_ms.min(retry_cap_ms);
                resume_attempts = body.resume_attempts;
                tokio::select! {
                    biased;
                    _ = control.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_millis(delay)) => {},
                }
            }
        }));
    }
}

#[allow(clippy::too_many_arguments)]
async fn process_listener_message(
    client: &reqwest::Client,
    url: &url::Url,
    headers: &reqwest::header::HeaderMap,
    session: Option<&str>,
    version: &str,
    host: &dyn HostPort,
    identity: &CallIdentity,
    server: &str,
    raw: &str,
    secret_values: &[String],
    delivery: &HttpDelivery<'_>,
) -> Result<()> {
    let control = delivery.control;
    if !secret_values.is_empty() {
        reject_secret_echo(raw, secret_values)?;
    }
    let fields = object(raw)?;
    if fields
        .get("jsonrpc")
        .map(|v| string(v))
        .transpose()?
        .as_deref()
        != Some("2.0")
    {
        return Err(CallError::transport(
            "Invalid unsolicited MCP JSON-RPC version",
        ));
    }
    let method = fields
        .get("method")
        .map(|v| string(v))
        .transpose()?
        .ok_or_else(|| CallError::new("CORRELATION", "Unsolicited GET carried a response"))?;
    let Some(id) = fields.get("id") else {
        return Ok(());
    };
    let human = if method == "elicitation/create" {
        Some(wait_human(host, identity, server, raw, control, None).await?)
    } else {
        None
    };
    let response = legacy_reply(&method, &human, "Method not supported");
    let has_human_answer = human.is_some();
    let result = async {
        let response = response?;
        let body = format!("{{\"jsonrpc\":\"2.0\",\"id\":{},{response}}}", id.get());
        let mut request = client
            .post(url.clone())
            .headers(headers.clone())
            .header("accept", "application/json, text/event-stream")
            .header("content-type", "application/json")
            .header("mcp-protocol-version", version);
        if let Some(session) = session {
            request = request.header("mcp-session-id", session);
        }
        let response = if has_human_answer {
            delivery.handoff(request, body, None, None, None).await?
        } else {
            Box::pin(request.body(body).send())
        };
        let response = tokio::select! {
            biased;
            error = control.cancelled() => return Err(error),
            response = response => response.map_err(|e| CallError::transport(e.to_string()))?,
        };
        if response.status() != reqwest::StatusCode::ACCEPTED {
            return Err(CallError::transport(
                "MCP GET request response was not accepted",
            ));
        }
        Ok(())
    }
    .await;
    complete_human(host, human, result).await
}

fn tool_budget_expired() -> CallError {
    CallError::new(TOOL_BUDGET_EXPIRED, "Remote MCP tool budget expired")
}

fn handoff_timeout(budget_deadline: Option<Instant>) -> CallError {
    if budget_deadline.is_some_and(|deadline| deadline <= Instant::now()) {
        tool_budget_expired()
    } else {
        CallError::new("TIMEOUT", DELIVERY_TIMEOUT_MESSAGE)
    }
}

fn handoff_deadline(budget_deadline: Option<Instant>) -> Result<Instant> {
    let now = Instant::now();
    if budget_deadline.is_some_and(|deadline| deadline <= now) {
        return Err(tool_budget_expired());
    }
    let limit = now + TOOL_HANDOFF_TIMEOUT;
    Ok(budget_deadline.map_or(limit, |budget| budget.min(limit)))
}

async fn listener_error(listener: Option<&ListenerFailure>) -> CallError {
    if let Some(mut listener) = listener.cloned() {
        if let Ok(error) = listener.wait_for(Option::is_some).await {
            return error.clone().expect("listener reported an error");
        }
    }
    std::future::pending().await
}

struct HttpDelivery<'a> {
    admission: Option<&'a ToolAdmission>,
    control: &'a Control,
    listener_failure: Option<&'a ListenerFailure>,
    budget_deadline: Option<Instant>,
}

pub(crate) struct PrepareHttpHandoff<'a> {
    pub(crate) deadline: Instant,
    pub(crate) record: futures::future::BoxFuture<'a, Result<()>>,
}

impl HttpDelivery<'_> {
    async fn handoff(
        &self,
        request: reqwest::RequestBuilder,
        message: String,
        in_flight: Option<&mut bool>,
        before_send: Option<PrepareHttpHandoff<'_>>,
        identity: Option<HttpToolIdentity>,
    ) -> Result<PostResponse> {
        let _lease = tokio::select! {
            biased;
            error = self.control.cancelled() => return Err(error),
            error = listener_error(self.listener_failure) => return Err(error),
            _ = async {
                match self.budget_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => return Err(tool_budget_expired()),
            lease = async {
                match self.admission {
                    Some(admit) => admit(identity).await.map(Some),
                    None => Ok(None),
                }
            } => lease?,
        };
        self.control.check()?;
        if let Some(preparation) = before_send {
            let deadline = self.budget_deadline.map_or(preparation.deadline, |budget| {
                budget.min(preparation.deadline)
            });
            tokio::select! {
                biased;
                error = self.control.cancelled() => return Err(error),
                error = listener_error(self.listener_failure) => return Err(error),
                _ = tokio::time::sleep_until(deadline) => {
                    if self.budget_deadline.is_some_and(|budget| budget <= Instant::now()) {
                        return Err(tool_budget_expired());
                    }
                    return Err(CallError::new("MCP_INTENT_UNAVAILABLE", "Timed out recording the MCP HTTP tool dispatch"));
                }
                recorded = preparation.record => recorded?,
            }
        }
        let deadline = handoff_deadline(self.budget_deadline)?;
        let (handoff, mut accepted) = oneshot::channel();
        let control = self.control.clone();
        let length = message.len();
        let body = futures::stream::once(async move {
            // The connection can poll the body before the caller observes Stop
            // or its timer. Check both at the handoff.
            if Instant::now() < deadline && control.check().is_ok() && handoff.send(()).is_ok() {
                return Ok(message);
            }
            Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "MCP request delivery cancelled",
            ))
        });
        let mut response: PostResponse = Box::pin(
            request
                .header(reqwest::header::CONTENT_LENGTH, length)
                .body(reqwest::Body::wrap_stream(body))
                .send(),
        );
        let sent = tokio::select! {
            biased;
            error = self.control.cancelled() => Err(error),
            error = listener_error(self.listener_failure) => Err(error),
            _ = tokio::time::sleep_until(deadline) => Err(handoff_timeout(self.budget_deadline)),
            handed_off = &mut accepted => {
                handed_off.map(|_| response).map_err(|_| CallError::transport("MCP request body was discarded"))
            }
            reply = &mut response => {
                if accepted.try_recv().is_ok() {
                    Ok(Box::pin(std::future::ready(reply)) as PostResponse)
                } else {
                    Err(match reply {
                        Ok(reply) => CallError::transport(format!("MCP HTTP returned {} before request delivery", reply.status())),
                        Err(error) => CallError::transport(error.to_string()),
                    })
                }
            }
        };
        // Close before checking so a concurrent body poll either handed off the
        // payload already or can no longer do so. Release the lease on return.
        accepted.close();
        if let Some(in_flight) = in_flight {
            *in_flight |= sent.is_ok() || accepted.try_recv().is_ok();
        }
        if sent.is_err() {
            self.control.check()?;
            if self
                .budget_deadline
                .is_some_and(|budget| budget <= Instant::now())
            {
                return Err(tool_budget_expired());
            }
        }
        sent
    }
}

impl Wire {
    fn listener_failure(&self) -> Option<ListenerFailure> {
        match self {
            Wire::Http(http) => http.listener_failure.clone(),
            Wire::Stdio { .. } => None,
        }
    }

    async fn send(&mut self, message: &str) -> Result<()> {
        match self {
            Wire::Stdio { stdin, .. } => {
                if message.len() >= MAX_MCP_MESSAGE_BYTES {
                    return Err(CallError::transport("MCP outbound frame exceeds 16 MiB"));
                }
                stdin
                    .write_all(message.as_bytes())
                    .await
                    .map_err(|e| CallError::transport(e.to_string()))?;
                stdin
                    .write_all(b"\n")
                    .await
                    .map_err(|e| CallError::transport(e.to_string()))?;
                stdin
                    .flush()
                    .await
                    .map_err(|e| CallError::transport(e.to_string()))
            }
            Wire::Http(http) => {
                let response = http
                    .post(message)?
                    .body(message.to_owned())
                    .send()
                    .await
                    .map_err(|e| CallError::transport(e.to_string()))?;
                http.accept_response(response)
            }
        }
    }

    #[cfg(test)]
    async fn receive(&mut self) -> Result<String> {
        self.receive_frame(true).await
    }

    async fn receive_frame(&mut self, resume: bool) -> Result<String> {
        match self {
            Wire::Stdio {
                stdout, partial, ..
            } => {
                // read_until may be interrupted by a human answer. Keep the
                // prefix on the wire so the next receive sees the entire frame.
                let count = stdout
                    .take((MAX_MCP_MESSAGE_BYTES + 1 - partial.len()) as u64)
                    .read_until(b'\n', partial)
                    .await
                    .map_err(|e| CallError::transport(e.to_string()))?;
                let bytes = std::mem::take(partial);
                if bytes.len() > MAX_MCP_MESSAGE_BYTES {
                    return Err(CallError::new(
                        "OUTPUT_INVALID",
                        "MCP stdio frame exceeds 16 MiB",
                    ));
                }
                if count == 0 || bytes.last() != Some(&b'\n') {
                    return Err(CallError::transport(
                        "MCP stdio ended without a complete frame",
                    ));
                }
                String::from_utf8(bytes)
                    .map_err(|_| CallError::transport("MCP stdio frame is not UTF-8"))
            }
            Wire::Http(http) => loop {
                let body = http.responses.front_mut().ok_or_else(|| {
                    CallError::transport(
                        "MCP HTTP has no response stream; effect will not be retried",
                    )
                })?;
                let can_resume = resume && !http.private && http.version != Some("2026-07-28");
                if let Some(value) = body.next(can_resume).await? {
                    return Ok(value);
                }
                let mut body = http.responses.pop_front().expect("response exists");
                if body.sse && can_resume {
                    if let Some(id) = body.next_resume()? {
                        // Resume only the response stream. The original POST is never replayed.
                        tokio::time::sleep(Duration::from_millis(
                            body.retry_ms.min(http.sse_retry_cap_ms),
                        ))
                        .await;
                        let response = http
                            .request(reqwest::Method::GET)
                            .header("accept", "text/event-stream")
                            .header("last-event-id", id.clone())
                            .send()
                            .await
                            .map_err(|e| CallError::transport(e.to_string()))?;
                        let kind = response
                            .headers()
                            .get("content-type")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .split(';')
                            .next()
                            .unwrap_or("")
                            .trim();
                        if !response.status().is_success() || kind != "text/event-stream" {
                            return Err(CallError::new(
                                "UNCERTAIN",
                                "MCP SSE resumption failed; effect was not replayed",
                            ));
                        }
                        http.responses.push_front(Body {
                            response,
                            buffer: Vec::new(),
                            sse: true,
                            framing: SseFraming::default(),
                            eof: false,
                            last_event_id: Some(id),
                            retry_ms: body.retry_ms,
                            resume_attempts: body.resume_attempts,
                        });
                    }
                }
            },
        }
    }
}
#[derive(Default)]
struct SseFraming {
    scanned: usize,
    line_start: usize,
    skip_lf: bool,
}

impl SseFraming {
    fn take_event(&mut self, buffer: &mut Vec<u8>) -> Option<Vec<u8>> {
        // A CR ends a line immediately. Its optional LF may arrive in a later chunk,
        // including after an event has already been returned to the caller.
        if self.scanned == 0 && self.skip_lf && !buffer.is_empty() {
            self.skip_lf = false;
            if buffer[0] == b'\n' {
                buffer.remove(0);
            }
        }
        while let Some(&byte) = buffer.get(self.scanned) {
            let position = self.scanned;
            self.scanned += 1;
            if std::mem::take(&mut self.skip_lf) && byte == b'\n' {
                self.line_start = self.scanned;
                continue;
            }
            if matches!(byte, b'\r' | b'\n') {
                self.skip_lf = byte == b'\r';
                if position == self.line_start {
                    let event = buffer.drain(..self.scanned).collect();
                    self.scanned = 0;
                    self.line_start = 0;
                    return Some(event);
                }
                self.line_start = self.scanned;
            }
        }
        None
    }
}

impl Body {
    fn next_resume(&mut self) -> Result<Option<String>> {
        let Some(id) = self.last_event_id.take() else {
            return Ok(None);
        };
        if self.resume_attempts == MAX_SSE_RESUMES_WITHOUT_PROGRESS {
            return Err(CallError::new(
                "UNCERTAIN",
                "MCP SSE resumption limit reached without a new event",
            ));
        }
        self.resume_attempts += 1;
        Ok(Some(id))
    }

    async fn next(&mut self, can_resume: bool) -> Result<Option<String>> {
        loop {
            if self.sse {
                if let Some(event) = self.framing.take_event(&mut self.buffer) {
                    let event = String::from_utf8(event)
                        .map_err(|_| CallError::transport("MCP SSE is not UTF-8"))?;
                    let mut event_id = None;
                    for line in event.split(['\r', '\n']) {
                        if let Some(value) = line.strip_prefix("id:") {
                            let value = value.strip_prefix(' ').unwrap_or(value);
                            if !value.contains('\0') {
                                event_id = Some(value);
                            }
                        } else if let Some(value) = line.strip_prefix("retry:") {
                            let value = value.strip_prefix(' ').unwrap_or(value);
                            if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
                                self.retry_ms = value
                                    .parse::<u64>()
                                    .unwrap_or(u64::MAX)
                                    .min(MAX_SSE_RETRY_MS);
                            }
                        }
                    }
                    let mut repeated = false;
                    if let Some(id) = event_id {
                        let id = (!id.is_empty()).then_some(id);
                        repeated = id.is_some() && id == self.last_event_id.as_deref();
                        if id != self.last_event_id.as_deref() {
                            self.last_event_id = id.map(str::to_owned);
                            self.resume_attempts = 0;
                        }
                    }
                    let data: Vec<_> = event
                        .split(['\r', '\n'])
                        .filter_map(|line| {
                            line.strip_prefix("data:")
                                .map(|v| v.strip_prefix(' ').unwrap_or(v))
                        })
                        .collect();
                    if !data.is_empty() {
                        let data = data.join("\n");
                        if !data.is_empty() {
                            if !repeated {
                                self.resume_attempts = 0;
                            }
                            return Ok(Some(data));
                        }
                    }
                    continue;
                }
            }
            if self.eof {
                if self.buffer.is_empty() {
                    return Ok(None);
                }
                if self.sse {
                    if can_resume && self.last_event_id.is_some() {
                        self.buffer.clear();
                        return Ok(None);
                    }
                    return Err(CallError::transport(
                        "MCP SSE ended with an incomplete event",
                    ));
                }
                return String::from_utf8(std::mem::take(&mut self.buffer))
                    .map(Some)
                    .map_err(|_| CallError::transport("MCP HTTP JSON is not UTF-8"));
            }
            match self.response.chunk().await {
                Err(_) if self.sse && can_resume && self.last_event_id.is_some() => {
                    self.buffer.clear();
                    self.eof = true;
                }
                Err(error) => return Err(CallError::transport(error.to_string())),
                Ok(None) => self.eof = true,
                Ok(Some(chunk)) => {
                    if self.buffer.len().saturating_add(chunk.len()) > MAX_MCP_MESSAGE_BYTES {
                        return Err(CallError::new(
                            "OUTPUT_INVALID",
                            "MCP HTTP message or SSE event exceeds 16 MiB",
                        ));
                    }
                    self.buffer.try_reserve(chunk.len()).map_err(|_| {
                        CallError::transport("Could not retain complete MCP result")
                    })?;
                    self.buffer.extend_from_slice(&chunk);
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "agsdl_raw_tests.rs"]
mod tests;
