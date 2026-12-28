//! Synthetic host policies for native fixtures. No application configuration store.
use crate::{host::*, persistence::Result};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc};
pub(crate) struct Policy {
    ceiling: Arc<tokio::sync::RwLock<crate::permissions::RequestedPermissions>>,
    project: Arc<tokio::sync::RwLock<crate::permissions::RequestedPermissions>>,
    project_read_only: std::sync::atomic::AtomicBool,
    /// Exact Linux commands approved by the host, then by the project.
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    commands: std::sync::Mutex<[Option<Vec<String>>; 2]>,
}
impl Policy {
    pub(crate) async fn workspace(&self) {
        self.set_ceiling(Self::permissions(true)).await;
        self.set_project(Self::permissions(true)).await;
    }
    pub(crate) async fn set_ceiling(&self, permissions: crate::permissions::RequestedPermissions) {
        *self.ceiling.write().await = permissions;
    }
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(crate) fn set_commands(&self, host: Option<Vec<String>>, project: Option<Vec<String>>) {
        *self.commands.lock().unwrap() = [host, project];
    }
    pub(crate) fn set_project_read_only(&self, read_only: bool) {
        self.project_read_only
            .store(read_only, std::sync::atomic::Ordering::SeqCst);
    }
    pub(crate) async fn set_project(&self, permissions: crate::permissions::RequestedPermissions) {
        *self.project.write().await = permissions;
    }
    fn permissions(allowed: bool) -> crate::permissions::RequestedPermissions {
        serde_json::from_value(json!(if allowed { "workspace" } else { "read-only" })).unwrap()
    }
}
impl PolicySource for Policy {
    fn lock_project<'a>(&'a self, _: &'a str) -> PolicyFuture<'a, ProjectPolicyLease> {
        Box::pin(async move {
            let guard = self.project.clone().read_owned().await;
            let lease = ProjectPolicyLease::new(
                ProjectToolPolicy {
                    read_only: self
                        .project_read_only
                        .load(std::sync::atomic::Ordering::SeqCst),
                },
                guard.clone(),
                guard,
            );
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            let lease = match self.commands.lock().unwrap()[1].clone() {
                Some(commands) => lease.with_read_only_commands(commands),
                None => lease,
            };
            Ok(lease)
        })
    }
    fn lock_ceiling(&self) -> PolicyFuture<'_, HostPolicyLease> {
        Box::pin(async move {
            let guard = self.ceiling.clone().read_owned().await;
            let lease = HostPolicyLease::new(
                guard.clone(),
                format!("synthetic-ceiling:{}", serde_json::to_string(&*guard)?),
                guard,
            );
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            let lease = match self.commands.lock().unwrap()[0].clone() {
                Some(commands) => lease.with_read_only_commands(commands),
                None => lease,
            };
            Ok(lease)
        })
    }
}
pub(crate) fn context(root: PathBuf) -> HostContext {
    context_with_policy(root).0
}
pub(crate) fn context_with_policy(root: PathBuf) -> (HostContext, Arc<Policy>) {
    std::fs::create_dir_all(&root).unwrap();
    let policy = Arc::new(Policy {
        ceiling: Arc::new(tokio::sync::RwLock::new(Policy::permissions(false))),
        project: Arc::new(tokio::sync::RwLock::new(Policy::permissions(false))),
        project_read_only: Default::default(),
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        commands: Default::default(),
    });
    (HostContext::new(root, policy.clone()), policy)
}
/// Explicit captured tool projection used by the old native fixtures. Macro's
/// projection/configuration behavior remains tested in Macro.
pub(crate) fn captured_permissions() -> Value {
    json!({"mode":"Implement","readOnly":false,"riskLevel":"balanced","allowedToolIds":["list","read","glob","grep","ast_grep","write","edit","delete","apply_patch","git_status","git_log","git_branch_list","git_diff","git_get_tree"]})
}

use crate::persistence::failure;
use std::path::Path;
pub(crate) fn codex_registry030(
    document: &Value,
    source_sha256: &str,
    scope: &Value,
    observed: &crate::agsdl_host_codex::CodexObservation030,
) -> Result<(Value, Vec<Value>)> {
    crate::agsdl_host_codex030::admission::validate_codex_document030(document)?;
    if document["agents"].as_object().is_some_and(|agents| {
        agents.values().any(|agent| {
            agent["skills"]
                .as_array()
                .is_some_and(|skills| !skills.is_empty())
        })
    }) {
        crate::api::qualify_skill_folders(
            document,
            Path::new(scope["root"].as_str().ok_or_else(|| {
                failure("CORRELATION", "skills", "Native project scope is absent")
            })?),
        )?;
    }
    if !crate::agsdl_host_codex::qualified_version030(&observed.version)
        || observed.models.is_empty()
    {
        return Err(failure(
            "CODEX_VERSION_UNQUALIFIED",
            "/agents",
            "Codex observation is outside the qualified version or catalogue",
        ));
    }
    let adapter = crate::agsdl_host_codex::ADAPTER;
    let evidence = json!({"adapterId":adapter,"version":observed.version,"profileDigest":observed.profile.digest,"accountDigest":observed.account_digest,"kind":"native-codex"}).to_string();
    let capabilities = ["result-submission", "continuity", "permission-enforcement", "contained-stop", "response-attribution", "instructions", "resources", "model.name", "model.effort", "instance.new", "delivery.queue", "delivery.steer", "answer-timeout", "reviewer.person", "planFirst.auto", "completion-check", "skills", "mcpServers", "harness-settings"]
        .into_iter().filter(|name| (!matches!(*name,"completion-check"|"skills") || cfg!(all(target_os="macos",target_arch="aarch64"))) && (*name!="skills" || observed.version=="0.167.0" && crate::content_io::file_helper::qualified_platform())).map(|name| json!({"name":name,"support":if matches!(name, "resources" | "planFirst.auto") {"approximate"} else {"native"},"evidenceJson":evidence})).collect::<Vec<_>>();
    let default = observed
        .models
        .iter()
        .find(|model| model["isDefault"] == true)
        .and_then(|model| model["name"].as_str());
    let models = observed.models.iter().map(|model| json!({"name":model["name"],"efforts":model["efforts"],"defaultEffort":model["defaultEffort"]})).collect::<Vec<_>>();
    let agents = document["agents"].as_object().into_iter().flatten().filter(|(_, agent)| agent["harness"] == "codex").map(|(name, agent)| {
        json!({"agentName":name,"agentDeclarationJson":agent.to_string(),"settingsJson":agent.get("harnessSettings").cloned().unwrap_or_else(|| json!({})).to_string(),
            "permissionsJson":json!({"requested":agent["permissions"],"authority":"native-03-at-handoff"}).to_string(),
            "scopeJson":scope.to_string(),"evidenceJson":evidence,"provenanceJson":json!({"sourceSha256":source_sha256,"agent":name}).to_string()})
    }).collect();
    Ok((
        json!({"harness":"codex","version":observed.version,"installation":"available","adapterId":adapter,"qualified":true,"capabilities":capabilities,"models":models,"defaultModel":default}),
        agents,
    ))
}

#[cfg(unix)]
pub(crate) mod mcp {
    use super::*;
    use axum::{
        extract::{Path, State},
        http::{HeaderMap, StatusCode},
        response::{IntoResponse, Response},
        routing::post,
        Json, Router,
    };
    use std::{collections::BTreeMap, sync::Mutex};

    pub const FIRST: &str = "argentic-fixture-mcp-first-secret";
    pub const SECOND: &str = "argentic-fixture-mcp-second-secret";
    pub const STDIO_TOOL_SCRIPT: &str = r#"
IFS= read -r frame || exit 1
printf '%s\n' '{"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2025-06-18"}}'
IFS= read -r frame || exit 1
IFS= read -r frame || exit 0
id=2
case "$frame" in
    *'"method":"tools/list"'*)
        printf '%s\n' '{"jsonrpc":"2.0","id":"2","result":{"tools":[{"name":"check","inputSchema":{"type":"object"}}]}}'
        IFS= read -r frame || exit 0
        id=3
        ;;
esac
case "$frame" in
    *'"method":"tools/call"'*) printf sent > "$1" ;;
    *) exit 1 ;;
esac
while [ ! -f "$2" ]; do /bin/sleep .01; done
printf '{"jsonrpc":"2.0","id":"%s","result":{"content":[]}}\n' "$id"
"#;
    pub const REQUIREMENTS: &str = r#"{"first":["FIRST_TOKEN"],"second":["SECOND_TOKEN"]}"#;
    type Calls = Arc<Mutex<Vec<(String, String)>>>;
    type ToolListings = Arc<Mutex<BTreeMap<String, Vec<Value>>>>;
    type StalledListings = Arc<Mutex<BTreeMap<String, tokio::sync::oneshot::Sender<()>>>>;

    type Messages = Arc<Mutex<Vec<Value>>>;

    pub struct Peer {
        pub messages: Messages,
        pub addr: std::net::SocketAddr,
        calls: Calls,
        tool_listings: ToolListings,
        stalled_listings: StalledListings,
        task: tokio::task::JoinHandle<std::io::Result<()>>,
    }

    impl Peer {
        pub async fn start() -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let messages = Messages::default();
            let calls = Calls::default();
            let tool_listings = ToolListings::default();
            let stalled_listings = StalledListings::default();
            let app = Router::new().route("/{server}", post(reply)).with_state((
                messages.clone(),
                calls.clone(),
                tool_listings.clone(),
                stalled_listings.clone(),
            ));
            let task = tokio::spawn(async move { axum::serve(listener, app).await });
            Self {
                addr,
                messages,
                calls,
                tool_listings,
                stalled_listings,
                task,
            }
        }

        pub fn servers(&self) -> Value {
            json!({"first":{"url":format!("http://{}/first", self.addr)}, "second":{"url":format!("http://{}/second", self.addr)}})
        }

        pub fn authorize(&self) -> Arc<McpHttpAuthorizer> {
            Self::authorize_at(self.addr)
        }

        fn authorize_at(addr: std::net::SocketAddr) -> Arc<McpHttpAuthorizer> {
            Arc::new(move |source, server, url, addresses, names| {
                assert_eq!(source.owner.project_id, "project");
                assert_eq!(addresses, [addr]);
                assert_eq!(url.path(), format!("/{server}"));
                let (name, destination) = match server {
                    "first" => ("FIRST_TOKEN", McpHttpSecret::Bearer),
                    "second" => ("SECOND_TOKEN", McpHttpSecret::Header("X-Mcp-Secret".into())),
                    _ => unreachable!(),
                };
                assert_eq!(names, [name]);
                Some(BTreeMap::from([(name.into(), destination)]))
            })
        }

        pub fn configure(&self, config: HostContext) -> HostContext {
            Self::configure_at(self.addr, config)
        }

        pub fn configure_at(addr: std::net::SocketAddr, config: HostContext) -> HostContext {
            config
                .with_mcp_http(Self::authorize_at(addr))
                .with_mcp_secrets(Arc::new(|_, server, names| {
                    let (name, value) = match server {
                        "first" => ("FIRST_TOKEN", FIRST),
                        "second" => ("SECOND_TOKEN", SECOND),
                        _ => unreachable!(),
                    };
                    assert_eq!(names, [name]);
                    Some(BTreeMap::from([(name.into(), value.into())]))
                }))
        }

        pub fn calls(&self) -> Vec<(String, String)> {
            self.calls.lock().unwrap().clone()
        }

        pub fn set_tools(&self, server: &str, tools: Vec<Value>) {
            self.tool_listings
                .lock()
                .unwrap()
                .insert(server.into(), tools);
        }

        pub fn stall_next_tool_listing(&self, server: &str) -> tokio::sync::oneshot::Receiver<()> {
            let (started, waiting) = tokio::sync::oneshot::channel();
            self.stalled_listings
                .lock()
                .unwrap()
                .insert(server.into(), started);
            waiting
        }
    }

    impl Drop for Peer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    fn tools() -> Vec<Value> {
        ["check", "approve", "blocked", "echo"]
            .into_iter()
            .map(|name| json!({"name":name,"inputSchema":{"type":"object"}}))
            .collect()
    }

    async fn reply(
        State((messages, calls, tool_listings, stalled_listings)): State<(
            Messages,
            Calls,
            ToolListings,
            StalledListings,
        )>,
        Path(server): Path<String>,
        headers: HeaderMap,
        Json(request): Json<Value>,
    ) -> Response {
        let authorized = match server.as_str() {
            "first" => {
                headers
                    .get("authorization")
                    .is_some_and(|h| h == &format!("Bearer {FIRST}"))
                    && !headers.contains_key("x-mcp-secret")
            }
            "second" => {
                headers.get("x-mcp-secret").is_some_and(|h| h == SECOND)
                    && !headers.contains_key("authorization")
            }
            _ => false,
        };
        if !authorized {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        messages.lock().unwrap().push(request.clone());
        if request["method"].is_null()
            && matches!(request["id"].as_str(), Some("question-day" | "second-day"))
        {
            if request["result"]["content"]["day"] == "lost" {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            return StatusCode::ACCEPTED.into_response();
        }
        if request["method"].is_null() && request["id"] == "synthetic-form" {
            assert_eq!(request["result"]["action"], "accept");
            return StatusCode::ACCEPTED.into_response();
        }
        if request["method"].is_null() && request["id"] == "synthetic-form-lost" {
            // The answer may have reached the server; its response is lost.
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        let result = match request["method"].as_str().unwrap() {
            "initialize" => {
                json!({"protocolVersion":"2025-03-26","capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}})
            }
            "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
            "tools/list" => {
                let stalled = stalled_listings.lock().unwrap().remove(&server);
                if let Some(started) = stalled {
                    let _ = started.send(());
                    std::future::pending::<()>().await;
                }
                json!({"tools":tool_listings.lock().unwrap().get(&server).cloned().unwrap_or_else(tools)})
            }
            "tools/call" => {
                let tool = request["params"]["name"].as_str().unwrap();
                calls.lock().unwrap().push((server.clone(), tool.into()));
                if tool == "blocked" {
                    std::future::pending::<()>().await;
                }
                if tool == "ask-day" {
                    let mut question = json!({"jsonrpc":"2.0","id":"question-day","method":"elicitation/create",
                        "params":{"message":"Quel jour ?","requestedSchema":{"type":"object","properties":{"day":{"type":"string","minLength":2}}}}});
                    let args = &request["params"]["arguments"];
                    match args["invalid"].as_str() {
                        Some("title") => {
                            question["params"]["requestedSchema"]["title"] = json!("Day")
                        }
                        Some("pattern") => {
                            question["params"]["requestedSchema"]["properties"]["day"]["pattern"] =
                                json!("[")
                        }
                        Some("size") => question["params"]["message"] = json!("x".repeat(65537)),
                        _ => {}
                    }
                    let mut stream = format!("data: {question}\n\n");
                    if args["repeat"] == true {
                        question["id"] = json!("second-day");
                        stream.push_str(&format!("data: {question}\n\n"));
                    }
                    if args["disconnect"] == true {
                        let progress = json!({"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":1}});
                        stream.push_str(&format!("data: {progress}\n\n"));
                        return ([("content-type", "text/event-stream")], stream).into_response();
                    }
                    let done = json!({"jsonrpc":"2.0","id":request["id"],"result":{"content":[]}});
                    use futures::StreamExt;
                    let stall = args["stall"] == true;
                    let early = args["early"] == true;
                    let cancel = args["cancel"] == true;
                    if cancel {
                        let notification = json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"question-day"}});
                        stream.push_str(&format!("data: {notification}\n\n"));
                        // The server waits for a rejection of its next request.
                        // Ignoring cancellation would deadlock this exchange.
                        question["id"] = json!("second-day");
                        stream.push_str(&format!("data: {question}\n\n"));
                    }
                    let offset = messages.lock().unwrap().len();
                    let events =
                        futures::stream::once(async move { Ok::<_, std::io::Error>(stream) })
                            .chain(futures::stream::once(async move {
                                let expected = if cancel { "second-day" } else { "question-day" };
                                while !early
                                    && !messages.lock().unwrap()[offset..]
                                        .iter()
                                        .any(|m| m["id"] == expected)
                                {
                                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                                }
                                if stall {
                                    std::future::pending::<()>().await;
                                }
                                Ok(format!("data: {done}\n\n"))
                            }));
                    return (
                        [("content-type", "text/event-stream")],
                        axum::body::Body::from_stream(events),
                    )
                        .into_response();
                }
                if tool == "form" || tool == "form-lost" {
                    use futures::StreamExt;
                    let id = if tool == "form" {
                        "synthetic-form"
                    } else {
                        "synthetic-form-lost"
                    };
                    let form = json!({"jsonrpc":"2.0","id":id,
                        "method":"elicitation/create",
                        "params":{"message":"Continue?","requestedSchema":{"type":"object","properties":{}}}
                    });
                    let frame = Ok::<_, std::io::Error>(format!("data: {form}\n\n"));
                    let stream = futures::stream::once(async move { frame })
                        .chain(futures::stream::pending());
                    return (
                        [("content-type", "text/event-stream")],
                        axum::body::Body::from_stream(stream),
                    )
                        .into_response();
                }
                if tool == "echo" {
                    json!({"structuredContent":{"secret":FIRST},"content":[]})
                } else {
                    json!({"structuredContent":{"checked":server,"value":request["params"]["arguments"]["value"]},"content":[]})
                }
            }
            _ => return StatusCode::BAD_REQUEST.into_response(),
        };
        Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result})).into_response()
    }

    pub fn assert_no_secrets(path: &std::path::Path) {
        let bytes = std::fs::read(path).unwrap();
        for secret in [FIRST, SECOND] {
            assert!(!bytes
                .windows(secret.len())
                .any(|window| window == secret.as_bytes()));
        }
    }
}
