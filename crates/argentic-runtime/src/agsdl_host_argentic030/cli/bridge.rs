//! The HTTP service only forwards requests. The owned work checks policy and runs every tool.
use super::{cli_error, stopped, Result};
use crate::harness::AgentWork030;
use argentic_harness::{providers::ToolCall, tools::Registry};
use axum::{
    body::to_bytes,
    extract::{Request, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde_json::{json, Value};
use std::{borrow::Cow, collections::BTreeMap, sync::Arc};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};
use tokio_util::sync::{CancellationToken, DropGuard};

pub(super) struct RequestCall {
    pub call: ToolCall,
    pub cancel: CancellationToken,
    pub reply: oneshot::Sender<Value>,
}

pub(super) struct Bridge {
    pub url: String,
    pub token: String,
    pub requests: mpsc::Receiver<RequestCall>,
    _close: DropGuard,
}

struct Endpoint {
    authorization: String,
    catalogue: Value,
    names: BTreeMap<String, String>,
    requests: mpsc::Sender<RequestCall>,
    stop: CancellationToken,
}

// Leave space for the longer client prefix inside 64-byte model tool names.
// The mapping is per work, so neither the shortened ID nor an unlisted tool
// can be passed directly to the host's extension dispatcher.
pub(super) fn wire_name(name: &str) -> Cow<'_, str> {
    if name.len() + "mcp__argentic__".len() <= 64 {
        return Cow::Borrowed(name);
    }
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use sha2::{Digest, Sha256};
    Cow::Owned(format!(
        "mcp_{}",
        URL_SAFE_NO_PAD.encode(Sha256::digest(name))
    ))
}

impl Bridge {
    pub async fn start(
        work: &AgentWork030,
        parent: &str,
        registry: &Registry,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        let owner = work.tasks.cleanup_owner030(parent).map_err(|_| stopped())?;
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|_| cli_error("Cannot bind the private tool server"))?;
        let address = listener
            .local_addr()
            .map_err(|_| cli_error("No private tool server address"))?;
        let token = uuid::Uuid::new_v4().simple().to_string();
        let mut names = BTreeMap::new();
        let mut tools = Vec::new();
        for (_, def) in registry.definitions() {
            let name = wire_name(&def.name);
            tools.push(
                json!({"name":name,"description":def.description,"inputSchema":def.parameters}),
            );
            if names.insert(name.into_owned(), def.name.clone()).is_some() {
                return Err(cli_error("Ambiguous CLI tool name"));
            }
        }
        let (send, requests) = mpsc::channel(8);
        let stop = cancel.child_token();
        let state = Endpoint {
            authorization: format!("Bearer {token}"),
            catalogue: json!({"tools":tools}),
            names,
            requests: send,
            stop: stop.clone(),
        };
        let app = Router::new()
            .route("/mcp", post(handle))
            .with_state(Arc::new(state));
        let close = stop.clone().drop_guard();
        owner
            .spawn(async move {
                axum::serve(listener, app)
                    .with_graceful_shutdown(stop.cancelled_owned())
                    .await
                    .map_err(|_| "The private CLI tool server ended unexpectedly".to_owned())
            })
            .map_err(|_| stopped())?;
        Ok(Self {
            url: format!("http://{address}/mcp"),
            token,
            requests,
            _close: close,
        })
    }

    pub fn connection(&self) -> Value {
        json!({"url":self.url, "headers":{"Authorization":format!("Bearer {}",self.token)}})
    }
}

pub(super) fn tool_result(text: &str, error: bool) -> Value {
    json!({"isError":error,"content":[{"type":"text","text":text}]})
}

async fn handle(State(state): State<Arc<Endpoint>>, request: Request) -> Response {
    if request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        != Some(&state.authorization)
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    tokio::select! {
        biased;
        _ = state.stop.cancelled() => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        result = dispatch(&state, request) => result,
    }
}

async fn dispatch(state: &Endpoint, request: Request) -> Response {
    let body = to_bytes(request.into_body(), 1024 * 1024).await;
    let Some(message) = body
        .as_deref()
        .ok()
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .and_then(|raw| argentic_core::durable_json::value(raw).ok())
        .filter(|value| value["jsonrpc"] == "2.0")
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some(id) = message
        .get("id")
        .filter(|id| id.is_string() || id.is_number())
    else {
        return StatusCode::ACCEPTED.into_response();
    };
    let error = |code: i32, reason: &str| {
        Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":reason}}))
            .into_response()
    };
    let result = match message["method"].as_str() {
        Some("initialize") => {
            let version = message["params"]["protocolVersion"]
                .as_str()
                .filter(|v| matches!(*v, "2025-03-26" | "2025-06-18"))
                .unwrap_or("2025-11-25");
            json!({"protocolVersion":version, "capabilities":{"tools":{}}, "serverInfo":{"name":"Argentic","version":env!("CARGO_PKG_VERSION")}})
        }
        Some("ping") => json!({}),
        Some("tools/list") => state.catalogue.clone(),
        Some("tools/call") => {
            let params = &message["params"];
            let Some(name) = params["name"].as_str() else {
                return error(-32602, "Missing tool name");
            };
            let Some(name) = state.names.get(name) else {
                return Json(json!({"jsonrpc":"2.0","id":id,"result":tool_result("Tool request refused",true)})).into_response();
            };
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if !args.is_object() {
                return error(-32602, "Tool arguments must be an object");
            }
            let call = ToolCall {
                id: uuid::Uuid::new_v4().to_string(),
                name: name.clone(),
                arguments: args.to_string(),
            };
            let (reply, result) = oneshot::channel();
            let cancel = state.stop.child_token();
            let _guard = cancel.clone().drop_guard();
            if state
                .requests
                .try_send(RequestCall {
                    call,
                    cancel,
                    reply,
                })
                .is_err()
            {
                return error(-32000, "Tool queue is full or closed");
            }
            let Ok(value) = result.await else {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            };
            value
        }
        _ => return error(-32601, "Method not found"),
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
}
