use super::*;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use crate::agsdl_host_calls::tests::grant;
use crate::agsdl_host_calls::{
    execute,
    tests::{identity, TestHost},
    CallRequest, Invocation, LaunchGrant,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

/// The transport keeps structured content as raw bytes, nested deeper than
/// durable JSON accepts. The call protocol classifies it (`OUTPUT_INVALID`).
#[test]
fn raw_results_keep_structured_content_deeper_than_durable_json() {
    let nested = format!("{}0{}", "[".repeat(128), "]".repeat(128));
    let r = receipt(format!(r#"{{"structuredContent":{nested}}}"#)).unwrap();
    assert_eq!(r.structured_content_json.as_deref(), Some(nested.as_str()));
    assert!(crate::persistence::validate_json(&nested).is_err());
}

#[test]
fn raw_results_preserve_numeric_lexemes_null_and_original_error_marker() {
    let raw = r#"{"content":[{"type":"text","text":"plain"},{"type":"image","data":"ignored"}],"isError":false,"structuredContent":{"$serde_json::private::RawValue":{"large":9007199254740993,"exp":1e999999,"zero":-0}}}"#;
    let r = receipt(raw.into()).unwrap();
    assert!(!r.is_error);
    assert_eq!(r.text, "plain");
    assert_eq!(r.raw_result_json, raw);
    assert_eq!(
        r.structured_content_json.unwrap(),
        r#"{"$serde_json::private::RawValue":{"large":9007199254740993,"exp":1e999999,"zero":-0}}"#
    );
    assert_eq!(
        receipt(r#"{"structuredContent":null,"isError":true}"#.into())
            .unwrap()
            .structured_content_json,
        Some("null".into())
    );
    assert!(receipt(r#"{"content":[],"isError":false,"isError":true}"#.into()).is_err());
    let text = "x".repeat(9 * 1024 * 1024);
    let raw = format!("{{\"content\":[{{\"type\":\"text\",\"text\":\"{text}\"}}]}}");
    assert_eq!(receipt(raw).unwrap().text.len(), text.len());
}

struct HttpFixture {
    requests: tokio::sync::Mutex<Vec<String>>,
    calls: AtomicUsize,
    mode: &'static str,
    answer_seen: tokio::sync::Notify,
    call_seen: tokio::sync::Notify,
    release_response: tokio::sync::Notify,
}
async fn http_handler(
    axum::extract::State(state): axum::extract::State<Arc<HttpFixture>>,
    headers: axum::http::HeaderMap,
    body: String,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let value: serde_json::Value = serde_json::from_str(&body).unwrap();
    state.requests.lock().await.push(body.clone());
    let id = value.get("id").cloned().unwrap_or(serde_json::Value::Null);
    let method = value.get("method").and_then(|v| v.as_str()).unwrap_or("");
    if state.mode == "legacy-2025-06-18" {
        let version = headers
            .get("mcp-protocol-version")
            .and_then(|h| h.to_str().ok());
        if method == "initialize" {
            assert_eq!(value["params"]["protocolVersion"], "2025-11-25");
            if version.is_some() {
                return axum::http::StatusCode::BAD_REQUEST.into_response();
            }
        } else if version != Some("2025-06-18")
            || headers.get("mcp-session-id").and_then(|h| h.to_str().ok()) != Some("captured")
        {
            return axum::http::StatusCode::BAD_REQUEST.into_response();
        }
    }
    if method.is_empty() || method == "notifications/initialized" {
        if method.is_empty() {
            if state.mode == "rejected-human-response" {
                return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            state.answer_seen.notify_one();
            if state.mode == "answer-stall" {
                state.release_response.notified().await;
            }
        }
        return axum::http::StatusCode::ACCEPTED.into_response();
    }
    let result: String = match method {
        "initialize" if state.mode == "initialize-stall" => std::future::pending().await,
        "initialize" if state.mode == "invalid-version" => r#"{"protocolVersion":"unknown"}"#.into(),
        "tools/list" if state.mode == "list-stall" => std::future::pending().await,
        "initialize" if state.mode == "legacy-2025-06-18" => {
            r#"{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"synthetic","version":"1"}}"#.into()
        }
        "initialize" => r#"{"protocolVersion":"2025-11-25","capabilities":{},"serverInfo":{"name":"synthetic","version":"1"}}"#.into(),
        "server/discover" => {
            assert!(value["params"]["_meta"].is_object());
            assert!(value["params"].get("protocolVersions").is_none());
            r#"{"resultType":"complete","supportedVersions":["2026-07-28"],"capabilities":{},"ttlMs":0,"cacheScope":"private"}"#.into()
        }
        "tools/call" => {
            let call = state.calls.fetch_add(1, Ordering::SeqCst);
            state.call_seen.notify_one();
            if matches!(state.mode, "call-stall" | "get-resume-stall") {
                state.release_response.notified().await;
            }
            assert!(body.contains("9007199254740993"));
            if state.mode == "get-resume-stall" {
                let stream = format!("data: {{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"content\":[{{\"type\":\"text\",\"text\":\"complete\"}}]}}}}\n\n");
                return ([("content-type", "text/event-stream")], stream).into_response();
            }
            if state.mode == "get-blocking"
                && tokio::time::timeout(std::time::Duration::from_secs(2), state.answer_seen.notified()).await.is_err() {
                    return axum::http::StatusCode::GATEWAY_TIMEOUT.into_response();
                }
            if state.mode == "sse-line-endings" {
                let chunks = [
                    "id: cursor-1\r".to_owned(),
                    "\nretry: 10\r: heartbeat\r".to_owned(),
                    "\ndata: {\r".to_owned(),
                    format!("data: \"jsonrpc\":\"2.0\",\"id\":{id},\n"),
                    "data: \"result\":{\"content\":[{\"type\":\"text\",\"text\":\"complete\"}]}}\r"
                        .to_owned(),
                    "\r".to_owned(),
                ];
                let body = axum::body::Body::from_stream(futures::stream::iter(
                    chunks.into_iter().map(Ok::<_, std::convert::Infallible>),
                ));
                return ([("content-type", "text/event-stream")], body).into_response();
            }
            if state.mode == "modern-push" {
                let raw = format!("data: {{\"jsonrpc\":\"2.0\",\"id\":\"server-human\",\"method\":\"elicitation/create\",\"params\":{{\"message\":\"Continue?\",\"requestedSchema\":{{\"type\":\"object\"}}}}}}\n\ndata: {{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"resultType\":\"complete\",\"content\":[]}}}}\n\n");
                return ([("content-type", "text/event-stream")], raw).into_response();
            }
            if state.mode.starts_with("resume") {
                let stream = if state.mode == "resume-large-retry" {
                    "id: cursor-1\nretry: 3600000000\ndata:\n\n"
                } else if state.mode != "resume" {
                    "id: cursor-1\nretry: 0\ndata:\n\nid: incomplete\ndata: {"
                } else {
                    "id: cursor-1\nretry: 0\ndata:\n\n"
                };
                return ([("content-type", "text/event-stream"), ("mcp-session-id", "captured")], stream).into_response();
            }
            let error = match state.mode {
                "rpc-error-null" => Some("null"),
                "rpc-error-string-code" => Some(r#"{"code":"-32603","message":"failed"}"#),
                "rpc-error-no-message" => Some(r#"{"code":-32603}"#),
                "rpc-error-valid" | "rpc-error-with-result" => {
                    Some(r#"{"code":-32603,"message":"failed"}"#)
                }
                _ => None,
            };
            if let Some(error) = error {
                let result = if state.mode == "rpc-error-with-result" {
                    r#","result":{"content":[]}"#
                } else {
                    ""
                };
                return (
                    [("content-type", "application/json")],
                    format!(r#"{{"jsonrpc":"2.0","id":{id},"error":{error}{result}}}"#),
                ).into_response();
            }
            if state.mode == "redirect" { return (axum::http::StatusCode::TEMPORARY_REDIRECT, [("location", "/other")]).into_response(); }
            if state.mode == "lost" { return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response(); }
            if matches!(state.mode, "modern" | "modern-bad-state" | "modern-rejected-input" | "modern-null-input" | "modern-invalid-complete" | "modern-untyped-block" | "modern-invalid-next") {
                assert_eq!(headers.get("mcp-protocol-version").unwrap(), "2026-07-28");
                assert_eq!(headers.get("mcp-method").unwrap(), "tools/call");
                assert_eq!(headers.get("mcp-name").unwrap(), "synthetic");
                if state.mode == "modern-bad-state" { return ([("content-type", "application/json")], format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"resultType\":\"input_required\",\"requestState\":123}}}}")).into_response(); }
                if call == 0 { r#"{"resultType":"input_required","requestState":"opaque-9007199254740993","inputRequests":{"ask":{"method":"elicitation/create","params":{"message":"Continue?","requestedSchema":{"type":"object"}}}}}"#.into() }
                else {
                    assert!(body.contains("\"requestState\":\"opaque-9007199254740993\""));
                    assert!(value["params"].get("inputResponses").is_some());
                    if state.mode == "modern-rejected-input" {
                        return (
                            [("content-type", "application/json")],
                            format!(r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32602,"message":"Input rejected"}}}}"#),
                        ).into_response();
                    }
                    match state.mode {
                        "modern-null-input" => "null".into(),
                        "modern-invalid-complete" => r#"{"resultType":"complete","content":null}"#.into(),
                        "modern-untyped-block" => r#"{"resultType":"complete","content":[{}]}"#.into(),
                        "modern-invalid-next" => r#"{"resultType":"input_required","requestState":123}"#.into(),
                        _ => r#"{"resultType":"complete","content":[],"structuredContent":{"large":9007199254740993},"isError":true}"#.into(),
                    }
                }
            } else if matches!(state.mode, "sse" | "answer-stall" | "rejected-human-response") {
                let raw = format!("data: {{\"jsonrpc\":\"2.0\",\"id\":\"human\",\"method\":\"elicitation/create\",\"params\":{{\"message\":\"Continue?\",\"requestedSchema\":{{\"type\":\"object\"}}}}}}\r\n\r\ndata: {{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"content\":[{{\"type\":\"text\",\"text\":\"done\"}}],\"isError\":false}}}}\r\n\r\n");
                return ([("content-type", "text/event-stream"), ("mcp-session-id", "captured")], raw).into_response();
            } else { r#"{"content":[{"type":"text","text":"complete"}],"structuredContent":{"n":9007199254740993,"exp":1e999999},"isError":false}"#.into() }
        }
        _ => panic!("unexpected method {method}"),
    };
    (
        [
            ("content-type", "application/json"),
            ("mcp-session-id", "captured"),
        ],
        format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{result}}}"),
    )
        .into_response()
}

async fn resume_handler(
    axum::extract::State(state): axum::extract::State<Arc<HttpFixture>>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    if !headers.contains_key("last-event-id") {
        if state.mode == "get-resume-stall" {
            state.call_seen.notified().await;
            return (
                [("content-type", "text/event-stream")],
                "id: cursor-1\nretry: 0\ndata:\n\n",
            )
                .into_response();
        }
        if state.mode == "get-blocking" {
            state.call_seen.notified().await;
            return ([("content-type", "text/event-stream")], "data: {\"jsonrpc\":\"2.0\",\"id\":\"push-human\",\"method\":\"elicitation/create\",\"params\":{\"message\":\"continue?\",\"requestedSchema\":{\"type\":\"object\"}}}\n\n").into_response();
        }
        return axum::http::StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    assert_eq!(headers.get("mcp-session-id").unwrap(), "captured");
    let mut requests = state.requests.lock().await;
    requests.push("GET resume".into());
    let attempts = requests.iter().filter(|r| *r == "GET resume").count();
    let cursor = if state.mode == "resume-progress" && attempts >= 4 {
        "cursor-2"
    } else {
        "cursor-1"
    };
    assert_eq!(headers.get("last-event-id").unwrap(), cursor);
    if matches!(state.mode, "resume-stall" | "get-resume-stall")
        || (state.mode == "resume-progress" && matches!(attempts, 1 | 2 | 4 | 5))
    {
        return (
            [("content-type", "text/event-stream")],
            ": heartbeat\n\nid: incomplete\ndata: {",
        )
            .into_response();
    }
    if state.mode == "resume-progress" && attempts == 3 {
        return (
            [("content-type", "text/event-stream")],
            "id: cursor-2\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\"}\n\n",
        )
            .into_response();
    }
    ([("content-type", "text/event-stream")], "id: cursor-2\ndata: {\"jsonrpc\":\"2.0\",\"id\":\"2\",\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"resumed\"}]}}\n\n").into_response()
}

async fn delete_session(
    axum::extract::State(state): axum::extract::State<Arc<HttpFixture>>,
    headers: axum::http::HeaderMap,
) -> axum::http::StatusCode {
    assert_eq!(headers["mcp-session-id"], "captured");
    let expected = match state.mode {
        "invalid-version" => None,
        "legacy-2025-06-18" => Some("2025-06-18"),
        _ => Some("2025-11-25"),
    };
    assert_eq!(
        headers
            .get("mcp-protocol-version")
            .map(|h| h.to_str().unwrap()),
        expected
    );
    state.requests.lock().await.push("DELETE captured".into());
    // Servers may refuse session deletion.
    axum::http::StatusCode::METHOD_NOT_ALLOWED
}

async fn http_fixture(
    mode: &'static str,
) -> (
    CapturedServer,
    Arc<HttpFixture>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    http_fixture_at(mode, listener, "127.0.0.1").await
}

async fn http_fixture_at(
    mode: &'static str,
    listener: tokio::net::TcpListener,
    host: &str,
) -> (
    CapturedServer,
    Arc<HttpFixture>,
    tokio::task::JoinHandle<()>,
) {
    let state = Arc::new(HttpFixture {
        requests: tokio::sync::Mutex::new(vec![]),
        calls: AtomicUsize::new(0),
        mode,
        answer_seen: tokio::sync::Notify::new(),
        call_seen: tokio::sync::Notify::new(),
        release_response: tokio::sync::Notify::new(),
    });
    let address = listener.local_addr().unwrap();
    let app = axum::Router::new()
        .route(
            "/mcp",
            axum::routing::post(http_handler)
                .get(resume_handler)
                .delete(delete_session),
        )
        .with_state(state.clone());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (
        CapturedServer {
            document_name: "document-server".into(),
            capture_digest: "capture".into(),
            protocol: if mode.starts_with("modern") {
                Protocol::Modern
            } else {
                Protocol::Legacy
            },
            transport: ServerTransport::Http(HttpServer {
                test_root: None,
                secret_values: Vec::new(),
                url: format!("http://{host}:{}/mcp", address.port())
                    .parse()
                    .unwrap(),
                addresses: vec![address],
                headers: Default::default(),
                tool_schema: Some(("synthetic".into(), "{}".into())),
            }),
        },
        state,
        task,
    )
}
fn request() -> CallRequest {
    CallRequest {
        identity: identity(),
        invocation: Invocation::Mcp {
            server: "document-server".into(),
            tool: "synthetic".into(),
            arguments_json: "{\"n\":9007199254740993}".into(),
        },
    }
}

fn dummy_server() -> CapturedServer {
    CapturedServer {
        document_name: "unused".into(),
        capture_digest: "unused".into(),
        protocol: Protocol::Legacy,
        transport: ServerTransport::Http(HttpServer {
            test_root: None,
            secret_values: Vec::new(),
            url: "http://127.0.0.1:1/mcp".parse().unwrap(),
            addresses: vec!["127.0.0.1:1".parse().unwrap()],
            headers: Default::default(),
            tool_schema: None,
        }),
    }
}

fn dummy_host() -> Arc<TestHost> {
    Arc::new(TestHost::new(LaunchGrant::Mcp(Box::new(dummy_server()))))
}

#[tokio::test(start_paused = true)]
async fn cancelled_or_blocked_mcp_listener_leaves_cleanup_uncertain() {
    for cancelled in [true, false] {
        let mut session = start(dummy_server()).unwrap();
        let Wire::Http(http) = &mut session.wire else {
            unreachable!()
        };
        let listener = tokio::spawn(std::future::pending());
        let observer = listener.abort_handle();
        if cancelled {
            listener.abort();
        }
        http.listener = Some(listener);

        let started = tokio::time::Instant::now();
        let (evidence, cleanup) = session.shutdown(false).await;
        assert!(observer.is_finished());
        assert_eq!(started.elapsed() >= Duration::from_secs(5), !cancelled);
        assert_eq!(cleanup.unwrap().code, "UNCERTAIN");
        assert!(matches!(
            evidence,
            PhysicalEvidence::Remote {
                termination_proven: false,
                ..
            }
        ));
    }
}

// Exercises transport only. Product dispatch remains closed pending the parent fence.
async fn isolated(
    host: &Arc<TestHost>,
    server: CapturedServer,
) -> (Result<McpReceipt>, PhysicalEvidence) {
    let mut session = start(server).unwrap();
    let result = session
        .call(
            "synthetic",
            "{\"n\":9007199254740993}",
            host.clone(),
            &identity(),
            &host.control,
        )
        .await;
    let (evidence, cleanup) = session.shutdown(result.is_ok()).await;
    assert!(cleanup.is_none(), "{cleanup:?}");
    (result, evidence)
}

#[tokio::test]
async fn sse_frames_mixed_line_endings_across_chunks() {
    let (server, _, task) = http_fixture("sse-line-endings").await;
    let (result, _) = isolated(&dummy_host(), server).await;
    task.abort();
    assert_eq!(result.unwrap().text, "complete");
}

#[tokio::test]
async fn http_exact_receipts_human_waits_modern_continuation_and_no_replay() {
    for mode in [
        "json",
        "legacy-2025-06-18",
        "sse",
        "resume",
        "resume-partial",
        "resume-progress",
        "modern",
        "modern-bad-state",
        "redirect",
        "lost",
    ] {
        let (server, fixture, task) = http_fixture(mode).await;
        let host = dummy_host();
        let (result, evidence) = isolated(&host, server).await;
        match mode {
            "redirect" | "lost" | "modern-bad-state" => {
                assert!(result.is_err());
                assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
            }
            _ => {
                let receipt = result.unwrap_or_else(|error| panic!("{mode}: {error:?}"));
                if mode == "sse" || mode.starts_with("resume") {
                    assert_eq!(
                        receipt.text,
                        if mode.starts_with("resume") {
                            "resumed"
                        } else {
                            "done"
                        }
                    );
                } else {
                    assert!(receipt
                        .structured_content_json
                        .unwrap()
                        .contains("9007199254740993"));
                }
                assert_eq!(receipt.is_error, mode == "modern");
                if mode == "sse" || mode == "modern" {
                    assert_eq!(host.human_open.load(Ordering::SeqCst), 1);
                    assert_eq!(host.human_closed.load(Ordering::SeqCst), 1);
                    assert_eq!(host.human_delivered.load(Ordering::SeqCst), 1);
                }
            }
        }
        if mode.starts_with("resume") {
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
            assert!(fixture
                .requests
                .lock()
                .await
                .iter()
                .any(|r| r == "GET resume"));
        }
        assert_eq!(
            fixture
                .requests
                .lock()
                .await
                .iter()
                .filter(|value| *value == "DELETE captured")
                .count(),
            usize::from(!mode.starts_with("modern")),
            "{mode}",
        );
        assert!(matches!(
            evidence,
            PhysicalEvidence::Remote {
                termination_proven: false,
                ..
            }
        ));
        task.abort();
        let _ = task.await;
    }
}

#[tokio::test]
async fn malformed_rpc_error_keeps_the_remote_tool_in_flight() {
    for (mode, in_flight) in [
        ("rpc-error-null", true),
        ("rpc-error-string-code", true),
        ("rpc-error-no-message", true),
        ("rpc-error-with-result", true),
        ("rpc-error-valid", false),
    ] {
        let (server, fixture, task) = http_fixture(mode).await;
        let host = dummy_host();
        let mut session = start(server).unwrap();
        let result = session
            .call(
                "synthetic",
                r#"{"n":9007199254740993}"#,
                host.clone(),
                &identity(),
                &host.control,
            )
            .await;
        assert!(result.is_err(), "{mode}");
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1, "{mode}");
        assert_eq!(session.tool_in_flight(), in_flight, "{mode}");
        assert!(session.shutdown(false).await.1.is_none(), "{mode}");
        task.abort();
    }
}

#[tokio::test]
async fn deletes_http_session_without_a_protocol_version_when_negotiation_fails() {
    let (server, fixture, task) = http_fixture("invalid-version").await;
    let mut session = start(server).unwrap();
    let host = dummy_host();
    assert!(session
        .initialize(host.clone(), &identity(), &host.control)
        .await
        .is_err());
    let _ = session.shutdown(false).await;
    assert!(fixture
        .requests
        .lock()
        .await
        .iter()
        .any(|r| r == "DELETE captured"));
    task.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn http_connect_preserves_pinned_ipv6_link_local_scope() {
    use std::net::{Ipv6Addr, SocketAddrV6};

    let mut interfaces = std::ptr::null_mut();
    // SAFETY: interfaces is writable pointer storage for the head of the new list.
    assert_eq!(unsafe { libc::getifaddrs(&mut interfaces) }, 0);
    let mut current = interfaces;
    let mut address = None;
    // The list and its socket addresses remain valid until freeifaddrs.
    // SAFETY: A non-null current pointer comes from the live getifaddrs list.
    while let Some(entry) = unsafe { current.as_ref() } {
        // SAFETY: An address is nullable and any non-null address is valid until the list is freed.
        if let Some(raw) = unsafe { entry.ifa_addr.as_ref() } {
            if raw.sa_family as i32 == libc::AF_INET6 {
                // SAFETY: AF_INET6 identifies a full sockaddr_in6 allocated by getifaddrs.
                let raw = unsafe { &*entry.ifa_addr.cast::<libc::sockaddr_in6>() };
                let ip = Ipv6Addr::from(raw.sin6_addr.s6_addr);
                if ip.is_unicast_link_local() && entry.ifa_flags & libc::IFF_UP as u32 != 0 {
                    // SAFETY: ifa_name points to the NUL-terminated name owned by this live list
                    // entry.
                    let scope = unsafe { libc::if_nametoindex(entry.ifa_name) };
                    if scope != 0 {
                        address = Some(SocketAddrV6::new(ip, 0, 0, scope));
                        break;
                    }
                }
            }
        }
        current = entry.ifa_next;
    }
    if !interfaces.is_null() {
        // SAFETY: The non-null list came from the successful getifaddrs call and is freed exactly
        // once.
        unsafe { libc::freeifaddrs(interfaces) };
    }
    let Some(address) = address else {
        eprintln!("Skipping scoped MCP HTTP: no IPv6 link-local address");
        return;
    };
    let listener = tokio::net::TcpListener::bind(address).await.unwrap();
    let destination = SocketAddrV6::new(
        *address.ip(),
        listener.local_addr().unwrap().port(),
        0,
        address.scope_id(),
    );
    #[cfg(target_os = "macos")]
    {
        // A bound link-local address can complete connect without delivering a
        // connection to the listener on macOS. Check the local fixture before
        // exercising the HTTP connector so that failure is attributable.
        let direct = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::try_join!(
                tokio::net::TcpStream::connect(destination),
                listener.accept()
            )
        })
        .await;
        if !matches!(direct, Ok(Ok(_))) {
            eprintln!(
                "Skipping scoped MCP HTTP: macOS did not accept the direct link-local TCP probe"
            );
            return;
        }
    }
    let (mut server, fixture, task) =
        http_fixture_at("legacy-2025-06-18", listener, "mcp.invalid").await;
    let ServerTransport::Http(http) = &mut server.transport else {
        unreachable!()
    };
    // Some platforms omit the scope when reporting the bound address.
    http.addresses = vec![destination.into()];
    let (result, _) = isolated(&dummy_host(), server).await;
    result.unwrap();
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    task.abort();
}

#[tokio::test]
async fn http_mcp_discovery_bounds_initialize_and_tools_list() {
    async fn assert_deadline(mode: &'static str) {
        let (server, fixture, task) = http_fixture(mode).await;
        let mut session = start(server).unwrap();
        let host = dummy_host();
        let error = tokio::time::timeout(MCP_DISCOVERY_TIMEOUT + Duration::from_secs(3), async {
            session
                .initialize(host.clone(), &identity(), &host.control)
                .await?;
            session
                .list_tools(host.as_ref(), &identity(), &host.control)
                .await
        })
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.code, "TIMEOUT");
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        let expected_method = if mode == "initialize-stall" {
            "initialize"
        } else {
            "tools/list"
        };
        assert!(fixture.requests.lock().await.iter().any(|body| {
            serde_json::from_str::<serde_json::Value>(body).unwrap()["method"] == expected_method
        }));
        let _ = session.shutdown(false).await;
        task.abort();
    }
    tokio::join!(
        assert_deadline("initialize-stall"),
        assert_deadline("list-stall")
    );
}

#[cfg(any(target_os = "linux", all(target_os = "macos", target_arch = "aarch64")))]
#[tokio::test]
async fn stdio_mcp_bounds_initialize_and_tools_list() {
    async fn assert_deadline(respond_to_initialize: bool) {
        let root = tempfile::tempdir().unwrap();
        let script = r#"
IFS= read -r initialize
if [ "$1" = list ]; then
    printf '%s\n' '{"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2025-11-25"}}'
    IFS= read -r initialized
    IFS= read -r list
fi
# Keep stdout open until the host closes stdin.
IFS= read -r shutdown
"#;
        let server = CapturedServer {
            document_name: "document-server".into(),
            capture_digest: "capture".into(),
            protocol: Protocol::Legacy,
            transport: ServerTransport::Stdio(StdioServer {
                secret_values: Vec::new(),
                program: "/bin/sh".into(),
                arguments: vec![
                    "-c".into(),
                    script.into(),
                    "mcp-test".into(),
                    if respond_to_initialize {
                        "list"
                    } else {
                        "initialize"
                    }
                    .into(),
                ],
                #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
                grant: grant(root.path()),
                #[cfg(target_os = "linux")]
                grant: crate::agsdl_host_calls::CommandGrant {
                    workspace: root.path().canonicalize().unwrap(),
                    environment: Default::default(),
                    sandbox:
                        crate::agsdl_host_confinement::SandboxPolicy::from_authorized_ceilings(
                            "mcp-timeout-fixture".into(),
                            &[Default::default()],
                        )
                        .unwrap(),
                },
            }),
        };
        let mut session = start_test_stdio(server).unwrap();
        let host = dummy_host();
        let identity = identity();
        let result = tokio::time::timeout(MCP_DISCOVERY_TIMEOUT + Duration::from_secs(3), async {
            session
                .initialize(host.clone(), &identity, &host.control)
                .await?;
            session
                .list_tools(host.as_ref(), &identity, &host.control)
                .await
        })
        .await;
        let (evidence, cleanup) = session.shutdown(false).await;
        assert!(cleanup.is_none(), "{cleanup:?}");
        assert!(matches!(
            evidence,
            PhysicalEvidence::Local {
                leader_reaped: true,
                tree_termination_succeeded: true,
                streams_joined: true,
                ..
            }
        ));
        let error = result.expect("stdio deadline elapsed").unwrap_err();
        assert_eq!(error.code, "TIMEOUT");
        let expected = if respond_to_initialize {
            "MCP tool discovery timed out"
        } else {
            "MCP initialization timed out"
        };
        assert_eq!(error.detail, expected);
    }
    tokio::join!(assert_deadline(false), assert_deadline(true));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn stdio_mcp_times_out_human_answer_when_peer_stops_reading() {
    stdio_mcp_times_out_reply_when_peer_stops_reading(true).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn stdio_mcp_times_out_ping_reply_when_peer_stops_reading() {
    stdio_mcp_times_out_reply_when_peer_stops_reading(false).await;
}

#[cfg(target_os = "linux")]
async fn initialized_ping_session(root: &std::path::Path) -> Session {
    let script = r#"
IFS= read -r initialize
printf '%s\n' '{"jsonrpc":"2.0","id":"ping","method":"ping"}'
IFS= read -r pong
printf '%s\n' '{"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2025-11-25"}}'
IFS= read -r initialized
exec /bin/sleep 60
"#;
    let server = CapturedServer {
        document_name: "document-server".into(),
        capture_digest: "capture".into(),
        protocol: Protocol::Legacy,
        transport: ServerTransport::Stdio(StdioServer {
            program: "/bin/sh".into(),
            arguments: vec!["-c".into(), script.into()],
            secret_values: Vec::new(),
            grant: CommandGrant {
                workspace: root.canonicalize().unwrap(),
                environment: Default::default(),
                sandbox: crate::agsdl_host_confinement::SandboxPolicy::from_authorized_ceilings(
                    "mcp-stdio-ping-fixture".into(),
                    &[Default::default()],
                )
                .unwrap(),
            },
        }),
    };
    let mut session = start_test_stdio(server).unwrap();
    let host = Arc::new(TestHost::new(None));
    tokio::time::timeout(Duration::from_secs(10), async {
        session
            .initialize(host.clone(), &identity(), &host.control)
            .await
    })
    .await
    .expect("initialization did not finish")
    .unwrap();
    session
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn stdio_ping_during_initialization_does_not_mark_a_tool_in_flight() {
    let root = tempfile::tempdir().unwrap();
    let session = initialized_ping_session(root.path()).await;
    // An automatic ping reply is not a tool dispatch.
    assert!(!session.tool_in_flight());
    let (_evidence, cleanup) = session.shutdown(false).await;
    assert!(cleanup.is_none(), "{cleanup:?}");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn failed_mcp_stderr_drain_leaves_cleanup_uncertain() {
    let root = tempfile::tempdir().unwrap();
    let mut session = initialized_ping_session(root.path()).await;
    let Wire::Stdio { stderr, .. } = &mut session.wire else {
        unreachable!()
    };
    let real_drain = std::mem::replace(
        stderr,
        tokio::spawn(async { Err(std::io::Error::other("private server detail")) }),
    );
    let (evidence, cleanup) = session.shutdown(false).await;
    real_drain.await.unwrap().unwrap();
    let error = cleanup.unwrap();
    assert_eq!(error.code, "UNCERTAIN");
    assert!(error.detail.contains("stderr"));
    assert!(!error.detail.contains("private server detail"));
    assert!(matches!(
        evidence,
        PhysicalEvidence::Local {
            leader_reaped: true,
            tree_termination_succeeded: true,
            streams_joined: false,
            ..
        }
    ));
}

#[cfg(target_os = "linux")]
async fn stdio_mcp_times_out_reply_when_peer_stops_reading(human: bool) {
    use std::os::fd::AsRawFd;

    let root = tempfile::tempdir().unwrap();
    let script = r#"
IFS= read -r initialize
printf '%s\n' '{"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2025-11-25"}}'
IFS= read -r initialized
IFS= read -r call
if [ "$1" = human ]; then
    printf '%s\n' '{"jsonrpc":"2.0","id":"ask","method":"elicitation/create","params":{"message":"Continue?","requestedSchema":{"type":"object"}}}'
else
    printf '%s\n' '{"jsonrpc":"2.0","method":"ready"}'
    printf '%s\n' '{"jsonrpc":"2.0","id":"ping","method":"ping"}'
    printf '%s\n' '{"jsonrpc":"2.0","id":"2","result":{"content":[]}}'
fi
exec /bin/sleep 60
"#;
    let server = CapturedServer {
        document_name: "document-server".into(),
        capture_digest: "capture".into(),
        protocol: Protocol::Legacy,
        transport: ServerTransport::Stdio(StdioServer {
            program: "/bin/sh".into(),
            arguments: vec![
                "-c".into(),
                script.into(),
                "mcp-test".into(),
                if human { "human" } else { "ping" }.into(),
            ],
            secret_values: Vec::new(),
            grant: CommandGrant {
                workspace: root.path().canonicalize().unwrap(),
                environment: Default::default(),
                sandbox: crate::agsdl_host_confinement::SandboxPolicy::from_authorized_ceilings(
                    "mcp-stdio-reply-fixture".into(),
                    &[Default::default()],
                )
                .unwrap(),
            },
        }),
    };
    let mut session = start_test_stdio(server).unwrap();
    let Wire::Stdio { stdin, .. } = &session.wire else {
        panic!("expected a stdio session");
    };
    // Shrink the pipe so a form answer stalls and a short ping reply stalls
    // once the test fills the pipe. Linux rounds up to at least one page.
    // SAFETY: stdin keeps the test pipe fd live and F_SETPIPE_SZ takes a byte count.
    let capacity = unsafe { libc::fcntl(stdin.as_raw_fd(), libc::F_SETPIPE_SZ, 4096) };
    assert!(capacity > 0);
    let answer_size = (capacity as usize).max(60 * 1024);
    let mut host = TestHost::new(None);
    host.legacy_human_answer =
        serde_json::json!({"action":"accept","content":{"text":"a".repeat(answer_size)}})
            .to_string();
    let host = Arc::new(host);
    let result = tokio::time::timeout(TOOL_HANDOFF_TIMEOUT + Duration::from_secs(3), async {
        let identity = identity();
        session
            .initialize(host.clone(), &identity, &host.control)
            .await?;
        let pending = session
            .dispatch_tool("synthetic", "{}", &host.control, None, None)
            .await?;
        if !human {
            // The ready frame proves the peer consumed tools/call and will
            // leave stdin untouched while receive_rpc handles the ping.
            assert_eq!(
                session.wire.receive().await?.trim_end(),
                r#"{"jsonrpc":"2.0","method":"ready"}"#
            );
            let Wire::Stdio { stdin, .. } = &mut session.wire else {
                unreachable!();
            };
            stdin
                .write_all(&vec![b' '; capacity as usize])
                .await
                .unwrap();
        }
        session
            .finish_tool_call(pending, host.as_ref(), &identity, &host.control)
            .await
    })
    .await;
    assert!(session.tool_in_flight());
    let (evidence, cleanup) = session.shutdown(false).await;
    assert!(cleanup.is_none(), "{cleanup:?}");
    assert!(matches!(
        evidence,
        PhysicalEvidence::Local {
            leader_reaped: true,
            tree_termination_succeeded: true,
            streams_joined: true,
            ..
        }
    ));
    assert_eq!(host.human_open.load(Ordering::SeqCst), usize::from(human));
    let error = result.expect("stdio reply remained blocked").unwrap_err();
    assert_eq!(error.code, "TIMEOUT");
    assert_eq!(error.detail, "MCP request delivery timed out");
    assert_eq!(host.human_closed.load(Ordering::SeqCst), usize::from(human));
    assert_eq!(host.human_delivered.load(Ordering::SeqCst), 0);
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test]
#[ignore = "Real confined stdio MCP process; run outside the agent sandbox"]
async fn darwin_stdio_exact_result_and_legacy_elicitation() {
    let root = tempfile::tempdir().unwrap();
    let script = r#"
IFS= read -r init
printf '%s\n' '{"jsonrpc":"2.0","id":"1","result":{"protocolVersion":"2025-11-25","capabilities":{},"serverInfo":{"name":"fixture","version":"1"}}}'
IFS= read -r initialized
IFS= read -r call
case "$call" in *9007199254740993*) ;; *) exit 9;; esac
printf '%s\n' '{"jsonrpc":"2.0","id":"ask","method":"elicitation/create","params":{"message":"Continue?","requestedSchema":{"type":"object"}}}'
IFS= read -r answer
case "$answer" in *decline*) ;; *) exit 10;; esac
printf '%s\n' '{"jsonrpc":"2.0","id":"2","result":{"structuredContent":{"n":9007199254740993,"e":1e999999},"content":[],"isError":true}}'
"#;
    let server = CapturedServer {
        document_name: "document-server".into(),
        capture_digest: "capture".into(),
        protocol: Protocol::Legacy,
        transport: ServerTransport::Stdio(StdioServer {
            secret_values: Vec::new(),
            program: "/bin/sh".into(),
            arguments: vec!["-c".into(), script.into()],
            grant: grant(root.path()),
        }),
    };
    let host = dummy_host();
    let (result, _) = isolated(&host, server).await;
    let receipt = result.unwrap();
    assert!(receipt.is_error);
    assert_eq!(
        receipt.structured_content_json.unwrap(),
        "{\"n\":9007199254740993,\"e\":1e999999}"
    );
    assert_eq!(host.human_closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn literal_endpoint_must_match_every_captured_address_and_port() {
    fn server(url: &str, addresses: &[&str]) -> CapturedServer {
        CapturedServer {
            document_name: "document-server".into(),
            capture_digest: "native-capture".into(),
            protocol: Protocol::Legacy,
            transport: ServerTransport::Http(HttpServer {
                test_root: None,
                secret_values: Vec::new(),
                url: url.parse().unwrap(),
                addresses: addresses
                    .iter()
                    .map(|address| address.parse().unwrap())
                    .collect(),
                headers: Default::default(),
                tool_schema: Some(("synthetic".into(), "{}".into())),
            }),
        }
    }
    assert!(start(server("http://127.0.0.1:3000/mcp", &["127.0.0.1:3000"])).is_ok());
    assert!(start(server("http://127.0.0.1:3000/mcp", &["127.0.0.2:3000"])).is_err());
    assert!(start(server("http://127.0.0.1:3000/mcp", &["127.0.0.1:3001"])).is_err());
    assert!(start(server(
        "http://127.0.0.1:3000/mcp",
        &["127.0.0.1:3000", "127.0.0.2:3000"]
    ))
    .is_err());
    assert!(start(server("http://[::1]:3000/mcp", &["[::1]:3000"])).is_ok());
}

#[test]
fn annotated_parameter_headers_are_bound_to_schema_and_exact_nested_path() {
    let schema = r#"{"type":"object","properties":{"nested":{"type":"object","properties":{"region":{"type":"string","x-mcp-header":"Region"}}},"flag":{"type":"boolean","x-mcp-header":"Flag"},"number":{"type":"integer","x-mcp-header":"Count"}}}"#;
    let headers = parameter_headers(
        schema,
        r#"{"nested":{"region":"été"},"flag":true,"number":9007199254740991}"#,
    )
    .unwrap();
    assert_eq!(headers["mcp-param-region"], "=?base64?w6l0w6k=?=");
    assert_eq!(headers["mcp-param-flag"], "true");
    assert_eq!(headers["mcp-param-count"], "9007199254740991");
    assert!(parameter_headers(schema, r#"{"number":9007199254740992}"#).is_err());
    assert!(parameter_headers(r#"{"properties":{"a":{"type":"string","x-mcp-header":"A"},"b":{"type":"string","x-mcp-header":"a"}}}"#, "{}").is_err());
    assert!(parameter_headers(r#"{"items":{"type":"string","x-mcp-header":"A"}}"#, "{}").is_err());
}

#[tokio::test]
async fn product_mcp_dispatch_stays_closed_before_fence() {
    let (server, fixture, task) = http_fixture("json").await;
    let host = Arc::new(TestHost::new(LaunchGrant::Mcp(Box::new(server))));
    let completion = execute(host, request()).await.unwrap();
    assert_eq!(completion.failure.unwrap().code, "HOST_CAPABILITY");
    assert!(matches!(completion.evidence, PhysicalEvidence::NotStarted));
    assert!(fixture.requests.lock().await.is_empty());
    task.abort();
}

#[tokio::test]
async fn modern_push_is_rejected_before_human_or_response_post() {
    let (server, fixture, task) = http_fixture("modern-push").await;
    let host = dummy_host();
    let (result, evidence) = isolated(&host, server).await;
    assert!(result.is_err());
    assert_eq!(host.human_open.load(Ordering::SeqCst), 0);
    assert_eq!(host.human_closed.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.requests.lock().await.len(), 2);
    assert!(matches!(
        evidence,
        PhysicalEvidence::Remote {
            termination_proven: false,
            ..
        }
    ));
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn legacy_get_request_is_answered_before_post_response_headers() {
    let (server, fixture, task) = http_fixture("get-blocking").await;
    let host = dummy_host();
    let (result, evidence) =
        tokio::time::timeout(std::time::Duration::from_secs(5), isolated(&host, server))
            .await
            .unwrap();
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(host.human_open.load(Ordering::SeqCst), 1);
    assert_eq!(host.human_closed.load(Ordering::SeqCst), 1);
    assert!(matches!(
        evidence,
        PhysicalEvidence::Remote {
            termination_proven: false,
            ..
        }
    ));
    task.abort();
    let _ = task.await;
}

fn policy_admission(policy: Arc<tokio::sync::RwLock<bool>>) -> ToolAdmission {
    Arc::new(move |_| {
        let policy = policy.clone();
        Box::pin(async move {
            let lease = policy.read_owned().await;
            if !*lease {
                return Err(CallError::new("PERMISSION", "Policy revoked"));
            }
            Ok(Box::new(lease) as Box<dyn Send>)
        })
    })
}

#[tokio::test]
async fn legacy_human_answer_requires_live_policy_on_both_streams() {
    for mode in ["sse", "get-blocking"] {
        let (server, fixture, task) = http_fixture(mode).await;
        let mut host = TestHost::new(None);
        let answer_ready = Arc::new(tokio::sync::Notify::new());
        host.human_answer_ready = Some(answer_ready.clone());
        let host = Arc::new(host);
        let policy = Arc::new(tokio::sync::RwLock::new(true));
        let mut session = start(server).unwrap();
        session.set_tool_admission(policy_admission(policy.clone()));
        let running = {
            let host = host.clone();
            tokio::spawn(async move {
                let result = session
                    .call(
                        "synthetic",
                        r#"{"n":9007199254740993}"#,
                        host.clone(),
                        &identity(),
                        &host.control,
                    )
                    .await;
                let in_flight = session.tool_in_flight();
                session.shutdown(result.is_ok()).await;
                (result, in_flight)
            })
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            while host.human_open.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            *policy.write().await = false;
        })
        .await
        .expect("human request opened and policy writer acquired the lease");
        answer_ready.notify_one();
        let (result, in_flight) = tokio::time::timeout(Duration::from_secs(1), running)
            .await
            .expect("revocation must interrupt even a pending tool response")
            .unwrap();
        assert_eq!(result.unwrap_err().code, "PERMISSION", "{mode}");
        assert!(in_flight, "{mode}");
        assert_eq!(host.human_closed.load(Ordering::SeqCst), 1, "{mode}");
        assert_eq!(host.human_delivered.load(Ordering::SeqCst), 0, "{mode}");
        assert!(
            !fixture
                .requests
                .lock()
                .await
                .iter()
                .any(|r| r.contains(r#""action":"decline""#)),
            "{mode}"
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 1, "{mode}");
        task.abort();
    }
}

#[tokio::test]
async fn busy_policy_writer_does_not_block_stop_or_either_budget() {
    for code in ["STOPPED", "TIMEOUT", TOOL_BUDGET_EXPIRED] {
        let (server, fixture, task) = http_fixture("json").await;
        let host = dummy_host();
        let identity = identity();
        let mut session = start(server).unwrap();
        session
            .initialize(host.clone(), &identity, &host.control)
            .await
            .unwrap();
        let policy = Arc::new(tokio::sync::RwLock::new(true));
        let _writer = policy.clone().write_owned().await;
        let started = Arc::new(tokio::sync::Notify::new());
        let admit = policy_admission(policy);
        session.set_tool_admission(Arc::new({
            let started = started.clone();
            move |identity| {
                started.notify_one();
                admit(identity)
            }
        }));
        let budget =
            (code == TOOL_BUDGET_EXPIRED).then(|| Instant::now() + Duration::from_millis(50));
        let delivery = session.dispatch_tool(
            "synthetic",
            r#"{"n":9007199254740993}"#,
            &host.control,
            budget,
            None,
        );
        let cancel = async {
            started.notified().await;
            match code {
                "STOPPED" => host.control.stop.cancel(),
                "TIMEOUT" => host.control.machine_timeout.cancel(),
                _ => {}
            }
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(delivery, cancel)
        })
        .await
        .expect("delivery must exit while the writer still holds the lock");
        assert_eq!(result.err().expect("delivery was blocked").code, code);
        assert!(!session.tool_in_flight());
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        session.shutdown(false).await;
        task.abort();
    }
}

#[tokio::test]
async fn http_intent_wait_has_its_own_deadline_and_respects_the_tool_budget() {
    for authored_budget in [None, Some(Duration::from_secs(2))] {
        let (server, fixture, task) = http_fixture("json").await;
        let host = dummy_host();
        let identity = identity();
        let mut session = start(server).unwrap();
        session
            .initialize(host.clone(), &identity, &host.control)
            .await
            .unwrap();
        tokio::time::pause();
        let budget = authored_budget.map(|duration| Instant::now() + duration);
        let intent = PrepareHttpHandoff {
            deadline: Instant::now() + crate::sqlite::BUSY_TIMEOUT,
            record: Box::pin(async {
                tokio::time::sleep(TOOL_HANDOFF_TIMEOUT + Duration::from_secs(1)).await;
                tokio::time::resume();
                Ok(())
            }),
        };
        let result = session
            .dispatch_tool(
                "synthetic",
                r#"{"n":9007199254740993}"#,
                &host.control,
                budget,
                Some(intent),
            )
            .await;
        if budget.is_some() {
            tokio::time::resume();
            assert_eq!(result.err().unwrap().code, TOOL_BUDGET_EXPIRED);
            assert!(!session.tool_in_flight());
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);
        } else {
            session
                .finish_tool_call(result.unwrap(), host.as_ref(), &identity, &host.control)
                .await
                .unwrap();
            assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
        }
        session.shutdown(false).await;
        task.abort();
    }
}

#[tokio::test]
async fn policy_lease_is_released_before_http_response_headers() {
    for mode in ["call-stall", "answer-stall"] {
        let (server, fixture, task) = http_fixture(mode).await;
        let host = dummy_host();
        let policy = Arc::new(tokio::sync::RwLock::new(true));
        let mut session = start(server).unwrap();
        session.set_tool_admission(policy_admission(policy.clone()));
        let identity = identity();
        let running = session.call(
            "synthetic",
            r#"{"n":9007199254740993}"#,
            host.clone(),
            &identity,
            &host.control,
        );
        let writer = async {
            if mode == "call-stall" {
                fixture.call_seen.notified().await;
            } else {
                fixture.answer_seen.notified().await;
            }
            let _writer = policy.write().await;
            fixture.release_response.notify_one();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(running, writer)
        })
        .await
        .expect("policy writer must proceed before the server responds");
        assert!(result.is_ok(), "{mode}: {result:?}");
        session.shutdown(true).await;
        task.abort();
    }
}

#[tokio::test]
async fn sse_retry_from_the_wire_is_capped() {
    let (server, fixture, task) = http_fixture("resume-large-retry").await;
    let mut session = start(server).unwrap();
    let cap = Duration::from_millis(60);
    session.set_sse_retry_cap_ms(std::num::NonZeroU64::new(60).unwrap());
    let host = dummy_host();
    let control = Control {
        stop: CancellationToken::new(),
        machine_timeout: CancellationToken::new(),
    };
    session
        .initialize(host.clone(), &identity(), &control)
        .await
        .unwrap();
    let pending = session
        .dispatch_tool("echo", r#"{"n":9007199254740993}"#, &control, None, None)
        .await
        .unwrap();
    let Wire::Http(http) = &mut session.wire else {
        unreachable!()
    };
    http.receive_post(pending.response.unwrap(), &control)
        .await
        .unwrap();
    let body = http.responses.front_mut().unwrap();
    assert!(body.next(true).await.unwrap().is_none());
    assert_eq!(body.retry_ms, 30_000);
    let before_resume = tokio::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(3), session.wire.receive())
        .await
        .expect("resumption must use the configured cap")
        .unwrap();
    assert!(result.contains("resumed"));
    assert!(before_resume.elapsed() >= cap);
    assert_eq!(resume_count(&fixture).await, 1);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    task.abort();
}

#[tokio::test]
async fn post_sse_resume_stops_after_three_attempts_without_progress() {
    let (server, fixture, task) = http_fixture("resume-stall").await;
    let (result, _) = tokio::time::timeout(Duration::from_secs(5), isolated(&dummy_host(), server))
        .await
        .expect("POST resumption must end before the call budget");
    assert_eq!(result.unwrap_err().code, "UNCERTAIN");
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(resume_count(&fixture).await, 3);
    task.abort();
}

#[tokio::test]
async fn exhausted_get_listener_leaves_the_post_result_available() {
    let (server, fixture, task) = http_fixture("get-resume-stall").await;
    let mut session = start(server).unwrap();
    let host = dummy_host();
    let identity = identity();
    let control = &host.control;
    session
        .initialize(host.clone(), &identity, control)
        .await
        .unwrap();
    let Wire::Http(http) = &mut session.wire else {
        unreachable!("HTTP fixture");
    };
    let listener = http.listener.take().unwrap();
    let pending = session
        .dispatch_tool(
            "synthetic",
            r#"{"n":9007199254740993}"#,
            control,
            None,
            None,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), listener)
        .await
        .expect("GET resumption must end before the POST result")
        .unwrap();
    assert_eq!(resume_count(&fixture).await, 3);
    fixture.release_response.notify_one();
    let result = session
        .finish_tool_call(pending, host.as_ref(), &identity, control)
        .await;
    let (_, cleanup) = session.shutdown(result.is_ok()).await;
    task.abort();
    assert!(cleanup.is_none(), "{cleanup:?}");
    assert_eq!(result.unwrap().text, "complete");
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

async fn resume_count(fixture: &HttpFixture) -> usize {
    fixture
        .requests
        .lock()
        .await
        .iter()
        .filter(|r| *r == "GET resume")
        .count()
}

#[tokio::test]
async fn rejected_modern_continuation_does_not_acknowledge_delivery() {
    let (server, fixture, task) = http_fixture("modern-rejected-input").await;
    let host = dummy_host();
    let (result, _) = isolated(&host, server).await;
    assert!(result.is_err());
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 2);
    assert_eq!(host.human_closed.load(Ordering::SeqCst), 1);
    assert_eq!(host.human_delivered.load(Ordering::SeqCst), 0);
    task.abort();
}

#[tokio::test]
async fn malformed_modern_continuation_results_do_not_acknowledge_delivery() {
    for mode in [
        "modern-null-input",
        "modern-invalid-complete",
        "modern-untyped-block",
        "modern-invalid-next",
    ] {
        let (server, fixture, task) = http_fixture(mode).await;
        let host = dummy_host();
        let (result, evidence) = isolated(&host, server).await;
        assert!(result.is_err(), "{mode}");
        assert_eq!(fixture.calls.load(Ordering::SeqCst), 2, "{mode}");
        assert_eq!(host.human_closed.load(Ordering::SeqCst), 1, "{mode}");
        assert_eq!(host.human_delivered.load(Ordering::SeqCst), 0, "{mode}");
        assert!(
            matches!(
                evidence,
                PhysicalEvidence::Remote {
                    response_received: false,
                    termination_proven: false
                }
            ),
            "{mode}"
        );
        task.abort();
    }
}

#[tokio::test]
async fn rejected_human_response_does_not_acknowledge_delivery() {
    let (server, _, task) = http_fixture("rejected-human-response").await;
    let host = dummy_host();
    let (result, _) = isolated(&host, server).await;
    assert!(result.is_err());
    assert_eq!(host.human_closed.load(Ordering::SeqCst), 1);
    assert_eq!(host.human_delivered.load(Ordering::SeqCst), 0);
    task.abort();
}

#[tokio::test]
async fn stop_during_legacy_get_human_closes_request_without_call_replay() {
    let (server, fixture, task) = http_fixture("get-blocking").await;
    let dummy = CapturedServer {
        document_name: "unused".into(),
        capture_digest: "unused".into(),
        protocol: Protocol::Legacy,
        transport: ServerTransport::Http(HttpServer {
            test_root: None,
            secret_values: Vec::new(),
            url: "http://127.0.0.1:1/mcp".parse().unwrap(),
            addresses: vec!["127.0.0.1:1".parse().unwrap()],
            headers: Default::default(),
            tool_schema: None,
        }),
    };
    let mut host = TestHost::new(LaunchGrant::Mcp(Box::new(dummy)));
    host.human_delay = std::time::Duration::from_secs(30);
    let host = Arc::new(host);
    let running = {
        let host = host.clone();
        tokio::spawn(async move { isolated(&host, server).await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while host.human_open.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    host.control.stop.cancel();
    let (result, evidence) = tokio::time::timeout(std::time::Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_err());
    assert_eq!(host.human_closed.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        evidence,
        PhysicalEvidence::Remote {
            termination_proven: false,
            ..
        }
    ));
    task.abort();
    let _ = task.await;
}

#[test]
fn secret_echoes_in_raw_and_decoded_structured_values_are_refused() {
    let secrets = vec!["secret-marker".to_owned()];
    assert!(reject_secret_echo(r#"{"value":"secret-marker"}"#, &secrets).is_err());
    assert!(reject_secret_echo(r#"{"value":"secret\u002dmarker"}"#, &secrets).is_err());
    assert!(reject_secret_echo(r#"{"secret\u002dmarker":true}"#, &secrets).is_err());
    assert!(reject_secret_echo(r#"{"value":"normal response"}"#, &secrets).is_ok());
}
