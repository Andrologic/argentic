//! One HTTP/1 egress proxy per shell invocation or MCP session. The sandbox never receives
//! a socket connected to an upstream server or access to the host resolver.
mod clock;
mod tls;

use clock::Clock;

use super::super::{Approval, ApprovalSource, DispatchAction, Registry};
use super::ShellNetwork;
use crate::{
    policy::{normalize_network_host, Action, Effect, Policy, Zone},
    providers::ToolCall,
};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use http::uri::Authority;
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full};
use hyper::{
    body::{Body, Bytes, Incoming},
    header::{self, HeaderMap, HeaderValue},
    service::service_fn,
    Method, Request, Response, StatusCode, Uri,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::{
    borrow::Cow,
    collections::HashMap,
    future::Future,
    io::{self, Read},
    net::{IpAddr, SocketAddr},
    os::fd::AsFd,
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex as StdMutex,
    },
    task::{Context, Poll},
    time::Duration,
};
use tls::Intercept;
use tokio::{
    io::{unix::AsyncFd, AsyncRead, AsyncWrite, Interest, ReadBuf, Ready},
    net::{lookup_host, TcpStream},
    sync::{mpsc, watch, Mutex},
    task::{JoinHandle, JoinSet},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

const MAX_CONNECTIONS: usize = 128;
const MAX_CONCURRENT: usize = 16;
const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_CONNECTION_TIME: Duration = Duration::from_secs(120);
const MAX_DIAL_TIME: Duration = Duration::from_secs(10);
const TUNNEL_POLICY_INTERVAL: Duration = Duration::from_millis(250);
const MAX_HEADER_BYTES: usize = 32 * 1024;
const PROXY_ENV: &[&str] = &[
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
];

#[cfg(target_os = "linux")]
type Listener = tokio::net::UnixListener;
#[cfg(target_os = "macos")]
type Listener = tokio::net::TcpListener;

pub(super) struct Proxy {
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
    #[cfg(target_os = "macos")]
    pub(super) port: u16,
    url: String,
    #[cfg(target_os = "linux")]
    pub(super) socket: std::path::PathBuf,
    pub(super) ca_bundle: Option<PathBuf>,
    pub(super) clock: Arc<Clock>,
    join_on_drop: bool,
    #[cfg(target_os = "linux")]
    context: Arc<Egress>,
    _directory: tempfile::TempDir,
}

#[derive(Clone)]
enum Admission {
    Shell {
        command: String,
        approved_by: Option<ApprovalSource>,
    },
    #[cfg(target_os = "linux")]
    Mcp {
        policy: super::mcp::LivePolicy,
        active: Arc<StdMutex<std::sync::Weak<Egress>>>,
    },
}

#[cfg(target_os = "linux")]
pub struct ToolNetwork {
    context: Arc<Egress>,
}

#[cfg(target_os = "linux")]
impl ToolNetwork {
    pub fn exhausted(&self) -> CancellationToken {
        self.context.exhausted.clone().unwrap_or_default()
    }
}

#[cfg(target_os = "linux")]
impl Drop for ToolNetwork {
    fn drop(&mut self) {
        self.context.cancel.cancel();
    }
}

struct NetworkLease {
    policies: Vec<Policy>,
    _guard: Box<dyn Send + Sync>,
}

impl Proxy {
    pub(super) fn start(
        registry: Arc<Registry>,
        command: String,
        approved_by: Option<ApprovalSource>,
        call: ToolCall,
        cancel: &CancellationToken,
    ) -> io::Result<Self> {
        Self::open(
            registry,
            Admission::Shell {
                command,
                approved_by,
            },
            Some(call),
            cancel,
        )
    }

    #[cfg(target_os = "linux")]
    pub(super) fn mcp(
        registry: Arc<Registry>,
        policy: super::mcp::LivePolicy,
        cancel: &CancellationToken,
    ) -> io::Result<Self> {
        Self::open(
            registry,
            Admission::Mcp {
                policy,
                active: Default::default(),
            },
            None,
            cancel,
        )
    }

    #[cfg(target_os = "linux")]
    pub(super) fn begin_tool(&self, call: &ToolCall) -> Option<ToolNetwork> {
        self.context.begin_tool(call)
    }

    fn open(
        registry: Arc<Registry>,
        admission: Admission,
        call: Option<ToolCall>,
        cancel: &CancellationToken,
    ) -> io::Result<Self> {
        // The random credential binds connections (including local TCP on
        // macOS) to this invocation. It is never forwarded upstream.
        let mut nonce = [0; 24];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut nonce)?;
        let password = URL_SAFE_NO_PAD.encode(nonce);
        let auth = format!("Basic {}", STANDARD.encode(format!("argentic:{password}")));
        let directory = tempfile::tempdir_in("/tmp")?;
        let ca_bundle = (registry.shell_network == ShellNetwork::Intercept)
            .then(|| {
                directory
                    .path()
                    .canonicalize()
                    .map(|path| path.join("ca.pem"))
            })
            .transpose()?;
        let tls = ca_bundle
            .as_deref()
            .map(Intercept::new)
            .transpose()?
            .map(Arc::new);
        #[cfg(target_os = "linux")]
        let (listener, socket, port) = {
            let socket = directory.path().join("proxy.sock");
            let listener = std::os::unix::net::UnixListener::bind(&socket)?;
            listener.set_nonblocking(true)?;
            (
                Listener::from_std(listener)?,
                socket,
                super::linux::RELAY_PORT,
            )
        };
        #[cfg(target_os = "macos")]
        let (listener, port) = {
            let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
            listener.set_nonblocking(true)?;
            let port = listener.local_addr()?.port();
            (Listener::from_std(listener)?, port)
        };
        let url = format!("http://argentic:{password}@127.0.0.1:{port}");
        let cancel = cancel.child_token();
        let clock = Arc::new(Clock::new());
        let join_on_drop = matches!(admission, Admission::Shell { .. });
        let context = Arc::new(Egress {
            registry,
            admission,
            call,
            cancel: cancel.clone(),
            auth,
            host_tcp_port: cfg!(target_os = "macos").then_some(port),
            connections: Arc::new(AtomicUsize::new(MAX_CONNECTIONS)),
            bytes: Arc::new(StdMutex::new(MAX_BYTES)),
            exhausted: None,
            approvals: Arc::new(Mutex::new(NetworkApprovals::default())),
            clock: clock.clone(),
            tls,
            tunnel_policy: watch::Sender::new(Ok(Vec::new())),
            tasks: TaskTracker::new(),
        });
        let task = tokio::spawn(accept(listener, context.clone()));
        Ok(Self {
            cancel,
            task: Some(task),
            #[cfg(target_os = "macos")]
            port,
            url,
            #[cfg(target_os = "linux")]
            socket,
            ca_bundle,
            clock,
            join_on_drop,
            #[cfg(target_os = "linux")]
            context,
            _directory: directory,
        })
    }

    pub(super) fn join(&mut self) -> io::Result<()> {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            tokio::runtime::Handle::current().block_on(task)?;
        }
        Ok(())
    }

    pub(super) fn env(&self) -> impl Iterator<Item = (&str, &str)> {
        PROXY_ENV
            .iter()
            .map(|&key| (key, self.url.as_str()))
            .chain([("no_proxy", ""), ("NO_PROXY", "")])
            .chain(self.ca_bundle.iter().flat_map(|path| {
                #[cfg(target_os = "macos")]
                let bundle = path.to_str().unwrap_or_default();
                #[cfg(target_os = "linux")]
                let bundle = {
                    let _ = path;
                    "/run/argentic-ca.pem"
                };
                [
                    "SSL_CERT_FILE",
                    "REQUESTS_CA_BUNDLE",
                    "NODE_EXTRA_CA_CERTS",
                    "CURL_CA_BUNDLE",
                    "GIT_SSL_CAINFO",
                ]
                .map(|key| (key, bundle))
            }))
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        if self.join_on_drop {
            // The shell worker runs on the blocking pool.
            let _ = self.join();
        } else {
            // Explicit MCP shutdown joins on the blocking pool. On an
            // abandoned startup, cancellation also drains broker activity.
            self.cancel.cancel();
        }
    }
}

#[derive(Clone)]
struct Egress {
    registry: Arc<Registry>,
    admission: Admission,
    call: Option<ToolCall>,
    cancel: CancellationToken,
    auth: String,
    host_tcp_port: Option<u16>,
    connections: Arc<AtomicUsize>,
    bytes: Arc<StdMutex<usize>>,
    exhausted: Option<CancellationToken>,
    approvals: Arc<Mutex<NetworkApprovals>>,
    clock: Arc<Clock>,
    tls: Option<Arc<Intercept>>,
    tunnel_policy: watch::Sender<Result<Vec<Policy>, Failure>>,
    tasks: TaskTracker,
}

#[derive(Default)]
struct NetworkApprovals {
    decisions: HashMap<String, Option<ApprovalSource>>,
    requests: usize,
}

async fn accept(listener: Listener, context: Arc<Egress>) {
    let mut jobs = JoinSet::new();
    // Drop any pending admission refresh before waiting for approval cleanup.
    {
        let refresh = context.refresh_tunnel_policy();
        tokio::pin!(refresh);
        while !context.shell_connection_budget_spent() || !jobs.is_empty() {
            tokio::select! {
                biased;
                _ = context.cancel.cancelled() => break,
                _ = &mut refresh, if context.tls.is_none() => break,
                _ = jobs.join_next(), if !jobs.is_empty() => {},
                accepted = listener.accept(), if !context.shell_connection_budget_spent()
                    && jobs.len() < MAX_CONCURRENT => {
                    let Ok((client, _)) = accepted else { break };
                    let Some(context) = context.admit_connection() else { continue };
                    jobs.spawn(async move {
                        let Ok(fd) = client.as_fd().try_clone_to_owned() else {
                            return;
                        };
                        // SAFETY: The duplicate stays open and unchanged while AsyncFd owns it.
                        let Ok(fd) = (unsafe { AsyncFd::register(fd) }) else {
                            return;
                        };
                        let base = context.clock.base_after(MAX_CONNECTION_TIME);
                        tokio::select! {
                            biased;
                            _ = context.cancel.cancelled() => {},
                            _ = context.clock.expire(base) => {},
                            _ = serve(client, context.clone(), disconnected(fd)) => {},
                        }
                    });
                }
            }
        }
    }
    jobs.shutdown().await;
    context.tasks.close();
    context.tasks.wait().await;
}

// Watch the transport independently of Hyper's body backpressure. An EOF
// must withdraw an ask even if the client sent body bytes before disconnecting.
async fn disconnected(fd: AsyncFd<std::os::fd::OwnedFd>) {
    while let Ok(mut ready) = fd.ready(Interest::READABLE).await {
        if ready.ready().is_read_closed() {
            break;
        }
        ready.clear_ready_matching(Ready::READABLE);
    }
}

type ProxyBody = UnsyncBoxBody<Bytes, hyper::Error>;
enum Tunnel {
    Opaque(Target, Dialed),
    Intercept(Target),
}

async fn serve(
    client: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    context: Arc<Egress>,
    disconnect: impl Future<Output = ()> + Send,
) {
    let lifetime = context.cancel.child_token();
    let _on_exit = lifetime.clone().drop_guard();
    let (tunnel, mut tunnel_rx) = mpsc::channel(1);
    let client = Metered {
        io: client,
        context: context.clone(),
    };
    let service = service_fn(|request| {
        let (context, tunnel, lifetime) = (context.clone(), tunnel.clone(), lifetime.clone());
        async move {
            let outcome = context.forward(request, tunnel, lifetime).await;
            Ok::<_, std::convert::Infallible>(
                outcome.unwrap_or_else(|(status, error)| message(status, error)),
            )
        }
    });
    let http = hyper::server::conn::http1::Builder::new()
        .keep_alive(false)
        .max_buf_size(MAX_HEADER_BYTES)
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(5))
        .serve_connection(TokioIo::new(client), service)
        .with_upgrades();
    tokio::pin!(disconnect);
    tokio::select! {
        biased;
        _ = http => {},
        _ = &mut disconnect => return,
    }
    if let Ok((upgrade, tunnel)) = tunnel_rx.try_recv() {
        let Ok(client) = upgrade.await else { return };
        let mut client = TokioIo::new(client);
        match tunnel {
            Tunnel::Opaque(target, mut dialed) => {
                // copy_bidirectional propagates EOF while keeping the return stream open.
                let copy = tokio::io::copy_bidirectional(&mut client, &mut dialed.stream);
                tokio::pin!(copy);
                // The dial checked live policy. Only consume subsequent refreshes.
                let mut policy = context.tunnel_policy.subscribe();
                loop {
                    tokio::select! {
                        biased;
                        _ = lifetime.cancelled() => break,
                        changed = policy.changed() => {
                            if changed.is_err() {
                                break;
                            }
                            let snapshot = policy.borrow_and_update();
                            let Ok(live) = &*snapshot else { break };
                            if !matches!(
                                context.required_approval(
                                    live, &target.host, Some(dialed.address), &dialed.approved,
                                ),
                                Ok(None)
                            ) {
                                break;
                            }
                        }
                        _ = &mut copy => break,
                    }
                }
            }
            Tunnel::Intercept(target) => {
                let intercept = async {
                    let Some(tls) = &context.tls else { return };
                    let Ok(Ok(client)) =
                        tokio::time::timeout(MAX_DIAL_TIME, tls.accept(client, &target.host)).await
                    else {
                        return;
                    };
                    let service = service_fn(|request| {
                        let (context, lifetime) = (context.clone(), lifetime.clone());
                        let target = &target;
                        async move {
                            let outcome = context.forward_tls(request, target, &lifetime).await;
                            Ok::<_, std::convert::Infallible>(
                                outcome.unwrap_or_else(|(status, error)| message(status, error)),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .max_buf_size(MAX_HEADER_BYTES)
                        .timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(5))
                        .serve_connection(TokioIo::new(client), service)
                        .await;
                };
                tokio::select! {
                    _ = intercept => {},
                    _ = disconnect => {},
                }
            }
        }
    }
}

fn message(status: StatusCode, error: &'static str) -> Response<ProxyBody> {
    let mut response = Response::new(
        Full::new(Bytes::from_static(error.as_bytes()))
            .map_err(|never| match never {})
            .boxed_unsync(),
    );
    *response.status_mut() = status;
    response
}

type Failure = (StatusCode, &'static str);
const BAD_TARGET: Failure = (
    StatusCode::BAD_REQUEST,
    "Expected an absolute HTTP URL or CONNECT host:port\n",
);
const DENIED: Failure = (
    StatusCode::FORBIDDEN,
    "Argentic network policy denied this destination\n",
);
const UPSTREAM: Failure = (
    StatusCode::BAD_GATEWAY,
    "Argentic could not reach this destination\n",
);

#[derive(PartialEq, Eq)]
struct Target {
    host: String,
    port: u16,
}

struct Dialed {
    stream: TcpStream,
    address: SocketAddr,
    approved: HashMap<String, ApprovalSource>,
}

impl Target {
    fn new(authority: &Authority, default_port: Option<u16>) -> Result<Self, Failure> {
        if authority.as_str().contains('@') {
            return Err(BAD_TARGET);
        }
        let port = if authority.as_str() == authority.host() {
            default_port
        } else {
            authority.port_u16()
        }
        .filter(|port| *port != 0)
        .ok_or(BAD_TARGET)?;
        let host = destination(authority.host()).ok_or(BAD_TARGET)?;
        Ok(Self { host, port })
    }

    fn host_header(&self) -> Result<HeaderValue, Failure> {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        HeaderValue::from_str(&format!("{host}:{}", self.port)).map_err(|_| BAD_TARGET)
    }
}

impl Egress {
    #[cfg(target_os = "linux")]
    fn begin_tool(self: &Arc<Self>, call: &ToolCall) -> Option<ToolNetwork> {
        let Admission::Mcp { active, .. } = &self.admission else {
            return None;
        };
        let exhausted = CancellationToken::new();
        // Connections retain this call's context. Dropping its guard cancels
        // the connection even when a subsequent call is already active.
        let context = Arc::new(Self {
            call: Some(call.clone()),
            cancel: self.cancel.child_token(),
            connections: Arc::new(AtomicUsize::new(MAX_CONNECTIONS)),
            bytes: Arc::new(StdMutex::new(MAX_BYTES)),
            exhausted: Some(exhausted),
            approvals: Arc::new(Mutex::new(NetworkApprovals::default())),
            clock: Arc::new(Clock::new()),
            ..(**self).clone()
        });
        *active.lock().ok()? = Arc::downgrade(&context);
        Some(ToolNetwork { context })
    }

    fn shell_connection_budget_spent(&self) -> bool {
        matches!(self.admission, Admission::Shell { .. })
            && self.connections.load(Ordering::Relaxed) == 0
    }

    fn admit_connection(self: &Arc<Self>) -> Option<Arc<Self>> {
        let context = match &self.admission {
            Admission::Shell { .. } => self.clone(),
            #[cfg(target_os = "linux")]
            Admission::Mcp { active, .. } => active.lock().ok()?.upgrade()?,
        };
        if context.cancel.is_cancelled() {
            return None;
        }
        if context
            .connections
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_err()
        {
            context.exhaust_budget();
            return None;
        }
        Some(context)
    }

    fn exhaust_budget(&self) {
        if let Some(exhausted) = &self.exhausted {
            exhausted.cancel();
            self.cancel.cancel();
        }
    }

    async fn forward(
        &self,
        mut request: Request<Incoming>,
        tunnel: mpsc::Sender<(hyper::upgrade::OnUpgrade, Tunnel)>,
        lifetime: CancellationToken,
    ) -> Result<Response<ProxyBody>, Failure> {
        if !request
            .headers()
            .get(header::PROXY_AUTHORIZATION)
            .is_some_and(|value| value.as_bytes() == self.auth.as_bytes())
        {
            let mut response = message(
                StatusCode::PROXY_AUTHENTICATION_REQUIRED,
                "Argentic proxy credentials required\n",
            );
            response.headers_mut().insert(
                header::PROXY_AUTHENTICATE,
                HeaderValue::from_static("Basic realm=\"argentic\""),
            );
            return Ok(response);
        }
        let uri = request.uri();
        let authority = uri.authority().ok_or(BAD_TARGET)?;
        if request.method() == Method::CONNECT {
            if uri.scheme().is_some()
                || uri.path_and_query().is_some()
                || request.body().size_hint().exact() != Some(0)
            {
                return Err(BAD_TARGET);
            }
            let target = Target::new(authority, None)?;
            let destination = if self.tls.is_some() {
                let lease = self.network_policy(&lifetime).await?;
                if self.effect(&lease.policies, &target.host) == Effect::Deny {
                    return Err(DENIED);
                }
                Tunnel::Intercept(target)
            } else {
                let upstream = self.dial(&target.host, target.port, &lifetime).await?;
                Tunnel::Opaque(target, upstream)
            };
            tunnel
                .try_send((hyper::upgrade::on(&mut request), destination))
                .map_err(|_| UPSTREAM)?;
            return Ok(message(StatusCode::OK, ""));
        }

        if uri.scheme_str() != Some("http") {
            return Err(BAD_TARGET);
        }
        let target = Target::new(authority, Some(80))?;
        let upstream = self
            .dial(&target.host, target.port, &lifetime)
            .await?
            .stream;
        self.send(request, &target, upstream, &lifetime).await
    }

    async fn forward_tls(
        &self,
        request: Request<Incoming>,
        target: &Target,
        lifetime: &CancellationToken,
    ) -> Result<Response<ProxyBody>, Failure> {
        let uri = request.uri();
        if request.method() == Method::CONNECT
            || uri.scheme().is_some()
            || uri.authority().is_some()
            || !uri.path().starts_with('/')
        {
            return Err(BAD_TARGET);
        }
        let mut hosts = request.headers().get_all(header::HOST).iter();
        let authority = hosts
            .next()
            .and_then(|value| Authority::try_from(value.as_bytes()).ok())
            .ok_or(BAD_TARGET)?;
        if hosts.next().is_some() || Target::new(&authority, Some(443))? != *target {
            return Err(DENIED);
        }
        let tcp = self.dial(&target.host, target.port, lifetime).await?.stream;
        let tls = self.tls.as_ref().ok_or(UPSTREAM)?;
        let upstream = tokio::time::timeout(MAX_DIAL_TIME, tls.connect(tcp, &target.host))
            .await
            .map_err(|_| UPSTREAM)?
            .map_err(|_| UPSTREAM)?;
        self.send(request, target, upstream, lifetime).await
    }

    async fn send(
        &self,
        request: Request<Incoming>,
        target: &Target,
        upstream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
        lifetime: &CancellationToken,
    ) -> Result<Response<ProxyBody>, Failure> {
        let path: Uri = request
            .uri()
            .path_and_query()
            .map_or("/", |value| value.as_str())
            .parse()
            .map_err(|_| BAD_TARGET)?;
        // The destination and Host header always come from the same authority.
        // Hyper supplies fresh framing and never follows redirects on our behalf.
        let (mut parts, body) = request.into_parts();
        parts.uri = path;
        parts.version = hyper::Version::HTTP_11;
        strip_hop_headers(&mut parts.headers);
        parts.headers.insert(header::HOST, target.host_header()?);
        parts
            .headers
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
        let (mut sender, connection) = hyper::client::conn::http1::Builder::new()
            .max_buf_size(MAX_HEADER_BYTES)
            .handshake(TokioIo::new(upstream))
            .await
            .map_err(|_| UPSTREAM)?;
        let lifetime = lifetime.clone();
        self.tasks.spawn(async move {
            tokio::select! {
                _ = lifetime.cancelled() => {},
                _ = connection => {},
            }
        });
        let mut response = sender
            .send_request(Request::from_parts(parts, body))
            .await
            .map_err(|_| UPSTREAM)?;
        if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            return Err(UPSTREAM);
        }
        strip_hop_headers(response.headers_mut());
        Ok(response.map(BodyExt::boxed_unsync))
    }

    async fn refresh_tunnel_policy(&self) {
        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => return,
                _ = tokio::time::sleep(TUNNEL_POLICY_INTERVAL) => {}
            }
            if self.tunnel_policy.receiver_count() == 0 {
                continue;
            }
            // Publish under the admission lease so new dials cannot race
            // ahead of an older policy snapshot. Tunnel copies never await it.
            let lease = self.network_policy(&self.cancel).await;
            let _ = self.tunnel_policy.send(match &lease {
                Ok(lease) => Ok(lease.policies.clone()),
                Err(error) => Err(*error),
            });
        }
    }

    async fn network_policy(&self, cancel: &CancellationToken) -> Result<NetworkLease, Failure> {
        let lease = match &self.admission {
            Admission::Shell {
                command,
                approved_by,
            } => {
                let mut lease = self
                    .registry
                    .lock_dispatch(
                        self.call.as_ref().ok_or(DENIED)?,
                        &[DispatchAction {
                            action: Approval::Shell(command),
                            approved_by: *approved_by,
                        }],
                        cancel,
                    )
                    .await
                    .map_err(|_| DENIED)?;
                super::recheck_shell(&lease, command, *approved_by).map_err(|_| DENIED)?;
                NetworkLease {
                    policies: lease.policy.take().into_iter().collect(),
                    _guard: Box::new(lease),
                }
            }
            #[cfg(target_os = "linux")]
            Admission::Mcp { policy, .. } => {
                let lease = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(DENIED),
                    lease = policy() => lease.map_err(|_| DENIED)?,
                };
                NetworkLease {
                    policies: lease.policies,
                    _guard: lease.guard,
                }
            }
        };
        if self.registry.shell_network == ShellNetwork::Blanket
            && lease
                .policies
                .iter()
                .any(|policy| !policy.blanket_network())
        {
            return Err(DENIED);
        }
        Ok(lease)
    }

    fn effect(&self, live: &[Policy], host: &str) -> Effect {
        self.registry
            .policy
            .iter()
            .chain(live)
            .map(|policy| policy.decide(Action::Network, host, Zone::Workspace))
            .max()
            .unwrap_or(Effect::Deny)
    }

    fn required_approval<'a>(
        &self,
        live: &[Policy],
        host: &'a str,
        address: Option<SocketAddr>,
        approved: &HashMap<String, ApprovalSource>,
    ) -> Result<Option<Cow<'a, str>>, Failure> {
        // The same proofs are checked before dialing, after the handshake
        // and on each policy refresh of an open tunnel.
        if approved
            .values()
            .any(|source| *source == ApprovalSource::Model)
            && self
                .registry
                .policy
                .iter()
                .chain(live)
                .any(|p| p.person_required)
        {
            return Err(DENIED);
        }
        let effect = self.effect(live, host);
        if effect == Effect::Deny {
            return Err(DENIED);
        }
        let mut address_ask = None;
        if let Some(address) = address {
            let ip = address.ip().to_canonical();
            let (restriction, exact_grant) = self
                .registry
                .policy
                .iter()
                .chain(live)
                .map(|policy| policy.network_address_rules(ip))
                .fold((None, false), |(effect, grant), (next, exact)| {
                    (effect.max(next), grant || exact)
                });
            if excluded_address(ip, address.port(), self.host_tcp_port)
                || (restricted_ip(ip) && !exact_grant)
                || restriction == Some(Effect::Deny)
            {
                return Err(DENIED);
            }
            if restriction == Some(Effect::Ask) && host.parse::<IpAddr>().is_err() {
                let ip = ip.to_string();
                if !approved.contains_key(&ip) {
                    address_ask = Some(Cow::Owned(ip));
                }
            }
        }
        if effect == Effect::Ask && !approved.contains_key(host) {
            return Ok(Some(Cow::Borrowed(host)));
        }
        Ok(address_ask)
    }

    async fn authorize_destination(
        &self,
        host: &str,
        address: Option<SocketAddr>,
        approved: &mut HashMap<String, ApprovalSource>,
        cancel: &CancellationToken,
    ) -> Result<Option<NetworkLease>, Failure> {
        loop {
            let lease = self.network_policy(cancel).await?;
            let Ok(prompt) = self.required_approval(&lease.policies, host, address, approved)
            else {
                return Ok(None);
            };
            let Some(prompt) = prompt else {
                return Ok(Some(lease));
            };
            // The broker may itself need the policy lock before accepting a vote.
            drop(lease);
            let source = self.approve_once(&prompt, cancel).await?;
            approved.insert(prompt.into_owned(), source);
        }
    }

    async fn dial(
        &self,
        host: &str,
        port: u16,
        cancel: &CancellationToken,
    ) -> Result<Dialed, Failure> {
        let mut approved = HashMap::new();
        self.authorize_destination(host, None, &mut approved, cancel)
            .await?
            .ok_or(DENIED)?;

        let addresses = match host.parse::<IpAddr>() {
            Ok(ip) => vec![SocketAddr::new(ip, port)],
            Err(_) => {
                // A fully qualified DNS query avoids resolver search-domain aliases.
                tokio::time::timeout(MAX_DIAL_TIME, lookup_host((format!("{host}."), port)))
                    .await
                    .map_err(|_| UPSTREAM)?
                    .map_err(|_| UPSTREAM)?
                    .take(32)
                    .collect()
            }
        };
        let base = self.clock.base_after(MAX_DIAL_TIME);
        let mut error = DENIED;
        for address in addresses {
            let Some(lease) = self
                .authorize_destination(host, Some(address), &mut approved, cancel)
                .await?
            else {
                continue;
            };
            // Polling a single literal address starts the dial under the lease.
            // Wait for the handshake with the lease released.
            let connect = TcpStream::connect(address);
            tokio::pin!(connect);
            let started = futures::poll!(&mut connect);
            drop(lease);
            let result = match started {
                Poll::Ready(result) => result,
                Poll::Pending => tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(DENIED),
                    _ = self.clock.expire(base) => return Err(UPSTREAM),
                    result = &mut connect => result,
                },
            };
            if let Ok(stream) = result {
                let lease = self.network_policy(cancel).await?;
                if self
                    .required_approval(&lease.policies, host, Some(address), &approved)?
                    .is_some()
                {
                    return Err(DENIED);
                }
                return Ok(Dialed {
                    stream,
                    address,
                    approved,
                });
            }
            error = UPSTREAM;
        }
        Err(error)
    }

    async fn approve_once(
        &self,
        host: &str,
        cancel: &CancellationToken,
    ) -> Result<ApprovalSource, Failure> {
        if !self.registry.has_authorizer() {
            return Err(DENIED);
        }
        let shell = matches!(self.admission, Admission::Shell { .. });
        let mut approvals = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(DENIED),
            guard = self.approvals.clone().lock_owned() => guard,
        };
        if let Some(&allowed) = approvals.decisions.get(host) {
            return allowed.ok_or(DENIED);
        }
        if approvals.requests >= MAX_CONNECTIONS {
            self.exhaust_budget();
            return Err(DENIED);
        }
        approvals.requests += 1;
        // Shell approvals cover one command. A long-lived MCP server needs
        // a new approval for each connection with an ask effect.
        if shell {
            approvals.decisions.insert(host.to_owned(), None);
        }
        let (registry, call, host, cancel) = (
            self.registry.clone(),
            self.call.clone().ok_or(DENIED)?,
            host.to_owned(),
            cancel.clone(),
        );
        let pause = self.clock.pause();
        // Dropping a connection cancels its token. Keep the broker's future
        // alive until it has withdrawn the ticket and released the clocks.
        self.tasks
            .spawn(async move {
                let result = registry
                    .authorize_action(Effect::Ask, &call, Approval::Network(&host), &cancel)
                    .await
                    .ok()
                    .and_then(|action| action.approved_by);
                if shell {
                    approvals.decisions.insert(host, result);
                }
                drop(pause);
                result.ok_or(DENIED)
            })
            .await
            .map_err(|_| DENIED)?
            .map_err(|_| DENIED)
    }
}

fn destination(host: &str) -> Option<String> {
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    normalize_network_host(host)
}

fn excluded_address(ip: IpAddr, port: u16, host_tcp_port: Option<u16>) -> bool {
    let ip = ip.to_canonical();
    ip.is_unspecified() || (ip.is_loopback() && host_tcp_port == Some(port))
}

fn restricted_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => {
            let [a, b, _, _] = ip.octets();
            ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_multicast()
                || matches!(a, 0 | 240..=255)
                || (a == 100 && (64..=127).contains(&b))
        }
        IpAddr::V6(ip) => {
            let [first, second, ..] = ip.segments();
            // Default to global unicast. Require an explicit grant for
            // transition prefixes that can embed another IP destination.
            first & 0xe000 != 0x2000 || first == 0x2002 || (first == 0x2001 && second == 0)
        }
    }
}

fn strip_hop_headers(headers: &mut HeaderMap) {
    let named: Vec<_> = headers
        .get_all(header::CONNECTION)
        .iter()
        .flat_map(|value| value.as_bytes().split(|&byte| byte == b','))
        .filter_map(|name| header::HeaderName::from_bytes(name.trim_ascii()).ok())
        .collect();
    // Content-Length is end-to-end framing and Hyper has already validated
    // it. Never allow Connection to remove framing from a streaming body.
    for name in named
        .into_iter()
        .filter(|name| *name != header::CONTENT_LENGTH)
    {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

/// One shared wire-byte budget across all accepted connections and tunnels.
struct Metered<T> {
    io: T,
    context: Arc<Egress>,
}

impl Egress {
    fn byte_budget(&self) -> io::Result<std::sync::MutexGuard<'_, usize>> {
        let bytes = self
            .bytes
            .lock()
            .map_err(|_| io::Error::other("Argentic proxy byte budget unavailable"))?;
        if *bytes == 0 {
            self.exhaust_budget();
            return Err(io::Error::other("Argentic proxy byte budget exceeded"));
        }
        Ok(bytes)
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Metered<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = &mut *self;
        let mut bytes = this.context.byte_budget()?;
        let mut portion = ReadBuf::new(buf.initialize_unfilled_to((*bytes).min(buf.remaining())));
        let result = Pin::new(&mut this.io).poll_read(cx, &mut portion);
        let read = portion.filled().len();
        *bytes -= read;
        buf.advance(read);
        result
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Metered<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let this = &mut *self;
        let mut bytes = this.context.byte_budget()?;
        let result = Pin::new(&mut this.io).poll_write(cx, &buf[..(*bytes).min(buf.len())]);
        if let Poll::Ready(Ok(n)) = result {
            *bytes -= n;
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::tools::DispatchPolicy;

    use crate::{
        policy::{Preset, Rule},
        tools::Authorizer,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::{Notify, RwLock},
    };

    struct LiveNetwork {
        policy: Arc<RwLock<Policy>>,
        asks: AtomicUsize,
        checks: AtomicUsize,
        checking: Notify,
        calls: StdMutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl Authorizer for LiveNetwork {
        async fn approve(
            &self,
            call: &ToolCall,
            action: Approval<'_>,
            _: &CancellationToken,
        ) -> Result<bool, String> {
            assert!(matches!(action, Approval::Network("127.0.0.1")));
            self.asks.fetch_add(1, Ordering::Relaxed);
            self.calls.lock().unwrap().push(call.id.clone());
            Ok(true)
        }

        async fn revalidate_dispatch(
            &self,
            _: &ToolCall,
            actions: &[DispatchAction<'_>],
        ) -> Result<DispatchPolicy, String> {
            assert!(matches!(
                actions,
                [DispatchAction {
                    action: Approval::Shell("curl"),
                    ..
                }]
            ));
            self.checks.fetch_add(1, Ordering::Relaxed);
            self.checking.notify_waiters();
            let guard = self.policy.clone().read_owned().await;
            let current = guard.clone();
            Ok(DispatchPolicy::new(guard).with_policy(current, false))
        }
    }

    fn network_policy(root: &std::path::Path, effect: Effect) -> Policy {
        Policy::compile_rules(
            root,
            None,
            Some(Preset::Workspace),
            None,
            &[Rule {
                action: Action::Network,
                pattern: Some("127.0.0.1".into()),
                effect,
            }],
        )
        .unwrap()
    }

    fn fixture(root: &std::path::Path, effect: Effect) -> (Arc<Egress>, Arc<LiveNetwork>) {
        let policy = network_policy(root, effect);
        let live = Arc::new(LiveNetwork {
            policy: Arc::new(RwLock::new(policy.clone())),
            asks: AtomicUsize::new(0),
            checks: AtomicUsize::new(0),
            checking: Notify::new(),
            calls: Default::default(),
        });
        let registry = Registry::new(&[root.to_owned()], policy, serde_json::json!(true))
            .unwrap()
            .with_shell_network(ShellNetwork::Intercept)
            .with_authorizer(live.clone());
        // Use an in-memory proxy transport and loopback upstream to exercise
        // the opaque copy path without a public server or system sandbox.
        let context = Arc::new(Egress {
            registry: Arc::new(registry),
            admission: Admission::Shell {
                command: "curl".into(),
                approved_by: None,
            },
            call: Some(ToolCall {
                id: "test".into(),
                name: "shell".into(),
                arguments: "{}".into(),
            }),
            cancel: CancellationToken::new(),
            auth: "Basic fixture".into(),
            host_tcp_port: None,
            connections: Arc::new(AtomicUsize::new(MAX_CONNECTIONS)),
            bytes: Arc::new(StdMutex::new(MAX_BYTES)),
            exhausted: None,
            approvals: Arc::new(Mutex::new(NetworkApprovals::default())),
            clock: Arc::new(Clock::new()),
            tls: None,
            tunnel_policy: watch::Sender::new(Ok(Vec::new())),
            tasks: TaskTracker::new(),
        });
        (context, live)
    }

    async fn connect(context: Arc<Egress>, addr: SocketAddr) -> (tokio::io::DuplexStream, String) {
        let (mut client, proxy) = tokio::io::duplex(4096);
        tokio::spawn(serve(proxy, context, std::future::pending()));
        client
            .write_all(
                format!("CONNECT {addr} HTTP/1.1\r\nProxy-Authorization: Basic fixture\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            header.push(client.read_u8().await.unwrap());
        }
        (client, String::from_utf8(header).unwrap())
    }

    #[tokio::test]
    async fn new_proxy_connections_recheck_live_policy_even_after_approval() {
        let root = tempfile::tempdir().unwrap();
        let (context, live) = fixture(root.path(), Effect::Ask);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        for _ in 0..2 {
            let (client, header) = connect(context.clone(), addr).await;
            assert!(header.starts_with("HTTP/1.1 200"), "{header}");
            drop(client);
            listener.accept().await.unwrap();
        }
        *live.policy.write().await = network_policy(root.path(), Effect::Deny);
        let (_, header) = connect(context, addr).await;
        assert_eq!(live.asks.load(Ordering::Relaxed), 1);
        assert!(header.starts_with("HTTP/1.1 403"), "{header}");
    }

    #[tokio::test]
    async fn cached_model_approval_cannot_satisfy_a_new_person_requirement() {
        let root = tempfile::tempdir().unwrap();
        let (context, live) = fixture(root.path(), Effect::Ask);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        context
            .approvals
            .lock()
            .await
            .decisions
            .insert("127.0.0.1".into(), Some(ApprovalSource::Model));
        let (client, header) = connect(context.clone(), addr).await;
        assert!(header.starts_with("HTTP/1.1 200"), "{header}");
        drop(client);
        listener.accept().await.unwrap();
        *live.policy.write().await =
            network_policy(root.path(), Effect::Ask).with_person_required(true);
        let (_, header) = connect(context, addr).await;
        assert!(header.starts_with("HTTP/1.1 403"), "{header}");
    }

    #[cfg(target_os = "linux")]
    fn mcp_fixture(root: &std::path::Path) -> (Arc<Egress>, Arc<LiveNetwork>) {
        let (mut context, live) = fixture(root, Effect::Ask);
        Arc::get_mut(&mut context).unwrap().admission = Admission::Mcp {
            active: Default::default(),
            policy: Arc::new({
                let policy = live.policy.clone();
                move || {
                    let policy = policy.clone();
                    Box::pin(async move {
                        let lease = policy.read_owned().await;
                        Ok(super::super::mcp::PolicyLease {
                            policies: vec![lease.clone()],
                            guard: Box::new(lease),
                        })
                    })
                }
            }),
        };
        (context, live)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn mcp_network_approval_applies_to_one_connection_and_uses_the_active_call() {
        let root = tempfile::tempdir().unwrap();
        let (context, live) = mcp_fixture(root.path());
        assert!(context.admit_connection().is_none());
        let call = ToolCall {
            id: "provider-call".into(),
            name: "mcp__test__tool".into(),
            arguments: r#"{"example":true}"#.into(),
        };
        let tool = context.begin_tool(&call).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        for _ in 0..2 {
            let scoped = context.admit_connection().unwrap();
            assert_eq!(scoped.call.as_ref().unwrap().id, call.id);
            let (client, header) = connect(scoped, address).await;
            assert!(header.starts_with("HTTP/1.1 200"), "{header}");
            drop(client);
            listener.accept().await.unwrap();
        }
        assert_eq!(live.asks.load(Ordering::Relaxed), 2);
        assert_eq!(*live.calls.lock().unwrap(), [call.id.clone(), call.id]);
        drop(tool);
        assert!(context.admit_connection().is_none());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn mcp_byte_and_approval_budgets_are_scoped_to_the_active_call() {
        let root = tempfile::tempdir().unwrap();
        let (context, _) = mcp_fixture(root.path());
        let call = context.call.as_ref().unwrap();
        let tool = context.begin_tool(call).unwrap();
        let mut metered = Metered {
            io: tokio::io::sink(),
            context: tool.context.clone(),
        };
        *tool.context.bytes.lock().unwrap() = 1;
        assert_eq!(metered.write(b"ab").await.unwrap(), 1);
        assert!(!tool.exhausted().is_cancelled());
        assert!(metered.write(b"b").await.is_err());
        assert!(tool.exhausted().is_cancelled());
        drop(tool);

        let tool = context.begin_tool(call).unwrap();
        assert_eq!(*tool.context.byte_budget().unwrap(), MAX_BYTES);
        assert_eq!(tool.context.approvals.lock().await.requests, 0);
        tool.context.approvals.lock().await.requests = MAX_CONNECTIONS;
        assert!(tool
            .context
            .approve_once("127.0.0.1", &tool.context.cancel)
            .await
            .is_err());
        assert!(tool.exhausted().is_cancelled());
        drop(tool);

        let tool = context.begin_tool(call).unwrap();
        assert!(tool
            .context
            .approve_once("127.0.0.1", &tool.context.cancel)
            .await
            .is_ok());
        assert!(!tool.exhausted().is_cancelled());
    }

    #[tokio::test]
    async fn opaque_tunnel_drains_after_client_half_closes() {
        let root = tempfile::tempdir().unwrap();
        let (context, _) = fixture(root.path(), Effect::Allow);
        let _stop = context.cancel.clone().drop_guard();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = upstream.local_addr().unwrap();
        #[cfg(target_os = "linux")]
        let (listener, mut client) = {
            let path = root.path().join("proxy");
            let listener = Listener::bind(&path).unwrap();
            let client = tokio::net::UnixStream::connect(path).await.unwrap();
            (listener, client)
        };
        #[cfg(target_os = "macos")]
        let (listener, mut client) = {
            let listener = Listener::bind("127.0.0.1:0").await.unwrap();
            let client = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            (listener, client)
        };
        tokio::spawn(accept(listener, context));
        tokio::time::timeout(Duration::from_secs(5), async {
            client
                .write_all(
                    format!(
                        "CONNECT {addr} HTTP/1.1\r\nProxy-Authorization: Basic fixture\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            let mut header = Vec::new();
            while !header.ends_with(b"\r\n\r\n") {
                header.push(client.read_u8().await.unwrap());
            }
            assert!(header.starts_with(b"HTTP/1.1 200"));
            let (mut remote, _) = upstream.accept().await.unwrap();
            client.write_all(b"request").await.unwrap();
            client.shutdown().await.unwrap();
            let mut request = Vec::new();
            remote.read_to_end(&mut request).await.unwrap();
            assert_eq!(request, b"request");
            remote.write_all(b"response").await.unwrap();
            remote.shutdown().await.unwrap();
            let mut response = Vec::new();
            client.read_to_end(&mut response).await.unwrap();
            assert_eq!(response, b"response");
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn live_revocation_closes_an_open_opaque_tunnel() {
        let root = tempfile::tempdir().unwrap();
        let (context, live) = fixture(root.path(), Effect::Allow);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _stop = context.cancel.clone().drop_guard();
        let refresh = context.clone();
        tokio::spawn(async move { refresh.refresh_tunnel_policy().await });
        let (mut client, header) = connect(context, listener.local_addr().unwrap()).await;
        assert!(header.starts_with("HTTP/1.1 200"), "{header}");
        let (mut upstream, _) = listener.accept().await.unwrap();
        client.write_u8(42).await.unwrap();
        assert_eq!(upstream.read_u8().await.unwrap(), 42);

        tokio::time::pause();
        *live.policy.write().await = network_policy(root.path(), Effect::Deny);
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), client.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0,
        );
        assert_eq!(upstream.read(&mut byte).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn opaque_tunnels_share_one_refresh_and_forward_while_it_waits() {
        let root = tempfile::tempdir().unwrap();
        let (context, live) = fixture(root.path(), Effect::Allow);
        let _stop = context.cancel.clone().drop_guard();
        let refresh = context.clone();
        tokio::spawn(async move { refresh.refresh_tunnel_policy().await });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut tunnels = Vec::new();
        for _ in 0..2 {
            let (mut client, header) = connect(context.clone(), addr).await;
            assert!(header.starts_with("HTTP/1.1 200"), "{header}");
            let (mut upstream, _) = listener.accept().await.unwrap();
            client.write_u8(42).await.unwrap();
            assert_eq!(upstream.read_u8().await.unwrap(), 42);
            tunnels.push((client, upstream));
        }

        tokio::time::pause();
        let _hold_policy = live.policy.write().await;
        let before = live.checks.load(Ordering::Relaxed);
        tokio::time::timeout(Duration::from_secs(2), live.checking.notified())
            .await
            .unwrap();
        // The refresh now waits on the held policy lock, so no timer matters
        // any more. Paused time would auto-advance past the read timeout while
        // the runtime idles on real socket I/O, so let it run in real time.
        tokio::time::resume();
        for (mut client, mut upstream) in tunnels {
            upstream.write_u8(43).await.unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(2), client.read_u8())
                    .await
                    .unwrap()
                    .unwrap(),
                43
            );
        }
        assert_eq!(live.checks.load(Ordering::Relaxed), before + 1);
    }

    #[test]
    fn unspecified_addresses_cannot_be_granted() {
        for address in ["0.0.0.0", "::", "::0.0.0.0", "::ffff:0.0.0.0"] {
            assert!(excluded_address(address.parse().unwrap(), 443, None));
        }
    }

    #[test]
    fn only_a_host_tcp_listener_excludes_its_port() {
        let loopback = std::net::Ipv4Addr::LOCALHOST.into();
        assert!(!excluded_address(loopback, 18999, None));
        assert!(excluded_address(loopback, 18999, Some(18999)));
        assert!(!excluded_address(loopback, 18998, Some(18999)));
    }

    #[test]
    fn strips_connection_headers_independently_of_other_options() {
        let mut headers = HeaderMap::new();
        headers.append(
            header::CONNECTION,
            HeaderValue::from_bytes(b"x-local, \xff").unwrap(),
        );
        headers.append(
            header::CONNECTION,
            HeaderValue::from_static("x-other, content-length"),
        );
        headers.insert("x-local", HeaderValue::from_static("one hop"));
        headers.insert("x-other", HeaderValue::from_static("one hop"));
        headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("0"));
        strip_hop_headers(&mut headers);
        assert_eq!(headers.len(), 1);
        assert_eq!(headers[header::CONTENT_LENGTH], "0");
    }
}
