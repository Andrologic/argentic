//! Local JSON-lines endpoint. Its lifetime belongs to the exclusive host.
//! A connection owns its input, output and subscription, never the run.
use super::{
    drain_disconnect, execute, protocol_error, ready, wait_for_interrupt, Command, Host,
    ProtocolErrorCode, Reply, ReplyError, MAX_LINE_BYTES,
};
use argentic_runtime::persistence::{self, failure};
use std::{
    collections::BTreeSet,
    fs::{self, Metadata},
    io,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::{mpsc, Mutex, Semaphore},
    task::JoinSet,
    time::timeout,
};

const SOCKET: &str = "engine.sock";
const MAX_CLIENTS: usize = 32;
const MAX_WAITERS: usize = 24;
const IDLE_TIMEOUT: Duration = Duration::from_secs(300);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

fn uid() -> u32 {
    // SAFETY: geteuid has no arguments or memory preconditions.
    unsafe { libc::geteuid() }
}

fn directory(path: &Path) -> io::Result<PathBuf> {
    let path = path.canonicalize()?;
    let meta = fs::symlink_metadata(&path)?;
    if !meta.is_dir() || meta.uid() != uid() || meta.mode() & 0o7777 != 0o700 {
        return Err(io::Error::other(
            "Expected an owner-only host directory (0700)",
        ));
    }
    Ok(path)
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Identity(u64, u64);
impl Identity {
    fn new(meta: &Metadata) -> io::Result<Self> {
        if !meta.file_type().is_socket() || meta.uid() != uid() || meta.nlink() != 1 {
            return Err(io::Error::other("Expected a private host socket"));
        }
        Ok(Self(meta.dev(), meta.ino()))
    }
    fn read(path: &Path) -> io::Result<Self> {
        let meta = fs::symlink_metadata(path)?;
        if meta.mode() & 0o7777 != 0o600 {
            return Err(io::Error::other(
                "Expected an owner-only host socket (0600)",
            ));
        }
        Self::new(&meta)
    }
}

/// Only a dead endpoint is eligible for cleanup. Its identity must still
/// match once the host has acquired the database lock and approved the inputs.
pub(super) struct Candidate(Option<Identity>);
impl Candidate {
    pub(super) async fn check(data: &Path) -> io::Result<Self> {
        let dir = match directory(data) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Self(None)),
            result => result?,
        };
        let path = dir.join(SOCKET);
        let id = match Identity::read(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Self(None)),
            result => result?,
        };
        match timeout(Duration::from_secs(1), UnixStream::connect(&path)).await {
            Ok(Err(e)) if e.kind() == io::ErrorKind::ConnectionRefused => Ok(Self(Some(id))),
            Ok(Err(e)) if e.kind() == io::ErrorKind::NotFound => Ok(Self(None)),
            _ => Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "Host socket is already in use",
            )),
        }
    }

    pub(super) fn bind(self, host: &Host) -> persistence::Result<Endpoint> {
        self.bind_locked(host.data_directory()).map_err(|e| {
            failure(
                "RUNTIME_UNAVAILABLE",
                "data",
                &format!("Cannot bind local host socket: {e}"),
            )
        })
    }

    fn bind_locked(self, data: &Path) -> io::Result<Endpoint> {
        let path = directory(data)?.join(SOCKET);
        if let Some(stale) = self.0 {
            if Identity::read(&path).ok() == Some(stale) {
                fs::remove_file(&path)?;
            }
        }
        let listener = UnixListener::bind(&path)?;
        let id = Identity::new(&fs::symlink_metadata(&path)?)?;
        let endpoint = Endpoint { path, id, listener };
        fs::set_permissions(&endpoint.path, fs::Permissions::from_mode(0o600))?;
        if Identity::read(&endpoint.path)? != id {
            return Err(io::Error::other("Host socket changed while binding"));
        }
        Ok(endpoint)
    }
}

pub(super) struct Endpoint {
    path: PathBuf,
    id: Identity,
    listener: UnixListener,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        if let Ok(meta) = fs::symlink_metadata(&self.path) {
            if Identity::new(&meta).ok() == Some(self.id) {
                let _ = fs::remove_file(&self.path);
            }
        }
    }
}

struct Server {
    host: Host,
    allowed: BTreeSet<String>,
    retire: Mutex<()>,
    waiters: Semaphore,
}

impl Endpoint {
    pub(super) async fn serve(
        self,
        host: Host,
        allowed: BTreeSet<String>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let server = Arc::new(Server {
            host,
            allowed,
            retire: Mutex::new(()),
            waiters: Semaphore::new(MAX_WAITERS),
        });
        let mut clients = JoinSet::new();
        let signal = wait_for_interrupt();
        tokio::pin!(signal);
        let cause = loop {
            tokio::select! {
                biased;
                result = &mut signal => break result,
                Some(result) = clients.join_next(), if !clients.is_empty() => match result {
                    Ok(true) => return Ok(()), // quit completed, including closing storage
                    Ok(false) => (),
                    Err(e) => break Err(io::Error::other(e)),
                },
                incoming = self.listener.accept() => match incoming {
                    Ok((socket, _)) => {
                        if clients.len() < MAX_CLIENTS && same_owner(&socket) {
                            clients.spawn(handle(server.clone(), socket));
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted || e.kind() == io::ErrorKind::ConnectionAborted => (),
                    Err(e) => break Err(e),
                }
            }
        };
        // As with interrupted stdio, an in-flight Start retains its own worker
        // through commit. Drain reconciles it with the active run inventory.
        drop(self);
        clients.shutdown().await;
        let (output, receiver) = mpsc::channel(1);
        drop(receiver); // server signals have no stdout operator
        drain_disconnect(
            &output,
            || server.host.shutdown_started(),
            || server.host.drain_on_disconnect(),
        )
        .await?;
        Ok(cause?)
    }
}

fn same_owner(socket: &UnixStream) -> bool {
    socket.peer_cred().is_ok_and(|peer| peer.uid() == uid())
}

fn engine_error(host: &Host, error: persistence::dto::EngineFailure) -> Reply {
    Reply::Error {
        error: ReplyError::Engine(error),
        shutdown_started: Some(host.shutdown_started()),
        retrying_drain: None,
    }
}

async fn process(server: &Server, command: Command) -> (Reply, bool) {
    // Long polls cannot occupy the entire client budget. A new observer
    // receives a retryable failure and can use one-shot reads instead.
    let _waiter = if matches!(command, Command::Subscribe { .. }) {
        match server.waiters.try_acquire() {
            Ok(slot) => Some(slot),
            Err(_) => {
                let e = failure("CAPACITY", "subscribe", "Too many concurrent subscriptions");
                return (engine_error(&server.host, e), false);
            }
        }
    } else {
        None
    };
    let _retire = if matches!(command, Command::Shutdown { .. } | Command::Quit { .. }) {
        Some(server.retire.lock().await)
    } else {
        None
    };
    match execute(&server.host, command, &server.allowed).await {
        Ok((result, quit)) => (
            Reply::Result {
                result: Box::new(result),
            },
            quit,
        ),
        Err(error) => (engine_error(&server.host, error), false),
    }
}

async fn send(stream: &mut UnixStream, reply: Reply, limit: Duration) -> bool {
    let Ok(mut line) = reply.to_line() else {
        return false;
    };
    line.push('\n');
    matches!(
        timeout(limit, stream.write_all(line.as_bytes())).await,
        Ok(Ok(()))
    )
}

async fn handle(server: Arc<Server>, socket: UnixStream) -> bool {
    let mut socket = BufReader::new(socket);
    let initial = match ready(&server.host).await {
        Ok(value) => value,
        Err(e) => {
            send(
                socket.get_mut(),
                engine_error(&server.host, e),
                WRITE_TIMEOUT,
            )
            .await;
            return false;
        }
    };
    if !send(socket.get_mut(), initial, WRITE_TIMEOUT).await {
        return false;
    }
    loop {
        let mut line = Vec::new();
        let mut bounded = (&mut socket).take(MAX_LINE_BYTES + 1);
        match timeout(IDLE_TIMEOUT, bounded.read_until(b'\n', &mut line)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return false,
            Ok(Ok(size)) if size as u64 > MAX_LINE_BYTES => {
                send(
                    socket.get_mut(),
                    protocol_error(
                        ProtocolErrorCode::InputLimit,
                        "Command exceeds 8 MiB. Closing this connection.",
                        Some(server.host.shutdown_started()),
                    ),
                    WRITE_TIMEOUT,
                )
                .await;
                return false;
            }
            // Never execute the prefix of a command after a transport failure.
            Ok(Ok(_)) if !line.ends_with(b"\n") => return false,
            _ => (),
        }
        let (reply, quit) = match serde_json::from_slice::<Command>(&line) {
            Ok(command) => process(&server, command).await,
            Err(e) => (
                protocol_error(
                    ProtocolErrorCode::InvalidCommand,
                    e.to_string(),
                    Some(server.host.shutdown_started()),
                ),
                false,
            ),
        };
        let limit = if quit {
            Duration::from_secs(1)
        } else {
            WRITE_TIMEOUT
        };
        if !send(socket.get_mut(), reply, limit).await || quit {
            return quit;
        }
    }
}

pub(super) async fn connect(data: &Path) -> io::Result<()> {
    let path = directory(data)?.join(SOCKET);
    let id = Identity::read(&path)?;
    let socket = UnixStream::connect(&path).await?;
    if !same_owner(&socket) || Identity::read(&path)? != id {
        return Err(io::Error::other("Local host identity changed"));
    }
    let (mut reader, mut writer) = socket.into_split();
    let upload = async {
        tokio::io::copy(&mut tokio::io::stdin(), &mut writer).await?;
        writer.shutdown().await?;
        // Closing input preserves replies to all complete commands.
        std::future::pending::<io::Result<()>>().await
    };
    let download = async {
        let mut out = tokio::io::stdout();
        let mut bytes = [0; 16 * 1024];
        loop {
            let count = reader.read(&mut bytes).await?;
            if count == 0 {
                return Ok(());
            }
            out.write_all(&bytes[..count]).await?;
            out.flush().await?;
        }
    };
    tokio::select! {
        result = download => result,
        result = upload => result,
        result = wait_for_interrupt() => result,
    }
}
