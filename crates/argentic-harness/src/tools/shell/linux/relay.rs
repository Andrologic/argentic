//! Standalone Linux helper embedded by build.rs. The host mounts it read-only
//! and runs it as PID 1 so exiting also terminates outstanding proxy streams.
#![cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]

use std::{
    env,
    ffi::OsStr,
    io::{self, Read, Write},
    net::{Ipv4Addr, Shutdown, TcpListener, TcpStream},
    os::{
        fd::{AsRawFd, RawFd},
        unix::{ffi::OsStrExt, net::UnixStream, process::ExitStatusExt},
    },
    process::{self, Command, ExitStatus},
    sync::Arc,
    thread,
};

mod landlock;

const POLLIN: i16 = 0x001;
const POLLOUT: i16 = 0x004;
const POLL_ERROR: i16 = 0x008 | 0x020; // ERR, NVAL
const POLLHUP: i16 = 0x010;
const POLLRDHUP: i16 = 0x2000;

#[repr(C)]
struct PollFd {
    fd: RawFd,
    events: i16,
    ready: i16,
}

extern "C" {
    fn waitpid(pid: i32, status: *mut i32, options: i32) -> i32;
    fn poll(fds: *mut PollFd, len: usize, timeout_ms: i32) -> i32;
}

struct Buffer {
    bytes: [u8; 16384],
    start: usize,
    end: usize,
}

impl Buffer {
    fn new() -> Self {
        Self {
            bytes: [0; 16384],
            start: 0,
            end: 0,
        }
    }

    fn empty(&self) -> bool {
        self.start == self.end
    }

    fn read(&mut self, source: &mut impl Read) -> io::Result<bool> {
        match source.read(&mut self.bytes[..]) {
            Ok(size) => {
                self.start = 0;
                self.end = size;
                Ok(size > 0)
            }
            Err(error) if retry(&error) => Ok(true),
            Err(error) => Err(error),
        }
    }

    fn write(&mut self, destination: &mut impl Write) -> io::Result<()> {
        match destination.write(&self.bytes[self.start..self.end]) {
            Ok(0) => Err(io::ErrorKind::WriteZero.into()),
            Ok(size) => {
                self.start += size;
                Ok(())
            }
            Err(error) if retry(&error) => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn events(&self, incoming_closed: bool, outgoing: &Self) -> i16 {
        (if !incoming_closed && self.empty() {
            POLLIN
        } else {
            0
        }) | (if outgoing.empty() { 0 } else { POLLOUT })
    }
}

fn retry(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
    )
}

fn forward(client: TcpStream) -> io::Result<()> {
    let proxy = UnixStream::connect("/run/argentic-proxy.sock")?;
    relay(client, proxy)
}

fn relay(mut client: TcpStream, mut proxy: UnixStream) -> io::Result<()> {
    client.set_nonblocking(true)?;
    proxy.set_nonblocking(true)?;
    let mut upload = Buffer::new();
    let mut download = Buffer::new();
    let mut client_eof = false;
    let mut proxy_eof = false;
    let mut proxy_replied = false;
    while !client_eof || !proxy_eof {
        // CONNECT sends its response before forwarding tunnel data. While
        // waiting for the first response, the proxy may stop reading for an
        // approval. Watch for FIN even when upload backpressure stops reads.
        let watch_disconnect = !proxy_replied && !client_eof && !upload.empty();
        let proxy_events = download.events(proxy_eof, &upload);
        let mut fds = [
            PollFd {
                fd: client.as_raw_fd(),
                events: upload.events(client_eof, &download)
                    | if watch_disconnect { POLLRDHUP } else { 0 },
                ready: 0,
            },
            PollFd {
                fd: if proxy_events == 0 && !proxy_eof {
                    -1
                } else {
                    proxy.as_raw_fd()
                },
                events: proxy_events,
                ready: 0,
            },
        ];
        // Both descriptors stay open and the array is writable for poll.
        if unsafe { poll(fds.as_mut_ptr(), fds.len(), -1) } < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        let [client_fd, proxy_fd] = fds;
        if client_fd.ready & (POLLHUP | POLL_ERROR) != 0 || proxy_fd.ready & POLL_ERROR != 0 {
            return Ok(());
        }
        if client_fd.ready & POLLOUT != 0 {
            download.write(&mut client)?;
        }
        if proxy_fd.ready & POLLHUP != 0 {
            // The proxy closed both directions. Drain its buffered reply.
            client_eof = true;
            upload.start = upload.end;
        } else if proxy_fd.ready & POLLOUT != 0 {
            upload.write(&mut proxy)?;
        }
        if !client_eof && client_fd.ready & POLLIN != 0 && !upload.read(&mut client)? {
            proxy.shutdown(Shutdown::Write)?;
            client_eof = true;
        }
        if !proxy_eof && proxy_fd.ready & (POLLIN | POLLHUP) != 0 && download.empty() {
            if download.read(&mut proxy)? {
                proxy_replied |= !download.empty();
            } else {
                client.shutdown(Shutdown::Write)?;
                proxy_eof = true;
            }
        }
        if !proxy_replied
            && client_fd.ready & POLLRDHUP != 0
            && proxy_fd.ready & POLLOUT == 0
            && !upload.empty()
        {
            return Ok(());
        }
    }
    Ok(())
}

fn wait_for_shell(shell_pid: u32) -> io::Result<ExitStatus> {
    loop {
        let mut status = 0;
        // PID 1 also inherits orphaned grandchildren. Reap them as they exit.
        let pid = unsafe { waitpid(-1, &mut status, 0) };
        if pid == -1 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        if pid as u32 == shell_pid {
            return Ok(ExitStatus::from_raw(status));
        }
    }
}

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let port = args
        .next()
        .and_then(|port| port.to_str()?.parse::<u16>().ok())
        .ok_or(io::ErrorKind::InvalidInput)?;
    let mut read_only = Vec::new();
    let mut writable = Vec::new();
    let mut require_landlock = false;
    let mut mcp = false;
    loop {
        let flag = args.next().ok_or(io::ErrorKind::InvalidInput)?;
        let paths = match flag.to_str() {
            Some("--") => break,
            Some("--require-landlock") => {
                require_landlock = true;
                continue;
            }
            Some("--mcp") => {
                mcp = true;
                continue;
            }
            Some("--read-only") => &mut read_only,
            Some("--writable") => &mut writable,
            _ => return Err(io::ErrorKind::InvalidInput.into()),
        };
        paths.push(args.next().ok_or(io::ErrorKind::InvalidInput)?);
    }
    let program = args.next().ok_or(io::ErrorKind::InvalidInput)?;
    let mut command = Command::new(program);
    command.args(args);
    if mcp {
        let mut bytes = Vec::new();
        std::fs::File::open("/run/argentic-mcp-env")?
            .take(128 * 1024 + 1)
            .read_to_end(&mut bytes)?;
        let entries = bytes.strip_suffix(b"\0").unwrap_or(&bytes);
        if bytes.len() > 128 * 1024 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        for entry in entries
            .split(|&byte| byte == 0)
            .filter(|entry| !entry.is_empty())
        {
            let separator = entry
                .iter()
                .position(|&byte| byte == b'=')
                .ok_or(io::ErrorKind::InvalidInput)?;
            command.env(
                OsStr::from_bytes(&entry[..separator]),
                OsStr::from_bytes(&entry[separator + 1..]),
            );
        }
    }
    let applied = landlock::restrict(&read_only, &writable).map_err(|error| {
        io::Error::other(format!("Cannot apply shell Landlock policy: {error}"))
    })?;
    if require_landlock && !applied {
        return Err(io::Error::other("Landlock is required but unavailable"));
    }
    if port != 0 {
        start_relay(port)?;
    }
    // The host consumes the first stdout line before exposing command output.
    println!(
        "Landlock: {}",
        if applied { "applied" } else { "unavailable" }
    );
    run_command(command)
}

fn start_relay(port: u16) -> io::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
    thread::Builder::new().spawn(move || {
        let active = Arc::new(());
        for client in listener.incoming().flatten() {
            if Arc::strong_count(&active) <= 16 {
                let active = active.clone();
                let _ = thread::Builder::new().spawn(move || {
                    let _active = active;
                    let _ = forward(client);
                });
            }
        }
    })?;
    Ok(())
}

fn run_command(mut command: Command) -> io::Result<()> {
    let child = command.spawn()?;
    let status = wait_for_shell(child.id())?;
    process::exit(
        status
            .code()
            .unwrap_or_else(|| 128 + status.signal().unwrap_or(0)),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn relay_notifies_proxy_of_disconnect_while_upload_is_blocked() -> io::Result<()> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let mut shell = TcpStream::connect(listener.local_addr()?)?;
        let (client, _) = listener.accept()?;
        let (mut proxy, host) = UnixStream::pair()?;
        proxy.set_nonblocking(true)?;
        loop {
            match proxy.write(&[0; 16384]) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => return Err(error),
            }
        }
        let relay = thread::spawn(move || relay(client, proxy));

        shell.write_all(b"partial request body")?;
        drop(shell);
        // The host is waiting for approval, so it does not drain this socket.
        let mut host_fd = PollFd {
            fd: host.as_raw_fd(),
            events: POLLRDHUP,
            ready: 0,
        };
        // The descriptor stays open and poll may write to host_fd.
        let ready = unsafe { poll(&mut host_fd, 1, 2000) };
        drop(host);
        relay
            .join()
            .map_err(|_| io::Error::other("relay panicked"))??;
        assert_eq!(ready, 1, "proxy did not learn of the client disconnect");
        assert_ne!(host_fd.ready & POLLRDHUP, 0);
        Ok(())
    }

    #[test]
    fn relay_drains_after_client_half_closes() -> io::Result<()> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let mut shell = TcpStream::connect(listener.local_addr()?)?;
        let (client, _) = listener.accept()?;
        let (proxy, mut host) = UnixStream::pair()?;
        let timeout = Some(Duration::from_secs(5));
        shell.set_read_timeout(timeout)?;
        host.set_read_timeout(timeout)?;
        let relay = thread::spawn(move || relay(client, proxy));

        host.write_all(b"connected")?;
        let mut connected = [0; 9];
        shell.read_exact(&mut connected)?;
        assert_eq!(&connected, b"connected");

        // Send more than fits in the relay buffer before the host drains it.
        let sent = vec![b'x'; 512 * 1024];
        shell.set_write_timeout(timeout)?;
        shell.write_all(&sent)?;
        shell.shutdown(Shutdown::Write)?;
        let mut request = Vec::new();
        host.read_to_end(&mut request)?;
        assert_eq!(request, sent);

        host.write_all(b"response")?;
        host.shutdown(Shutdown::Write)?;
        let mut response = Vec::new();
        shell.read_to_end(&mut response)?;
        assert_eq!(response, b"response");
        relay
            .join()
            .map_err(|_| io::Error::other("relay panicked"))?
    }
}
