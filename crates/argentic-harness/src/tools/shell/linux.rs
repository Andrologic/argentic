use std::{
    fs::{self, File},
    io::{self, Read, Seek, Write},
    os::fd::{AsRawFd, FromRawFd, RawFd},
    os::unix::process::CommandExt,
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

mod seccomp;
use super::{
    process::{nonblocking, Capture},
    proxy::Proxy,
    Filesystem,
};

pub(super) const RELAY_PORT: u16 = 18999;
#[cfg(argentic_shell_relay)]
const RELAY: Option<&[u8]> = Some(include_bytes!(concat!(
    env!("OUT_DIR"),
    "/argentic-shell-relay"
)));
#[cfg(not(argentic_shell_relay))]
const RELAY: Option<&[u8]> = None;
const SETUP_LIMIT: Duration = Duration::from_secs(5);
const STAGING_CHECK_INTERVAL: Duration = Duration::from_millis(50);

fn binary() -> Result<&'static Path, String> {
    ["/usr/bin/bwrap", "/bin/bwrap", "/usr/local/bin/bwrap"]
        .into_iter()
        .map(Path::new)
        .find(|path| path.is_file())
        .ok_or_else(|| "Argentic shell requires system Bubblewrap (bwrap)".into())
}

pub(super) fn preflight(network: bool) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let socket = dir.path().join("probe.sock");
    let _listener = network
        .then(|| std::os::unix::net::UnixListener::bind(&socket))
        .transpose()
        .map_err(|error| error.to_string())?;
    run_inner(
        binary()?,
        ":",
        &Filesystem {
            mounts: &[super::Mount {
                path: dir.path(),
                write: false,
                excludes: None,
                git_objects: None,
            }],
            scratch: None,
            limits: &crate::config::Settings::default().shell(),
        },
        network.then_some(socket.as_path()),
        None,
        5_000,
        &CancellationToken::new(),
    )
    .map_err(|error| error.to_string())
    .and_then(|output| {
        if output.starts_with("Exit status: 0\n") {
            Ok(())
        } else {
            Err(output)
        }
    })
    .map_err(|error| {
        if network {
            format!("Argentic Linux shell network relay is unavailable: {error}")
        } else {
            format!("Argentic shell sandbox is unavailable: {error}")
        }
    })
}

fn inheritable(fd: RawFd) -> io::Result<()> {
    if unsafe { libc::fcntl(fd, libc::F_SETFD, 0) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn pidfd(pid: i32, supervisor: u32) -> io::Result<File> {
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if fd == -1 {
        return Err(io::Error::last_os_error());
    }
    let process = unsafe { File::from_raw_fd(fd as RawFd) };
    // A failed setup can exit before pidfd_open. Verify the reported PID
    // still belongs to the supervisor before using it as a kill target.
    let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
    let parent = status
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))
        .and_then(|ppid| ppid.trim().parse::<u32>().ok());
    let namespace_pid = status
        .lines()
        .find_map(|line| line.strip_prefix("NSpid:"))
        .and_then(|ids| ids.split_whitespace().last());
    if parent != Some(supervisor) || namespace_pid != Some("1") || poll_dead(&process)? {
        return Err(io::Error::other(
            "Bubblewrap namespace process changed during setup",
        ));
    }
    Ok(process)
}

fn poll_dead(process: &File) -> io::Result<bool> {
    let mut poll = libc::pollfd {
        fd: process.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let result = unsafe { libc::poll(&mut poll, 1, 0) };
    if result == -1 {
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
    Ok(poll.revents & libc::POLLIN != 0)
}

fn kill_namespace(process: &File) -> io::Result<()> {
    let result = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            process.as_raw_fd(),
            libc::SIGKILL,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    };
    if result == -1 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            return Err(error);
        }
    }
    Ok(())
}

struct Sandbox {
    supervisor: Child,
    namespace: Option<File>,
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        if let Some(namespace) = &self.namespace {
            let _ = kill_namespace(namespace);
            while matches!(poll_dead(namespace), Ok(false)) {
                thread::sleep(Duration::from_millis(5));
            }
        }
        if !matches!(self.supervisor.try_wait(), Ok(Some(_))) {
            // Before the setup gate opens there is no model process. After it
            // opens the namespace PID 1 has already been joined above.
            unsafe { libc::kill(-(self.supervisor.id() as i32), libc::SIGKILL) };
        }
        let _ = self.supervisor.wait();
    }
}

pub(super) fn run(
    command: &str,
    filesystem: &Filesystem<'_>,
    proxy: Option<&Proxy>,
    timeout_ms: u64,
    cancel: &CancellationToken,
) -> Result<String, String> {
    let program = binary()?;
    run_inner(
        program,
        command,
        filesystem,
        proxy.map(|proxy| proxy.socket.as_path()),
        proxy,
        timeout_ms,
        cancel,
    )
    .map_err(|e| e.to_string())
}

fn run_inner(
    program: &Path,
    command: &str,
    filesystem: &Filesystem<'_>,
    socket: Option<&Path>,
    proxy: Option<&Proxy>,
    timeout_ms: u64,
    cancel: &CancellationToken,
) -> io::Result<String> {
    super::super::check_cancel(cancel)?;
    let require_landlock = std::env::var("ARGENTIC_REQUIRE_LANDLOCK").as_deref() == Ok("1");
    if require_landlock && RELAY.is_none() {
        return Err(io::Error::other(
            "Landlock is required but the Linux shell helper was unavailable at build time",
        ));
    }
    if socket.is_some() && RELAY.is_none() {
        return Err(io::Error::other(
            "The shell network relay was unavailable at build time. Install a C linker and target libc development files, then run `cargo clean -p argentic-harness` and rebuild Argentic.",
        ));
    }
    let budgets = filesystem.budgets()?;
    let mut filter = tempfile::tempfile()?;
    seccomp::write_filter(&mut filter, socket.is_some())?;
    let (mut info, info_writer) = io::pipe()?;
    let (gate_reader, mut gate) = io::pipe()?;
    nonblocking(info.as_raw_fd())?;
    let relay = RELAY
        .map(|bytes| -> io::Result<File> {
            let mut file = tempfile::tempfile()?;
            file.write_all(bytes)?;
            file.rewind()?;
            Ok(file)
        })
        .transpose()?;
    let relay_fd = relay.as_ref().map(AsRawFd::as_raw_fd);
    // Bubblewrap uses the caller's uid and gid in the namespace by default.
    // These records contain only the synthetic account and no host database.
    let uid = unsafe { libc::getuid() };
    let gid = unsafe { libc::getgid() };
    let identity = [
        (
            "/etc/passwd",
            format!("argentic:x:{uid}:{gid}:Argentic:/tmp:/bin/bash\n"),
        ),
        ("/etc/group", format!("argentic:x:{gid}:\n")),
    ]
    .map(|(path, text)| {
        let mut file = tempfile::tempfile()?;
        file.write_all(text.as_bytes())?;
        file.rewind()?;
        Ok::<_, io::Error>((path, file))
    });
    let [passwd, group] = identity;
    let identity = [passwd?, group?];
    let fds = [
        filter.as_raw_fd(),
        info_writer.as_raw_fd(),
        gate_reader.as_raw_fd(),
    ];
    let identity_fds = identity.each_ref().map(|(_, file)| file.as_raw_fd());
    let file_limit = filesystem.limits.file_bytes;
    let mut child = Command::new(program);
    child
        .env_clear()
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    child.args([
        "--unshare-all",
        "--unshare-user",
        "--disable-userns",
        "--as-pid-1",
        "--new-session",
        "--die-with-parent",
        "--cap-drop",
        "ALL",
    ]);
    child
        .args(["--dev", "/dev", "--proc", "/proc", "--size"])
        .arg(filesystem.limits.tmp_bytes.to_string())
        .args(["--tmpfs", "/tmp"]);
    for ((path, _), fd) in identity.iter().zip(identity_fds) {
        child
            .args(["--perms", "0444", "--file"])
            .arg(fd.to_string())
            .arg(path);
    }
    // Explicit execution prerequisites. Hosts may not place application data
    // or secrets in these system directories. The identity files are synthetic.
    let mut read_only = vec!["/dev".into(), "/proc".into()];
    read_only.extend(identity.iter().map(|(path, _)| path.to_string()));
    // Both paths are private to the sandbox. POSIX semaphores use /dev/shm.
    let mut writable = vec!["/tmp".into(), "/dev/shm".into()];
    for &system in super::RUNTIME_DIRS.iter().chain(&[super::LOADER_CACHE]) {
        child.args(["--ro-bind-try", system, system]);
        read_only.push(system.into());
    }
    if let Some(relay_fd) = relay_fd {
        child
            .args(["--perms", "0555", "--file"])
            .arg(relay_fd.to_string())
            .arg("/run/argentic-shell-relay");
    }
    if let Some(socket) = socket {
        child
            .args(["--ro-bind"])
            .arg(socket)
            .arg("/run/argentic-proxy.sock");
        if let Some(bundle) = proxy.and_then(|proxy| proxy.ca_bundle.as_ref()) {
            child
                .arg("--ro-bind")
                .arg(bundle)
                .arg("/run/argentic-ca.pem");
            read_only.push("/run/argentic-ca.pem".into());
        }
        for &(system, _) in super::NETWORK_MOUNTS {
            if let Ok(source) = fs::canonicalize(system) {
                child.arg("--ro-bind").arg(source).arg(system);
                read_only.push(system.into());
            }
        }
    }
    for (index, mount) in filesystem.mounts.iter().enumerate() {
        let destination = if index == 0 {
            "/workspace".into()
        } else {
            format!("/directories/{index}")
        };
        child
            .arg(if mount.write { "--bind" } else { "--ro-bind" })
            .arg(mount.path)
            .arg(&destination);
        if let Some(objects) = mount.git_objects {
            let objects_destination = format!("/run/argentic-git/{index}");
            child
                .arg("--ro-bind")
                .arg(objects)
                .arg(&objects_destination);
            read_only.push(objects_destination);
        }
        if mount.write {
            writable.push(destination);
        } else {
            read_only.push(destination);
        }
    }
    if let Some(scratch) = filesystem.scratch {
        child.arg("--bind").arg(scratch).arg("/scratch");
        writable.push("/scratch".into());
    }
    child.args([
        "--remount-ro",
        "/",
        "--chdir",
        "/workspace",
        "--clearenv",
        "--setenv",
        "PATH",
        "/usr/bin:/bin",
        "--setenv",
        "HOME",
        "/tmp",
        "--setenv",
        "LANG",
        "C.UTF-8",
        "--setenv",
        "GIT_OPTIONAL_LOCKS",
        "0",
        "--setenv",
        "GIT_CONFIG_NOSYSTEM",
        "1",
    ]);
    if filesystem.scratch.is_some() {
        child.args([
            "--setenv",
            "ARGENTIC_SCRATCH",
            "/scratch",
            "--setenv",
            "CARGO_TARGET_DIR",
            "/scratch/target",
            "--setenv",
            "CARGO_HOME",
            "/scratch/cargo",
            "--setenv",
            "npm_config_cache",
            "/scratch/npm",
            "--setenv",
            "PIP_CACHE_DIR",
            "/scratch/pip",
        ]);
    }
    if let Some(proxy) = proxy {
        for (key, value) in proxy.env() {
            child.args(["--setenv", key, value]);
        }
    }
    for (name, fd) in ["--seccomp", "--info-fd", "--block-fd"]
        .into_iter()
        .zip(fds)
    {
        child.arg(name).arg(fd.to_string());
    }
    child.arg("--");
    if relay_fd.is_some() {
        let port = if socket.is_some() { RELAY_PORT } else { 0 };
        child.args(["/run/argentic-shell-relay", &port.to_string()]);
        if require_landlock {
            child.arg("--require-landlock");
        }
        for path in read_only {
            child.args(["--read-only", &path]);
        }
        for path in writable {
            child.args(["--writable", &path]);
        }
        child.arg("--");
    }
    child.args(super::BASH_ARGS).arg(command);
    // Only the execution child gets these descriptors. Ambient host fds stay
    // close-on-exec, and bwrap consumes the sandbox setup descriptors.
    unsafe {
        child.pre_exec(move || {
            for fd in fds.into_iter().chain(identity_fds).chain(relay_fd) {
                inheritable(fd)?;
            }
            for (resource, ceiling) in [
                (libc::RLIMIT_FSIZE, file_limit as libc::rlim_t),
                (libc::RLIMIT_NPROC, 1024),
                (libc::RLIMIT_NOFILE, 256),
            ] {
                let mut limit = libc::rlimit {
                    rlim_cur: 0,
                    rlim_max: 0,
                };
                if libc::getrlimit(resource, &mut limit) == -1 {
                    return Err(io::Error::last_os_error());
                }
                limit.rlim_max = limit.rlim_max.min(ceiling);
                limit.rlim_cur = limit.rlim_cur.min(limit.rlim_max);
                if libc::setrlimit(resource, &limit) == -1 {
                    return Err(io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }
    let mut sandbox = Sandbox {
        supervisor: child.spawn()?,
        namespace: None,
    };
    drop(relay);
    drop(filter);
    drop(identity);
    drop(info_writer);
    drop(gate_reader);
    let mut stdout = sandbox
        .supervisor
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("Missing Bubblewrap stdout pipe"))?;
    let mut stderr = sandbox
        .supervisor
        .stderr
        .take()
        .ok_or_else(|| io::Error::other("Missing Bubblewrap stderr pipe"))?;
    nonblocking(stdout.as_raw_fd())?;
    nonblocking(stderr.as_raw_fd())?;
    let mut out = Capture::default();
    let mut err = Capture::default();
    let start = Instant::now();
    let timeout = Duration::from_millis(timeout_ms);
    let base = start + timeout;
    let deadline = || proxy.map_or(base, |proxy| proxy.clock.deadline(base));
    let mut info_bytes = Vec::new();
    loop {
        out.pump(&mut stdout)?;
        err.pump(&mut stderr)?;
        if let Some(status) = sandbox.supervisor.try_wait()? {
            err.pump(&mut stderr)?;
            return Err(io::Error::other(format!(
                "Bubblewrap exited during setup ({status}): {}",
                err.into_text()
            )));
        }
        (&mut info)
            .take(1024)
            .read_to_end(&mut info_bytes)
            .or_else(|error| {
                if error.kind() == io::ErrorKind::WouldBlock {
                    Ok(0)
                } else {
                    Err(error)
                }
            })?;
        if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&info_bytes) {
            let pid = value["child-pid"]
                .as_i64()
                .and_then(|pid| i32::try_from(pid).ok())
                .filter(|pid| *pid > 1)
                .ok_or_else(|| io::Error::other("Invalid Bubblewrap child PID"))?;
            sandbox.namespace = Some(pidfd(pid, sandbox.supervisor.id())?);
            break;
        }
        super::super::check_cancel(cancel)?;
        if start.elapsed() >= timeout.min(SETUP_LIMIT) || info_bytes.len() >= 1024 {
            return Err(io::Error::other("Bubblewrap setup timed out"));
        }
        thread::sleep(Duration::from_millis(5));
    }
    super::super::check_cancel(cancel)?;
    if Instant::now() >= deadline() {
        return Err(io::Error::other("Shell command timed out"));
    }
    for budget in &budgets {
        budget.check(cancel, &deadline)?;
    }
    gate.write_all(b"1")?;
    drop(gate);
    let mut next_budget_check = Instant::now() + STAGING_CHECK_INTERVAL;
    let status = loop {
        out.pump(&mut stdout)?;
        err.pump(&mut stderr)?;
        if let Some(status) = sandbox.supervisor.try_wait()? {
            let namespace = sandbox
                .namespace
                .as_ref()
                .ok_or_else(|| io::Error::other("Missing Bubblewrap namespace process"))?;
            if poll_dead(namespace)? {
                break status;
            }
        }
        super::super::check_cancel(cancel)?;
        if Instant::now() >= deadline() {
            return Err(io::Error::other("Shell command timed out"));
        }
        if !budgets.is_empty() && Instant::now() >= next_budget_check {
            // Returning here drops Sandbox, which kills PID 1 and waits.
            for budget in &budgets {
                budget.check(cancel, &deadline)?;
            }
            next_budget_check = Instant::now() + STAGING_CHECK_INTERVAL;
        }
        thread::sleep(Duration::from_millis(5));
    };
    for budget in &budgets {
        budget.check(cancel, &deadline)?;
    }
    out.pump(&mut stdout)?;
    err.pump(&mut stderr)?;
    let status = status
        .code()
        .map_or_else(|| status.to_string(), |code| code.to_string());
    let stdout = out.into_text();
    let (landlock, stdout) = if relay_fd.is_some() {
        match stdout.split_once('\n') {
            Some((line @ ("Landlock: applied" | "Landlock: unavailable"), rest)) => (line, rest),
            _ => ("Landlock: setup failed", stdout.as_str()),
        }
    } else {
        ("Landlock: helper unavailable", stdout.as_str())
    };
    Ok(format!(
        "Exit status: {status}\n{landlock}\nstdout:\n{stdout}\nstderr:\n{}",
        err.into_text()
    ))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[cfg(not(argentic_shell_relay))]
    #[test]
    fn missing_relay_refuses_networking_but_allows_isolated_shell() {
        if binary().is_err() {
            return;
        }
        preflight(false).unwrap();
        let error = preflight(true).unwrap_err();
        assert!(
            error.contains("Install a C linker and target libc development files"),
            "{error}"
        );
    }

    #[cfg(argentic_shell_relay)]
    #[test]
    fn relay_reaps_orphans_and_preserves_shell_status() {
        let program = match binary() {
            Ok(program) => program,
            Err(error) => {
                assert_ne!(
                    std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                    Ok("1"),
                    "{error}"
                );
                return;
            }
        };
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("probe.sock");
        let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        let run = |command| {
            run_inner(
                program,
                command,
                &Filesystem {
                    mounts: &[super::super::Mount {
                        path: dir.path(),
                        write: false,
                        excludes: None,
                        git_objects: None,
                    }],
                    scratch: None,
                    limits: &crate::config::Settings::default().shell(),
                },
                Some(&socket),
                None,
                5_000,
                &CancellationToken::new(),
            )
            .unwrap()
        };
        // The subshell exits while its child still sleeps, making the relay
        // the child's new parent. Keep the main shell alive while it exits.
        let output = run(r#"
            pid=$(bash -c 'sleep 0.2 >/dev/null 2>&1 & echo $!')
            for ((attempt=0; attempt<100; attempt++)); do
                if [[ ! -e /proc/$pid ]]; then
                    echo reaped
                    exit 23
                fi
                sleep 0.02
            done
            exit 1
        "#);
        assert!(
            output.starts_with("Exit status: 23\n") && output.contains("\nstdout:\nreaped\n"),
            "{output}"
        );
        let output = run("kill -TERM $$");
        assert!(output.starts_with("Exit status: 143\n"), "{output}");
    }
}
