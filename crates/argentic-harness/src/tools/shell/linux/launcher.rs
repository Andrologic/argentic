//! Bubblewrap setup and PID namespace ownership for shell and local MCP.
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, File},
    io::{self, Read, Seek, Write},
    os::fd::{AsRawFd, FromRawFd, RawFd},
    os::unix::process::CommandExt,
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

use super::super::process::nonblocking;
use super::{seccomp, Filesystem, Proxy, RELAY, RELAY_PORT};
use crate::tools::{resource::linux::Leaf, WorkResources};

pub(in crate::tools::shell) fn inheritable(fd: RawFd) -> io::Result<()> {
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

fn close_namespace(process: &File) -> io::Result<()> {
    kill_namespace(process)?;
    while !poll_dead(process)? {
        thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

pub(in crate::tools::shell) struct Sandbox {
    pub(in crate::tools::shell) supervisor: Child,
    namespace: Option<File>,
    check_ended: Option<Arc<AtomicBool>>,
    leaf: Option<Leaf>,
}

impl Sandbox {
    pub(in crate::tools::shell) fn check_resources(
        &mut self,
        resources: Option<&WorkResources>,
    ) -> io::Result<()> {
        match (&mut self.leaf, resources) {
            (Some(leaf), Some(resources)) => leaf.check(resources),
            _ => Ok(()),
        }
    }

    pub(in crate::tools::shell) fn exited_status(&mut self) -> io::Result<Option<ExitStatus>> {
        if let Some(status) = self.supervisor.try_wait()? {
            if self.namespace.as_ref().map_or(Ok(false), poll_dead)? {
                self.confirm_check_end();
                return Ok(Some(status));
            }
        }
        Ok(None)
    }

    fn confirm_check_end(&self) {
        if let Some(ended) = &self.check_ended {
            ended.store(true, Ordering::Release);
        }
    }

    pub(in crate::tools::shell) fn close(&mut self) -> io::Result<()> {
        let mut errors = Vec::new();
        // The kernel kills every descendant as PID 1 exits. Only the
        // supervisor cleanup below relies on the host process group.
        if let Some(namespace) = &self.namespace {
            errors.extend(close_namespace(namespace).err());
        }
        let status = self.supervisor.try_wait();
        if !matches!(status, Ok(Some(_))) {
            errors.extend(status.err());
            // The unreaped supervisor still owns this process group ID.
            if unsafe { libc::kill(-(self.supervisor.id() as i32), libc::SIGKILL) } == -1 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::ESRCH) {
                    errors.push(error);
                }
                errors.extend(self.supervisor.kill().err());
            }
        }
        errors.extend(self.supervisor.wait().err());
        if errors.is_empty() {
            if self.namespace.is_some() {
                self.confirm_check_end();
            }
            Ok(())
        } else {
            Err(io::Error::other(
                errors
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", "),
            ))
        }
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

pub(in crate::tools::shell) struct Options<'a> {
    pub arguments: &'a [OsString],
    pub environment: Option<&'a BTreeMap<String, String>>,
    pub assets: Option<&'a Path>,
}

fn environment_file(values: &BTreeMap<String, String>) -> io::Result<File> {
    let fd = unsafe { libc::memfd_create(c"argentic-mcp-env".as_ptr(), libc::MFD_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut file = unsafe { File::from_raw_fd(fd) };
    for (name, value) in values {
        if name.is_empty() || name.contains(['=', '\0']) || value.contains('\0') {
            return Err(io::Error::other("Invalid MCP environment entry"));
        }
        file.write_all(name.as_bytes())?;
        file.write_all(b"=")?;
        file.write_all(value.as_bytes())?;
        file.write_all(b"\0")?;
    }
    if file.stream_position()? > 128 * 1024 {
        return Err(io::Error::other("MCP environment exceeds 128 KiB"));
    }
    file.rewind()?;
    Ok(file)
}

#[allow(clippy::too_many_arguments)]
pub(in crate::tools::shell) fn launch<Guard>(
    program: &Path,
    filesystem: &Filesystem<'_>,
    socket: Option<&Path>,
    proxy: Option<&Proxy>,
    options: Options<'_>,
    deadline: Instant,
    cancel: &CancellationToken,
    before_start: impl FnOnce() -> io::Result<Guard>,
) -> io::Result<Sandbox> {
    super::super::super::check_cancel(cancel)?;
    let require_landlock = options.environment.is_some()
        || std::env::var("ARGENTIC_REQUIRE_LANDLOCK").as_deref() == Ok("1");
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
    let isolation = filesystem
        .resources
        .and_then(|resources| resources.group.get().map(|group| (resources, group)))
        .map(|(resources, group)| group.leaf(resources).map(|leaf| (group, leaf)))
        .transpose()?;
    let isolated = isolation.is_some();
    let mut child = Command::new(program);
    child
        .env_clear()
        .current_dir("/")
        .stdin(if options.environment.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    child.args([
        "--unshare-all",
        "--unshare-user",
        "--disable-userns",
        "--as-pid-1",
        // No host controlling terminal or terminal descriptor is passed on.
        "--new-session",
        "--die-with-parent",
        "--cap-drop",
        "ALL",
    ]);
    child.args(["--dev", "/dev", "--proc", "/proc"]);
    let tmp_limit = filesystem.limits.tmp_bytes.to_string();
    for path in ["/tmp", "/dev/shm"] {
        child.args(["--size", &tmp_limit, "--tmpfs", path]);
    }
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
    for &system in super::super::RUNTIME_DIRS
        .iter()
        .chain(&[super::super::LOADER_CACHE])
    {
        child.args(["--ro-bind-try", system, system]);
        read_only.push(system.into());
    }
    for path in &filesystem.limits.toolchains.mounts {
        child.arg("--ro-bind").arg(path).arg(path);
        read_only.push(path.to_string_lossy().into_owned());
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
        for &(system, _) in super::super::NETWORK_MOUNTS {
            if let Ok(source) = fs::canonicalize(system) {
                child.arg("--ro-bind").arg(source).arg(system);
                read_only.push(system.into());
            }
        }
    }
    let environment = options.environment.map(environment_file).transpose()?;
    let environment_fd = environment.as_ref().map(AsRawFd::as_raw_fd);
    if let Some(fd) = environment_fd {
        child
            .args(["--perms", "0400", "--file"])
            .arg(fd.to_string())
            .arg("/run/argentic-mcp-env");
    }
    if let Some(assets) = options.assets {
        child.arg("--ro-bind").arg(assets).arg("/mcp");
        read_only.push("/mcp".into());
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
    ]);
    child.arg(filesystem.limits.toolchains.path());
    child.args([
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
        if options.environment.is_some() {
            child.arg("--mcp");
        }
        child.arg("--");
    }
    child.args(options.arguments);
    // Only the execution child gets these descriptors. Ambient host fds stay
    // close-on-exec, and bwrap consumes the sandbox setup descriptors.
    unsafe {
        child.pre_exec(move || {
            for fd in fds
                .into_iter()
                .chain(identity_fds)
                .chain(relay_fd)
                .chain(environment_fd)
            {
                inheritable(fd)?;
            }
            for (resource, ceiling) in [
                (libc::RLIMIT_FSIZE, file_limit as libc::rlim_t),
                // Linux counts real-UID threads across the host. Leave
                // headroom for concurrent work while retaining a hard ceiling.
                (libc::RLIMIT_NPROC, 4096),
                (libc::RLIMIT_NOFILE, 256),
            ] {
                if resource == libc::RLIMIT_NPROC && isolated {
                    continue;
                }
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
    let (supervisor, leaf) = match isolation {
        Some((group, leaf)) => (group.spawn(&leaf, &mut child)?, Some(leaf)),
        None => (child.spawn()?, None),
    };
    let mut sandbox = Sandbox {
        supervisor,
        namespace: None,
        check_ended: filesystem.check_ended.clone(),
        leaf,
    };
    drop(relay);
    drop(environment);
    drop(filter);
    drop(identity);
    drop(info_writer);
    drop(gate_reader);
    let mut info_bytes = Vec::new();
    loop {
        if let Some(status) = sandbox.supervisor.try_wait()? {
            sandbox.check_resources(filesystem.resources)?;
            let mut err = super::super::process::Capture::default();
            if let Some(stderr) = sandbox.supervisor.stderr.as_mut() {
                nonblocking(stderr.as_raw_fd())?;
                err.pump(stderr)?;
            }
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
        super::super::super::check_cancel(cancel)?;
        if Instant::now() >= deadline || info_bytes.len() >= 1024 {
            return Err(io::Error::other("Bubblewrap setup timed out"));
        }
        thread::sleep(Duration::from_millis(5));
    }
    super::super::super::check_cancel(cancel)?;
    let _admission = before_start()?;
    super::super::super::check_cancel(cancel)?;
    gate.write_all(b"1")?;
    Ok(sandbox)
}

/// Build a one-shot, offline /bin/sh call for an already authorized workspace.
/// The runtime owns the process tree and must consume the Landlock startup
/// marker before accepting output. No host paths are resolved from user text.
pub fn linux_workspace_command(
    workspace: Arc<File>,
    script: &str,
    read_only: bool,
) -> io::Result<Command> {
    let helper = RELAY.ok_or_else(|| io::Error::other("Missing Linux Landlock helper"))?;
    let mut relay = tempfile::tempfile()?;
    relay.write_all(helper)?;
    relay.rewind()?;
    let mut filter = tempfile::tempfile()?;
    seccomp::write_filter(&mut filter, false)?;

    let mut child = Command::new(super::binary().map_err(io::Error::other)?);
    child
        .env_clear()
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .args([
            "--unshare-all",
            "--unshare-user",
            "--disable-userns",
            "--as-pid-1",
            "--new-session",
            "--die-with-parent",
            "--cap-drop",
            "ALL",
        ]);
    const RUNTIME: [&str; 5] = ["/bin", "/usr/bin", "/lib", "/usr/lib", "/lib64"];
    for path in RUNTIME {
        child.args(["--ro-bind-try", path, path]);
    }
    child
        .args([
            "--dev-bind",
            "/dev/null",
            "/dev/null",
            if read_only {
                "--ro-bind-fd"
            } else {
                "--bind-fd"
            },
        ])
        .arg(workspace.as_raw_fd().to_string())
        .arg("/workspace")
        .args(["--perms", "0555", "--file"])
        .arg(relay.as_raw_fd().to_string())
        .args([
            "/run/argentic-shell-relay",
            "--remount-ro",
            "/",
            "--chdir",
            "/workspace",
            "--clearenv",
            "--setenv",
            "PATH",
            "/usr/bin:/bin",
            "--seccomp",
        ])
        .arg(filter.as_raw_fd().to_string())
        .args(["--", "/run/argentic-shell-relay", "0", "--require-landlock"]);
    for path in RUNTIME {
        child.args(["--read-only", path]);
    }
    child.args([
        "--read-only",
        "/dev/null",
        if read_only {
            "--read-only"
        } else {
            "--writable"
        },
        "/workspace",
        "--",
        "/bin/sh",
        "-c",
        script,
    ]);
    // SAFETY: Keep all three files alive until spawn. Only fcntl runs after fork.
    unsafe {
        child.pre_exec(move || {
            inheritable(workspace.as_raw_fd())?;
            inheritable(relay.as_raw_fd())?;
            inheritable(filter.as_raw_fd())
        });
    }
    Ok(child)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn close_reaps_supervisor_even_when_namespace_signal_fails() {
        let ended = Arc::new(AtomicBool::new(false));
        let mut sandbox = Sandbox {
            check_ended: Some(ended.clone()),
            supervisor: Command::new("/bin/sleep")
                .arg("120")
                .process_group(0)
                .spawn()
                .unwrap(),
            namespace: Some(File::open("/dev/null").unwrap()),
            leaf: None,
        };
        let close = sandbox.close();
        let reaped = sandbox.supervisor.try_wait().unwrap().is_some();
        if !reaped {
            sandbox.supervisor.kill().unwrap();
            sandbox.supervisor.wait().unwrap();
        }
        assert!(close.is_err());
        assert!(!ended.load(Ordering::Acquire));
        assert!(reaped);
    }
}
