use std::{
    ffi::OsString,
    io,
    os::fd::AsRawFd,
    path::Path,
    thread,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

pub(super) mod launcher;
#[cfg(test)]
mod sandbox_compatibility;
pub(super) mod seccomp;
pub(in crate::tools::shell) mod toolchains;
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
pub(super) const SETUP_LIMIT: Duration = Duration::from_secs(5);
const STAGING_CHECK_INTERVAL: Duration = Duration::from_millis(50);

pub(super) fn binary() -> Result<&'static Path, String> {
    ["/usr/bin/bwrap", "/bin/bwrap", "/usr/local/bin/bwrap"]
        .into_iter()
        .map(Path::new)
        .find(|path| path.is_file())
        .ok_or_else(|| "Argentic shell requires system Bubblewrap (bwrap)".into())
}

pub(super) fn preflight(network: bool) -> Result<(), String> {
    preflight_mode(network, false)
}

pub(super) fn preflight_mode(network: bool, mcp: bool) -> Result<(), String> {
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
            check_ended: None,
            mounts: &[super::Mount {
                path: dir.path(),
                write: false,
                excludes: None,
                git_objects: None,
            }],
            scratch: None,
            limits: &crate::config::Settings::default().shell(),
            resources: None,
        },
        network.then_some(socket.as_path()),
        None,
        5_000,
        &CancellationToken::new(),
        mcp,
        || (),
    )
    .map_err(|error| error.to_string())
    .and_then(|output| {
        if output.exit_code() == Some(0) {
            Ok(())
        } else {
            Err(output.tool_text())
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

pub(super) fn run<Guard>(
    command: &str,
    filesystem: &Filesystem<'_>,
    proxy: Option<&Proxy>,
    timeout_ms: u64,
    cancel: &CancellationToken,
    admission: impl FnOnce() -> Guard,
) -> Result<super::ShellOutcome, String> {
    let program = binary()?;
    run_inner(
        program,
        command,
        filesystem,
        proxy.map(|proxy| proxy.socket.as_path()),
        proxy,
        timeout_ms,
        cancel,
        false,
        admission,
    )
    .map_err(|e| e.to_string())
}

#[allow(clippy::too_many_arguments)]
fn run_inner<Guard>(
    program: &Path,
    command: &str,
    filesystem: &Filesystem<'_>,
    socket: Option<&Path>,
    proxy: Option<&Proxy>,
    timeout_ms: u64,
    cancel: &CancellationToken,
    mcp: bool,
    admission: impl FnOnce() -> Guard,
) -> io::Result<super::ShellOutcome> {
    let budgets = filesystem.budgets()?;
    let start = Instant::now();
    let timeout = Duration::from_millis(timeout_ms);
    let base = start + timeout;
    let deadline = || {
        if filesystem.check_ended.is_some() {
            base
        } else {
            proxy.map_or(base, |proxy| proxy.clock.deadline(base))
        }
    };
    let arguments = super::BASH_ARGS
        .iter()
        .chain(&[command])
        .map(OsString::from)
        .collect::<Vec<_>>();
    let environment = Default::default();
    let mut sandbox = launcher::launch(
        program,
        filesystem,
        socket,
        proxy,
        launcher::Options {
            arguments: &arguments,
            environment: mcp.then_some(&environment),
            assets: None,
        },
        start + timeout.min(SETUP_LIMIT),
        cancel,
        || {
            if Instant::now() >= deadline() {
                return Err(io::Error::other("Shell command timed out"));
            }
            for budget in &budgets {
                budget.check(cancel, &deadline)?;
            }
            Ok(admission())
        },
    )?;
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
    let mut out = Capture::for_command(filesystem.check_ended.is_some());
    let mut err = Capture::for_command(filesystem.check_ended.is_some());
    let mut next_budget_check = Instant::now() + STAGING_CHECK_INTERVAL;
    let interrupted = || cancel.is_cancelled() || Instant::now() >= deadline();
    let mut status = 'running: loop {
        out.pump(&mut stdout)?;
        err.pump(&mut stderr)?;
        if let Some(status) = sandbox.exited_status()? {
            break Some(status);
        }
        if cancel.is_cancelled() {
            if filesystem.check_ended.is_none() {
                super::super::check_cancel(cancel)?;
            }
            sandbox.close()?;
            break None;
        }
        if Instant::now() >= deadline() {
            sandbox.check_resources(filesystem.resources)?;
            if filesystem.check_ended.is_none() {
                return Err(io::Error::other("Shell command timed out"));
            }
            sandbox.close()?;
            break None;
        }
        if !budgets.is_empty() && Instant::now() >= next_budget_check {
            // Returning here drops Sandbox, which kills PID 1 and waits.
            for budget in &budgets {
                if let Err(error) = budget.check(cancel, &deadline) {
                    if filesystem.check_ended.is_some() && interrupted() {
                        sandbox.close()?;
                        break 'running None;
                    }
                    return Err(error);
                }
            }
            next_budget_check = Instant::now() + STAGING_CHECK_INTERVAL;
        }
        thread::sleep(Duration::from_millis(5));
    };
    let resource_note = match sandbox.check_resources(filesystem.resources) {
        Ok(()) => String::new(),
        Err(error)
            if status.is_some_and(|status| status.success())
                && error
                    .get_ref()
                    .is_some_and(|source| source.is::<crate::tools::ResourceError>()) =>
        {
            format!("Resource note: {error}\n")
        }
        Err(error) => return Err(error),
    };
    if let Some(resources) = filesystem.resources {
        resources.check_staging()?;
    }
    if status.is_some() {
        for budget in &budgets {
            if let Err(error) = budget.check(cancel, &deadline) {
                if filesystem.check_ended.is_some() && interrupted() {
                    status = None;
                    break;
                }
                return Err(error);
            }
        }
    }
    if filesystem.check_ended.is_some() {
        let stopped = status.is_none() && cancel.is_cancelled();
        out.finish(&mut stdout, stopped, interrupted)?;
        err.finish(&mut stderr, stopped, interrupted)?;
    } else {
        out.pump(&mut stdout)?;
        err.pump(&mut stderr)?;
    }
    let truncated = out.truncated || err.truncated;
    let stdout = out.into_text();
    let (landlock, stdout) = if RELAY.is_some() {
        match stdout.split_once('\n') {
            Some((line @ ("Landlock: applied" | "Landlock: unavailable"), rest)) => (line, rest),
            _ => ("Landlock: setup failed", stdout.as_str()),
        }
    } else {
        ("Landlock: helper unavailable", stdout.as_str())
    };
    Ok(super::ShellOutcome {
        status,
        notices: format!("{resource_note}{landlock}\n"),
        stdout: stdout.into(),
        stderr: err.into_text(),
        truncated,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn work_cgroup_strict_shell_refuses_before_launch() {
        use crate::{
            config::Settings,
            policy::{Policy, Preset},
            providers::ToolCall,
            tools::{Registry, ResourceError, WorkResources},
        };
        use serde_json::json;
        use std::sync::Arc;

        let workspace = tempfile::tempdir().unwrap();
        let settings =
            Settings::resolve(&json!({"shellRequireCgroup": true}), &json!({}), &json!({}))
                .unwrap();
        let policy =
            Policy::compile_rules(workspace.path(), None, Some(Preset::Workspace), None, &[])
                .unwrap();
        let registry = Arc::new(
            Registry::new(&[workspace.path().to_owned()], policy, json!(true))
                .unwrap()
                .with_shell()
                .with_writes()
                .with_work_resources(Arc::new(WorkResources::with_reporter(&settings, |_| {}))),
        );
        let error = registry
            .read_tool(
                ToolCall {
                    id: "probe".into(),
                    name: "shell".into(),
                    arguments: json!({"command": "touch marker"}).to_string(),
                },
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(
            ResourceError::from_message(&error),
            Some(ResourceError::WorkResourceUnavailable)
        );
        assert!(!workspace.path().join("marker").exists());
    }

    #[tokio::test]
    async fn work_cgroup_shell_keeps_successful_output_and_writes_after_pid_denial() {
        use crate::{
            policy::{Policy, Preset},
            providers::ToolCall,
            tools::Registry,
        };
        use serde_json::json;
        use std::sync::Arc;

        let Some(resources) = crate::tools::resource::linux::tests::fixture(|_| {}) else {
            return;
        };
        if let Err(error) = preflight(false) {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_CGROUP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let workspace = tempfile::tempdir().unwrap();
        let policy =
            Policy::compile_rules(workspace.path(), None, Some(Preset::Workspace), None, &[])
                .unwrap();
        let registry = Arc::new(
            Registry::new(&[workspace.path().to_owned()], policy, json!(true))
                .unwrap()
                .with_shell()
                .with_writes()
                .with_work_resources(resources),
        );
        let command = r#"python3 -c '
import errno, os
read_end, write_end = os.pipe()
children = []
try:
    for _ in range(48):
        try:
            pid = os.fork()
        except OSError as error:
            assert error.errno == errno.EAGAIN
            break
        if pid == 0:
            os.close(write_end)
            os.read(read_end, 1)
            os._exit(0)
        children.append(pid)
    else:
        raise AssertionError("PID ceiling was not enforced")
finally:
    os.close(write_end)
    for pid in children:
        os.waitpid(pid, 0)
print("handled denial")
with open("marker", "w") as marker:
    marker.write("kept")
'"#;
        let output = registry
            .read_tool(
                ToolCall {
                    id: "pid-denial".into(),
                    name: "shell".into(),
                    arguments: json!({"command": command}).to_string(),
                },
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let output = output.text;
        assert!(output.starts_with("Exit status: 0\n"), "{output}");
        assert!(output.contains("WORK_PID_LIMIT"), "{output}");
        assert!(output.contains("handled denial"), "{output}");
        assert_eq!(
            std::fs::read_to_string(workspace.path().join("marker")).unwrap(),
            "kept"
        );
    }

    #[test]
    fn work_cgroup_shell_reports_oom_as_a_tool_error() {
        let Some(resources) = crate::tools::resource::linux::tests::fixture(|_| {}) else {
            return;
        };
        if let Err(error) = preflight(false) {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_CGROUP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let workspace = tempfile::tempdir().unwrap();
        let error = run(
            "python3 -c 'pages = bytearray(96 * 1024 * 1024); print(len(pages))'",
            &Filesystem {
                check_ended: None,
                mounts: &[super::super::Mount {
                    path: workspace.path(),
                    write: false,
                    excludes: None,
                    git_objects: None,
                }],
                scratch: None,
                limits: &crate::config::Settings::default().shell(),
                resources: Some(&resources),
            },
            None,
            5_000,
            &CancellationToken::new(),
            || (),
        )
        .unwrap_err();
        assert_eq!(
            crate::tools::ResourceError::from_message(&error),
            Some(crate::tools::ResourceError::WorkMemoryLimit)
        );
    }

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
                    check_ended: None,
                    mounts: &[super::super::Mount {
                        path: dir.path(),
                        write: false,
                        excludes: None,
                        git_objects: None,
                    }],
                    scratch: None,
                    limits: &crate::config::Settings::default().shell(),
                    resources: None,
                },
                Some(&socket),
                None,
                5_000,
                &CancellationToken::new(),
                false,
                || (),
            )
            .unwrap()
            .tool_text()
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
        let output = run(r#"for path in /tmp /dev/shm; do
                read -r size blocks <<< "$(stat -f -c '%S %b' "$path")"
                echo "$((size * blocks))"
            done
            ulimit -Hu"#);
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_NPROC, &mut limit) },
            0
        );
        assert!(
            output.contains(&format!(
                "\nstdout:\n67108864\n67108864\n{}\n",
                limit.rlim_max.min(4096),
            )),
            "{output}"
        );
    }
}
