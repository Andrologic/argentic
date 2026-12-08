//! Long-lived Linux stdio transport over the shell's sandbox launcher.
use super::{linux, proxy::Proxy, workspace, Filesystem, Mount};
use crate::{
    config::{Settings, ShellSettings},
    policy::Policy,
    providers::ToolCall,
    tools::{
        ignore::IgnoreFiles, resource::Staging, Registry, ResourceError, ShellNetwork,
        WorkResources, SHELL_NETWORK_PATTERN,
    },
};
use futures::future::BoxFuture;
use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    io,
    path::{Path, PathBuf},
    process::{ChildStderr, ChildStdin, ChildStdout},
    sync::{mpsc, Arc},
    thread,
    time::Instant,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

pub use super::proxy::ToolNetwork;

pub type LivePolicy =
    Arc<dyn Fn() -> BoxFuture<'static, Result<PolicyLease, String>> + Send + Sync>;

pub struct PolicyLease {
    pub policies: Vec<Policy>,
    pub guard: Box<dyn Send + Sync>,
}

pub fn preflight() -> Result<(), String> {
    probe_modes(|network| linux::preflight_mode(network, true))
}

fn probe_modes(probe: impl Fn(bool) -> Result<(), String>) -> Result<(), String> {
    probe(false)?;
    probe(true)
}

pub struct Command {
    pub program: PathBuf,
    pub arguments: Vec<String>,
    pub environment: BTreeMap<String, String>,
    /// An owner-controlled directory containing only verified server assets.
    pub assets: Option<tempfile::TempDir>,
}

pub struct Process {
    launched: Option<(Sandbox, Option<Proxy>)>,
    launch_thread: mpsc::Sender<(Sandbox, Option<Proxy>)>,
    retired: oneshot::Receiver<io::Result<()>>,
}

struct Sandbox {
    process: linux::launcher::Sandbox,
    _roots: Vec<workspace::Snapshot>,
    _assets: Option<tempfile::TempDir>,
    _storage: Staging,
    resources: Arc<WorkResources>,
}

impl Process {
    /// Ceilings for the work that owns this process.
    pub fn resource_limits(&self) -> Option<crate::tools::ResourceEvent> {
        self.launched.as_ref()?.0.resources.limits_in_effect()
    }

    /// Read the work counters after a stdio request, including requests that
    /// failed because their process was killed.
    pub fn resource_error(&mut self) -> Option<ResourceError> {
        let (sandbox, _) = self.launched.as_mut()?;
        let process = &mut sandbox.process;
        let result = process
            .check_resources(Some(&sandbox.resources))
            .and_then(|()| sandbox.resources.check_staging());
        if let Some(group) = sandbox.resources.group.get() {
            if let Ok(events) = group.events() {
                process.events = Some(events);
            }
        }
        result
            .err()
            .and_then(|error| error.get_ref()?.downcast_ref::<ResourceError>().copied())
    }

    pub fn begin_tool(&self, call: &ToolCall) -> Option<ToolNetwork> {
        self.launched.as_ref()?.1.as_ref()?.begin_tool(call)
    }

    pub fn take_pipes(&mut self) -> io::Result<(ChildStdin, ChildStdout, ChildStderr)> {
        let missing = || io::Error::other("Missing MCP stdio pipe");
        let child = &mut self
            .launched
            .as_mut()
            .ok_or_else(missing)?
            .0
            .process
            .supervisor;
        Ok((
            child.stdin.take().ok_or_else(missing)?,
            child.stdout.take().ok_or_else(missing)?,
            child.stderr.take().ok_or_else(missing)?,
        ))
    }

    pub async fn close(mut self) -> io::Result<()> {
        let _ = self.resource_error();
        self.retire();
        (&mut self.retired).await.map_err(io::Error::other)?
    }

    fn retire(&mut self) {
        if let Some(launched) = self.launched.take() {
            let _ = self.launch_thread.send(launched);
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.retire();
    }
}

impl Registry {
    /// Copy the capabilities without retaining the agent's extensions.
    pub fn linux_mcp_registry(&self) -> Result<Arc<Self>, String> {
        let roots = self
            .roots
            .iter()
            .map(|root| {
                root.directory
                    .try_clone()
                    .map(|directory| (root.path.clone(), directory))
            })
            .collect::<io::Result<Vec<_>>>()
            .map_err(|error| error.to_string())?;
        let mut registry =
            Self::with_open_roots(roots, self.policy.to_vec(), serde_json::json!(false))?;
        registry.authorizer = self.authorizer.clone();
        registry.approval_prompts = self.approval_prompts;
        registry.shell_network = self.shell_network;
        registry.shell_staging_directory = self.shell_staging_directory.clone();
        registry.work_resources = self.work_resources.clone();
        registry.direct_resources = self.direct_resources.clone();
        Ok(Arc::new(registry))
    }

    /// Start under the embedding's live policy and work-admission leases.
    pub async fn start_linux_mcp<Guard>(
        self: &Arc<Self>,
        command: Command,
        settings: Settings,
        live: PolicyLease,
        refresh: LivePolicy,
        cancel: CancellationToken,
        before_start: impl FnOnce() -> io::Result<Guard> + Send + 'static,
    ) -> Result<Process, String> {
        let policies = self.policy.iter().chain(&live.policies);
        let mode = self.shell_network;
        if mode == ShellNetwork::Blanket
            && policies
                .clone()
                .any(|policy| policy.first_network_pattern().is_some())
        {
            return Err(SHELL_NETWORK_PATTERN.into());
        }
        let network = policies.clone().all(match mode {
            ShellNetwork::Blanket => Policy::blanket_network,
            ShellNetwork::Intercept => Policy::may_use_network,
        });
        for policy in policies {
            if let Some(conflict) = super::shell_read_conflict(policy, network) {
                return Err(conflict.to_string());
            }
        }
        let registry = self.clone();
        let resources = self.direct_resources(&settings);
        let proxy = network
            .then(|| Proxy::mcp(registry.clone(), refresh, &cancel))
            .transpose()
            .map_err(|error| error.to_string())?;
        let (ready, launched) = oneshot::channel();
        let (keep_alive, dropped) = mpsc::channel();
        let (retired, retire) = oneshot::channel();
        let runtime = tokio::runtime::Handle::current();
        // Bubblewrap's --die-with-parent watches the spawning OS thread.
        // Keep that thread alive for the session, including sandbox cleanup.
        thread::Builder::new()
            .name("argentic-mcp".into())
            .spawn(move || {
                let sandbox = registry.launch_mcp(
                    command,
                    settings.shell(),
                    &live.policies,
                    proxy.as_ref(),
                    &cancel,
                    resources,
                    before_start,
                );
                drop(live.guard);
                let process = sandbox.map(|sandbox| Process {
                    launched: Some((sandbox, proxy)),
                    launch_thread: keep_alive,
                    retired: retire,
                });
                drop(ready.send(process));
                if let Ok((mut sandbox, proxy)) = dropped.recv() {
                    let result = sandbox.process.close();
                    let _runtime = runtime.enter();
                    let network = proxy.map_or(Ok(()), |mut proxy| proxy.join());
                    drop(sandbox);
                    let _ = retired.send(result.and(network));
                }
            })
            .map_err(|error| error.to_string())?;
        launched
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())
    }

    #[allow(clippy::too_many_arguments)]
    fn launch_mcp<Guard>(
        &self,
        command: Command,
        mut limits: ShellSettings,
        live: &[Policy],
        proxy: Option<&Proxy>,
        cancel: &CancellationToken,
        resources: Arc<WorkResources>,
        before_start: impl FnOnce() -> io::Result<Guard>,
    ) -> io::Result<Sandbox> {
        super::super::check_cancel(cancel)?;
        resources.admit()?;
        let parent = self
            .shell_staging_directory
            .clone()
            .unwrap_or_else(std::env::temp_dir);
        let parent = resources
            .staging_path()?
            .unwrap_or(&parent)
            .canonicalize()?;
        limits.toolchains.check(
            self.policy.iter().chain(live),
            self.roots.iter().map(|root| root.path.as_path()),
            &parent,
            cancel,
        )?;
        if workspace::memory_filesystem(&parent)? {
            limits.stage_bytes = limits.stage_bytes.min(128 * 1024 * 1024);
            limits.tmp_bytes = limits.tmp_bytes.min(64 * 1024 * 1024);
        }
        let storage = resources.reserve(limits.stage_bytes * self.roots.len() as u64)?;
        let roots = self
            .roots
            .iter()
            .map(|root| {
                workspace::Snapshot::new(
                    root,
                    workspace::Admission {
                        staging_parent: Some(&parent),
                        writable: false,
                        hash_for_git: false,
                        limits: &limits,
                        cancel,
                    },
                    IgnoreFiles::new(self, root, live, cancel),
                )
            })
            .collect::<io::Result<Vec<_>>>()
            .map_err(|error| resources.staging_error(error))?;
        let mounts = roots
            .iter()
            .map(|snapshot| Mount {
                path: snapshot.path(),
                write: false,
                excludes: None,
                git_objects: None,
            })
            .collect::<Vec<_>>();
        let mut arguments = vec![self.sandbox_path(&command.program)];
        arguments.extend(
            command
                .arguments
                .iter()
                .map(|argument| self.sandbox_path(Path::new(argument))),
        );
        let process = linux::launcher::launch(
            linux::binary().map_err(io::Error::other)?,
            &Filesystem {
                mounts: &mounts,
                scratch: None,
                limits: &limits,
                resources: Some(&resources),
            },
            proxy.map(|proxy| proxy.socket.as_path()),
            proxy,
            linux::launcher::Options {
                arguments: &arguments,
                environment: Some(&command.environment),
                assets: command.assets.as_ref().map(tempfile::TempDir::path),
            },
            Instant::now() + linux::SETUP_LIMIT,
            cancel,
            before_start,
        )?;
        Ok(Sandbox {
            process,
            _roots: roots,
            _assets: command.assets,
            _storage: storage,
            resources,
        })
    }

    fn sandbox_path(&self, path: &Path) -> OsString {
        sandbox_path(self.roots.iter().map(|root| root.path.as_path()), path)
    }
}

/// Translates a host path under an admitted root to its sandbox mount.
/// Host roots are matched first: a host workspace may itself live under a
/// directory such as `/workspace`. Other paths, including the `/mcp` asset
/// mount, pass through unchanged.
fn sandbox_path<'a>(roots: impl Iterator<Item = &'a Path>, path: &Path) -> OsString {
    roots
        .enumerate()
        .filter_map(|(index, root)| {
            path.strip_prefix(root)
                .ok()
                .map(|relative| (index, relative))
        })
        .min_by_key(|(_, relative)| relative.components().count())
        .map_or_else(
            || path.as_os_str().to_owned(),
            |(index, relative)| {
                let root = if index == 0 {
                    "/workspace".into()
                } else {
                    format!("/directories/{index}")
                };
                Path::new(OsStr::new(&root)).join(relative).into_os_string()
            },
        )
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::{policy::Preset, tools::resource::linux::tests as cgroup};

    #[tokio::test]
    async fn work_cgroup_contains_mcp_stdio_descendants_and_reaps_them() {
        let Some(resources) = cgroup::fixture(|_| {}) else {
            return;
        };
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_CGROUP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let workspace = tempfile::tempdir().unwrap();
        let policy =
            Policy::compile_rules(workspace.path(), None, Some(Preset::ReadOnly), None, &[])
                .unwrap();
        let registry = Arc::new(
            Registry::new(
                &[workspace.path().to_owned()],
                policy,
                serde_json::json!(true),
            )
            .unwrap()
            .with_work_resources(resources.clone()),
        );
        let mut process = registry
            .start_linux_mcp(
                Command {
                    program: "/bin/bash".into(),
                    arguments: vec![
                        "-c".into(),
                        "trap '' TERM; sleep 120 & read -r line; wait".into(),
                    ],
                    environment: BTreeMap::new(),
                    assets: None,
                },
                Settings::default(),
                PolicyLease {
                    policies: Vec::new(),
                    guard: Box::new(()),
                },
                Arc::new(|| Box::pin(async { unreachable!() })),
                CancellationToken::new(),
                || Ok(()),
            )
            .await
            .unwrap();
        let (_stdin, _stdout, _stderr) = process.take_pipes().unwrap();
        // Bubblewrap supervisor, relay, Bash, and the TERM-ignoring child.
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while cgroup::processes(&resources) < 4 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), process.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cgroup::processes(&resources), 0);
    }

    #[test]
    fn host_roots_under_sandbox_prefixes_are_translated() {
        let roots = [Path::new("/workspace/project"), Path::new("/mcp/data")];
        let translate = |path: &str| sandbox_path(roots.iter().copied(), Path::new(path));
        assert_eq!(
            translate("/workspace/project/./server"),
            "/workspace/server"
        );
        assert_eq!(
            translate("/workspace/project/src/a.txt"),
            "/workspace/src/a.txt"
        );
        assert_eq!(
            translate("/mcp/data/input.json"),
            "/directories/1/input.json"
        );
        assert_eq!(translate("/mcp/server.py"), "/mcp/server.py");
        assert_eq!(translate("/usr/bin/python3"), "/usr/bin/python3");
    }

    #[test]
    fn preflight_requires_the_network_relay_after_the_offline_probe() {
        let isolated = std::cell::Cell::new(false);
        let result = probe_modes(|network| {
            if network {
                assert!(isolated.get());
                Err("network relay failed".into())
            } else {
                isolated.set(true);
                Ok(())
            }
        });
        assert_eq!(result, Err("network relay failed".into()));
    }
}
