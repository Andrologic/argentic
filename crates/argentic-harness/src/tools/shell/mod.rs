#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub(super) mod git;
#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
mod ignore;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub(crate) mod linux;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
mod macos;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub mod mcp;
#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
mod process;
#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
mod proxy;
#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
mod workspace;

use super::{
    Approval, ApprovalSource, DispatchAction, DispatchPolicy, ModelPage, Registry, WorkResources,
};
#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
use crate::policy::Action;
use crate::{
    config::ShellSettings,
    policy::{Effect, Policy},
    providers::ToolCall,
};
use serde::{Deserialize, Serialize};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub(crate) use linux::toolchains::Toolchains as LinuxToolchains;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    command: String,
    #[serde(default = "default_timeout")]
    timeout_ms: u64,
}

fn default_timeout() -> u64 {
    30_000
}

// Keep the launcher and its permission check on the same mount list.
#[cfg(not(target_os = "macos"))]
pub(super) const RUNTIME_DIRS: &[&str] = &[
    "/bin",
    "/usr/bin",
    "/lib",
    "/lib64",
    "/usr/lib",
    "/usr/lib64",
    "/usr/libexec",
    "/usr/include",
    "/etc/alternatives",
    // Debian-family Node loads builtins from here even for a trivial script.
    "/usr/share/nodejs",
    "/usr/share/pkgconfig",
    "/usr/share/locale",
    "/usr/share/zoneinfo",
];
#[cfg(target_os = "linux")]
pub(super) const LOADER_CACHE: &str = "/etc/ld.so.cache";
#[cfg(not(target_os = "macos"))]
const BASE_RUNTIME_FILES: &[(&str, bool)] = &[
    ("/dev", true),
    ("/proc", true),
    ("/etc/ld.so.cache", false),
    ("/etc/passwd", false),
    ("/etc/group", false),
];
#[cfg(not(target_os = "macos"))]
pub(super) const NETWORK_MOUNTS: &[(&str, bool)] = &[
    ("/etc/ssl/certs", true),
    ("/usr/share/ca-certificates", true),
];
#[cfg(target_os = "macos")]
pub(super) const RUNTIME_DIRS: &[&str] = &["/bin", "/usr/bin", "/usr/lib", "/System/Library"];
// dyld reads the root directory entry during startup. Keep this a literal
// so opening any directory below it still needs its own grant.
#[cfg(target_os = "macos")]
pub(super) const BASE_RUNTIME_FILES: &[(&str, bool)] =
    &[("/", false), ("/dev/null", false), ("/dev/urandom", false)];
#[cfg(target_os = "macos")]
pub(super) const NETWORK_MOUNTS: &[(&str, bool)] = &[("/private/etc/ssl", true)];

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
pub(super) const BASH_ARGS: &[&str] = &[
    "/bin/bash", "--noprofile", "--norc", "-c",
    "if /bin/bash --noprofile --norc -n -c \"$1\"; then exec /bin/bash --noprofile --norc -c \"$1\"; else exit 2; fi",
    "argentic-shell",
];

#[derive(Debug, PartialEq, Eq)]
pub enum ShellReadConflict {
    Outside,
    Rule { index: usize, mount: &'static str },
}

impl std::fmt::Display for ShellReadConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Outside => f.write_str(
                "Explicit outside read denial conflicts with required shell runtime mounts",
            ),
            Self::Rule { mount, .. } => write!(
                f,
                "Read restriction overlaps required shell runtime mount {mount}"
            ),
        }
    }
}

pub fn shell_read_conflict(policy: &Policy, network: bool) -> Option<ShellReadConflict> {
    if policy.explicitly_denies_outside_reads() {
        return Some(ShellReadConflict::Outside);
    }
    RUNTIME_DIRS
        .iter()
        .map(|&path| (path, true))
        .chain(BASE_RUNTIME_FILES.iter().copied())
        .chain(NETWORK_MOUNTS.iter().copied().filter(|_| network))
        .filter_map(|(mount, tree)| {
            let index = policy.restricted_read_rule(mount, tree).or_else(|| {
                let source = std::fs::canonicalize(mount).ok()?;
                policy.restricted_read_rule(source.to_str()?, tree)
            })?;
            Some(ShellReadConflict::Rule { index, mount })
        })
        .min_by_key(|conflict| match conflict {
            ShellReadConflict::Rule { index, .. } => *index,
            ShellReadConflict::Outside => unreachable!(),
        })
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ShellNetwork {
    #[default]
    Blanket,
    Intercept,
}

pub const SHELL_NETWORK_PATTERN: &str =
    "Shell network host patterns require the Argentic host setting shellNetwork: \"intercept\"";

pub fn shell_network_allowed(policies: &[Policy], mode: ShellNetwork) -> bool {
    let allows = match mode {
        ShellNetwork::Blanket => Policy::blanket_network,
        ShellNetwork::Intercept => Policy::may_use_network,
    };
    !policies.is_empty() && policies.iter().all(allows)
}

pub fn preflight() -> Result<(), String> {
    preflight_network(false)
}

pub fn preflight_network(network: bool) -> Result<(), String> {
    let _ = network;
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    return linux::preflight(network);
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    return macos::preflight();
    #[cfg(not(any(
    all(target_os = "linux", any(target_arch = "aarch64", target_arch = "x86_64")),
    all(target_os = "macos", target_arch = "aarch64")
)))]
    Err("Argentic shell requires Linux x86-64 or ARM64 with Bubblewrap, or macOS ARM64 with Seatbelt".into())
}

#[cfg_attr(
    not(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    )),
    allow(dead_code)
)]
enum Purpose {
    Tool,
    CompletionCheck {
        read_only: bool,
        process_pending: Arc<AtomicBool>,
    },
}

/// A check may fail before launch or after a confirmed join. Only an unconfirmed
/// process prevents the host from issuing physical-end evidence for the work.
#[derive(Debug)]
pub struct ShellCheckError {
    pub detail: String,
    pub physical_end_confirmed: bool,
}

/// Process status and bounded streams before formatting a model-facing tool result.
#[derive(Debug)]
pub struct ShellOutcome {
    status: Option<std::process::ExitStatus>,
    pub stdout: String,
    pub stderr: String,
    pub truncated: bool,
    notices: String,
}

impl ShellOutcome {
    pub fn exit_code(&self) -> Option<i32> {
        self.status.and_then(|status| status.code())
    }

    fn tool_header(&self) -> String {
        let status = self.status.map_or_else(
            || "timeout".into(),
            |status| {
                status
                    .code()
                    .map_or_else(|| status.to_string(), |code| code.to_string())
            },
        );
        format!("Exit status: {status}\n{}", self.notices)
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    fn tool_text(&self) -> String {
        super::output::shell::shell_text(&self.tool_header(), &self.stdout, &self.stderr)
    }
}

impl Registry {
    pub(super) async fn shell(
        self: &Arc<Self>,
        call: ToolCall,
        cancel: CancellationToken,
        tracker: &TaskTracker,
        output: &super::ToolOutput,
        settings: &crate::config::Settings,
    ) -> Result<ModelPage, String> {
        let args: Arguments = serde_json::from_str(&call.arguments)
            .map_err(|_| "Use shell with command and optional timeout_ms (milliseconds).")?;
        self.run_shell(
            call,
            args,
            cancel,
            tracker,
            output,
            settings,
            Purpose::Tool,
            |mut outcome, output| {
                if output.earlier_shell_is_stale() {
                    outcome.notices.insert_str(
                        0,
                        "Earlier shell results predate changes published by this command.\n",
                    );
                }
                let mut page =
                    output.shell_page(&outcome.tool_header(), &outcome.stdout, &outcome.stderr);
                page.capture_limited = outcome.truncated;
                page
            },
        )
        .await
    }

    /// Run a host-reserved check through the same root gates, policy and work resources as Bash.
    /// The caller owns the worker until it joins, including after cancellation.
    pub async fn completion_check(
        self: &Arc<Self>,
        id: String,
        command: String,
        timeout_ms: u64,
        read_only: bool,
        cancel: CancellationToken,
        settings: &crate::config::Settings,
    ) -> Result<ShellOutcome, ShellCheckError> {
        let call = ToolCall {
            id,
            name: "shell".into(),
            arguments: serde_json::json!({"command":command,"timeout_ms":timeout_ms}).to_string(),
        };
        let process_pending = Arc::new(AtomicBool::new(false));
        self.run_shell(
            call,
            Arguments {
                command,
                timeout_ms,
            },
            cancel,
            &TaskTracker::new(),
            &super::ToolOutput::default(),
            settings,
            Purpose::CompletionCheck {
                read_only,
                process_pending: process_pending.clone(),
            },
            |outcome, _| outcome,
        )
        .await
        .map_err(|detail| ShellCheckError {
            detail,
            physical_end_confirmed: !process_pending.load(Ordering::Acquire),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_shell<T: Send + 'static>(
        self: &Arc<Self>,
        call: ToolCall,
        args: Arguments,
        cancel: CancellationToken,
        tracker: &TaskTracker,
        output: &super::ToolOutput,
        settings: &crate::config::Settings,
        purpose: Purpose,
        finish: impl FnOnce(ShellOutcome, &super::ToolOutput) -> T + Send + 'static,
    ) -> Result<T, String> {
        if !self.toolbox.shell {
            return Err("Shell tool is disabled".into());
        }
        if !(1..=300_000).contains(&args.timeout_ms) {
            return Err("Shell timeout_ms must be between 1 and 300000".into());
        }
        let parsed = crate::policy::parse_shell(&args.command)?;
        let effect = self
            .policy
            .iter()
            .map(|policy| policy.parsed_shell_effect(&parsed))
            .max()
            .unwrap_or(Effect::Deny);
        if matches!(purpose, Purpose::CompletionCheck { .. }) && effect != Effect::Allow {
            return Err("Completion check requires unconditional shell permission".into());
        }
        if effect != Effect::Deny {
            self.shell_network_for(None)?;
        }
        let approved_by = self
            .authorize_action(effect, &call, Approval::Shell(&args.command), &cancel)
            .await?
            .approved_by;
        // Take every root's gate in path order so overlapping calls cannot
        // deadlock. Identical roots share a gate.
        let mut roots: Vec<_> = self.roots.iter().zip(&self.root_gates).collect();
        roots.sort_unstable_by(|(left, _), (right, _)| left.path.cmp(&right.path));
        roots.dedup_by(|(left, _), (right, _)| left.path == right.path);
        let mut guards = Vec::with_capacity(roots.len());
        for (_, gate) in roots {
            guards.push(tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err("Shell command cancelled".into()),
                guard = gate.clone().write_owned() => guard,
            });
        }
        let admission = self
            .lock_dispatch(
                &call,
                &[DispatchAction {
                    action: Approval::Shell(&args.command),
                    approved_by,
                }],
                &cancel,
            )
            .await?;
        let registry = self.clone();
        let output = output.clone();
        let span = tracing::Span::current();
        let limits = settings.shell();
        let resources = output
            .work_resources
            .clone()
            .unwrap_or_else(|| registry.direct_resources(settings));
        tracker
            .spawn_blocking(move || {
                let _entered = span.enter();
                let _guards = guards;
                let outcome = run(
                    registry,
                    &args,
                    &call,
                    (admission, approved_by),
                    &cancel,
                    &output,
                    &limits,
                    &resources,
                    purpose,
                )?;
                Ok(finish(outcome, &output))
            })
            .await
            .map_err(|e| e.to_string())?
    }

    fn shell_network_for(&self, live: Option<&Policy>) -> Result<bool, String> {
        let network = shell_network_allowed(&self.policy, self.shell_network)
            && live.is_none_or(|policy| {
                shell_network_allowed(std::slice::from_ref(policy), self.shell_network)
            });
        for policy in self.policy.iter().chain(live) {
            if self.shell_network == ShellNetwork::Blanket
                && policy.first_network_pattern().is_some()
            {
                return Err(SHELL_NETWORK_PATTERN.into());
            }
            if let Some(conflict) = shell_read_conflict(policy, network) {
                return Err(conflict.to_string());
            }
        }
        Ok(network)
    }
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
fn recheck_shell(
    policy: &DispatchPolicy,
    command: &str,
    approved_by: Option<ApprovalSource>,
) -> Result<(), String> {
    if approved_by == Some(ApprovalSource::Model)
        && policy
            .policy
            .as_ref()
            .is_some_and(|layer| layer.person_required)
    {
        return Err("Shell requires human approval under the current policy".into());
    }
    match policy
        .policy
        .as_ref()
        .map(|policy| policy.shell_effect(command))
    {
        Some(Effect::Deny) => Err("Shell permission denied by current policy".into()),
        Some(Effect::Ask) if approved_by.is_none() => {
            Err("Shell permission denied by current policy".into())
        }
        _ => Ok(()),
    }
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
pub(super) struct Scratch {
    directory: Option<tempfile::TempDir>,
    key: ring::digest::Digest,
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
impl Scratch {
    fn new(parent: &std::path::Path, key: ring::digest::Digest) -> std::io::Result<Self> {
        Ok(Self {
            directory: Some(tempfile::tempdir_in(parent)?),
            key,
        })
    }

    fn path(&self) -> Option<&std::path::Path> {
        self.directory.as_ref().map(tempfile::TempDir::path)
    }

    fn close(&mut self) -> std::io::Result<()> {
        self.directory
            .take()
            .map_or(Ok(()), workspace::remove_temp_dir)
    }
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
struct Mount<'a> {
    path: &'a std::path::Path,
    write: bool,
    excludes: Option<&'a ignore::Excludes>,
    #[cfg(target_os = "linux")]
    git_objects: Option<&'a std::path::Path>,
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
struct Filesystem<'a> {
    check_ended: Option<Arc<AtomicBool>>,
    mounts: &'a [Mount<'a>],
    scratch: Option<&'a std::path::Path>,
    limits: &'a ShellSettings,
    #[cfg(target_os = "linux")]
    resources: Option<&'a WorkResources>,
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
impl Filesystem<'_> {
    fn budgets(&self) -> std::io::Result<Vec<workspace::Budget<'_>>> {
        let mut budgets = self
            .mounts
            .iter()
            .filter(|mount| mount.write)
            .map(|mount| {
                workspace::Budget::open(
                    mount.path,
                    mount.excludes,
                    self.limits,
                    self.limits.stage_bytes,
                )
            })
            .collect::<std::io::Result<Vec<_>>>()?;
        if let Some(path) = self.scratch {
            budgets.push(workspace::Budget::open(
                path,
                None,
                self.limits,
                self.limits.scratch_bytes,
            )?);
        }
        Ok(budgets)
    }
}

/// Verify the resource and toolchain ceilings required by a host check before admitting the work.
pub fn qualify_check_resources(
    settings: &crate::config::Settings,
    policies: &[Policy],
    roots: &[&std::path::Path],
    read_only: bool,
    staging: Option<&std::path::Path>,
) -> Result<(), String> {
    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    {
        let resources = Arc::new(WorkResources::with_reporter(settings, |_| {}));
        let parent = staging_parent(
            &resources,
            staging,
            &settings.shell(),
            policies.iter(),
            roots.iter().copied(),
            &CancellationToken::new(),
        )?;
        let in_memory = workspace::memory_filesystem(&parent).map_err(|error| error.to_string())?;
        let limits = settings.shell().for_staging(in_memory);
        let mut disk = 0;
        let mut all_readable = true;
        let mut workspace_writable = false;
        for (index, root) in roots.iter().enumerate() {
            let zone = if index == 0 {
                crate::policy::Zone::Workspace
            } else {
                crate::policy::Zone::Outside
            };
            let permits = |action, path: &std::path::Path| {
                policies
                    .iter()
                    .all(|policy| policy.blanket_allows_mount(action, path, zone))
            };
            let read = permits(Action::Read, root);
            let write = !read_only && read && permits(Action::Write, root);
            all_readable &= read;
            workspace_writable |= index == 0 && write;
            disk += limits.root_reservation(write);
            let directory = cap_std::fs::Dir::open_ambient_dir(root, cap_std::ambient_authority())
                .map_err(|error| error.to_string())?;
            #[cfg(target_os = "linux")]
            if limits.git
                && permits(Action::Read, &root.join(".git"))
                && git::is_checkout(&directory)
            {
                resources
                    .retain_shell_storage(
                        false,
                        limits.stage_bytes.min(git::MAX_BYTES) * roots.len() as u64,
                    )
                    .map_err(|error| error.to_string())?;
            }
            drop(directory);
        }
        if all_readable && workspace_writable && !in_memory {
            disk += limits.scratch_bytes;
        }
        let _reservation = resources.reserve(disk).map_err(|error| error.to_string())?;
        // Staging needs a writable directory even for a read-only workspace.
        tempfile::tempdir_in(parent)
            .and_then(|dir| dir.close())
            .map_err(|error| error.to_string())
    }
    #[cfg(not(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    )))]
    {
        let _ = (settings, policies, roots, read_only, staging);
        preflight()
    }
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
impl ShellSettings {
    fn for_staging(mut self, in_memory: bool) -> Self {
        if in_memory {
            const MEMORY_TREE_BYTES: u64 = 128 * 1024 * 1024;
            self.stage_bytes = self.stage_bytes.min(MEMORY_TREE_BYTES);
            self.scratch_bytes = self.scratch_bytes.min(MEMORY_TREE_BYTES);
            self.file_bytes = self.file_bytes.min(MEMORY_TREE_BYTES);
            self.tmp_bytes = self.tmp_bytes.min(64 * 1024 * 1024);
        }
        self
    }

    fn root_reservation(&self, write: bool) -> u64 {
        if !write {
            return self.stage_bytes;
        }
        self.stage_bytes
            + self.scratch_bytes
            + if cfg!(target_os = "linux") {
                self.stage_bytes.min(512 * 1024 * 1024)
            } else {
                0
            }
    }
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
fn staging_parent<'a>(
    resources: &WorkResources,
    staging: Option<&std::path::Path>,
    limits: &ShellSettings,
    policies: impl Iterator<Item = &'a Policy> + Clone,
    roots: impl Iterator<Item = &'a std::path::Path> + Clone,
    cancel: &CancellationToken,
) -> Result<std::path::PathBuf, String> {
    #[cfg(target_os = "macos")]
    let _ = (limits, policies, roots, cancel);
    resources.admit().map_err(|error| error.to_string())?;
    let parent = staging
        .map(std::path::Path::to_path_buf)
        .unwrap_or_else(std::env::temp_dir);
    #[cfg(target_os = "linux")]
    let parent = resources
        .staging_path()
        .map_err(|error| error.to_string())?
        .unwrap_or(&parent);
    let parent = parent
        .canonicalize()
        .map_err(|error| resources.staging_error(error).to_string())?;
    #[cfg(target_os = "linux")]
    limits
        .toolchains
        .check(policies, roots, &parent, cancel)
        .map_err(|error| error.to_string())?;
    Ok(parent)
}

#[allow(clippy::too_many_arguments)]
fn run(
    registry: Arc<Registry>,
    args: &Arguments,
    call: &ToolCall,
    (admission, approved_by): (DispatchPolicy, Option<ApprovalSource>),
    cancel: &CancellationToken,
    output: &super::ToolOutput,
    limits: &ShellSettings,
    resources: &Arc<WorkResources>,
    purpose: Purpose,
) -> Result<ShellOutcome, String> {
    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    {
        recheck_shell(&admission, &args.command, approved_by)?;
        let network = registry.shell_network_for(admission.policy.as_ref())?;
        let parent = staging_parent(
            resources,
            registry.shell_staging_directory.as_deref(),
            limits,
            registry.policy.iter().chain(admission.policy.iter()),
            registry.roots.iter().map(|root| root.path.as_path()),
            cancel,
        )?;
        let in_memory = workspace::memory_filesystem(&parent).map_err(|error| error.to_string())?;
        let limits = limits.clone().for_staging(in_memory);
        let limits = &limits;
        struct StagedRoot {
            snapshot: workspace::Snapshot,
            _storage: super::resource::Staging,
            write: bool,
            #[cfg(target_os = "linux")]
            git_objects: Result<Option<git::Prepared>, String>,
        }
        let staging = tracing::info_span!("argentic.shell.staging").entered();
        let mut snapshots = Vec::with_capacity(registry.roots.len());
        let mut all_readable = true;
        #[cfg(target_os = "linux")]
        let mut git_baselines = resources
            .shell_git_baselines
            .lock()
            .map_err(|_| "Shell Git baseline lock is unavailable")?;
        for root in &registry.roots {
            let permits_mount = |action, path: &std::path::Path| {
                registry
                    .policy
                    .iter()
                    .chain(admission.policy.iter())
                    .all(|policy| {
                        policy.blanket_allows_mount(action, path, registry.base_zone(path))
                    })
            };
            let read = permits_mount(Action::Read, &root.path);
            all_readable &= read;
            let write = !matches!(
                purpose,
                Purpose::CompletionCheck {
                    read_only: true,
                    ..
                }
            ) && registry.toolbox.writes
                && !admission.read_only
                && read
                && permits_mount(Action::Write, &root.path);
            // Reserve before creating the copy. A writable root has separate
            // limits for publishable and excluded files.
            let disk = limits.root_reservation(write);
            let storage = resources.reserve(disk).map_err(|error| error.to_string())?;
            #[cfg(target_os = "linux")]
            let hash_for_git = limits.git
                && permits_mount(Action::Read, &root.path.join(".git"))
                && git::is_checkout(&root.directory);
            #[cfg(target_os = "macos")]
            let hash_for_git = false;
            let ignore_files = super::ignore::IgnoreFiles::new(
                &registry,
                root,
                admission.policy.as_slice(),
                cancel,
            );
            let recent_reads: Vec<_> = output
                .recent_reads
                .iter()
                .filter(|(index, path)| {
                    *index == snapshots.len()
                        && !admission.read_approval_required
                        && ignore_files.can_read(path)
                })
                .map(|(_, path)| path.as_path())
                .collect();
            let snapshot = workspace::Snapshot::new(
                root,
                workspace::Admission {
                    staging_parent: Some(&parent),
                    recent_reads: &recent_reads,
                    writable: write,
                    hash_for_git,
                    limits,
                    cancel,
                },
                ignore_files,
            )
            .map_err(|error| resources.staging_error(error).to_string())?;
            #[cfg(target_os = "linux")]
            let git_objects = {
                let index = snapshots.len();
                if hash_for_git {
                    resources
                        .retain_shell_storage(
                            false,
                            limits.stage_bytes.min(git::MAX_BYTES) * registry.roots.len() as u64,
                        )
                        .map_err(|error| error.to_string())?;
                    let prepared = git_baselines.prepare(
                        index,
                        &snapshot,
                        limits,
                        cancel,
                        resources,
                        Some(git::Access {
                            registry: &registry,
                            admission: &admission,
                            output,
                        }),
                    );
                    if let Err(error) = &prepared {
                        if cancel.is_cancelled()
                            || error
                                .get_ref()
                                .is_some_and(|e| e.is::<super::ResourceError>())
                        {
                            return Err(error.to_string());
                        }
                    }
                    prepared
                        .map_err(|error| {
                            format!("Shell workspace root {index}, Git unavailable ({error})")
                        })
                        .map(Some)
                } else {
                    git_baselines.remove(index);
                    Ok(None)
                }
            };
            snapshots.push(StagedRoot {
                snapshot,
                _storage: storage,
                write,
                #[cfg(target_os = "linux")]
                git_objects,
            });
        }
        #[cfg(target_os = "linux")]
        drop(git_baselines);
        // Keep only the cache for the current access mode. Build products can
        // contain copies of project files and executable code.
        let previous_scratch = resources
            .shell_scratch
            .lock()
            .map_err(|_| "Shell scratch lock is unavailable")?
            .take();
        let mut scratch = if all_readable && snapshots[0].write && !in_memory {
            resources
                .retain_shell_storage(true, limits.scratch_bytes)
                .map_err(|error| error.to_string())?;
            let key = ring::digest::digest(
                &ring::digest::SHA256,
                format!(
                    "{network:?}{:?}{:?}{limits:?}",
                    registry.shell_network, admission.policy
                )
                .as_bytes(),
            );
            Some(match previous_scratch {
                Some(scratch) if scratch.key.as_ref() == key.as_ref() => scratch,
                _ => Scratch::new(&parent, key).map_err(|error| error.to_string())?,
            })
        } else {
            None
        };
        let mounts = snapshots
            .iter()
            .map(|staged| Mount {
                path: staged.snapshot.path(),
                write: staged.write,
                excludes: Some(&staged.snapshot.excludes),
                #[cfg(target_os = "linux")]
                git_objects: staged
                    .git_objects
                    .as_ref()
                    .ok()
                    .and_then(Option::as_ref)
                    .map(|view| view.objects.as_path()),
            })
            .collect::<Vec<_>>();
        let filesystem = Filesystem {
            check_ended: matches!(purpose, Purpose::CompletionCheck { .. })
                .then(|| Arc::new(AtomicBool::new(false))),
            mounts: &mounts,
            scratch: scratch.as_ref().and_then(Scratch::path),
            limits,
            #[cfg(target_os = "linux")]
            resources: Some(resources),
        };
        drop(staging);
        #[cfg(target_os = "macos")]
        drop(admission);
        let mut proxy = network
            .then(|| {
                proxy::Proxy::start(
                    registry.clone(),
                    args.command.clone(),
                    approved_by,
                    call.clone(),
                    cancel,
                )
            })
            .transpose()
            .map_err(|error| format!("Argentic proxy is unavailable: {error}"))?;
        #[cfg(target_os = "linux")]
        let run = linux::run;
        #[cfg(target_os = "macos")]
        let run = macos::run;
        if let Purpose::CompletionCheck {
            process_pending, ..
        } = &purpose
        {
            process_pending.store(true, Ordering::Release);
        }
        let outcome = tracing::info_span!("argentic.shell.launch").in_scope(|| {
            run(
                &args.command,
                &filesystem,
                proxy.as_ref(),
                args.timeout_ms,
                cancel,
                // Hold the policy lease through the Bubblewrap startup gate.
                #[cfg(target_os = "linux")]
                || admission,
            )
        });
        if let Purpose::CompletionCheck {
            process_pending, ..
        } = &purpose
        {
            if let Some(proxy) = proxy.as_mut() {
                proxy.join().map_err(|error| error.to_string())?;
            }
            if filesystem
                .check_ended
                .as_ref()
                .is_some_and(|ended| ended.load(Ordering::Acquire))
            {
                process_pending.store(false, Ordering::Release);
            }
        }
        drop(proxy);
        let _publication_span = tracing::info_span!("argentic.shell.publication").entered();
        let result = outcome.and_then(|mut outcome| {
            if outcome.status.is_none() {
                if !cancel.is_cancelled() {
                    outcome.stderr.push_str("\nCHECK_TIMEOUT: Host completion-check time limit expired");
                }
                return Ok((outcome, None, Vec::new()));
            }
            let publication =
                tokio::runtime::Handle::current().block_on(registry.lock_dispatch(
                    call,
                    &[DispatchAction {
                        action: Approval::Shell(&args.command),
                        approved_by,
                    }],
                    cancel,
                ))?;
            recheck_shell(&publication, &args.command, approved_by)?;
            let mut pending = Vec::new();
            let mut notices = String::new();
            // Report the staging decision even if the command recreated the
            // file or changed the rules. Check access again under the new lease.
            let excluded = output.recent_reads.iter().filter_map(|(index, path)| {
                let reason = snapshots.get(*index)?.snapshot.notices.excluded_reads.get(path)?;
                let root = &registry.roots[*index];
                (!publication.read_approval_required
                    && registry.live_path_effect(&publication, root, Action::Read, &root.absolute(path)) == Effect::Allow)
                    .then_some((index, path, reason))
            });
            for (index, path, reason) in excluded.take(3) {
                use std::fmt::Write as _;
                let _ = writeln!(
                    notices,
                    "Shell staging omitted previously read {path:?} in root {index} ({reason})."
                );
            }
            if in_memory {
                notices.push_str(
                    "Shell staging is on a memory filesystem, tree budgets capped at 128 MiB and reusable scratch disabled.\n",
                );
            }
            let mut discarded = 0;
            for (index, (root, staged)) in registry.roots.iter().zip(&mut snapshots).enumerate() {
                #[cfg(target_os = "linux")]
                match &staged.git_objects {
                    Ok(Some(view)) => {
                        notices.push_str(&view.notice);
                        notices.push('\n');
                    }
                    Err(message) => {
                        notices.push_str(message);
                        notices.push('\n');
                    }
                    Ok(None) => {}
                }
                let snapshot = &mut staged.snapshot;
                if staged.write {
                    #[cfg(target_os = "linux")]
                    let absolute_alias = Some(if index == 0 {
                        std::path::PathBuf::from(super::SHELL_WORKSPACE)
                    } else {
                        std::path::PathBuf::from(format!("/directories/{index}"))
                    });
                    #[cfg(target_os = "macos")]
                    let absolute_alias: Option<std::path::PathBuf> = None;
                    let changes = snapshot
                        .changes(root, limits, cancel, absolute_alias.as_deref(), |path, action| {
                            registry.live_path_effect(&publication, root, action, &root.absolute(path))
                        })
                        .map_err(|error| {
                            format!("Shell workspace publication: root {index}, {error}. No changes published.")
                        })?;
                    pending.extend(changes.into_iter().map(|change| (index, root, change)));
                }
                if let Some(reason) = snapshot.excludes.sampling_limit.get() {
                    use std::fmt::Write as _;
                    let _ = writeln!(
                        notices,
                        "Shell workspace root {index}, {reason} during sampling. Unclassified paths counted against both storage budgets."
                    );
                }
                discarded += snapshot.notices.discarded();
                snapshot.notices.write_to(&mut notices, index);
            }
            outcome.notices.insert_str(0, &notices);
            if discarded != 0 {
                outcome.notices.insert_str(0, &format!(
                    "Publication status: partial ({} applied, {discarded} discarded)\n", pending.len()
                ));
            }
            registry.check_guidance(
                pending.iter().map(|(index, _, change)| (*index, change)),
                &publication, output, cancel, true,
            )?;
            Ok((outcome, Some(publication), pending))
        });
        let mut cleanup_errors = Vec::new();
        for staged in snapshots {
            let path = staged.snapshot.path().to_owned();
            if let Err(error) = staged.snapshot.close() {
                cleanup_errors.push(format!("{}: {error}", path.display()));
            }
        }
        let result = cleanup_result(result, cleanup_errors);
        if result.is_err() {
            let errors = scratch
                .as_mut()
                .and_then(|dir| dir.close().err())
                .map(|error| format!("shell scratch: {error}"))
                .into_iter()
                .collect();
            return cleanup_result(result.map(|(outcome, _, _)| outcome), errors);
        }
        let result = result?;
        let (outcome, _publication, pending) = result;
        super::mutation::publish(
            pending
                .iter()
                .map(|(index, root, change)| (*index, *root, change)),
            cancel,
            output,
            registry.publication_journal.as_deref(),
            |mut error| {
                error.detail.insert_str(0, "Shell workspace publication: ");
                output.publication_error(&call.id, error)
            },
        )?;
        #[cfg(target_os = "linux")]
        if limits.git && !pending.is_empty() {
            git::published(
                resources,
                pending.iter().map(|(index, _, change)| (*index, change)),
            );
        }
        if let Some(scratch) = scratch {
            let mut slot = resources
                .shell_scratch
                .lock()
                .map_err(|_| "Shell scratch lock is unavailable")?;
            *slot = Some(scratch);
        }
        Ok(outcome)
    }
    #[cfg(not(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    )))]
    {
        let _ = (
            registry,
            args,
            call,
            approved_by,
            admission,
            cancel,
            output,
            limits,
            resources,
            purpose,
        );
        preflight()?;
        unreachable!()
    }
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
fn cleanup_result<T>(result: Result<T, String>, errors: Vec<String>) -> Result<T, String> {
    if errors.is_empty() {
        return result;
    }
    let cleanup = format!(
        "Shell temporary directory cleanup failed: {}",
        errors.join(", ")
    );
    match result {
        Ok(_) => Err(cleanup),
        Err(error) => Err(format!("{error}\n{cleanup}")),
    }
}

#[cfg(all(
    test,
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod dispatch_tests {
    use super::*;
    use crate::{
        policy::{Preset, Rule},
        tools::Authorizer,
    };
    use std::time::Duration;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::{Notify, RwLock},
    };

    struct LivePolicy {
        approved: Notify,
        allowed: Arc<RwLock<bool>>,
    }

    #[async_trait::async_trait]
    impl Authorizer for LivePolicy {
        async fn approve(
            &self,
            _: &ToolCall,
            action: Approval<'_>,
            _: &CancellationToken,
        ) -> Result<bool, String> {
            assert!(matches!(action, Approval::Shell(_)));
            self.approved.notify_one();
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
                    action: Approval::Shell(_),
                    approved_by: Some(ApprovalSource::Person),
                }]
            ));
            let guard = self.allowed.clone().read_owned().await;
            if !*guard {
                return Err("Shell permission denied by current policy".into());
            }
            Ok(DispatchPolicy::new(guard))
        }
    }

    fn setup(path: &std::path::Path, network: bool) -> (Arc<Registry>, Arc<LivePolicy>) {
        let mut rules = vec![Rule {
            action: Action::Shell,
            pattern: None,
            effect: Effect::Ask,
        }];
        if network {
            rules.push(Rule {
                action: Action::Network,
                pattern: Some("127.0.0.1".into()),
                effect: Effect::Allow,
            });
        }
        let policy =
            Policy::compile_rules(path, None, Some(Preset::Workspace), None, &rules).unwrap();
        let live = Arc::new(LivePolicy {
            approved: Notify::new(),
            allowed: Arc::new(RwLock::new(true)),
        });
        let registry = Registry::new(&[path.to_owned()], policy, serde_json::json!(true))
            .unwrap()
            .with_writes()
            .with_shell()
            .with_shell_network(ShellNetwork::Intercept)
            .with_authorizer(live.clone());
        (Arc::new(registry), live)
    }

    #[tokio::test]
    async fn cancelling_a_check_waiting_for_its_root_confirms_no_process_started() {
        let root = tempfile::tempdir().unwrap();
        let policy =
            Policy::compile_rules(root.path(), None, Some(Preset::Workspace), None, &[]).unwrap();
        let registry = Arc::new(
            Registry::new(&[root.path().into()], policy, serde_json::json!(true))
                .unwrap()
                .with_shell()
                .with_writes(),
        );
        let _gate = registry.root_gates[0].clone().write_owned().await;
        let cancel = CancellationToken::new();
        let settings = crate::config::Settings::default();
        let check = registry.completion_check(
            "check".into(),
            "touch marker".into(),
            30000,
            false,
            cancel.clone(),
            &settings,
        );
        tokio::pin!(check);
        tokio::select! {
            biased;
            result = &mut check => panic!("check did not wait for the gate: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        cancel.cancel();
        let error = tokio::time::timeout(Duration::from_secs(1), check)
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.physical_end_confirmed);
        assert!(error.detail.contains("cancelled"));
        assert!(!root.path().join("marker").exists());
    }

    #[tokio::test]
    async fn completion_check_timeout_returns_streams_after_join_and_discards_writes() {
        if let Err(reason) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{reason}"
            );
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let policy =
            Policy::compile_rules(root.path(), None, Some(Preset::Workspace), None, &[]).unwrap();
        let registry = Arc::new(
            Registry::new(&[root.path().into()], policy, serde_json::json!(true))
                .unwrap()
                .with_shell()
                .with_writes(),
        );
        let outcome = registry
            .completion_check(
                "check".into(),
                "printf checking; printf pending > marker; sleep 60 & wait".into(),
                1000,
                false,
                CancellationToken::new(),
                &crate::config::Settings::default(),
            )
            .await
            .unwrap();
        assert_eq!(outcome.exit_code(), None);
        assert_eq!(outcome.stdout, "checking");
        assert!(outcome.stderr.contains("CHECK_TIMEOUT"));
        assert!(!root.path().join("marker").exists());
    }

    async fn shell_call(
        registry: Arc<Registry>,
        command: String,
    ) -> Result<crate::tools::Page, String> {
        registry
            .read_tool(
                ToolCall {
                    id: "shell-test".into(),
                    name: "shell".into(),
                    arguments: serde_json::json!({"command":command,"timeout_ms":10000})
                        .to_string(),
                },
                CancellationToken::new(),
            )
            .await
    }

    #[tokio::test]
    async fn shell_applies_resolved_exclusions_and_limits() {
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("custom")).unwrap();
        std::fs::write(dir.path().join("custom/local"), "excluded").unwrap();
        std::fs::File::create(dir.path().join("too-large"))
            .unwrap()
            .set_len(2 * 1024 * 1024)
            .unwrap();
        let policy =
            Policy::compile_rules(dir.path(), None, Some(Preset::Workspace), None, &[]).unwrap();
        let registry = Arc::new(
            Registry::new(&[dir.path().to_owned()], policy, serde_json::json!(true))
                .unwrap()
                .with_shell()
                .with_writes(),
        );
        let host =
            serde_json::json!({"shellStageFileMiB": 4, "shellFileMiB": 64, "shellTmpMiB": 8});
        let user = serde_json::json!({"shellFileMiB": 32, "shellExcludes": ["custom/"]});
        let project = serde_json::json!({"shellStageFileMiB": 1, "shellTmpMiB": 4});
        use crate::config::Settings;
        let settings = Settings::resolve(&host, &user, &project).unwrap();
        assert!(
            Settings::resolve(&host, &serde_json::json!({"shellFileMiB":65}), &project).is_err()
        );
        assert!(Settings::resolve(&host, &user, &serde_json::json!({"shellFileMiB":33})).is_err());

        let output = registry
            .execute(
                ToolCall {
                    id: "shell-limits".into(),
                    name: "shell".into(),
                    arguments: serde_json::json!({"command": r#"
                    test ! -e custom &&
                    test ! -e too-large &&
                    test "$(ulimit -f)" = 32768 &&
                    test "$(df -k --output=size /tmp | tail -1 | tr -d ' ')" = 4096
                "#})
                    .to_string(),
                },
                CancellationToken::new(),
                &TaskTracker::new(),
                &super::super::ToolOutput::default(),
                &settings,
            )
            .await
            .unwrap();
        assert!(output.text.starts_with("Exit status: 0"), "{}", output.text);
        assert!(output.text.contains("\"too-large\": file exceeds"));

        let error = registry
            .execute(
                ToolCall {
                    id: "shell-publication-limits".into(),
                    name: "shell".into(),
                    arguments: serde_json::json!({
                        "command": "set -e; echo new > new; truncate -s 2M oversized"
                    })
                    .to_string(),
                },
                CancellationToken::new(),
                &TaskTracker::new(),
                &super::super::ToolOutput::default(),
                &settings,
            )
            .await
            .err()
            .unwrap();
        assert!(error.contains("\"oversized\" exceeds"), "{error}");
        assert!(error.contains("2097152 bytes, limit 1048576"), "{error}");
        assert!(error.contains("No changes published"), "{error}");
        assert!(!dir.path().join("new").exists());
        assert!(!dir.path().join("oversized").exists());
    }

    #[tokio::test]
    async fn shell_uses_confined_search_rules_and_preserves_its_explicit_exclusions() {
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join(".git/info")).unwrap();
        std::fs::create_dir_all(root.join("nested/.git")).unwrap();
        std::fs::create_dir_all(root.join("target")).unwrap();
        for (path, text) in [
            (".gitignore", "*.log\n.env*\n"),
            (".git/info/exclude", "local.txt\n"),
            (".ignore", "!keep.log\nignore.txt\n"),
            ("keep.log", ""),
            ("drop.log", ""),
            ("local.txt", ""),
            ("ignore.txt", ""),
            (".env", ""),
            (".env.local", ""),
            ("nested/keep.log", ""),
            ("nested/local.txt", ""),
            ("target/allowed", ""),
            ("target/unread", ""),
        ] {
            std::fs::write(root.join(path), text).unwrap();
        }
        let rules = [crate::policy::Rule {
            action: Action::Read,
            pattern: Some(".env*".into()),
            effect: Effect::Allow,
        }];
        let policy =
            Policy::compile_rules(root, None, Some(Preset::Workspace), None, &rules).unwrap();
        let registry = Arc::new(
            Registry::new(&[root.to_owned()], policy, serde_json::json!(true))
                .unwrap()
                .with_shell()
                .with_writes(),
        );
        let settings = crate::config::Settings::resolve(
            &serde_json::json!({"shellExcludes":[".env.local"]}),
            &serde_json::json!({}),
            &serde_json::json!({}),
        )
        .unwrap();
        let mut observations = super::super::ToolOutput::for_work(None);
        observations.recent_reads = Arc::new(vec![
            (0, "target/allowed".into()),
            (0, "keep.log".into()),
            (0, ".env".into()),
            (0, "drop.log".into()),
            (0, ".env.local".into()),
        ]);
        let output = registry
            .execute(
                ToolCall {
                    id: "shell-ignore".into(),
                    name: "shell".into(),
                    arguments: serde_json::json!({"command": r#"
                        test -f keep.log &&
                        test -f .env &&
                        test -f nested/keep.log &&
                        test -f nested/local.txt &&
                        test ! -e drop.log &&
                        test ! -e local.txt &&
                        test ! -e ignore.txt &&
                        test ! -e .env.local &&
                        echo edited > .ignore &&
                        echo generated > ignore.txt
                    "#})
                    .to_string(),
                },
                CancellationToken::new(),
                &TaskTracker::new(),
                &observations,
                &settings,
            )
            .await
            .unwrap();
        assert!(output.text.starts_with("Exit status: 0"), "{}", output.text);
        assert_eq!(output.text.matches("Shell staging omitted").count(), 3);
        assert!(output
            .text
            .contains("\"target/allowed\" in root 0 (default shell exclusion)"));
        assert!(output.text.contains("\"drop.log\" in root 0 (.gitignore)"));
        assert!(output
            .text
            .contains("\".env.local\" in root 0 (shellExcludes)"));
        assert!(!output.text.contains("target/unread"));
        assert!(
            output.text.contains("excluded from publication"),
            "{}",
            output.text
        );
        assert_eq!(
            std::fs::read_to_string(root.join("ignore.txt")).unwrap(),
            ""
        );
        assert_eq!(
            std::fs::read_to_string(root.join(".ignore")).unwrap(),
            "edited\n"
        );
    }

    #[tokio::test]
    async fn shell_notices_require_current_read_access_even_below_an_excluded_parent() {
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir(root.join("target")).unwrap();
        std::fs::write(root.join("target/blocked"), "").unwrap();
        std::fs::write(root.join("target/allowed"), "").unwrap();
        let rules = [Rule {
            action: Action::Read,
            pattern: Some("target/blocked".into()),
            effect: Effect::Deny,
        }];
        let policy =
            Policy::compile_rules(root, None, Some(Preset::Workspace), None, &rules).unwrap();
        let registry = Arc::new(
            Registry::new(&[root.to_owned()], policy, serde_json::json!(true))
                .unwrap()
                .with_shell(),
        );
        let mut observations = super::super::ToolOutput::for_work(None);
        observations.recent_reads = Arc::new(vec![
            (0, "target/blocked".into()),
            (0, "target/allowed".into()),
        ]);
        let page = registry
            .execute(
                ToolCall {
                    id: "visibility".into(),
                    name: "shell".into(),
                    arguments: serde_json::json!({"command":"test ! -e target"}).to_string(),
                },
                CancellationToken::new(),
                &TaskTracker::new(),
                &observations,
                &crate::config::Settings::default(),
            )
            .await
            .unwrap();
        assert!(page.text.starts_with("Exit status: 0"));
        assert!(page.text.contains("target/allowed"));
        assert!(!page.text.contains("target/blocked"));
    }

    #[tokio::test]
    async fn shell_stages_and_samples_40k_files_with_200_ignore_rules() {
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path();
        let rules: String = (0..200).map(|i| format!("*.cache-{i}\n")).collect();
        std::fs::write(root.join(".gitignore"), rules).unwrap();
        for dir in 0..40 {
            let path = root.join(format!("package-{dir}"));
            std::fs::create_dir(&path).unwrap();
            for file in 0..1_000 {
                std::fs::write(path.join(format!("file-{file}")), "").unwrap();
            }
        }
        let (registry, _) = setup(root, false);
        let output = shell_call(registry, "set -- package-*/*; test \"$#\" -eq 40000".into())
            .await
            .unwrap();
        assert!(output.text.starts_with("Exit status: 0"), "{}", output.text);
        assert!(
            !output.text.contains("ignore rule matching"),
            "{}",
            output.text
        );
    }

    #[tokio::test]
    async fn shell_applies_rules_at_the_end_of_a_large_gitignore() {
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path();
        let padding = "x".repeat(230);
        let mut rules: String = (0..296)
            .map(|i| format!("unused-{i}-{padding}\n"))
            .collect();
        rules.push_str(&format!("{}\nignored-dir/\n*.pem\n", "x".repeat(1_025)));
        std::fs::write(root.join(".gitignore"), rules).unwrap();
        std::fs::create_dir(root.join("ignored-dir")).unwrap();
        std::fs::write(root.join("ignored-dir/private"), "private").unwrap();
        std::fs::write(root.join("private.pem"), "private").unwrap();
        let (registry, _) = setup(root, false);
        let output = shell_call(
            registry,
            "test -f .gitignore && test ! -e ignored-dir && test ! -e private.pem".into(),
        )
        .await
        .unwrap();
        assert!(output.text.starts_with("Exit status: 0"), "{}", output.text);
        assert!(
            !output.text.contains("incomplete ignore rules"),
            "{}",
            output.text
        );
    }

    #[tokio::test]
    async fn shell_publishes_all_changes_after_sampling_reaches_the_ignore_work_cap() {
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path();
        let rules: String = (0..8_000).map(|i| format!("*.cache-{i}\n")).collect();
        std::fs::write(root.join(".gitignore"), rules).unwrap();
        for i in 0..10_000 {
            std::fs::write(root.join(format!("old-{i}")), "").unwrap();
        }
        let (registry, _) = setup(root, false);
        let output = shell_call(
            registry,
            "set -e; for ((i=0;i<12000;i++)); do : > \"new-$i\"; done; \
             for ((i=0;i<10;i++)); do echo edited > \"old-$i\"; done; rm old-10"
                .into(),
        )
        .await
        .unwrap();
        assert!(output.text.starts_with("Exit status: 0"), "{}", output.text);
        assert!(
            output
                .text
                .contains("ignore rule matching work budget during sampling"),
            "{}",
            output.text
        );
        for i in 0..12_000 {
            assert!(root.join(format!("new-{i}")).is_file(), "new-{i}");
        }
        for i in 0..10 {
            assert_eq!(
                std::fs::read_to_string(root.join(format!("old-{i}"))).unwrap(),
                "edited\n"
            );
        }
        assert!(!root.join("old-10").exists());
    }

    #[tokio::test]
    async fn shell_refuses_to_run_with_an_uncompiled_ignore_file_in_a_writable_root() {
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path();
        // Even a directory containing only the rule file must stop staging.
        std::fs::create_dir(root.join("nested")).unwrap();
        let rules: String = (0..12_000).map(|i| format!("*a{i}*z\n")).collect();
        std::fs::write(root.join("nested/.gitignore"), rules).unwrap();
        let (registry, _) = setup(root, false);
        let error = shell_call(registry, "echo ran > ran".into())
            .await
            .err()
            .unwrap();
        assert!(error.contains("incomplete ignore rules"), "{error}");
        assert!(error.contains("nested/.gitignore"), "{error}");
        assert!(error.contains("Command was not run"), "{error}");
        assert!(!root.join("ran").exists());
    }

    #[tokio::test]
    async fn shell_git_can_be_disabled_and_cannot_exceed_the_host_setting() {
        use crate::config::{Layer, Settings};
        use serde_json::json;

        let empty = json!({});
        let off = json!({"shellGit": false});
        let on = json!({"shellGit": true});
        assert_eq!(
            Settings::default().get("shellGit"),
            Some((1, Layer::Default))
        );
        assert_eq!(
            Settings::resolve(&on, &off, &empty)
                .unwrap()
                .get("shellGit"),
            Some((0, Layer::User))
        );
        let settings = Settings::resolve(&on, &empty, &off).unwrap();
        assert_eq!(settings.get("shellGit"), Some((0, Layer::Project)));
        assert!(Settings::resolve(&off, &on, &empty).is_err());
        assert!(Settings::resolve(&on, &off, &on).is_err());
        assert!(Settings::resolve(&off, &empty, &on).is_err());

        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".git"), "gitdir: /unused/worktree").unwrap();
        std::fs::write(dir.path().join("file"), "readable").unwrap();
        let policy =
            Policy::compile_rules(dir.path(), None, Some(Preset::Workspace), None, &[]).unwrap();
        let registry = Arc::new(
            Registry::new(&[dir.path().to_owned()], policy, json!(true))
                .unwrap()
                .with_shell(),
        );
        let run = |settings| {
            let registry = registry.clone();
            async move {
                registry
                    .execute(
                        ToolCall {
                            id: "shell-git-setting".into(),
                            name: "shell".into(),
                            arguments: json!({"command": "test -e .git; echo git=$?; cat file"})
                                .to_string(),
                        },
                        CancellationToken::new(),
                        &TaskTracker::new(),
                        &super::super::ToolOutput::default(),
                        &settings,
                    )
                    .await
                    .unwrap()
                    .text
            }
        };
        let enabled = run(Settings::default()).await;
        assert!(enabled.contains("git=0"), "{enabled}");
        let disabled = run(settings).await;
        assert!(
            disabled.contains("git=1") && disabled.contains("readable"),
            "{disabled}"
        );
        assert!(!disabled.contains("Git unavailable"), "{disabled}");
    }

    #[tokio::test]
    async fn shell_runs_without_git_when_the_baseline_exceeds_its_budget() {
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(".git")).unwrap();
        std::fs::write(dir.path().join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::File::create(dir.path().join("large"))
            .unwrap()
            .set_len(1024 * 1024)
            .unwrap();
        let policy =
            Policy::compile_rules(dir.path(), None, Some(Preset::Workspace), None, &[]).unwrap();
        let registry = Arc::new(
            Registry::new(&[dir.path().to_owned()], policy, serde_json::json!(true))
                .unwrap()
                .with_shell()
                .with_writes(),
        );
        let settings = crate::config::Settings::resolve(
            &serde_json::json!({"shellStageMiB":1}),
            &serde_json::json!({}),
            &serde_json::json!({}),
        )
        .unwrap();
        let output = registry
            .execute(
                ToolCall {
                    id: "shell-git-budget".into(),
                    name: "shell".into(),
                    arguments:
                        serde_json::json!({"command": "ls && test ! -e .git && test -f large"})
                            .to_string(),
                },
                CancellationToken::new(),
                &TaskTracker::new(),
                &super::super::ToolOutput::default(),
                &settings,
            )
            .await
            .unwrap();
        assert!(output.text.starts_with("Exit status: 0"), "{}", output.text);
        assert!(
            output
                .text
                .contains("Git unavailable (synthetic Git baseline exceeds"),
            "{}",
            output.text
        );
    }

    #[tokio::test]
    async fn shell_disables_reusable_scratch_on_tmpfs() {
        let Ok(staging) = tempfile::tempdir_in("/dev/shm") else {
            return;
        };
        if !workspace::memory_filesystem(staging.path()).unwrap() {
            return;
        }
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let policy =
            Policy::compile_rules(dir.path(), None, Some(Preset::Workspace), None, &[]).unwrap();
        let registry = Arc::new(
            Registry::new(&[dir.path().to_owned()], policy, serde_json::json!(true))
                .unwrap()
                .with_shell()
                .with_writes()
                .with_shell_staging_directory(staging.path().to_owned()),
        );
        let page = shell_call(
            registry,
            r#"test -z "$ARGENTIC_SCRATCH" && test "$(ulimit -f)" = 131072"#.into(),
        )
        .await
        .unwrap();
        assert!(page.text.starts_with("Exit status: 0"), "{}", page.text);
        assert!(
            page.text.contains("staging is on a memory filesystem"),
            "{}",
            page.text
        );
    }

    struct ChangingPolicy(std::sync::Mutex<Policy>);

    #[async_trait::async_trait]
    impl Authorizer for ChangingPolicy {
        async fn approve(
            &self,
            _: &ToolCall,
            _: Approval<'_>,
            _: &CancellationToken,
        ) -> Result<bool, String> {
            Ok(false)
        }

        async fn revalidate_dispatch(
            &self,
            _: &ToolCall,
            _: &[DispatchAction<'_>],
        ) -> Result<DispatchPolicy, String> {
            Ok(DispatchPolicy::new(()).with_policy(self.0.lock().unwrap().clone(), false))
        }
    }

    #[tokio::test]
    async fn shell_retires_build_cache_when_the_live_policy_changes() {
        if let Err(error) = preflight() {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let policy =
            Policy::compile_rules(dir.path(), None, Some(Preset::Workspace), None, &[]).unwrap();
        let live = Arc::new(ChangingPolicy(std::sync::Mutex::new(policy.clone())));
        let registry = Arc::new(
            Registry::new(&[dir.path().to_owned()], policy, serde_json::json!(true))
                .unwrap()
                .with_shell()
                .with_writes()
                .with_authorizer(live.clone()),
        );
        let first = shell_call(
            registry.clone(),
            r#"test -n "$ARGENTIC_SCRATCH" && touch "$ARGENTIC_SCRATCH/old""#.into(),
        )
        .await
        .unwrap();
        assert!(first.text.starts_with("Exit status: 0"), "{}", first.text);

        *live.0.lock().unwrap() = Policy::compile_rules(
            dir.path(),
            None,
            Some(Preset::Workspace),
            None,
            &[Rule {
                action: Action::Shell,
                pattern: Some("curl".into()),
                effect: Effect::Deny,
            }],
        )
        .unwrap();
        let second = shell_call(
            registry,
            r#"test -n "$ARGENTIC_SCRATCH" && test ! -e "$ARGENTIC_SCRATCH/old""#.into(),
        )
        .await
        .unwrap();
        assert!(second.text.starts_with("Exit status: 0"), "{}", second.text);
    }

    #[tokio::test]
    async fn shell_rechecks_approval_after_waiting_for_root() {
        let dir = tempfile::tempdir().unwrap();
        let (registry, live) = setup(dir.path(), false);
        let gate = registry.root_gates[0].clone().write_owned().await;
        let command = tokio::spawn(shell_call(registry, "printf changed > memo".into()));
        live.approved.notified().await;
        *live.allowed.write().await = false;
        drop(gate);
        let error = command.await.unwrap().unwrap_err();
        assert!(
            error.contains("permission denied by current policy"),
            "{error}"
        );
        assert!(!dir.path().join("memo").exists());
    }

    #[tokio::test]
    async fn shell_releases_its_lease_during_bash_and_rechecks_before_publication() {
        if let Err(error) = preflight_network(true) {
            assert_ne!(
                std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
                Ok("1"),
                "{error}"
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let (registry, live) = setup(dir.path(), true);
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = server.local_addr().unwrap().port();
        let command = tokio::spawn(shell_call(
            registry,
            format!("curl -fsS http://127.0.0.1:{port}/ && printf changed > memo"),
        ));
        let (mut socket, _) = tokio::time::timeout(Duration::from_secs(5), server.accept())
            .await
            .unwrap()
            .unwrap();
        let mut request = [0; 1024];
        assert!(socket.read(&mut request).await.unwrap() > 0);
        let mut policy = tokio::time::timeout(Duration::from_secs(1), live.allowed.write())
            .await
            .expect("Bash must not hold the policy lease");
        *policy = false;
        drop(policy);
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await
            .unwrap();
        drop(socket);
        let error = command.await.unwrap().unwrap_err();
        assert!(
            error.contains("permission denied by current policy"),
            "{error}"
        );
        assert!(!dir.path().join("memo").exists());
    }
}
