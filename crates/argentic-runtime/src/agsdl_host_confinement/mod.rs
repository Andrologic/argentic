//! OS enforcement of a native-authorized ceiling. Permission interpretation belongs
//! to agsdl_permissions; this module only lowers explicit kernel access constraints.
use std::path::Path;
use std::process::Stdio;

use sha2::{Digest, Sha256};

use crate::process::{background_tokio_command, ContainedBackgroundProcess};

/// Emitted by the trusted wrapper only after Seatbelt has installed its profile.
const START_ATTESTATION: &[u8] = b"MACRO_SEATBELT_STARTED_V1\n";
pub(crate) async fn attest(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
) -> std::io::Result<()> {
    attest_marker(reader, START_ATTESTATION).await
}

pub(crate) async fn attest_marker(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    marker: &[u8],
) -> std::io::Result<()> {
    use tokio::io::AsyncReadExt;
    let mut actual = vec![0; marker.len()];
    reader.read_exact(&mut actual).await?;
    if actual != marker {
        return Err(std::io::Error::other(
            "Sandbox startup attestation mismatch",
        ));
    }
    Ok(())
}

use argentic_harness::seatbelt::{access, BASE_PROFILE, PROCESS_DEFAULTS};
pub(crate) use argentic_harness::seatbelt::{FileAccess, PathScope};

/// One already-resolved ceiling from the native permission authority. These are
/// not authored presets/rules and are deliberately not deserializable over IPC.
#[derive(Debug, Clone, Default)]
pub(crate) struct OsCeiling {
    pub read: FileAccess,
    pub write: FileAccess,
    pub network: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct SandboxPolicy {
    policy_digest: String,
    profile: String,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    linux_workspace: Option<std::sync::Arc<std::fs::File>>,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    exact_command: Option<String>,
    profile_digest: String,
    #[cfg(target_os = "linux")]
    write_scopes: Vec<PathScope>,
}

impl SandboxPolicy {
    // Only the direct call adapter has this exact grant. Never infer it from
    // arbitrary Seatbelt scopes (which may contain exclusions or intersections).
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(crate) fn linux_call(
        policy_digest: String,
        root: &Path,
        identity: &str,
        exact_command: Option<&str>,
    ) -> Result<Self, String> {
        use std::os::unix::fs::OpenOptionsExt;
        let file = std::fs::File::options()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(root)
            .map_err(|e| e.to_string())?;
        let observed = crate::content_io::admitted::workspace_root_identity_from_std(
            &file.metadata().map_err(|e| e.to_string())?,
        )
        .observation_key();
        if policy_digest.is_empty()
            || observed.as_deref() != Some(identity)
            || root.parent().is_none()
        {
            return Err("Missing policy or changed command workspace".into());
        }
        let mode = if exact_command.is_some() { "ro" } else { "rw" };
        let profile =
            format!("linux-bwrap-seccomp-landlock-v1:offline:workspace-{mode}:{identity}");
        Ok(Self {
            policy_digest,
            profile_digest: format!("{:x}", Sha256::digest(profile.as_bytes())),
            profile,
            exact_command: exact_command.map(str::to_owned),
            linux_workspace: Some(std::sync::Arc::new(file)),
            write_scopes: vec![PathScope::Subtree(root.into())],
        })
    }

    pub(crate) fn command_marker(&self) -> &'static [u8] {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        if self.linux_workspace.is_some() {
            return b"Landlock: applied\n";
        }
        START_ATTESTATION
    }

    /// Called only by the native policy adapter after evaluating shell admission
    /// and proving these ceilings are <= all agent/capture/current ceilings.
    /// No runtime-library or device-path exemptions are added here.
    pub(crate) fn from_authorized_ceilings(
        policy_digest: String,
        ceilings: &[OsCeiling],
    ) -> Result<Self, String> {
        if policy_digest.is_empty() || ceilings.is_empty() {
            return Err("Missing native policy identity or ceilings".into());
        }
        let mut profile = String::from(BASE_PROFILE);
        profile.push_str("(allow process-exec process-fork)\n");
        profile.push_str(PROCESS_DEFAULTS);
        for (operation, read) in [("file-read*", true), ("file-write*", false)] {
            let mut filters = Vec::new();
            for ceiling in ceilings {
                match access(if read { &ceiling.read } else { &ceiling.write })? {
                    Some(filter) => filters.push(filter),
                    None => {
                        filters.clear();
                        break;
                    }
                }
            }
            if !filters.is_empty() {
                profile.push_str(&format!(
                    "(allow {operation} (require-all {}))\n",
                    filters.join(" ")
                ));
            }
        }
        if ceilings.iter().all(|ceiling| ceiling.network) {
            profile.push_str("(allow network*)\n");
        }
        let profile_digest = format!("{:x}", Sha256::digest(profile.as_bytes()));
        Ok(Self {
            policy_digest,
            profile,
            profile_digest,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            linux_workspace: None,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            exact_command: None,
            #[cfg(target_os = "linux")]
            write_scopes: ceilings
                .iter()
                .flat_map(|ceiling| ceiling.write.allow.clone())
                .collect(),
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn overlaps_write_scope(&self, directory: &Path) -> bool {
        self.write_scopes.iter().any(|scope| {
            let path = match scope {
                PathScope::Subtree(path) | PathScope::Literal(path) => path,
            };
            directory.starts_with(path) || path.starts_with(directory)
        })
    }

    pub(crate) fn policy_digest(&self) -> &str {
        &self.policy_digest
    }
    pub(crate) fn profile_digest(&self) -> &str {
        &self.profile_digest
    }

    pub(crate) fn command(
        &self,
        program: &Path,
        args: &[String],
        cwd: &Path,
        env: &std::collections::BTreeMap<String, String>,
    ) -> Result<tokio::process::Command, String> {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        if let Some(workspace) = &self.linux_workspace {
            if program != Path::new("/bin/sh")
                || args.len() != 2
                || args[0] != "-c"
                || self
                    .exact_command
                    .as_ref()
                    .is_some_and(|approved| approved != &args[1])
                || env.len() != 1
                || env.get("PATH").map(String::as_str) != Some("/usr/bin:/bin")
                || !matches!(self.write_scopes.as_slice(), [PathScope::Subtree(path)] if path == cwd)
            {
                return Err("Unsupported Linux command grant".into());
            }
            return argentic_harness::tools::linux_workspace_command(
                workspace.clone(),
                &args[1],
                self.exact_command.is_some(),
            )
            .map(Into::into)
            .map_err(|e| e.to_string());
        }
        if !cfg!(all(target_os = "macos", target_arch = "aarch64")) {
            return Err(format!(
                "Seatbelt backend is not qualified on {}/{}",
                std::env::consts::OS,
                std::env::consts::ARCH
            ));
        }
        if !program.is_absolute() || !cwd.is_absolute() {
            return Err("Sandbox program and workspace must be absolute".into());
        }
        let mut command = background_tokio_command("/usr/bin/sandbox-exec");
        command
            .args(["-p", &self.profile])
            .arg("/bin/sh")
            .args([
                "-c",
                "printf 'MACRO_SEATBELT_STARTED_V1\\n'; exec \"$@\"",
                "macro-sandbox-start",
            ])
            .arg(program)
            .args(args);
        command.current_dir(cwd).env_clear().envs(env);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        Ok(command)
    }

    pub(crate) fn spawn(
        &self,
        program: &Path,
        args: &[String],
        cwd: &Path,
        env: &std::collections::BTreeMap<String, String>,
    ) -> Result<ContainedBackgroundProcess, String> {
        ContainedBackgroundProcess::spawn(self.command(program, args, cwd, env)?)
            .map_err(|e| format!("Confined process could not start: {e}"))
    }
}

#[cfg(test)]
pub(crate) mod tests;
