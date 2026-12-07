use crate::policy::Policy;
use serde_json::Value;
use std::{
    ffi::OsString,
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Component, Path, PathBuf},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default)]
pub(crate) struct Toolchains {
    pub(super) mounts: Vec<PathBuf>,
    path: Option<OsString>,
}

impl Toolchains {
    pub(crate) fn resolve(data: &Value) -> io::Result<Self> {
        let paths = |key| {
            data[key]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(Path::new)
                .map(canonical_path)
                .collect::<io::Result<Vec<_>>>()
        };
        let mounts = paths("shellToolchainMounts")?;
        let protected = super::super::RUNTIME_DIRS.iter().copied().chain([
            "/etc",
            "/dev",
            "/proc",
            "/sys",
            "/run",
            "/tmp",
            "/workspace",
            "/directories",
            "/scratch",
            "/mcp",
        ]);
        let home = std::env::home_dir();
        for mount in &mounts {
            if protected
                .clone()
                .any(|path| overlaps(mount, Path::new(path)))
                || home.as_ref().is_some_and(|home| home.starts_with(mount))
            {
                return Err(invalid(
                    mount,
                    "overlaps a sandbox runtime path or the host home",
                ));
            }
        }
        let extra = paths("shellToolchainPath")?;
        for entry in &extra {
            let system = super::super::RUNTIME_DIRS
                .iter()
                .any(|root| entry.starts_with(root));
            let configured = mounts.iter().any(|mount| {
                entry.starts_with(mount) || mount.is_file() && mount.parent() == Some(entry)
            });
            if !entry.is_dir() || !(system || configured) {
                return Err(invalid(
                    entry,
                    "PATH entry must be inside a sandbox runtime or toolchain mount",
                ));
            }
        }
        let path = std::env::join_paths(
            extra
                .iter()
                .map(PathBuf::as_path)
                .chain([Path::new("/usr/bin"), Path::new("/bin")]),
        )
        .map_err(io::Error::other)?;
        Ok(Self {
            mounts,
            path: Some(path),
        })
    }

    pub(super) fn path(&self) -> &std::ffi::OsStr {
        self.path
            .as_deref()
            .unwrap_or_else(|| "/usr/bin:/bin".as_ref())
    }

    pub(in crate::tools::shell) fn check<'a>(
        &self,
        policies: impl Iterator<Item = &'a Policy> + Clone,
        workspaces: impl Iterator<Item = &'a Path> + Clone,
        staging: &Path,
        cancel: &CancellationToken,
    ) -> io::Result<()> {
        for mount in &self.mounts {
            canonical_path(mount)?;
            if workspaces.clone().any(|root| overlaps(mount, root)) || overlaps(mount, staging) {
                return Err(invalid(
                    mount,
                    "overlaps a workspace or the staging directory",
                ));
            }
            // A restriction anywhere in a bound directory makes the entire
            // bind ineligible. Check the source while the policy lease is held.
            let source = mount
                .to_str()
                .ok_or_else(|| invalid(mount, "expected UTF-8"))?;
            if policies.clone().any(|policy| {
                policy.explicitly_denies_outside_reads()
                    || policy.restricted_read_rule(source, true).is_some()
                    || mount
                        .ancestors()
                        .skip(1)
                        .filter_map(Path::to_str)
                        .any(|parent| policy.restricted_read_rule(parent, false).is_some())
            }) {
                return Err(invalid(mount, "overlaps a read-deny or read-ask rule"));
            }
            check_tree(mount, cancel)?;
        }
        Ok(())
    }
}

fn overlaps(left: &Path, right: &Path) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

fn invalid(path: &Path, reason: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("Shell toolchain {}: {reason}", path.display()),
    )
}

fn canonical_path(path: &Path) -> io::Result<PathBuf> {
    if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
        return Err(invalid(path, "expected an absolute path without '..'"));
    }
    if secret_path(path) {
        return Err(invalid(path, "contains a credential location"));
    }
    let canonical = path
        .canonicalize()
        .map_err(|error| invalid(path, &error.to_string()))?;
    if path != canonical {
        return Err(invalid(path, "use the canonical path without symlinks"));
    }
    Ok(canonical)
}

fn secret_path(path: &Path) -> bool {
    path.ancestors().any(|path| {
        let Some(name) = path.file_name().map(|name| name.as_encoded_bytes()) else {
            return false;
        };
        matches!(
            name,
            b".ssh"
                | b".gnupg"
                | b".aws"
                | b".docker"
                | b".netrc"
                | b".git-credentials"
                | b".env"
                | b"keyrings"
                | b".keyrings"
                | b".npmrc"
                | b".pypirc"
                | b".kube"
                | b".azure"
                | b".pgpass"
                | b".vault-token"
                | b".password-store"
                | b".terraform.d"
                | b".claude"
                | b".codex"
                | b".mozilla"
        ) || name.starts_with(b".env.")
            || [&b"id_rsa"[..], b"id_dsa", b"id_ecdsa", b"id_ed25519"]
                .iter()
                .any(|key| name.starts_with(key))
            || matches!(
                name,
                b"gcloud" | b"gh" | b"hub" | b"op" | b"google-chrome" | b"chromium"
            ) && path
                .parent()
                .is_some_and(|parent| parent.ends_with(".config"))
            || matches!(name, b"credentials" | b"credentials.toml")
                && path
                    .parent()
                    .is_some_and(|parent| parent.ends_with(".cargo"))
    })
}

fn check_tree(root: &Path, cancel: &CancellationToken) -> io::Result<()> {
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        super::super::super::check_cancel(cancel)?;
        if secret_path(&path) {
            return Err(invalid(&path, "contains a credential location"));
        }
        let metadata = fs::symlink_metadata(&path)?;
        if metadata.is_symlink() {
            let target = path.canonicalize()?;
            if !target.starts_with(root) {
                return Err(invalid(&path, "symlink leaves the configured mount"));
            }
        } else if metadata.is_dir() {
            for entry in fs::read_dir(&path)? {
                super::super::super::check_cancel(cancel)?;
                pending.push(entry?.path());
            }
        } else if !metadata.is_file() || metadata.nlink() != 1 {
            return Err(invalid(
                &path,
                "special files and multiply linked files are forbidden",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{overlaps, secret_path};
    use std::path::Path;

    #[test]
    fn well_known_credential_locations_are_refused() {
        for path in [
            "/home/u/.ssh",
            "/home/u/.kube/config",
            "/home/u/keys/id_ed25519",
            "/home/u/keys/id_rsa.pub",
            "/home/u/.claude/.credentials.json",
            "/home/u/.codex/auth.json",
            "/home/u/.azure",
            "/home/u/.pgpass",
            "/home/u/.vault-token",
            "/home/u/.terraform.d/credentials.tfrc.json",
            "/home/u/.config/hub",
            "/home/u/.config/op",
            "/home/u/.password-store",
            "/home/u/.config/google-chrome/Default",
            "/home/u/.cargo/credentials.toml",
            "/srv/app/.env.local",
        ] {
            assert!(secret_path(Path::new(path)), "{path}");
        }
        for path in [
            "/home/u/.cargo/bin/cargo",
            "/home/u/.rustup/toolchains/stable",
            "/home/u/.nvm/versions/node/v24/bin/node",
            "/home/u/.local/share/uv/python",
            "/opt/hub/bin",
            "/usr/lib/python3/dist-packages/certifi/cacert.pem",
        ] {
            assert!(!secret_path(Path::new(path)), "{path}");
        }
    }

    #[test]
    fn mounts_inside_or_around_staging_overlap() {
        let staging = Path::new("/var/tmp/argentic-staging");
        assert!(overlaps(
            Path::new("/var/tmp/argentic-staging/scratch"),
            staging
        ));
        assert!(overlaps(Path::new("/var/tmp"), staging));
        assert!(!overlaps(Path::new("/opt/toolchain"), staging));
    }
}
