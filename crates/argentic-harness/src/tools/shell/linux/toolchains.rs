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
            if workspaces.clone().any(|root| overlaps(mount, root)) || staging.starts_with(mount) {
                return Err(invalid(
                    mount,
                    "overlaps a workspace or contains the staging directory",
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
        ) || name.starts_with(b".env.")
            || matches!(name, b"gcloud" | b"gh")
                && path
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
