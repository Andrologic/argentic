//! Local installation observations only. No model request or qualification.
#[cfg(unix)]
use crate::api::HarnessInstallation;
use crate::{
    api::HarnessCatalogue,
    process::{background_contained_tokio_command, ContainedBackgroundProcess},
};
use std::{
    ffi::OsStr,
    io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::io::AsyncReadExt;

pub(crate) fn executable_in_path(name: &str, path: &OsStr) -> io::Result<Option<PathBuf>> {
    for directory in std::env::split_paths(path).filter(|dir| dir.is_absolute()) {
        let candidate = directory.join(name);
        match std::fs::metadata(&candidate) {
            Ok(meta) if meta.is_file() => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    if meta.permissions().mode() & 0o111 == 0 {
                        continue;
                    }
                }
                return Ok(Some(candidate));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

fn reported_version(name: &str, output: &[u8]) -> Option<String> {
    let banner = std::str::from_utf8(output).ok()?.trim();
    let text = match name {
        "claude-code" => banner.strip_suffix(" (Claude Code)")?,
        "opencode" => banner.strip_prefix("opencode v").unwrap_or(banner),
        _ => banner,
    };
    let version = semver::Version::parse(text).ok()?;
    (version.to_string() == text).then(|| text.to_owned())
}

pub(crate) fn private_home() -> io::Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    builder.prefix("argentic-cli-").tempdir()
}

// Even --version can start a log or discover configuration in the working directory.
pub(crate) fn isolated_command(executable: &Path, home: &Path) -> tokio::process::Command {
    let mut command = background_contained_tokio_command(executable);
    command
        .env_clear()
        .env("HOME", home)
        .env("TMPDIR", home)
        .env("PATH", "/usr/local/bin:/usr/bin:/bin")
        .env("LANG", "C.UTF-8")
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env("XDG_DATA_HOME", home.join("data"))
        .env("XDG_CACHE_HOME", home.join("cache"))
        .env("XDG_STATE_HOME", home.join("state"))
        .env("CLAUDE_CONFIG_DIR", home.join("claude"))
        .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
        .env("DISABLE_AUTOUPDATER", "1")
        .env("OPENCODE_DISABLE_MODELS_FETCH", "1")
        .env("OPENCODE_DISABLE_PROJECT_CONFIG", "1")
        .env("OPENCODE_DISABLE_AUTOUPDATE", "1")
        .env("OPENCODE_FILEWATCHER_DISABLE", "1")
        .current_dir(home)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    command
}

pub(crate) async fn probe_version(name: &str, executable: &Path) -> Option<String> {
    let (_, argument) = argentic_core::harness_version_probe(name)?;
    let home = private_home().ok()?;
    let mut command = isolated_command(executable, home.path());
    command.arg(argument);
    let mut process = ContainedBackgroundProcess::spawn(command).ok()?;
    let observed = tokio::time::timeout(Duration::from_secs(5), async {
        let mut bytes = Vec::new();
        process
            .take_stdout()?
            .take(257)
            .read_to_end(&mut bytes)
            .await
            .ok()?;
        if bytes.len() > 256 || !process.wait().await.ok()?.success() {
            return None;
        }
        reported_version(name, &bytes)
    })
    .await;
    process.terminate_bounded().await.ok()?;
    observed.ok()?
}

/// Installation never grants an adapter, capabilities, models or permissions.
#[cfg(unix)]
pub(crate) async fn observe(name: &str) -> Option<HarnessCatalogue> {
    let (binary, _) = argentic_core::harness_version_probe(name)?;
    let path = std::env::var_os("PATH")?;
    let version = match executable_in_path(binary, &path).ok()? {
        Some(executable) => Some(probe_version(name, &executable).await?),
        None => None,
    };
    Some(HarnessCatalogue {
        harness: name.into(),
        installation: if version.is_some() {
            HarnessInstallation::Available
        } else {
            HarnessInstallation::Missing
        },
        version,
        adapter_id: None,
        qualified: false,
        capabilities: Vec::new(),
        models: Vec::new(),
        default_model: None,
    })
}

#[cfg(not(unix))]
pub(crate) async fn observe(_: &str) -> Option<HarnessCatalogue> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn version_is_bounded_semver_without_coercion() {
        assert_eq!(reported_version("pi", b"1.19.5\n"), Some("1.19.5".into()));
        assert_eq!(
            reported_version("opencode", b"opencode v2.6.7\n").as_deref(),
            Some("2.6.7")
        );
        assert_eq!(
            reported_version("opencode", b"1.19.5\n").as_deref(),
            Some("1.19.5")
        );
        assert_eq!(
            reported_version("claude-code", b"2.1.358 (Claude Code)\n").as_deref(),
            Some("2.1.358")
        );
        assert!(reported_version("claude-code", b"opencode v2.6.7").is_none());
        assert!(reported_version("opencode", b"2.1.358 (Claude Code)").is_none());
        for invalid in ["v1.19.5", "1.19", "1.19.5 trailing", "", "01.19.5"] {
            assert!(reported_version("pi", invalid.as_bytes()).is_none());
        }
    }
    #[cfg(unix)]
    #[test]
    fn named_executable_must_be_an_executable_file() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opencode");
        std::fs::write(&path, "synthetic").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(executable_in_path("opencode", dir.path().as_os_str())
            .unwrap()
            .is_none());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(
            executable_in_path("opencode", dir.path().as_os_str()).unwrap(),
            Some(path)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    #[ignore = "requires installed Claude Code and OpenCode v2 binaries"]
    async fn actual_cli_versions_do_not_grant_execution() {
        for name in ["claude-code", "opencode"] {
            let item = observe(name).await.unwrap();
            assert!(item.version.is_some(), "{name}");
            assert!(item.adapter_id.is_none());
            assert!(!item.qualified);
            assert!(item.models.is_empty());
        }
    }
}
