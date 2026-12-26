//! A separate profile owns execution config and session files. Authentication
//! defaults to its private login; an explicit host opt-in can supply external
//! ChatGPT auth in memory without loading the ordinary home's configuration.
use crate::host::HostContext;
use crate::persistence::{failure, Result};
use crate::process::background_contained_tokio_command;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

pub(crate) const ADAPTER: &str = "codex-app-server-v1";
pub(crate) const VERSION: &str = "0.167.0";
const READ_ONLY_RELEASES: &[&str] = &["0.171.0", "0.180.0"];
const HELPERS: &[&str] = &["codex-code-mode-host", "codex-exec-server"];

fn read_only_release(version: &str) -> bool {
    READ_ONLY_RELEASES.contains(&version)
}

// Linux enforces the deny on :slash_tmp even for an explicitly listed
// workspace. A successful command/exec of /usr/bin/true cannot attest that
// the tools would be able to read a file in that workspace.
pub(super) fn check_scope(version: &str, data: &Path, root: &Path, read_only: bool) -> Result<()> {
    if read_only_release(version) {
        if !read_only || data.starts_with("/tmp") {
            return Err(failure(
                "CODEX_PROFILE_UNQUALIFIED",
                "scope",
                "This Codex release requires read-only execution and private host data outside /tmp",
            ));
        }
        if cfg!(target_os = "linux") && root.starts_with("/tmp") {
            return Err(failure(
                "CODEX_PROFILE_UNQUALIFIED",
                "scope",
                "This Codex release requires a Linux workspace outside /tmp",
            ));
        }
    }
    Ok(())
}

/// Presence/executability and capture binding, not release qualification. The
/// installer must supply the complete official package from the same release.
fn package_helpers(executable: &Path, version: &str) -> Result<Vec<(&'static str, String)>> {
    use std::io::Read;
    let unavailable = || {
        failure(
            "CODEX_PACKAGE_INCOMPLETE",
            "engine",
            "Install the complete official Codex package with its same-release helpers",
        )
    };
    let directory = executable.parent().ok_or_else(unavailable)?;
    let mut digests = Vec::new();
    // Both Linux read-only packages dispatch exec-server through the main binary.
    let required = if cfg!(target_os = "linux") && read_only_release(version) {
        &HELPERS[..1]
    } else {
        HELPERS
    };
    for &name in required {
        let path = directory.join(name);
        let meta = path.symlink_metadata().map_err(|_| unavailable())?;
        if !meta.is_file() {
            return Err(unavailable());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o111 == 0 {
                return Err(unavailable());
            }
        }
        let mut file = std::fs::File::open(&path).map_err(|_| unavailable())?;
        let mut hash = Sha256::new();
        let mut buffer = [0u8; 16384];
        loop {
            let count = file.read(&mut buffer).map_err(|_| unavailable())?;
            if count == 0 {
                break;
            }
            hash.update(&buffer[..count]);
        }
        digests.push((name, format!("{:x}", hash.finalize())));
    }
    Ok(digests)
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CodexStatus {
    pub available: bool,
    pub code: String,
    pub version: Option<String>,
    pub platform: String,
    pub tool_policy: String,
}
#[derive(Clone)]
pub(crate) struct Profile {
    pub executable: PathBuf,
    pub directory: PathBuf,
    pub home: PathBuf,
    pub bootstrap: PathBuf,
    pub digest: String,
    pub mcp: Option<crate::agsdl_host_codex030::mcp::SessionConfig>,
    pub runtime: Option<std::sync::Arc<ReadOnlyRuntime>>,
}
pub(crate) struct ReadOnlyRuntime {
    directory: tempfile::TempDir,
    version: String,
}
impl ReadOnlyRuntime {
    pub(super) fn path(&self) -> &Path {
        self.directory.path()
    }
}
fn unavailable(code: &str) -> CodexStatus {
    CodexStatus {
        available: false,
        code: code.into(),
        version: None,
        platform: format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH),
        tool_policy: "codex-native".into(),
    }
}
fn executable() -> Option<PathBuf> {
    resolve_executable(
        std::env::var_os("ARGENTIC_CODEX_EXECUTABLE").as_deref(),
        std::env::var_os("PATH").as_deref(),
    )
}

fn resolve_executable(
    explicit: Option<&std::ffi::OsStr>,
    search_path: Option<&std::ffi::OsStr>,
) -> Option<PathBuf> {
    let executable = if let Some(explicit) = explicit {
        let path = PathBuf::from(explicit);
        if !path.is_absolute() || !path.is_file() {
            return None;
        }
        path
    } else {
        std::env::split_paths(search_path?)
            .map(|dir| dir.join(if cfg!(windows) { "codex.exe" } else { "codex" }))
            .find(|path| path.is_file())?
    };
    Some(executable)
        .and_then(|path| path.canonicalize().ok())
        .and_then(|path| {
            if path.file_name().is_some_and(|name| name == "codex.js") {
                let triple = match (std::env::consts::OS, std::env::consts::ARCH) {
                    ("linux", "aarch64") => ("codex-linux-arm64", "aarch64-unknown-linux-musl"),
                    ("linux", "x86_64") => ("codex-linux-x64", "x86_64-unknown-linux-musl"),
                    _ => return None,
                };
                let native = path
                    .parent()?
                    .parent()?
                    .join("node_modules/@openai")
                    .join(triple.0)
                    .join("vendor")
                    .join(triple.1)
                    .join("bin/codex");
                native.canonicalize().ok()
            } else {
                Some(path)
            }
        })
}
fn context_io(_: std::io::Error) -> crate::persistence::dto::EngineFailure {
    failure(
        "CODEX_CONTEXT_UNQUALIFIED",
        "bootstrap",
        "Private native context cannot be attested",
    )
}
#[cfg(unix)]
fn bootstrap(directory: &Path, context: &Path) -> Result<PathBuf> {
    use std::io::Write;
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
    #[derive(Serialize, Deserialize)]
    struct Receipt {
        path: PathBuf,
        device: u64,
        inode: u64,
    }
    let receipt = directory.join("bootstrap.json");
    let saved: Receipt = if receipt.try_exists().map_err(context_io)? {
        if receipt
            .symlink_metadata()
            .map_err(context_io)?
            .file_type()
            .is_symlink()
        {
            return Err(failure(
                "CODEX_CONTEXT_UNQUALIFIED",
                "bootstrap",
                "Native bootstrap reference is a symlink",
            ));
        }
        serde_json::from_slice(&std::fs::read(&receipt).map_err(context_io)?)?
    } else {
        let parent = context.parent().ok_or_else(|| {
            failure(
                "CODEX_CONTEXT_UNQUALIFIED",
                "bootstrap",
                "Native context parent is absent",
            )
        })?;
        if !parent.exists() {
            private_directory(parent)?;
        }
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(context)
            .map_err(context_io)?;
        let path = context.to_path_buf();
        let metadata = path.symlink_metadata().map_err(context_io)?;
        let saved = Receipt {
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&receipt)
            .map_err(context_io)?;
        file.write_all(&serde_json::to_vec(&saved)?)
            .map_err(context_io)?;
        file.sync_all().map_err(context_io)?;
        saved
    };
    let metadata = saved.path.symlink_metadata().map_err(|_| {
        failure(
            "CODEX_CONTEXT_UNQUALIFIED",
            "bootstrap",
            "Captured native bootstrap disappeared",
        )
    })?;
    if saved.path != context
        || !metadata.is_dir()
        || metadata.file_type().is_symlink()
        // SAFETY: geteuid takes no arguments and returns the effective UID used for this ownership
        // check.
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.mode() & 0o777 != 0o700
        || metadata.dev() != saved.device
        || metadata.ino() != saved.inode
        || saved.path.canonicalize().map_err(context_io)? != saved.path
        || std::fs::read_dir(&saved.path)
            .map_err(context_io)?
            .next()
            .is_some()
    {
        return Err(failure(
            "CODEX_CONTEXT_UNQUALIFIED",
            "bootstrap",
            "Captured native bootstrap changed or is not private and empty",
        ));
    }
    Ok(saved.path)
}
#[cfg(not(unix))]
fn bootstrap(_: &Path, _: &Path) -> Result<PathBuf> {
    Err(failure(
        "CODEX_PLATFORM_UNQUALIFIED",
        "bootstrap",
        "Private native bootstrap is not qualified on this platform",
    ))
}
fn context_roots_are_empty(directory: &Path, home: &Path) -> Result<()> {
    match std::fs::symlink_metadata("/etc/codex/skills") {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        _ => {
            return Err(failure(
                "CODEX_CONTEXT_UNQUALIFIED",
                "skills",
                "An administrator native skills root is present or cannot be attested absent",
            ))
        }
    }
    for root in [home.join(".agents"), directory.join("codex/skills")] {
        if std::fs::read_dir(root)
            .map_err(context_io)?
            .next()
            .is_some()
        {
            return Err(failure(
                "CODEX_CONTEXT_UNQUALIFIED",
                "skills",
                "Private native context roots are no longer empty",
            ));
        }
    }
    Ok(())
}
fn private_directory(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt};
        match std::fs::DirBuilder::new().mode(0o700).create(path) {
            Ok(()) => (),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => (),
            Err(error) => return Err(context_io(error)),
        }
        let metadata = path.symlink_metadata().map_err(context_io)?;
        if !metadata.is_dir()
            || metadata.file_type().is_symlink()
            // SAFETY: geteuid takes no arguments and returns the effective UID used for this
            // ownership check.
            || metadata.uid() != unsafe { libc::geteuid() }
            || metadata.mode() & 0o777 != 0o700
            || path.canonicalize().map_err(context_io)? != path
        {
            return Err(failure(
                "CODEX_CONTEXT_UNQUALIFIED",
                "profile",
                "Native profile path is not a private owned directory",
            ));
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Err(failure(
            "CODEX_PLATFORM_UNQUALIFIED",
            "profile",
            "Native profile protection is not qualified",
        ))
    }
}
fn environment(manager: &HostContext) -> Result<Profile> {
    let executable = executable().ok_or_else(|| {
        failure(
            "CODEX_NOT_INSTALLED",
            "engine",
            "An official qualified Codex CLI package is required",
        )
    })?;
    let directory = manager.root().join("native-engines").join("codex-v1");
    let home = directory.join("home");
    for path in [
        manager.root().join("native-engines"),
        directory.clone(),
        home.clone(),
        directory.join("codex"),
        home.join(".agents"),
        directory.join("codex/skills"),
    ] {
        private_directory(&path)?;
    }
    context_roots_are_empty(&directory, &home)?;
    let bootstrap = bootstrap(&directory, &manager.root().join("native-contexts/codex-v1"))?;
    Ok(Profile {
        executable,
        directory,
        home,
        bootstrap,
        digest: String::new(),
        mcp: None,
        runtime: None,
    })
}

pub(crate) fn prepare(manager: &HostContext, version: &str) -> Result<Profile> {
    if !qualified_version(version) {
        return Err(failure(
            "CODEX_VERSION_UNQUALIFIED",
            "engine",
            "Codex version is outside the qualified profile",
        ));
    }
    prepare_profile(manager, version, environment(manager)?)
}

fn prepare_profile(manager: &HostContext, version: &str, mut profile: Profile) -> Result<Profile> {
    let helpers = package_helpers(&profile.executable, version)?;
    let bytes = std::fs::read(&profile.executable).map_err(|_| {
        failure(
            "CODEX_NOT_INSTALLED",
            "engine",
            "Cannot identify Codex executable",
        )
    })?;
    let mut digest = format!(
        "sha256:{:x}",
        Sha256::digest(serde_json::to_vec(&(
            if read_only_release(version) {
                version
            } else {
                VERSION
            },
            std::env::consts::OS,
            std::env::consts::ARCH,
            format!("{:x}", Sha256::digest(bytes)),
            profile.directory.to_string_lossy().as_ref(),
            profile.bootstrap.to_string_lossy().as_ref(),
            "native-bootstrap-v1",
            helpers
        ))?)
    );
    if let Some(source) = manager.codex_auth_file() {
        digest = format!(
            "sha256:{:x}",
            Sha256::digest(serde_json::to_vec(&(
                &digest,
                "external-file-auth-v1",
                source
            ))?)
        );
    }
    profile.digest = digest;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if read_only_release(version) {
        use std::os::unix::fs::PermissionsExt;
        // The app-server's Unix sockets need a short, owned runtime directory.
        // Give each invocation one outside the profile's denied subtree.
        // macOS resolves /tmp through a symlink; use its physical path to
        // satisfy the owned-directory check and stay within sockaddr_un's limit.
        let temporary_root = if cfg!(target_os = "macos") {
            "/private/tmp"
        } else {
            "/tmp"
        };
        let runtime = tempfile::Builder::new()
            .prefix("argentic-codex-")
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir_in(temporary_root)
            .map_err(context_io)?;
        private_directory(runtime.path())?;
        profile.runtime = Some(std::sync::Arc::new(ReadOnlyRuntime {
            directory: runtime,
            version: version.into(),
        }));
    }
    Ok(profile)
}
impl Profile {
    pub fn command(&self) -> tokio::process::Command {
        let mut command = background_contained_tokio_command(&self.executable);
        command
            .env_clear()
            .env("HOME", &self.home)
            .env("CODEX_HOME", self.directory.join("codex"))
            .env("XDG_CONFIG_HOME", self.home.join(".config"))
            .env("XDG_DATA_HOME", self.home.join(".local/share"))
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .env("LANG", "C.UTF-8")
            .current_dir(&self.directory);
        if let Some(runtime) = &self.runtime {
            command.env("XDG_RUNTIME_DIR", runtime.path());
            #[cfg(target_os = "macos")]
            command.env("TMPDIR", runtime.path());
        }
        command
    }
    #[cfg(test)]
    pub fn settings(&self, root: &Path, read_only: bool) -> Result<Value> {
        self.settings_with_auth(root, read_only, None)
    }
    pub(crate) fn settings_with_auth(
        &self,
        root: &Path,
        read_only: bool,
        auth_source: Option<&Path>,
    ) -> Result<Value> {
        if let Some(runtime) = &self.runtime {
            check_scope(&runtime.version, &self.directory, root, read_only)?;
            if auth_source.is_some() {
                return Err(failure(
                    "CODEX_AUTH_VERSION_UNQUALIFIED",
                    "engine",
                    "This Codex release requires a private login",
                ));
            }
            if runtime.path().starts_with(root) || root.starts_with(runtime.path()) {
                return Err(failure(
                    "CODEX_PROFILE_UNQUALIFIED",
                    "scope",
                    "Workspace and private Codex runtime directory overlap",
                ));
            }
        }
        if self.directory.starts_with(root)
            || root.starts_with(&self.directory)
            || self.bootstrap.starts_with(root)
            || root.starts_with(&self.bootstrap)
        {
            return Err(failure(
                "CODEX_PROFILE_UNQUALIFIED",
                "scope",
                "Workspace and private native profile overlap",
            ));
        }
        let binary = self.executable.parent().ok_or_else(|| {
            failure(
                "UNSUPPORTED",
                "engine",
                "Codex native executable has no directory",
            )
        })?;
        let mut tool_files = serde_json::Map::new();
        tool_files.insert(":minimal".into(), json!("read"));
        // Named profiles otherwise inherit writable temporary directories.
        tool_files.insert(":tmpdir".into(), json!("deny"));
        tool_files.insert(":slash_tmp".into(), json!("deny"));
        tool_files.insert(self.bootstrap.to_string_lossy().into_owned(), json!("read"));
        tool_files.insert(
            root.to_string_lossy().into_owned(),
            json!(if read_only { "read" } else { "write" }),
        );
        tool_files.insert(binary.to_string_lossy().into_owned(), json!("read"));
        for path in [root.join(".macro"), self.directory.clone()] {
            tool_files.insert(path.to_string_lossy().into_owned(), json!("deny"));
        }
        for name in [".git", ".agents", ".codex", ".aws"] {
            tool_files.insert(
                root.join(name).to_string_lossy().into_owned(),
                json!("read"),
            );
        }
        if let Some(source) = auth_source {
            super::auth::source_scope(source, &self.directory, root)?;
            let unsupported = || super::auth::error("CODEX_AUTH_SOURCE_UNSUPPORTED");
            if source.starts_with(binary) || source.starts_with(&self.bootstrap) {
                return Err(unsupported());
            }
            let source = source.to_str().ok_or_else(unsupported)?;
            // Codex 0.167.0 compiles deny keys with any of these characters as globs.
            if source.contains(['*', '?', '[', ']']) {
                return Err(failure(
                    "CODEX_AUTH_SOURCE_UNSUPPORTED",
                    "authentication",
                    "The selected ChatGPT auth file path contains a Codex glob character (*, ?, [, or ])",
                ));
            }
            tool_files.insert(source.into(), json!("deny"));
        }
        // Context discovery stays at the private empty bootstrap. Existing
        // metadata can be read only as explicit workspace data by native tools.
        Ok(
            json!({"features":{"plugins":false,"remote_plugin":false,"apps":false,"hooks":false,"shell_snapshot":false,"shell_snapshot_v2":false,
            "memories":false,"goals":false,"code_mode":false,"image_generation":false,"multi_agent":false,"multi_agent_v2":false,"exec_permission_approvals":true,"request_permissions_tool":false},
            "tools":{"update_plan":{"enabled":true}},
            "cloud":{"skills":{"enabled":false}},"allow_login_shell":false,"agents":{"enabled":false},"notify":[],"skills":{"include_instructions":false,"bundled":{"enabled":false}},
            "project_root_markers":[],"project_doc_max_bytes":0,"web_search":"disabled","shell_environment_policy":{"inherit":"none","experimental_use_profile":false,"set":{"PATH":"/usr/local/bin:/usr/bin:/bin","HOME":self.home,"CODEX_HOME":self.directory.join("codex"),"XDG_CONFIG_HOME":self.home.join(".config"),"XDG_DATA_HOME":self.home.join(".local/share"),"LANG":"C.UTF-8"}},
            "approval_policy":"never","cli_auth_credentials_store":"file","default_permissions":"macro-agsdl",
            "permissions":{"macro-agsdl":{"workspace_roots":{(self.bootstrap.to_string_lossy().into_owned()):true},"filesystem":tool_files,"network":{"enabled":false}}}}),
        )
    }
    pub fn app_server_command(
        &self,
        root: &Path,
        read_only: bool,
        auth_source: Option<&Path>,
    ) -> Result<tokio::process::Command> {
        let mut settings = self.settings_with_auth(root, read_only, auth_source)?;
        if auth_source.is_some() {
            super::auth::no_private_auth(&self.directory)?;
        }
        if let Some(mcp) = &self.mcp {
            settings["mcp_servers"] = mcp.servers.clone();
        }
        let mut flags = Vec::new();
        fn inline_toml(value: &Value) -> Result<String> {
            if let Some(object) = value.as_object() {
                return Ok(format!(
                    "{{{}}}",
                    object
                        .iter()
                        .map(|(key, value)| Ok(format!(
                            "{}={}",
                            serde_json::to_string(key)?,
                            inline_toml(value)?
                        )))
                        .collect::<Result<Vec<_>>>()?
                        .join(",")
                ));
            }
            Ok(serde_json::to_string(value)?)
        }
        for (key, value) in settings.as_object().expect("private settings object") {
            flags.push(format!("{key}={}", inline_toml(value)?));
        }
        let mut command = self.command();
        if let Some(mcp) = &self.mcp {
            command.env(crate::agsdl_host_codex030::mcp::TOKEN_ENV, mcp.token());
        }
        for flag in &flags {
            command.args(["-c", flag]);
        }
        command.current_dir(&self.bootstrap);
        command.args(["app-server", "--listen", "stdio://"]);
        command
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null());
        Ok(command)
    }
    fn identity_version(&self) -> &str {
        self.runtime
            .as_ref()
            .map_or(VERSION, |runtime| &runtime.version)
    }
    pub fn identity(&self) -> String {
        json!({"format":"macro-codex-native-profile/1","version":self.identity_version(),"platform":format!("{}-{}",std::env::consts::OS,std::env::consts::ARCH),
            "digest":self.digest,"toolPolicy":"codex-native","approvalPolicy":"never"}).to_string()
    }
    #[cfg(test)]
    pub fn attestation(&self, read_only: bool, scope: &Value) -> Result<String> {
        Ok(json!({"format":"macro-codex-native-profile/1","version":self.identity_version(),"platform":format!("{}-{}",std::env::consts::OS,std::env::consts::ARCH),
            "digest":self.digest,"toolPolicy":"codex-native","approvalPolicy":"never","readOnly":read_only,"contextCwd":self.bootstrap,
            "scopeDigest":format!("sha256:{:x}",Sha256::digest(serde_json::to_vec(scope)?)),
            "policyDigest":format!("sha256:{:x}",Sha256::digest(serde_json::to_vec(&self.settings(Path::new(scope["root"].as_str().ok_or_else(|| failure("CORRELATION","scope","Scope root absent"))?),read_only)?)?))}).to_string())
    }
}
pub(super) fn qualified_version(version: &str) -> bool {
    version
        .strip_prefix("0.167.")
        .is_some_and(|patch| !patch.is_empty() && patch.bytes().all(|byte| byte.is_ascii_digit()))
        || qualified_platform() && read_only_release(version)
}
fn qualified_platform() -> bool {
    cfg!(any(
        all(target_os = "linux", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "aarch64")
    ))
}
async fn observed_version(profile: &Profile) -> Option<String> {
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        profile.command().arg("--version").output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let observed = std::str::from_utf8(&output.stdout).ok()?;
    observed
        .trim()
        .strip_prefix("codex-cli ")
        .map(str::to_owned)
}

#[cfg(test)]
pub(crate) async fn prepare_physical_qa(manager: &HostContext) -> Result<Profile> {
    let profile = environment(manager)?;
    let version = observed_version(&profile).await;
    let unqualified = || {
        failure(
            "CODEX_VERSION_UNQUALIFIED",
            "engine",
            "Codex version is outside the physical QA profile",
        )
    };
    let version = version.as_deref().ok_or_else(unqualified)?;
    if !qualified_version(version) {
        return Err(unqualified());
    }
    prepare_profile(manager, version, profile)
}

pub(crate) async fn status(manager: &HostContext) -> CodexStatus {
    let profile = match environment(manager) {
        Ok(profile) => profile,
        Err(error) => return unavailable(&error.code),
    };
    let mut result = unavailable("CODEX_VERSION_UNQUALIFIED");
    let version = observed_version(&profile).await;
    let Some(version) = version.as_deref() else {
        return result;
    };
    if read_only_release(version) && !qualified_platform() {
        return unavailable("CODEX_PLATFORM_UNQUALIFIED");
    }
    if !qualified_version(version) {
        return result;
    }
    if let Err(error) = package_helpers(&profile.executable, version) {
        return unavailable(&error.code);
    }
    result.version = Some(version.into());
    if manager.codex_auth_file().is_some() && version != VERSION {
        result.code = "CODEX_AUTH_VERSION_UNQUALIFIED".into();
        return result;
    }
    if !qualified_platform() {
        result.code = "CODEX_PLATFORM_UNQUALIFIED".into();
        return result;
    }
    // Eligibility for native diagnostics is not account or scope attestation.
    // An external source is read only by the explicit native auth bootstrap.
    if manager.codex_auth_file().is_some() {
        if let Err(error) = super::auth::no_private_auth(&profile.directory) {
            result.code = error.code;
            return result;
        }
    } else if !profile.directory.join("codex/auth.json").is_file() {
        result.code = "CODEX_LOGIN_REQUIRED".into();
        return result;
    }
    result.code = "CODEX_SCOPE_CHECK_REQUIRED".into();
    result.available = true;
    result
}

/// Reject all active executable config outside the profile before starting a
/// thread. Project layers must be disabled. Managed sources cannot be assumed
/// empty merely because command-line flags were supplied.
pub(crate) async fn verify_layers(
    value: &Value,
    profile: &Profile,
    root: &Path,
    read_only: bool,
    auth_source: Option<&Path>,
) -> Result<()> {
    let layers = value
        .get("layers")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            failure(
                "CODEX_PROFILE_UNQUALIFIED",
                "engine",
                "Codex config layers were not observed",
            )
        })?;
    for layer in layers {
        if layer
            .get("disabledReason")
            .and_then(Value::as_str)
            .is_some()
        {
            continue;
        }
        let name = &layer["name"];
        let kind = name["type"].as_str().unwrap_or("");
        let empty = layer["config"]
            .as_object()
            .is_some_and(|value| value.is_empty());
        if !empty && kind != "sessionFlags" {
            return Err(failure(
                "CODEX_PROFILE_UNQUALIFIED",
                "engine",
                "An inherited Codex config layer is active",
            ));
        }
    }
    let config = &value["config"];
    let expected = profile.settings_with_auth(root, read_only, auth_source)?;
    if auth_source.is_some() {
        super::auth::check_no_private_auth(&profile.directory).await?;
    }
    fn contains(actual: &Value, expected: &Value) -> bool {
        if let Some(expected) = expected.as_object() {
            return expected.iter().all(|(key, value)| {
                actual
                    .get(key)
                    .is_some_and(|actual| contains(actual, value))
            });
        }
        actual == expected
    }
    fn without_null_defaults(value: &Value) -> Value {
        match value {
            Value::Object(object) => Value::Object(
                object
                    .iter()
                    .filter(|(_, value)| !value.is_null())
                    .map(|(key, value)| (key.clone(), without_null_defaults(value)))
                    .collect(),
            ),
            _ => value.clone(),
        }
    }
    // 0.167 omits update_plan from the serialized effective ToolsV2, even
    // though it parses and applies the setting. Its session layer retains it.
    let plan_enabled = layers.iter().any(|layer| {
        layer["name"]["type"] == "sessionFlags"
            && layer["config"].pointer("/tools/update_plan/enabled") == Some(&json!(true))
    });
    let actual_mcp = config["mcp_servers"].as_object();
    let valid_mcp = match &profile.mcp {
        Some(mcp) => actual_mcp.is_some_and(|servers| {
            servers.len() == mcp.servers.as_object().expect("prepared MCP servers").len()
                && contains(&config["mcp_servers"], &mcp.servers)
                && servers.values().all(|server| {
                    server["enabled"].as_bool().unwrap_or(true)
                        && server["environment_id"]
                            .as_str()
                            .is_none_or(|id| id == "local")
                        && [
                            "command",
                            "args",
                            "env",
                            "env_vars",
                            "http_headers",
                            "env_http_headers",
                            "disabled_tools",
                            "tools",
                            "oauth_resource",
                            "scopes",
                        ]
                        .into_iter()
                        .all(|key| server[key].is_null())
                })
        }),
        None => actual_mcp.is_none_or(serde_json::Map::is_empty),
    };
    let mut comparable = expected.clone();
    comparable.as_object_mut().unwrap().remove("tools");
    if !plan_enabled
        || !contains(config, &comparable)
        || without_null_defaults(&config["permissions"]) != expected["permissions"]
        || !valid_mcp
    {
        return Err(failure(
            "CODEX_PROFILE_UNQUALIFIED",
            "engine",
            "Effective Codex configuration differs from the complete captured native policy",
        ));
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    #[test]
    fn explicit_codex_executable_takes_precedence_and_invalid_paths_fail_closed() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let on_path = root.join(if cfg!(windows) { "codex.exe" } else { "codex" });
        let explicit = root.join("qualified-codex");
        std::fs::write(&on_path, "").unwrap();
        std::fs::write(&explicit, "").unwrap();
        let search_path = Some(root.as_os_str());
        assert_eq!(resolve_executable(None, search_path), Some(on_path));
        assert_eq!(
            resolve_executable(Some(explicit.as_os_str()), search_path),
            Some(explicit)
        );
        for invalid in [
            Path::new("relative-codex"),
            root.as_path(),
            &root.join("absent"),
        ] {
            assert!(resolve_executable(Some(invalid.as_os_str()), search_path).is_none());
        }
    }

    #[test]
    fn complete_official_package_is_required_and_helpers_are_capture_bound() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let cli = temp.path().join("codex");
        std::fs::write(&cli, "synthetic CLI").unwrap();
        assert_eq!(
            package_helpers(&cli, VERSION).unwrap_err().code,
            "CODEX_PACKAGE_INCOMPLETE"
        );
        for &name in HELPERS {
            let path = temp.path().join(name);
            std::fs::write(&path, "synthetic helper, never executed").unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let first = package_helpers(&cli, VERSION).unwrap();
        let expected = if cfg!(target_os = "linux") {
            &first[..1]
        } else {
            &first[..]
        };
        for &version in READ_ONLY_RELEASES {
            assert_eq!(package_helpers(&cli, version).unwrap(), expected);
        }
        std::fs::write(temp.path().join(HELPERS[0]), "changed synthetic helper").unwrap();
        assert_ne!(first, package_helpers(&cli, VERSION).unwrap());
        std::fs::set_permissions(
            temp.path().join(HELPERS[1]),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        assert_eq!(
            package_helpers(&cli, VERSION).unwrap_err().code,
            "CODEX_PACKAGE_INCOMPLETE"
        );
        std::fs::remove_file(temp.path().join(HELPERS[1])).unwrap();
        for &version in READ_ONLY_RELEASES {
            assert_eq!(
                package_helpers(&cli, version).is_ok(),
                cfg!(target_os = "linux")
            );
        }
        std::os::unix::fs::symlink(&cli, temp.path().join(HELPERS[1])).unwrap();
        assert_eq!(
            package_helpers(&cli, VERSION).unwrap_err().code,
            "CODEX_PACKAGE_INCOMPLETE"
        );
    }
    #[test]
    fn only_qualified_codex_patch_versions_are_accepted() {
        for version in ["0.167.0", "0.167.12"] {
            assert!(qualified_version(version));
        }
        for version in ["0.171.0", "0.180.0"] {
            assert_eq!(
                qualified_version(version),
                cfg!(all(
                    target_arch = "aarch64",
                    any(target_os = "linux", target_os = "macos")
                ))
            );
        }
        for version in [
            "0.163.0",
            "0.168.0",
            "0.170.0",
            "0.171.1",
            "0.171.0-beta",
            "0.180.0-beta",
            "0.180.1",
            "0.167.",
            "0.167.0-beta",
            "0.167.0.1",
        ] {
            assert!(!qualified_version(version));
        }
    }
    #[test]
    fn read_only_releases_require_a_private_login_and_readable_workspace() {
        let workspace = Path::new("/work/source");
        for &version in READ_ONLY_RELEASES {
            let runtime = std::sync::Arc::new(ReadOnlyRuntime {
                directory: tempfile::tempdir().unwrap(),
                version: version.into(),
            });
            let mut profile = Profile {
                mcp: None,
                runtime: Some(runtime.clone()),
                executable: "/bin/codex".into(),
                directory: "/work/profile".into(),
                home: "/work/profile/home".into(),
                bootstrap: "/work/bootstrap".into(),
                digest: "fixture".into(),
            };
            let settings = profile.settings(workspace, true).unwrap();
            let files = &settings["permissions"]["macro-agsdl"]["filesystem"];
            assert_eq!(files["/work/source"], "read");
            assert_eq!(files[":slash_tmp"], "deny");
            assert_eq!(files[":tmpdir"], "deny");
            assert_eq!(profile.identity_version(), version);
            assert!(profile.settings(workspace, false).is_err());
            assert!(profile.settings(runtime.path(), true).is_err());
            assert_eq!(
                profile
                    .settings_with_auth(workspace, true, Some(Path::new("/example/source.json")))
                    .unwrap_err()
                    .code,
                "CODEX_AUTH_VERSION_UNQUALIFIED"
            );
            #[cfg(target_os = "linux")]
            {
                assert!(profile.settings(Path::new("/tmp/workspace"), true).is_err());
                assert!(profile
                    .settings(Path::new("/tmpfiles/workspace"), true)
                    .is_ok());
            }
            profile.directory = "/tmp/profile".into();
            assert!(profile.settings(workspace, true).is_err());
        }
    }

    #[tokio::test]
    async fn effective_layers_must_keep_temporary_roots_denied_and_network_disabled() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let profile = Profile {
            mcp: None,
            runtime: None,
            executable: root.join("bin/codex"),
            directory: root.join("profile"),
            home: root.join("profile/home"),
            bootstrap: root.join("bootstrap"),
            digest: "fixture".into(),
        };
        let workspace = root.join("workspace");
        let settings = profile.settings(&workspace, false).unwrap();
        assert_eq!(
            settings["permissions"]["macro-agsdl"]["filesystem"][":tmpdir"],
            "deny"
        );
        assert_eq!(
            settings["permissions"]["macro-agsdl"]["filesystem"][":slash_tmp"],
            "deny"
        );
        let config = json!({"layers":[{"name":{"type":"sessionFlags"},"config":settings}],"config":settings});
        verify_layers(&config, &profile, &workspace, false, None)
            .await
            .unwrap();
        let mut serialized = config.clone();
        serialized["config"]
            .as_object_mut()
            .unwrap()
            .remove("tools");
        verify_layers(&serialized, &profile, &workspace, false, None)
            .await
            .unwrap();
        serialized["layers"][0]["config"]["tools"]["update_plan"]["enabled"] = json!(false);
        assert!(
            verify_layers(&serialized, &profile, &workspace, false, None)
                .await
                .is_err()
        );
        for pointer in [
            "/config/permissions/macro-agsdl/filesystem/:tmpdir",
            "/config/permissions/macro-agsdl/filesystem/:slash_tmp",
        ] {
            let mut changed = config.clone();
            *changed.pointer_mut(pointer).unwrap() = json!("write");
            assert!(verify_layers(&changed, &profile, &workspace, false, None)
                .await
                .is_err());
        }
        let mut network = config;
        network["config"]["permissions"]["macro-agsdl"]["network"]["enabled"] = json!(true);
        assert!(verify_layers(&network, &profile, &workspace, false, None)
            .await
            .is_err());
    }
    #[test]
    fn bootstrap_is_stable_and_changes_are_refused_without_deleting_data() {
        let private = tempfile::tempdir().unwrap();
        // Bootstrap requires a canonical path; macOS temp dirs sit behind /var -> /private/var.
        let root = private.path().canonicalize().unwrap();
        let context = root.join("context");
        let path = bootstrap(&root, &context).unwrap();
        assert_eq!(bootstrap(&root, &context).unwrap(), path);
        std::fs::write(path.join("foreign"), "synthetic").unwrap();
        assert_eq!(
            bootstrap(&root, &context).unwrap_err().code,
            "CODEX_CONTEXT_UNQUALIFIED"
        );
        assert_eq!(
            std::fs::read_to_string(path.join("foreign")).unwrap(),
            "synthetic"
        );
        std::fs::remove_file(path.join("foreign")).unwrap();
        std::fs::remove_dir(&path).unwrap();
        assert_eq!(
            bootstrap(&root, &context).unwrap_err().code,
            "CODEX_CONTEXT_UNQUALIFIED"
        );
        assert!(!path.exists());
    }
}
