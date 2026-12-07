//! Host-selected file authentication only. No config loading, OAuth or writes.
//! Credentials are serialized solely to the contained app-server's private stdin.
use crate::persistence::{dto::EngineFailure, failure, Result};
#[cfg(any(unix, test))]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
#[cfg(unix)]
use serde::Deserialize;
use sha2::{Digest, Sha256};
#[cfg(unix)]
use std::time::{SystemTime, UNIX_EPOCH};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
#[cfg(unix)]
use tokio::io::AsyncReadExt;
use tokio::sync::{Mutex, OwnedMutexGuard};

pub(super) const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
#[cfg(unix)]
const FILE_LIMIT: u64 = 128 * 1024;

pub(super) fn error(code: &str) -> EngineFailure {
    failure(code, "authentication", match code {
        "CODEX_AUTH_IDENTITY_UNAVAILABLE" => "Codex did not provide a ChatGPT user ID or email. Sign in again in the selected session with an account that supplies an email, or use a private Codex login",
        "CODEX_AUTH_EXPIRED" => "The selected ChatGPT access token has expired; this host never renews the ordinary session",
        "CODEX_AUTH_ACCOUNT_CHANGED" => "The selected ChatGPT account or attested routing differs from the capture",
        "CODEX_AUTH_REFRESH_REQUIRED" => "Codex rejected the access token and no renewed token for the same account is available",
        "CODEX_AUTH_TIMEOUT" => "Native authentication did not complete within its deadline",
        "CODEX_AUTH_PROFILE_CONFLICT" => "External authentication requires a private execution profile without stored auth",
        "CODEX_AUTH_SOURCE_UNSUPPORTED" => "Expected an explicitly selected private ChatGPT file session outside the execution profile and native read grants",
        "CODEX_AUTH_SOURCE_UNAVAILABLE" => "The explicitly selected ChatGPT file session is unavailable",
        _ => "Native external ChatGPT authentication was refused",
    })
}

pub(super) fn no_private_auth(profile: &Path) -> Result<()> {
    check_absent(std::fs::symlink_metadata(profile.join("codex/auth.json")))
}

pub(super) async fn check_no_private_auth(profile: &Path) -> Result<()> {
    let metadata = tokio::time::timeout(
        TIMEOUT,
        tokio::fs::symlink_metadata(profile.join("codex/auth.json")),
    )
    .await
    .map_err(|_| error("CODEX_AUTH_TIMEOUT"))?;
    check_absent(metadata)
}

fn check_absent(metadata: std::io::Result<std::fs::Metadata>) -> Result<()> {
    match metadata {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        _ => Err(error("CODEX_AUTH_PROFILE_CONFLICT")),
    }
}

// Deliberately no Debug/Serialize or refresh/id-token fields on these types.
#[cfg(unix)]
#[derive(Deserialize)]
struct Record {
    auth_mode: Option<String>,
    #[serde(rename = "OPENAI_API_KEY")]
    api_key: Option<serde::de::IgnoredAny>,
    tokens: Option<Tokens>,
}
#[cfg(unix)]
#[derive(Deserialize)]
struct Tokens {
    access_token: String,
    account_id: String,
}
pub(super) enum Identity {
    Email(String),
    UserId(String),
}
impl Identity {
    pub fn parts(&self) -> (&'static str, &str) {
        match self {
            Self::Email(email) => ("email", email),
            Self::UserId(id) => ("userId", id),
        }
    }
}

pub(super) struct Credentials {
    pub access_token: String,
    pub account_id: String,
    email: Option<String>,
    user_id: Option<String>,
}
impl Credentials {
    pub fn fingerprint(&self) -> [u8; 32] {
        Sha256::digest(self.access_token.as_bytes()).into()
    }

    pub fn check_identity(&self, expected: &Identity) -> Result<()> {
        let observed = match expected {
            Identity::Email(_) => &self.email,
            Identity::UserId(_) => &self.user_id,
        };
        let observed = observed
            .as_deref()
            .filter(|claim| !claim.trim().is_empty())
            .ok_or_else(|| error("CODEX_AUTH_IDENTITY_UNAVAILABLE"))?;
        if observed != expected.parts().1 {
            return Err(error("CODEX_AUTH_ACCOUNT_CHANGED"));
        }
        Ok(())
    }
}

pub(super) fn source_scope(source: &Path, profile: &Path, workspace: &Path) -> Result<()> {
    if !source.is_absolute() || source.starts_with(profile) || source.starts_with(workspace) {
        return Err(error("CODEX_AUTH_SOURCE_UNSUPPORTED"));
    }
    Ok(())
}

pub(super) async fn read(source: &Path) -> Result<Credentials> {
    tokio::time::timeout(TIMEOUT, read_file(source))
        .await
        .map_err(|_| error("CODEX_AUTH_TIMEOUT"))?
}
#[cfg(unix)]
async fn read_file(source: &Path) -> Result<Credentials> {
    use std::os::unix::fs::MetadataExt;

    let (mut file, mut meta) = open_private_candidate(source).await?;
    // An atomic refresh can unlink the inode after open. Reopen the same
    // approved path once and apply the full checks to the replacement.
    if meta.nlink() == 0 {
        (file, meta) = open_private_candidate(source).await?;
    }
    let unavailable = || error("CODEX_AUTH_SOURCE_UNAVAILABLE");
    if !meta.is_file()
        // SAFETY: geteuid takes no arguments and returns the effective UID used for this ownership
        // check.
        || meta.uid() != unsafe { libc::geteuid() }
        || meta.mode() & 0o077 != 0
        || meta.nlink() != 1
        || meta.len() > FILE_LIMIT
    {
        return Err(unavailable());
    }
    let mut bytes = Vec::new();
    (&mut file)
        .take(FILE_LIMIT + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| unavailable())?;
    if bytes.len() as u64 > FILE_LIMIT {
        return Err(unavailable());
    }
    let record: Record =
        serde_json::from_slice(&bytes).map_err(|_| error("CODEX_AUTH_SOURCE_UNSUPPORTED"))?;
    if record
        .auth_mode
        .as_deref()
        .is_some_and(|mode| mode != "chatgpt")
        || record.api_key.is_some()
    {
        return Err(error("CODEX_AUTH_SOURCE_UNSUPPORTED"));
    }
    let tokens = record
        .tokens
        .ok_or_else(|| error("CODEX_AUTH_SOURCE_UNSUPPORTED"))?;
    if tokens.account_id.is_empty()
        || tokens.account_id.len() > 256
        || !tokens.account_id.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(error("CODEX_AUTH_SOURCE_UNSUPPORTED"));
    }
    #[derive(Deserialize)]
    struct Claims {
        exp: u64,
        email: Option<String>,
        #[serde(rename = "https://api.openai.com/profile")]
        profile: Option<ProfileClaims>,
        #[serde(rename = "https://api.openai.com/auth")]
        auth: Option<AuthClaims>,
    }
    #[derive(Deserialize)]
    struct ProfileClaims {
        email: Option<String>,
    }
    #[derive(Deserialize)]
    struct AuthClaims {
        chatgpt_user_id: Option<String>,
        user_id: Option<String>,
    }
    let parts: Vec<_> = tokens.access_token.split('.').collect();
    if parts.len() != 3 || parts.iter().any(|part| part.is_empty()) {
        return Err(error("CODEX_AUTH_SOURCE_UNSUPPORTED"));
    }
    let payload = URL_SAFE_NO_PAD
        .decode(parts[1])
        .map_err(|_| error("CODEX_AUTH_SOURCE_UNSUPPORTED"))?;
    let claims: Claims =
        serde_json::from_slice(&payload).map_err(|_| error("CODEX_AUTH_SOURCE_UNSUPPORTED"))?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error("CODEX_AUTH_EXPIRED"))?
        .as_secs();
    if claims.exp <= now {
        return Err(error("CODEX_AUTH_EXPIRED"));
    }
    // Follow Codex's claim precedence. The claims can reject a replacement
    // against a server-attested identity. They never grant initial authority.
    Ok(Credentials {
        access_token: tokens.access_token,
        account_id: tokens.account_id,
        email: claims
            .email
            .or_else(|| claims.profile.and_then(|profile| profile.email)),
        user_id: claims
            .auth
            .and_then(|auth| auth.chatgpt_user_id.or(auth.user_id)),
    })
}

#[cfg(unix)]
async fn open_private_candidate(source: &Path) -> Result<(tokio::fs::File, std::fs::Metadata)> {
    use std::os::unix::fs::OpenOptionsExt;

    let unavailable = || error("CODEX_AUTH_SOURCE_UNAVAILABLE");
    if !source.is_absolute()
        || tokio::fs::canonicalize(source)
            .await
            .map_err(|_| unavailable())?
            != source
    {
        return Err(unavailable());
    }
    let mut options = std::fs::OpenOptions::new();
    options
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = tokio::fs::OpenOptions::from(options)
        .open(source)
        .await
        .map_err(|_| unavailable())?;
    let metadata = file.metadata().await.map_err(|_| unavailable())?;
    Ok((file, metadata))
}
#[cfg(not(unix))]
async fn read_file(_: &Path) -> Result<Credentials> {
    Err(error("CODEX_AUTH_SOURCE_UNSUPPORTED"))
}

pub(super) struct Session {
    pub source: PathBuf,
    pub profile: super::profile::Profile,
    pub workspace: PathBuf,
    pub read_only: bool,
    pub account_id: String,
    pub token_fingerprint: [u8; 32],
    pub account_digest: Option<String>,
    pub account_identity: Option<Identity>,
    pub valid: bool,
}
#[derive(Clone)]
pub(super) struct Guard(pub Arc<Mutex<Session>>);
impl Guard {
    /// Held through physical replies. Refresh holds the same lock until native
    /// account/routing attestation completes, including during human waits.
    pub async fn lock_current(&self) -> Result<OwnedMutexGuard<Session>> {
        let guard = self.0.clone().lock_owned().await;
        guard.check_current().await?;
        Ok(guard)
    }
}

impl Session {
    pub(super) async fn check_current(&self) -> Result<()> {
        if !self.valid {
            return Err(error("CODEX_AUTH_FAILED"));
        }
        check_no_private_auth(&self.profile.directory).await?;
        let current = read(&self.source).await?;
        if current.account_id != self.account_id {
            return Err(error("CODEX_AUTH_ACCOUNT_CHANGED"));
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn fixture_file(path: &Path, account: &str, exp: u64, generation: &str) {
    use serde_json::json;
    let token = format!(
        "e30.{}.synthetic",
        URL_SAFE_NO_PAD.encode(json!({"exp":exp,"generation":generation}).to_string())
    );
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).unwrap();
    use std::io::Write;
    file.write_all(json!({"auth_mode":"chatgpt","tokens":{"access_token":token,"account_id":account,"id_token":"SYNTHETIC_ID_NEVER_FORWARDED","refresh_token":"SYNTHETIC_REFRESH_NEVER_FORWARDED"}}).to_string().as_bytes()).unwrap();
}
#[cfg(all(test, unix))]
mod tests {
    use super::fixture_file as fixture;
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    #[tokio::test]
    async fn auth_file_is_read_only_bounded_and_expiry_never_grants_identity() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let path = root.join("auth.json");
        fixture(&path, "synthetic-account", u64::MAX, "one");
        let before = std::fs::read(&path).unwrap();
        let credential = read(&path).await.unwrap();
        assert_eq!(credential.account_id, "synthetic-account");
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
        fixture(&path, "synthetic-account", 1, "expired");
        assert_eq!(read(&path).await.err().unwrap().code, "CODEX_AUTH_EXPIRED");
    }
    #[tokio::test]
    async fn auth_file_refuses_bad_sources_without_reflecting_data() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let path = root.join("auth.json");
        assert_eq!(
            read(&path).await.err().unwrap().code,
            "CODEX_AUTH_SOURCE_UNAVAILABLE"
        );
        for text in [
            "SYNTHETIC_SECRET",
            r#"{"auth_mode":"SYNTHETIC_SECRET","tokens":{}}"#,
            r#"{"tokens":{"access_token":"SYNTHETIC_SECRET","account_id":"account"}}"#,
            r#"{"OPENAI_API_KEY":"SYNTHETIC_SECRET"}"#,
        ] {
            std::fs::write(&path, text).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
            let error = read(&path).await.err().unwrap();
            assert_eq!(error.code, "CODEX_AUTH_SOURCE_UNSUPPORTED");
            assert!(!serde_json::to_string(&error)
                .unwrap()
                .contains("SYNTHETIC_SECRET"));
        }
        fixture(&path, "account", u64::MAX, "one");
        let link = root.join("symlink");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert_eq!(
            read(&link).await.err().unwrap().code,
            "CODEX_AUTH_SOURCE_UNAVAILABLE"
        );
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            read(&path).await.err().unwrap().code,
            "CODEX_AUTH_SOURCE_UNAVAILABLE"
        );
        assert!(read(&root).await.is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::hard_link(&path, root.join("hardlink")).unwrap();
        assert_eq!(
            read(&path).await.err().unwrap().code,
            "CODEX_AUTH_SOURCE_UNAVAILABLE"
        );
        std::fs::remove_file(root.join("hardlink")).unwrap();
        std::fs::write(&path, vec![b' '; FILE_LIMIT as usize + 1]).unwrap();
        assert_eq!(
            read(&path).await.err().unwrap().code,
            "CODEX_AUTH_SOURCE_UNAVAILABLE"
        );
        let fifo = root.join("fifo");
        use std::os::unix::ffi::OsStrExt;
        let c = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
        // SAFETY: c is the fixture's live NUL-terminated FIFO path.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), read(&fifo))
                .await
                .unwrap()
                .is_err()
        );
    }
    #[test]
    fn auth_source_and_private_profile_never_overlap_or_fallback() {
        assert!(source_scope(
            Path::new("relative"),
            Path::new("/private"),
            Path::new("/workspace")
        )
        .is_err());
        assert!(source_scope(
            Path::new("/workspace/auth.json"),
            Path::new("/private"),
            Path::new("/workspace")
        )
        .is_err());
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp.path().join("codex")).unwrap();
        no_private_auth(temp.path()).unwrap();
        std::fs::write(temp.path().join("codex/auth.json"), "synthetic").unwrap();
        assert_eq!(
            no_private_auth(temp.path()).unwrap_err().code,
            "CODEX_AUTH_PROFILE_CONFLICT"
        );
        let context = crate::test_context::context(temp.path().join("context"));
        assert!(context.codex_auth_file().is_none());
        assert_eq!(
            context
                .with_codex_auth_file("/explicit/auth.json".into())
                .codex_auth_file(),
            Some(Path::new("/explicit/auth.json"))
        );
    }
}
