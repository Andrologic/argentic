//! Bounded stdio client. Protocol JSON is metadata; authored JSON travels inside
//! strings so Codex's ordinary JSON decoder cannot round AgSDL numbers.
use super::{
    auth,
    profile::{self, Profile},
};
use crate::persistence::{failure, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, ChildStdout};

const REPLY_TIMEOUT: Duration = Duration::from_secs(2);
// Refresh holds the lock for the auth read, then delivery and attestation.
const REPLY_AUTH_LOCK_TIMEOUT: Duration = auth::TIMEOUT
    .saturating_mul(2)
    .saturating_add(REPLY_TIMEOUT);

/// A writer handle lets the owned session keep reading steer receipts while
/// the human broker is waiting for admission to send its bounded response.
#[derive(Clone)]
pub(crate) struct ReplySender030(
    std::sync::Arc<tokio::sync::Mutex<ChildStdin>>,
    Option<auth::Guard>,
);
impl ReplySender030 {
    async fn send(&self, message: &Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(message)?;
        if bytes.len() > 2_000_000 {
            return Err(failure(
                "UNSUPPORTED",
                "input",
                "Codex request exceeds the bounded protocol limit",
            ));
        }
        bytes.push(b'\n');
        let mut stdin = self.0.lock().await;
        stdin.write_all(&bytes).await.map_err(|_| {
            failure(
                "NATIVE_UNCERTAIN",
                "operation",
                "Codex request may have been sent",
            )
        })?;
        stdin.flush().await.map_err(|_| {
            failure(
                "NATIVE_UNCERTAIN",
                "operation",
                "Codex request flush is uncertain",
            )
        })
    }
    pub(crate) async fn answer_request030(&self, id: Value, result: Value) -> Result<()> {
        self.answer_request_checked030(id, std::future::ready(result))
            .await
    }
    /// Re-evaluate cancellation and the grant after waiting for auth refresh.
    /// The existing approval broker still owns admission through physical send.
    pub(crate) async fn answer_request_checked030(
        &self,
        id: Value,
        result: impl std::future::Future<Output = Value> + Send,
    ) -> Result<()> {
        if !id.is_string() && !id.is_u64() {
            return Err(failure(
                "CORRELATION",
                "protocol",
                "Invalid native request id",
            ));
        }
        let auth = match &self.1 {
            Some(auth) => Some(
                tokio::time::timeout(REPLY_AUTH_LOCK_TIMEOUT, auth.0.lock())
                    .await
                    .map_err(|_| auth::error("CODEX_AUTH_TIMEOUT"))?,
            ),
            None => None,
        };
        let reply_deadline = tokio::time::Instant::now() + REPLY_TIMEOUT;
        if let Some(auth) = &auth {
            tokio::time::timeout_at(reply_deadline, auth.check_current())
                .await
                .map_err(|_| auth::error("CODEX_AUTH_TIMEOUT"))??;
        }
        tokio::time::timeout_at(reply_deadline, async {
            self.send(&json!({"id":id,"result":result.await})).await
        })
        .await
        .map_err(|_| {
            failure(
                "NATIVE_UNCERTAIN",
                "operation",
                "Codex request delivery timed out",
            )
        })?
    }
}

pub(crate) struct Client {
    stdin: ReplySender030,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
    asynchronous_steer: bool,
    pending: Vec<Value>,
    pending_bytes: usize,
    frame: Vec<u8>,
    auth_source: Option<PathBuf>,
    expected_account: Option<String>,
    external_auth: Option<auth::Guard>,
    deferred: VecDeque<Value>,
}
impl Client {
    pub fn new(stdin: ChildStdin, stdout: ChildStdout) -> Self {
        Self {
            stdin: ReplySender030(std::sync::Arc::new(tokio::sync::Mutex::new(stdin)), None),
            stdout: BufReader::new(stdout),
            next_id: 0,
            asynchronous_steer: false,
            pending: Vec::new(),
            pending_bytes: 0,
            frame: Vec::new(),
            auth_source: None,
            expected_account: None,
            external_auth: None,
            deferred: VecDeque::new(),
        }
    }
    async fn send(&mut self, message: &Value) -> Result<()> {
        self.stdin.send(message).await
    }
    pub(crate) fn reply_sender030(&self) -> ReplySender030 {
        ReplySender030(self.stdin.0.clone(), self.external_auth.clone())
    }
    pub(crate) fn use_auth_source(
        &mut self,
        source: Option<PathBuf>,
        expected_account: Option<String>,
    ) {
        self.auth_source = source;
        self.expected_account = expected_account;
    }
    pub(crate) async fn next(&mut self) -> Result<Value> {
        if let Some(value) = self.deferred.pop_front() {
            return Ok(value);
        }
        self.wire_next().await
    }
    async fn wire_next(&mut self) -> Result<Value> {
        loop {
            let chunk =
                self.stdout.fill_buf().await.map_err(|_| {
                    failure("NATIVE_UNCERTAIN", "stdio", "Codex protocol read failed")
                })?;
            if chunk.is_empty() {
                return Err(failure(
                    "NATIVE_UNCERTAIN",
                    "stdio",
                    "Codex closed stdio without the required receipt",
                ));
            }
            let end = chunk
                .iter()
                .position(|byte| *byte == b'\n')
                .map(|index| index + 1);
            let count = end.unwrap_or(chunk.len());
            if self.frame.len() + count > 2_000_000 {
                return Err(failure(
                    "NATIVE_UNCERTAIN",
                    "stdio",
                    "Codex protocol frame exceeds the limit",
                ));
            }
            self.frame.extend_from_slice(&chunk[..count]);
            self.stdout.consume(count);
            if end.is_some() {
                break;
            }
        }
        let bytes = std::mem::take(&mut self.frame);
        serde_json::from_slice(&bytes).map_err(|_| {
            failure(
                "NATIVE_UNCERTAIN",
                "stdio",
                "Malformed Codex protocol frame",
            )
        })
    }
    pub(crate) async fn begin_request(&mut self, method: &str, params: Value) -> Result<u64> {
        self.next_id += 1;
        let id = self.next_id;
        self.send(&json!({"id":id,"method":method,"params":params}))
            .await?;
        Ok(id)
    }
    pub(crate) async fn answer_request030(&mut self, id: Value, result: Value) -> Result<()> {
        self.reply_sender030().answer_request030(id, result).await
    }
    pub(crate) fn response_value030(&mut self, value: &Value) -> Result<Value> {
        if value.get("error").is_some() {
            return Err(failure(
                "CODEX_REQUEST_FAILED",
                "protocol",
                "Codex rejected the request; no replacement execution was started",
            ));
        }
        value.get("result").cloned().ok_or_else(|| {
            failure(
                "NATIVE_UNCERTAIN",
                "protocol",
                "Codex response has no result",
            )
        })
    }
    pub async fn request(&mut self, method: &str, params: Value) -> Result<Value> {
        let id = self.begin_request(method, params).await?;
        self.response(id).await
    }
    pub(crate) fn enable_asynchronous_steer(&mut self) {
        self.asynchronous_steer = true;
    }
    /// Requests from the server always have a method. A delayed reply to one
    /// of our issued IDs can be ignored once its consumer has retired.
    pub(crate) fn is_reply(&self, frame: &Value) -> bool {
        self.asynchronous_steer
            && frame.get("method").is_none()
            && frame["id"]
                .as_u64()
                .is_some_and(|id| id > 0 && id <= self.next_id)
            && (frame.get("result").is_some() || frame.get("error").is_some())
    }
    pub(crate) async fn notification(&mut self) -> Result<Value> {
        if !self.pending.is_empty() {
            let value = self.pending.remove(0);
            self.pending_bytes = self
                .pending_bytes
                .saturating_sub(serde_json::to_vec(&value)?.len());
            Ok(value)
        } else {
            self.next().await
        }
    }
    pub(crate) async fn response(&mut self, id: u64) -> Result<Value> {
        let frame = self.response_frame(id).await?;
        self.response_value030(&frame)
    }
    async fn response_frame(&mut self, id: u64) -> Result<Value> {
        loop {
            let value = self.next().await?;
            if self.handle_auth_request(&value).await? {
                continue;
            }
            if value.get("method").is_none() && value.get("id").and_then(Value::as_u64) == Some(id)
            {
                return Ok(value);
            }
            if self.is_reply(&value) {
                continue;
            }
            // Server requests could ask for approval or run a client tool. This
            // profile has no client tools and never grants an escalation.
            if value.get("id").is_some() {
                self.send(&json!({"id":value["id"],"error":{"code":-32601,"message":"Client requests are unavailable in Macro's isolated native profile"}})).await?;
                return Err(failure(
                    "CODEX_RPC_SERVER_REQUEST_UNQUALIFIED",
                    "protocol",
                    "Codex requested an unavailable host capability",
                ));
            }
            self.pending_bytes += serde_json::to_vec(&value)?.len();
            if self.pending.len() >= 1000 || self.pending_bytes > 4_000_000 {
                return Err(failure(
                    "NATIVE_UNCERTAIN",
                    "protocol",
                    "Codex notification limit exceeded",
                ));
            }
            self.pending.push(value);
        }
    }
    pub async fn initialize(&mut self) -> Result<()> {
        self.request("initialize", json!({"clientInfo":{"name":"macro_agsdl","version":"1"},"capabilities":{"experimentalApi":true}})).await?;
        self.send(&json!({"method":"initialized"})).await
    }
    pub async fn preflight(&mut self, profile: &Profile, cwd: &str, read_only: bool) -> Result<()> {
        let config = self
            .request(
                "config/read",
                json!({"includeLayers":true,"cwd":profile.bootstrap}),
            )
            .await?;
        profile::verify_layers(
            &config,
            profile,
            Path::new(cwd),
            read_only,
            self.auth_source.as_deref(),
        )
        .await?;
        let skills = self
            .request(
                "skills/list",
                json!({"cwds":[profile.bootstrap],"forceReload":true}),
            )
            .await?;
        verify_skills(&skills, &profile.bootstrap)?;
        // This local command has no model or account dependency. Initializing
        // app-server alone does not prove that its nested native sandbox works.
        let command = self.request("command/exec",json!({"command":["/usr/bin/true"],"cwd":cwd,"permissionProfile":"macro-agsdl","timeoutMs":5000,"outputBytesCap":4096})).await?;
        if command["exitCode"].as_i64() != Some(0) {
            return Err(failure(
                "CODEX_SANDBOX_UNQUALIFIED",
                "engine",
                "The native Codex tool sandbox could not start inside the isolated host profile",
            ));
        }
        self.bootstrap_auth(profile, std::path::Path::new(cwd), read_only)
            .await
    }
    #[cfg(test)]
    pub async fn qualify(
        &mut self,
        profile: &Profile,
        cwd: &str,
        read_only: bool,
    ) -> Result<(Vec<String>, String)> {
        let (models, account) = self.qualify_catalogue030(profile, cwd, read_only).await?;
        Ok((
            models
                .iter()
                .filter_map(|model| model["name"].as_str().map(str::to_owned))
                .collect(),
            account,
        ))
    }
    pub async fn qualify_catalogue030(
        &mut self,
        profile: &Profile,
        cwd: &str,
        read_only: bool,
    ) -> Result<(Vec<Value>, String)> {
        self.preflight(profile, cwd, read_only).await?;
        let account_digest = self.current_account_digest().await?;
        let models = self.request("model/list", json!({"limit":100})).await?;
        Ok((model_observations030(&models)?, account_digest))
    }

    pub(crate) async fn current_account_digest(&mut self) -> Result<String> {
        let account = self
            .request("account/read", json!({"refreshToken":false}))
            .await?;
        if account.get("account").is_none_or(Value::is_null) {
            return Err(failure(
                "CODEX_LOGIN_REQUIRED",
                "engine",
                "Connect a test account in the private Codex profile",
            ));
        }
        let mut user_id = required(&account, "userId").ok();
        if user_id.is_none()
            && self.external_auth.is_none()
            && account["account"]["type"] == "chatgpt"
        {
            user_id = self.managed_user_id(&account).await?;
        }
        let identity = account_identity(&account, user_id, self.external_auth.is_some())?;
        let account_digest = account_digest(&account, &identity)?;
        if let Some(auth) = &self.external_auth {
            let state = auth.lock_current().await?;
            if state.account_digest.as_deref() != Some(&account_digest) {
                return Err(auth::error("CODEX_AUTH_ACCOUNT_CHANGED"));
            }
        }
        Ok(account_digest)
    }

    async fn managed_user_id(&mut self, account: &Value) -> Result<Option<String>> {
        const METHOD: &str = "accountSession/list";
        let id = self
            .begin_request(METHOD, json!({"refreshWorkspaceMetadata":false}))
            .await?;
        let frame = self.response_frame(id).await?;
        let error = &frame["error"];
        let code = error["code"].as_i64();
        // Older releases can reject this RPC during deserialization or at
        // the experimental capability check. Other errors block attestation.
        if code == Some(-32601)
            || (code == Some(-32600)
                && error["message"].as_str().is_some_and(|message| {
                    message == "accountSession/list requires experimentalApi capability"
                        || (message.contains(METHOD)
                            && (message.contains("unknown method")
                                || message.contains("unknown variant")))
                }))
        {
            return Ok(None);
        }
        let sessions = self.response_value030(&frame)?;
        let inconsistent = || {
            failure(
                "CODEX_ACCOUNT_UNQUALIFIED",
                "authentication",
                "Codex did not report a consistent active ChatGPT session and workspace",
            )
        };
        let entries = sessions["sessions"].as_array().ok_or_else(inconsistent)?;
        if entries.is_empty() && sessions.get("activeSessionId").is_some_and(Value::is_null) {
            return Ok(None);
        }
        let active = required(&sessions, "activeSessionId").map_err(|_| inconsistent())?;
        let workspace = required(&account["workspaceRouting"], "chatgptAccountId")?;
        let mut matches = entries
            .iter()
            .filter(|session| session["sessionId"] == active);
        let session = matches.next().ok_or_else(inconsistent)?;
        if matches.next().is_some()
            || session["isActive"] != true
            || session["selectedWorkspaceAccountId"] != workspace
            || !matches!((required(session, "email"), required(&account["account"], "email")),
                (Ok(session_email), Ok(read_email)) if session_email == read_email)
        {
            return Err(inconsistent());
        }
        Ok(required(session, "userId").ok())
    }
}

pub(crate) const ACCOUNT_DIGEST_PREFIX: &str = "sha256:chatgpt-user-v2:";

fn account_identity(
    account: &Value,
    user_id: Option<String>,
    external: bool,
) -> Result<auth::Identity> {
    if account["account"]["type"] != "chatgpt" {
        return Err(failure(
            "CODEX_ACCOUNT_UNQUALIFIED",
            "engine",
            "Codex account identity cannot be attested for this profile",
        ));
    }
    if let Some(user_id) = user_id {
        return Ok(auth::Identity::UserId(user_id));
    }
    let email = required(&account["account"], "email").map_err(|_| {
        if external {
            auth::error("CODEX_AUTH_IDENTITY_UNAVAILABLE")
        } else {
            failure(
                "CODEX_ACCOUNT_UNQUALIFIED",
                "authentication",
                "Codex did not provide a user ID or email for the active ChatGPT user",
            )
        }
    })?;
    Ok(auth::Identity::Email(email))
}

fn account_digest(account: &Value, identity: &auth::Identity) -> Result<String> {
    let (identity_kind, identity) = identity.parts();
    let routing = &account["workspaceRouting"];
    Ok(format!(
        "{ACCOUNT_DIGEST_PREFIX}{:x}",
        Sha256::digest(serde_json::to_vec(&(
            identity_kind,
            identity,
            required(routing, "chatgptAccountId")?,
            required(routing, "backendOrigin")?,
            required(routing, "accountRoutingOverride")?
        ))?)
    ))
}

#[cfg(all(test, unix))]
#[path = "auth_tests.rs"]
mod auth_tests;

impl Client {
    pub(crate) async fn check_auth_current(&self) -> Result<()> {
        if let Some(auth) = &self.external_auth {
            drop(auth.lock_current().await?);
        }
        Ok(())
    }
    async fn bootstrap_auth(
        &mut self,
        profile: &Profile,
        workspace: &Path,
        read_only: bool,
    ) -> Result<()> {
        let Some(source) = self.auth_source.clone() else {
            return Ok(());
        };
        if self.external_auth.is_some() {
            return self.check_auth_current().await;
        }
        let credential = auth::read(&source).await?;
        let state = auth::Guard(std::sync::Arc::new(tokio::sync::Mutex::new(
            auth::Session {
                source,
                profile: profile.clone(),
                workspace: workspace.to_owned(),
                read_only,
                account_id: credential.account_id.clone(),
                token_fingerprint: credential.fingerprint(),
                account_digest: None,
                account_identity: None,
                valid: false,
            },
        )));
        self.external_auth = Some(state.clone());
        let result = tokio::time::timeout(auth::TIMEOUT, async {
            let response = self.request("account/login/start", json!({"type":"chatgptAuthTokens", "accessToken":credential.access_token, "chatgptAccountId":credential.account_id})).await
                .map_err(|_| auth::error("CODEX_AUTH_FAILED"))?;
            if response["type"] != "chatgptAuthTokens" { return Err(auth::error("CODEX_AUTH_FAILED")); }
            let mut guard = state.0.lock().await;
            let expected = self.expected_account.clone();
            self.check_external_account(&mut guard, expected.as_deref()).await?;
            guard.valid = true;
            Ok(())
        }).await.map_err(|_| auth::error("CODEX_AUTH_TIMEOUT"))?;
        result
    }

    /// Consume only the auth callback before approval/steer classification. Call
    /// outside cancellable notification selects; the run's outer Stop still
    /// cancels this operation and owns the contained process through drainage.
    pub(crate) async fn handle_auth_request(&mut self, event: &Value) -> Result<bool> {
        if event["method"] != "account/chatgptAuthTokens/refresh" {
            return Ok(false);
        }
        let state = self
            .external_auth
            .clone()
            .ok_or_else(|| auth::error("CODEX_AUTH_FAILED"))?;
        let mut guard = state.0.lock().await;
        let was_valid = guard.valid;
        guard.valid = false;
        let id = &event["id"];
        if !was_valid
            || (!id.is_u64()
                && !id
                    .as_str()
                    .is_some_and(|id| !id.is_empty() && id.len() <= 256))
            || event["params"]["reason"] != "unauthorized"
            || event["params"]["previousAccountId"].as_str() != Some(&guard.account_id)
        {
            return Err(auth::error("CODEX_AUTH_ACCOUNT_CHANGED"));
        }
        let credential = auth::read(&guard.source).await?;
        if credential.account_id != guard.account_id {
            return Err(auth::error("CODEX_AUTH_ACCOUNT_CHANGED"));
        }
        if credential.fingerprint() == guard.token_fingerprint {
            return Err(auth::error("CODEX_AUTH_REFRESH_REQUIRED"));
        }
        // Codex can read the previous auth while its refresh task is still
        // committing this reply. Bind the replacement before giving it to Codex.
        credential.check_identity(
            guard
                .account_identity
                .as_ref()
                .ok_or_else(|| auth::error("CODEX_AUTH_IDENTITY_UNAVAILABLE"))?,
        )?;
        let fingerprint = credential.fingerprint();
        let result = tokio::time::timeout(auth::TIMEOUT, async {
            // No generic reply guard here: this operation owns it until the
            // renewed credential's real account/routing is attested below.
            self.send(&json!({"id":id,"result":{"accessToken":credential.access_token,"chatgptAccountId":credential.account_id}})).await?;
            self.check_external_account(&mut guard, None).await
        }).await.map_err(|_| auth::error("CODEX_AUTH_TIMEOUT"))?;
        result?;
        guard.token_fingerprint = fingerprint;
        guard.valid = true;
        Ok(true)
    }

    async fn check_external_account(
        &mut self,
        state: &mut auth::Session,
        expected: Option<&str>,
    ) -> Result<()> {
        let account = self
            .auth_response("account/read", json!({"refreshToken":false}))
            .await?;
        let identity = account_identity(&account, required(&account, "userId").ok(), true)
            .map_err(|error| {
                if error.code == "CODEX_AUTH_IDENTITY_UNAVAILABLE" {
                    error
                } else {
                    auth::error("CODEX_AUTH_FAILED")
                }
            })?;
        let digest =
            account_digest(&account, &identity).map_err(|_| auth::error("CODEX_AUTH_FAILED"))?;
        if account["workspaceRouting"]["chatgptAccountId"].as_str() != Some(&state.account_id)
            || expected.is_some_and(|expected| expected != digest)
            || state
                .account_digest
                .as_ref()
                .is_some_and(|old| old != &digest)
        {
            return Err(auth::error("CODEX_AUTH_ACCOUNT_CHANGED"));
        }
        // Login/refresh may reload managed configuration. Re-attest the exact
        // existing profile before the auth lock can release a physical reply.
        let profile = &state.profile;
        let config = self
            .auth_response(
                "config/read",
                json!({"includeLayers":true,"cwd":profile.bootstrap}),
            )
            .await?;
        profile::verify_layers(
            &config,
            profile,
            &state.workspace,
            state.read_only,
            Some(&state.source),
        )
        .await?;
        let skills = self
            .auth_response(
                "skills/list",
                json!({"cwds":[profile.bootstrap],"forceReload":true}),
            )
            .await?;
        verify_skills(&skills, &profile.bootstrap)?;
        let command = self.auth_response("command/exec",json!({"command":["/usr/bin/true"],"cwd":state.workspace,"permissionProfile":"macro-agsdl","timeoutMs":5000,"outputBytesCap":4096})).await?;
        if command["exitCode"].as_i64() != Some(0) {
            return Err(failure(
                "CODEX_SANDBOX_UNQUALIFIED",
                "engine",
                "The native Codex tool sandbox could not start inside the isolated host profile",
            ));
        }
        auth::check_no_private_auth(&profile.directory).await?;
        if auth::read(&state.source).await?.account_id != state.account_id {
            return Err(auth::error("CODEX_AUTH_ACCOUNT_CHANGED"));
        }
        state.account_digest = Some(digest);
        state.account_identity = Some(identity);
        Ok(())
    }

    async fn auth_response(&mut self, method: &str, params: Value) -> Result<Value> {
        let id = self.begin_request(method, params).await?;
        let mut held = Vec::new();
        let mut held_bytes = self.deferred.iter().try_fold(0usize, |size, value| {
            serde_json::to_vec(value).map(|bytes| size + bytes.len())
        })?;
        loop {
            let value = self.wire_next().await?;
            if value.get("method").is_none() && value["id"].as_u64() == Some(id) {
                let result = self
                    .response_value030(&value)
                    .map_err(|_| auth::error("CODEX_AUTH_FAILED"))?;
                self.deferred.extend(held);
                return Ok(result);
            }
            if value["method"] == "account/chatgptAuthTokens/refresh" {
                return Err(auth::error("CODEX_AUTH_REFRESH_REQUIRED"));
            }
            held_bytes += serde_json::to_vec(&value)?.len();
            if self.deferred.len() + held.len() >= 1000 || held_bytes > 4_000_000 {
                return Err(auth::error("CODEX_AUTH_FAILED"));
            }
            held.push(value);
        }
    }
}
#[cfg(test)]
fn conclusive_turn(value: &Value, turn: &str) -> Result<bool> {
    if required(value, "id")? != turn {
        return Err(failure(
            "CORRELATION",
            "turn",
            "Codex completed another native turn",
        ));
    }
    match value["status"].as_str() {
        Some("completed") => Ok(false),
        Some("failed" | "interrupted") => Ok(true),
        _ => Err(failure(
            "CORRELATION",
            "turn",
            "Native turn has no conclusive status",
        )),
    }
}

pub(crate) fn required(value: &Value, name: &str) -> Result<String> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty() && value.len() <= 1_000_000)
        .map(str::to_owned)
        .ok_or_else(|| {
            failure(
                "CORRELATION",
                "protocol",
                "Required Codex response field is missing",
            )
        })
}

fn verify_skills(value: &Value, bootstrap: &std::path::Path) -> Result<()> {
    let Some(entries) = value["data"].as_array() else {
        return Err(failure(
            "CODEX_CONTEXT_UNQUALIFIED",
            "skills",
            "Native skills inventory is absent",
        ));
    };
    if entries.len() != 1
        || entries[0]["cwd"] != json!(bootstrap)
        || entries[0]["skills"]
            .as_array()
            .is_none_or(|skills| !skills.is_empty())
        || entries[0]["errors"]
            .as_array()
            .is_none_or(|errors| !errors.is_empty())
    {
        return Err(failure(
            "CODEX_CONTEXT_UNQUALIFIED",
            "skills",
            "Native skills inventory is incomplete, foreign or failed",
        ));
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_correlated_conclusive_turns_can_become_terminal() {
        for (status, failed) in [
            ("completed", false),
            ("failed", true),
            ("interrupted", true),
        ] {
            assert_eq!(
                conclusive_turn(&json!({"id":"turn","status":status}), "turn").unwrap(),
                failed
            );
        }
        for value in [
            json!({"id":"foreign","status":"failed"}),
            json!({"id":"turn","status":"inProgress"}),
            json!({"id":"turn"}),
        ] {
            assert_eq!(
                conclusive_turn(&value, "turn").unwrap_err().code,
                "CORRELATION"
            );
        }
    }
    #[test]
    fn skills_inventory_requires_one_complete_error_free_bootstrap_entry() {
        let root = std::path::Path::new("/synthetic/bootstrap");
        let entry = json!({"cwd":root,"skills":[],"errors":[]});
        verify_skills(&json!({"data":[entry.clone()]}), root).unwrap();
        for value in [
            json!({}),
            json!({"data":[]}),
            json!({"data":[entry.clone(),entry.clone()]}),
            json!({"data":[{"cwd":"/foreign","skills":[],"errors":[]}]}),
            json!({"data":[{"cwd":root,"skills":[]}]}),
            json!({"data":[{"cwd":root,"skills":[],"errors":[{"message":"synthetic discovery failure"}]}]}),
            json!({"data":[{"cwd":root,"skills":[{"name":"unobserved"}],"errors":[]}]}),
        ] {
            assert_eq!(
                verify_skills(&value, root).unwrap_err().code,
                "CODEX_CONTEXT_UNQUALIFIED"
            );
        }
    }
}

/// Preserve only model settings advertised by model/list. No effort or default
/// model is inferred from a module or a hard-coded model catalogue.
pub(crate) fn model_observations030(response: &Value) -> Result<Vec<Value>> {
    let refused = || {
        failure(
            "CODEX_MODEL_UNQUALIFIED",
            "/models",
            "Codex model catalogue is incomplete or inconsistent",
        )
    };
    if !response.get("nextCursor").is_none_or(Value::is_null) {
        return Err(refused());
    }
    let mut names = std::collections::BTreeSet::new();
    let mut defaults = 0;
    let models = response["data"].as_array().ok_or_else(refused)?.iter().map(|model| {
        let name = model["model"].as_str().filter(|s| !s.is_empty()).ok_or_else(refused)?;
        if !names.insert(name) { return Err(refused()); }
        let efforts = model["supportedReasoningEfforts"].as_array().ok_or_else(refused)?.iter().map(|entry| {
            entry["reasoningEffort"].as_str().filter(|s| !s.is_empty()).map(str::to_owned).ok_or_else(refused)
        }).collect::<Result<Vec<_>>>()?;
        let default = model["defaultReasoningEffort"].as_str().ok_or_else(refused)?;
        if !efforts.iter().any(|effort| effort == default) || efforts.iter().collect::<std::collections::BTreeSet<_>>().len() != efforts.len() { return Err(refused()); }
        let is_default = model["isDefault"].as_bool().ok_or_else(refused)?;
        defaults += usize::from(is_default);
        Ok(json!({"name":name,"efforts":efforts,"defaultEffort":default,"isDefault":is_default}))
    }).collect::<Result<Vec<_>>>()?;
    if models.is_empty() || defaults > 1 {
        return Err(refused());
    }
    Ok(models)
}

#[cfg(test)]
mod catalogue030_tests {
    use super::*;
    #[test]
    fn model_catalogue_keeps_observed_efforts_and_refuses_incomplete_pages() {
        let response = json!({"data":[{"model":"synthetic-model","supportedReasoningEfforts":[{"reasoningEffort":"medium"},{"reasoningEffort":"high"}],"defaultReasoningEffort":"medium","isDefault":true}],"nextCursor":null});
        let models = model_observations030(&response).unwrap();
        assert_eq!(
            models[0],
            json!({"name":"synthetic-model","efforts":["medium","high"],"defaultEffort":"medium","isDefault":true})
        );
        let mut incomplete = response.clone();
        incomplete["nextCursor"] = json!("next");
        assert!(model_observations030(&incomplete).is_err());
        let mut invalid = response.clone();
        invalid["data"][0]["defaultReasoningEffort"] = json!("invented");
        assert!(model_observations030(&invalid).is_err());
        let mut duplicate = response.clone();
        duplicate["data"]
            .as_array_mut()
            .unwrap()
            .push(response["data"][0].clone());
        assert!(model_observations030(&duplicate).is_err());
    }
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn skill_reply_times_out_when_app_server_stops_reading() {
    use crate::process::ContainedBackgroundProcess;
    use std::{os::fd::AsRawFd, process::Stdio, time::Duration};

    let mut command = tokio::process::Command::new("/bin/sh");
    command
        .args([
            "-c",
            r#"
IFS= read -r turn
printf '%s\n' '{"id":1,"result":{"turn":{"id":"turn"}}}'
printf '%s\n' '{"id":"skill","method":"item/tool/call","params":{"tool":"agsdl_load_skill"}}'
exec /bin/sleep 60
"#,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut process = ContainedBackgroundProcess::spawn(command).unwrap();
    let stdin = process.take_stdin().unwrap();
    // SAFETY: stdin owns an open pipe fd, and F_SETPIPE_SZ takes the new integer capacity.
    let capacity = unsafe { libc::fcntl(stdin.as_raw_fd(), libc::F_SETPIPE_SZ, 4096) };
    assert!(capacity > 0 && capacity < 256 * 1024);
    let mut client = Client::new(stdin, process.take_stdout().unwrap());
    let outcome = tokio::time::timeout(Duration::from_secs(5), async {
        let turn = client.request("turn/start", json!({})).await?;
        assert_eq!(turn["turn"]["id"], "turn");
        let request = client.notification().await?;
        assert_eq!(request["params"]["tool"], "agsdl_load_skill");
        let text = "a".repeat(256 * 1024);
        client
            .answer_request030(
                request["id"].clone(),
                json!({"success":true,"contentItems":[{"type":"inputText","text":text}]}),
            )
            .await
    })
    .await;
    // Keep stdin open during termination so EOF cannot end the fixture.
    process.terminate_bounded().await.unwrap();
    let error = outcome
        .expect("Codex skill reply remained blocked")
        .unwrap_err();
    assert_eq!(error.code, "NATIVE_UNCERTAIN");
    assert_eq!(error.message, "Codex request delivery timed out");
}
