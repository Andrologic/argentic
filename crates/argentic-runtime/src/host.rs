//! Approved host policy inputs. These leases freeze inputs, never grant work.
#![deny(missing_docs)]

use crate::{
    permissions::RequestedPermissions,
    persistence::{dto::EngineSourceRevision, Result},
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    future::Future,
    num::{NonZeroU32, NonZeroU64},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
};

pub use crate::engine::runtime::admission::{
    AgentCapacity, AgentCapacityCount, AgentGroupLimit, AgentLimits,
};

/// A deferred native policy lookup that retains the provider’s borrowed state.
pub type PolicyFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// Host-specific tooling ceiling used by native checks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectToolPolicy {
    /// Whether native tools must operate in read-only mode.
    #[serde(default)]
    pub read_only: bool,
}

impl From<&Value> for ProjectToolPolicy {
    fn from(legacy: &Value) -> Self {
        Self {
            read_only: legacy.get("readOnly").and_then(Value::as_bool) == Some(true),
        }
    }
}

/// Retains the host's actual approval/configuration locks until admission ends.
pub struct ProjectPolicyLease {
    /// Approved project tooling ceiling.
    pub tools: ProjectToolPolicy,
    /// Approved permissions for the project’s AgSDL execution.
    pub agsdl_host_permissions: RequestedPermissions,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(crate) read_only_commands: Option<Vec<String>>,
    _guard: Box<dyn Send + Sync>,
}
impl ProjectPolicyLease {
    /// Freeze project tools and permissions while retaining the actual guard.
    pub fn new(
        tools: ProjectToolPolicy,
        agsdl_host_permissions: RequestedPermissions,
        guard: impl Send + Sync + 'static,
    ) -> Self {
        Self {
            tools,
            agsdl_host_permissions,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            read_only_commands: None,
            _guard: Box::new(guard),
        }
    }
    /// Restrict direct Linux command calls to these exact, read-only scripts.
    /// The caller must retain the approval lock in this lease. An empty list
    /// revokes all commands. Agent and MCP permissions are unchanged.
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub fn with_read_only_commands(mut self, commands: Vec<String>) -> Self {
        self.read_only_commands = Some(commands);
        self
    }
}
/// An approved host permission ceiling held under its original guard.
pub struct HostPolicyLease {
    permissions: RequestedPermissions,
    fingerprint: String,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(crate) read_only_commands: Option<Vec<String>>,
    _guard: Box<dyn Send + Sync>,
}
impl HostPolicyLease {
    /// Freeze the approved ceiling while retaining its actual guard.
    pub fn new(
        permissions: RequestedPermissions,
        fingerprint: String,
        guard: impl Send + Sync + 'static,
    ) -> Self {
        Self {
            permissions,
            fingerprint,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            read_only_commands: None,
            _guard: Box::new(guard),
        }
    }
    /// Borrow the approved host permission ceiling.
    pub fn permissions(&self) -> &RequestedPermissions {
        &self.permissions
    }
    /// Borrow the opaque fingerprint of the locked policy.
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }
    /// Restrict direct Linux command calls to these exact, read-only scripts.
    /// The caller must retain the approval lock in this lease. An empty list
    /// revokes all commands. Agent and MCP permissions are unchanged.
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub fn with_read_only_commands(mut self, commands: Vec<String>) -> Self {
        self.read_only_commands = Some(commands);
        self
    }
}

/// Native host implementations return only approved policy projections and
/// retain their real locks. They expose neither provider configuration nor secrets.
pub trait PolicySource: Send + Sync {
    /// Lock and return the approved project tools and permissions.
    fn lock_project<'a>(&'a self, project: &'a str) -> PolicyFuture<'a, ProjectPolicyLease>;
    /// Lock and return the approved host permission ceiling.
    fn lock_ceiling(&self) -> PolicyFuture<'_, HostPolicyLease>;

    /// Retains both policy projections through one admission. Sources that
    /// share a lock must override this method and acquire that lock only once.
    fn lock_ceiling_and_project<'a>(
        &'a self,
        project: &'a str,
    ) -> PolicyFuture<'a, (HostPolicyLease, ProjectPolicyLease)> {
        Box::pin(async move {
            let ceiling = self.lock_ceiling().await?;
            let project = self.lock_project(project).await?;
            Ok((ceiling, project))
        })
    }
}

/// Resolves one server's declared secrets just before connecting or spawning.
/// Return exactly the requested names, or None if they cannot be supplied.
pub type McpSecretProvider = dyn Fn(&EngineSourceRevision, &str, &[String]) -> Option<BTreeMap<String, String>>
    + Send
    + Sync;

/// Where to send one declared secret on a remote MCP connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpHttpSecret {
    /// Use the Authorization header with a Bearer scheme.
    Bearer,
    /// Use the specified dedicated header.
    Header(String),
}

/// Authorizes the exact source, server, URL and frozen destination addresses.
/// Return the delivery rule for each declared secret, or None to refuse.
pub type McpHttpAuthorizer = dyn Fn(
        &EngineSourceRevision,
        &str,
        &url::Url,
        &[std::net::SocketAddr],
        &[String],
    ) -> Option<BTreeMap<String, McpHttpSecret>>
    + Send
    + Sync;

/// Correlates a native prompt with one retained call and DNS-pinned endpoint.
#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpPrivateRequest {
    /// Opaque identifier of the one-shot prompt.
    pub request_id: String,
    /// Host run identifier.
    pub system_start_id: String,
    /// Flow invocation within the run.
    pub flow_invocation_id: String,
    /// Run owner epoch.
    pub owner_epoch: String,
    /// Native host generation.
    pub generation: String,
    /// Retained workflow revision and fingerprint.
    pub source: EngineSourceRevision,
    /// Authored block address, including composition segments.
    pub step: Vec<String>,
    /// Specific visit to this block.
    pub activation_id: String,
    /// Effect that started the visit.
    pub effect_id: String,
    /// Reserved native call identifier.
    pub call_id: String,
    /// Server declared in the workflow.
    pub server: String,
    /// Exact tool to execute.
    pub tool: String,
    /// Canonical URL shown on the card.
    pub url: String,
    /// Addresses authorized for this session, in canonical order.
    pub addresses: Vec<std::net::SocketAddr>,
    /// Name declared in the retained secrets requirements.
    pub secret_name: String,
    /// Upper bound for the card lifetime in milliseconds.
    pub timeout_ms: u64,
}

/// In-memory bearer header. It has no serialization or debug implementation.
pub struct McpPrivateBearer(pub(crate) reqwest::header::HeaderValue);

impl McpPrivateBearer {
    /// Validate a token and mark the resulting header as sensitive.
    pub fn from_token(token: &str) -> Option<Self> {
        if token.is_empty() || token.len() > 4096 || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return None;
        }
        let mut header = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}")).ok()?;
        header.set_sensitive(true);
        Some(Self(header))
    }
}

/// Decision delivered through the future for one exact prompt.
pub enum McpPrivateDecision {
    /// Continue with a freshly supplied token.
    Supplied(McpPrivateBearer),
    /// The person refused the request.
    Declined,
    /// The host could not safely open or maintain the card.
    Unavailable,
}

/// A lease retaining the native lock that serializes changes to private MCP consent.
pub struct McpPrivateLease(pub(crate) Box<dyn Send>);

impl McpPrivateLease {
    /// Own the host's actual revocation guard through the HTTP handoff.
    pub fn new(guard: impl Send + 'static) -> Self {
        Self(Box::new(guard))
    }
}

/// Native private MCP broker. This interface is only available to embedded hosts.
pub trait McpPrivateHost: Send + Sync {
    /// Confirm the vault entry is absent, then prompt on the owning private UI.
    /// Correlate any reply by request and owner. Close the card when this future
    /// is dropped, including on timeout or run cancellation.
    fn request<'a>(
        &'a self,
        request: &'a McpPrivateRequest,
    ) -> PolicyFuture<'a, McpPrivateDecision>;

    /// Confirm current consent for the exact request, including changes reverted
    /// since the first check. Hold it through the HTTP handoff. This guard
    /// must be independently acquirable before the regular project policy lease.
    fn lock_current<'a>(
        &'a self,
        request: &'a McpPrivateRequest,
    ) -> PolicyFuture<'a, Option<McpPrivateLease>>;
}

/// Operator view of one private MCP call. It contains only journal metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpPrivateStatus {
    /// Last recorded prompt status.
    pub prompt_state: String,
    /// An HTTP tool handoff was durably reserved and may have reached the server.
    pub may_have_dispatched: bool,
    /// The confirmed terminal status, if received before interruption.
    pub outcome: Option<String>,
}

/// File publication failures observed after the Argentic workers have joined.
/// Details can contain workspace paths and belong in an operator-only sink.
#[derive(Debug)]
pub struct ArgenticPublicationReport {
    /// Run containing the affected work.
    pub system_start_id: String,
    /// Affected work activation.
    pub activation_id: String,
    /// Native publication failures after worker join.
    pub failures: argentic_harness::tools::PublicationFailures,
}

#[derive(Clone)]
/// Native host configuration shared with harness executors.
pub struct HostContext {
    root: PathBuf,
    #[cfg(target_os = "linux")]
    private_data_root: Option<PathBuf>,
    policy: Arc<dyn PolicySource>,
    network: Arc<dyn crate::content_network::ContentNetwork>,
    codex_auth_file: Option<PathBuf>,
    harnesses: crate::harness::HarnessRegistry030,
    mcp_secrets: Option<Arc<McpSecretProvider>>,
    mcp_http: Option<Arc<McpHttpAuthorizer>>,
    mcp_private: Option<Arc<dyn McpPrivateHost>>,
    #[cfg(test)]
    pub(crate) mcp_test_root: Option<reqwest::Certificate>,
    pub(crate) agent_mcp_questions: bool,
    remote_mcp_tool_budget_ms: NonZeroU64,
    pub(crate) mcp_sse_retry_cap_ms: NonZeroU64,
    pub(crate) max_active_work_per_run: Option<NonZeroU32>,
    pub(crate) agent_admission: crate::engine::runtime::admission::AgentAdmission,
    argentic_publication_reports: Option<tokio::sync::mpsc::Sender<ArgenticPublicationReport>>,
    pub(crate) argentic_session_checkpoints: bool,
    // The standalone recovery profile owns the shared request allowance.
    pub(crate) retain_argentic_run_checkpoints: bool,
    // Only the standalone host owns the Codex thread binding ledger.
    pub(crate) retain_codex_bindings: bool,
    // Only the standalone migration ledger installs the operator diagnostics.
    pub(crate) retain_executor_failures: bool,
}
impl HostContext {
    pub(crate) const DEFAULT_REMOTE_MCP_TOOL_BUDGET_MS: NonZeroU64 =
        NonZeroU64::new(60_000).unwrap();

    /// Create a host configuration for a native workspace and policy source.
    pub fn new(root: PathBuf, policy: Arc<dyn PolicySource>) -> Self {
        Self {
            root,
            #[cfg(target_os = "linux")]
            private_data_root: None,
            policy,
            network: Arc::new(crate::content_network::UnavailableNetwork),
            codex_auth_file: None,
            harnesses: crate::harness::HarnessRegistry030::with_codex(),
            mcp_secrets: None,
            mcp_http: None,
            mcp_private: None,
            #[cfg(test)]
            mcp_test_root: None,
            agent_mcp_questions: false,
            remote_mcp_tool_budget_ms: Self::DEFAULT_REMOTE_MCP_TOOL_BUDGET_MS,
            mcp_sse_retry_cap_ms: NonZeroU64::new(
                crate::agsdl_host_calls::raw_mcp::MAX_SSE_RETRY_MS,
            )
            .unwrap(),
            max_active_work_per_run: None,
            agent_admission: Default::default(),
            argentic_publication_reports: None,
            argentic_session_checkpoints: false,
            retain_argentic_run_checkpoints: false,
            retain_codex_bindings: false,
            retain_executor_failures: false,
        }
    }
    /// Store Linux command Call reap witnesses in a host-owned private data root.
    ///
    /// The directory must exist, be owned by the host user with mode 0700,
    /// and keep its Call witness directory outside every granted write scope.
    #[cfg(target_os = "linux")]
    pub fn with_private_data_root(mut self, root: PathBuf) -> Self {
        self.private_data_root = Some(root);
        self
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn private_data_root(&self) -> Option<&Path> {
        self.private_data_root.as_deref()
    }

    /// Install the native harness registry available to this host.
    pub fn with_harnesses(mut self, harnesses: crate::harness::HarnessRegistry030) -> Self {
        self.harnesses = harnesses;
        self
    }

    /// Bounds active native agent, call and approval work in each run.
    /// Unclaimed Starts wait in the outbox until the supervisor retires work.
    pub fn with_max_active_work_per_run(mut self, limit: NonZeroU32) -> Self {
        self.max_active_work_per_run = Some(limit);
        self
    }

    /// Configure shared agent concurrency before the first supervisor attaches.
    /// All clones of the context participate in the same admission queue.
    pub fn with_agent_limits(self, limits: AgentLimits) -> Result<Self> {
        self.agent_admission.configure(limits)?;
        Ok(self)
    }

    /// Snapshot of this context's process-local agent reservations and demand.
    pub fn agent_capacity(&self) -> AgentCapacity {
        self.agent_admission.snapshot()
    }

    /// Borrow the registered native harness adapters.
    pub fn harnesses(&self) -> &crate::harness::HarnessRegistry030 {
        &self.harnesses
    }
    /// Supply the approved transport for content and network calls.
    pub fn with_network(
        mut self,
        network: Arc<dyn crate::content_network::ContentNetwork>,
    ) -> Self {
        self.network = network;
        self
    }
    /// Clone the approved content transport.
    pub fn network(&self) -> Arc<dyn crate::content_network::ContentNetwork> {
        self.network.clone()
    }
    /// Explicit native-host opt-in to read an existing ChatGPT auth file. No
    /// configuration, refresh writes or credentials cross the public API.
    /// The isolated private login remains the default. See HOST.md.
    pub fn with_codex_auth_file(mut self, path: PathBuf) -> Self {
        self.codex_auth_file = Some(path);
        self
    }
    pub(crate) fn codex_auth_file(&self) -> Option<&Path> {
        self.codex_auth_file.as_deref()
    }
    /// Set the provider that resolves declared MCP secret names on demand.
    pub fn with_mcp_secrets(mut self, provider: Arc<McpSecretProvider>) -> Self {
        self.mcp_secrets = Some(provider);
        self
    }
    /// Enables remote MCP with per-connection endpoint consent and secret routing.
    pub fn with_mcp_http(mut self, authorize: Arc<McpHttpAuthorizer>) -> Self {
        self.mcp_http = Some(authorize);
        self
    }
    /// Install the private credential broker for opted-in native HTTPS calls.
    pub fn with_mcp_private(mut self, host: Arc<dyn McpPrivateHost>) -> Self {
        self.mcp_private = Some(host);
        self
    }

    pub(crate) fn mcp_private(&self) -> Option<&Arc<dyn McpPrivateHost>> {
        self.mcp_private.as_ref()
    }

    /// Opt in to publication reports. A full or closed channel never delays
    /// Stop or grants authority to replay a write.
    pub fn with_argentic_publication_reports(
        mut self,
        sender: tokio::sync::mpsc::Sender<ArgenticPublicationReport>,
    ) -> Self {
        self.argentic_publication_reports = Some(sender);
        self
    }

    pub(crate) fn report_argentic_publication(
        &self,
        attempt: &crate::agsdl_host_flow030::FlowWorkAttempt030,
        report: &argentic_harness::r#loop::RunReport,
    ) {
        let Some(sender) = &self.argentic_publication_reports else {
            return;
        };
        let Ok(permit) = sender.try_reserve() else {
            return;
        };
        let failures = report.publication_failures();
        if failures.reports.is_empty() && failures.omitted == 0 {
            return;
        }
        permit.send(ArgenticPublicationReport {
            system_start_id: attempt.identity().system_start_id.clone(),
            activation_id: attempt.work().activation_id.clone(),
            failures,
        });
    }
    /// Enable single-field MCP questions for agents on hosts that can display
    /// and answer them. Independent of tool permissions and off by default.
    pub fn with_agent_mcp_questions(mut self, enabled: bool) -> Self {
        self.agent_mcp_questions = enabled;
        self
    }
    /// Sets the remote MCP machine budget in milliseconds for work without an
    /// authored timeoutMs. The default is 60 seconds.
    pub fn with_remote_mcp_tool_budget_ms(mut self, budget: NonZeroU64) -> Self {
        self.remote_mcp_tool_budget_ms = budget;
        self
    }
    pub(crate) fn remote_mcp_tool_budget_ms(&self) -> NonZeroU64 {
        self.remote_mcp_tool_budget_ms
    }
    pub(crate) fn mcp_http(&self) -> Option<&McpHttpAuthorizer> {
        self.mcp_http.as_deref()
    }
    pub(crate) fn mcp_secrets(
        &self,
        source: &EngineSourceRevision,
        server: &str,
        names: &[String],
    ) -> Option<BTreeMap<String, String>> {
        self.mcp_secrets.as_ref()?(source, server, names)
    }
    /// Set a lower local cap for MCP SSE retry delays, in milliseconds.
    /// The transport always caps the delay at 30 seconds.
    pub fn with_mcp_sse_retry_cap_ms(mut self, cap: NonZeroU64) -> Self {
        self.mcp_sse_retry_cap_ms = cap;
        self
    }

    /// Borrow the native workspace root.
    pub fn root(&self) -> &Path {
        &self.root
    }
    /// Acquire the actual project policy guard and its tool ceiling.
    pub async fn lock_execution_tools(&self, project: &str) -> Result<ProjectPolicyLease> {
        self.policy.lock_project(project).await
    }
    /// Acquire the actual host policy guard and its permission ceiling.
    pub async fn lock_agsdl_host_permissions(&self) -> Result<HostPolicyLease> {
        self.policy.lock_ceiling().await
    }
    pub(crate) async fn lock_ceiling_and_project(
        &self,
        project: &str,
    ) -> Result<(HostPolicyLease, ProjectPolicyLease)> {
        self.policy.lock_ceiling_and_project(project).await
    }
}

/// Current source/policy checks only. A policy result never replaces the
/// runtime's reserved human decision or permits a physical response by itself.
pub trait ActionPolicySource: Send + Sync {
    /// Lock the current policy against a captured run and a native action payload.
    fn lock_current<'a>(
        &'a self,
        capture: &'a crate::persistence::start030::StartCapture030,
        payload: &'a Value,
    ) -> PolicyFuture<'a, ActionPolicyLease>;
}
/// Owns the host's real guards through native delivery and acknowledgement.
pub struct ActionPolicyLease {
    allowed: bool,
    pub(crate) argentic: Option<(crate::permissions::NormalizedPolicy, bool)>,
    _guard: Box<dyn Send + Sync>,
}
impl ActionPolicyLease {
    /// Retain the native guard with the host policy’s current decision.
    pub fn new(allowed: bool, guard: impl Send + Sync + 'static) -> Self {
        Self {
            allowed,
            argentic: None,
            _guard: Box::new(guard),
        }
    }
    /// Supply the locked policy for dynamic paths, proxy destinations and
    /// model-reviewed MCP calls. Keep the underlying guards until delivery.
    /// A model verdict alone cannot authorize an MCP call without this policy.
    pub fn with_argentic_policy(
        mut self,
        policy: crate::permissions::NormalizedPolicy,
        read_only: bool,
    ) -> Self {
        self.argentic = Some((policy, read_only));
        self
    }

    pub(crate) fn allows(&self) -> bool {
        self.allowed
    }
}
