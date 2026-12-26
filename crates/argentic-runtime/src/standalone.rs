//! Single-process host using the production Start transaction and supervisor.
//! Loading inputs never starts a provider. Only explicit preflight/Start may
//! observe a registered harness with the caller's explicit opt-in.
//!
//! Open the host with an approved SHA-256 policy digest and reuse a Start's
//! request ID if its outcome is uncertain.
//!
//! ```no_run
//! # use std::{collections::BTreeSet, path::Path};
//! # use argentic_runtime::{api::EngineEntry, persistence::Result, standalone::{Host, HostOptions}};
//! # async fn run(policy_digest: &str) -> Result<()> {
//! let options = HostOptions::new(
//!     Path::new("private-data"),
//!     Path::new("workspace"),
//!     Path::new("plan.json"),
//!     Path::new("policy.json"),
//!     policy_digest,
//! );
//! let host = Host::open_with_options(options).await?;
//! let entry = EngineEntry { delivery_id: "entry-1".into(), message_json: "{}".into() };
//! let allowed_harnesses = BTreeSet::new();
//! host.preflight_with_harnesses(Some(&entry), &allowed_harnesses)
//!     .await.map_err(|error| error.into_failure())?;
//! let run = host.start_with_harnesses("start-1".into(), Some(entry), &allowed_harnesses).await?;
//! let id = run.receipt.identity.system_start_id;
//! host.shutdown(&[id]).await?;
//! host.close().await?;
//! # Ok(())
//! # }
//! ```
#![deny(missing_docs)]

/// JSON-lines command and response records for the standalone executable.
pub mod stdio;
/// Read-only usage and timing reports for a captured run.
pub mod usage;
pub use usage::{UsageContinuation, UsageReport};

use crate::{
    agsdl_host_argentic030::session::{prepare_resume, SessionResume},
    api::{self, HumanSubmission, StartSession, StreamTasks},
    host::{
        ActionPolicyLease, ActionPolicySource, HostContext, HostPolicyLease, PolicyFuture,
        PolicySource, ProjectPolicyLease, ProjectToolPolicy,
    },
    persistence::{
        self,
        dto::*,
        failure,
        flow030::{FlowEffect030, FlowIdentity030},
        flow_store030::{Authority030, CheckFuture, StoreError030},
        start030::{self, RetainedStart030, StartAuthority030, StartCapture030, StartOutcome030},
        Result,
    },
    source::{OpenedSource, RetainedSource},
    Engine,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{SqliteConnection, SqlitePool};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Read},
    num::{NonZeroU32, NonZeroU64},
    path::{Path, PathBuf},
    sync::{atomic::AtomicBool, Arc, Mutex},
};
use tokio::sync::{oneshot, OwnedRwLockReadGuard, RwLock, Semaphore};

pub use crate::agsdl_host_argentic030::{
    publication::ArgenticPublicationIntent, session::ArgenticSessionCheckpoint,
};
pub use argentic_harness::tools::PublicationSummary;

/// A durable HTTP tool dispatch intent without locally confirmed settlement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentMcpHttpIntent {
    /// Work activation that issued the MCP request.
    pub activation_id: String,
    /// Host-generated attempt identifier.
    pub attempt_id: String,
}

mod response;
pub use response::{ArgenticFinish, ArgenticResponse};

mod sessions;
pub use crate::harness::SessionCapabilities;
pub use sessions::{ActivationSession, SessionCheckpointStatus, SessionResponseStatus};

mod limits;
pub use limits::{DeliveryBacklogLimits, HostCapacity, HostLimits};
mod observation;
mod recovery;
mod verification;
pub use observation::{
    ChangeCursor, ChangeKind, ChangePage, ChangeSnapshot, RunChange, RunSubscription,
    SnapshotReason,
};
pub use verification::{ReplayArea, ReplayReport, ReplayStatus};
#[cfg(windows)]
pub(crate) mod windows_storage;

/// Give queued diagnostics up to 100 ms to reach stderr. Call after draining
/// the host and before shutting down its Tokio runtime.
pub async fn flush_diagnostics() {
    crate::agsdl_host_diagnostics030::flush().await;
}

/// The exact policy file is approved by its SHA-256 at construction. It cannot
/// change during this process. Agent requests are still intersected with it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Policy {
    /// Project, plan and branch approved by the host.
    pub owner: EngineSourceOwner,
    /// Source revision declared by the host.
    pub source_revision: String,
    /// Maximum approved AgSDL permissions.
    pub permissions: crate::permissions::RequestedPermissions,
    /// Force read-only native execution when enabled.
    pub read_only: bool,
}
fn digest(bytes: impl AsRef<[u8]>) -> String {
    format!("{:x}", Sha256::digest(bytes.as_ref()))
}
fn io_error(_: std::io::Error) -> EngineFailure {
    failure(
        "SOURCE_UNAVAILABLE",
        "host",
        "Standalone input or storage is unavailable",
    )
}
fn read(path: &Path) -> Result<Vec<u8>> {
    // A source is a regular file, never a device, directory or unbounded stream.
    let meta = std::fs::symlink_metadata(path).map_err(io_error)?;
    if !meta.file_type().is_file() || meta.len() > 8 * 1024 * 1024 {
        return Err(failure(
            "SOURCE_UNAVAILABLE",
            "host",
            "Expected a regular input file of at most 8 MiB",
        ));
    }
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(io_error)?
        .take(8 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .map_err(io_error)?;
    if bytes.len() > 8 * 1024 * 1024 {
        return Err(failure("INPUT_LIMIT", "host", "Input grew beyond 8 MiB"));
    }
    Ok(bytes)
}
struct Inputs {
    // Supervisors and their policy leases retain these inputs even if the
    // caller drops Host before shutdown. They can still commit to SQLite.
    database_lock: Mutex<DatabaseLock>,
    workspace: PathBuf,
    scope: Value,
    source_path: PathBuf,
    opened: OpenedSource,
    retained: RetainedSource,
    source: EngineSourceRevision,
    policy_path: PathBuf,
    policy_bytes: Vec<u8>,
    policy: Policy,
    policy_digest: String,
}
impl Inputs {
    fn verify(&self) -> Result<()> {
        if (self.opened.is_document()
            && (read(&self.source_path)? != self.opened.authored_json().as_bytes()
                || self.source_path.canonicalize().map_err(io_error)?
                    != self.retained.document_path()))
            || read(&self.policy_path)? != self.policy_bytes
            || scope(&self.workspace, &self.policy.owner, &self.retained)? != self.scope
        {
            return Err(failure(
                "CAPTURE_CHANGED",
                "source",
                "Source, approved policy or workspace identity changed",
            ));
        }
        Ok(())
    }
    fn permissions(&self) -> Value {
        // No Macro tools are offered. Native Codex uses its captured sandbox,
        // the approved ceiling and the engine-owned human approval protocol.
        json!({"mode":"Implement", "readOnly":self.policy.read_only,
            "allowedToolIds":[], "riskLevel":"strict", "agsdlHostPermissions":self.policy.permissions})
    }
}
fn scope(root: &Path, owner: &EngineSourceOwner, source: &RetainedSource) -> Result<Value> {
    let root = root.canonicalize().map_err(io_error)?;
    let identity = crate::content_io::admitted::workspace_root_identity(&root)
        .map_err(|_| {
            failure(
                "SOURCE_UNAVAILABLE",
                "scope",
                "Workspace identity is unavailable",
            )
        })?
        .observation_key()
        .ok_or_else(|| failure("UNSUPPORTED", "scope", "Workspace identity is unqualified"))?;
    let mut scope = json!({"projectId":owner.project_id,"root":root,"rootIdentity":identity,
        "sourceOwner":owner});
    source.bind_scope(&mut scope)?;
    Ok(scope)
}
/// Compare the project snapshot recorded by a Start with the current scope.
/// Captures without a scope or snapshot belong to a JSON document.
fn snapshot_matches(private_capture_json: &str, scope: &Value) -> Result<()> {
    let private: Value = serde_json::from_str(private_capture_json)?;
    let captured = match private["callScopeJson"].as_str() {
        Some(scope) => serde_json::from_str::<Value>(scope)?["projectSnapshot"].take(),
        None => Value::Null,
    };
    if captured != scope["projectSnapshot"] {
        return Err(failure(
            "CAPTURE_CHANGED",
            "source",
            "Start belongs to a different project snapshot",
        ));
    }
    Ok(())
}

fn previous_scope_matches(captured: &Value, current: &Value) -> bool {
    if captured == current {
        return true;
    }
    let (Some(captured), Some(current)) = (captured.as_object(), current.as_object()) else {
        return false;
    };
    let mut expected = current.clone();
    // Document-only hosts predate documentLocation. Project captures have
    // always identified their retained snapshot and document location.
    if !captured.contains_key("documentLocation") && !current.contains_key("projectSnapshot") {
        expected.remove("documentLocation");
    }
    // Project MCP declarations were added after snapshot support.
    if !captured.contains_key("projectMcp")
        && current.get("projectMcp") == Some(&json!({"files": {}, "secrets": {}}))
    {
        expected.remove("projectMcp");
    }
    captured == &expected
}
#[derive(Clone)]
struct Policies(Arc<RwLock<Inputs>>);
impl Policies {
    async fn acquire(&self) -> Result<OwnedRwLockReadGuard<Inputs>> {
        let guard = self.0.clone().read_owned().await;
        guard.verify()?;
        Ok(guard)
    }
}
impl PolicySource for Policies {
    fn lock_project<'a>(&'a self, project: &'a str) -> PolicyFuture<'a, ProjectPolicyLease> {
        Box::pin(async move {
            let guard = self.acquire().await?;
            let (tools, permissions) = project_policy(project, &guard)?;
            Ok(ProjectPolicyLease::new(tools, permissions, guard))
        })
    }
    fn lock_ceiling(&self) -> PolicyFuture<'_, HostPolicyLease> {
        Box::pin(async move {
            let guard = self.acquire().await?;
            Ok(HostPolicyLease::new(
                guard.policy.permissions.clone(),
                guard.policy_digest.clone(),
                guard,
            ))
        })
    }
    fn lock_ceiling_and_project<'a>(
        &'a self,
        project: &'a str,
    ) -> PolicyFuture<'a, (HostPolicyLease, ProjectPolicyLease)> {
        Box::pin(async move {
            let guard = Arc::new(self.acquire().await?);
            let (tools, permissions) = project_policy(project, &guard)?;
            let ceiling = HostPolicyLease::new(
                guard.policy.permissions.clone(),
                guard.policy_digest.clone(),
                guard.clone(),
            );
            let project = ProjectPolicyLease::new(tools, permissions, guard);
            Ok((ceiling, project))
        })
    }
}
fn project_policy(
    project: &str,
    inputs: &Inputs,
) -> Result<(ProjectToolPolicy, crate::permissions::RequestedPermissions)> {
    if project != inputs.policy.owner.project_id {
        return Err(failure(
            "PERMISSION",
            "project",
            "Project is outside the approved policy",
        ));
    }
    Ok((
        ProjectToolPolicy::default(),
        inputs.policy.permissions.clone(),
    ))
}
impl ActionPolicySource for Policies {
    fn lock_current<'a>(
        &'a self,
        capture: &'a StartCapture030,
        payload: &'a Value,
    ) -> PolicyFuture<'a, ActionPolicyLease> {
        Box::pin(async move {
            use crate::permissions::*;
            let guard = self.acquire().await?;
            let private: Value = serde_json::from_str(&capture.private_capture_json)?;
            let captured_scope: Value = serde_json::from_str(
                private["callScopeJson"]
                    .as_str()
                    .ok_or_else(|| failure("CORRELATION", "scope", "Captured scope is absent"))?,
            )?;
            if capture.source != guard.source || captured_scope != guard.scope {
                return Err(failure(
                    "CAPTURE_CHANGED",
                    "approval",
                    "Current source or scope differs from the capture",
                ));
            }
            let policy = normalize_requested(
                guard.policy.permissions.clone(),
                PathContext {
                    workspace: guard.workspace.clone(),
                    home: std::env::var_os("HOME")
                        .or_else(|| std::env::var_os("USERPROFILE"))
                        .map(PathBuf::from)
                        .ok_or_else(|| {
                            failure("PERMISSION", "approval", "Native home is absent")
                        })?,
                },
            )
            .map_err(|_| {
                failure(
                    "PERMISSION",
                    "approval",
                    "Approved policy cannot be normalized",
                )
            })?;
            let native = &payload["nativeRequest"];
            if native["method"] == "mcp/tool/requestApproval" {
                let params = &native["params"];
                let allowed = params["server"]
                    .as_str()
                    .zip(params["tool"].as_str())
                    .is_some_and(|(server, tool)| {
                        evaluate_requested(
                            &policy,
                            &ActionRequest::Mcp {
                                server: server.into(),
                                tool: Some(tool.into()),
                            },
                        )
                        .is_ok_and(|effect| effect != Effect::Deny)
                    });
                let read_only = guard.policy.read_only;
                let allowed = allowed
                    && !(payload["reviewer"] == "model"
                        && policy.reviewer() == Some(Reviewer::Person));
                return Ok(
                    ActionPolicyLease::new(allowed, guard).with_argentic_policy(policy, read_only)
                );
            }
            if native["method"] == "argentic/tool/requestApproval" {
                let requests: Vec<ActionRequest> =
                    serde_json::from_value(native["params"]["actions"].clone())?;
                use argentic_harness::tools::ApprovalSource;
                let proofs = payload
                    .get("approvalProofs")
                    .cloned()
                    .map(serde_json::from_value::<Vec<Option<ApprovalSource>>>)
                    .transpose()?;
                let person_required = policy.reviewer() == Some(Reviewer::Person);
                let read_only = guard.policy.read_only;
                let allowed = !requests.is_empty()
                    && proofs
                        .as_ref()
                        .is_none_or(|proofs| proofs.len() == requests.len())
                    && !(payload["reviewer"] == "model" && person_required)
                    && requests.iter().enumerate().all(|(index, request)| {
                        let action = request.action();
                        matches!(
                            action,
                            Action::Read
                                | Action::Write
                                | Action::Shell
                                | Action::Network
                                | Action::Delegate
                        ) && (!read_only || action != Action::Write)
                            && evaluate_requested(&policy, request).is_ok_and(|effect| {
                                if let Some(proofs) = &proofs {
                                    let approved_by = proofs[index];
                                    (approved_by != Some(ApprovalSource::Model) || !person_required)
                                        && match effect {
                                            Effect::Allow => true,
                                            Effect::Ask => approved_by.is_some(),
                                            Effect::Deny => false,
                                        }
                                } else {
                                    effect != Effect::Deny
                                }
                            })
                    });
                return Ok(
                    ActionPolicyLease::new(allowed, guard).with_argentic_policy(policy, read_only)
                );
            }
            let path = payload
                .pointer("/nativeRequest/params/additionalPermissions/fileSystem/write/0")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    failure("CORRELATION", "approval", "Native write scope is absent")
                })?;
            let allowed = !guard.policy.read_only
                && evaluate_requested(&policy, &ActionRequest::Write { path: path.into() })
                    .is_ok_and(|e| e != Effect::Deny)
                && evaluate_requested(
                    &policy,
                    &ActionRequest::Shell {
                        command: payload["nativeRequest"]["params"]["command"]
                            .as_str()
                            .unwrap_or("")
                            .into(),
                    },
                )
                .is_ok_and(|e| e == Effect::Allow);
            Ok(ActionPolicyLease::new(allowed, guard))
        })
    }
}

// flock follows the open file description on Unix. Unlock explicitly when
// ownership ends so a descriptor inherited by a concurrent fork cannot keep it.
struct DatabaseLock(Option<File>, #[cfg(windows)] Option<File>);

impl DatabaseLock {
    fn release(&mut self) -> io::Result<()> {
        if let Some(file) = &self.0 {
            file.unlock()?;
            self.0 = None;
        }
        #[cfg(windows)]
        {
            self.1 = None;
        }
        Ok(())
    }
}

impl Drop for DatabaseLock {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

/// Required inputs for opening an exclusively owned standalone host.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct HostOptions<'a> {
    /// Private host storage outside the workspace.
    pub data: &'a Path,
    /// Trusted workspace root.
    pub workspace: &'a Path,
    /// AgSDL file, archive, or project directory.
    pub source: &'a Path,
    /// Approved host policy file.
    pub policy: &'a Path,
    /// Hex SHA-256 digest of the exact policy bytes.
    pub approved_sha256: &'a str,
}

impl<'a> HostOptions<'a> {
    /// Set the required paths and the approved SHA-256 digest of the policy.
    pub fn new(
        data: &'a Path,
        workspace: &'a Path,
        source: &'a Path,
        policy: &'a Path,
        approved_sha256: &'a str,
    ) -> Self {
        Self {
            data,
            workspace,
            source,
            policy,
            approved_sha256,
        }
    }
}

/// Owns one database lock, engine incarnation and all execution resources.
/// Keep it alive until `shutdown` succeeds, then call `close`. Dropping a value
/// is not a physical Stop receipt.
pub struct Host {
    engine: Engine,
    pool: SqlitePool,
    signals: Arc<observation::Signals>,
    tasks: StreamTasks,
    policies: Policies,
    context: HostContext,
    shutdown_complete: Arc<AtomicBool>,
    start_slots: Option<Arc<Semaphore>>,
    protect_recovery_capacity: bool,
    replay_slot: Arc<Semaphore>,
    quarantined: u32,
    durable_waits: bool,
}

const RUN_INVENTORY_PAGE_SIZE: i64 = 100;

enum Inventory<'a> {
    All,
    Page(Option<&'a str>),
    Request(&'a str),
}

/// A retained Start and its source.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunRecord {
    /// The durable Start receipt.
    pub receipt: start030::StartReceipt030,
    /// Identity of the source captured at Start.
    pub source: EngineSourceRevision,
    /// Whether a previous native owner was interrupted.
    pub interrupted: bool,
    /// A retained Stop failed its restart checks and needs operator attention.
    #[serde(
        default,
        rename = "stopRecoveryQuarantined",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub stop_recovery_quarantined: bool,
}

/// A retained Start with its caller-supplied request ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(deny_unknown_fields)]
pub struct RunInventoryEntry {
    /// The idempotency key supplied by the Start caller.
    pub request_id: String,
    /// Receipt and retained source.
    #[serde(flatten)]
    pub run: RunRecord,
}

/// One page of retained Starts, ordered by Start request ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub struct RunInventoryPage {
    /// Retained Starts in this page.
    pub runs: Vec<RunInventoryEntry>,
    /// Exclusive cursor for the next page, when more records exist.
    pub next_page: Option<String>,
}

/// A preflight refusal and its optional compiler report.
#[derive(Debug)]
pub struct PreflightError {
    failure: Box<EngineFailure>,
    report: Option<Box<api::CompileReport>>,
    edition: Option<String>,
}
impl PreflightError {
    /// Error details, including the original operator code and source location.
    pub fn failure(&self) -> &EngineFailure {
        &self.failure
    }

    /// The compiler report when static validation or runtime qualification failed.
    pub fn report(&self) -> Option<&api::CompileReport> {
        self.report.as_deref()
    }

    /// Authored AgSDL contract, when available for this refusal.
    pub fn edition(&self) -> Option<&str> {
        self.edition.as_deref()
    }

    /// Consume the error, preserving the original operator error envelope.
    pub fn into_failure(self) -> EngineFailure {
        *self.failure
    }
}
impl From<EngineFailure> for PreflightError {
    fn from(failure: EngineFailure) -> Self {
        Self {
            failure: Box::new(failure),
            report: None,
            edition: None,
        }
    }
}
impl From<serde_json::Error> for PreflightError {
    fn from(error: serde_json::Error) -> Self {
        EngineFailure::from(error).into()
    }
}
impl std::fmt::Display for PreflightError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.failure, f)
    }
}
impl std::error::Error for PreflightError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.failure.as_ref())
    }
}

impl Host {
    /// Limit outstanding Start attempts, including commit readback and attachment.
    /// At capacity, a new attempt returns `START_BUSY` before it opens a session.
    pub fn with_max_in_flight_starts(mut self, limit: NonZeroU32) -> Result<Self> {
        let slots = limit.get() as usize;
        if slots > Semaphore::MAX_PERMITS {
            return Err(failure(
                "INPUT_LIMIT",
                "maxInFlightStarts",
                "Start limit exceeds host capacity",
            ));
        }
        self.start_slots = Some(Arc::new(Semaphore::new(slots)));
        Ok(self)
    }

    /// Limit new run admissions before the first reservation. Existing Start
    /// receipts can still be replayed at capacity. A supervisor with unconfirmed
    /// termination keeps its slot for this host's lifetime.
    pub fn with_max_active_runs(self, limit: NonZeroU32) -> Result<Self> {
        self.engine
            .flow030()
            .supervisors
            .set_max_active_runs(limit.get())?;
        Ok(self)
    }

    /// Bounds active native work separately for each newly attached run.
    pub fn with_max_active_work_per_run(mut self, limit: NonZeroU32) -> Self {
        self.context = self.context.with_max_active_work_per_run(limit);
        self
    }

    /// Limit unprocessed external messages and their payload bytes per run.
    pub fn with_delivery_backlog_limits(
        self,
        messages: NonZeroU32,
        message_bytes: NonZeroU64,
    ) -> Result<Self> {
        self.engine
            .set_delivery_backlog_limits(messages, message_bytes)?;
        Ok(self)
    }

    /// Native host configuration, before preflight/Start. Never a document input.
    pub fn with_harnesses(mut self, harnesses: crate::harness::HarnessRegistry030) -> Self {
        self.context = self.context.with_harnesses(harnesses);
        self
    }
    /// Configure the Argentic adapter. Preflight and Start still
    /// require an explicit "argentic" entry in the allowed harness set.
    pub fn with_argentic(mut self, config: crate::harness::ArgenticConfig030) -> Result<Self> {
        let mut registry = self.context.harnesses().clone();
        registry.register_argentic(crate::harness::ArgenticAdapter030::new(config)?)?;
        self.context = self.context.with_harnesses(registry);
        Ok(self)
    }

    /// Register a CLI profile before preflight/Start. The caller must also
    /// include the harness name in its explicit opt-in set.
    pub fn with_cli(
        mut self,
        kind: crate::harness::CliHarness030,
        config: crate::harness::CliConfig030,
    ) -> Result<Self> {
        let mut registry = self.context.harnesses().clone();
        registry.register_cli(crate::harness::CliAdapter030::new(kind, config)?)?;
        self.context = self.context.with_harnesses(registry);
        Ok(self)
    }

    /// Enable memory-only reuse of the native Codex authentication file.
    pub fn with_codex_auth_file(mut self, path: PathBuf) -> Self {
        self.context = self.context.with_codex_auth_file(path);
        self
    }
    /// Opt in only when the host can render and answer agent MCP questions.
    pub fn with_agent_mcp_questions(mut self, enabled: bool) -> Self {
        self.context = self.context.with_agent_mcp_questions(enabled);
        self
    }
    /// Resolve declared MCP secret names just before connecting or spawning.
    pub fn with_mcp_secrets(mut self, provider: Arc<crate::host::McpSecretProvider>) -> Self {
        self.context = self.context.with_mcp_secrets(provider);
        self
    }
    /// Authorize each remote MCP connection and choose how to send its secrets.
    pub fn with_mcp_http(mut self, authorize: Arc<crate::host::McpHttpAuthorizer>) -> Self {
        self.context = self.context.with_mcp_http(authorize);
        self
    }
    /// Subscribe to best-effort publication reports after the Argentic
    /// workers join, including when a Stop interrupts the model's turn.
    pub fn with_argentic_publication_reports(
        mut self,
        sender: tokio::sync::mpsc::Sender<crate::host::ArgenticPublicationReport>,
    ) -> Self {
        self.context = self.context.with_argentic_publication_reports(sender);
        self
    }
    /// Retain checkpoint candidates for continuous Argentic sessions in the
    /// private runtime database. Candidates do not resume runs or effects.
    pub fn with_argentic_session_checkpoints(mut self) -> Self {
        self.context.argentic_session_checkpoints = true;
        self
    }

    /// Read a terminal checkpoint for the current captured source. The
    /// returned transcript contains workspace data. Reading it does not
    /// start work, replay effects or import an approval.
    pub async fn read_argentic_session_checkpoint(
        &self,
        system_start_id: &str,
        activation_id: &str,
    ) -> Result<Vec<argentic_harness::providers::Message>> {
        crate::agsdl_host_argentic030::session::read_checkpoint(
            &self.pool,
            &self.source().await,
            system_start_id,
            activation_id,
        )
        .await
    }

    /// Reads the retained counts for failed workspace publications by this work.
    /// `None` means this database has no recorded summary for the requested work.
    pub async fn read_argentic_publication_summary(
        &self,
        system_start_id: &str,
        activation_id: &str,
    ) -> Result<Option<PublicationSummary>> {
        let identity = self.current_run_identity(system_start_id).await?;
        crate::agsdl_host_argentic030::publication::read(&self.pool, &identity, activation_id).await
    }

    /// Reads the current source's retained MCP HTTP dispatch intents. An intent
    /// means delivery was possible and the local outcome was not recorded.
    /// Runs predating intent recording may lack evidence.
    pub async fn read_agent_mcp_http_intents(
        &self,
        system_start_id: &str,
    ) -> Result<Vec<AgentMcpHttpIntent>> {
        self.current_run_identity(system_start_id).await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_flow030_agent_mcp_http_intents')",
        )
        .fetch_one(&self.pool)
        .await?;
        if !exists {
            return Ok(Vec::new());
        }
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT activation_id,attempt_id FROM engine_flow030_agent_mcp_http_intents
             WHERE system_id=? ORDER BY activation_id,attempt_id",
        )
        .bind(system_start_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(activation_id, attempt_id)| AgentMcpHttpIntent {
                activation_id,
                attempt_id,
            })
            .collect())
    }

    async fn current_run_identity(&self, system_start_id: &str) -> Result<FlowIdentity030> {
        let capture: Option<String> = sqlx::query_scalar(
            "SELECT capture_json FROM engine_start030_requests WHERE system_id=?",
        )
        .bind(system_start_id)
        .fetch_optional(&self.pool)
        .await?;
        let capture = capture
            .map(|raw| serde_json::from_str::<StartCapture030>(&raw))
            .transpose()?;
        let source = self.source().await;
        capture
            .filter(|capture| capture.source == source)
            .map(|capture| capture.identity)
            .ok_or_else(|| {
                failure(
                    "CORRELATION",
                    "projection",
                    "Run does not belong to the current source",
                )
            })
    }

    /// Opens a standalone host using positional inputs.
    #[deprecated(note = "use Host::open_with_options and HostOptions")]
    pub async fn open(
        data: &Path,
        workspace: &Path,
        source: &Path,
        policy: &Path,
        approved_sha256: &str,
    ) -> Result<Self> {
        Self::open_with_options(HostOptions {
            data,
            workspace,
            source,
            policy,
            approved_sha256,
        })
        .await
    }

    /// Opens only this runtime's standalone schema. The private data directory
    /// must be outside the workspace and can be owned by one process at a time.
    /// Fences previous runs and reconciles persisted whole-run Stops.
    pub async fn open_with_options(options: HostOptions<'_>) -> Result<Self> {
        Self::open_configured(options, None, Ok).await
    }

    /// Opens exclusive storage and resumes eligible unfinished flows (0.4+).
    /// Enables durable AgSDL 0.7 waits for restartable graphs.
    /// Retains private conversation and budget checkpoints for continuous Argentic work.
    /// Configure harnesses and resource limits before recovery starts. Use
    /// the same explicit harness authorizations required for a new Start.
    pub async fn open_resuming(
        options: HostOptions<'_>,
        allowed_harnesses: &BTreeSet<String>,
        configure: impl FnOnce(Self) -> Result<Self>,
    ) -> Result<Self> {
        Self::open_configured(options, Some(allowed_harnesses), configure).await
    }

    /// Configure an exclusively locked host before it recovers any work.
    /// Pass the allowed harnesses to opt into restart recovery. With `None`
    /// the host applies the same interruption policy as [Self::open_with_options].
    /// The callback can bind a private local endpoint and fail before adoption.
    pub async fn open_configured(
        options: HostOptions<'_>,
        resume: Option<&BTreeSet<String>>,
        configure: impl FnOnce(Self) -> Result<Self>,
    ) -> Result<Self> {
        let HostOptions {
            data,
            workspace,
            source,
            policy,
            approved_sha256,
        } = options;
        let workspace = workspace.canonicalize().map_err(io_error)?;
        #[cfg(windows)]
        let (data, data_directory) = windows_storage::open_directory(data)?;
        #[cfg(not(windows))]
        let data = {
            let mut directory = std::fs::DirBuilder::new();
            directory.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                directory.mode(0o700);
            }
            directory.create(data).map_err(io_error)?;
            let data = data.canonicalize().map_err(io_error)?;
            #[cfg(unix)]
            crate::sqlite::require_private(
                &data,
                &std::fs::metadata(&data).map_err(io_error)?,
                0o700,
            )?;
            data
        };
        if data.starts_with(&workspace) || workspace.starts_with(&data) {
            return Err(failure(
                "PERMISSION",
                "data",
                "Private host data and workspace must not overlap",
            ));
        }
        let policy_bytes = read(policy)?;
        let policy_digest = digest(&policy_bytes);
        if approved_sha256 != policy_digest {
            return Err(failure(
                "PERMISSION",
                "policy",
                "Approve the exact policy SHA-256 before opening the host",
            ));
        }
        let policy_value: Policy = serde_json::from_slice(&policy_bytes)?;
        for id in [
            &policy_value.owner.project_id,
            &policy_value.owner.plan_id,
            &policy_value.owner.branch,
        ] {
            persistence::opaque(id)?;
        }
        persistence::decimal(&policy_value.source_revision)?;
        let source_path = std::path::absolute(source).map_err(io_error)?;
        let opened = OpenedSource::open_path(&source_path)?;
        let lock_path = data.join("engine.lock");
        let mut lock_options = File::options();
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
            lock_options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
            match std::fs::symlink_metadata(&lock_path) {
                Ok(_) => windows_storage::require_private_file(&lock_path)?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => return Err(io_error(error)),
            }
        }
        let lock = lock_options
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(io_error)?;
        loop {
            match lock.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock) => {
                    return Err(failure(
                        "RUNTIME_UNAVAILABLE",
                        "data",
                        "Standalone database is already owned",
                    ));
                }
                Err(std::fs::TryLockError::Error(error))
                    if error.kind() == io::ErrorKind::Interrupted => {}
                Err(std::fs::TryLockError::Error(error)) => return Err(io_error(error)),
            }
        }
        let lock = DatabaseLock(
            Some(lock),
            #[cfg(windows)]
            Some(data_directory),
        );
        // Once checked under the host lock, existing directories only grant
        // the host user access. New storage inherits those same private grants.
        #[cfg(windows)]
        windows_storage::require_private_contents(&data)?;
        let retained = opened.retain(&data)?;
        let inputs = Inputs {
            database_lock: Mutex::new(lock),
            scope: scope(&workspace, &policy_value.owner, &retained)?,
            workspace,
            source_path,
            source: EngineSourceRevision {
                owner: policy_value.owner.clone(),
                revision: policy_value.source_revision.clone(),
                source_sha256: opened.source_sha256(),
            },
            opened: opened.without_files(),
            retained,
            policy_path: policy.to_owned(),
            policy_bytes,
            policy: policy_value,
            policy_digest,
        };
        inputs.verify()?;
        let signals = Arc::new(observation::Signals::default());
        let pool =
            crate::sqlite::open_standalone(&data.join("engine.sqlite"), signals.committed.clone())
                .await?;
        let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&pool)
            .await?;
        let engine = if journal_mode == "wal" {
            Engine::new_wal()
        } else {
            Engine::new()
        };
        let policies = Policies(Arc::new(RwLock::new(inputs)));
        let mut context = HostContext::new(data.clone(), Arc::new(policies.clone()));
        context.argentic_session_checkpoints = resume.is_some();
        context.retain_codex_bindings = true;
        context.retain_executor_failures = true;
        #[cfg(target_os = "linux")]
        let context = context.with_private_data_root(data);
        let mut host = configure(Self {
            engine,
            pool,
            signals,
            tasks: StreamTasks::default(),
            policies,
            context,
            shutdown_complete: Arc::new(AtomicBool::new(false)),
            start_slots: None,
            protect_recovery_capacity: false,
            replay_slot: Arc::new(Semaphore::new(1)),
            quarantined: 0,
            durable_waits: resume.is_some(),
        })?;
        let recovered = if let Some(allowed) = resume {
            host.prepare_recovery(allowed).await?
        } else {
            host.protect_pending_waits().await?;
            api::interrupt_previous_runs(&host.pool).await?;
            Vec::new()
        };
        host.engine.recover_pending_stops(&host.pool).await?;
        host.quarantined = sqlx::query_scalar("SELECT count(*) FROM engine_stop_quarantine")
            .fetch_one(&host.pool)
            .await?;
        if host.quarantined != 0 {
            crate::agsdl_host_diagnostics030::report(serde_json::json!({
                "kind": "argentic.stopRecoveryQuarantined",
                "count": host.quarantined,
            }));
        }
        crate::agsdl_host_runtime030::spawn_recovered_supervisors030(
            &host.engine,
            &host.pool,
            &host.context,
            &host.tasks,
            recovered,
        )?;
        Ok(host)
    }

    async fn prepare_recovery(
        &self,
        allowed: &BTreeSet<String>,
    ) -> Result<
        Vec<(
            crate::engine::flow::recovery::Adoption,
            crate::agsdl_host_runtime030::Executors030,
        )>,
    > {
        use crate::engine::flow::{self, recovery};
        let inputs = self.policies.acquire().await?;
        let scope = inputs.scope.to_string();
        let permissions = inputs.permissions().to_string();
        let lease = self.engine.start_lease().await?;
        let mut prepared = Vec::new();
        let supervisors = &self.engine.flow030().supervisors;
        let candidates = recovery::candidate_rowids(&self.pool).await?;
        self.check_recovery_limits(&candidates).await?;
        for rowid in candidates {
            // No supervisor starts until this batch is complete. Once full,
            // the remaining runs will be interrupted by the final sweep.
            if supervisors.check_active_capacity().is_err() {
                break;
            }
            let Some(capture) = recovery::candidate(&self.pool, rowid).await? else {
                continue;
            };
            let Ok(private) = serde_json::from_str::<Value>(&capture.private_capture_json) else {
                continue;
            };
            if capture.source != inputs.source
                || private["callScopeJson"].as_str() != Some(&scope)
                || private["callPermissionsJson"].as_str() != Some(&permissions)
                || private["hostPolicySha256"].as_str() != Some(&inputs.policy_digest)
            {
                continue;
            }
            let Ok(authored) = argentic_core::durable_json::value(&capture.authored_source) else {
                continue;
            };
            if authored["agents"]
                .as_object()
                .into_iter()
                .flatten()
                .any(|(_, agent)| {
                    agent["harness"].as_str().is_none_or(|id| {
                        !allowed.contains(id) || self.context.harnesses().get(id).is_none()
                    })
                })
            {
                continue;
            }
            let external = match self
                .wait_recovery_agents(&capture, &authored, &inputs.workspace)
                .await
            {
                Ok(external) => external,
                Err(error) if error.code == "STORAGE" => return Err(error),
                Err(_) => continue,
            };
            let (adoption, executors) = match recovery::adopt(
                &self.engine,
                &lease,
                &self.pool,
                &capture,
                recovery::Profile::Standalone(self.context.max_active_work_per_run),
                async |db, owner, state, approvals| {
                    self.prepare_restart_executors(db, &capture, owner, state, approvals, &external)
                        .await
                },
            )
            .await
            {
                Ok(Some(adoption)) => adoption,
                Ok(None) => continue,
                Err(error) if error.code == "CORRELATION" || error.code == "AUTHORITY" => continue,
                Err(error) => return Err(error),
            };
            let system = &capture.identity.system_start_id;
            let executors = async {
                if executors.clock.is_some() {
                    let broker = self
                        .engine
                        .flow030()
                        .humans
                        .broker(&self.engine, &self.pool, &capture.identity)
                        .await?;
                    broker.observe_deadlines(&self.engine).await?;
                }
                Ok::<_, EngineFailure>(executors)
            }
            .await;
            match executors {
                Ok(executors) => prepared.push((adoption, executors)),
                Err(error) => {
                    flow::interrupt_run030(&self.pool, system, false).await?;
                    self.engine.flow030().discard_unattached_recovery(system)?;
                    if error.code == "STORAGE" {
                        return Err(error);
                    }
                }
            }
        }
        flow::interrupt_previous_runs_except030(&self.pool, Some(lease.generation())).await?;
        Ok(prepared)
    }
    /// Returns the source revision authenticated at open, including exact bytes' digest.
    /// Read the currently captured source revision.
    pub async fn source(&self) -> EngineSourceRevision {
        self.policies.0.read().await.source.clone()
    }
    async fn prepare(
        &self,
        entry: Option<&EngineEntry>,
        allowed_harnesses: &BTreeSet<String>,
    ) -> std::result::Result<Prepared, PreflightError> {
        let inputs = self.policies.acquire().await?;
        let doc = argentic_core::durable_json::value(inputs.opened.authored_json())?;
        let edition = doc["contract"].as_str();
        if !edition.is_some_and(argentic_core::supports_contract) {
            let mut error = PreflightError::from(failure(
                "UNSUPPORTED_EDITION",
                "/contract",
                &format!(
                    "Standalone host accepts these AgSDL contracts: {}",
                    argentic_core::SUPPORTED_CONTRACTS.join(", ")
                ),
            ));
            error.edition = edition.map(str::to_owned);
            return Err(error);
        }
        let durable_waits = self
            .qualify_waits(&doc)
            .map_err(|error| inputs.opened.locate_error(error))?;
        let registered = self.context.harnesses();
        let qualification = if cfg!(target_os = "linux")
            && doc["mcpServers"]
                .as_object()
                .is_some_and(|servers| servers.values().any(|server| server.get("url").is_none()))
        {
            let document = doc.clone();
            let permissions = inputs.policy.permissions.clone();
            let registered = registered.clone();
            tokio::task::spawn_blocking(move || {
                api::qualify_product_with_harnesses(
                    &document,
                    None,
                    Some(&permissions),
                    &registered,
                )
            })
            .await
            .map_err(|_| {
                failure(
                    "MCP_SANDBOX_UNAVAILABLE",
                    "/mcpServers",
                    "Cannot qualify the local MCP sandbox",
                )
            })?
        } else {
            api::qualify_product_with_harnesses(
                &doc,
                None,
                Some(&inputs.policy.permissions),
                registered,
            )
        }
        .map_err(|error| inputs.opened.locate_error(error))?;
        if let Some(d) = qualification.blocking_diagnostic() {
            return Err(inputs
                .opened
                .locate_error(failure(&d.code, &d.pointer, &d.message))
                .into());
        }
        if api::declared_steps(&doc).any(|(_, step)| step["type"] == "call") {
            return Err(failure(
                "UNSUPPORTED",
                "source",
                "Standalone host does not support host calls",
            )
            .into());
        }
        let used: BTreeSet<_> = doc["agents"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(_, agent)| agent["harness"].as_str())
            .collect();
        let mut harnesses = Vec::new();
        let mut agents = Vec::new();
        let mut observations = serde_json::Map::new();
        let mut supports_approval = true;
        for id in &used {
            let adapter = registered.get(id).expect("harness qualified above");
            if !allowed_harnesses.contains(*id) {
                return Err(adapter.opt_in_error().into());
            }
            if adapter.adapter_id() == api::CODEX_ADAPTER {
                api::validate_codex_permissions(
                    &serde_json::to_value(&inputs.policy.permissions)?,
                    "policy.permissions",
                )?;
            }
            supports_approval &= adapter.supports_host_approval();
        }
        let location = crate::capture::document_location(&inputs.scope)?;
        for id in used {
            let adapter = registered.get(id).expect("harness qualified above");
            adapter
                .validate_document(&doc, location.as_ref())
                .map_err(|error| inputs.opened.locate_error(error))?;
            let mut observation = adapter
                .observe(&self.context, &inputs.scope, inputs.policy.read_only)
                .await?;
            adapter
                .validate_observation(&doc, &inputs.scope, &observation)
                .map_err(|error| inputs.opened.locate_error(error))?;
            adapter
                .qualify_workspace(
                    &doc,
                    &inputs.workspace,
                    self.context.root(),
                    &inputs.policy.permissions,
                    inputs.policy.read_only,
                    &mut observation,
                )
                .map_err(|error| inputs.opened.locate_error(error))?;
            registered
                .qualify_sessions(adapter, &doc, &mut observation)
                .map_err(|error| inputs.opened.locate_error(error))?;
            let (entry, entries) = crate::capture::observed_registry(
                &doc,
                &inputs.source.source_sha256,
                &inputs.scope,
                id,
                adapter.adapter_id(),
                &observation,
            )
            .map_err(|error| inputs.opened.locate_error(error))?;
            harnesses.push(entry);
            agents.extend(entries);
            observations.insert(id.to_owned(), observation.fingerprint);
        }
        let observation = match observations.len() {
            0 => Value::Null,
            1 => observations.into_iter().next().unwrap().1,
            _ => Value::Object(observations),
        };
        let modules = registered
            .iter()
            .map(|adapter| json!({"harness":adapter.id(),"moduleJson":adapter.module_json()}))
            .collect::<Vec<_>>();
        let mut registry = json!({"format":"macro-agsdl-registry/030", "modules":modules,
            "harnesses":harnesses,"agents":agents,"hostCapabilities": if supports_approval {
                json!([{"name":"approval","support":"native","evidenceJson":"{\"runtime\":\"flow-human-clock\"}"}])
            } else { json!([]) }});
        if durable_waits {
            registry["hostCapabilities"].as_array_mut().expect("native capabilities").push(
                json!({"name":"wait","support":"native","evidenceJson":"{\"runtime\":\"sqlite-utc-wait\"}"})
            );
        }
        registry["version"] = json!(format!(
            "sha256:{}",
            digest(serde_json::to_vec(&(
                &registry,
                &observation,
                &inputs.scope,
                inputs.permissions()
            ))?)
        ));
        registry["startEntry"] = serde_json::to_value(entry)?;
        let compiled = self
            .engine
            .compile_document_json_with_harnesses(
                inputs.source.clone(),
                inputs.opened.authored_json().to_owned(),
                registry.to_string(),
                registered,
            )
            .await?;
        let report = compiled.report;
        if !report.static_assessment.valid || !report.runtime.supported {
            let encoded = serde_json::to_value(&report)?;
            let diagnostic = report
                .static_assessment
                .diagnostics
                .iter()
                .chain(&report.runtime.diagnostics)
                .find(|diagnostic| diagnostic.severity == Some(api::DiagnosticSeverity::Error));
            let failure = match diagnostic.filter(|_| !inputs.opened.is_document()) {
                Some(diagnostic) => inputs.opened.locate_error(failure(
                    "UNSUPPORTED",
                    diagnostic.location(),
                    &format!(
                        "{}: {}. Compile report: {encoded}",
                        diagnostic.code,
                        diagnostic.message.trim_end_matches('.')
                    ),
                )),
                None => failure("UNSUPPORTED", "source", &encoded.to_string()),
            };
            return Err(PreflightError {
                failure: Box::new(failure),
                report: Some(Box::new(report)),
                edition: edition.map(str::to_owned),
            });
        }
        // A URI or resource can still need native qualification (valid=false)
        // while its authored shape and references are correct. A malformed
        // supplied entry must not commit a Start or open a human request.
        if edition == Some(argentic_core::AGSDL_070)
            && entry.is_some()
            && !report
                .entry_validation
                .as_ref()
                .is_some_and(|check| check.shape_valid == Some(true))
        {
            return Err(PreflightError {
                failure: Box::new(failure(
                    "INPUT_INVALID",
                    "/entry/messageJson",
                    "Expected an entry message with valid content sources and references.",
                )),
                report: Some(Box::new(report)),
                edition: edition.map(str::to_owned),
            });
        }
        if durable_waits {
            let plan = report.plan.as_ref().ok_or_else(|| {
                failure(
                    "HOST_CAPABILITY",
                    "/flow",
                    "Durable wait requires a resolved plan.",
                )
            })?;
            self.qualify_wait_agents(&doc, &plan.steps, &registry)
                .map_err(|error| inputs.opened.locate_error(error))?;
        }
        Ok(Prepared {
            durable_waits,
            result: api::PreflightReport {
                compilation: report,
                mcp_qualification: qualification.mcp_servers,
            },
            observation,
            scope: inputs.scope.clone(),
            permissions: inputs.permissions(),
            generation: compiled.generation,
        })
    }
    /// Explicitly observes Codex when needed; does not admit or start any work.
    pub async fn preflight(
        &self,
        entry: Option<&EngineEntry>,
        allow_codex: bool,
    ) -> std::result::Result<api::PreflightReport, PreflightError> {
        self.preflight_with_harnesses(entry, &codex_opt_in(allow_codex))
            .await
    }

    /// Reads workspace publications whose final outcome was not recorded.
    pub async fn read_argentic_publication_intents(
        &self,
        system_start_id: &str,
    ) -> Result<Vec<ArgenticPublicationIntent>> {
        let identity = self.current_run_identity(system_start_id).await?;
        crate::agsdl_host_argentic030::publication::read_intents(&self.pool, &identity).await
    }

    /// Compile and qualify under the explicitly allowed harness names.
    pub async fn preflight_with_harnesses(
        &self,
        entry: Option<&EngineEntry>,
        allowed_harnesses: &BTreeSet<String>,
    ) -> std::result::Result<api::PreflightReport, PreflightError> {
        let result = self.prepare(entry, allowed_harnesses).await?.result;
        if let (Some(entry), Some(plan)) = (entry, &result.compilation.compiled_plan_json) {
            let plan = serde_json::from_str(plan.as_str())?;
            if let Err(error) = start030::validate_entry_depth(entry, &plan) {
                return Err(PreflightError {
                    failure: Box::new(error),
                    edition: Some(plan.versions.contract),
                    report: Some(Box::new(result.compilation)),
                });
            }
        }
        Ok(result)
    }
    /// Idempotent native Start. The private adapter retains real source/policy
    /// guards and delegates ownership and commit acknowledgement to the session.
    pub async fn start(
        &self,
        request_id: String,
        entry: Option<EngineEntry>,
        allow_codex: bool,
    ) -> Result<RetainedStart030> {
        self.start_with_harnesses(request_id, entry, &codex_opt_in(allow_codex))
            .await
    }

    /// Start a run with explicit opt-in for the named harnesses.
    pub async fn start_with_harnesses(
        &self,
        request_id: String,
        entry: Option<EngineEntry>,
        allowed_harnesses: &BTreeSet<String>,
    ) -> Result<RetainedStart030> {
        self.start_with_context(request_id, entry, allowed_harnesses, None)
            .await
    }

    /// Start a new run with conversation context for the first matching
    /// continuous Argentic instance. The checkpoint must belong to this
    /// source and the captured scope, policy and harness catalogue must match.
    /// The work checks the provider credential before sending the transcript.
    /// Retries with the same request ID must name the same checkpoint.
    pub async fn start_with_argentic_session_checkpoint(
        &self,
        request_id: String,
        entry: Option<EngineEntry>,
        allowed_harnesses: &BTreeSet<String>,
        checkpoint: ArgenticSessionCheckpoint,
    ) -> Result<RetainedStart030> {
        self.start_with_context(request_id, entry, allowed_harnesses, Some(checkpoint))
            .await
    }

    async fn start_with_context(
        &self,
        request_id: String,
        entry: Option<EngineEntry>,
        allowed_harnesses: &BTreeSet<String>,
        checkpoint: Option<ArgenticSessionCheckpoint>,
    ) -> Result<RetainedStart030> {
        let permit = self
            .start_slots
            .as_ref()
            .map(|slots| {
                slots.clone().try_acquire_owned().map_err(|_| {
                    failure("START_BUSY", "start", "Too many concurrent Start attempts")
                })
            })
            .transpose()?;
        // The worker owns the lock and the Start session through COMMIT and
        // supervisor attachment, even when the caller drops the reply future.
        let owner = Self {
            engine: self.engine.clone(),
            pool: self.pool.clone(),
            signals: self.signals.clone(),
            tasks: self.tasks.clone(),
            policies: self.policies.clone(),
            context: self.context.clone(),
            shutdown_complete: self.shutdown_complete.clone(),
            start_slots: None,
            protect_recovery_capacity: self.protect_recovery_capacity,
            replay_slot: self.replay_slot.clone(),
            quarantined: self.quarantined,
            durable_waits: self.durable_waits,
        };
        let allowed_harnesses = allowed_harnesses.clone();
        let (mut reply, result) = oneshot::channel();
        tokio::spawn(async move {
            let outcome = owner
                .start_owned(
                    request_id,
                    entry,
                    &allowed_harnesses,
                    checkpoint,
                    &mut reply,
                )
                .await;
            drop(permit);
            let _ = reply.send(outcome);
        });
        result.await.map_err(|_| {
            failure(
                "RUNTIME_UNAVAILABLE",
                "start",
                "Start worker did not finish",
            )
        })?
    }

    async fn start_owned(
        &self,
        request_id: String,
        entry: Option<EngineEntry>,
        allowed_harnesses: &BTreeSet<String>,
        checkpoint: Option<ArgenticSessionCheckpoint>,
        reply: &mut oneshot::Sender<Result<RetainedStart030>>,
    ) -> Result<RetainedStart030> {
        let session = self.engine.begin_start().await?;
        let request = EngineStartRequest {
            source: self.source().await,
            profile: "macro-agsdl-030-v1".into(),
            associations: EngineAssociations::default(),
            request_id,
            entry,
        };
        let adapter = Start {
            host: self,
            session: &session,
            prepared: Mutex::new(None),
            capture: Mutex::new(None),
            committing: Mutex::new(None),
            allowed_harnesses,
            checkpoint,
        };
        let reconciled = if self
            .engine
            .flow030()
            .pending_start_retry(&request)?
            .is_some()
        {
            let _gate = session.lock_admission().await;
            if let Some(identity) = self.engine.flow030().pending_start_retry(&request)? {
                let retained = adapter.read_settled(&request).await?;
                let outcome = match retained {
                    Some(retained) if retained.receipt.identity == identity => {
                        self.engine
                            .flow030()
                            .supervisors
                            .resume_start_reservation(&identity.system_start_id)?;
                        Some(StartOutcome030::Created(retained))
                    }
                    settled => {
                        self.engine
                            .flow030()
                            .supervisors
                            .release_unattached_capacity(&identity.system_start_id);
                        settled.map(StartOutcome030::Replayed)
                    }
                };
                session.commit_acknowledged(&request, &identity);
                outcome
            } else {
                None
            }
        } else {
            None
        };
        let outcome = if let Some(outcome) = reconciled {
            outcome
        } else {
            let start = start030::start_with_outcome(&self.pool, &request, &adapter);
            tokio::pin!(start);
            let outcome = tokio::select! {
                biased;
                _ = reply.closed() => {
                    if adapter.committing.lock().expect("Start commit marker").is_none() {
                        return Err(failure("CANCELLED", "start", "Start caller disconnected before commit"));
                    }
                    start.await
                }
                outcome = &mut start => outcome,
            };
            match outcome {
                Ok(outcome) => outcome,
                Err(error) => {
                    let identity = adapter
                        .committing
                        .lock()
                        .expect("Start commit marker")
                        .clone();
                    let Some(identity) = identity else {
                        if error.kind() == api::HostErrorCode::Authority {
                            return adapter.read_previous_start(&request).await?.ok_or(error);
                        }
                        return Err(error);
                    };
                    let _gate = session.lock_admission().await;
                    match adapter.read_settled(&request).await {
                        Ok(Some(retained)) if retained.receipt.identity == identity => {
                            session.commit_acknowledged(&request, &identity);
                            StartOutcome030::Created(retained)
                        }
                        settled => {
                            session.fail_reservation(&identity.system_start_id, error.clone());
                            match settled {
                                Ok(None) => {
                                    self.engine
                                        .flow030()
                                        .supervisors
                                        .release_unattached_capacity(&identity.system_start_id);
                                    session.commit_acknowledged(&request, &identity);
                                }
                                _ => self
                                    .engine
                                    .flow030()
                                    .mark_start_retryable(&request, &identity)?,
                            }
                            return Err(error);
                        }
                    }
                }
            }
        };
        let (fresh, retained) = match outcome {
            StartOutcome030::Created(retained) => (true, retained),
            StartOutcome030::Replayed(retained) => (false, retained),
        };
        #[cfg(test)]
        self.engine
            .flow030()
            .operator_test_yield("start.attach")
            .await;
        // A replay must name the snapshot this host retained, or none for a
        // JSON document. A fresh start that fails here is released.
        let matched = snapshot_matches(
            &retained.capture.private_capture_json,
            &self.policies.0.read().await.scope,
        );
        if let Err(e) = matched {
            if fresh {
                self.fail_unattached_start(&session, &retained, &e).await?;
            }
            return Err(e);
        }
        if fresh {
            if let Err(e) = session
                .attach_committed_start(
                    &self.pool,
                    self.context.clone(),
                    self.tasks.clone(),
                    &retained.receipt.identity,
                    &retained.capture,
                    Arc::new(self.policies.clone()),
                )
                .await
            {
                self.fail_unattached_start(&session, &retained, &e).await?;
                return Err(e);
            }
        }
        Ok(retained)
    }

    async fn fail_unattached_start(
        &self,
        session: &StartSession<'_>,
        retained: &RetainedStart030,
        error: &persistence::dto::EngineFailure,
    ) -> Result<()> {
        let id = &retained.receipt.identity.system_start_id;
        let interrupted = session.interrupt_run(&self.pool, id).await;
        session.fail_reservation(id, error.clone());
        interrupted?;
        self.engine
            .flow030()
            .supervisors
            .release_unattached_capacity(id);
        Ok(())
    }
    /// Captured source identities and receipts, including interrupted earlier runs.
    pub async fn runs(&self) -> Result<Vec<RunRecord>> {
        Ok(self
            .run_inventory(Inventory::All)
            .await?
            .runs
            .into_iter()
            .map(|entry| entry.run)
            .collect())
    }

    /// Fetch at most 100 retained Starts. Pass back `next_page` unchanged.
    pub async fn runs_page(&self, after: Option<&str>) -> Result<RunInventoryPage> {
        self.run_inventory(Inventory::Page(after)).await
    }

    /// Find a committed Start by its exact idempotency key, including after
    /// restart or shutdown. An absent key is never reserved by this read.
    pub async fn lookup_run(&self, request_id: &str) -> Result<Option<RunInventoryEntry>> {
        Ok(self
            .run_inventory(Inventory::Request(request_id))
            .await?
            .runs
            .pop())
    }

    async fn run_inventory(&self, selection: Inventory<'_>) -> Result<RunInventoryPage> {
        let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "SELECT s.request_id,s.receipt_json,r.source_json,
                EXISTS(SELECT 1 FROM engine_flow030_interruptions i WHERE i.system_id=s.system_id),
                EXISTS(SELECT 1 FROM engine_stop_quarantine q WHERE q.system_id=s.system_id)
             FROM engine_start030_requests s
             JOIN engine_flow030_runs r USING(system_id,invocation_id)",
        );
        match selection {
            Inventory::All | Inventory::Page(None) => {}
            Inventory::Page(Some(after)) => {
                query.push(" WHERE s.request_id > ").push_bind(after);
            }
            Inventory::Request(id) => {
                query.push(" WHERE s.request_id = ").push_bind(id);
            }
        }
        query.push(" ORDER BY s.request_id");
        let paged = matches!(selection, Inventory::Page(_));
        if paged {
            query.push(" LIMIT ").push_bind(RUN_INVENTORY_PAGE_SIZE + 1);
        }
        let rows: Vec<(String, String, String, bool, bool)> =
            query.build_query_as().fetch_all(&self.pool).await?;
        let mut next_page = None;
        let len = if !paged {
            rows.len()
        } else {
            let len = rows.len().min(RUN_INVENTORY_PAGE_SIZE as usize);
            if rows.len() > len {
                next_page = Some(rows[len - 1].0.clone());
            }
            len
        };
        let runs = rows
            .into_iter()
            .take(len)
            .map(
                |(request_id, receipt, source, interrupted, stop_recovery_quarantined)| {
                    Ok(RunInventoryEntry {
                        request_id,
                        run: RunRecord {
                            source: serde_json::from_str(&source)?,
                            receipt: serde_json::from_str(&receipt)?,
                            interrupted,
                            stop_recovery_quarantined,
                        },
                    })
                },
            )
            .collect::<Result<_>>()?;
        Ok(RunInventoryPage { runs, next_page })
    }
    /// Number of retained quarantines observed when the host opened.
    pub fn quarantined_stops(&self) -> u32 {
        self.quarantined
    }

    async fn stop_recovery_quarantined(&self, system: &str) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM engine_stop_quarantine WHERE system_id=?)",
        )
        .bind(system)
        .fetch_one(&self.pool)
        .await?)
    }

    /// Read a page of a retained run projection. Pass back its cursor unchanged.
    pub async fn projection(
        &self,
        query: api::RuntimeProjectionQuery030,
        next: Option<api::RuntimeProjectionContinuation030>,
    ) -> Result<api::RuntimeProjectionPage030> {
        let mut page = self
            .engine
            .runtime_projection(&self.pool, query, next)
            .await?;
        page.stop_recovery_quarantined = self
            .stop_recovery_quarantined(&page.scope.system_start_id)
            .await?;
        page.termination_uncertain |= page.stop_recovery_quarantined;
        Ok(page)
    }
    /// Read a page of attested human requests for a retained run.
    pub async fn humans(
        &self,
        scope: persistence::public030::HumanScope030,
        next: Option<persistence::public030::HumanContinuation030>,
    ) -> Result<persistence::public030::HumanPage030> {
        self.engine.human_page(&self.pool, scope, next).await
    }
    /// Submit a correlated answer and return the durable submission receipt.
    pub async fn submit_person(
        &self,
        answer: HumanSubmission,
    ) -> Result<api::HumanSubmissionReceipt> {
        self.engine.submit_person(&self.pool, answer).await
    }
    /// Apply a live run or work control to its authenticated scope.
    pub async fn control_run(
        &self,
        input: api::OperatorRequest,
    ) -> Result<persistence::flow030::FlowReceipt030> {
        self.engine.control_run(&self.pool, input).await
    }
    /// Queue or steer an agent message according to the retained delivery policy.
    pub async fn deliver(&self, input: api::DeliveryRequest030) -> Result<api::DeliveryReceipt030> {
        self.engine.deliver_message(&self.pool, input).await
    }
    /// Request Stop for the given run and return the observed physical retirement state.
    pub async fn stop(
        &self,
        request: EngineStopRequest,
    ) -> Result<persistence::public::PublicStopState> {
        self.engine
            .request_stop(&self.pool, &self.tasks, &request)
            .await
    }
    /// Record a trusted operator's disposition of a previous host's unresolved Stop.
    pub async fn resolve_stop(
        &self,
        resolution: api::StopResolution,
    ) -> Result<api::StopResolution> {
        self.current_run_identity(&resolution.system_start_id)
            .await?;
        self.engine.resolve_stop(&self.pool, resolution).await
    }
    /// Canonical path of the private directory locked when this host was opened.
    pub fn data_directory(&self) -> &Path {
        self.context.root()
    }

    /// List native runs that still require consent to shut down.
    pub async fn active_runs(&self) -> Result<Vec<String>> {
        self.engine.shutdown_active_runs(&self.pool).await
    }
    /// Report whether admission has closed for retirement.
    pub fn shutdown_started(&self) -> bool {
        self.engine.shutdown_started()
    }
    /// Consent only limits retirement. A timeout or error does not reopen Starts.
    pub async fn shutdown(&self, approved: &[String]) -> Result<()> {
        self.engine
            .prepare_shutdown(&self.pool, &self.tasks, approved)
            .await?;
        self.shutdown_complete
            .store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    /// Retire this host after losing its operator. The caller must have consent
    /// to stop all of this process's runs, including Starts that finish committing.
    pub async fn drain_on_disconnect(&self) -> Result<()> {
        const MAX_ACTIVITY_ATTEMPTS: usize = 3;
        for _ in 0..MAX_ACTIVITY_ATTEMPTS {
            if self
                .shutdown_complete
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return self.close().await;
            }
            let active = self.active_runs().await?;
            #[cfg(test)]
            self.engine
                .flow030()
                .operator_test_yield("disconnect.active_runs")
                .await;
            match self.shutdown(&active).await {
                Ok(()) => return self.close().await,
                Err(error) if error.code == "SHUTDOWN_ACTIVITY_CHANGED" => continue,
                Err(error) => return Err(error),
            }
        }
        Err(failure(
            "SHUTDOWN_ACTIVITY_UNSTABLE",
            "host",
            "Could not settle the active run inventory for disconnect drainage after three attempts",
        ))
    }
    /// Releases storage only after real retirement. Failure retains the host so
    /// the caller can inspect and retry instead of discarding physical owners.
    pub async fn close(&self) -> Result<()> {
        if !self
            .shutdown_complete
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(failure(
                "SHUTDOWN_PENDING",
                "host",
                "Complete native shutdown before closing storage",
            ));
        }
        self.pool.close().await;
        self.policies
            .0
            .read()
            .await
            .database_lock
            .lock()
            .expect("database ownership lock")
            .release()
            .map_err(io_error)
    }
}
struct Prepared {
    durable_waits: bool,
    result: api::PreflightReport,
    observation: Value,
    scope: Value,
    permissions: Value,
    generation: String,
}
fn codex_opt_in(allowed: bool) -> BTreeSet<String> {
    allowed.then(|| "codex".into()).into_iter().collect()
}

struct Start<'a> {
    host: &'a Host,
    session: &'a StartSession<'a>,
    prepared: Mutex<Option<Prepared>>,
    capture: Mutex<Option<StartCapture030>>,
    committing: Mutex<Option<FlowIdentity030>>,
    allowed_harnesses: &'a BTreeSet<String>,
    checkpoint: Option<ArgenticSessionCheckpoint>,
}
impl Start<'_> {
    /// A committed receipt can outlive its owner. This read-only path never
    /// creates a reservation, attaches a supervisor or changes an owner row.
    async fn read_previous_start(
        &self,
        request: &EngineStartRequest,
    ) -> Result<Option<RetainedStart030>> {
        let inputs = self.host.policies.acquire().await?;
        let mut tx = self.host.pool.begin().await?;
        let Some(retained) = start030::read_retained_tx(&mut tx, request).await? else {
            return Ok(None);
        };
        let capture = &retained.capture;
        self.verify_retained(capture)?;
        let private: Value = serde_json::from_str(&capture.private_capture_json)?;
        let id = &capture.identity;
        let previous: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM engine_flow030_owners o
             JOIN engine_flow030_runs r USING(system_id,invocation_id)
             WHERE o.system_id=? AND o.invocation_id=? AND o.snapshot_id=? AND o.capture_epoch=?
             AND o.status='revoked' AND (o.generation=? OR EXISTS(
                 SELECT 1 FROM engine_flow030_previous_owners p
                 WHERE p.system_id=o.system_id AND p.invocation_id=o.invocation_id
                   AND p.owner_epoch='0' AND p.generation=?))
             AND o.generation<>? AND o.capture_sha256=?
             AND r.snapshot_id=o.snapshot_id AND r.epoch=o.capture_epoch AND r.plan_json=?)",
        )
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&id.snapshot_id)
        .bind(&id.epoch)
        .bind(private["generation"].as_str())
        .bind(private["generation"].as_str())
        .bind(self.session.generation())
        .bind(crate::agsdl_host_flow030::digest(capture)?)
        .bind(&capture.compiled_plan_json)
        .fetch_one(&mut *tx)
        .await?;
        if !previous {
            return Ok(None);
        }
        let captured_scope: Value =
            serde_json::from_str(private["callScopeJson"].as_str().unwrap_or(""))?;
        if !previous_scope_matches(&captured_scope, &inputs.scope)
            || private["callPermissionsJson"].as_str() != Some(&inputs.permissions().to_string())
        {
            return Err(failure(
                "CAPTURE_CHANGED",
                "source",
                "Retained Start belongs to a different workspace or policy",
            ));
        }
        tx.commit().await?;
        self.session.ensure_live()?;
        Ok(Some(retained))
    }

    async fn read_settled(&self, request: &EngineStartRequest) -> Result<Option<RetainedStart030>> {
        #[cfg(test)]
        if self
            .host
            .engine
            .flow030()
            .operator_test_yield("start.readback.failed")
            .await
        {
            return Err(failure("STORAGE", "start", "Test Start readback failure"));
        }
        start030::read_settled_start(&self.host.pool, request, self).await
    }
}
impl Authority030 for Start<'_> {
    fn owner<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        id: &'a FlowIdentity030,
    ) -> CheckFuture<'a> {
        Box::pin(async move {
            let capture = self
                .capture
                .lock()
                .map_err(|_| StoreError030::Authority)?
                .clone();
            self.session.check_owner_tx(db, id, capture.as_ref()).await
        })
    }
    fn effect<'a>(&'a self, _: &'a mut SqliteConnection, _: &'a FlowEffect030) -> CheckFuture<'a> {
        Box::pin(async { Err(StoreError030::Authority) })
    }
    fn settlement<'a>(
        &'a self,
        _: &'a mut SqliteConnection,
        _: &'a FlowEffect030,
        _: &'a Value,
    ) -> CheckFuture<'a> {
        Box::pin(async { Err(StoreError030::Authority) })
    }
    fn owner_epoch(&self) -> &str {
        "0"
    }
}
impl StartAuthority030 for Start<'_> {
    type SourceGuard = (
        OwnedRwLockReadGuard<Inputs>,
        tokio::sync::OwnedMutexGuard<()>,
    );
    fn require_clear(&self, r: &EngineStartRequest) -> Result<()> {
        self.session.require_clear(r)
    }
    fn begin_commit(&self, r: &EngineStartRequest, id: &FlowIdentity030) -> Result<()> {
        self.session.begin_commit(r, id, true)?;
        *self.committing.lock().expect("Start commit marker") = Some(id.clone());
        Ok(())
    }
    #[cfg(test)]
    async fn before_commit(&self) {
        self.host
            .engine
            .flow030()
            .operator_test_yield("start.commit")
            .await;
    }
    #[cfg(test)]
    async fn lose_commit_reply(&self) -> bool {
        self.host
            .engine
            .flow030()
            .operator_test_yield("start.commit.unknown")
            .await
    }
    fn commit_acknowledged(&self, r: &EngineStartRequest, id: &FlowIdentity030) {
        self.session.commit_acknowledged(r, id)
    }
    fn verify_retained(&self, capture: &StartCapture030) -> Result<()> {
        let private: Value = serde_json::from_str(&capture.private_capture_json)?;
        let retained = SessionResume::from_capture(&private)?;
        if self.checkpoint.as_ref() != retained.as_ref().map(|resume| &resume.checkpoint) {
            return Err(failure(
                "CORRELATION",
                "requestId",
                "Conflicting Argentic checkpoint for retained Start request",
            ));
        }
        Ok(())
    }
    async fn capture(&self, r: &EngineStartRequest) -> Result<StartCapture030> {
        let p = self
            .host
            .prepare(r.entry.as_ref(), self.allowed_harnesses)
            .await
            .map_err(PreflightError::into_failure)?;
        let inputs = self.host.policies.acquire().await?;
        if r.source != inputs.source || p.generation != self.session.generation() {
            return Err(failure(
                "CAPTURE_CHANGED",
                "source",
                "Source or engine changed",
            ));
        }
        let report = &p.result.compilation;
        let plan = report
            .compiled_plan_json
            .as_ref()
            .map(api::JsonText::as_str)
            .ok_or_else(|| failure("CORRELATION", "plan", "Compiled plan absent"))?;
        let versions = &report
            .plan
            .as_ref()
            .ok_or_else(|| failure("CORRELATION", "plan", "Compiled plan absent"))?
            .versions;
        let entry_unassessed = report
            .entry_validation
            .as_ref()
            .and_then(|entry| entry.unassessed.as_ref());
        let mut private = json!({"format":"macro-native-flow-capture/030","generation":p.generation,
            "callScopeJson":p.scope.to_string(),"callPermissionsJson":p.permissions.to_string(),"nativeCatalogueJson":p.observation.to_string(),
            "displayCardsJson":"[]","associations":r.associations,"entryUnassessed":entry_unassessed,
            "hostPolicySha256":inputs.policy_digest});
        if let Some(checkpoint) = &self.checkpoint {
            if p.durable_waits {
                return Err(failure(
                    "HOST_CAPABILITY",
                    "checkpoint",
                    "Durable wait cannot restore a conversation imported from another run.",
                ));
            }
            let resume = prepare_resume(&self.host.pool, &r.source, &private, checkpoint).await?;
            private[SessionResume::CAPTURE_KEY] = serde_json::to_value(resume)?;
        }
        let capture = StartCapture030 {
            identity: FlowIdentity030 {
                system_start_id: uuid::Uuid::new_v4().to_string(),
                flow_invocation_id: uuid::Uuid::new_v4().to_string(),
                snapshot_id: uuid::Uuid::new_v4().to_string(),
                epoch: uuid::Uuid::new_v4().to_string(),
            },
            source: inputs.source.clone(),
            versions: versions.clone(),
            authored_source: inputs.opened.authored_json().to_owned(),
            compiled_plan_json: plan.into(),
            registry_json: report
                .captured_registry_json
                .as_ref()
                .map(api::JsonText::as_str)
                .ok_or_else(|| failure("CORRELATION", "registry", "Captured registry absent"))?
                .into(),
            private_capture_json: private.to_string(),
        };
        start030::validate_capture(r, &capture)?;
        *self
            .capture
            .lock()
            .map_err(|_| failure("RUNTIME_UNAVAILABLE", "start", "Capture unavailable"))? =
            Some(capture.clone());
        *self
            .prepared
            .lock()
            .map_err(|_| failure("RUNTIME_UNAVAILABLE", "start", "Preparation unavailable"))? =
            Some(p);
        #[cfg(test)]
        self.host
            .engine
            .flow030()
            .operator_test_yield("start.captured")
            .await;
        Ok(capture)
    }
    async fn lock_source(&self, r: &EngineStartRequest) -> Result<Self::SourceGuard> {
        let current = self
            .host
            .prepare(r.entry.as_ref(), self.allowed_harnesses)
            .await
            .map_err(PreflightError::into_failure)?;
        let guard = self.host.policies.acquire().await?;
        {
            let old = self
                .prepared
                .lock()
                .map_err(|_| failure("RUNTIME_UNAVAILABLE", "start", "Preparation unavailable"))?;
            let old = old
                .as_ref()
                .ok_or_else(|| failure("CORRELATION", "start", "Preparation absent"))?;
            if current.result != old.result
                || current.observation != old.observation
                || current.scope != old.scope
                || current.permissions != old.permissions
                || current.generation != old.generation
            {
                return Err(failure(
                    "CAPTURE_CHANGED",
                    "source",
                    "Native capture changed before commit",
                ));
            }
        }
        let admission = self.session.lock_admission().await;
        self.session.require_clear(r)?;
        Ok((guard, admission))
    }
    async fn bind_capture_tx(
        &self,
        db: &mut SqliteConnection,
        _: &EngineStartRequest,
        c: &StartCapture030,
    ) -> Result<()> {
        self.host
            .engine
            .flow030()
            .supervisors
            .check_active_capacity()?;
        self.session.bind_capture_tx(db, c).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn previous_start_scopes_keep_the_authority_fields_of_their_edition() {
        let legacy = json!({"projectId":"p","root":"/w","rootIdentity":"inode-1",
            "sourceOwner":{"projectId":"p","planId":"plan","branch":"main"}});
        let mut current = legacy.clone();
        current["documentLocation"] = json!("file:///docs/plan.json");
        assert!(previous_scope_matches(&legacy, &current));
        let mut replaced = current.clone();
        replaced["rootIdentity"] = json!("inode-2");
        assert!(!previous_scope_matches(&legacy, &replaced));
        let mut relocated = current.clone();
        relocated["documentLocation"] = json!("file:///elsewhere/plan.json");
        assert!(!previous_scope_matches(&current, &relocated));
        current["projectSnapshot"] = json!("snapshot");
        assert!(!previous_scope_matches(&legacy, &current));
        let before_project_mcp = current.clone();
        current["projectMcp"] = json!({"files": {}, "secrets": {}});
        assert!(previous_scope_matches(&before_project_mcp, &current));
        current["projectMcp"]["files"] = json!({"server": ["tools/server"]});
        assert!(!previous_scope_matches(&before_project_mcp, &current));
    }

    #[test]
    fn replay_needs_the_snapshot_of_the_current_host() {
        let private = |scope: Option<Value>| {
            match scope {
                Some(scope) => json!({"callScopeJson":scope.to_string()}),
                None => json!({}),
            }
            .to_string()
        };
        let project = json!({"root":"/w","projectSnapshot":"a"});
        let document = json!({"root":"/w"});
        snapshot_matches(&private(Some(project.clone())), &project).unwrap();
        snapshot_matches(&private(Some(document.clone())), &document).unwrap();
        // Captures from before project support carry no snapshot.
        snapshot_matches(&private(None), &document).unwrap();
        for (captured, current) in [
            (Some(project.clone()), document.clone()),
            (Some(document), project.clone()),
            (
                Some(json!({"root":"/w","projectSnapshot":"b"})),
                project.clone(),
            ),
            (None, project),
        ] {
            assert_eq!(
                snapshot_matches(&private(captured), &current)
                    .unwrap_err()
                    .code,
                "CAPTURE_CHANGED"
            );
        }
    }
    struct Fixture {
        _temp: tempfile::TempDir,
        data: PathBuf,
        workspace: PathBuf,
        source: PathBuf,
        policy: PathBuf,
        digest: String,
    }
    impl Fixture {
        fn new(source: &str) -> Self {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let workspace = root.join("workspace");
            std::fs::create_dir(&workspace).unwrap();
            let source_path = root.join("source.json");
            std::fs::write(&source_path, source).unwrap();
            let policy = root.join("policy.json");
            let bytes=br#"{"owner":{"projectId":"project","planId":"plan","branch":"standalone"},"sourceRevision":"1","permissions":"workspace","readOnly":false}"#;
            std::fs::write(&policy, bytes).unwrap();
            let data = root.join("data");
            Self {
                _temp: temp,
                data,
                workspace,
                source: source_path,
                policy,
                digest: digest(bytes),
            }
        }
        async fn open(&self) -> Result<Host> {
            Host::open_with_options(HostOptions {
                data: &self.data,
                workspace: &self.workspace,
                source: &self.source,
                policy: &self.policy,
                approved_sha256: &self.digest,
            })
            .await
        }
    }
    mod argentic_tests;
    mod changes;
    mod observation_benchmark;
    mod recovery_cleanup;
    mod usage_integration;

    const WAIT: &str = r#"{"contract":"agsdl-0.3.0","id":"standalone","agents":{},"flow":{"entry":"wait","steps":{"wait":{"type":"approval","title":"Continue?","timeoutMs":86400000,"next":{"yes":[],"no":[]}}}}}"#;
    #[tokio::test]
    async fn preflight_exposes_refusal_edition_and_diagnostics() {
        let f = Fixture::new(
            r#"{"contract":"agsdl-0.3.0","id":"bad","agents":{},"flow":{"entry":"missing","steps":{}}}"#,
        );
        let host = f.open().await.unwrap();
        let error = host.preflight(entry().as_ref(), false).await.unwrap_err();
        assert_eq!(error.failure().kind(), api::HostErrorCode::Unsupported);
        assert_eq!(error.edition(), Some("agsdl-0.3.0"));
        let report = error.report().unwrap();
        assert!(!report.static_assessment.valid);
        let diagnostic = report.static_assessment.diagnostics.first().unwrap();
        assert_eq!(diagnostic.severity, Some(api::DiagnosticSeverity::Error));
        assert!(diagnostic.location().starts_with("/flow"));
        assert!(!diagnostic.code.is_empty());
        assert_eq!(
            argentic_core::durable_json::value(&error.failure().message).unwrap(),
            serde_json::to_value(report).unwrap(),
        );
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn captures_the_source_location_independently_of_the_workspace() {
        let mut f = Fixture::new(WAIT);
        let directory = f.workspace.join("plans");
        std::fs::create_dir(&directory).unwrap();
        let source = directory.join("source with spaces.json");
        let mission = directory.join("mission.md");
        std::fs::rename(&f.source, &source).unwrap();
        std::fs::write(&mission, "Mission").unwrap();
        f.source = source;
        let host = f.open().await.unwrap();
        {
            let guard = host.policies.acquire().await.unwrap();
            let location = crate::capture::document_location(&guard.scope)
                .unwrap()
                .unwrap();
            assert_eq!(
                location.to_file_path().unwrap().canonicalize().unwrap(),
                f.source.canonicalize().unwrap()
            );
            assert_eq!(
                crate::content::local_file_path("mission.md", Some(&location))
                    .unwrap()
                    .canonicalize()
                    .unwrap(),
                mission.canonicalize().unwrap()
            );
        }
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
    }

    fn entry() -> Option<EngineEntry> {
        Some(EngineEntry {
            delivery_id: "entry".into(),
            message_json: "{}".into(),
        })
    }

    #[tokio::test]
    async fn unsupported_edition_lists_every_contract_accepted_by_core() {
        let fixture = Fixture::new(&WAIT.replace("agsdl-0.3.0", "agsdl-1.0.0"));
        let host = fixture.open().await.unwrap();
        let error = host.preflight(None, false).await.unwrap_err();
        assert_eq!(error.edition(), Some("agsdl-1.0.0"));
        let error = error.into_failure();
        assert_eq!(error.code, "UNSUPPORTED_EDITION");
        assert_eq!(error.pointer, "/contract");
        for contract in argentic_core::SUPPORTED_CONTRACTS {
            assert!(error.message.contains(contract), "{error:?}");
        }
        host.drain_on_disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn declared_input_is_checked_before_start_and_retained_in_the_plan() {
        let doc = json!({
            "contract": argentic_core::AGSDL_050,
            "id": "venue", "agents": {},
            "flow": {
                "input": {"type":"object","properties":{"city":{"type":"string"}},"required":["city"]},
                "entry": "wait",
                "steps": {"wait":{"type":"approval","title":"Continue?","timeoutMs":86400000,
                                  "next":{"yes":[],"no":[]}}}
            }
        });
        let f = Fixture::new(&doc.to_string());
        let host = f.open().await.unwrap();
        let launch = |city: Value| {
            Some(EngineEntry {
            delivery_id: "entry".into(),
            message_json: json!({"resources":{"input":{"value":{"city":city},"mediaType":"application/json"}}}).to_string(),
        })
        };
        let error = host
            .start("bad".into(), launch(json!(42)), false)
            .await
            .unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.pointer.as_str()),
            ("INPUT_INVALID", "/city")
        );
        let missing = host.start("missing".into(), None, false).await.unwrap_err();
        assert_eq!(missing.code, "INPUT_INVALID");
        let wrong_media = Some(EngineEntry {
            delivery_id: "entry".into(),
            message_json:
                r#"{"resources":{"input":{"value":{"city":"Paris"},"mediaType":"text/plain"}}}"#
                    .into(),
        });
        let error = host
            .start("wrong-media".into(), wrong_media, false)
            .await
            .unwrap_err();
        assert_eq!(error.code, "INPUT_INVALID");
        assert!(host.runs().await.unwrap().is_empty());
        let started = host
            .start("good".into(), launch(json!("Paris")), false)
            .await
            .unwrap();
        let plan: persistence::flow030::FlowPlan030 =
            serde_json::from_str(&started.capture.compiled_plan_json).unwrap();
        assert_eq!(plan.run_input_json.as_deref(), Some(r#"{"city":"Paris"}"#));
        let stored: String =
            sqlx::query_scalar("SELECT plan_json FROM engine_flow030_runs WHERE system_id=?")
                .bind(&started.receipt.identity.system_start_id)
                .fetch_one(&host.pool)
                .await
                .unwrap();
        let stored: persistence::flow030::FlowPlan030 = serde_json::from_str(&stored).unwrap();
        assert_eq!(stored.run_input_json, plan.run_input_json);
        let active = host.active_runs().await.unwrap();
        host.shutdown(&active).await.unwrap();
        host.close().await.unwrap();
        drop(host);
        let reopened = f.open().await.unwrap();
        let recovered: String =
            sqlx::query_scalar("SELECT plan_json FROM engine_flow030_runs WHERE system_id=?")
                .bind(&started.receipt.identity.system_start_id)
                .fetch_one(&reopened.pool)
                .await
                .unwrap();
        let recovered: persistence::flow030::FlowPlan030 =
            serde_json::from_str(&recovered).unwrap();
        assert_eq!(recovered.run_input_json, plan.run_input_json);
        reopened.shutdown(&[]).await.unwrap();
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn entry_message_too_deep_for_an_approval_request_is_refused_at_start() {
        // The approval request stores the message inside an object, so a
        // 127-level ENTRY message cannot be opened as one.
        let f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        let entry = |levels: usize| {
            Some(EngineEntry {
                delivery_id: "entry".into(),
                message_json: format!(
                    r#"{{"item":{}0{}}}"#,
                    "[".repeat(levels - 1),
                    "]".repeat(levels - 1)
                ),
            })
        };
        for depth in [127, 128] {
            let entry = entry(depth);
            let refusal = host.preflight(entry.as_ref(), false).await.unwrap_err();
            assert_eq!(refusal.edition(), Some("agsdl-0.3.0"));
            let error = host.start("deep".into(), entry, false).await.unwrap_err();
            for failure in [refusal.failure(), &error] {
                assert_eq!(failure.code, "INPUT_LIMIT", "{failure:?}");
                assert_eq!(failure.pointer, "/entry/messageJson");
                assert!(!failure.message.contains("item"));
            }
        }
        assert!(host.active_runs().await.unwrap().is_empty());
        assert!(host.runs().await.unwrap().is_empty());

        let boundary = entry(126);
        host.preflight(boundary.as_ref(), false).await.unwrap();
        let started = host
            .start("deep".into(), boundary.clone(), false)
            .await
            .unwrap();
        let id = started.receipt.identity.system_start_id.clone();
        let scope = persistence::public030::HumanScope030 {
            system_start_id: id.clone(),
            source: started.capture.source.clone(),
        };
        let request = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                let mut page = host.humans(scope.clone(), None).await.unwrap();
                if let Some(request) = page.requests.pop() {
                    break request;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the 126-level message opens its approval");
        let persistence::public030::HumanContent030::Approval {
            message, choices, ..
        } = request.content
        else {
            panic!("expected an approval");
        };
        assert_eq!(message, boundary.unwrap().message_json);
        assert!(choices.iter().any(|key| key == "yes"));
        host.shutdown(&[id]).await.unwrap();
        host.close().await.unwrap();
    }
    #[tokio::test]
    async fn concurrent_start_retry_keeps_the_creating_supervisor() {
        let f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        let hook = host
            .engine
            .flow030()
            .install_operator_test_hook("start.captured");
        let mut first = Box::pin(host.start("start".into(), entry(), false));
        tokio::select! {
            _ = hook.reached() => (),
            result = &mut first => panic!("First Start returned before capture barrier: {result:?}"),
        }
        let second = host.start("start".into(), entry(), false).await.unwrap();
        hook.release();
        assert_eq!(first.await.unwrap().receipt, second.receipt);
        let id = second.receipt.identity.system_start_id;
        assert_eq!(host.active_runs().await.unwrap(), std::slice::from_ref(&id));
        host.shutdown(&[id]).await.unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_start_delivery_conflict_keeps_only_the_winner() {
        let fixture = Fixture::new(WAIT);
        let host = fixture.open().await.unwrap();
        let hook = host
            .engine
            .flow030()
            .install_operator_test_hook("start.captured");
        let mut pending = Box::pin(host.start("s2".into(), entry(), false));
        tokio::select! {
            _ = hook.reached() => (),
            result = &mut pending => panic!("Start returned before capture barrier: {result:?}"),
        }
        let winner = host.start("s1".into(), entry(), false).await.unwrap();
        hook.release();
        let error = pending.await.unwrap_err();
        assert_eq!(error.kind(), api::HostErrorCode::Conflict);
        assert_eq!(error.pointer, "/entry/deliveryId");
        let id = winner.receipt.identity.system_start_id;
        assert_eq!(host.active_runs().await.unwrap(), std::slice::from_ref(&id));
        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM engine_start030_requests),
                    (SELECT count(*) FROM engine_start030_entries),
                    (SELECT count(*) FROM engine_flow030_owners),
                    (SELECT count(*) FROM engine_flow030_runs)",
        )
        .fetch_one(&host.pool)
        .await
        .unwrap();
        assert_eq!(counts, (1, 1, 1, 1));
        host.shutdown(&[id]).await.unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn start_delivery_preserves_unrelated_unique_constraint_errors() {
        let fixture = Fixture::new(WAIT);
        let host = fixture.open().await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE other_keys(id TEXT UNIQUE);
             INSERT INTO other_keys VALUES ('key');
             CREATE TRIGGER break_entry AFTER INSERT ON engine_start030_entries
             BEGIN INSERT INTO other_keys VALUES ('key'); END;",
        )
        .execute(&host.pool)
        .await
        .unwrap();
        let error = host.start("s1".into(), entry(), false).await.unwrap_err();
        assert_eq!(error.kind(), api::HostErrorCode::Storage);
        assert!(host.runs().await.unwrap().is_empty());
        sqlx::query("DROP TRIGGER break_entry")
            .execute(&host.pool)
            .await
            .unwrap();
        let retry = host.start("s1".into(), entry(), false).await.unwrap();
        host.shutdown(&[retry.receipt.identity.system_start_id])
            .await
            .unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn start_burst_is_bounded_until_a_detached_start_attaches() {
        let f = Fixture::new(WAIT);
        let host = f
            .open()
            .await
            .unwrap()
            .with_max_in_flight_starts(NonZeroU32::MIN)
            .unwrap();
        let hook = host
            .engine
            .flow030()
            .install_operator_test_hook("start.attach");
        let mut pending = Box::pin(host.start("saved".into(), entry(), false));
        tokio::select! {
            _ = hook.reached() => (),
            result = &mut pending => panic!("Start returned before attachment: {result:?}"),
        }
        drop(pending);
        let started = tokio::time::Instant::now();
        let burst = futures::future::join_all(
            (0..64).map(|id| host.start(format!("busy-{id}"), entry(), false)),
        );
        for result in tokio::time::timeout(std::time::Duration::from_secs(3), burst)
            .await
            .unwrap()
        {
            assert_eq!(result.unwrap_err().code, "START_BUSY");
        }
        let refuse_ms = started.elapsed().as_millis();
        assert_eq!(
            host.start("saved".into(), entry(), false)
                .await
                .unwrap_err()
                .code,
            "START_BUSY"
        );
        assert_eq!(host.runs().await.unwrap().len(), 1);
        hook.release();
        let retained = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                match host.start("saved".into(), entry(), false).await {
                    Err(error) if error.code == "START_BUSY" => tokio::task::yield_now().await,
                    result => break result.unwrap(),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(host.runs().await.unwrap().len(), 1);
        let id = retained.receipt.identity.system_start_id;
        assert_eq!(host.active_runs().await.unwrap(), std::slice::from_ref(&id));
        host.shutdown(&[id]).await.unwrap();
        host.close().await.unwrap();
        println!("start burst: admitted=1 refused=64 refusalMs={refuse_ms} retained=1");
    }

    #[tokio::test]
    async fn run_capacity_holds_through_start_and_releases_at_supervisor_completion() {
        let fixture = Fixture::new(WAIT);
        let host = fixture
            .open()
            .await
            .unwrap()
            .with_max_active_runs(NonZeroU32::MIN)
            .unwrap();
        let runtime = host.engine.flow030();
        let attach = runtime.install_operator_test_hook("start.attach");
        let start_run = |key: String| {
            let entry = EngineEntry {
                delivery_id: format!("entry-{key}"),
                message_json: "{}".into(),
            };
            host.start(key, Some(entry), false)
        };
        let mut first = Box::pin(start_run("first".into()));
        tokio::select! {
            _ = attach.reached() => (),
            result = &mut first => panic!("Start returned before attachment: {result:?}"),
        }
        let deadline = std::time::Duration::from_secs(8);
        let started = tokio::time::Instant::now();
        let overflow =
            futures::future::join_all((0..16).map(|id| start_run(format!("overflow-{id}"))));
        for result in tokio::time::timeout(deadline, overflow).await.unwrap() {
            assert_eq!(result.unwrap_err().code, "RUN_CAPACITY");
        }
        let refuse_ms = started.elapsed().as_millis();
        let replay = start_run("first".into()).await.unwrap();
        assert_eq!(host.runs().await.unwrap().len(), 1);
        attach.release();
        assert_eq!(first.await.unwrap().receipt, replay.receipt);
        let id = replay.receipt.identity.system_start_id;

        let finish = runtime.install_operator_test_hook("supervisor.finish");
        let stop_started = tokio::time::Instant::now();
        let request = EngineStopRequest {
            request_id: "stop-first".into(),
            system_start_id: id,
            activation_id: None,
        };
        let mut stop = Box::pin(host.stop(request));
        tokio::time::timeout(deadline, async {
            tokio::select! {
                _ = finish.reached() => (),
                result = &mut stop => panic!("Stop returned before completion: {result:?}"),
            }
        })
        .await
        .unwrap();
        assert!(host.active_runs().await.unwrap().is_empty());
        assert_eq!(
            start_run("overflow-0".into()).await.unwrap_err().code,
            "RUN_CAPACITY"
        );
        finish.release();
        tokio::time::timeout(deadline, stop).await.unwrap().unwrap();
        let stop_ms = stop_started.elapsed().as_millis();
        let next = start_run("overflow-0".into()).await.unwrap();
        assert_eq!(host.runs().await.unwrap().len(), 2);
        host.shutdown(&[next.receipt.identity.system_start_id])
            .await
            .unwrap();
        host.close().await.unwrap();
        println!(
            "run capacity: capacity=1 refused=16 refusalMs={refuse_ms} stopMs={stop_ms} retained=2"
        );
    }

    #[tokio::test]
    async fn run_capacity_is_returned_after_start_commit_rolls_back() {
        let fixture = Fixture::new(WAIT);
        let host = fixture
            .open()
            .await
            .unwrap()
            .with_max_active_runs(NonZeroU32::MIN)
            .unwrap();
        sqlx::raw_sql(
            "CREATE TABLE commit_fixture_parent(id INTEGER PRIMARY KEY);
             CREATE TABLE commit_fixture_child(parent INTEGER NOT NULL
                 REFERENCES commit_fixture_parent(id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TRIGGER break_start_commit AFTER INSERT ON engine_start030_requests
             BEGIN INSERT INTO commit_fixture_child VALUES (1); END;",
        )
        .execute(&host.pool)
        .await
        .unwrap();
        let error = host
            .start("rollback".into(), entry(), false)
            .await
            .unwrap_err();
        assert_eq!(error.code, "UNCERTAIN");
        assert!(host.runs().await.unwrap().is_empty());
        sqlx::query("DROP TRIGGER break_start_commit")
            .execute(&host.pool)
            .await
            .unwrap();
        let run = host.start("rollback".into(), entry(), false).await.unwrap();
        assert_eq!(host.runs().await.unwrap().len(), 1);
        host.shutdown(&[run.receipt.identity.system_start_id])
            .await
            .unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn start_retry_reconciles_after_commit_and_readback_fail() {
        let f = Fixture::new(WAIT);
        let host = f
            .open()
            .await
            .unwrap()
            .with_max_active_runs(NonZeroU32::MIN)
            .unwrap();
        let commit = host
            .engine
            .flow030()
            .install_operator_test_hook("start.commit.unknown");
        let readback = host
            .engine
            .flow030()
            .install_operator_test_hook("start.readback.failed");
        let mut first = Box::pin(host.start("retry".into(), entry(), false));
        tokio::select! {
            _ = commit.reached() => (),
            result = &mut first => panic!("Start returned before COMMIT: {result:?}"),
        }
        commit.release();
        tokio::select! {
            _ = readback.reached() => (),
            result = &mut first => panic!("Start returned before readback: {result:?}"),
        }
        readback.release();
        assert_eq!(first.await.unwrap_err().code, "UNCERTAIN");

        let recorded = host.runs().await.unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(
            host.start("separate".into(), entry(), false)
                .await
                .unwrap_err()
                .code,
            "RUN_CAPACITY"
        );
        let mut wrong = entry().unwrap();
        wrong.message_json = "{} ".into();
        assert!(host
            .start("retry".into(), Some(wrong), false)
            .await
            .is_err());

        let retry = host.start("retry".into(), entry(), false).await.unwrap();
        assert_eq!(retry.receipt, recorded[0].receipt);
        let system = retry.receipt.identity.system_start_id;
        assert!(host.engine.flow030().supervisors.has_task(&system).unwrap());
        assert_eq!(
            host.start("retry".into(), entry(), false)
                .await
                .unwrap()
                .receipt
                .identity
                .system_start_id,
            system
        );
        host.shutdown(&[system]).await.unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancelling_start_before_attachment_allows_shutdown() {
        for boundary in ["start.commit", "start.attach"] {
            let f = Fixture::new(WAIT);
            let host = f.open().await.unwrap();
            let hook = host.engine.flow030().install_operator_test_hook(boundary);
            let mut start = Box::pin(host.start("start".into(), entry(), false));
            tokio::select! {
                _ = hook.reached() => (),
                result = &mut start => panic!("Start returned before {boundary}: {result:?}"),
            }
            drop(start);
            let drain = host.drain_on_disconnect();
            tokio::pin!(drain);
            assert!(futures::poll!(&mut drain).is_pending(), "{boundary}");
            hook.release();
            tokio::time::timeout(std::time::Duration::from_secs(3), drain)
                .await
                .unwrap_or_else(|_| {
                    panic!("shutdown waited on an orphaned reservation at {boundary}")
                })
                .unwrap();
            let reopened = f.open().await.unwrap();
            let runs = reopened.runs().await.unwrap();
            assert_eq!(runs.len(), 1, "{boundary}");
            let retry = reopened.start("start".into(), entry(), false).await;
            assert_eq!(retry.unwrap().receipt, runs[0].receipt);
            let retained = &reopened.runs_page(None).await.unwrap().runs[0];
            assert_eq!(retained.request_id, "start");
            assert_eq!(retained.run.receipt, runs[0].receipt);
            let page = reopened
                .projection(
                    serde_json::from_value(json!({
                        "systemStartId":retained.run.receipt.identity.system_start_id,
                        "source":retained.run.source,
                    }))
                    .unwrap(),
                    None,
                )
                .await
                .unwrap();
            assert!(page.verdict.is_some(), "{boundary}");
            assert!(
                page.items.iter().all(|item| !matches!(
                    item,
                    api::RuntimeProjectionItem030::Activation { value } if value.physical
                )),
                "{boundary}"
            );
            assert_eq!(reopened.runs().await.unwrap().len(), 1, "{boundary}");
            assert!(reopened.active_runs().await.unwrap().is_empty());
            reopened.drain_on_disconnect().await.unwrap();
        }
    }

    #[tokio::test]
    async fn disconnect_retries_when_a_start_settles_after_the_activity_snapshot() {
        for starts in [1, 3] {
            let f = Fixture::new(WAIT);
            let host = f.open().await.unwrap();
            let pause_snapshot = || {
                host.engine
                    .flow030()
                    .install_operator_test_hook("disconnect.active_runs")
            };
            let mut snapshot = pause_snapshot();
            let drain = host.drain_on_disconnect();
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::join!(drain, async {
                    for sequence in 0..starts {
                        snapshot.reached().await;
                        let key = format!("late-{sequence}");
                        host.start(
                            key.clone(),
                            entry().map(|mut entry| {
                                entry.delivery_id = key;
                                entry
                            }),
                            false,
                        )
                        .await
                        .unwrap();
                        assert_eq!(host.active_runs().await.unwrap().len(), sequence + 1);
                        let next = (sequence + 1 < starts).then(pause_snapshot);
                        snapshot.release();
                        if let Some(next) = next {
                            snapshot = next;
                        }
                    }
                })
                .0
            })
            .await
            .unwrap();
            if starts == 1 {
                outcome.unwrap();
            } else {
                assert_eq!(outcome.unwrap_err().code, "SHUTDOWN_ACTIVITY_UNSTABLE");
                assert_eq!(host.active_runs().await.unwrap().len(), starts);
                host.drain_on_disconnect().await.unwrap();
            }
            let reopened = f.open().await.unwrap();
            assert_eq!(reopened.runs().await.unwrap().len(), starts);
            assert!(reopened.active_runs().await.unwrap().is_empty());
            reopened.drain_on_disconnect().await.unwrap();
        }
    }

    #[tokio::test]
    async fn delivery_with_a_queued_retirement_releases_its_lifecycle_lease() {
        let f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        let started = host.start("start".into(), entry(), false).await.unwrap();
        let hook = host
            .engine
            .flow030()
            .install_operator_test_hook("delivery.inspect");
        let mut delivery = Box::pin(host.deliver(api::DeliveryRequest030 {
            scope: api::RuntimeProjectionScope030 {
                system_start_id: started.receipt.identity.system_start_id,
                source: started.capture.source,
                snapshot_id: started.receipt.identity.snapshot_id,
            },
            delivery_id: "delivery".into(),
            agent_name: "worker".into(),
            instance: None,
            delivery: "queue".into(),
            message_json: "{}".into(),
        }));
        tokio::select! {
            _ = hook.reached() => (),
            result = &mut delivery => panic!("Delivery returned before its inspection: {result:?}"),
        }
        let mut retirement = Box::pin(host.engine.revoke_native(&host.pool, &host.tasks));
        assert!(futures::poll!(&mut retirement).is_pending());
        hook.release();
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), delivery)
            .await
            .expect("inspection blocked behind a writer while holding a read lease");
        assert_eq!(result.unwrap_err().code, "RUNTIME_UNAVAILABLE");
    }

    #[tokio::test]
    async fn opens_storage_after_first_schema_transaction_rolls_back() {
        use sqlx::Connection;
        let f = Fixture::new(WAIT);
        let mut file = std::fs::OpenOptions::new();
        #[cfg(not(windows))]
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
            builder.mode(0o700);
            file.mode(0o600);
        }
        #[cfg(not(windows))]
        builder.create(&f.data).unwrap();
        #[cfg(windows)]
        let _directory = windows_storage::open_directory(&f.data).unwrap();
        let db = f.data.join("engine.sqlite");
        file.write(true).create_new(true).open(&db).unwrap();
        let mut connection =
            SqliteConnection::connect_with(&sqlx::sqlite::SqliteConnectOptions::new().filename(db))
                .await
                .unwrap();
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query("CREATE TABLE initialization_probe (id INTEGER)")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.rollback().await.unwrap();
        connection.close().await.unwrap();
        let host = f.open().await.unwrap();
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn standalone_storage_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        for (path, mode) in [
            ("", 0o700),
            ("engine.sqlite", 0o600),
            ("engine.sqlite-wal", 0o600),
            ("engine.sqlite-shm", 0o600),
        ] {
            let metadata = std::fs::metadata(f.data.join(path)).unwrap();
            assert_eq!(metadata.permissions().mode() & 0o777, mode, "{path}");
        }
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
        // SAFETY: geteuid takes no arguments and returns the effective UID for the fixture.
        let uid = unsafe { libc::geteuid() };
        for (name, expected, actual) in [
            ("engine.sqlite", "0600", 0o644),
            ("engine.sqlite-wal", "0600", 0o644),
            ("engine.sqlite-shm", "0600", 0o644),
            ("engine.sqlite-journal", "0600", 0o644),
            ("", "0700", 0o755),
        ] {
            let path = f.data.join(name);
            if name != "engine.sqlite" && !name.is_empty() {
                std::fs::write(&path, []).unwrap();
            }
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(actual)).unwrap();
            let error = f.open().await.err().expect("insecure storage was opened");
            assert_eq!(error.code, "PERMISSION");
            assert!(error
                .message
                .contains(path.to_str().unwrap().trim_end_matches('/')));
            assert!(error
                .message
                .contains(&format!("expected UID {uid} and mode {expected}")));
            assert!(error
                .message
                .contains(&format!("found UID {uid} and mode {actual:04o}")));
            if name == "engine.sqlite" || name.is_empty() {
                let mode = if name.is_empty() { 0o700 } else { 0o600 };
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            } else {
                std::fs::remove_file(&path).unwrap();
            }
        }
        let reopened = f.open().await.unwrap();
        reopened.shutdown(&[]).await.unwrap();
        reopened.close().await.unwrap();
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn standalone_rejects_shared_descendants_on_windows() {
        let f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();

        for name in ["agsdl-snapshots", "native-engines", "native-contexts"] {
            let shared = f.data.join(name);
            windows_storage::create_shared_parent(&shared).unwrap();
            let error = f.open().await.err().expect("shared directory was opened");
            assert_eq!(error.code, "PERMISSION");
            std::fs::remove_dir(shared).unwrap();
        }

        let project = f.data.join("agsdl-snapshots/snapshot/project");
        std::fs::create_dir_all(&project).unwrap();
        let external = f.data.with_file_name("external");
        windows_storage::create_shared_parent(&external).unwrap();
        let file = external.join("agsdl.json");
        std::fs::write(&file, WAIT).unwrap();
        // A same-volume move retains the source file's DACL.
        std::fs::rename(file, project.join("agsdl.json")).unwrap();
        let error = f
            .open()
            .await
            .err()
            .expect("shared snapshot file was opened");
        assert_eq!(error.code, "PERMISSION");

        let backup = f.data.with_file_name("backup");
        std::fs::rename(&f.data, &backup).unwrap();
        let host = f.open().await.unwrap();
        std::fs::create_dir_all(&project).unwrap();
        std::fs::write(project.join("agsdl.json"), WAIT).unwrap();
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
        let reopened = f.open().await.unwrap();
        reopened.shutdown(&[]).await.unwrap();
        reopened.close().await.unwrap();
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn standalone_storage_is_owner_only_on_windows() {
        let mut f = Fixture::new(WAIT);
        let parent = f.data.with_file_name("shared");
        windows_storage::create_shared_parent(&parent).unwrap();
        // A directory created without an explicit DACL inherits the shared grant.
        f.data = parent.join("inherited");
        std::fs::create_dir(&f.data).unwrap();
        let error = f.open().await.err().expect("shared storage was opened");
        assert_eq!(error.code, "PERMISSION");
        assert!(!f.data.join("engine.sqlite").exists());

        f.data = parent.join("private");
        let host = f.open().await.unwrap();
        for path in [
            "engine.lock",
            "engine.sqlite",
            "engine.sqlite-wal",
            "engine.sqlite-shm",
        ] {
            windows_storage::require_private_file(&f.data.join(path)).unwrap();
        }
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
        let shared_file = parent.join("journal");
        std::fs::write(&shared_file, []).unwrap();
        let journal = f.data.join("engine.sqlite-journal");
        // A same-volume move retains the file's shared DACL.
        std::fs::rename(shared_file, &journal).unwrap();
        let error = f.open().await.err().expect("shared journal was opened");
        assert_eq!(error.code, "PERMISSION");
        std::fs::remove_file(journal).unwrap();

        let reopened = f.open().await.unwrap();
        reopened.shutdown(&[]).await.unwrap();
        reopened.close().await.unwrap();
    }

    #[test]
    fn operational_write_review_fixture_stays_inside_the_existing_codex_slice() {
        let raw = include_str!("../examples/fixtures/write-review.json");
        let doc: Value = serde_json::from_str(raw).unwrap();
        api::validate_codex_document(&doc).unwrap();
        assert!(api::product_slice(raw, None).is_none());
        let _: Policy =
            serde_json::from_str(include_str!("../examples/fixtures/policy.json")).unwrap();
    }
    #[tokio::test]
    async fn approved_inputs_lock_storage_and_refuse_mutation_before_any_provider() {
        let f = Fixture::new(WAIT);
        assert_eq!(
            Host::open_with_options(HostOptions {
                data: &f.data,
                workspace: &f.workspace,
                source: &f.source,
                policy: &f.policy,
                approved_sha256: "unapproved",
            })
            .await
            .err()
            .unwrap()
            .code,
            "PERMISSION"
        );
        assert!(!f.data.join("engine.sqlite").exists());
        let host = f.open().await.unwrap();
        assert_eq!(f.open().await.err().unwrap().code, "RUNTIME_UNAVAILABLE");
        assert!(host.close().await.is_err());
        std::fs::write(&f.source, format!("{WAIT} ")).unwrap();
        assert_eq!(
            host.preflight(entry().as_ref(), false)
                .await
                .unwrap_err()
                .failure()
                .code,
            "CAPTURE_CHANGED"
        );
        std::fs::write(&f.source, WAIT).unwrap();
        std::fs::write(&f.policy, "{}").unwrap();
        assert_eq!(
            host.start("changed".into(), entry(), false)
                .await
                .err()
                .unwrap()
                .code,
            "CAPTURE_CHANGED"
        );
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
    }
    #[tokio::test]
    async fn codex_requires_explicit_opt_in_and_other_harnesses_and_calls_stay_refused() {
        const CODEX: &str = r#"{"contract":"agsdl-0.3.0","id":"optin","agents":{"worker":{"harness":"codex","permissions":"workspace"}},"flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker","next":[]}}}}"#;
        for (source, expected) in [
            (CODEX, "CODEX_OPT_IN_REQUIRED"),
            (
                r#"{"contract":"agsdl-0.3.0","id":"other","agents":{"worker":{"harness":"pi"}},"flow":{"entry":"work","steps":{"work":{"type":"agent","agent":"worker"}}}}"#,
                "UNSUPPORTED_030_FEATURE",
            ),
            (
                r#"{"contract":"agsdl-0.3.0","id":"call","agents":{},"flow":{"entry":"call","steps":{"call":{"type":"call","command":"true"}}}}"#,
                "UNSUPPORTED",
            ),
        ] {
            let f = Fixture::new(source);
            let host = f.open().await.unwrap();
            assert_eq!(
                host.preflight(entry().as_ref(), false)
                    .await
                    .unwrap_err()
                    .failure()
                    .code,
                expected
            );
            assert!(host.runs().await.unwrap().is_empty());
            host.shutdown(&[]).await.unwrap();
            host.close().await.unwrap();
        }

        for (source, uses_codex) in [(WAIT, false), (CODEX, true)] {
            let mut fixture = Fixture::new(source);
            let mut policy: Value =
                serde_json::from_slice(&read(&fixture.policy).unwrap()).unwrap();
            policy["permissions"] = json!({
                "preset": "workspace",
                "rules": [{"action": "shell", "effect": "deny"}],
            });
            let bytes = serde_json::to_vec(&policy).unwrap();
            std::fs::write(&fixture.policy, &bytes).unwrap();
            fixture.digest = digest(&bytes);

            let host = fixture.open().await.unwrap();
            let preflight = host.preflight(entry().as_ref(), true).await;
            if uses_codex {
                let error = preflight.unwrap_err().into_failure();
                assert_eq!(error.code, "HARNESS_CAPABILITY");
                assert_eq!(error.pointer, "policy.permissions");
            } else {
                preflight.unwrap();
            }
            host.shutdown(&[]).await.unwrap();
            host.close().await.unwrap();
        }
    }
    #[derive(Clone)]
    struct RoutingAdapter {
        id: &'static str,
        adapter_id: &'static str,
        module: String,
        runs: Arc<Mutex<Vec<(String, String)>>>,
        submit: fn(&crate::harness::AgentWork030, usize) -> Value,
    }

    impl crate::harness::HarnessAdapter030 for RoutingAdapter {
        fn id(&self) -> &str {
            self.id
        }
        fn adapter_id(&self) -> &str {
            self.adapter_id
        }
        fn module_json(&self) -> &str {
            &self.module
        }

        fn observe<'a>(
            &'a self,
            _: &'a HostContext,
            _: &'a Value,
            _: bool,
        ) -> futures::future::BoxFuture<'a, Result<crate::harness::HarnessObservation030>> {
            Box::pin(async move {
                let mut observed = crate::agsdl_host_codex030::registration::observation(
                    &api::synthetic_codex_observation(),
                );
                if self.id == "argentic" {
                    observed.version = argentic_harness::VERSION.into();
                    observed.evidence = json!({"kind":"routing-test"});
                    for capability in &mut observed.capabilities {
                        capability["evidenceJson"] = json!(observed.evidence.to_string());
                    }
                }
                Ok(observed)
            })
        }

        fn executor(
            &self,
            _: crate::harness::AgentExecutorContext030<'_>,
        ) -> Result<Arc<dyn crate::harness::AgentExecutor030>> {
            Ok(Arc::new(self.clone()))
        }
    }

    impl crate::harness::AgentExecutor030 for RoutingAdapter {
        fn prepare(
            &self,
            work: crate::harness::PreparedEffectiveAgentWork030,
        ) -> Result<crate::harness::AttestedWorkPolicy030> {
            assert_eq!(work.harness(), self.id);
            if self.id == "codex" {
                return crate::agsdl_host_codex030::admission::prepare(work);
            }
            crate::harness::AttestedWorkPolicy030::new(
                work,
                self.adapter_id,
                1000.try_into().unwrap(),
                1024.try_into().unwrap(),
                false,
            )
        }

        fn run(
            &self,
            work: crate::harness::AgentWork030,
            events: crate::harness::WorkEventSink030,
            cancel: tokio_util::sync::CancellationToken,
        ) -> futures::future::BoxFuture<'static, Result<()>> {
            let count = {
                let mut runs = self.runs.lock().unwrap();
                runs.push((self.id.into(), work.attempt.agent().into()));
                runs.len()
            };
            let arguments = (self.submit)(&work, count).to_string();
            Box::pin(async move {
                events
                    .emit(
                        json!({"kind":"submit","callId":"result","argumentsJson":arguments}),
                        &cancel,
                    )
                    .await?;
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn standalone_routes_mixed_harnesses_and_requires_each_opt_in() {
        let fixture = Fixture::new(
            r#"{
            "contract":"agsdl-0.4.0","id":"mixed",
            "agents":{
                "writer":{"harness":"argentic","permissions":"workspace"},
                "reviewer":{"harness":"codex","permissions":"workspace"}
            },
            "flow":{"entry":"draft","steps":{
                "draft":{"type":"agent","agent":"writer","next":"review"},
                "review":{"type":"agent","agent":"reviewer","next":[]}
            }}
        }"#,
        );
        let host = fixture.open().await.unwrap();
        let mut allowed = BTreeSet::from(["codex".into(), "argentic".into()]);
        let error = host
            .preflight_with_harnesses(entry().as_ref(), &allowed)
            .await
            .unwrap_err()
            .into_failure();
        assert_eq!(error.code, "UNSUPPORTED_030_FEATURE");
        assert_eq!(error.pointer, "/agents/writer/harness");
        assert!(error
            .message
            .contains("No executor is registered for harness argentic"));

        let mut registry = crate::harness::HarnessRegistry030::default();
        let runs = Arc::new(Mutex::new(Vec::new()));
        for (id, adapter_id) in [("codex", api::CODEX_ADAPTER), ("argentic", "routing-test")] {
            let module = if id == "codex" {
                api::codex_module().into_string()
            } else {
                let mut module: Value =
                    serde_json::from_str(argentic_core::harness_module(id).unwrap()).unwrap();
                // This test executor has no external effects. Describe the
                // restrictions it enforces locally, in its own test module.
                module["permissions"]["shell"]["allow"] = json!("absent");
                module["permissions"]["write"]["deny"] = json!("harness");
                module["permissions"]["network"]["deny"] = json!("harness");
                module["permissions"]["read"]["outside"] = json!("harness");
                module.to_string()
            };
            registry
                .register(Arc::new(RoutingAdapter {
                    id,
                    adapter_id,
                    module,
                    runs: runs.clone(),
                    submit: |_, _| json!({}),
                }))
                .unwrap();
        }
        let host = host.with_harnesses(registry);
        allowed.remove("argentic");
        let error = host
            .preflight_with_harnesses(entry().as_ref(), &allowed)
            .await
            .unwrap_err()
            .into_failure();
        assert_eq!(error.code, "HARNESS_OPT_IN_REQUIRED");
        assert!(error.message.contains("argentic"));
        assert!(runs.lock().unwrap().is_empty());

        allowed.insert("argentic".into());
        let preflight = host
            .preflight_with_harnesses(entry().as_ref(), &allowed)
            .await
            .unwrap();
        assert!(preflight.compilation.product_runtime_available);
        let started = host
            .start_with_harnesses("mixed".into(), entry(), &allowed)
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            host.engine
                .flow030()
                .supervisors
                .wait(&started.receipt.identity.system_start_id),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            *runs.lock().unwrap(),
            [
                ("argentic".into(), "writer".into()),
                ("codex".into(), "reviewer".into())
            ]
        );
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn answer_id_replays_concurrently_and_after_reopen() {
        let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", argentic_core::AGSDL_040));
        let host = f.open().await.unwrap();
        let started = host.start("start".into(), entry(), false).await.unwrap();
        let scope = persistence::public030::HumanScope030 {
            system_start_id: started.receipt.identity.system_start_id,
            source: started.capture.source,
        };
        let request = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let page = host.humans(scope.clone(), None).await.unwrap();
                if let Some(request) = page.requests.into_iter().next() {
                    break request;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let input = HumanSubmission {
            answer_id: Some("review-1".into()),
            scope,
            request_id: request.id,
            expected_revision: request.revision,
            answer: api::HumanAnswer030::Approval {
                choice: "yes".into(),
                comment: "Reviewed".into(),
            },
        };
        let (first, retry) = tokio::join!(
            host.submit_person(input.clone()),
            host.submit_person(input.clone())
        );
        let first = first.unwrap();
        assert_eq!(retry.unwrap(), first);
        let submissions: i64 =
            sqlx::query_scalar("SELECT count(*) FROM engine_flow030_human_submissions")
                .fetch_one(&host.pool)
                .await
                .unwrap();
        assert_eq!(submissions, 1);
        host.drain_on_disconnect().await.unwrap();
        drop(host);

        let host = f.open().await.unwrap();
        assert_eq!(host.submit_person(input.clone()).await.unwrap(), first);
        let mut different = input;
        different.expected_revision = "different".into();
        let conflict = host.submit_person(different).await.unwrap_err();
        assert_eq!(conflict.code, "CONFLICT");
        assert_eq!(conflict.pointer, "answerId");
        host.drain_on_disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn standalone_real_start_human_submission_stop_and_reopen() {
        let mut document: Value = serde_json::from_str(WAIT).unwrap();
        document["mcpServers"] = json!({"unused":{"url":"http://example.invalid/mcp"}});
        let f = Fixture::new(&document.to_string());
        let host = f.open().await.unwrap();
        let result = host.preflight(entry().as_ref(), false).await.unwrap();
        assert!(result.compilation.runtime.supported);
        let unused = &result.mcp_qualification["unused"];
        assert_eq!(
            unused.diagnostic.as_ref().unwrap().code,
            "MCP_ENDPOINT_UNSUPPORTED"
        );
        assert!(unused.direct_call_steps.is_empty());
        assert!(unused.agent_equipment.is_empty());
        let started = host.start("start".into(), entry(), false).await.unwrap();
        let replay = host.start("start".into(), entry(), false).await.unwrap();
        assert_eq!(started.receipt, replay.receipt);
        let id = started.receipt.identity.system_start_id.clone();
        let scope = persistence::public030::HumanScope030 {
            system_start_id: id.clone(),
            source: started.capture.source.clone(),
        };
        let page = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let page = host.humans(scope.clone(), None).await.unwrap();
                if !page.requests.is_empty() {
                    break page;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let request = &page.requests[0];
        let stale = HumanSubmission {
            answer_id: None,
            scope: scope.clone(),
            request_id: request.id.clone(),
            expected_revision: "foreign".into(),
            answer: api::HumanAnswer030::Approval {
                choice: "yes".into(),
                comment: String::new(),
            },
        };
        assert!(host.submit_person(stale).await.is_err());
        host.submit_person(HumanSubmission {
            answer_id: None,
            scope: scope.clone(),
            request_id: request.id.clone(),
            expected_revision: request.revision.clone(),
            answer: api::HumanAnswer030::Approval {
                choice: "yes".into(),
                comment: "Reviewed".into(),
            },
        })
        .await
        .unwrap();
        host.stop(EngineStopRequest {
            system_start_id: id.clone(),
            request_id: "stop".into(),
            activation_id: None,
        })
        .await
        .unwrap();
        let query = api::RuntimeProjectionQuery030 {
            system_start_id: id,
            source: scope.source,
            snapshot_id: None,
        };
        assert!(host
            .projection(query.clone(), None)
            .await
            .unwrap()
            .verdict
            .is_some());
        let approved = host.active_runs().await.unwrap();
        host.shutdown(&approved).await.unwrap();
        assert_eq!(
            host.start("later".into(), entry(), false)
                .await
                .err()
                .unwrap()
                .code,
            "RUNTIME_UNAVAILABLE"
        );
        host.close().await.unwrap();
        drop(host);
        let reopened = f.open().await.unwrap();
        assert_eq!(reopened.runs().await.unwrap().len(), 1);
        assert!(reopened
            .projection(query, None)
            .await
            .unwrap()
            .verdict
            .is_some());
        assert!(reopened.active_runs().await.unwrap().is_empty());
        reopened.shutdown(&[]).await.unwrap();
        reopened.close().await.unwrap();
    }
    #[tokio::test]
    async fn shutdown_preserves_committed_run_ended_handoff() {
        retirement_during_run_ended_handoff(true, false).await;
    }

    #[tokio::test]
    async fn stop_preserves_committed_run_ended_handoff() {
        retirement_during_run_ended_handoff(false, false).await;
    }

    #[tokio::test]
    async fn stop_preserves_claimed_unadmitted_run_ended() {
        retirement_during_run_ended_handoff(false, true).await;
    }

    /// The hook that parks the supervisor in the race window: after the
    /// handoff commit (before its release), or with `claim`, after the claim
    /// commit (before admission, which a cancel would refuse with CORRELATION).
    /// Install it while the supervisor waits before that claim.
    fn race_window(
        runtime: &crate::agsdl_host_flow030::FlowHost030,
        claim: bool,
        handoff: &'static str,
    ) -> std::sync::Arc<crate::agsdl_host_flow030::CommitTestHook030> {
        runtime.install_operator_test_hook(if claim { "effect.claim.ack" } else { handoff })
    }

    async fn retirement_during_run_ended_handoff(shutdown: bool, claim: bool) {
        let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", argentic_core::AGSDL_040));
        let host = f.open().await.unwrap();
        let runtime = host.engine.flow030();
        let before_claim = runtime.install_operator_test_hook("run_ended.before_claim");
        let started = host.start("start".into(), entry(), false).await.unwrap();
        let id = started.receipt.identity.system_start_id;
        let scope = persistence::public030::HumanScope030 {
            system_start_id: id.clone(),
            source: started.capture.source,
        };
        let deadline = std::time::Duration::from_secs(5);
        tokio::time::timeout(deadline, async {
            let request = loop {
                let mut page = host.humans(scope.clone(), None).await.unwrap();
                if let Some(request) = page.requests.pop() {
                    break request;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            };
            host.submit_person(HumanSubmission {
                answer_id: None,
                scope,
                request_id: request.id,
                expected_revision: request.revision,
                answer: api::HumanAnswer030::Approval {
                    choice: "yes".into(),
                    comment: String::new(),
                },
            })
            .await
            .unwrap();
            before_claim.reached().await;
        })
        .await
        .unwrap();
        let handoff = race_window(runtime, claim, "run_ended.handoff.ack");
        retire_during_notification_handoff(&host, &id, &before_claim, &handoff, shutdown).await;
    }

    #[tokio::test]
    async fn stop_preserves_committed_failure_handoff() {
        retirement_during_failure_handoff(false, false).await;
    }

    #[tokio::test]
    async fn shutdown_preserves_committed_failure_handoff() {
        retirement_during_failure_handoff(true, false).await;
    }

    #[tokio::test]
    async fn stop_preserves_claimed_unadmitted_failure() {
        retirement_during_failure_handoff(false, true).await;
    }

    /// Same race as the RunEnded handoff, for the Failure notification of an
    /// approval that times out while Stop or shutdown reconciles.
    async fn retirement_during_failure_handoff(shutdown: bool, claim: bool) {
        let source = WAIT
            .replace("agsdl-0.3.0", argentic_core::AGSDL_040)
            .replace("86400000", "1");
        let f = Fixture::new(&source);
        let host = f.open().await.unwrap();
        let runtime = host.engine.flow030();
        let before_claim = runtime.install_operator_test_hook("failure.before_claim");
        let started = host.start("start".into(), entry(), false).await.unwrap();
        let id = started.receipt.identity.system_start_id;
        tokio::time::timeout(std::time::Duration::from_secs(5), before_claim.reached())
            .await
            .unwrap();
        let handoff = race_window(runtime, claim, "failure.handoff.ack");
        retire_during_notification_handoff(&host, &id, &before_claim, &handoff, shutdown).await;
    }

    /// Stop or shut down while a notification (RunEnded, Failure) waits
    /// before its claim, then let its handoff commit during reconciliation:
    /// the live supervisor, not reconciliation, releases and joins it.
    async fn retire_during_notification_handoff(
        host: &Host,
        id: &str,
        before_claim: &crate::agsdl_host_flow030::CommitTestHook030,
        handoff: &crate::agsdl_host_flow030::CommitTestHook030,
        shutdown: bool,
    ) {
        let runtime = host.engine.flow030();
        let deadline = std::time::Duration::from_secs(5);
        tokio::time::timeout(deadline, async {
            let reconcile = runtime.install_operator_test_hook("stop.reconcile");
            let reconciled = runtime.install_operator_test_hook("stop.reconciled");
            let mut retire = Box::pin(async {
                if shutdown {
                    host.shutdown(&[]).await
                } else {
                    host.stop(EngineStopRequest {
                        system_start_id: id.into(),
                        request_id: "stop".into(),
                        activation_id: None,
                    })
                    .await
                    .map(|_| ())
                }
            });
            // Retirement must pass native admission before the notification claims it.
            tokio::select! {
                _ = reconcile.reached() => (),
                result = &mut retire => panic!("Retirement returned before reconciliation: {result:?}"),
            }
            before_claim.release();
            handoff.reached().await;
            reconcile.release();
            tokio::select! {
                _ = reconciled.reached() => (),
                result = &mut retire => panic!("Retirement returned during reconciliation: {result:?}"),
            }
            handoff.release();
            reconciled.release();
            retire.await.unwrap();
            if !shutdown {
                runtime.supervisors.wait(id).await.unwrap();
                host.shutdown(&[]).await.unwrap();
            }
        })
        .await
        .unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn stop_preserves_committed_approval_stop_work_handoff() {
        retirement_during_approval_stop_work_handoff(false, false).await;
    }

    #[tokio::test]
    async fn shutdown_preserves_committed_approval_stop_work_handoff() {
        retirement_during_approval_stop_work_handoff(true, false).await;
    }

    #[tokio::test]
    async fn stop_preserves_claimed_unadmitted_approval_stop_work() {
        retirement_during_approval_stop_work_handoff(false, true).await;
    }

    /// Reconciliation finishes its admission-serialised settle loop before the
    /// supervisor claims the approval StopWork, then reads the effects after
    /// that handoff committed but before its release. The live supervisor
    /// still owns the empty handoff and must be able to release and join it.
    async fn retirement_during_approval_stop_work_handoff(shutdown: bool, claim: bool) {
        let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", argentic_core::AGSDL_040));
        let host = f.open().await.unwrap();
        let runtime = host.engine.flow030();
        let started = host.start("start".into(), entry(), false).await.unwrap();
        let id = started.receipt.identity.system_start_id;
        let source = started.capture.source;
        let scope = persistence::public030::HumanScope030 {
            system_start_id: id.clone(),
            source: source.clone(),
        };
        let deadline = std::time::Duration::from_secs(5);
        tokio::time::timeout(deadline, async {
            while host
                .humans(scope.clone(), None)
                .await
                .unwrap()
                .requests
                .is_empty()
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        tokio::time::timeout(deadline, async {
            let before_claim = runtime.install_operator_test_hook("approval.before_stop_claim");
            let settled = runtime.install_operator_test_hook("stop.reconcile.settled");
            let reconciled = runtime.install_operator_test_hook("stop.reconciled");
            let mut retire = Box::pin(async {
                if shutdown {
                    host.shutdown(std::slice::from_ref(&id)).await
                } else {
                    host.stop(EngineStopRequest {
                        system_start_id: id.clone(),
                        request_id: "stop".into(),
                        activation_id: None,
                    })
                    .await
                    .map(|_| ())
                }
            });
            tokio::select! {
                _ = settled.reached() => (),
                result = &mut retire => panic!("Retirement returned before reconciliation: {result:?}"),
            }
            before_claim.reached().await;
            let handoff = race_window(runtime, claim, "stop_work.handoff.ack");
            before_claim.release();
            handoff.reached().await;
            settled.release();
            tokio::select! {
                _ = reconciled.reached() => (),
                result = &mut retire => panic!("Retirement returned during reconciliation: {result:?}"),
            }
            handoff.release();
            reconciled.release();
            retire.await.unwrap();
            if !shutdown {
                runtime.supervisors.wait(&id).await.unwrap();
            }
        })
        .await
        .unwrap();
        let query = api::RuntimeProjectionQuery030 {
            system_start_id: id,
            source,
            snapshot_id: None,
        };
        let expected = if shutdown { "interrupted" } else { "cancelled" };
        let page = host.projection(query.clone(), None).await.unwrap();
        assert_eq!(page.verdict.as_deref(), Some(expected));
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
        drop(host);
        let host = f.open().await.unwrap();
        assert_eq!(
            host.projection(query, None)
                .await
                .unwrap()
                .verdict
                .as_deref(),
            Some(expected)
        );
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn standalone_040_stop_waits_for_physical_end_and_reopens() {
        let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", argentic_core::AGSDL_040));
        let host = f.open().await.unwrap();
        let started = host
            .start("start-040".into(), entry(), false)
            .await
            .unwrap();
        assert_eq!(started.capture.versions.contract, argentic_core::AGSDL_040);
        let id = started.receipt.identity.system_start_id;
        let source = started.capture.source;
        let scope = persistence::public030::HumanScope030 {
            system_start_id: id.clone(),
            source: source.clone(),
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while host
                .humans(scope.clone(), None)
                .await
                .unwrap()
                .requests
                .is_empty()
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let stop = host
            .stop(EngineStopRequest {
                request_id: "stop-040".into(),
                system_start_id: id.clone(),
                activation_id: None,
            })
            .await
            .unwrap();
        assert!(matches!(
            stop,
            persistence::public::PublicStopState::Requested { .. }
        ));
        let query = api::RuntimeProjectionQuery030 {
            system_start_id: id,
            source,
            snapshot_id: None,
        };
        let cancelled = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let page = host.projection(query.clone(), None).await.unwrap();
                if let Some(verdict) = page.verdict {
                    break verdict;
                }
                assert!(page.stopping);
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(cancelled, "cancelled");
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
        drop(host);
        let host = f.open().await.unwrap();
        assert_eq!(
            host.projection(query, None)
                .await
                .unwrap()
                .verdict
                .as_deref(),
            Some("cancelled")
        );
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
    }

    const STOPPED_APPROVAL_CHILD: &str = "ARGENTIC_TEST_STOPPED_APPROVAL_ROOT";

    #[tokio::test]
    async fn reopening_finishes_a_committed_stop_of_a_local_approval() {
        if let Some(root) = std::env::var_os(STOPPED_APPROVAL_CHILD) {
            let root = PathBuf::from(root);
            let policy = root.join("policy.json");
            let host = Host::open_with_options(HostOptions {
                data: &root.join("data"),
                workspace: &root.join("workspace"),
                source: &root.join("source.json"),
                policy: &policy,
                approved_sha256: &digest(std::fs::read(&policy).unwrap()),
            })
            .await
            .unwrap();
            // Stop can commit after the approval ticket is reserved while
            // evaluation of its clock output is still in flight.
            let lease = host.engine.start_lease().await.unwrap();
            lease
                .clock_jobs030()
                .approval_check_probe(Arc::new(|job, _| {
                    let job: Value = serde_json::from_str(job).unwrap();
                    let input: Value =
                        serde_json::from_str(job["inputJson"].as_str().unwrap()).unwrap();
                    if input["operation"] != "humanClock" {
                        return;
                    }
                    let event: Value =
                        serde_json::from_str(input["input"]["eventJson"].as_str().unwrap())
                            .unwrap();
                    if event["event"]["kind"] == "approval" {
                        loop {
                            std::thread::park();
                        }
                    }
                }));
            drop(lease);
            let started = host.start("start".into(), entry(), false).await.unwrap();
            let scope = persistence::public030::HumanScope030 {
                system_start_id: started.receipt.identity.system_start_id,
                source: started.capture.source,
            };
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while host
                    .humans(scope.clone(), None)
                    .await
                    .unwrap()
                    .requests
                    .is_empty()
                {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let hook = host
                .engine
                .flow030()
                .install_system_stop_commit_hook("stop");
            tokio::select! {
                _ = hook.reached() => std::process::exit(0),
                result = host.stop(EngineStopRequest {
                    request_id: "stop".into(),
                    system_start_id: scope.system_start_id,
                    activation_id: None,
                }) => panic!("Stop reached its reply before the commit hook: {result:?}"),
            }
        }
        for &contract in argentic_core::SUPPORTED_CONTRACTS {
            verify_reopened_approval_stop(contract).await;
        }
    }

    async fn crash_after_approval_stop(f: &Fixture) {
        let child = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "standalone::tests::reopening_finishes_a_committed_stop_of_a_local_approval",
                ])
                .env(STOPPED_APPROVAL_CHILD, f._temp.path())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(child.status.success(), "{child:?}");
    }

    #[tokio::test]
    async fn stop_recovery_and_dispatch_share_wal_admission() {
        for quarantine in [false, true] {
            let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", argentic_core::AGSDL_040));
            crash_after_approval_stop(&f).await;
            let pool = crate::sqlite::open_file(&f.data.join("engine.sqlite"))
                .await
                .unwrap();
            api::interrupt_previous_runs(&pool).await.unwrap();
            if quarantine {
                sqlx::query("UPDATE engine_flow030_owners SET generation='other-owner'")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            let capture: String =
                sqlx::query_scalar("SELECT capture_json FROM engine_start030_requests")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            let identity = serde_json::from_str::<StartCapture030>(&capture)
                .unwrap()
                .identity;

            let engine = Engine::new_wal();
            let global = engine.admission_lock().lock_owned().await;
            let shard = engine.run_admission_lock(&identity.system_start_id);
            let dispatch_gate = shard
                .try_lock()
                .expect("run uses a shard distinct from Start");
            let mut dispatch = Box::pin(crate::engine::flow::claim_next(
                engine.flow030(),
                &engine,
                &pool,
                &identity,
            ));
            // A reopened engine has no live owner for this run. Dispatch must
            // still wait behind its run's admission before checking ownership.
            assert!(futures::poll!(&mut dispatch).is_pending());

            let mut recovery = Box::pin(crate::engine::flow::recover_pending_stops030(
                &engine, &pool,
            ));
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(100), &mut recovery)
                    .await
                    .is_err()
            );

            drop(dispatch_gate);
            assert!(matches!(
                futures::poll!(&mut dispatch),
                std::task::Poll::Ready(Err(_))
            ));
            tokio::time::timeout(std::time::Duration::from_secs(5), recovery)
                .await
                .expect("Stop recovery waited for the global Start lock")
                .unwrap();
            drop(global);

            let (quarantined, verdict): (bool, Option<String>) = sqlx::query_as(
                "SELECT EXISTS(SELECT 1 FROM engine_stop_quarantine),
                        state_json ->> '$.verdict' FROM engine_flow030_runs",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(quarantined, quarantine);
            assert_eq!(verdict.as_deref(), (!quarantine).then_some("cancelled"));
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn dispatch_waits_for_stop_recovery_commit_on_its_shard() {
        let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", argentic_core::AGSDL_040));
        crash_after_approval_stop(&f).await;
        let pool = crate::sqlite::open_file(&f.data.join("engine.sqlite"))
            .await
            .unwrap();
        api::interrupt_previous_runs(&pool).await.unwrap();
        let capture: String =
            sqlx::query_scalar("SELECT capture_json FROM engine_start030_requests")
                .fetch_one(&pool)
                .await
                .unwrap();
        let identity = serde_json::from_str::<StartCapture030>(&capture)
            .unwrap()
            .identity;
        let engine = Engine::new_wal();
        let hook = engine
            .flow030()
            .install_operator_test_hook("stop.recovery.commit");
        let mut recovery = Box::pin(crate::engine::flow::recover_pending_stops030(
            &engine, &pool,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = hook.reached() => {}
                outcome = &mut recovery => panic!("recovery returned before its commit: {outcome:?}"),
            }
        })
        .await
        .expect("recovery did not reach its commit");

        let mut dispatch = Box::pin(crate::engine::flow::claim_next(
            engine.flow030(),
            &engine,
            &pool,
            &identity,
        ));
        assert!(futures::poll!(&mut dispatch).is_pending());
        hook.release();
        recovery.await.unwrap();
        assert!(matches!(
            futures::poll!(&mut dispatch),
            std::task::Poll::Ready(Err(_))
        ));
        let verdict: String =
            sqlx::query_scalar("SELECT state_json ->> '$.verdict' FROM engine_flow030_runs")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(verdict, "cancelled");
    }

    #[tokio::test]
    async fn a_bad_stop_is_quarantined_without_blocking_a_new_run() {
        let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", argentic_core::AGSDL_040));
        crash_after_approval_stop(&f).await;
        let pool = crate::sqlite::open_file(&f.data.join("engine.sqlite"))
            .await
            .unwrap();
        // Keep the durable Stop immutable. Change its retained correlation
        // evidence so the next open refuses recovery of just this run.
        sqlx::query("UPDATE engine_flow030_owners SET generation='other-owner'")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;

        let host = f.open().await.unwrap();
        let runs = host.runs_page(None).await.unwrap();
        assert_eq!(host.quarantined_stops(), 1);
        assert!(runs.runs[0].run.stop_recovery_quarantined);
        let id = runs.runs[0].run.receipt.identity.system_start_id.clone();
        let page = host
            .projection(
                api::RuntimeProjectionQuery030 {
                    system_start_id: id.clone(),
                    source: runs.runs[0].run.source.clone(),
                    snapshot_id: None,
                },
                None,
            )
            .await
            .unwrap();
        assert!(page.stop_recovery_quarantined && page.termination_uncertain && page.stopping);
        let failure = host
            .stop(EngineStopRequest {
                system_start_id: id,
                request_id: "stop".into(),
                activation_id: None,
            })
            .await
            .unwrap_err();
        assert_eq!(failure.code, "STOP_RECOVERY_QUARANTINED");

        let mut healthy_entry = entry().unwrap();
        healthy_entry.delivery_id = "healthy-entry".into();
        let healthy = host
            .start("healthy".into(), Some(healthy_entry), false)
            .await
            .unwrap();
        host.shutdown(&[healthy.receipt.identity.system_start_id])
            .await
            .unwrap();
        host.close().await.unwrap();
        drop(host);

        let host = f.open().await.unwrap();
        assert_eq!(host.quarantined_stops(), 1);
        let inventory = host.runs_page(None).await.unwrap();
        assert_eq!(inventory.runs.len(), 2);
        assert!(inventory
            .runs
            .iter()
            .any(|entry| entry.request_id == "healthy" && !entry.run.stop_recovery_quarantined));
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
    }

    async fn verify_reopened_approval_stop(contract: &str) {
        let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", contract));
        crash_after_approval_stop(&f).await;
        if !argentic_core::uses_040_flow(contract) {
            let host = f.open().await.unwrap();
            let interrupted: i64 =
                sqlx::query_scalar("SELECT count(*) FROM engine_flow030_interruptions")
                    .fetch_one(&host.pool)
                    .await
                    .unwrap();
            assert_eq!(interrupted, 1, "{contract}");
            host.shutdown(&[]).await.unwrap();
            host.close().await.unwrap();
            return;
        }
        for reopening in 0..2 {
            let host = f.open().await.unwrap();
            let runs = host.runs().await.unwrap();
            let query = api::RuntimeProjectionQuery030 {
                system_start_id: runs[0].receipt.identity.system_start_id.as_str().into(),
                source: host.source().await,
                snapshot_id: None,
            };
            let page = host.projection(query.clone(), None).await.unwrap();
            assert_eq!(page.verdict.as_deref(), Some("cancelled"));
            assert!(!page.stopping && !page.termination_uncertain);
            let pending: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM engine_flow030_clock_events WHERE output_json IS NULL",
            )
            .fetch_one(&host.pool)
            .await
            .unwrap();
            assert_eq!(pending, 1);
            let result = host
                .stop(EngineStopRequest {
                    request_id: "stop".into(),
                    system_start_id: query.system_start_id.clone(),
                    activation_id: None,
                })
                .await
                .unwrap();
            assert!(
                matches!(result, persistence::public::PublicStopState::Confirmed { request_id } if request_id == "stop")
            );
            let ensured = host
                .engine
                .ensure_stop(&host.pool, &host.tasks, &query.system_start_id)
                .await
                .unwrap();
            assert!(
                matches!(ensured, persistence::public::PublicStopState::Confirmed { request_id } if request_id == "stop")
            );
            host.shutdown(&[]).await.unwrap();
            host.close().await.unwrap();
            let replay = persistence::replay_verify030::verify_path030(
                &f.data.join("engine.sqlite"),
                &query.system_start_id,
                &page.flow_invocation_id,
            )
            .await;
            assert!(replay.ok, "{replay:?}");
            if reopening == 1 {
                for (index, (mutation, expected)) in [
                    ("UPDATE engine_flow030_outbox
                      SET settlement_json=json_set(settlement_json,'$.kind','nativeJoinedGroupStop030')
                      WHERE settlement_json ->> '$.kind'='nativeReopenedApprovalStop030'",
                     "joinedStop.workAttempt"),
                    ("UPDATE engine_flow030_clock_events SET ticket_json=json_remove(ticket_json,'$.optionsJson')",
                     "human.readback"),
                    ("UPDATE engine_flow030_clock_events SET ticket_json=json_set(ticket_json,'$.eventJson',
                       json_set(ticket_json ->> '$.eventJson','$.event.choices',json('[\"other\"]')) || '')",
                     "human.presentation"),
                    ("UPDATE engine_flow030_clock SET receipt_json='{\"unexpected\":true}'",
                     "human.readback"),
                    ("UPDATE engine_flow030_clock SET observed_ms=(SELECT
                       CAST(json_extract(ticket_json ->> '$.eventJson','$.nowMs') AS INTEGER) + 1
                       FROM engine_flow030_clock_events)",
                     "human.readback"),
                    ("UPDATE engine_flow030_clock SET observed_ms=X'FF'",
                     "human.readback"),
                    ("UPDATE engine_flow030_clock_works SET retired='invalid'",
                     "human.readback"),
                ].into_iter().enumerate() {
                    let copy = f.data.join(format!("wrong-replay-{index}.sqlite"));
                    std::fs::copy(f.data.join("engine.sqlite"), &copy).unwrap();
                    let pool = crate::sqlite::open_file(&copy).await.unwrap();
                    let mut tx = pool.begin().await.unwrap();
                    let edits_ticket = mutation.starts_with("UPDATE engine_flow030_clock_events");
                    if edits_ticket {
                        sqlx::query("DROP TRIGGER engine_flow030_clock_ticket_immutable")
                            .execute(&mut *tx)
                            .await
                            .unwrap();
                    }
                    let changed = sqlx::query(mutation)
                        .execute(&mut *tx)
                        .await
                        .unwrap()
                        .rows_affected();
                    assert_eq!(changed, 1);
                    if edits_ticket {
                        sqlx::query(
                            "CREATE TRIGGER engine_flow030_clock_ticket_immutable BEFORE UPDATE OF ticket_json ON engine_flow030_clock_events
                             BEGIN SELECT RAISE(ABORT,'immutable clock ticket'); END",
                        ).execute(&mut *tx).await.unwrap();
                    }
                    tx.commit().await.unwrap();
                    pool.close().await;
                    let replay = persistence::replay_verify030::verify_path030(
                        &copy,
                        &query.system_start_id,
                        &page.flow_invocation_id,
                    )
                    .await;
                    assert_eq!(replay.divergence.unwrap().field, expected, "{mutation}");
                }
            }
        }
    }

    #[tokio::test]
    async fn dropping_host_keeps_database_owned_until_the_supervisor_finishes() {
        let f = Fixture::new(&WAIT.replace("86400000", "20"));
        let host = f.open().await.unwrap();
        let pass = host
            .engine
            .flow030()
            .install_operator_test_hook("supervisor.pass");
        let started = host.start("start".into(), entry(), false).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), pass.reached())
            .await
            .unwrap();
        drop(host);
        let lock = File::options()
            .read(true)
            .write(true)
            .open(f.data.join("engine.lock"))
            .unwrap();
        assert!(matches!(
            lock.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        pass.release();
        let reopened = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                match f.open().await {
                    Ok(host) => return host,
                    Err(error) if error.code == "RUNTIME_UNAVAILABLE" => {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("reopen: {error:?}"),
                }
            }
        })
        .await
        .unwrap();
        let runs = reopened.runs().await.unwrap();
        assert_eq!(runs[0].receipt, started.receipt);
        assert!(!runs[0].interrupted);
        reopened.drain_on_disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn close_releases_database_ownership_with_a_duplicated_descriptor() {
        let f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        // Duplicated descriptors share an open file description on Unix.
        // A child can briefly keep one between fork and exec.
        let duplicate = host
            .policies
            .0
            .read()
            .await
            .database_lock
            .lock()
            .unwrap()
            .0
            .as_ref()
            .unwrap()
            .try_clone()
            .unwrap();
        assert_eq!(f.open().await.err().unwrap().code, "RUNTIME_UNAVAILABLE");
        assert!(host.close().await.is_err());
        assert_eq!(f.open().await.err().unwrap().code, "RUNTIME_UNAVAILABLE");
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
        let reopened = f.open().await.unwrap();
        host.close().await.unwrap();
        assert_eq!(f.open().await.err().unwrap().code, "RUNTIME_UNAVAILABLE");
        drop(duplicate);
        reopened.shutdown(&[]).await.unwrap();
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn previous_start_receipt_is_bound_to_the_original_workspace() {
        let mut f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        let started = host.start("start".into(), entry(), false).await.unwrap();
        host.drain_on_disconnect().await.unwrap();
        f.workspace = f._temp.path().join("other-workspace");
        std::fs::create_dir(&f.workspace).unwrap();
        let reopened = f.open().await.unwrap();
        let error = reopened
            .start("start".into(), entry(), false)
            .await
            .unwrap_err();
        assert_eq!(error.code, "CAPTURE_CHANGED");
        assert_eq!(reopened.runs().await.unwrap()[0].receipt, started.receipt);
        assert!(reopened.active_runs().await.unwrap().is_empty());
        reopened.drain_on_disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn restart_marks_unfinished_run_interrupted_without_adoption() {
        const CHILD: &str = "ARGENTIC_SYNTHETIC_CRASH_ROOT";
        if let Some(root) = std::env::var_os(CHILD) {
            let root = PathBuf::from(root);
            let bytes = std::fs::read(root.join("policy.json")).unwrap();
            let host = Host::open_with_options(HostOptions {
                data: &root.join("data"),
                workspace: &root.join("workspace"),
                source: &root.join("source.json"),
                policy: &root.join("policy.json"),
                approved_sha256: &digest(bytes),
            })
            .await
            .unwrap();
            host.start("before-crash".into(), entry(), false)
                .await
                .unwrap();
            std::process::exit(0);
        }
        for contract in ["agsdl-0.3.0", argentic_core::AGSDL_040] {
            let f = Fixture::new(&WAIT.replace("agsdl-0.3.0", contract));
            let child = tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "standalone::tests::restart_marks_unfinished_run_interrupted_without_adoption",
                    "--nocapture",
                ])
                .env(CHILD, f._temp.path())
                .output()
                .await
                .unwrap();
            assert!(
                child.status.success(),
                "{}",
                String::from_utf8_lossy(&child.stderr)
            );
            let host = f.open().await.unwrap();
            let runs = host.runs().await.unwrap();
            assert_eq!(runs.len(), 1);
            assert!(runs[0].interrupted);
            let page = host
                .projection(
                    api::RuntimeProjectionQuery030 {
                        system_start_id: runs[0].receipt.identity.system_start_id.as_str().into(),
                        source: host.source().await,
                        snapshot_id: None,
                    },
                    None,
                )
                .await
                .unwrap();
            assert_eq!(page.verdict.as_deref(), Some("interrupted"));
            assert!(host.active_runs().await.unwrap().is_empty());
            assert_eq!(
                host.start("before-crash".into(), entry(), false)
                    .await
                    .unwrap()
                    .receipt,
                runs[0].receipt
            );
            assert_eq!(
                host.start("before-crash".into(), None, false)
                    .await
                    .unwrap_err()
                    .code,
                "CORRELATION"
            );
            assert!(host.active_runs().await.unwrap().is_empty());
            assert_eq!(host.runs().await.unwrap().len(), 1);
            host.shutdown(&[]).await.unwrap();
            host.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn failed_retirement_keeps_host_inspectable_but_cannot_close_or_restart() {
        let f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        let started = host.start("start".into(), entry(), false).await.unwrap();
        let human_scope = persistence::public030::HumanScope030 {
            system_start_id: started.receipt.identity.system_start_id.clone(),
            source: started.capture.source.clone(),
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if !host
                    .humans(human_scope.clone(), None)
                    .await
                    .unwrap()
                    .requests
                    .is_empty()
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        sqlx::query("CREATE TRIGGER reject_standalone_stop BEFORE INSERT ON engine_flow030_events WHEN NEW.event_id LIKE 'system-stop:retire:%' BEGIN SELECT RAISE(ABORT, 'synthetic storage failure'); END")
            .execute(&host.pool).await.unwrap();
        let active = host.active_runs().await.unwrap();
        assert!(host.shutdown(&active).await.is_err());
        assert!(host.shutdown_started());
        assert!(host.close().await.is_err());
        assert_eq!(host.runs().await.unwrap().len(), 1);
        assert_eq!(
            host.start("new".into(), entry(), false)
                .await
                .err()
                .unwrap()
                .code,
            "SHUTDOWN_PENDING"
        );
        sqlx::query("DROP TRIGGER reject_standalone_stop")
            .execute(&host.pool)
            .await
            .unwrap();
        host.shutdown(&active).await.unwrap();
        host.close().await.unwrap();
    }
    #[tokio::test]
    async fn combined_policy_lease_completes_with_a_queued_writer() {
        let f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        let store = &host.policies.0;
        let project = store.read().await.policy.owner.project_id.clone();
        let initial = store.write().await;
        let mut admission = std::pin::pin!(host.context.lock_ceiling_and_project(&project));
        assert!(futures::poll!(&mut admission).is_pending());
        let mut update = std::pin::pin!(store.write());
        assert!(futures::poll!(&mut update).is_pending());
        drop(initial);

        // The admission's first read is ahead of the writer. Any second
        // read on this lock would queue behind it and stall the admission.
        let (ceiling, project) = match futures::poll!(&mut admission) {
            std::task::Poll::Ready(result) => result.unwrap(),
            std::task::Poll::Pending => panic!("admission blocked behind the queued writer"),
        };
        assert!(futures::poll!(&mut update).is_pending());
        drop(ceiling);
        assert!(futures::poll!(&mut update).is_pending());
        drop(project);
        assert!(futures::poll!(&mut update).is_ready());
        host.shutdown(&[]).await.unwrap();
        host.close().await.unwrap();
    }

    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    #[tokio::test]
    async fn current_action_policy_retains_real_input_guard_and_refuses_foreign_capture() {
        let f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        let started = host.start("start".into(), entry(), false).await.unwrap();
        let file = f.workspace.join("existing.txt");
        std::fs::write(&file, "before").unwrap();
        let payload = json!({"nativeRequest":{"params":{"command":"printf after > existing.txt","additionalPermissions":{"fileSystem":{"write":[file]}}}}});
        let lease = host
            .policies
            .lock_current(&started.capture, &payload)
            .await
            .unwrap();
        assert!(lease.allows());
        assert!(host.policies.0.try_write().is_err());
        drop(lease);
        assert!(host.policies.0.try_write().is_ok());
        let mut outside = payload.clone();
        outside["nativeRequest"]["params"]["additionalPermissions"]["fileSystem"]["write"] =
            json!([f._temp.path().join("outside.txt")]);
        assert!(!host
            .policies
            .lock_current(&started.capture, &outside)
            .await
            .unwrap()
            .allows());
        let mut foreign = started.capture.clone();
        foreign.source.owner.project_id = "foreign".into();
        assert!(host
            .policies
            .lock_current(&foreign, &payload)
            .await
            .is_err());
        let active = host.active_runs().await.unwrap();
        host.shutdown(&active).await.unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn standalone_retry_retains_stop_and_requires_consent() {
        let f = Fixture::new(WAIT);
        let host = f.open().await.unwrap();
        host.start("start".into(), entry(), false).await.unwrap();
        assert_eq!(
            host.shutdown(&[]).await.unwrap_err().code,
            "SHUTDOWN_ACTIVITY_CHANGED"
        );
        assert!(!host.shutdown_started());
        let approved = host.active_runs().await.unwrap();
        host.shutdown(&approved).await.unwrap();
        assert!(host.shutdown_started());
        host.shutdown(&approved).await.unwrap();
        host.close().await.unwrap();
    }
}
