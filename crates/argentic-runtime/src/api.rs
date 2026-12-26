//! Host operations over one engine. Ownership, leases and registries stay private.
#![deny(missing_docs)]

mod call_recovery;
mod compilation;
mod error;
mod human;

pub use crate::persistence::dto::{EngineEntry, EngineSourceOwner, EngineSourceRevision};
use crate::{
    agsdl_host::{HostStartLease, HostState},
    agsdl_host_flow030 as flow,
    host::HostContext,
    persistence::{
        self, dto::*, failure, flow030::FlowIdentity030, start030::StartCapture030, Result,
    },
};
pub use compilation::*;
pub use error::HostErrorCode;
pub use human::*;
use serde_json::Value;
use sqlx::{SqliteConnection, SqlitePool};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub use crate::agsdl_host_codex::CodexStatus;
pub use crate::agsdl_host_flow030::operator030::{OperatorAction, OperatorRequest};
pub use crate::agsdl_host_flow030::{DeliveryReceipt030, DeliveryRequest030};
pub use crate::agsdl_host_human030::HumanAnswer030;
pub use crate::agsdl_host_projection030::{
    OperatorWorkState, RuntimeProjectionContinuation030, RuntimeProjectionItem030,
    RuntimeProjectionPage030, RuntimeProjectionQuery030, RuntimeProjectionScope030,
};
pub use crate::agsdl_host_stop030::resolution::StopResolution;
pub use crate::tasks::StreamTasks;

/// JSON carried as text by the native capture or stdio protocol.
///
/// This type preserves the input bytes. Use [Self::fragment] for syntax-checked
/// access to exact number lexemes and object member names.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(transparent)]
pub struct JsonText(String);

impl JsonText {
    /// Borrow the original text, including whitespace and number lexemes.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Validate the text as JSON and borrow its exact fragment.
    pub fn fragment(&self) -> serde_json::Result<argentic_core::durable_json::JsonFragment<'_>> {
        argentic_core::durable_json::at_path(&self.0, &[])?
            .ok_or_else(|| serde::de::Error::custom("Missing JSON fragment"))
    }

    /// Return the original text without parsing or rewriting it.
    pub fn into_string(self) -> String {
        self.0
    }
}
impl From<String> for JsonText {
    fn from(text: String) -> Self {
        Self(text)
    }
}
impl From<&str> for JsonText {
    fn from(text: &str) -> Self {
        Self(text.into())
    }
}

/// Durable identity of a human submission.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(deny_unknown_fields)]
pub struct HumanSubmissionReceipt {
    /// Opaque receipt identifier.
    pub receipt: String,
}
/// Holds the original native lifecycle lease and, for Start, admission guard.
/// Its constructor cannot install or adopt an existing run.
pub struct StartSession<'a> {
    engine: &'a HostState,
    lease: HostStartLease,
    _start: Option<tokio::sync::RwLockReadGuard<'a, ()>>,
}
impl HostState {
    /// Acquire a live generation lease and hold Start admission open.
    pub async fn begin_start(&self) -> Result<StartSession<'_>> {
        let gate = self.flow030().start_admission_guard().await;
        let lease = self.start_lease().await?;
        self.flow030().ensure_accepting_starts()?;
        Ok(StartSession {
            engine: self,
            lease,
            _start: Some(gate),
        })
    }
    /// Acquire a generation lease for inspecting an existing Start.
    pub async fn inspect_start_session(&self) -> Result<StartSession<'_>> {
        Ok(StartSession {
            engine: self,
            lease: self.start_lease().await?,
            _start: None,
        })
    }
    /// Compile under the default native harness registry.
    pub async fn compile_document(
        &self,
        source: EngineSourceRevision,
        authored: String,
        registry: &CompileRegistry,
    ) -> Result<Compilation> {
        self.compile_document_json(source, authored, serde_json::to_string(registry)?)
            .await
    }

    /// Compile with a caller-provided registry and optional entry or delivery checks.
    pub async fn compile_document_with_harnesses(
        &self,
        source: EngineSourceRevision,
        authored: String,
        registry: &CompileRegistry,
        checks: &CompileChecks,
        harnesses: &crate::harness::HarnessRegistry030,
    ) -> Result<Compilation> {
        #[derive(serde::Serialize)]
        struct CheckedRegistry<'a> {
            #[serde(flatten)]
            registry: &'a CompileRegistry,
            #[serde(flatten)]
            checks: &'a CompileChecks,
        }
        let registry = serde_json::to_string(&CheckedRegistry { registry, checks })?;
        self.compile_document_json_with_harnesses(source, authored, registry, harnesses)
            .await
    }

    /// Compile an already-encoded registry without rewriting its input bytes.
    pub async fn compile_document_json(
        &self,
        source: EngineSourceRevision,
        authored: String,
        registry: String,
    ) -> Result<Compilation> {
        let result = self
            .compile(
                source,
                authored,
                registry,
                argentic_core::calculation::default_available_harnesses(),
            )
            .await?;
        compilation(result)
    }

    /// Compile an already-encoded registry with the caller's registered native harnesses.
    pub async fn compile_document_json_with_harnesses(
        &self,
        source: EngineSourceRevision,
        authored: String,
        registry: String,
        harnesses: &crate::harness::HarnessRegistry030,
    ) -> Result<Compilation> {
        let result = self
            .compile(source, authored, registry, harnesses.available())
            .await?;
        compilation(result)
    }
    /// Request a correlated Stop and return its public retirement state.
    pub async fn request_stop(
        &self,
        pool: &SqlitePool,
        tasks: &StreamTasks,
        request: &EngineStopRequest,
    ) -> Result<persistence::public::PublicStopState> {
        let stops = self.flow030();
        stops
            .supervisors
            .check_argentic_stop(&request.system_start_id)?;
        if !stops.supervisors.is_registered(&request.system_start_id)? {
            crate::agsdl_host_stop030::require_unquarantined(pool, &request.system_start_id)
                .await?;
            let generation = self.native_generation()?;
            if let Some(receipt) = flow::read_retained_stop(pool, request, &generation).await? {
                if matches!(
                    receipt,
                    persistence::public::PublicStopState::Uncertain { .. }
                ) {
                    crate::agsdl_host_stop030::recover_stop030(
                        self,
                        pool,
                        &request.system_start_id,
                    )
                    .await?;
                    crate::agsdl_host_stop030::require_unquarantined(
                        pool,
                        &request.system_start_id,
                    )
                    .await?;
                    return flow::read_retained_stop(pool, request, &generation)
                        .await
                        .map(|latest| latest.unwrap_or(receipt));
                }
                return Ok(receipt);
            }
        }
        let result =
            crate::agsdl_host_stop030::request(self.flow030(), pool, tasks, request).await?;
        let asynchronous: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM engine_flow030_runs WHERE system_id=?
             AND json_extract(plan_json,'$.versions.contract') IN (SELECT value FROM json_each(?)))",
        )
        .bind(&request.system_start_id)
        .bind(crate::engine::flow::flow040_contracts_json()?)
        .fetch_one(pool)
        .await?;
        if !asynchronous
            && matches!(
                result,
                persistence::public::PublicStopState::Requested { .. }
            )
        {
            self.flow030()
                .supervisors
                .wait(&request.system_start_id)
                .await?;
        }
        Ok(result)
    }
    /// Reconcile Stops after fencing a previous process under exclusive ownership.
    pub async fn recover_pending_stops(&self, pool: &SqlitePool) -> Result<()> {
        flow::recover_pending_stops030(self, pool).await
    }

    /// Record a trusted operator's disposition of a previous host's unresolved Stop.
    pub async fn resolve_stop(
        &self,
        pool: &SqlitePool,
        resolution: StopResolution,
    ) -> Result<StopResolution> {
        crate::agsdl_host_stop030::resolution::resolve(
            self,
            pool,
            &self.native_generation()?,
            resolution,
        )
        .await
    }

    /// Wake and join the supervisor for a previously requested Stop.
    pub async fn ensure_stop(
        &self,
        pool: &SqlitePool,
        tasks: &StreamTasks,
        system: &str,
    ) -> Result<persistence::public::PublicStopState> {
        self.flow030().supervisors.check_argentic_stop(system)?;
        let generation = self.native_generation()?;
        let result =
            crate::agsdl_host_stop030::ensure(self.flow030(), pool, tasks, system, &generation)
                .await?;
        if matches!(
            result,
            persistence::public::PublicStopState::Uncertain { .. }
        ) {
            crate::agsdl_host_stop030::recover_stop030(self, pool, system).await?;
            return crate::agsdl_host_stop030::ensure(
                self.flow030(),
                pool,
                tasks,
                system,
                &generation,
            )
            .await;
        }
        if self.flow030().supervisors.has_task(system)?
            && matches!(
                result,
                persistence::public::PublicStopState::Requested { .. }
            )
        {
            self.flow030().supervisors.wake(system);
            self.flow030().supervisors.wait(system).await?;
        }
        Ok(result)
    }
    /// Read a page of retained reducer state using its authenticated scope.
    pub async fn runtime_projection(
        &self,
        pool: &SqlitePool,
        query: RuntimeProjectionQuery030,
        continuation: Option<RuntimeProjectionContinuation030>,
    ) -> Result<RuntimeProjectionPage030> {
        crate::agsdl_host_projection030::read(self, pool, query, continuation).await
    }
    /// Inspect the private MCP journal for one call in an exact retained run.
    pub async fn private_mcp_status(
        &self,
        pool: &SqlitePool,
        scope: &crate::engine::projection::RuntimeProjectionScope030,
        call_id: &str,
    ) -> Result<Option<crate::host::McpPrivateStatus>> {
        let row: Option<(String, bool, Option<String>, String)> = sqlx::query_as(
            "SELECT p.prompt_state,p.intent_ms IS NOT NULL,p.result,r.source_json
             FROM engine_flow030_private_mcp p JOIN engine_flow030_calls c ON p.call_id=c.call_id
             JOIN engine_flow030_runs r ON r.system_id=c.system_id AND r.invocation_id=c.invocation_id
             WHERE c.call_id=? AND c.system_id=? AND r.snapshot_id=?",
        )
        .bind(call_id)
        .bind(&scope.system_start_id)
        .bind(&scope.snapshot_id)
        .fetch_optional(pool)
        .await
        ?;
        let Some((prompt_state, may_have_dispatched, outcome, source)) = row else {
            return Ok(None);
        };
        let source: crate::persistence::dto::EngineSourceRevision = serde_json::from_str(&source)?;
        Ok(
            (source == scope.source).then_some(crate::host::McpPrivateStatus {
                prompt_state,
                may_have_dispatched,
                outcome,
            }),
        )
    }

    /// Commit a live operator transition and wake the run supervisor.
    pub async fn control_run(
        &self,
        pool: &SqlitePool,
        request: OperatorRequest,
    ) -> Result<persistence::flow030::FlowReceipt030> {
        flow::operator030::control(self, pool, request).await
    }
    /// Commit an external message delivery under the retained run scope.
    pub async fn deliver_message(
        &self,
        pool: &SqlitePool,
        request: DeliveryRequest030,
    ) -> Result<DeliveryReceipt030> {
        flow::deliver030(self, pool, request).await
    }
    /// Read a page of attested human requests for a captured run.
    pub async fn human_page(
        &self,
        pool: &SqlitePool,
        scope: persistence::public030::HumanScope030,
        continuation: Option<persistence::public030::HumanContinuation030>,
    ) -> Result<persistence::public030::HumanPage030> {
        crate::agsdl_host_human_projection030::read(self, pool, scope, continuation).await
    }
    /// Submit a correlated answer from a person and return its durable receipt.
    pub async fn submit_person(
        &self,
        pool: &SqlitePool,
        input: HumanSubmission,
    ) -> Result<HumanSubmissionReceipt> {
        let answer_key = match &input.answer_id {
            Some(id) => {
                persistence::opaque(id).map_err(|_| {
                    persistence::failure("INVALID_ANSWER_ID", "answerId", "Invalid answerId")
                })?;
                let key = crate::engine::human::HumanAnswerKey {
                    id: id.clone(),
                    payload_sha256: flow::digest(&input)?,
                };
                if let Some(receipt) = key.read_receipt(pool, &input.scope.system_start_id).await? {
                    return Ok(HumanSubmissionReceipt { receipt });
                }
                Some(key)
            }
            None => None,
        };
        let owner = {
            let lease = self.start_lease().await?;
            lease.owner(&input.scope.system_start_id)?
        };
        let inspection = flow::inspect_run(self.flow030(), self, pool, &owner).await?;
        if input.scope.source != inspection.capture.source {
            return Err(crate::persistence::failure(
                "CORRELATION",
                "humanClock",
                "Public scope differs",
            ));
        }
        let broker = self
            .flow030()
            .humans
            .broker(self, pool, &inspection.capture.identity)
            .await?;
        let _operation = broker.operation.lock().await;
        if let Some(key) = &answer_key {
            if let Some(receipt) = key.read_receipt(pool, &input.scope.system_start_id).await? {
                return Ok(HumanSubmissionReceipt { receipt });
            }
        }
        let receipt = broker
            .submit(
                self,
                crate::agsdl_host_human030::HumanSubmission030 {
                    scope: input.scope,
                    request_id: input.request_id,
                    expected_revision: input.expected_revision,
                    answer: input.answer,
                    key: answer_key,
                },
                crate::agsdl_host_human030::HumanOrigin030::Person,
            )
            .await?;
        broker.pump(self, &CancellationToken::new()).await?;
        self.flow030().supervisors.wake(&owner.system_start_id);
        Ok(HumanSubmissionReceipt { receipt })
    }
}
fn compilation(result: crate::engine::compiler::CompileReceipt) -> Result<Compilation> {
    let mut encoded = argentic_core::durable_json::value(&result.result_json)?;
    // The raw compiler entry point can echo arbitrary ticket data. Keep those
    // values out of Serde's Value visitor, which interprets reserved map keys.
    let delivery_input = encoded
        .pointer_mut("/deliveryValidation/input")
        .map(Value::take);
    let call_input = encoded
        .pointer_mut("/callValidation/input")
        .map(Value::take);
    let mut report: CompileReport = serde_json::from_value(encoded)?;
    if let (Some(validation), Some(input)) = (&mut report.delivery_validation, delivery_input) {
        validation.input = input;
    }
    if let (Some(validation), Some(input)) = (&mut report.call_validation, call_input) {
        validation.input = input;
    }
    Ok(Compilation {
        generation: result.generation,
        report,
    })
}

/// A person's answer to an attested, versioned human request.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HumanSubmission {
    /// Run and source identity of the human request.
    pub scope: persistence::public030::HumanScope030,
    /// Identity of the attested human request.
    pub request_id: String,
    /// Revision originally read by the caller.
    pub expected_revision: String,
    /// Optional idempotency key scoped to this run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_id: Option<String>,
    /// Answer supplied by the person.
    pub answer: HumanAnswer030,
}
impl StartSession<'_> {
    /// Return the opaque engine generation held by this session.
    pub fn generation(&self) -> &str {
        self.lease.generation()
    }
    /// Check that this session still owns its native generation.
    pub fn ensure_live(&self) -> Result<()> {
        self.lease.ensure_live()
    }
    /// Check for conflicting Start admission or unresolved commit state.
    pub fn require_clear(&self, request: &EngineStartRequest) -> Result<()> {
        self.lease.ensure_live()?;
        self.engine.flow030().require_start_clear(request)
    }
    /// Serialize native admission while checking and committing ownership.
    pub async fn lock_admission(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.engine.admission_lock().lock_owned().await
    }
    /// Reserve the native run identity and optional supervisor before committing.
    pub fn begin_commit(
        &self,
        request: &EngineStartRequest,
        identity: &FlowIdentity030,
        reserve_supervisor: bool,
    ) -> Result<()> {
        self.engine.flow030().retain_start_before_commit(
            self.engine,
            &self.lease,
            request,
            identity,
            reserve_supervisor,
        )
    }
    /// Acknowledge the native commit for this exact request and identity.
    pub fn commit_acknowledged(&self, request: &EngineStartRequest, identity: &FlowIdentity030) {
        self.engine.flow030().acknowledge(request, identity)
    }
    /// Verify the native owner or creating capture inside the caller’s transaction.
    pub async fn check_owner_tx(
        &self,
        db: &mut SqliteConnection,
        id: &FlowIdentity030,
        creating: Option<&StartCapture030>,
    ) -> std::result::Result<(), persistence::flow_store030::StoreError030> {
        flow::check_owner(db, &self.lease, id, creating)
            .await
            .map(|_| ())
    }
    /// Attach the current native generation to the new capture in the transaction.
    pub async fn bind_capture_tx(
        &self,
        db: &mut SqliteConnection,
        capture: &StartCapture030,
    ) -> Result<()> {
        self.lease.ensure_live()?;
        sqlx::query("INSERT INTO engine_flow030_owners(system_id,invocation_id,snapshot_id,capture_epoch,owner_epoch,generation,status,capture_sha256) VALUES(?,?,?,?,'0',?,'live',?)")
            .bind(&capture.identity.system_start_id).bind(&capture.identity.flow_invocation_id).bind(&capture.identity.snapshot_id).bind(&capture.identity.epoch)
            .bind(self.lease.generation()).bind(flow::digest(capture)?).execute(db).await?;
        Ok(())
    }
    /// Report an attachment failure to the reserved supervisor.
    pub fn fail_reservation(&self, system: &str, error: EngineFailure) {
        self.engine.flow030().fail_start_reservation(system, error)
    }
    /// Fence a retained run that could not attach to its native owner.
    pub async fn interrupt_run(&self, pool: &SqlitePool, system: &str) -> Result<()> {
        flow::interrupt_run030(pool, system, false).await
    }
}
/// Prepare the runtime publication journal and fence previous owners at startup.
/// Embedded hosts call this after their migrations and before admitting runs.
pub async fn interrupt_previous_runs(pool: &SqlitePool) -> Result<()> {
    crate::sqlite::prepare_argentic_journals(pool).await?;
    flow::interrupt_previous_runs030(pool).await
}

/// Native adapter identifier used in captured Codex observations.
pub const CODEX_ADAPTER: &str = crate::agsdl_host_codex::ADAPTER;
#[derive(Clone)]
/// Identity and digest of an observed native Codex profile.
pub struct ObservedProfile {
    /// Opaque digest of the observed profile.
    pub digest: String,
    identity: String,
}
impl ObservedProfile {
    /// Return the opaque identity of the observed profile.
    pub fn identity(&self) -> String {
        self.identity.clone()
    }
}
#[derive(Clone)]
/// Screened Codex catalogue and correlation metadata.
pub struct CodexObservation {
    /// Profile from which the catalogue was observed.
    pub profile: ObservedProfile,
    /// Version reported by the running Codex executable.
    pub version: String,
    /// Models and effort levels exposed by that profile.
    pub models: Vec<HarnessModel>,
    /// Screened correlation digest of the observed account.
    pub account_digest: String,
}
impl TryFrom<crate::agsdl_host_codex::CodexObservation030> for CodexObservation {
    type Error = EngineFailure;

    fn try_from(value: crate::agsdl_host_codex::CodexObservation030) -> Result<Self> {
        Ok(Self {
            profile: ObservedProfile {
                identity: value.profile.identity(),
                digest: value.profile.digest,
            },
            version: value.version,
            models: value
                .models
                .into_iter()
                .map(serde_json::from_value)
                .collect::<serde_json::Result<_>>()?,
            account_digest: value.account_digest,
        })
    }
}
/// Check the availability of the configured private Codex profile.
pub async fn codex_status(context: &HostContext) -> CodexStatus {
    crate::agsdl_host_codex::profile_status(context).await
}
/// Observe the private Codex catalogue for an authenticated native scope.
pub async fn observe_codex(
    context: &HostContext,
    scope: &Value,
    read_only: bool,
) -> Result<Option<CodexObservation>> {
    crate::agsdl_host_codex::observe_catalogue030(context, scope, read_only)
        .await?
        .map(TryInto::try_into)
        .transpose()
}
/// Check whether a version is qualified for the native adapter.
pub fn qualified_codex_version(version: &str) -> bool {
    crate::agsdl_host_codex::qualified_version030(version)
}
/// Return the exact edition-specific Codex module declaration.
pub fn codex_module() -> JsonText {
    crate::agsdl_host_codex030::approvals::module030().into()
}
/// Validate edition-specific authored fields for Codex admission.
pub fn validate_codex_document(document: &Value) -> Result<()> {
    crate::agsdl_host_codex030::admission::validate_codex_document030(document)
}
/// Validate an authored permission node and report its JSON pointer.
pub fn validate_codex_permissions(value: &Value, pointer: &str) -> Result<()> {
    crate::agsdl_host_codex030::admission::codex_permissions030(value, pointer)
}
/// Determine whether the approved effective policy requires native read-only mode.
pub fn codex_read_only(policy: &crate::permissions::EffectivePolicy) -> Result<bool> {
    crate::agsdl_host_codex030::admission::codex_read_only030(policy)
}
/// Check local skill folders referenced by an authored document.
pub fn qualify_skill_folders(document: &Value, root: &std::path::Path) -> Result<()> {
    crate::agsdl_host_content030::qualify_skill_folders(document, root, None)
}
/// Iterate authored flow and composition steps with their JSON pointers.
pub fn declared_steps(document: &Value) -> impl Iterator<Item = (String, &Value)> {
    crate::agsdl_host_qualification030::declared_steps030(document)
}
pub use crate::agsdl_host_qualification030::{
    Diagnostic, McpServerQualification, ProductQualification,
};

/// Checks native product capabilities for an assembled AgSDL document. Supply
/// the approved host ceiling to match Codex equipment admission. With no ceiling
/// the report uses the agents' requested permissions alone.
/// Linux local MCP qualification probes Bubblewrap synchronously. Async callers
/// should run qualification on a blocking worker.
pub fn qualify_product(
    document: &Value,
    compiled: Option<&str>,
    host_permissions: Option<&crate::permissions::RequestedPermissions>,
) -> Result<ProductQualification> {
    qualify_product_with_harnesses(
        document,
        compiled,
        host_permissions,
        &crate::harness::HarnessRegistry030::with_codex(),
    )
}

/// Check an authored document against the supplied registered harnesses and policy ceiling.
/// Linux local MCP qualification probes Bubblewrap synchronously. Async
/// callers should run it on a blocking worker.
pub fn qualify_product_with_harnesses(
    document: &Value,
    compiled: Option<&str>,
    host_permissions: Option<&crate::permissions::RequestedPermissions>,
    harnesses: &crate::harness::HarnessRegistry030,
) -> Result<ProductQualification> {
    crate::agsdl_host_qualification030::qualify_product030(
        document,
        compiled,
        host_permissions,
        harnesses,
    )
}

/// Returns the first native product blocker under the authored permissions.
pub fn product_slice(authored: &str, compiled: Option<&str>) -> Option<Diagnostic> {
    crate::agsdl_host_qualification030::product_slice030(authored, compiled)
}

impl StartSession<'_> {
    /// Expectations are comparisons only. Native ownership and the committed
    /// capture are re-read before any supervisor is attached.
    pub async fn attach_committed_start(
        &self,
        pool: &SqlitePool,
        context: HostContext,
        tasks: StreamTasks,
        identity: &FlowIdentity030,
        expected_capture: &StartCapture030,
        current_policy: Arc<dyn crate::host::ActionPolicySource>,
    ) -> Result<()> {
        self.lease.ensure_live()?;
        let owner = self.lease.owner(&identity.system_start_id)?;
        let inspected = flow::inspect_run_with_lease(
            self.engine.flow030(),
            self.engine,
            pool,
            &owner,
            &self.lease,
        )
        .await?;
        if inspected.owner != owner
            || inspected.capture.identity != *identity
            || expected_capture.identity != *identity
            || serde_json::to_vec(&inspected.capture)? != serde_json::to_vec(expected_capture)?
        {
            return Err(failure(
                "CORRELATION",
                "capture",
                "Committed Start differs from its expected capture",
            ));
        }
        self.lease.ensure_live()?;
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        crate::engine::calls::executor::linux_command::check_start(&context, &inspected.capture)
            .await?;
        let executors = self.engine.prepare_executors030(
            pool,
            &context,
            &tasks,
            &owner,
            &inspected.capture,
            current_policy,
        )?;
        crate::agsdl_host_runtime030::spawn_supervisor030(
            self.engine.clone(),
            pool.clone(),
            context,
            tasks,
            owner,
            executors,
        )
    }
}

impl HostState {
    pub(crate) fn prepare_executors030(
        &self,
        pool: &SqlitePool,
        context: &HostContext,
        tasks: &StreamTasks,
        owner: &EngineOwner,
        capture: &StartCapture030,
        current_policy: Arc<dyn crate::host::ActionPolicySource>,
    ) -> Result<crate::agsdl_host_runtime030::Executors030> {
        let plan: persistence::flow030::FlowPlan030 =
            serde_json::from_str(&capture.compiled_plan_json)?;
        let document: Value = argentic_core::durable_json::value(&plan.document_json)?;
        let needs_clock = argentic_core::uses_040_flow(&plan.versions.contract)
            || plan.steps.iter().any(|step| {
                step.r#type == "approval" || step.r#type == "call" || step.timeout_ms_json.is_some()
            })
            || document["agents"].as_object().is_some_and(|agents| {
                agents
                    .values()
                    .any(|agent| agent.get("answerTimeoutMs").is_some())
            });
        let approvals = Arc::new(crate::agsdl_host_action_approval030::AgentActionHumans030 {
            host: self.clone(),
            pool: pool.clone(),
            policy: current_policy,
        });
        let mut agents = std::collections::BTreeMap::new();
        for agent in &plan.agents {
            let name = agent["agentName"].as_str().unwrap_or_default();
            let id = agent["harness"].as_str().unwrap_or_default();
            if agents.contains_key(id) {
                continue;
            }
            let adapter = context
                .harnesses()
                .get(id)
                .ok_or_else(|| crate::harness::missing_executor(name, id))?;
            let executor = adapter.executor(crate::harness::AgentExecutorContext030 {
                host: context,
                document: &document,
                approvals: approvals.clone(),
            })?;
            agents.insert(id.to_owned(), executor);
        }
        #[cfg(any(test, feature = "dev-support"))]
        if let Some(fixture) = self
            .flow030()
            .fixture_agents
            .lock()
            .expect("synthetic executor")
            .clone()
        {
            agents.insert("codex".into(), fixture);
        }
        Ok(crate::agsdl_host_runtime030::Executors030 {
            agents,
            calls: Some(Arc::new(
                crate::agsdl_host_call_executor030::CallExecutor030 {
                    config: context.clone(),
                    pool: pool.clone(),
                    tasks: tasks.clone(),
                    transport: Arc::new(
                        crate::agsdl_host_call_executor030::NativeCallTransport030 {
                            config: context.clone(),
                            humans: Some(Arc::new(
                                crate::agsdl_host_human_executor030::CallHumans030 {
                                    agent: None,
                                    app: self.clone(),
                                    pool: pool.clone(),
                                    identity: capture.identity.clone(),
                                },
                            )),
                        },
                    ),
                    owner: owner.clone(),
                },
            )),
            humans: Some(Arc::new(
                crate::agsdl_host_human_executor030::HumanExecutor030 {
                    pool: pool.clone(),
                    tasks: tasks.clone(),
                },
            )),
            clock: needs_clock.then(|| {
                Arc::new(crate::agsdl_host_human_executor030::HumanClockRuntime030 {
                    app: self.clone(),
                    pool: pool.clone(),
                    tasks: tasks.clone(),
                    identity: capture.identity.clone(),
                }) as Arc<dyn crate::agsdl_host_runtime030::RuntimeClock030>
            }),
        })
    }
}

/// Observe the version of an installed descriptive harness; never grants execution.
pub async fn observe_harness(name: &str) -> Option<HarnessCatalogue> {
    crate::agsdl_host_harness030::observe(name).await
}

/// Fixed descriptive metadata for the host capture regression. No executable,
/// provider credential, native owner or response authority is returned.
#[cfg(any(test, feature = "dev-support"))]
#[doc(hidden)]
pub fn synthetic_codex_observation() -> CodexObservation {
    CodexObservation {
        profile: ObservedProfile {
            identity: "synthetic-profile".into(),
            digest: "synthetic-profile".into(),
        },
        version: "0.167.0".into(),
        models: vec![HarnessModel {
            name: "fixture".into(),
            efforts: vec!["medium".into(), "high".into()],
            default_effort: Some("medium".into()),
            is_default: Some(true),
        }],
        account_digest: "synthetic-account".into(),
    }
}

/// Check every instantiated Linux command against a trusted prospective
/// Start capture and both locked policy projections before committing Start.
/// The embedding supplies leases for the capture's project and keeps their
/// guards through commit. This does not qualify MCP or probe the sandbox.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub fn qualify_linux_command_start(
    capture: &StartCapture030,
    host: &crate::host::HostPolicyLease,
    project: &crate::host::ProjectPolicyLease,
) -> Result<()> {
    crate::engine::calls::executor::linux_command::qualify(capture, host, project).map(|_| ())
}

/// Probe the Linux direct command transport before advertising `call.command`.
/// Runs a fixed read/write check in an empty temporary workspace. This does
/// not authorize a project or replace the checks performed at each launch.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub async fn qualify_linux_command() -> Result<()> {
    use crate::{
        agsdl_host_confinement::SandboxPolicy,
        engine::calls::native::{run_command, Control},
    };
    let unavailable = || {
        failure(
            "HOST_CAPABILITY",
            "call.command",
            "Linux command sandbox unavailable",
        )
    };
    let temp = tempfile::tempdir().map_err(|_| unavailable())?;
    let root = temp.path().canonicalize().map_err(|_| unavailable())?;
    let identity = crate::content_io::admitted::workspace_root_identity(&root)
        .map_err(|_| unavailable())?
        .observation_key()
        .ok_or_else(unavailable)?;
    for (script, read_only) in [
        ("printf ok > probe && cat probe", false),
        ("if touch unexpected; then exit 1; fi; cat probe", true),
    ] {
        let policy = SandboxPolicy::linux_call(
            "probe".into(),
            &root,
            &identity,
            read_only.then_some(script),
        )
        .map_err(|_| unavailable())?;
        let child = policy
            .spawn(
                std::path::Path::new("/bin/sh"),
                &["-c".into(), script.into()],
                &root,
                &std::collections::BTreeMap::from([("PATH".into(), "/usr/bin:/bin".into())]),
            )
            .map_err(|_| unavailable())?;
        let control = Control {
            stop: Default::default(),
            machine_timeout: Default::default(),
        };
        let (receipt, error, _) = run_command(
            child,
            &policy,
            &control,
            Some((1024, std::time::Duration::from_secs(5))),
        )
        .await;
        if error.is_some()
            || !receipt.is_some_and(|r| r.complete && r.exit_code_json == "0" && r.stdout == "ok")
        {
            return Err(unavailable());
        }
    }
    Ok(())
}
