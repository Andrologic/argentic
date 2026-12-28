//! Native 0.3 flow ownership and durable dispatch. None of these operations is IPC.
//! Callers obtain a native lifecycle lease before the shared admission gate.
use crate::engine::host::{HostStartLease, HostState};
use crate::engine::route::attestations::{AttestedRouteSource030, RouteSourceCommitMarker030};
use crate::engine::runtime::dispatch::JoinedOwnedAgent030;
use crate::persistence::{
    self as repository,
    dto::{EngineOwner, EngineStartRequest},
    failure,
    flow030::{
        DeliveryOccurrence030, FlowEffect030, FlowEffectKind030, FlowEvent030, FlowEventKind030,
        FlowIdentity030, FlowReceipt030, FlowState030, PrepareRef030, Producer030, WorkRef030,
    },
    flow_store030::{self, Apply030, DispatchView030, FlowView030, StoreError030},
    start030::StartCapture030,
    Result,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::OwnedMutexGuard;

/// Process-local exclusion for a Start whose COMMIT has not been acknowledged.
/// A missing response never authorizes a second physical effect.
#[derive(Default)]
pub(crate) struct FlowHost030 {
    #[cfg(any(test, feature = "dev-support"))]
    pub(crate) fixture_agents: Mutex<Option<Arc<dyn crate::engine::runtime::AgentExecutor030>>>,
    // Close only new system admission while existing owners finish native Stop.
    pub(crate) shutdown_started: std::sync::atomic::AtomicBool,
    pub(crate) start_admission: tokio::sync::RwLock<()>,
    delivery_backlog_limits: OnceLock<delivery::BacklogLimits>,
    pub(crate) supervisors: crate::engine::runtime::RuntimeRegistry030,
    pub(crate) argentic_reapers: tokio_util::task::TaskTracker,
    pub(crate) humans: crate::engine::human::HumanRuntime030,
    committing: Mutex<BTreeMap<String, StartCommit030>>,
    pub(crate) call_commits: crate::engine::calls::CallCommitFence030,
    event_committing: Mutex<BTreeMap<(String, String), EventCommit030>>,
    work_committing: Mutex<BTreeMap<(String, String), FlowWorkCommitMarker030>>,
    route_source_committing: Mutex<BTreeMap<(String, String), RouteSourceCommitMarker030>>,
    unadmitted: Mutex<BTreeMap<(String, String), Unadmitted030>>,
    controls: Mutex<BTreeMap<String, Arc<FlowControl030>>>,
    joined_diagnostics: Mutex<BTreeMap<(String, String, String), JoinedOwnedAgent030>>,
    #[cfg(test)]
    operator_test_hooks: Mutex<BTreeMap<&'static str, (usize, Arc<CommitTestHook030>)>>,
    #[cfg(test)]
    mcp_dispatch_gate: Mutex<std::sync::Weak<()>>,
    #[cfg(test)]
    stop_commit_hooks: Mutex<BTreeMap<String, Arc<CommitTestHook030>>>,
    #[cfg(test)]
    work_commit_hooks: Mutex<BTreeMap<(String, String), Arc<CommitTestHook030>>>,
    #[cfg(test)]
    handoff_commit_hooks: Mutex<BTreeMap<(String, String), Arc<CommitTestHook030>>>,
}

#[derive(Clone)]
pub(crate) struct EventCommit030 {
    pub(crate) event: FlowEvent030,
    // These writers hold admission through COMMIT, and their SQLite receipt
    // is sufficient to distinguish a committed input from a rolled-back one.
    rollback_readback: bool,
}

struct StartCommit030 {
    request: EngineStartRequest,
    identity: FlowIdentity030,
    retryable: bool,
}

/// Correlates an authenticated work decision's COMMIT, without authorizing any
/// effect. Only native persistence constructs it; it is never an IPC payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FlowWorkCommitMarker030 {
    identity: FlowIdentity030,
    event_id: String,
    ticket_sha256: String,
    decision_sha256: String,
}
#[cfg(test)]
impl FlowWorkCommitMarker030 {
    pub(crate) fn identity(&self) -> &FlowIdentity030 {
        &self.identity
    }
    pub(crate) fn event_id(&self) -> &str {
        &self.event_id
    }
    pub(crate) fn ticket_sha256(&self) -> &str {
        &self.ticket_sha256
    }
    pub(crate) fn decision_sha256(&self) -> &str {
        &self.decision_sha256
    }
}

#[cfg(test)]
pub(crate) struct TrackedMcpGate {
    _owner: Arc<()>,
    _guard: OwnedMutexGuard<()>,
}

#[cfg(test)]
impl FlowHost030 {
    // Tie the observation to the handoff guard's lifetime. Other holders of
    // the shared admission lock cannot satisfy the schedule assertion.
    pub(crate) fn track_mcp_gate(&self, guard: OwnedMutexGuard<()>) -> TrackedMcpGate {
        let owner = Arc::new(());
        *self.mcp_dispatch_gate.lock().unwrap() = Arc::downgrade(&owner);
        TrackedMcpGate {
            _guard: guard,
            _owner: owner,
        }
    }

    #[cfg(unix)]
    pub(crate) fn mcp_dispatch_holds_gate(&self) -> bool {
        self.mcp_dispatch_gate.lock().unwrap().upgrade().is_some()
    }

    pub(crate) fn install_operator_test_hook(&self, point: &'static str) -> Arc<CommitTestHook030> {
        self.install_nth_operator_test_hook(point, 1)
    }

    pub(crate) fn install_nth_operator_test_hook(
        &self,
        point: &'static str,
        occurrence: usize,
    ) -> Arc<CommitTestHook030> {
        assert!(occurrence > 0);
        let hook = Arc::new(CommitTestHook030::new());
        assert!(
            self.operator_test_hooks
                .lock()
                .unwrap()
                .insert(point, (occurrence, hook.clone()))
                .is_none(),
            "{point}"
        );
        hook
    }

    pub(crate) async fn operator_test_yield(&self, point: &'static str) -> bool {
        self.operator_test_yield_with(point, None).await
    }

    pub(crate) async fn operator_test_yield_with(
        &self,
        point: &'static str,
        payload: Option<serde_json::Value>,
    ) -> bool {
        let hook = {
            let mut hooks = self.operator_test_hooks.lock().unwrap();
            let Some((remaining, _)) = hooks.get_mut(point) else {
                return false;
            };
            *remaining -= 1;
            if *remaining != 0 {
                return false;
            }
            hooks.remove(point).map(|(_, hook)| hook)
        };
        let hook = hook.expect("reached hook");
        *hook.payload.lock().unwrap() = payload;
        hook.reached.add_permits(1);
        hook.proceed.acquire().await.unwrap().forget();
        #[cfg(unix)]
        {
            let after_release = hook.after_release.lock().unwrap().take();
            if let Some(after_release) = after_release {
                after_release();
            }
        }
        true
    }

    pub(crate) fn install_runtime_fixture_control(
        &self,
        host: &HostState,
        owner: EngineOwner,
        identity: FlowIdentity030,
    ) {
        self.controls.lock().unwrap().insert(
            identity.system_start_id.clone(),
            Arc::new(FlowControl030 {
                admission: host.run_admission_lock(&owner.system_start_id),
                owner,
                identity,
                generation: "generation".into(),
            }),
        );
    }
}

/// Native attribution for one claimed agent Start and its owned parent. It
/// carries no permission grant and cannot be reconstructed from wire JSON.
/// Only DispatchLease030 mints it from the authenticated durable effect.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FlowWorkAttempt030 {
    #[serde(skip)]
    pub(crate) journal: crate::engine::work::WorkJournalCache,
    identity: FlowIdentity030,
    owner: EngineOwner,
    generation: String,
    work: repository::dto::EngineWork,
    start_effect_id: String,
    agent: String,
    provider_attempt_id: String,
}
impl FlowWorkAttempt030 {
    /// Synthetic attribution for registry tests, never an admission or grant.
    #[cfg(any(test, feature = "dev-support"))]
    pub fn registry_fixture030(provider_attempt_id: &str) -> Self {
        Self {
            journal: Default::default(),
            identity: FlowIdentity030 {
                system_start_id: "registry-system".into(),
                flow_invocation_id: "registry-flow".into(),
                snapshot_id: "registry-snapshot".into(),
                epoch: "registry-capture".into(),
            },
            owner: EngineOwner {
                system_start_id: "registry-system".into(),
                owner_epoch: "registry-owner".into(),
            },
            generation: "registry-generation".into(),
            work: repository::dto::EngineWork {
                system_start_id: "registry-system".into(),
                flow_invocation_id: "registry-flow".into(),
                activation_id: "registry-work".into(),
                step: Some(vec!["work".into()]),
                agent_instance_id: Some("registry-instance".into()),
            },
            start_effect_id: "registry-start".into(),
            agent: "registry-agent".into(),
            provider_attempt_id: provider_attempt_id.into(),
        }
    }
    pub fn identity(&self) -> &FlowIdentity030 {
        &self.identity
    }
    pub fn owner(&self) -> &EngineOwner {
        &self.owner
    }
    pub fn generation(&self) -> &str {
        &self.generation
    }
    pub fn work(&self) -> &repository::dto::EngineWork {
        &self.work
    }
    pub fn start_effect_id(&self) -> &str {
        &self.start_effect_id
    }
    pub fn agent(&self) -> &str {
        &self.agent
    }
    pub fn provider_attempt_id(&self) -> &str {
        &self.provider_attempt_id
    }
}

/// Correlation for the native terminal ledger, never an authority to emit it.
pub(crate) fn work_terminal_event_id030(
    identity: &FlowIdentity030,
    protocol_event_id: &str,
) -> Result<String> {
    if protocol_event_id.is_empty() {
        return Err(refused());
    }
    Ok(format!(
        "work030:terminal:{:x}",
        Sha256::digest(serde_json::to_vec(&(identity, protocol_event_id))?)
    ))
}

/// Per-runtime, per-request interleaving, absent from production builds.
#[cfg(test)]
pub(crate) struct CommitTestHook030 {
    reached: tokio::sync::Semaphore,
    proceed: tokio::sync::Semaphore,
    payload: std::sync::Mutex<Option<serde_json::Value>>,
    #[cfg(unix)]
    after_release: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}
#[cfg(test)]
impl CommitTestHook030 {
    fn new() -> Self {
        Self {
            reached: tokio::sync::Semaphore::new(0),
            proceed: tokio::sync::Semaphore::new(0),
            payload: std::sync::Mutex::new(None),
            #[cfg(unix)]
            after_release: std::sync::Mutex::new(None),
        }
    }

    #[cfg(unix)]
    pub(crate) fn take_payload(&self) -> Option<serde_json::Value> {
        self.payload.lock().unwrap().take()
    }

    pub(crate) async fn reached(&self) {
        self.reached
            .acquire()
            .await
            .expect("test hook closed")
            .forget();
    }
    #[cfg(unix)]
    pub(crate) fn release_with(&self, after_release: impl FnOnce() + Send + 'static) {
        *self.after_release.lock().unwrap() = Some(Box::new(after_release));
        self.release();
    }

    pub(crate) fn release(&self) {
        self.proceed.add_permits(1);
    }
}

pub(crate) fn unavailable() -> repository::dto::EngineFailure {
    failure(
        "RUNTIME_UNAVAILABLE",
        "",
        "Native flow authority is unavailable",
    )
}
pub(crate) fn uncertain() -> repository::dto::EngineFailure {
    failure(
        "UNCERTAIN",
        "",
        "Native commit or handoff must be reconciled without replay",
    )
}
pub(crate) fn refused() -> repository::dto::EngineFailure {
    failure(
        "CORRELATION",
        "",
        "Native flow receipt does not match its capture",
    )
}
fn store_error(error: StoreError030) -> repository::dto::EngineFailure {
    match error {
        StoreError030::Sql(_error) => {
            #[cfg(test)]
            eprintln!("NATIVE SQLITE FLOW ERROR: {_error:?}");
            failure("STORAGE", "", "Native flow storage failed")
        }
        StoreError030::Authority => failure("AUTHORITY", "", "Native flow owner was revoked"),
        StoreError030::Blocked => failure("FLOW_BLOCKED", "", "Flow requires an explicit Stop"),
        StoreError030::NotClaimable => {
            failure("NOT_CLAIMABLE", "", "Native effect is no longer eligible")
        }
        _ => refused(),
    }
}
pub(crate) fn digest<T: serde::Serialize>(value: &T) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(value)?)))
}
impl FlowHost030 {
    #[cfg(test)]
    pub(crate) fn install_system_stop_commit_hook(
        &self,
        request_id: &str,
    ) -> Arc<CommitTestHook030> {
        let hook = Arc::new(CommitTestHook030::new());
        assert!(
            self.stop_commit_hooks
                .lock()
                .expect("test hook registry")
                .insert(request_id.into(), hook.clone())
                .is_none(),
            "duplicate test hook"
        );
        hook
    }
    #[cfg(test)]
    async fn pause_after_system_stop_commit(&self, request_id: &str) {
        let hook = self
            .stop_commit_hooks
            .lock()
            .expect("test hook registry")
            .remove(request_id);
        if let Some(hook) = hook {
            hook.reached.add_permits(1);
            hook.proceed
                .acquire()
                .await
                .expect("test hook closed")
                .forget();
        }
    }
    #[cfg(test)]
    pub(crate) fn install_work_commit_hook(
        &self,
        identity: &FlowIdentity030,
        event_id: &str,
    ) -> Arc<CommitTestHook030> {
        let hook = Arc::new(CommitTestHook030::new());
        assert!(
            self.work_commit_hooks
                .lock()
                .expect("test hook registry")
                .insert(
                    (identity.system_start_id.clone(), event_id.into()),
                    hook.clone()
                )
                .is_none(),
            "duplicate test hook"
        );
        hook
    }
    /// The persistence owner calls this after successful COMMIT, before ack.
    #[cfg(test)]
    pub(crate) async fn pause_after_work_commit(&self, marker: &FlowWorkCommitMarker030) {
        let hook = self
            .work_commit_hooks
            .lock()
            .expect("test hook registry")
            .remove(&(
                marker.identity.system_start_id.clone(),
                marker.event_id.clone(),
            ));
        if let Some(hook) = hook {
            hook.reached.add_permits(1);
            hook.proceed
                .acquire()
                .await
                .expect("test hook closed")
                .forget();
        }
    }
    /// Pause after the durable handoff commit and before the synchronous
    /// release/revocation boundary. No hook exists in production builds.
    #[cfg(test)]
    pub(crate) fn install_handoff_commit_hook(
        &self,
        identity: &FlowIdentity030,
        effect_id: &str,
    ) -> Arc<CommitTestHook030> {
        let hook = Arc::new(CommitTestHook030::new());
        assert!(
            self.handoff_commit_hooks
                .lock()
                .expect("test hook registry")
                .insert(
                    (identity.system_start_id.clone(), effect_id.into()),
                    hook.clone(),
                )
                .is_none(),
            "duplicate test hook"
        );
        hook
    }
    #[cfg(test)]
    async fn pause_after_handoff_commit(&self, effect: &FlowEffect030) {
        let hook = self
            .handoff_commit_hooks
            .lock()
            .expect("test hook registry")
            .remove(&(effect.identity.system_start_id.clone(), effect.id.clone()));
        if let Some(hook) = hook {
            hook.reached.add_permits(1);
            hook.proceed
                .acquire()
                .await
                .expect("test hook closed")
                .forget();
        }
    }
    pub(crate) fn available(&self, identity: &FlowIdentity030) -> Result<()> {
        self.available_except_route_source(identity, None)
    }
    /// A readback may inspect its own 037 marker, never another preparation or
    /// a Start, event or work commit. Mutation paths always use `available`.
    pub(crate) fn available_for_route_source_readback(
        &self,
        reference: &PrepareRef030,
    ) -> Result<()> {
        self.available_except_route_source(&reference.identity, Some(reference))
    }
    fn available_except_route_source(
        &self,
        identity: &FlowIdentity030,
        readback: Option<&PrepareRef030>,
    ) -> Result<()> {
        self.call_commits.require_clear(identity)?;
        let pending = self.committing.lock().map_err(|_| unavailable())?;
        if pending
            .values()
            .any(|start| start.identity.system_start_id == identity.system_start_id)
        {
            return Err(uncertain());
        }
        if self
            .event_committing
            .lock()
            .map_err(|_| unavailable())?
            .values()
            .any(|marker| marker.event.identity.system_start_id == identity.system_start_id)
        {
            return Err(uncertain());
        }
        if self
            .work_committing
            .lock()
            .map_err(|_| unavailable())?
            .values()
            .any(|marker| marker.identity.system_start_id == identity.system_start_id)
        {
            return Err(uncertain());
        }
        if self
            .route_source_committing
            .lock()
            .map_err(|_| unavailable())?
            .values()
            .any(|marker| {
                marker.identity().system_start_id == identity.system_start_id
                    && Some(marker.reference()) != readback
            })
        {
            return Err(uncertain());
        }
        Ok(())
    }
    /// Install under the common admission gate before submitting the source
    /// transaction's COMMIT. Dropping its future never releases this barrier.
    pub(crate) fn begin_route_source_commit(
        &self,
        source: &AttestedRouteSource030,
    ) -> Result<RouteSourceCommitMarker030> {
        let marker = source.commit_marker()?;
        self.available(marker.identity())?;
        let key = (
            marker.identity().system_start_id.clone(),
            marker.reference().prepare_id.clone(),
        );
        let mut pending = self
            .route_source_committing
            .lock()
            .map_err(|_| unavailable())?;
        if pending.contains_key(&key) {
            return Err(uncertain());
        }
        pending.insert(key, marker.clone());
        Ok(marker)
    }
    /// Observation only. A missing marker does not authorize a source write.
    pub(crate) fn pending_route_source_commit(
        &self,
        reference: &PrepareRef030,
    ) -> Result<Option<RouteSourceCommitMarker030>> {
        let pending = self
            .route_source_committing
            .lock()
            .map_err(|_| unavailable())?;
        match pending.get(&(
            reference.identity.system_start_id.clone(),
            reference.prepare_id.clone(),
        )) {
            Some(marker) if marker.reference() != reference => Err(refused()),
            marker => Ok(marker.cloned()),
        }
    }
    /// The native lifecycle owner calls this only after successful COMMIT or
    /// an exact source readback. Absence leaves the marker in place.
    pub(crate) fn acknowledge_route_source_commit(
        &self,
        marker: &RouteSourceCommitMarker030,
    ) -> Result<()> {
        let mut pending = self
            .route_source_committing
            .lock()
            .map_err(|_| unavailable())?;
        let key = (
            marker.identity().system_start_id.clone(),
            marker.reference().prepare_id.clone(),
        );
        match pending.get(&key) {
            Some(stored) if stored != marker => Err(refused()),
            _ => {
                pending.remove(&key);
                self.supervisors.wake(&marker.identity().system_start_id);
                Ok(())
            }
        }
    }
    /// Called under the common admission gate after native SQL validation and
    /// before submitting the decision/check transaction's COMMIT. Cancellation
    /// never drops this barrier; only an exact native readback may resolve it.
    pub(crate) fn begin_work_commit(
        &self,
        identity: &FlowIdentity030,
        event_id: &str,
        ticket_json: &str,
        decision_json: &str,
    ) -> Result<FlowWorkCommitMarker030> {
        self.available(identity)?;
        if event_id.is_empty()
            || [
                &identity.system_start_id,
                &identity.flow_invocation_id,
                &identity.snapshot_id,
                &identity.epoch,
            ]
            .iter()
            .any(|part| part.is_empty())
        {
            return Err(refused());
        }
        argentic_core::durable_json::validate(ticket_json)?;
        argentic_core::durable_json::validate(decision_json)?;
        let marker = FlowWorkCommitMarker030 {
            identity: identity.clone(),
            event_id: event_id.into(),
            ticket_sha256: format!("{:x}", Sha256::digest(ticket_json.as_bytes())),
            decision_sha256: format!("{:x}", Sha256::digest(decision_json.as_bytes())),
        };
        let mut pending = self.work_committing.lock().map_err(|_| unavailable())?;
        let key = (identity.system_start_id.clone(), event_id.into());
        if pending.contains_key(&key) {
            return Err(uncertain());
        }
        pending.insert(key, marker.clone());
        Ok(marker)
    }
    /// Retrieving a marker grants no authority and does not release the gate.
    #[cfg(test)]
    pub(crate) fn pending_work_commit(
        &self,
        identity: &FlowIdentity030,
        event_id: &str,
    ) -> Result<Option<FlowWorkCommitMarker030>> {
        let pending = self.work_committing.lock().map_err(|_| unavailable())?;
        match pending.get(&(identity.system_start_id.clone(), event_id.into())) {
            Some(marker) if marker.identity != *identity => Err(refused()),
            value => Ok(value.cloned()),
        }
    }
    /// Native persistence first confirms the exact ticket, decision and check
    /// rows. This removes only that marker, without re-emitting any effect.
    pub(crate) fn acknowledge_work_commit(&self, marker: &FlowWorkCommitMarker030) -> Result<()> {
        let mut pending = self.work_committing.lock().map_err(|_| unavailable())?;
        let key = (
            marker.identity.system_start_id.clone(),
            marker.event_id.clone(),
        );
        match pending.get(&key) {
            Some(stored) if stored != marker => Err(refused()),
            _ => {
                pending.remove(&key);
                self.supervisors.wake(&marker.identity.system_start_id);
                Ok(())
            }
        }
    }
    pub(crate) fn pending_event_commit(
        &self,
        identity: &FlowIdentity030,
        event_id: &str,
    ) -> Result<Option<EventCommit030>> {
        let pending = self.event_committing.lock().map_err(|_| unavailable())?;
        match pending.get(&(identity.system_start_id.clone(), event_id.into())) {
            Some(marker) if marker.event.identity != *identity => Err(refused()),
            marker => Ok(marker.cloned()),
        }
    }
    pub(crate) fn begin_event_commit(&self, event: &FlowEvent030) -> Result<()> {
        self.record_event_commit(event, false)
    }
    fn record_event_commit(&self, event: &FlowEvent030, rollback_readback: bool) -> Result<()> {
        let mut pending = self.event_committing.lock().map_err(|_| unavailable())?;
        let key = (
            event.identity.system_start_id.clone(),
            event.event_id.clone(),
        );
        if pending.contains_key(&key) {
            return Err(uncertain());
        }
        pending.insert(
            key,
            EventCommit030 {
                event: event.clone(),
                rollback_readback,
            },
        );
        Ok(())
    }
    fn acknowledge_event_commit(&self, event: &FlowEvent030) {
        if let Ok(mut pending) = self.event_committing.lock() {
            let key = (
                event.identity.system_start_id.clone(),
                event.event_id.clone(),
            );
            if pending
                .get(&key)
                .is_some_and(|marker| marker.event == *event)
            {
                pending.remove(&key);
                self.supervisors.wake(&event.identity.system_start_id);
            }
        }
    }
    pub(crate) fn acknowledge(&self, request: &EngineStartRequest, identity: &FlowIdentity030) {
        // Poison is fail-closed: retaining the barrier is safer than admitting work.
        if let Ok(mut pending) = self.committing.lock() {
            if pending
                .get(&request.request_id)
                .is_some_and(|start| start.request == *request && start.identity == *identity)
            {
                pending.remove(&request.request_id);
            }
        }
    }
    pub(crate) fn retain_diagnostic_join(&self, joined: &JoinedOwnedAgent030) -> Result<()> {
        let attempt = joined.attempt();
        let key = (
            attempt.identity().system_start_id.clone(),
            attempt.identity().flow_invocation_id.clone(),
            attempt.work().activation_id.clone(),
        );
        let mut pending = self.joined_diagnostics.lock().map_err(|_| unavailable())?;
        if let Some(existing) = pending.get(&key) {
            if existing.request_id() != joined.request_id()
                || serde_json::to_value(existing.attempt())? != serde_json::to_value(attempt)?
            {
                return Err(refused());
            }
        } else {
            pending.insert(key, joined.clone());
        }
        Ok(())
    }
    fn forget_diagnostic_join(&self, joined: &JoinedOwnedAgent030) {
        let attempt = joined.attempt();
        let key = (
            attempt.identity().system_start_id.clone(),
            attempt.identity().flow_invocation_id.clone(),
            attempt.work().activation_id.clone(),
        );
        if let Ok(mut pending) = self.joined_diagnostics.lock() {
            if pending.get(&key).is_some_and(|existing| {
                existing.request_id() == joined.request_id()
                    && matches!((serde_json::to_value(existing.attempt()), serde_json::to_value(attempt)), (Ok(a), Ok(b)) if a == b)
            }) {
                pending.remove(&key);
            }
        }
    }
    pub(crate) fn diagnostic_join(
        &self,
        identity: &FlowIdentity030,
        activation: &str,
    ) -> Result<Option<JoinedOwnedAgent030>> {
        Ok(self
            .joined_diagnostics
            .lock()
            .map_err(|_| unavailable())?
            .get(&(
                identity.system_start_id.clone(),
                identity.flow_invocation_id.clone(),
                activation.into(),
            ))
            .cloned())
    }
    /// These capabilities were installed by native Start before COMMIT. A
    /// supplied system label cannot create retirement authority.
    pub(crate) fn retiring_controls(&self, generation: &str) -> Result<Vec<Arc<FlowControl030>>> {
        Ok(self
            .controls
            .lock()
            .map_err(|_| unavailable())?
            .values()
            .filter(|c| c.generation == generation)
            .cloned()
            .collect())
    }
}

#[cfg(test)]
mod no_admission_tests;

#[cfg(test)]
mod steer_tests;

impl FlowHost030 {
    pub(crate) async fn start_admission_guard(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.start_admission.read().await
    }
    pub(crate) fn ensure_accepting_starts(&self) -> Result<()> {
        if self
            .shutdown_started
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(failure(
                "SHUTDOWN_PENDING",
                "",
                "Application shutdown has begun",
            ));
        }
        Ok(())
    }
    pub(crate) fn fail_start_reservation(
        &self,
        system: &str,
        error: repository::dto::EngineFailure,
    ) {
        self.supervisors.fail_reservation(system, error);
    }
    pub(crate) fn discard_unattached_recovery(&self, system: &str) -> Result<()> {
        self.supervisors.remove_unattached(system)?;
        self.controls
            .lock()
            .map_err(|_| unavailable())?
            .remove(system);
        Ok(())
    }
    pub(crate) fn human_runtime(&self) -> &crate::engine::human::HumanRuntime030 {
        &self.humans
    }
    pub(crate) fn supervisor_registry(&self) -> &crate::engine::runtime::RuntimeRegistry030 {
        &self.supervisors
    }
    pub(crate) fn require_start_clear(&self, request: &EngineStartRequest) -> Result<()> {
        if self
            .committing
            .lock()
            .map_err(|_| unavailable())?
            .contains_key(&request.request_id)
        {
            return Err(uncertain());
        }
        Ok(())
    }
    // The standalone admission gate serializes marking an unresolved Start
    // and reading it back on a later retry.
    pub(crate) fn mark_start_retryable(
        &self,
        request: &EngineStartRequest,
        identity: &FlowIdentity030,
    ) -> Result<()> {
        let mut pending = self.committing.lock().map_err(|_| unavailable())?;
        let start = pending.get_mut(&request.request_id).ok_or_else(uncertain)?;
        if start.request != *request || start.identity != *identity {
            return Err(uncertain());
        }
        start.retryable = true;
        Ok(())
    }

    pub(crate) fn pending_start_retry(
        &self,
        request: &EngineStartRequest,
    ) -> Result<Option<FlowIdentity030>> {
        let pending = self.committing.lock().map_err(|_| unavailable())?;
        match pending.get(&request.request_id) {
            None => Ok(None),
            Some(start) if start.retryable && start.request == *request => {
                Ok(Some(start.identity.clone()))
            }
            Some(_) => Err(uncertain()),
        }
    }

    pub(crate) fn retain_start_before_commit(
        &self,
        host: &HostState,
        lease: &HostStartLease,
        request: &EngineStartRequest,
        identity: &FlowIdentity030,
        reserve_supervisor: bool,
    ) -> Result<()> {
        {
            let mut pending = self.committing.lock().map_err(|_| unavailable())?;
            if pending.contains_key(&request.request_id) {
                return Err(uncertain());
            }
            if reserve_supervisor {
                self.supervisors.reserve(&identity.system_start_id)?;
            }
            pending.insert(
                request.request_id.clone(),
                StartCommit030 {
                    request: request.clone(),
                    identity: identity.clone(),
                    retryable: false,
                },
            );
        }
        // Retirement must know this owner even if the commit reply or caller is lost.
        let owner = EngineOwner {
            system_start_id: identity.system_start_id.clone(),
            owner_epoch: "0".into(),
        };
        lease.retain_committed_owner(owner.clone())?;
        self.controls.lock().map_err(|_| unavailable())?.insert(
            identity.system_start_id.clone(),
            Arc::new(FlowControl030 {
                owner,
                identity: identity.clone(),
                generation: lease.generation().into(),
                admission: host.run_admission_lock(&identity.system_start_id),
            }),
        );
        Ok(())
    }
}

/// Private input for 0.3 controllers and executors. The capture and state are
/// read in one SQLite snapshot and never adapted into a historical State020.
pub(crate) struct NativeFlowInspection030<V = FlowView030> {
    pub owner: EngineOwner,
    pub generation: String,
    pub capture: StartCapture030,
    pub flow: V,
}

pub(crate) type NativeDispatchInspection030 = NativeFlowInspection030<DispatchView030>;

impl NativeFlowInspection030 {
    pub(crate) fn start_withdrawn(&self, effect: &FlowEffect030) -> Result<bool> {
        let FlowEffectKind030::Start { work, .. } = &effect.kind else {
            return Ok(false);
        };
        let expected = serde_json::to_value(effect)?;
        let Some(row) = self
            .flow
            .effects
            .iter()
            .find(|row| row["effect"] == expected)
        else {
            return Ok(false);
        };
        if row["status"] == "pending" {
            // Stop or a steer receipt can withdraw an unclaimed Start.
            return Ok(!flow_store030::eligible(&self.flow.state, effect));
        }
        // Stop settles the outbox row and records this event in one transaction.
        Ok(row["status"] == "settled"
            && self
                .flow
                .state
                .events
                .contains_key(&format!("no-admission:{}", effect.id))
            && serde_json::from_value::<NoAdmissionReceipt030>(row["settlement"].clone())
                .is_ok_and(|proof| {
                    proof.identity == effect.identity
                        && proof.work == *work
                        && proof.owner_epoch == self.owner.owner_epoch
                        && proof.generation == self.generation
                        && !proof.native_receipt_id.is_empty()
                        && matches!(proof.reason.as_str(), "unclaimed" | "unreleasedNativeClaim")
                }))
    }
}

/// Admission needs the authenticated capture and current state in one snapshot.
/// Leave historical events and settled effects to full inspection and replay.
pub(crate) async fn inspect_run_state(
    host: &HostState,
    pool: &SqlitePool,
    owner: &EngineOwner,
    lease: &HostStartLease,
) -> Result<(StartCapture030, FlowState030)> {
    let (_gate, mut tx, capture) = begin_run_inspection(host, pool, owner, lease).await?;
    let authority = Authority {
        runtime: host.flow030(),
        lease,
        owner: owner.clone(),
    };
    let state = flow_store030::read_state_tx(&mut tx, &authority, &capture.identity)
        .await
        .map_err(store_error)?;
    tx.commit().await?;
    lease.ensure_live()?;
    Ok((capture, state))
}

pub(crate) async fn inspect_run(
    runtime: &FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    owner: &EngineOwner,
) -> Result<NativeFlowInspection030> {
    let lease = host.start_lease().await?;
    inspect_run_with_lease(runtime, host, pool, owner, &lease).await
}

pub(crate) async fn inspect_run_with_lease(
    runtime: &FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    owner: &EngineOwner,
    lease: &HostStartLease,
) -> Result<NativeFlowInspection030> {
    let authority = Authority {
        runtime,
        lease,
        owner: owner.clone(),
    };
    let (_gate, mut tx, capture) = begin_run_inspection(host, pool, owner, lease).await?;
    let flow = flow_store030::read_tx(&mut tx, &authority, &capture.identity)
        .await
        .map_err(store_error)?;
    tx.commit().await?;
    lease.ensure_live()?;
    Ok(NativeFlowInspection030 {
        owner: owner.clone(),
        generation: lease.generation().into(),
        capture,
        flow,
    })
}

pub(crate) async fn inspect_dispatch_run(
    runtime: &FlowHost030,
    host: &HostState,
    pool: &SqlitePool,
    owner: &EngineOwner,
) -> Result<NativeDispatchInspection030> {
    let lease = host.start_lease().await?;
    let authority = Authority {
        runtime,
        lease: &lease,
        owner: owner.clone(),
    };
    let (_gate, mut tx, capture) = begin_run_inspection(host, pool, owner, &lease).await?;
    let flow = flow_store030::read_dispatch_tx(&mut tx, &authority, &capture.identity)
        .await
        .map_err(store_error)?;
    tx.commit().await?;
    lease.ensure_live()?;
    Ok(NativeFlowInspection030 {
        owner: owner.clone(),
        generation: lease.generation().into(),
        capture,
        flow,
    })
}

async fn begin_run_inspection(
    host: &HostState,
    pool: &SqlitePool,
    owner: &EngineOwner,
    lease: &HostStartLease,
) -> Result<(
    OwnedMutexGuard<()>,
    sqlx::Transaction<'static, sqlx::Sqlite>,
    StartCapture030,
)> {
    if lease.owner(&owner.system_start_id)? != *owner {
        return Err(refused());
    }
    // Keep admission through the read snapshot to order it with this run's
    // writes, and with all writes on single-gate (in-memory/embedded) hosts.
    let gate = host
        .run_admission_lock(&owner.system_start_id)
        .lock_owned()
        .await;
    let mut tx = pool.begin().await?;
    let raw: String =
        sqlx::query_scalar("SELECT capture_json FROM engine_start030_requests WHERE system_id=?")
            .bind(&owner.system_start_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| {
                failure(
                    "NOT_FOUND",
                    "systemStartId",
                    "Native flow capture is absent",
                )
            })?;
    let capture = serde_json::from_str(&raw)?;
    Ok((gate, tx, capture))
}

struct Unadmitted030 {
    owner: EngineOwner,
    generation: String,
    effect: FlowEffect030,
}

/// Lives from before claim COMMIT until the owned executor is released. Drop
/// records positive process-local knowledge, not an absence from a task list.
struct UnadmittedClaimGuard030<'a> {
    runtime: &'a FlowHost030,
    witness: Option<Unadmitted030>,
}
impl Drop for UnadmittedClaimGuard030<'_> {
    fn drop(&mut self) {
        if let Some(witness) = self.witness.take() {
            if matches!(&witness.effect.kind, FlowEffectKind030::Start { .. }) {
                if let Ok(mut pending) = self.runtime.unadmitted.lock() {
                    pending
                        .entry((
                            witness.effect.identity.system_start_id.clone(),
                            witness.effect.id.clone(),
                        ))
                        .or_insert(witness);
                }
            }
        }
    }
}

/// Native cleanup capability, retained before Start can commit. It has neither
/// Deserialize nor an external constructor and cannot claim a new effect.
pub(crate) struct FlowControl030 {
    owner: EngineOwner,
    identity: FlowIdentity030,
    generation: String,
    admission: Arc<tokio::sync::Mutex<()>>,
}

mod delivery;
pub(crate) mod stop;
pub(crate) use delivery::{deliver030, delivery_event_id};
pub use delivery::{DeliveryReceipt030, DeliveryRequest030};

pub(crate) mod operator;
pub(crate) use operator as operator030;

mod commit;
mod control;
mod outbox;
mod ownership;
pub(crate) mod recovery;
pub(crate) mod route_preparation;
pub(crate) mod wait;

#[cfg(test)]
pub(crate) use commit::apply_native_event;
pub(crate) use commit::{
    apply_native_event_transaction030, apply_work_terminal_tx, reconcile_admission030,
    reconcile_dispatch_events030,
};
use commit::{reconcile_events_tx, resolve_native_event_commit_tx};

#[cfg(test)]
pub(crate) use outbox::{claim_expected, claim_next};
pub(crate) use outbox::{
    claim_expected_stop_work, claim_expected_with_start_capacity, handoff_approval,
    DispatchCapacity030,
};
pub(crate) use ownership::{check_owner, Authority, VerifiedCapture};

#[cfg(test)]
use stop::inspect_system_stop_request030;
#[cfg(test)]
pub(crate) use stop::request_system_stop030;
pub(crate) use stop::{
    interrupt_previous_runs030, interrupt_previous_runs_except030, interrupt_run030,
    read_retained_stop, recover_pending_stops030, settle_stopped_timeout_tx,
    NativeSystemStopReceipt030, SupersededClockTicket030,
};
// Only some platforms run the recovery tests that scope this task local.
pub(crate) use stop::flow040_contracts_json;
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use stop::RECOVERY_TEST_HOST030;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NoAdmissionReceipt030 {
    identity: FlowIdentity030,
    work: WorkRef030,
    owner_epoch: String,
    generation: String,
    native_receipt_id: String,
    reason: String,
}

/// An exact StopWork claim. Dropping it never makes an uncertain claim pending.
pub(crate) struct ClaimedStopWork030 {
    control: Arc<FlowControl030>,
    effect: FlowEffect030,
    owner: EngineOwner,
    generation: String,
}
impl ClaimedStopWork030 {
    pub(crate) fn control(&self) -> &Arc<FlowControl030> {
        &self.control
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OccurrenceProvenance030 {
    occurrence: DeliveryOccurrence030,
    prompt: Value,
    source: Value,
    producer: Producer030,
}
