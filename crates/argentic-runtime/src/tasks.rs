//! Own a stream before admission can yield. Request IDs are single-use per process.
use crate::process::ContainedBackgroundProcess;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{oneshot, watch};
use tokio::task::{AbortHandle, JoinHandle};

type ProcessResult = Result<(ExitStatus, String), String>;
type JoinReceiver = watch::Receiver<Option<Result<(), String>>>;
type CleanupTask = JoinHandle<Result<(), String>>;

// Spawned tasks do not inherit this scope: a request ID alone cannot attest
// that the caller is the owned parent future.
tokio::task_local! {
    static OWNED_STREAM_SCOPE: (std::sync::Weak<Mutex<StreamRegistry>>, String);
}

/// Attribution only: this value is neither an admission nor an SQL grant.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct OwnedOperation030 {
    pub identity: crate::persistence::flow030::FlowIdentity030,
    pub context: crate::persistence::dto::EngineContext,
    pub generation: String,
    pub agent: String,
    pub provider_attempt_id: String,
    pub operation_id: String,
    pub method: String,
    pub request_json: String,
}

/// In-flight attachment, not a durable authorization. The transport must
/// use the attached operation itself rather than reconstructing its bytes.
pub(crate) struct OwnedOperationPermit030 {
    operation: OwnedOperation030,
    encoded_bytes: usize,
    #[cfg(test)]
    digest: String,
    registry: std::sync::Weak<Mutex<StreamRegistry>>,
    parent_request_id: String,
}

/// Issued only by this registry after the matching parent and its cleanups
/// have completed. Its fields cannot be constructed by a caller.
#[derive(Clone)]
pub(crate) struct JoinedOwnedAgent030 {
    attempt: crate::agsdl_host_flow030::FlowWorkAttempt030,
    request_id: String,
}
impl JoinedOwnedAgent030 {
    pub(crate) fn attempt(&self) -> &crate::agsdl_host_flow030::FlowWorkAttempt030 {
        &self.attempt
    }
    pub(crate) fn request_id(&self) -> &str {
        &self.request_id
    }
}

fn agent_binding030(
    attempt: &crate::agsdl_host_flow030::FlowWorkAttempt030,
) -> Result<[u8; 32], String> {
    use sha2::{Digest, Sha256};
    let raw = serde_json::to_vec(attempt).map_err(|_| "Cannot encode native agent binding")?;
    Ok(Sha256::digest(raw).into())
}
impl OwnedOperationPermit030 {
    #[cfg(test)]
    pub(crate) fn digest(&self) -> &str {
        &self.digest
    }
    pub(crate) fn operation(&self) -> Result<&OwnedOperation030, String> {
        let entries = self.registry.upgrade().ok_or("Owned registry is gone.")?;
        let in_parent = OWNED_STREAM_SCOPE
            .try_with(|(registry, scoped_id)| {
                scoped_id == &self.parent_request_id
                    && registry
                        .upgrade()
                        .is_some_and(|scoped| Arc::ptr_eq(&scoped, &entries))
            })
            .unwrap_or(false);
        if !in_parent {
            return Err("Operation must be consumed by its owned parent.".into());
        }
        let guard = entries.lock().map_err(|_| "Stream registry poisoned")?;
        let parent = guard
            .requests
            .get(&self.parent_request_id)
            .and_then(Entry::active)
            .ok_or("Owned parent is absent.")?;
        if parent.cancelled
            || parent
                .abort
                .as_ref()
                .is_none_or(tokio::task::AbortHandle::is_finished)
            || parent.operations030.get(&self.operation.operation_id) != Some(&self.operation)
        {
            return Err("Owned operation is no longer active.".into());
        }
        Ok(&self.operation)
    }

    /// The committed input and decision now provide the durable evidence.
    pub(crate) fn release_committed(self) {
        let Some(entries) = self.registry.upgrade() else {
            return;
        };
        let Ok(mut entries) = entries.lock() else {
            return;
        };
        let Some(parent) = entries
            .requests
            .get_mut(&self.parent_request_id)
            .and_then(Entry::active_mut)
        else {
            return;
        };
        if parent
            .operations030
            .remove(&self.operation.operation_id)
            .is_some()
        {
            parent.operations030_bytes -= self.encoded_bytes;
        }
    }
}

/// Dropping the stream requests tree termination; a separate supervisor owns
/// the process until bounded reap and pipe draining provide a receipt.
pub struct OwnedProcess {
    pub stdin: Option<ChildStdin>,
    pub stdout: Option<ChildStdout>,
    _cancel: oneshot::Sender<()>,
    result: watch::Receiver<Option<ProcessResult>>,
}
impl OwnedProcess {
    pub async fn wait(&mut self) -> ProcessResult {
        loop {
            if let Some(result) = self.result.borrow_and_update().clone() {
                return result;
            }
            self.result
                .changed()
                .await
                .map_err(|_| "Process receipt channel closed")?;
        }
    }
}

#[derive(Clone, Default)]
pub struct StreamTasks {
    entries: Arc<Mutex<StreamRegistry>>,
}

#[derive(Default)]
struct StreamRegistry {
    requests: HashMap<String, Entry>,
    unjoined_flow: BTreeSet<String>,
}

enum Entry {
    Fenced,
    Active(Box<ActiveEntry>),
    Finished {
        agent_binding030: Option<[u8; 32]>,
        error: Option<Box<str>>,
    },
}

impl Entry {
    fn active(&self) -> Option<&ActiveEntry> {
        match self {
            Self::Active(entry) => Some(entry),
            _ => None,
        }
    }

    fn active_mut(&mut self) -> Option<&mut ActiveEntry> {
        match self {
            Self::Active(entry) => Some(entry),
            _ => None,
        }
    }

    fn agent_binding030(&self) -> Option<[u8; 32]> {
        match self {
            Self::Active(entry) => entry.agent_binding030,
            Self::Finished {
                agent_binding030, ..
            } => *agent_binding030,
            Self::Fenced => None,
        }
    }

    fn join_receiver(&mut self, cancel: bool) -> Result<Option<JoinReceiver>, String> {
        match self {
            Self::Active(entry) => {
                if cancel {
                    entry.cancelled = true;
                    if let Some(abort) = &entry.abort {
                        abort.abort();
                    }
                }
                Ok(Some(entry.finished.clone()))
            }
            Self::Finished {
                error: Some(error), ..
            } => Err(error.to_string()),
            Self::Fenced | Self::Finished { error: None, .. } => Ok(None),
        }
    }
}

struct ActiveEntry {
    abort: Option<AbortHandle>,
    finished: JoinReceiver,
    cleanups: Vec<oneshot::Receiver<CleanupTask>>,
    cancelled: bool,
    operations030: HashMap<String, OwnedOperation030>,
    operations030_bytes: usize,
    owner030: Option<(crate::persistence::dto::EngineOwner, String)>,
    work030: Option<(
        crate::persistence::flow030::FlowIdentity030,
        crate::persistence::dto::EngineWork,
        String,
        String,
    )>,
    agent_binding030: Option<[u8; 32]>,
}

pub(crate) struct CleanupOwner(oneshot::Sender<CleanupTask>);

impl CleanupOwner {
    fn attach(self, worker: CleanupTask) -> Result<(), String> {
        self.0
            .send(worker)
            .map_err(|_| "Stream cleanup reservation closed".into())
    }

    pub(crate) fn spawn(
        self,
        cleanup: impl Future<Output = Result<(), String>> + Send + 'static,
    ) -> Result<(), String> {
        self.attach(tokio::spawn(cleanup))
    }

    pub(crate) fn own_process(
        self,
        process: ContainedBackgroundProcess,
    ) -> Result<OwnedProcess, String> {
        self.own_process_with_guard(process, ())
    }

    pub(crate) fn own_process_with_guard(
        self,
        process: ContainedBackgroundProcess,
        guard: impl Send + 'static,
    ) -> Result<OwnedProcess, String> {
        let (owned, cleanup) = StreamTasks::prepare_owned_process(process);
        self.spawn(async move {
            let _guard = guard;
            cleanup.await
        })?;
        Ok(owned)
    }
}

impl StreamTasks {
    /// Native operations still attached across all parents.
    #[cfg(all(test, unix))]
    pub(crate) fn attached_operations030(&self) -> usize {
        self.entries
            .lock()
            .unwrap()
            .requests
            .values()
            .filter_map(Entry::active)
            .map(|entry| entry.operations030.len())
            .sum()
    }

    /// Establish that this caller is the currently running native parent. This
    /// is attribution only and does not itself authorize an operation.
    pub(crate) fn verify_agent_scope030(
        &self,
        request_id: &str,
        attempt: &crate::agsdl_host_flow030::FlowWorkAttempt030,
    ) -> Result<(), String> {
        let in_parent = OWNED_STREAM_SCOPE
            .try_with(|(registry, scoped_id)| {
                scoped_id == request_id
                    && registry
                        .upgrade()
                        .is_some_and(|entries| Arc::ptr_eq(&entries, &self.entries))
            })
            .unwrap_or(false);
        if !in_parent {
            return Err("Operation is outside the owned parent".into());
        }
        let entries = self
            .entries
            .lock()
            .map_err(|_| "Stream registry poisoned")?;
        let parent = entries
            .requests
            .get(request_id)
            .and_then(Entry::active)
            .ok_or("Owned parent is absent")?;
        if parent.cancelled
            || parent
                .abort
                .as_ref()
                .is_none_or(tokio::task::AbortHandle::is_finished)
            || parent.owner030.as_ref()
                != Some(&(attempt.owner().clone(), attempt.generation().to_owned()))
            || parent.work030.as_ref()
                != Some(&(
                    attempt.identity().clone(),
                    attempt.work().clone(),
                    attempt.agent().to_owned(),
                    attempt.provider_attempt_id().to_owned(),
                ))
            || parent.agent_binding030 != Some(agent_binding030(attempt)?)
        {
            return Err("Owned parent attribution differs".into());
        }
        Ok(())
    }

    /// Registration and cancellation share this synchronous lock. No provider
    /// work can be polled until its owner is installed in the registry.
    pub fn start<F>(&self, request_id: String, work: F) -> Result<(), String>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.start_inner(request_id, None, None, None, work)
    }

    pub(crate) fn start_owned030<F>(
        &self,
        request_id: String,
        owner: crate::persistence::dto::EngineOwner,
        generation: String,
        work: F,
    ) -> Result<(), String>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.start_inner(request_id, Some((owner, generation)), None, None, work)
    }

    /// The opaque attempt is minted from a claimed native Start. It binds the
    /// parent to one exact work and provider attempt; it is not an SQL grant.
    pub(crate) fn start_agent030<F>(
        &self,
        request_id: String,
        attempt: &crate::agsdl_host_flow030::FlowWorkAttempt030,
        work: F,
    ) -> Result<(), String>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.start_inner(
            request_id,
            Some((attempt.owner().clone(), attempt.generation().into())),
            Some((
                attempt.identity().clone(),
                attempt.work().clone(),
                attempt.agent().into(),
                attempt.provider_attempt_id().into(),
            )),
            Some(agent_binding030(attempt)?),
            work,
        )
    }

    // Production binding awaits native 036 admission; do not derive it from
    // the first operation. This constructor is available only to fixtures.
    #[cfg(test)]
    #[allow(
        clippy::too_many_arguments,
        reason = "Tests construct the full work identity explicitly"
    )]
    pub(crate) fn start_work_fixture030<F>(
        &self,
        request_id: String,
        identity: crate::persistence::flow030::FlowIdentity030,
        context: crate::persistence::dto::EngineContext,
        generation: String,
        agent: String,
        provider_attempt_id: String,
        work: F,
    ) -> Result<(), String>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.start_inner(
            request_id,
            Some((context.owner, generation)),
            Some((identity, context.work, agent, provider_attempt_id)),
            None,
            work,
        )
    }

    fn start_inner<F>(
        &self,
        request_id: String,
        owner030: Option<(crate::persistence::dto::EngineOwner, String)>,
        work030: Option<(
            crate::persistence::flow030::FlowIdentity030,
            crate::persistence::dto::EngineWork,
            String,
            String,
        )>,
        agent_binding030: Option<[u8; 32]>,
        work: F,
    ) -> Result<(), String>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| "Stream registry poisoned")?;
        if entries.requests.contains_key(&request_id) {
            return Err("Stream request ID was already admitted or cancelled.".into());
        }
        let (start, admitted) = oneshot::channel();
        let (finished, receiver) = watch::channel(None);
        let scope = (Arc::downgrade(&self.entries), request_id.clone());
        let handle = tokio::spawn(async move {
            if admitted.await.is_ok() {
                OWNED_STREAM_SCOPE.scope(scope, work).await;
            }
        });
        if request_id.starts_with("flow030:") {
            entries.unjoined_flow.insert(request_id.clone());
        }
        entries.requests.insert(
            request_id.clone(),
            Entry::Active(Box::new(ActiveEntry {
                abort: Some(handle.abort_handle()),
                finished: receiver,
                cleanups: Vec::new(),
                cancelled: false,
                operations030: HashMap::new(),
                operations030_bytes: 0,
                owner030,
                work030,
                agent_binding030,
            })),
        );
        let registry = self.clone();
        // The supervisor owns the JoinHandle even if the cancellation caller
        // disappears. It confirms destruction of the owned future, not reversal
        // or termination of effects already dispatched outside this process.
        tokio::spawn(async move {
            let mut result = match handle.await {
                Ok(()) => Ok(()),
                Err(error) if error.is_cancelled() => Ok(()),
                Err(error) => Err(format!("Stream task failed: {error}")),
            };
            // The owned future is destroyed before these resources are joined.
            let cleanups = match registry.entries.lock() {
                Ok(mut entries) => entries
                    .requests
                    .get_mut(&request_id)
                    .and_then(Entry::active_mut)
                    .map(|entry| {
                        entry.abort = None;
                        // Only the request tombstone and completion receipt survive
                        // the parent. Release request bodies and attribution after
                        // its future has been destroyed, before joining resources.
                        entry.operations030 = HashMap::new();
                        entry.operations030_bytes = 0;
                        entry.owner030 = None;
                        entry.work030 = None;
                        std::mem::take(&mut entry.cleanups)
                    })
                    .unwrap_or_default(),
                Err(_) => {
                    result = Err("Stream registry poisoned".into());
                    Vec::new()
                }
            };
            for reservation in cleanups {
                let Ok(cleanup) = reservation.await else {
                    // Launch was abandoned before any worker was attached.
                    continue;
                };
                let outcome = cleanup
                    .await
                    .unwrap_or_else(|error| Err(format!("Stream cleanup task failed: {error}")));
                if let Err(error) = outcome {
                    result = Err(error);
                }
            }
            // Replace the live allocation before waking subscribers. A late
            // waiter reads the same result directly from the compact receipt.
            match registry.entries.lock() {
                Ok(mut entries) => {
                    let entry = entries
                        .requests
                        .get_mut(&request_id)
                        .expect("owned request retained until process exit");
                    *entry = Entry::Finished {
                        agent_binding030: entry.agent_binding030(),
                        error: result
                            .as_ref()
                            .err()
                            .map(|message| Box::<str>::from(message.as_str())),
                    };
                    if result.is_ok() {
                        entries.unjoined_flow.remove(&request_id);
                    }
                }
                Err(_) => result = Err("Stream registry poisoned".into()),
            }
            finished.send_replace(Some(result));
        });
        let _ = start.send(());
        Ok(())
    }

    /// Called under the host handoff lock after durable claim. This attaches
    /// the exact operation to its current parent; it never grants authority.
    pub(crate) fn attach_operation030(
        &self,
        request_id: &str,
        operation: OwnedOperation030,
    ) -> Result<OwnedOperationPermit030, String> {
        #[cfg(test)]
        use sha2::{Digest, Sha256};
        let in_parent = OWNED_STREAM_SCOPE
            .try_with(|(registry, scoped_id)| {
                scoped_id == request_id
                    && registry
                        .upgrade()
                        .is_some_and(|entries| Arc::ptr_eq(&entries, &self.entries))
            })
            .unwrap_or(false);
        if !in_parent {
            return Err("Operation is not running in its owned parent.".into());
        }
        if operation.operation_id.is_empty()
            || operation.agent.is_empty()
            || operation.provider_attempt_id.is_empty()
            || operation.generation.is_empty()
            || operation.method.is_empty()
            || operation.request_json.len() > 2_000_000
        {
            return Err("Native operation attribution is incomplete.".into());
        }
        let encoded = serde_json::to_vec(&operation)
            .map_err(|_| "Native operation attribution cannot be encoded.")?;
        #[cfg(test)]
        let digest = format!("{:x}", Sha256::digest(&encoded));
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| "Stream registry poisoned")?;
        let parent = entries
            .requests
            .get_mut(request_id)
            .and_then(Entry::active_mut)
            .ok_or("Owned parent is absent.")?;
        if parent.cancelled
            || parent
                .abort
                .as_ref()
                .is_none_or(tokio::task::AbortHandle::is_finished)
        {
            return Err("Owned parent has stopped or is stopping.".into());
        }
        if parent.owner030.as_ref()
            != Some(&(
                operation.context.owner.clone(),
                operation.generation.clone(),
            ))
        {
            return Err("Owned parent attribution differs.".into());
        }
        if parent.work030.as_ref()
            != Some(&(
                operation.identity.clone(),
                operation.context.work.clone(),
                operation.agent.clone(),
                operation.provider_attempt_id.clone(),
            ))
        {
            return Err("Owned parent work or provider attempt differs.".into());
        }
        if parent.operations030.contains_key(&operation.operation_id) {
            return Err("Native operation was already attached.".into());
        }
        let total = parent
            .operations030_bytes
            .checked_add(encoded.len())
            .filter(|total| *total <= 8_000_000)
            .ok_or("Owned operation attribution exceeds its bound.")?;
        if parent.operations030.len() >= 1000 {
            return Err("Too many operations attached to the owned parent.".into());
        }
        parent
            .operations030
            .insert(operation.operation_id.clone(), operation.clone());
        parent.operations030_bytes = total;
        Ok(OwnedOperationPermit030 {
            operation,
            encoded_bytes: encoded.len(),
            #[cfg(test)]
            digest,
            registry: Arc::downgrade(&self.entries),
            parent_request_id: request_id.into(),
        })
    }

    fn prepare_owned_process(
        mut process: ContainedBackgroundProcess,
    ) -> (
        OwnedProcess,
        impl Future<Output = Result<(), String>> + Send + 'static,
    ) {
        let stdin = process.take_stdin();
        let stdout = process.take_stdout();
        let stderr = process.take_stderr();
        let (cancel, cancelled) = oneshot::channel::<()>();
        let (receipt, result) = watch::channel(None);
        let cleanup = async move {
            let stderr_read = async move {
                const TAIL_BYTES: usize = 64 * 1024;
                let mut tail = std::collections::VecDeque::new();
                if let Some(mut stderr) = stderr {
                    let mut chunk = [0; 8192];
                    loop {
                        let n = stderr.read(&mut chunk).await.map_err(|error| {
                            format!("Failed to drain AI runtime stderr: {error}")
                        })?;
                        if n == 0 {
                            break;
                        }
                        let discard = (tail.len() + n).saturating_sub(TAIL_BYTES);
                        tail.drain(..discard);
                        tail.extend(&chunk[..n]);
                    }
                }
                Ok::<_, String>(
                    String::from_utf8_lossy(tail.make_contiguous())
                        .trim()
                        .into(),
                )
            };
            let process_end = async {
                let status = tokio::select! {
                    status = process.wait() => status.map_err(|error| format!("Failed to wait for AI runtime process: {error}"))?,
                    _ = cancelled => return process.terminate_with_grace(Duration::ZERO).await.map_err(|error| format!("AI runtime stop was not confirmed: {error}")),
                };
                // A leader exiting is not proof that its descendants exited.
                process
                    .terminate_with_grace(Duration::ZERO)
                    .await
                    .map_err(|error| format!("AI runtime tree end was not confirmed: {error}"))?;
                Ok(status)
            };
            let mut stderr_task = tokio::spawn(stderr_read);
            let status = process_end.await;
            let stderr = match tokio::time::timeout(Duration::from_secs(1), &mut stderr_task).await
            {
                Ok(result) => result
                    .unwrap_or_else(|error| Err(format!("AI runtime stderr task failed: {error}"))),
                Err(_) => {
                    stderr_task.abort();
                    let _cancelled = stderr_task.await;
                    Err("AI runtime stderr drain was not confirmed".to_string())
                }
            };
            let outcome = status.and_then(|status| stderr.map(|stderr| (status, stderr)));
            let cleanup = outcome.as_ref().map(|_| ()).map_err(Clone::clone);
            receipt.send_replace(Some(outcome));
            cleanup
        };
        let owned = OwnedProcess {
            stdin,
            stdout,
            _cancel: cancel,
            result,
        };
        (owned, cleanup)
    }
    pub fn own_process(
        &self,
        request_id: &str,
        process: ContainedBackgroundProcess,
    ) -> Result<OwnedProcess, String> {
        self.cleanup_owner030(request_id)?.own_process(process)
    }

    /// Reserve a join before launching a resource, under the cancellation lock.
    /// The launch runs outside the registry. Stop joins its worker or waits for
    /// the caller to drop the unused reservation on failure.
    pub(crate) fn cleanup_owner030(&self, request_id: &str) -> Result<CleanupOwner, String> {
        let mut registry = self
            .entries
            .lock()
            .map_err(|_| "Stream registry poisoned")?;
        let entry = registry
            .requests
            .get_mut(request_id)
            .ok_or("Stream resource has no owner")?;
        let Some(entry) = entry.active_mut().filter(|entry| {
            !entry.cancelled
                && entry
                    .abort
                    .as_ref()
                    .is_some_and(|abort| !abort.is_finished())
        }) else {
            return Err("Stream resource owner has stopped or is stopping".into());
        };
        let (attach, cleanup) = oneshot::channel();
        entry.cleanups.push(cleanup);
        Ok(CleanupOwner(attach))
    }

    /// Attach an effect owner before awaiting it. The parent joins this task
    /// even if its work future is cancelled or dropped.
    pub(crate) fn attach_cleanup030(
        &self,
        request_id: &str,
        cleanup: tokio::task::JoinHandle<Result<(), String>>,
    ) -> Result<(), String> {
        self.cleanup_owner030(request_id)?.attach(cleanup)
    }

    /// A cancel received before admission leaves a tombstone. IDs remain
    /// single-use so delayed starts, duplicate cancels and late starts cannot
    /// replace a previous owner. The registry is cleared only on process exit.
    /// A cancellation tombstone is not evidence that an earlier physical stream
    /// ended. Recovery must distinguish an owned task from an absent request.
    /// Verify the complete native attribution before waiting or cancelling.
    /// The digest survives cleanup, without retaining request bodies or context.
    pub(crate) async fn join_agent030(
        &self,
        attempt: &crate::agsdl_host_flow030::FlowWorkAttempt030,
        cancel: bool,
    ) -> Result<JoinedOwnedAgent030, String> {
        let request_id = format!(
            "flow030:{}:{}",
            attempt.identity().system_start_id,
            attempt.start_effect_id()
        );
        let expected = agent_binding030(attempt)?;
        let finished = {
            let mut entries = self
                .entries
                .lock()
                .map_err(|_| "Stream registry poisoned")?;
            let entry = entries
                .requests
                .get_mut(&request_id)
                .ok_or("Owned parent is absent")?;
            if entry.agent_binding030() != Some(expected) {
                return Err("Owned parent attribution differs".into());
            }
            entry.join_receiver(cancel)?
        };
        wait_for_join(finished).await?;
        Ok(JoinedOwnedAgent030 {
            attempt: attempt.clone(),
            request_id,
        })
    }

    #[cfg(test)]
    pub(crate) fn has_active_task(&self, request_id: &str) -> bool {
        self.entries
            .lock()
            .unwrap()
            .requests
            .get(request_id)
            .and_then(Entry::active)
            .is_some_and(|entry| entry.abort.is_some())
    }

    /// Keep a failed join visible even after the parent future has ended.
    pub(crate) fn unjoined_flow_effects(&self, system: &str) -> Result<Vec<String>, String> {
        let prefix = format!("flow030:{system}:");
        let entries = self
            .entries
            .lock()
            .map_err(|_| "Stream registry poisoned")?;
        Ok(entries
            .unjoined_flow
            .range(prefix.clone()..)
            .map_while(|request| request.strip_prefix(&prefix))
            .map(str::to_owned)
            .collect())
    }

    pub async fn cancel_owned(&self, request_id: &str) -> Result<bool, String> {
        let (admitted, finished) = {
            let mut entries = self
                .entries
                .lock()
                .map_err(|_| "Stream registry poisoned")?;
            let entry = entries
                .requests
                .entry(request_id.into())
                .or_insert(Entry::Fenced);
            (!matches!(entry, Entry::Fenced), entry.join_receiver(true)?)
        };
        wait_for_join(finished).await?;
        Ok(admitted)
    }

    pub async fn cancel(&self, request_id: &str) -> Result<(), String> {
        self.cancel_owned(request_id).await.map(|_| ())
    }
}

async fn wait_for_join(finished: Option<JoinReceiver>) -> Result<(), String> {
    let Some(mut finished) = finished else {
        return Ok(());
    };
    loop {
        if let Some(result) = finished.borrow_and_update().clone() {
            return result;
        }
        finished
            .changed()
            .await
            .map_err(|_| "Stream completion was not confirmed")?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn operation030() -> OwnedOperation030 {
        OwnedOperation030 {
            identity: crate::persistence::flow030::FlowIdentity030 {
                system_start_id: "system".into(),
                flow_invocation_id: "flow".into(),
                snapshot_id: "snapshot".into(),
                epoch: "capture".into(),
            },
            context: serde_json::from_value(serde_json::json!({
                "owner":{"systemStartId":"system","ownerEpoch":"3"},
                "work":{"systemStartId":"system","flowInvocationId":"flow",
                    "activationId":"activation","agentInstanceId":"agent","step":["work"]},
                "permissionsJson":"{}","scopeJson":"{}","registryVersion":"registry"
            }))
            .unwrap(),
            generation: "generation".into(),
            agent: "worker".into(),
            provider_attempt_id: "attempt".into(),
            operation_id: "operation".into(),
            method: "turn/start".into(),
            request_json: r#"{"value":1e0}"#.into(),
        }
    }

    #[tokio::test]
    async fn failed_cleanup_never_produces_an_agent_join_witness() {
        use crate::agsdl_host_flow030::FlowWorkAttempt030;

        let registry = StreamTasks::default();
        // This test exercises registry evidence only, with no SQL admission.
        let attempt = FlowWorkAttempt030::registry_fixture030("attempt");
        let foreign = FlowWorkAttempt030::registry_fixture030("foreign-attempt");
        let request_id = format!(
            "flow030:{}:{}",
            attempt.identity().system_start_id,
            attempt.start_effect_id()
        );
        let (started, running) = oneshot::channel();
        registry
            .start_agent030(request_id.clone(), &attempt, async move {
                started.send(()).unwrap();
                std::future::pending::<()>().await;
            })
            .unwrap();
        running.await.unwrap();
        registry
            .cleanup_owner030(&request_id)
            .unwrap()
            .spawn(async { Err("synthetic cleanup failure".to_string()) })
            .unwrap();

        let foreign_error = tokio::time::timeout(
            Duration::from_secs(2),
            registry.join_agent030(&foreign, true),
        )
        .await
        .expect("foreign attribution must be rejected without waiting")
        .err()
        .expect("foreign attribution cannot produce a witness");
        assert_eq!(foreign_error, "Owned parent attribution differs");
        assert!(registry.entries.lock().unwrap().requests[&request_id]
            .active()
            .is_some_and(|entry| !entry.cancelled));

        for _ in 0..2 {
            let cleanup_error = tokio::time::timeout(
                Duration::from_secs(2),
                registry.join_agent030(&attempt, true),
            )
            .await
            .expect("the cancelled parent and cleanup must finish")
            .err()
            .expect("failed cleanup cannot produce a witness, including on retry");
            assert_eq!(cleanup_error, "synthetic cleanup failure");
        }
        let entries = registry.entries.lock().unwrap();
        assert_eq!(entries.requests.len(), 1);
        let Entry::Finished {
            agent_binding030: binding,
            error,
        } = &entries.requests[&request_id]
        else {
            panic!("expected a compact failed join receipt");
        };
        assert_eq!(*binding, Some(agent_binding030(&attempt).unwrap()));
        assert_eq!(error.as_deref(), Some("synthetic cleanup failure"));
        drop(entries);
        assert_eq!(
            registry
                .unjoined_flow_effects(&attempt.identity().system_start_id)
                .unwrap(),
            [attempt.start_effect_id()]
        );
        assert!(registry
            .unjoined_flow_effects("other-system")
            .unwrap()
            .is_empty());
        assert!(registry.start(request_id, async {}).is_err());
    }

    #[tokio::test]
    async fn operation_is_attached_once_only_by_its_running_parent() {
        let registry = StreamTasks::default();
        assert!(registry
            .attach_operation030("parent", operation030())
            .is_err());
        let inside = registry.clone();
        let (tx, rx) = oneshot::channel();
        registry
            .start_work_fixture030(
                "parent".into(),
                operation030().identity,
                operation030().context,
                "generation".into(),
                "worker".into(),
                "attempt".into(),
                async move {
                    let operation = operation030();
                    let mut foreign_owner = operation.clone();
                    foreign_owner.context.owner.owner_epoch = "different".into();
                    assert!(inside.attach_operation030("parent", foreign_owner).is_err());
                    let mut foreign_generation = operation.clone();
                    foreign_generation.generation = "different".into();
                    assert!(inside
                        .attach_operation030("parent", foreign_generation)
                        .is_err());
                    let mut foreign_work = operation.clone();
                    foreign_work.context.work.activation_id = "other-work".into();
                    foreign_work.operation_id = "foreign-work".into();
                    let work_refused = inside.attach_operation030("parent", foreign_work).is_err();
                    let mut foreign_attempt = operation.clone();
                    foreign_attempt.provider_attempt_id = "other-attempt".into();
                    foreign_attempt.operation_id = "foreign-attempt".into();
                    let attempt_refused = inside
                        .attach_operation030("parent", foreign_attempt)
                        .is_err();
                    let mut foreign_step = operation.clone();
                    foreign_step.context.work.step = Some(vec!["other-step".into()]);
                    foreign_step.operation_id = "foreign-step".into();
                    let step_refused = inside.attach_operation030("parent", foreign_step).is_err();
                    let mut foreign_instance = operation.clone();
                    foreign_instance.context.work.agent_instance_id = Some("other-instance".into());
                    foreign_instance.operation_id = "foreign-instance".into();
                    let instance_refused = inside.attach_operation030("parent", foreign_instance).is_err();
                    let mut foreign_agent = operation.clone();
                    foreign_agent.agent = "other-agent".into();
                    foreign_agent.operation_id = "foreign-agent".into();
                    let agent_refused = inside.attach_operation030("parent", foreign_agent).is_err();
                    let mut foreign_snapshot = operation.clone();
                    foreign_snapshot.identity.snapshot_id = "other-snapshot".into();
                    foreign_snapshot.operation_id = "foreign-snapshot".into();
                    let snapshot_refused = inside.attach_operation030("parent", foreign_snapshot).is_err();
                    let mut foreign_epoch = operation.clone();
                    foreign_epoch.identity.epoch = "other-epoch".into();
                    foreign_epoch.operation_id = "foreign-epoch".into();
                    let epoch_refused = inside.attach_operation030("parent", foreign_epoch).is_err();
                    assert!(
                        work_refused && attempt_refused && step_refused && instance_refused && agent_refused && snapshot_refused && epoch_refused,
                        "work: {work_refused}; attempt: {attempt_refused}; step: {step_refused}; instance: {instance_refused}; agent: {agent_refused}; snapshot: {snapshot_refused}; epoch: {epoch_refused}"
                    );
                    let permit = inside
                        .attach_operation030("parent", operation.clone())
                        .unwrap();
                    assert_eq!(permit.digest().len(), 64);
                    assert_eq!(permit.operation().unwrap(), &operation);
                    let mut detached = operation.clone();
                    detached.operation_id = "detached".into();
                    let permit = inside.attach_operation030("parent", detached).unwrap();
                    assert!(
                        tokio::spawn(async move { permit.operation().is_err() })
                            .await
                            .unwrap()
                    );
                    assert!(inside
                        .attach_operation030("parent", operation.clone())
                        .is_err());
                    assert!(inside
                        .attach_operation030("other", operation.clone())
                        .is_err());
                    assert!(StreamTasks::default()
                        .attach_operation030("parent", operation)
                        .is_err());
                    tx.send(()).unwrap();
                    std::future::pending::<()>().await;
                },
            )
            .unwrap();
        rx.await.unwrap();
        {
            let entries = registry.entries.lock().unwrap();
            let stored = &entries.requests["parent"].active().unwrap().operations030["operation"];
            assert_eq!(stored.request_json, r#"{"value":1e0}"#);
            assert_eq!(stored.provider_attempt_id, "attempt");
        }
        assert!(registry.cancel_owned("parent").await.unwrap());
        assert!(registry
            .attach_operation030("parent", operation030())
            .is_err());
    }

    async fn finished_parent_releases_operation_data(cancel: bool) {
        let registry = StreamTasks::default();
        let inside = registry.clone();
        let (attached, observed) = oneshot::channel();
        let (finish, finishing) = oneshot::channel();
        registry
            .start_work_fixture030(
                "parent".into(),
                operation030().identity,
                operation030().context,
                "generation".into(),
                "worker".into(),
                "attempt".into(),
                async move {
                    let mut operation = operation030();
                    operation.request_json = format!(r#"{{"content":"{}"}}"#, "x".repeat(65_536));
                    for id in ["first", "second"] {
                        operation.operation_id = id.into();
                        inside
                            .attach_operation030("parent", operation.clone())
                            .unwrap()
                            .operation()
                            .unwrap();
                    }
                    attached.send(()).unwrap();
                    let _ = finishing.await;
                },
            )
            .unwrap();
        observed.await.unwrap();
        let mut completion = {
            let entries = registry.entries.lock().unwrap();
            let active = entries.requests["parent"].active().unwrap();
            assert_eq!(active.operations030.len(), 2);
            assert!(active.operations030_bytes > 131_072);
            assert!(active.owner030.is_some() && active.work030.is_some());
            active.finished.clone()
        };
        if cancel {
            registry.cancel("parent").await.unwrap();
        } else {
            finish.send(()).unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while completion.borrow_and_update().is_none() {
                completion.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(completion.borrow().as_ref(), Some(&Ok(())));
        {
            let entries = registry.entries.lock().unwrap();
            assert!(matches!(
                entries.requests["parent"],
                Entry::Finished {
                    agent_binding030: None,
                    error: None
                }
            ));
        }
        assert!(registry.start("parent".into(), async {}).is_err());
        registry.cancel("parent").await.unwrap();
        assert!(registry
            .attach_operation030("parent", operation030())
            .is_err());
    }

    #[tokio::test]
    async fn committed_operations_release_count_and_byte_capacity() {
        let registry = StreamTasks::default();
        let inside = registry.clone();
        let (done, observed) = oneshot::channel();
        let mut operation = operation030();
        operation.request_json = format!(r#"{{"text":"{}"}}"#, "x".repeat(8192));
        registry
            .start_work_fixture030(
                "parent".into(),
                operation.identity.clone(),
                operation.context.clone(),
                operation.generation.clone(),
                operation.agent.clone(),
                operation.provider_attempt_id.clone(),
                async move {
                    // These attachments together exceed both registry limits.
                    for id in 0..1_001 {
                        operation.operation_id = id.to_string();
                        let permit = inside
                            .attach_operation030("parent", operation.clone())
                            .unwrap();
                        assert_eq!(permit.operation().unwrap(), &operation);
                        permit.release_committed();
                    }
                    let entries = inside.entries.lock().unwrap();
                    let active = entries.requests["parent"].active().unwrap();
                    assert!(active.operations030.is_empty());
                    assert_eq!(active.operations030_bytes, 0);
                    done.send(()).unwrap();
                },
            )
            .unwrap();
        observed.await.unwrap();
    }

    #[tokio::test]
    async fn completed_parent_releases_request_data_but_keeps_its_tombstone() {
        finished_parent_releases_operation_data(false).await;
    }

    #[tokio::test]
    async fn cancelled_parent_releases_request_data_but_keeps_its_tombstone() {
        finished_parent_releases_operation_data(true).await;
    }

    #[tokio::test]
    async fn spawned_child_cannot_attach_using_its_parents_id() {
        let registry = StreamTasks::default();
        let inside = registry.clone();
        let (tx, rx) = oneshot::channel();
        registry
            .start_work_fixture030(
                "parent".into(),
                operation030().identity,
                operation030().context,
                "generation".into(),
                "worker".into(),
                "attempt".into(),
                async move {
                    let child = tokio::spawn(async move {
                        inside
                            .attach_operation030("parent", operation030())
                            .is_err()
                    });
                    tx.send(child.await.unwrap()).unwrap();
                },
            )
            .unwrap();
        assert!(rx.await.unwrap());
        registry.cancel("parent").await.unwrap();
    }

    #[tokio::test]
    async fn owner_only_parent_cannot_choose_work_from_its_first_operation() {
        let registry = StreamTasks::default();
        let inner = registry.clone();
        let (done, result) = oneshot::channel();
        registry
            .start_owned030(
                "parent".into(),
                operation030().context.owner,
                "generation".into(),
                async move {
                    let _ = done.send(inner.attach_operation030("parent", operation030()).is_err());
                },
            )
            .unwrap();
        assert!(result.await.unwrap());
        registry.cancel("parent").await.unwrap();
    }

    #[tokio::test]
    async fn cancel_before_admission_and_duplicate_start_never_poll_work() {
        let registry = StreamTasks::default();
        registry.cancel("early").await.unwrap();
        assert!(registry
            .start("early".into(), async { panic!("cancelled work polled") })
            .is_err());
        registry
            .start("active".into(), std::future::pending())
            .unwrap();
        assert!(registry
            .start("active".into(), async { panic!("duplicate work polled") })
            .is_err());
        registry.cancel("active").await.unwrap();
        registry.cancel("active").await.unwrap();
        assert!(registry.start("active".into(), async {}).is_err());
    }

    struct DropProof(Arc<AtomicBool>);
    impl Drop for DropProof {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn cancellation_waits_for_owned_future_destruction_during_admission() {
        let registry = StreamTasks::default();
        let dropped = Arc::new(AtomicBool::new(false));
        let proof = DropProof(dropped.clone());
        registry
            .start("admission".into(), async move {
                let _proof = proof;
                std::future::pending::<()>().await;
            })
            .unwrap();
        registry.cancel("admission").await.unwrap();
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_cancels_both_wait_for_the_executor_and_preserve_other_owner() {
        let registry = StreamTasks::default();
        let dropped = Arc::new(AtomicBool::new(false));
        let proof = DropProof(dropped.clone());
        let (running, started) = oneshot::channel();
        registry
            .start("running".into(), async move {
                let _proof = proof;
                let _ = running.send(());
                std::future::pending::<()>().await;
            })
            .unwrap();
        registry
            .start("other".into(), std::future::pending())
            .unwrap();
        started.await.unwrap();
        let (first, second) = tokio::join!(registry.cancel("running"), registry.cancel("running"));
        first.unwrap();
        second.unwrap();
        assert!(dropped.load(Ordering::SeqCst));
        assert!(registry.entries.lock().unwrap().requests["other"]
            .active()
            .is_some_and(|entry| entry.abort.is_some()));
        registry.cancel("other").await.unwrap();
    }

    #[tokio::test]
    async fn immediate_completion_and_late_cancel_do_not_allow_reuse() {
        let registry = StreamTasks::default();
        registry.start("fast".into(), async {}).unwrap();
        tokio::task::yield_now().await;
        registry.cancel("fast").await.unwrap();
        assert!(registry.start("fast".into(), async {}).is_err());
    }
}

#[cfg(all(test, unix))]
mod process_tests {
    use super::*;
    use crate::process::background_tokio_command;
    use std::process::Stdio;

    #[tokio::test]
    async fn stop_joins_a_process_from_a_reservation_made_before_cancellation() {
        let registry = StreamTasks::default();
        let request = "flow030:system:starting-process";
        registry
            .start(request.into(), std::future::pending())
            .unwrap();
        let launch = registry.cleanup_owner030(request).unwrap();
        let mut stop = Box::pin(registry.cancel_owned(request));
        assert!(futures::poll!(&mut stop).is_pending());
        assert!(registry.cleanup_owner030(request).is_err());

        let mut command = background_tokio_command("/bin/sleep");
        command.arg("30");
        let process = ContainedBackgroundProcess::spawn(command).unwrap();
        let pid = process.id().unwrap();
        let owned = launch.own_process(process).unwrap();
        drop(owned);
        assert!(tokio::time::timeout(Duration::from_secs(8), stop)
            .await
            .unwrap()
            .unwrap());
        // SAFETY: Signal zero checks the fixture PID without delivering a signal.
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, 0) }, -1);
        assert!(registry.unjoined_flow_effects("system").unwrap().is_empty());
    }

    #[tokio::test]
    async fn owned_process_keeps_a_bounded_lossy_stderr_tail() {
        let registry = StreamTasks::default();
        let owned = registry.clone();
        let (send, receive) = oneshot::channel();
        let mut command = background_tokio_command("/bin/sh");
        command
            .args([
                "-c",
                r"printf 'discard\n' >&2; head -c 262144 /dev/zero >&2; printf '\377tail\n' >&2",
            ])
            .stderr(Stdio::piped());
        let process = ContainedBackgroundProcess::spawn(command).unwrap();
        registry
            .start("stderr-tail".into(), async move {
                let mut process = owned.own_process("stderr-tail", process).unwrap();
                let _ = send.send(process.wait().await);
            })
            .unwrap();
        let (status, stderr) = receive.await.unwrap().unwrap();
        assert!(status.success());
        assert!(stderr.len() <= 64 * 1024 + 2);
        assert!(!stderr.contains("discard"));
        assert!(stderr.ends_with("\u{fffd}tail"));
        registry.cancel("stderr-tail").await.unwrap();
    }

    #[tokio::test]
    async fn cancel_joins_copilot_process_tree_and_stderr_receipt() {
        let registry = StreamTasks::default();
        let owned = registry.clone();
        let (started, ready) = oneshot::channel();
        let mut command = background_tokio_command("/bin/sh");
        command
            .args(["-c", "printf 'synthetic stderr\\n' >&2; sleep 30 & wait"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let process = ContainedBackgroundProcess::spawn(command).unwrap();
        let pid = process.id().unwrap();
        registry
            .start("synthetic-copilot".into(), async move {
                let mut process = owned.own_process("synthetic-copilot", process).unwrap();
                let _ = started.send(());
                let _ = process.wait().await;
            })
            .unwrap();
        ready.await.unwrap();
        tokio::time::timeout(Duration::from_secs(8), registry.cancel("synthetic-copilot"))
            .await
            .unwrap()
            .unwrap();
        // SAFETY: Signal zero checks the fixture PID without delivering a signal.
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, 0) }, -1);
        assert!(matches!(
            registry.entries.lock().unwrap().requests["synthetic-copilot"],
            Entry::Finished { error: None, .. }
        ));
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;

    #[tokio::test]
    async fn stop_waits_for_an_unresolved_cleanup_reservation() {
        let registry = StreamTasks::default();
        let request = "flow030:system:launch-fails";
        registry
            .start(request.into(), std::future::pending())
            .unwrap();
        let launch = registry.cleanup_owner030(request).unwrap();

        let mut stop = Box::pin(registry.cancel_owned(request));
        assert!(futures::poll!(&mut stop).is_pending());
        tokio::time::timeout(Duration::from_secs(2), async {
            while registry.has_active_task(request) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(registry.cleanup_owner030(request).is_err());
        assert!(futures::poll!(&mut stop).is_pending());
        assert_eq!(
            registry.unjoined_flow_effects("system").unwrap(),
            ["launch-fails"]
        );

        drop(launch);
        assert!(tokio::time::timeout(Duration::from_secs(2), stop)
            .await
            .unwrap()
            .unwrap());
        assert!(registry.unjoined_flow_effects("system").unwrap().is_empty());
    }

    #[tokio::test]
    async fn concurrent_launch_does_not_block_an_independent_stop() {
        const SAMPLES: usize = 6;
        const STALL: Duration = Duration::from_millis(150);
        let report_only = std::env::var_os("ARGENTIC_PERF_REPORT_ONLY").as_deref()
            == Some(std::ffi::OsStr::new("1"));
        let mut stop_times = Vec::with_capacity(SAMPLES);
        let mut overlapped = 0;

        for _ in 0..SAMPLES {
            let tasks = StreamTasks::default();
            let launch = "flow030:launching:start";
            let independent = "flow030:independent:start";
            tasks.start(launch.into(), std::future::pending()).unwrap();
            tasks
                .start(independent.into(), std::future::pending())
                .unwrap();
            let (reserved, acquired) = oneshot::channel();
            let (release, stalled) = std::sync::mpsc::channel();
            let registry = tasks.clone();
            let launcher = tokio::task::spawn_blocking(move || {
                let owner = registry.cleanup_owner030(launch).unwrap();
                reserved.send(()).unwrap();
                let independent_finished = stalled.recv_timeout(STALL).is_ok();
                drop(owner);
                independent_finished
            });
            acquired.await.unwrap();
            let started = std::time::Instant::now();
            assert!(tasks.cancel_owned(independent).await.unwrap());
            stop_times.push(started.elapsed().as_micros());
            // The baseline can only reach this point after the injected
            // delay. That is an observation, so its receiver may be closed.
            let _ = release.send(());
            overlapped += usize::from(launcher.await.unwrap());
            assert!(tasks.cancel_owned(launch).await.unwrap());
        }

        stop_times.sort_unstable();
        println!("concurrent process launch: samples={SAMPLES} stallMs={} overlapped={overlapped} independentStopP50Us={} independentStopP95Us={}", STALL.as_millis(), stop_times[(SAMPLES * 50).div_ceil(100) - 1], stop_times[(SAMPLES * 95).div_ceil(100) - 1]);
        if !report_only {
            assert_eq!(
                overlapped, SAMPLES,
                "a reserved launch delayed another run's Stop"
            );
        }
    }

    #[tokio::test]
    async fn joined_agent_receipt_requires_the_original_attempt_on_retry() {
        use crate::agsdl_host_flow030::FlowWorkAttempt030;

        let tasks = StreamTasks::default();
        let attempt = FlowWorkAttempt030::registry_fixture030("original");
        let request = format!(
            "flow030:{}:{}",
            attempt.identity().system_start_id,
            attempt.start_effect_id()
        );
        tasks
            .start_agent030(request.clone(), &attempt, async {})
            .unwrap();
        let first = tasks.join_agent030(&attempt, false).await.unwrap();
        let repeated = tasks.join_agent030(&attempt, true).await.unwrap();
        assert_eq!(first.request_id(), &request);
        assert_eq!(repeated.request_id(), &request);
        assert_eq!(repeated.attempt().provider_attempt_id(), "original");
        let different = FlowWorkAttempt030::registry_fixture030("different");
        assert!(tasks.join_agent030(&different, false).await.is_err());
        assert!(tasks.cancel_owned(&request).await.unwrap());
        assert!(tasks.start(request, async {}).is_err());
    }

    #[tokio::test]
    async fn retired_request_receipts_scale_without_reopening_ids() {
        const REQUESTS: usize = 100_000;
        let tasks = StreamTasks::default();
        for sequence in 0..REQUESTS {
            let request = format!("flow030:retired-{sequence:06}:owned");
            let admitted = sequence % 2 == 0;
            if admitted {
                tasks.start(request.clone(), async {}).unwrap();
            }
            assert_eq!(tasks.cancel_owned(&request).await.unwrap(), admitted);
        }
        for (request, admitted) in [
            ("flow030:retired-000000:owned", true),
            ("flow030:retired-000001:owned", false),
        ] {
            assert_eq!(tasks.cancel_owned(request).await.unwrap(), admitted);
            assert!(tasks.start(request.into(), async {}).is_err());
        }
        assert!(tasks.entries.lock().unwrap().unjoined_flow.is_empty());
        println!(
            "retired task receipts: requests={REQUESTS} joined={} fenced={} entryBytes={}",
            REQUESTS / 2,
            REQUESTS / 2,
            std::mem::size_of::<Entry>()
        );
    }

    #[tokio::test]
    async fn cleanup_attachment_closes_before_parent_join_completes() {
        let tasks = StreamTasks::default();
        let parent = "flow030:system:parent";
        tasks.start(parent.into(), std::future::pending()).unwrap();
        let (release, wait) = oneshot::channel();
        tasks
            .attach_cleanup030(
                parent,
                tokio::spawn(async move { wait.await.map_err(|error| error.to_string()) }),
            )
            .unwrap();

        let mut cancel = Box::pin(tasks.cancel_owned(parent));
        assert!(futures::poll!(&mut cancel).is_pending());
        tokio::time::timeout(Duration::from_secs(2), async {
            while tasks.has_active_task(parent) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // The parent has taken the registered cleanups and is still joining.
        let (start, ready) = oneshot::channel::<()>();
        let late = tokio::spawn(async move { ready.await.map_err(|error| error.to_string()) });
        assert!(tasks.attach_cleanup030(parent, late).is_err());
        drop(start);
        release.send(()).unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(2), cancel)
            .await
            .unwrap()
            .unwrap());
        assert!(tasks
            .attach_cleanup030(parent, tokio::spawn(async { Ok(()) }))
            .is_err());
    }

    #[tokio::test]
    async fn stop_selection_after_retiring_many_streams() {
        const RETIRED: usize = 16_000;
        const SAMPLES: usize = 512;
        let tasks = StreamTasks::default();
        tasks
            .start("flow030:target:awaiting".into(), std::future::pending())
            .unwrap();
        tasks
            .start("flow030:other:awaiting".into(), std::future::pending())
            .unwrap();
        let measure = || {
            let mut samples = Vec::with_capacity(SAMPLES);
            for _ in 0..SAMPLES {
                let started = std::time::Instant::now();
                let unjoined = tasks.unjoined_flow_effects("target").unwrap();
                samples.push(started.elapsed().as_nanos());
                assert_eq!(unjoined, ["awaiting"]);
            }
            samples.sort_unstable();
            (
                samples[(SAMPLES * 50).div_ceil(100) - 1],
                samples[(SAMPLES * 95).div_ceil(100) - 1],
            )
        };
        let before = measure();
        for run in 0..RETIRED {
            let request = format!("flow030:retired-{run:05}:owned");
            tasks.start(request.clone(), async {}).unwrap();
            assert!(tasks.cancel_owned(&request).await.unwrap());
        }
        let after = measure();
        assert!(tasks
            .start("flow030:retired-00000:owned".into(), async {})
            .is_err());
        assert!(tasks.cancel_owned("flow030:target:awaiting").await.unwrap());
        assert!(tasks.unjoined_flow_effects("target").unwrap().is_empty());
        assert!(tasks.cancel_owned("flow030:other:awaiting").await.unwrap());
        println!("registry stop selection: retired={RETIRED} samples={SAMPLES} earlyP50Ns={} earlyP95Ns={} lateP50Ns={} lateP95Ns={}", before.0, before.1, after.0, after.1);
    }

    #[tokio::test]
    async fn recovery_distinguishes_tombstones_from_joined_streams() {
        let tasks = StreamTasks::default();
        assert!(!tasks.cancel_owned("missing").await.unwrap());
        assert!(!tasks.cancel_owned("missing").await.unwrap());
        tasks.start("owned".into(), std::future::pending()).unwrap();
        assert!(tasks.cancel_owned("owned").await.unwrap());
        assert!(tasks.cancel_owned("owned").await.unwrap());
        assert!(tasks.start("missing".into(), async {}).is_err());
    }
}
