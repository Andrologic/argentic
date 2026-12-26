//! Reservation, capacity, and lifetime of run supervisors.

use super::{flow, supervise030, Executors030};
use crate::{
    engine::host::HostState,
    host::HostContext,
    persistence::{dto::EngineOwner, failure, Result},
    tasks::StreamTasks,
};
use sqlx::SqlitePool;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

struct ActiveSupervisor030 {
    wake: watch::Sender<u64>,
    cancel: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
    reservation_error: Option<crate::persistence::dto::EngineFailure>,
    dispatch: Arc<tokio::sync::Mutex<()>>,
    supports_operator_hold: bool,
    capacity: Option<OwnedSemaphorePermit>,
}

enum SupervisorHandle030 {
    Active(Box<ActiveSupervisor030>),
    Finished {
        outcome: std::result::Result<(), Box<crate::persistence::dto::EngineFailure>>,
        supports_operator_hold: bool,
        _uncertain_capacity: Option<OwnedSemaphorePermit>,
    },
}

pub(crate) struct SupervisorDispatch030 {
    pub lock: Option<Arc<tokio::sync::Mutex<()>>>,
    pub supports_operator_hold: bool,
}

#[derive(Default)]
pub(crate) struct RuntimeRegistry030 {
    handles: Mutex<BTreeMap<String, SupervisorHandle030>>,
    capacity: OnceLock<Arc<Semaphore>>,
}
impl RuntimeRegistry030 {
    pub(crate) fn set_max_active_runs(&self, limit: u32) -> Result<()> {
        let slots = limit as usize;
        if slots > Semaphore::MAX_PERMITS {
            return Err(failure(
                "INPUT_LIMIT",
                "maxActiveRuns",
                "Run limit exceeds host capacity",
            ));
        }
        let handles = self.handles.lock().map_err(|_| registry_unavailable())?;
        if !handles.is_empty() || self.capacity.set(Arc::new(Semaphore::new(slots))).is_err() {
            return Err(failure(
                "CORRELATION",
                "maxActiveRuns",
                "Run limit must be configured once before the first reservation",
            ));
        }
        Ok(())
    }

    pub(crate) fn available_run_slots(&self) -> Option<u32> {
        self.capacity
            .get()
            .map(|limit| limit.available_permits() as u32)
    }

    pub(crate) fn check_active_capacity(&self) -> Result<()> {
        if self
            .capacity
            .get()
            .is_some_and(|capacity| capacity.available_permits() == 0)
        {
            return Err(run_capacity_exhausted());
        }
        Ok(())
    }

    pub(crate) fn is_registered(&self, system: &str) -> Result<bool> {
        self.handles
            .lock()
            .map(|handles| handles.contains_key(system))
            .map_err(|_| registry_unavailable())
    }
    pub(crate) fn has_task(&self, system: &str) -> Result<bool> {
        let handles = self.handles.lock().map_err(|_| registry_unavailable())?;
        Ok(
            matches!(handles.get(system), Some(SupervisorHandle030::Active(handle)) if handle.task.is_some()),
        )
    }
    pub(crate) fn reserve(&self, system: &str) -> Result<()> {
        let mut handles = self.handles.lock().map_err(|_| registry_unavailable())?;
        if handles.contains_key(system) {
            return Err(failure(
                "CORRELATION",
                "runtime",
                "Run already has a supervisor",
            ));
        }
        let capacity = self
            .capacity
            .get()
            .map(|slots| {
                slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| run_capacity_exhausted())
            })
            .transpose()?;
        let (wake, _) = watch::channel(0);
        handles.insert(
            system.into(),
            SupervisorHandle030::Active(Box::new(ActiveSupervisor030 {
                wake,
                cancel: CancellationToken::new(),
                task: None,
                reservation_error: None,
                dispatch: Arc::new(tokio::sync::Mutex::new(())),
                supports_operator_hold: false,
                capacity,
            })),
        );
        Ok(())
    }
    pub(crate) fn resume_start_reservation(&self, system: &str) -> Result<()> {
        let unavailable = || {
            failure(
                "RUNTIME_UNAVAILABLE",
                "runtime",
                "Start reservation is unavailable",
            )
        };
        let mut handles = self.handles.lock().map_err(|_| unavailable())?;
        let Some(SupervisorHandle030::Active(handle)) = handles.get_mut(system) else {
            return Err(unavailable());
        };
        if handle.task.is_some() || handle.reservation_error.is_none() {
            return Err(unavailable());
        }
        handle.reservation_error = None;
        Ok(())
    }

    pub(crate) fn fail_reservation(
        &self,
        system: &str,
        error: crate::persistence::dto::EngineFailure,
    ) {
        if let Ok(mut handles) = self.handles.lock() {
            if let Some(SupervisorHandle030::Active(handle)) = handles.get_mut(system) {
                if handle.task.is_none() && handle.reservation_error.is_none() {
                    handle.reservation_error = Some(error);
                    handle
                        .wake
                        .send_modify(|revision| *revision = revision.wrapping_add(1));
                }
            }
        }
    }

    /// Only after a settled rollback or a durable interruption before attachment.
    pub(crate) fn release_unattached_capacity(&self, system: &str) {
        if let Ok(mut handles) = self.handles.lock() {
            if let Some(SupervisorHandle030::Active(handle)) = handles.get_mut(system) {
                if handle.task.is_none() && handle.reservation_error.is_some() {
                    handle.capacity = None;
                }
            }
        }
    }

    pub(crate) fn remove_unattached(&self, system: &str) -> Result<()> {
        let mut handles = self.handles.lock().map_err(|_| registry_unavailable())?;
        unattached_handle(handles.get_mut(system))?;
        handles.remove(system);
        Ok(())
    }

    pub(crate) fn dispatcher(&self, system: &str) -> Option<SupervisorDispatch030> {
        let handles = self.handles.lock().ok()?;
        Some(match handles.get(system)? {
            SupervisorHandle030::Active(handle) => SupervisorDispatch030 {
                lock: Some(handle.dispatch.clone()),
                supports_operator_hold: handle.supports_operator_hold,
            },
            // Operator retries can still read their durable receipts after the supervisor ends.
            SupervisorHandle030::Finished {
                supports_operator_hold,
                ..
            } => SupervisorDispatch030 {
                lock: None,
                supports_operator_hold: *supports_operator_hold,
            },
        })
    }
    pub(crate) fn wake(&self, system: &str) {
        if let Ok(handles) = self.handles.lock() {
            if let Some(SupervisorHandle030::Active(handle)) = handles.get(system) {
                handle
                    .wake
                    .send_modify(|revision| *revision = revision.wrapping_add(1));
            }
        }
    }
    #[cfg(all(test, unix))]
    pub(crate) fn cancel(&self, system: &str) {
        if let Ok(handles) = self.handles.lock() {
            if let Some(SupervisorHandle030::Active(handle)) = handles.get(system) {
                handle.cancel.cancel();
            }
        }
    }
    pub(crate) async fn wait(&self, system: &str) -> Result<()> {
        let mut wake = {
            let handles = self.handles.lock().map_err(|_| registry_unavailable())?;
            match handles.get(system) {
                Some(SupervisorHandle030::Active(handle)) => handle.wake.subscribe(),
                Some(SupervisorHandle030::Finished { outcome, .. }) => {
                    return outcome.as_ref().copied().map_err(|error| (**error).clone());
                }
                None => {
                    return Err(failure(
                        "RUNTIME_UNAVAILABLE",
                        "runtime",
                        "Run supervisor is unavailable",
                    ));
                }
            }
        };
        loop {
            wake.borrow_and_update();
            if let Some(outcome) = self.outcome(system) {
                return outcome;
            }
            if wake.changed().await.is_err() {
                // Completion can close the channel just after the previous outcome read.
                return self.outcome(system).unwrap_or_else(|| {
                    Err(failure(
                        "INTERRUPTED",
                        "runtime",
                        "Supervisor wake channel closed",
                    ))
                });
            }
        }
    }
    #[cfg(test)]
    pub(crate) async fn crash_operator_fixture(&self, system: &str) {
        let task = {
            let mut handles = self.handles.lock().unwrap();
            let Some(SupervisorHandle030::Active(handle)) = handles.get_mut(system) else {
                panic!("expected an active supervisor");
            };
            handle.task.take().unwrap()
        };
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    pub(crate) fn mcp_termination_uncertain(&self, system: &str) -> bool {
        self.outcome(system).is_some_and(|outcome| {
            outcome.is_err_and(|error| error.code == "MCP_TERMINATION_UNCERTAIN")
        })
    }

    pub(crate) fn check_argentic_stop(&self, system: &str) -> Result<()> {
        match self.outcome(system) {
            Some(Err(error)) if error.code == super::ARGENTIC_STOP_CLEANUP_UNCERTAIN => Err(error),
            _ => Ok(()),
        }
    }

    pub(crate) fn outcome(&self, system: &str) -> Option<Result<()>> {
        match self.handles.lock().ok()?.get(system)? {
            SupervisorHandle030::Active(handle) => handle.reservation_error.clone().map(Err),
            SupervisorHandle030::Finished { outcome, .. } => {
                Some(outcome.as_ref().copied().map_err(|error| (**error).clone()))
            }
        }
    }
}

fn run_capacity_exhausted() -> crate::persistence::dto::EngineFailure {
    failure("RUN_CAPACITY", "start", "Active run capacity is exhausted")
}

fn registry_unavailable() -> crate::persistence::dto::EngineFailure {
    failure(
        "RUNTIME_UNAVAILABLE",
        "runtime",
        "Supervisor registry is unavailable",
    )
}

/// Called by the start integration in lot 1.5. Registration precedes both the
/// first revision read and the spawn, so concurrent validated events persist.
pub(crate) fn spawn_supervisor030(
    app: HostState,
    pool: SqlitePool,
    config: HostContext,
    tasks: StreamTasks,
    owner: EngineOwner,
    executors: Executors030,
) -> Result<()> {
    let mut handles = app
        .flow030()
        .supervisors
        .handles
        .lock()
        .map_err(|_| registry_unavailable())?;
    let handle = unattached_handle(handles.get_mut(&owner.system_start_id))?;
    let supports_hold = executors
        .agents
        .values()
        .all(|executor| executor.supports_operator_hold());
    launch_supervisor(
        handle,
        app.clone(),
        pool,
        config,
        tasks,
        owner,
        executors,
        None,
        supports_hold,
    );
    Ok(())
}

pub(crate) fn spawn_recovered_supervisors030(
    app: &HostState,
    pool: &SqlitePool,
    config: &HostContext,
    tasks: &StreamTasks,
    recovered: Vec<(flow::recovery::Adoption, Executors030)>,
) -> Result<()> {
    let mut handles = app
        .flow030()
        .supervisors
        .handles
        .lock()
        .map_err(|_| registry_unavailable())?;
    // Check the whole batch under the attachment lock before launching any work.
    let mut batch = Vec::with_capacity(recovered.len());
    let mut available: BTreeMap<_, _> = handles
        .iter_mut()
        .map(|(id, handle)| (id.as_str(), handle))
        .collect();
    for (adoption, executors) in recovered {
        let handle = unattached_handle(available.remove(adoption.owner.system_start_id.as_str()))?;
        let supports_hold = executors
            .agents
            .values()
            .all(|executor| executor.supports_operator_hold());
        batch.push((handle, adoption, executors, supports_hold));
    }
    for (handle, adoption, executors, supports_hold) in batch {
        launch_supervisor(
            handle,
            app.clone(),
            pool.clone(),
            config.clone(),
            tasks.clone(),
            adoption.owner.clone(),
            executors,
            Some(adoption),
            supports_hold,
        );
    }
    Ok(())
}

fn unattached_handle(handle: Option<&mut SupervisorHandle030>) -> Result<&mut ActiveSupervisor030> {
    let handle = handle.ok_or_else(|| {
        failure(
            "RUNTIME_UNAVAILABLE",
            "runtime",
            "Supervisor reservation is unavailable",
        )
    })?;
    if let SupervisorHandle030::Active(handle) = handle {
        if handle.task.is_none() && handle.reservation_error.is_none() {
            return Ok(handle);
        }
    }
    Err(failure(
        "CORRELATION",
        "runtime",
        "Run already has a supervisor",
    ))
}

#[allow(clippy::too_many_arguments)]
fn launch_supervisor(
    handle: &mut ActiveSupervisor030,
    app: HostState,
    pool: SqlitePool,
    config: HostContext,
    tasks: StreamTasks,
    owner: EngineOwner,
    executors: Executors030,
    adoption: Option<flow::recovery::Adoption>,
    supports_operator_hold: bool,
) {
    handle.supports_operator_hold = supports_operator_hold;
    // The configuration must be sealed when Start returns, even if the
    // supervisor task has not had its first poll yet.
    config.agent_admission.freeze();
    let receiver = handle.wake.subscribe();
    let (task_app, system, task_cancel) =
        (app, owner.system_start_id.clone(), handle.cancel.clone());
    let task = tokio::spawn(async move {
        let host = task_app.clone();
        let outcome = supervise030(
            &task_app,
            &host,
            &pool,
            &config,
            &tasks,
            &owner,
            &executors,
            receiver,
            &task_cancel,
            adoption,
        )
        .await;
        if let Err(error) = &outcome {
            let quarantine = error.code == super::ARGENTIC_STOP_CLEANUP_UNCERTAIN;
            if let Err(error) = flow::interrupt_run030(&pool, &system, quarantine).await {
                tracing::error!("Failed to mark interrupted execution: {}", error.message);
            }
        }
        #[cfg(test)]
        host.flow030()
            .operator_test_yield("supervisor.finish")
            .await;
        if let Ok(mut handles) = host.flow030().supervisors.handles.lock() {
            if let Some(handle) = handles.get_mut(&system) {
                let SupervisorHandle030::Active(active) = handle else {
                    return;
                };
                // An error may leave physical work unconfirmed. Keep capacity
                // charged for this host even after fencing the durable owner.
                let uncertain_capacity = if outcome.is_err() {
                    active.capacity.take()
                } else {
                    None
                };
                *handle = SupervisorHandle030::Finished {
                    outcome: outcome.map_err(Box::new),
                    supports_operator_hold,
                    _uncertain_capacity: uncertain_capacity,
                };
            }
        };
    });
    handle.task = Some(task);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stop_waits_for_a_reserved_supervisor_and_observes_attachment_failure() {
        let registry = Arc::new(RuntimeRegistry030::default());
        registry.reserve("run").unwrap();
        let waiting = {
            let registry = registry.clone();
            tokio::spawn(async move { registry.wait("run").await })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        registry.fail_reservation(
            "run",
            failure("INTERRUPTED", "runtime", "attachment failed"),
        );
        assert_eq!(waiting.await.unwrap().unwrap_err().code, "INTERRUPTED");
    }
}
