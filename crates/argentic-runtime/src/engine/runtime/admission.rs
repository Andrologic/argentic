//! Nonblocking host-wide admission at the boundary between the durable
//! outbox and the provider handoff. No lock is held across an await.

mod policy;
mod queue;

pub use policy::{AgentCapacity, AgentCapacityCount, AgentGroupLimit, AgentLimits};
use queue::Queue;

use crate::{
    engine::flow::{DispatchCapacity030, NativeDispatchInspection030},
    persistence::{
        failure,
        flow030::{FlowEffect030, FlowEffectKind030},
        Result,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::{Arc, Mutex, MutexGuard, Weak},
    time::Duration,
};
use tokio::sync::Notify;

#[derive(Clone, Default)]
pub(crate) struct AgentAdmission(Arc<Mutex<Queue>>);

impl AgentAdmission {
    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn configure(&self, limits: AgentLimits) -> Result<()> {
        limits.validate()?;
        self.lock().configure(limits)
    }

    pub(crate) fn snapshot(&self) -> AgentCapacity {
        self.lock().snapshot()
    }

    pub(super) fn freeze(&self) -> Arc<AgentLimits> {
        self.lock().freeze()
    }

    pub(super) fn attach(&self, system: &str, work_limit: Option<NonZeroU32>) -> RunAdmission {
        RunAdmission {
            scheduler: self.clone(),
            run: Arc::new(Run {
                system: system.into(),
                work_limit,
                wake: Arc::new(Notify::new()),
            }),
            limits: self.freeze(),
            bindings: None,
        }
    }
}

struct Run {
    system: String,
    work_limit: Option<NonZeroU32>,
    wake: Arc<Notify>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Scope {
    Harness(String),
    Group(String),
}

struct Resources {
    harness: String,
    scopes: Vec<Scope>,
}

impl Resources {
    fn groups(&self) -> impl Iterator<Item = &String> {
        self.scopes.iter().filter_map(|scope| match scope {
            Scope::Group(name) => Some(name),
            Scope::Harness(_) => None,
        })
    }

    fn captured(limits: &AgentLimits, harness: String, model: &str) -> Self {
        let mut scopes = vec![Scope::Harness(harness.clone())];
        for (name, group) in &limits.groups {
            if group.harnesses.contains(&harness)
                && (group.models.is_empty() || group.models.contains(model))
            {
                scopes.push(Scope::Group(name.clone()));
            }
        }
        Self { harness, scopes }
    }
}

#[derive(Clone)]
struct Candidate {
    effect: String,
    resources: Arc<Resources>,
}

/// A supervisor can have one queued turn, regardless of fanout. The plan is
/// verified by inspection and stable for the lifetime of this owner.
pub(super) struct RunAdmission {
    scheduler: AgentAdmission,
    run: Arc<Run>,
    limits: Arc<AgentLimits>,
    bindings: Option<BTreeMap<String, Arc<Resources>>>,
}

impl RunAdmission {
    pub(super) fn wake(&self) -> Arc<Notify> {
        self.run.wake.clone()
    }

    pub(super) fn remaining(&self) -> Option<Duration> {
        if self.limits.groups.is_empty() {
            return None;
        }
        self.scheduler.lock().remaining(&self.run)
    }

    fn binding(&mut self, plan: &str, name: &str) -> Result<Arc<Resources>> {
        #[derive(serde::Deserialize)]
        struct Plan {
            agents: Vec<Agent>,
        }
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Agent {
            agent_name: String,
            harness: String,
            model_name: String,
        }
        if self.bindings.is_none() {
            let plan: Plan = serde_json::from_str(plan)?;
            self.bindings = Some(
                plan.agents
                    .into_iter()
                    .map(|agent| {
                        let resources =
                            Resources::captured(&self.limits, agent.harness, &agent.model_name);
                        (agent.agent_name, Arc::new(resources))
                    })
                    .collect(),
            );
        }
        self.bindings
            .as_ref()
            .and_then(|b| b.get(name))
            .cloned()
            .ok_or_else(|| {
                failure(
                    "CORRELATION",
                    "agents",
                    "Agent has no frozen resource binding",
                )
            })
    }

    /// Keep a durable prefix of dispatchable agent alternatives. A non-agent
    /// effect cuts the prefix, unless it is a delivery to a deferred Start.
    /// Later Starts still count towards observed demand.
    pub(super) fn offer(
        &mut self,
        inspection: &NativeDispatchInspection030,
        pending: &[FlowEffect030],
        starts_allowed: bool,
    ) -> Result<DispatchCapacity030> {
        let mut deferred = BTreeSet::new();
        let mut candidates = Vec::new();
        let mut available = 0;
        let mut prefix = starts_allowed;
        for effect in pending {
            match &effect.kind {
                FlowEffectKind030::Start {
                    agent: Some(agent), ..
                } => {
                    let resources = self.binding(&inspection.capture.compiled_plan_json, agent)?;
                    deferred.insert(effect.id.clone());
                    candidates.push(Candidate {
                        effect: effect.id.clone(),
                        resources,
                    });
                    if prefix {
                        available += 1;
                    }
                }
                FlowEffectKind030::Steer { work, .. }
                    if deferred.contains(&work.start_effect_id) => {}
                _ => prefix = false,
            }
        }
        if let Some(grant) = self
            .scheduler
            .lock()
            .offer(&self.run, candidates, available)
        {
            deferred.remove(&grant);
        }
        Ok(DispatchCapacity030::new(starts_allowed, deferred))
    }

    pub(super) fn take(&self, effect: &str) -> Result<AgentPermit> {
        let candidate = self.scheduler.lock().take(&self.run, effect)?;
        let resources = candidate.resources;
        let retry = resources
            .groups()
            .any(|group| self.limits.groups[group].retry_cooldown_ms.is_some())
            .then(|| {
                Arc::new(RetryBinding {
                    scheduler: self.scheduler.clone(),
                    resources: resources.clone(),
                })
            });
        Ok(AgentPermit {
            scheduler: self.scheduler.clone(),
            run: self.run.clone(),
            resources,
            retry,
            live: false,
        })
    }

    pub(super) fn withdraw(&self) {
        self.scheduler.lock().withdraw(&self.run);
    }
}

impl Drop for RunAdmission {
    fn drop(&mut self) {
        self.withdraw();
    }
}

struct RetryBinding {
    scheduler: AgentAdmission,
    resources: Arc<Resources>,
}

/// Only an active reservation can signal a retry. The signal has no
/// provider-controlled parameters, and cannot keep a permit alive.
#[derive(Clone, Default)]
pub(crate) struct RetrySignal(Weak<RetryBinding>);

impl RetrySignal {
    pub(crate) fn enabled(&self) -> bool {
        self.0.strong_count() > 0
    }

    pub(crate) fn report(&self) {
        if let Some(binding) = self.0.upgrade() {
            binding.scheduler.lock().provider_retry(&binding.resources);
        }
    }
}

/// Before handoff, dropping a reservation simply returns the slot. Thereafter
/// only a confirmed join releases it, including on supervisor cancellation.
pub(super) struct AgentPermit {
    scheduler: AgentAdmission,
    run: Arc<Run>,
    resources: Arc<Resources>,
    retry: Option<Arc<RetryBinding>>,
    live: bool,
}

impl AgentPermit {
    pub(super) fn retry_signal(&self) -> RetrySignal {
        self.retry
            .as_ref()
            .map_or_else(RetrySignal::default, |binding| {
                RetrySignal(Arc::downgrade(binding))
            })
    }

    pub(super) fn harness(&self) -> &str {
        &self.resources.harness
    }

    pub(super) fn admitted(&mut self) {
        self.live = true;
    }

    pub(super) fn joined(&mut self) {
        self.live = false;
    }
}

impl Drop for AgentPermit {
    fn drop(&mut self) {
        self.retry.take();
        self.scheduler
            .lock()
            .retire(&self.run, &self.resources, self.live);
    }
}

#[cfg(test)]
mod tests;
