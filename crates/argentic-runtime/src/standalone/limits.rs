//! Host-local capacity measurement, independent of durable flow progress.
use super::{failure, Host, Result};
use crate::host::{AgentCapacity, AgentLimits};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::num::{NonZeroU32, NonZeroU64};

/// Host policy for concurrent work and unprocessed delivery requests.
/// Omitted fields keep their normal host defaults.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct HostLimits {
    /// Simultaneous Start requests, including commit readback.
    pub max_in_flight_starts: Option<NonZeroU32>,
    /// Active runs, including reserved and unconfirmed slots.
    pub max_active_runs: Option<NonZeroU32>,
    /// Active work per run, including calls and human approvals.
    pub max_active_work_per_run: Option<NonZeroU32>,
    /// Per-run unprocessed messages and their payload bytes.
    pub delivery_backlog: Option<DeliveryBacklogLimits>,
    /// Active agents across all workflows attached to this host.
    pub agents: AgentLimits,
}

/// Both dimensions of the per-run external delivery backlog.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliveryBacklogLimits {
    /// Maximum unprocessed messages.
    pub messages: NonZeroU32,
    /// Maximum combined message bytes.
    pub bytes: NonZeroU64,
}

/// Approximate occupancy at read time. Capacity can change before Start.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HostCapacity {
    /// Once true, no new Start can be admitted on this host.
    #[serde(default)]
    pub shutdown_started: bool,
    /// Available concurrent Start attempts. Zero during shutdown, null if unbounded.
    pub available_start_slots: Option<u32>,
    /// Available run slots. Zero during shutdown, null if unbounded.
    pub available_run_slots: Option<u32>,
    /// Maximum active work per run, including calls and approvals.
    pub max_active_work_per_run: Option<NonZeroU32>,
    /// Occupancy and pending demand across all runs in this host.
    pub agents: AgentCapacity,
}

impl Host {
    /// Configure admission and backlog policy in one operation before Start.
    /// With restart recovery, refuse an undersized policy before transferring
    /// any ownership. The individual setters retain their existing semantics.
    pub fn with_limits(mut self, limits: HostLimits) -> Result<Self> {
        if let Some(max) = limits.max_in_flight_starts {
            self = self.with_max_in_flight_starts(max)?;
        }
        if let Some(max) = limits.max_active_runs {
            self = self.with_max_active_runs(max)?;
        }
        if let Some(max) = limits.max_active_work_per_run {
            self = self.with_max_active_work_per_run(max);
        }
        if let Some(backlog) = limits.delivery_backlog {
            self = self.with_delivery_backlog_limits(backlog.messages, backlog.bytes)?;
        }
        self.protect_recovery_capacity = true;
        self.with_agent_limits(limits.agents)
    }

    pub(super) async fn check_recovery_limits(&self, candidates: &[i64]) -> Result<()> {
        if !self.protect_recovery_capacity {
            return Ok(());
        }
        let slots = self.engine.flow030().supervisors.available_run_slots();
        if slots.is_some_and(|n| candidates.len() > n as usize) {
            return Err(failure(
                "RUN_CAPACITY",
                "maxActiveRuns",
                "More runs are awaiting recovery than this limit permits. Raise maxActiveRuns and reopen.",
            ));
        }
        // A prior handoff can still occupy a per-run slot after adoption.
        // Count the physical settled effects, including an approval whose
        // clock record has yet to open. Pending work may simply queue.
        if let Some(limit) = self.context.max_active_work_per_run {
            for rowid in candidates {
                let active: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM engine_start030_requests c
                     JOIN engine_flow030_runs r USING(system_id,invocation_id)
                     JOIN json_each(r.state_json, '$.activations') a
                     JOIN engine_flow030_outbox e ON e.system_id=c.system_id
                        AND e.invocation_id=c.invocation_id AND e.effect_id=a.value ->> '$.startEffectId'
                     WHERE c.rowid=? AND a.value ->> '$.physical'=1 AND e.status='settled'",
                ).bind(rowid).fetch_one(&self.pool).await?;
                if active > i64::from(limit.get()) {
                    return Err(failure(
                        "RUN_CAPACITY",
                        "maxActiveWorkPerRun",
                        "An unfinished run has more active work than this limit permits. Raise maxActiveWorkPerRun and reopen.",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Share a set of agent concurrency limits across all supervised runs.
    /// Configure once before the first reservation, including recovery.
    pub fn with_agent_limits(mut self, limits: AgentLimits) -> Result<Self> {
        self.context = self.context.with_agent_limits(limits)?;
        Ok(self)
    }

    /// Get current agent demand and occupancy without contacting any harness.
    pub fn agent_capacity(&self) -> AgentCapacity {
        self.context.agent_capacity()
    }

    /// Sample local admission capacity. The durable run inventory remains
    /// authoritative for shutdown and restart decisions.
    pub fn capacity(&self) -> HostCapacity {
        let shutdown_started = self.shutdown_started();
        let available = |slots| if shutdown_started { Some(0) } else { slots };
        HostCapacity {
            shutdown_started,
            available_start_slots: available(
                self.start_slots
                    .as_ref()
                    .map(|s| s.available_permits() as u32),
            ),
            available_run_slots: available(self.engine.flow030().supervisors.available_run_slots()),
            max_active_work_per_run: self.context.max_active_work_per_run,
            agents: self.agent_capacity(),
        }
    }
}
