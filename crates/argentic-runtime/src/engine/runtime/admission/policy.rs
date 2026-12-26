//! Public host policy and process-local counters. Group names are operator
//! labels. Account identifiers, credentials and provider state stay outside.

use crate::persistence::{failure, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
};

/// Concurrent agent work across all runs sharing a host context. An absent
/// limit is unbounded. Every matching limit applies to a single reservation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentLimits {
    /// Maximum total reserved and physically active agent work.
    pub global: Option<NonZeroU32>,
    /// Independent maxima by captured harness name.
    pub harnesses: BTreeMap<String, NonZeroU32>,
    /// Shared quotas by non-sensitive host-defined label.
    pub groups: BTreeMap<String, AgentGroupLimit>,
}

/// One resource shared by the declared harnesses. Optional model names narrow
/// the group to exact matches in the frozen plan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentGroupLimit {
    /// Maximum number of concurrent reservations for this group.
    pub limit: NonZeroU32,
    /// At least one exact harness name must be supplied.
    pub harnesses: BTreeSet<String>,
    /// Empty selects all models on the listed harnesses.
    #[serde(default)]
    pub models: BTreeSet<String>,
    /// Pause new reservations in this group after a correlated transport
    /// retry reported by a running harness. Disabled when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_cooldown_ms: Option<NonZeroU32>,
}

impl AgentLimits {
    pub(super) fn validate(&self) -> Result<()> {
        fn valid(label: &str) -> bool {
            !label.is_empty() && label.trim() == label && !label.contains(char::is_control)
        }
        if self.harnesses.keys().any(|name| !valid(name))
            || self.groups.iter().any(|(name, group)| {
                !valid(name)
                    || group.harnesses.is_empty()
                    || group
                        .harnesses
                        .iter()
                        .chain(&group.models)
                        .any(|s| !valid(s))
            })
        {
            return Err(failure(
                "INPUT_LIMIT",
                "agents",
                "Agent limit labels must be nonempty and trimmed, and each group must select a harness",
            ));
        }
        Ok(())
    }
}

/// Counts for a single scope of the instantaneous agent capacity report.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentCapacityCount {
    /// Configured ceiling, if any. For runs this includes calls and approvals,
    /// which can also occupy a slot in the existing per-run work limit.
    pub limit: Option<NonZeroU32>,
    /// Reservations in preparation, active work and uncertain cleanup.
    pub active: u32,
    /// Eligible pending agent Starts observed by the supervisors.
    pub waiting: u32,
    /// Subset of active without confirmed physical termination.
    pub uncertain: u32,
    /// Time left before this group's next reservation, if delayed by a retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_remaining_ms: Option<NonZeroU32>,
}

/// Process-local, point-in-time agent demand and occupancy. Overlapping group
/// totals count work once in each matching group.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentCapacity {
    /// All runs sharing the context.
    pub global: AgentCapacityCount,
    /// Configured and currently used harnesses.
    pub harnesses: BTreeMap<String, AgentCapacityCount>,
    /// Declared resource groups.
    pub groups: BTreeMap<String, AgentCapacityCount>,
    /// Runs with reserved or waiting work, keyed by local system Start ID.
    pub runs: BTreeMap<String, AgentCapacityCount>,
}

impl From<&AgentLimits> for AgentCapacity {
    fn from(limits: &AgentLimits) -> Self {
        let count = |limit| AgentCapacityCount {
            limit,
            ..Default::default()
        };
        Self {
            global: count(limits.global),
            harnesses: limits
                .harnesses
                .iter()
                .map(|(k, v)| (k.clone(), count(Some(*v))))
                .collect(),
            groups: limits
                .groups
                .iter()
                .map(|(k, v)| (k.clone(), count(Some(v.limit))))
                .collect(),
            runs: BTreeMap::new(),
        }
    }
}
