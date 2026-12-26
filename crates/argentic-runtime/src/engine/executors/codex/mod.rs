//! Codex executor admission and run-owned state.
#[cfg(test)]
use crate::agsdl_host_codex::profile;
use crate::{
    agsdl_host_action_approval030::CommandApprovals030,
    agsdl_host_runtime030::{AgentExecutor030, AgentWork030, WorkEventSink030},
    agsdl_host_work_admission030::{AttestedWorkPolicy030, PreparedEffectiveAgentWork030},
    host::HostContext,
    persistence::{failure, Result as HostResult},
};
use futures::future::BoxFuture;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

pub(crate) mod admission;
pub(crate) mod approvals;
pub(crate) mod bindings;
pub(crate) mod registration;

mod context;
mod session;
mod signals;
mod steer;
mod turn;
mod usage;

#[cfg(test)]
pub(in crate::engine) mod protocol_tests;
#[cfg(test)]
pub(crate) use protocol_tests::completed_work_fixture;

pub(crate) use crate::agsdl_host_agent_mcp030 as mcp;

type AdapterSink030 = Arc<
    dyn Fn(
            Value,
            CancellationToken,
        )
            -> BoxFuture<'static, HostResult<crate::persistence::work_dto030::ProtocolDecision030>>
        + Send
        + Sync,
>;

/// Owned by one run's supervisor. Clones share its instance-to-thread map;
/// joining all work and dropping the supervisor releases those references.
#[derive(Clone)]
pub(in crate::engine) struct CodexExecutor030 {
    config: HostContext,
    threads: Arc<Mutex<BTreeMap<(String, String), String>>>,
    usage: usage::Ledger,
    approvals: Option<Arc<dyn CommandApprovals030>>,
    has_mcp_equipment: bool,
    #[cfg(test)]
    pub(in crate::engine) test_profile: Option<profile::Profile>,
}
impl CodexExecutor030 {
    pub(in crate::engine) fn new(config: impl Into<HostContext>) -> Self {
        Self {
            config: config.into(),
            threads: Default::default(),
            usage: Default::default(),
            approvals: None,
            has_mcp_equipment: false,
            #[cfg(test)]
            test_profile: None,
        }
    }
    pub(in crate::engine) fn with_approvals(
        mut self,
        approvals: Arc<dyn CommandApprovals030>,
    ) -> Self {
        self.approvals = Some(approvals);
        self
    }
    fn with_mcp_equipment(mut self, document: &Value) -> Self {
        self.has_mcp_equipment = document["agents"].as_object().is_some_and(|agents| {
            agents
                .values()
                .filter(|agent| agent["harness"] == "codex")
                .any(|agent| {
                    agent["mcpServers"]
                        .as_array()
                        .is_some_and(|servers| !servers.is_empty())
                })
        });
        self
    }
    #[cfg(all(test, unix))]
    pub(in crate::engine) fn test_thread_references(
        &self,
    ) -> std::sync::Weak<Mutex<BTreeMap<(String, String), String>>> {
        Arc::downgrade(&self.threads)
    }
}

impl AgentExecutor030 for CodexExecutor030 {
    fn supports_operator_hold(&self) -> bool {
        !self.has_mcp_equipment
    }
    fn prepare(&self, work: PreparedEffectiveAgentWork030) -> HostResult<AttestedWorkPolicy030> {
        if approvals::enabled(work.policy()) && self.approvals.is_none() {
            return Err(failure(
                "HARNESS_CAPABILITY",
                "/permissions",
                "Native action approvals require the human request port",
            ));
        }
        admission::prepare(work)
    }
    fn run(
        &self,
        work: AgentWork030,
        events: WorkEventSink030,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, HostResult<()>> {
        let this = self.clone();
        Box::pin(async move { this.execute(work, events, cancel).await })
    }
}

fn missing(field: &str) -> crate::persistence::dto::EngineFailure {
    failure(
        "CORRELATION",
        field,
        "Required Codex work input is absent or invalid",
    )
}
