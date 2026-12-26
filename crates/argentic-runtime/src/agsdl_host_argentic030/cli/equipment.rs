//! The CLI receives a fixed catalogue for one work. Argentic retains the
//! original server sessions, credentials, native tool IDs and policy leases.
use super::{
    super::{
        approval::ToolApprovals, open_extra_root, publication, submission_schema, tools::Tools,
        WorkInput,
    },
    admission, missing, required, AgentWork030, Executor, Result, Reviewer, ShellNetwork,
};
use crate::{
    agsdl_host_agent_mcp030::{Equipment, MissingApproval},
    agsdl_host_content030::Sources030,
    persistence::flow030::FlowPlan030,
};
use argentic_harness::tools::{Extensions, Registry};
use serde_json::Value;
use std::sync::{atomic::AtomicU64, Arc};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

pub(super) struct WorkTools {
    pub registry: Arc<Registry>,
    sources: Arc<Mutex<Sources030>>,
    extensions: Option<Arc<Tools>>,
}

impl WorkTools {
    pub async fn check_ceiling(&self) -> Result<()> {
        self.sources.lock().await.check_ceiling().await
    }

    pub async fn close(self) -> Result<()> {
        if let Some(tools) = self.extensions {
            tools.close().await?;
        }
        Ok(())
    }
}

impl Executor {
    pub(super) async fn equip(
        &self,
        work: &AgentWork030,
        plan: &FlowPlan030,
        document: &Value,
        mut input: WorkInput,
        credential: Option<String>,
        cancel: &CancellationToken,
    ) -> Result<WorkTools> {
        let pointer = admission::agent_pointer(work.attempt.agent());
        let policy = self.tool_policy(&work.policy, &pointer)?;
        let schema = submission_schema(&input.definition, &input.contract);
        let mut roots = vec![input.root];
        for path in policy.extra {
            let directory = open_extra_root(&path)?;
            roots.push((path, directory));
        }
        let mut registry = Registry::with_open_roots(roots, policy.layers, schema)
            .map_err(|_| missing("toolRegistry"))?;
        if input.writable && policy.writes {
            registry = registry.with_writes().with_publication_journal(Arc::new(
                publication::Journal::new(work, cancel.clone()),
            ));
        }
        if policy.shell {
            registry = registry
                .with_shell()
                .with_shell_network(ShellNetwork::Intercept);
        }
        let person =
            (work.policy.reviewer() == Some(Reviewer::Person)).then(|| self.approvals.clone());
        registry = registry
            .with_direct_read_tracking(credential.as_deref())
            .with_repository_credentials(&credential.as_deref().into_iter().collect::<Vec<_>>())
            .with_authorizer(Arc::new(ToolApprovals {
                approvals: person.clone(),
                person: Some(self.approvals.clone()),
                live_policy: self.approvals.clone(),
                attempt: work.attempt.clone(),
                sequence: AtomicU64::new(0),
                credential: credential.clone(),
                model: false,
                network: tokio::sync::mpsc::channel(1).0,
            }));

        let skills = input.sources.skills().await?;
        let sources = Arc::new(Mutex::new(input.sources));
        let mcp = input.definition["mcpServers"]
            .as_array()
            .is_some_and(|servers| !servers.is_empty());
        if !mcp && skills.is_empty() {
            return Ok(WorkTools {
                registry: Arc::new(registry),
                sources,
                extensions: None,
            });
        }
        let scope = serde_json::from_str(required(&input.private, "callScopeJson")?)?;
        let authored_budget = plan.steps.iter().any(|step| {
            Some(&step.address) == work.attempt.work().step.as_ref()
                && step.timeout_ms_json.is_some()
        });
        let equipment = Equipment::discover(
            &self.host,
            work,
            document,
            &input.definition,
            &scope,
            !input.writable,
            authored_budget,
            person,
            true,
            MissingApproval::OmitTool,
            cancel,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            None,
        )
        .await?;
        let mut definitions = Tools::skills_definition(&skills);
        // CLI tool permissions are fixed for the process. Do not advertise a
        // dynamic search tool whose results would require widening that list.
        let tools = Arc::new(Tools::new(
            sources.clone(),
            skills,
            Box::pin(std::future::ready(Ok(equipment))),
            cancel.clone(),
            credential,
            Some(false),
            0,
        ));
        if tools.prepare(cancel).await.is_err() {
            tools.close().await?;
            return Err(missing("toolRegistry"));
        }
        definitions.extend(tools.definitions());
        match registry.with_extensions(definitions, tools.clone()) {
            Ok(registry) => Ok(WorkTools {
                registry: Arc::new(registry),
                sources,
                extensions: Some(tools),
            }),
            Err(_) => {
                tools.close().await?;
                Err(missing("toolRegistry"))
            }
        }
    }
}
