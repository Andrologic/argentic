use super::{Event, Failure, Harness, Hook, Instance, ProviderUsage, RunResources, Work, WorkPort};
use crate::{
    providers::{Message, ProviderError, ToolCall, ToolDefinition},
    tools::Page,
};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

struct ChildUsage(mpsc::Sender<ProviderUsage>);

#[async_trait::async_trait]
impl WorkPort for ChildUsage {
    async fn event(&self, event: Event<'_>, _: &CancellationToken) -> Result<(), Failure> {
        if let Event::ProviderUsage(usage) = event {
            self.0.send(usage).await.map_err(|_| Failure::Cancelled)?;
        }
        Ok(())
    }
}

pub(super) const TOOL: &str = "delegate";
pub(super) const FINAL_TURN: &str = "This is your last turn. Reply to the parent now with verified findings and any gaps. Do not call more tools.";
const MAX_CHILD_TURNS: u32 = 8;
const SUBMISSION_RESERVED: &str = "No sub-agent result. The last turn or request is reserved for your required submission. Call agsdl_submit_result now with verified findings and any gaps.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    task: String,
}

pub(super) enum DelegateError {
    Tool(String),
    Budget(Failure),
}

impl From<String> for DelegateError {
    fn from(error: String) -> Self {
        Self::Tool(error)
    }
}

pub(super) fn definition() -> ToolDefinition {
    ToolDefinition {
        name: TOOL.into(),
        description: "Assign a read-only investigation to a fresh sub-agent. Returns its final reply when it ends. Supply the relevant context in the task.".into(),
        parameters: json!({
            "type":"object","required":["task"],"additionalProperties":false,
            "properties":{"task":{"type":"string"}}
        }),
    }
}

impl Instance<'_> {
    pub(super) async fn delegate(
        &self,
        work: &Work,
        call: &ToolCall,
    ) -> Result<Page, DelegateError> {
        if !self.harness.delegation || !self.harness.registry.may_delegate() {
            return Err(DelegateError::Tool("Delegation permission denied".into()));
        }
        let args: Arguments = serde_json::from_str(&call.arguments)
            .map_err(|_| "Invalid delegation arguments".to_owned())?;
        if args.task.trim().is_empty() || args.task.len() > 8192 {
            return Err(DelegateError::Tool(
                "Supply a task between 1 and 8192 bytes".into(),
            ));
        }
        let turns = self
            .check_delegate_budget()
            .map_err(DelegateError::Budget)?;
        // Delegation is synchronous. Only the child can spend turns here,
        // but an approval, a retry or another work can also spend requests.
        let mut child_turns = MAX_CHILD_TURNS;
        if work.submission_required {
            self.delivery
                .reserve_main_attempt()
                .map_err(|error| DelegateError::Budget(error.into()))?;
            self.budget()
                .map_err(DelegateError::Budget)?
                .submission_reserved = true;
            child_turns = child_turns.min(turns - 1);
            if child_turns == 0 || self.delivery.remaining_attempts() <= 1 {
                return Err(DelegateError::Tool(SUBMISSION_RESERVED.into()));
            }
        }
        let authorized = self
            .harness
            .registry
            .authorize_delegate(call, self.cancel)
            .await;
        self.check_review_budget().map_err(DelegateError::Budget)?;
        authorized?;
        if work.submission_required && self.delivery.remaining_attempts() <= 1 {
            return Err(DelegateError::Tool(SUBMISSION_RESERVED.into()));
        }
        let registry = self.harness.registry.read_only_child()?;
        // Child tools still consult the same host ceiling. Request hooks and
        // the parent's port would mix the child and parent conversations.
        let harness = Harness::new(
            self.harness.provider.clone(),
            Arc::new(registry),
            self.harness.settings.clone(),
        )
        .with_provider_credential(self.harness.provider_credential.clone())
        .with_inline_think_stripping(self.harness.strip_inline_think)
        .with_context_window(self.harness.context_window)
        .with_hook(Arc::new(ChildToolHooks(self.harness.hooks.clone())));
        let child = Work {
            model: work.model.clone(),
            reasoning_effort: work.reasoning_effort.clone(),
            messages: vec![
                Message::System("Investigate the task using the available read tools. Reply to the parent with your findings. You have a fresh conversation and cannot change files or call external tools.".into()),
                Message::User(args.task),
            ],
            submission_required: false,
            max_corrections: 0,
        };
        let cancel = self.cancel.child_token();
        let budget = self.budget.clone();
        let output = self.output.clone();
        let tracker = self.tracker.clone();
        let (send_usage, mut usage) = mpsc::channel(1);
        // Keep the child future and its blocking workers in the parent's tracker.
        let mut child_task = self.tracker.spawn(async move {
            let (_send, inbox) = mpsc::channel(1);
            let resources = RunResources {
                budget,
                output,
                parent_tracker: Some(&tracker),
            };
            harness
                .run_with_budget(
                    child,
                    &ChildUsage(send_usage),
                    inbox,
                    cancel,
                    resources,
                    child_turns,
                )
                .await
        });
        let result = loop {
            tokio::select! {
                biased;
                Some(entry) = usage.recv() => self.port.event(Event::ProviderUsage(entry), self.cancel).await.map_err(DelegateError::Budget)?,
                result = &mut child_task => break result,
            }
        };
        if let Err(limit) = self.check_delegate_budget() {
            let failure = match &result {
                Ok(report) if matches!(report.outcome, Err(Failure::MissingUsage)) => {
                    Failure::MissingUsage
                }
                _ => limit,
            };
            return Err(DelegateError::Budget(failure));
        }
        let result = result.map_err(|_| "Sub-agent task failed".to_owned())?;
        result.outcome.map_err(|error| {
            match error {
                Failure::Cancelled => "Sub-agent cancelled",
                Failure::TurnLimit if child_turns < MAX_CHILD_TURNS => SUBMISSION_RESERVED,
                Failure::Provider(ProviderError::RequestLimit | ProviderError::RunRequestLimit)
                    if work.submission_required =>
                {
                    SUBMISSION_RESERVED
                }
                _ => "Sub-agent failed",
            }
            .to_owned()
        })?;
        let text = result
            .messages
            .iter()
            .rev()
            .find_map(|message| match message {
                Message::Assistant { text, calls, .. } if calls.is_empty() => Some(text.as_str()),
                _ => None,
            })
            .unwrap_or_default();
        self.output
            .one_shot(text, &call.id)
            .map_err(|error| error.to_string().into())
    }

    fn check_delegate_budget(&self) -> Result<u32, Failure> {
        let min_output = self.harness.provider.min_output_tokens();
        let budget = self.budget()?;
        if budget.review_overrun
            || budget
                .tokens
                .is_some_and(|tokens| tokens == 0 || tokens < u64::from(min_output))
        {
            return Err(Failure::TokenLimit);
        }
        if budget.turns == 0 {
            return Err(Failure::TurnLimit);
        }
        Ok(budget.turns)
    }
}

struct ChildToolHooks(Vec<Arc<dyn Hook>>);

#[async_trait::async_trait]
impl Hook for ChildToolHooks {
    async fn before_tool_call(
        &self,
        turn: u32,
        call: &ToolCall,
        cancel: &CancellationToken,
    ) -> Result<(), super::Failure> {
        for hook in &self.0 {
            hook.before_tool_call(turn, call, cancel).await?;
        }
        Ok(())
    }
}
