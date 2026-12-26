use std::{borrow::Cow, time::Duration};

use serde_json::Value;
use tokio::time::{self, Instant};
use tracing::Instrument;

use super::{
    compaction, delegate, missing_submission_prompt, plan, shell_output, BatchOutcome, Decision,
    Event, Failure, Finish, Harness, Instance, Message, Outcome, PlanMode, Proposal, ProviderError,
    Response, ReviewBudget, TurnAttempt, Work, CREDENTIAL_ARGUMENTS, PLAN_REQUIRED, SUBMIT_RESULT,
};
use crate::{
    providers::{ModelName, ToolDefinition, LM_STUDIO_ENGINE_INTERRUPTION},
    tools::Registry,
};

const MAX_INTERRUPTION_RETRIES: u32 = 2;
const MAX_LENGTH_RETRIES: u32 = 2;
const FALLBACK_OUTPUT_TOKENS: u32 = 4_096;
pub(super) const CONTEXT_MARGIN_TOKENS: u32 = 16;

/// The smallest output worth a retry instead of compaction.
pub(super) fn useful_output(requested: u32) -> u32 {
    FALLBACK_OUTPUT_TOKENS.min(requested / 2).max(1)
}
const LENGTH_PROMPT: &str = "The previous response was cut off and none of its tool calls ran. Continue the mission from the last completed step. Keep text short and split large writes or edits into smaller tool calls.";
pub(super) const SUBMISSION_BUDGET_PROMPT: &str = "Few turns or requests remain. Call agsdl_submit_result before the budget runs out. Include what you verified and what remains unfinished.";
pub(super) const TEXTUAL_CALL_PROMPT: &str = "The last reply contained a tool call written as text. It did not run. Send the call using the actual tool interface.";

const MAX_TEXTUAL_CALL_REMINDERS: u32 = 3;
const REVIEW_ACTIONS: &str = "Result not submitted. Review the tool results first. Actions after the submission did not run. Complete any remaining actions, then submit separately or report a blocker.";
const STALE_SHELL: &str = "Earlier shell results predate a workspace change. Rerun only checks affected by later edits, or report what remains unverified. A check's own output files do not invalidate it.";

pub(super) fn settings_output_ceiling(harness: &Harness, model: &ModelName) -> u32 {
    let name = model.model().rsplit('/').next().unwrap_or_default();
    let model_limit = match name {
        "deepseek-chat" | "claude-3-5-haiku" => 8_192,
        "gpt-4-1106-preview" | "gpt-4-0125-preview" => 4_096,
        name if name.starts_with("claude-3-5-haiku-") => 8_192,
        name if name == "gpt-4-turbo"
            || name.starts_with("gpt-4-turbo-")
            || name == "gpt-3.5-turbo"
            || name.starts_with("gpt-3.5-turbo-") =>
        {
            4_096
        }
        _ => u32::MAX,
    };
    harness.settings.limit("maxOutputTokens").min(model_limit)
}

struct TurnTools<'a> {
    base: Cow<'a, [ToolDefinition]>,
    dynamic: bool,
    ready: bool,
    shell_output: bool,
    // Both cached sizes exclude shell_output. Compaction can make the
    // schema necessary after extension discovery, even during a retry.
    base_bytes: usize,
    revision: Option<u64>,
    active: Vec<ToolDefinition>,
    active_bytes: usize,
}

pub(super) fn base_tools(
    registry: &Registry,
    mode: PlanMode,
    delegation: bool,
) -> Cow<'_, [ToolDefinition]> {
    let mut base = Cow::Borrowed(registry.tool_definitions());
    if mode != PlanMode::Off {
        base.to_mut().push(plan::definition());
    }
    if delegation && registry.may_delegate() {
        base.to_mut().push(delegate::definition());
    }
    base
}

impl<'a> TurnTools<'a> {
    fn new(harness: &'a Harness) -> Self {
        let base = base_tools(&harness.registry, harness.plan, harness.delegation);
        let base_bytes = compaction::tool_bytes(&base);
        Self {
            base,
            base_bytes,
            shell_output: false,
            revision: None,
            active: Vec::new(),
            active_bytes: 0,
            dynamic: harness
                .registry
                .extension_definitions_change_between_turns(),
            ready: false,
        }
    }

    async fn prepare(&mut self, instance: &Instance<'_>) -> Result<usize, Failure> {
        let registry = &instance.harness.registry;
        if !instance.plan_locked && !self.ready {
            registry
                .prepare_extensions(instance.cancel)
                .await
                .map_err(Failure::Port)?;
            if !self.dynamic {
                let extensions = registry.extension_definitions();
                if !extensions.is_empty() {
                    self.base_bytes += compaction::tool_bytes(&extensions);
                    self.base.to_mut().extend(extensions);
                }
            }
            self.ready = true;
        }
        if self.ready && self.dynamic {
            let revision = registry.extension_definition_revision();
            if revision.is_none() || revision != self.revision {
                let extensions = registry.extension_definitions();
                self.active_bytes = self.base_bytes + compaction::tool_bytes(&extensions);
                self.active.clear();
                if !extensions.is_empty() {
                    self.active.extend_from_slice(&self.base);
                    self.active.extend(extensions);
                }
                self.revision = revision;
            }
            if !self.active.is_empty() {
                return Ok(self.active_bytes);
            }
        }
        Ok(self.base_bytes)
    }

    fn definitions(&self) -> &[ToolDefinition] {
        if self.active.is_empty() {
            &self.base
        } else {
            &self.active
        }
    }

    fn enable_shell_output(&mut self) {
        if !self.shell_output {
            let tool = shell_output::definition();
            if !self.active.is_empty() {
                // Keep the order identical when the extension revision changes.
                self.active.insert(self.base.len(), tool.clone());
            }
            self.base.to_mut().push(tool);
            self.shell_output = true;
        }
    }
}

struct Dispatched {
    accepted: Option<Value>,
    response_index: usize,
    attempted_calls: usize,
}

impl Instance<'_> {
    pub(super) async fn execute(&mut self, work: &mut Work) -> Result<Outcome, Failure> {
        let delivery = self.budget()?.delivery();
        self.delivery = delivery;
        let mut tools = TurnTools::new(self.harness);
        let mut truncated = 0;
        let mut budget_reminded = false;
        let mut textual_call_reminders = 0;
        for turn in 1..=self.turn_limit {
            let (remaining, max_output) = self.start_turn()?;
            if turn == 1 {
                self.prune_start_history(work).await?;
            }
            if !budget_reminded
                && turn > 1
                && work.submission_required
                && !self.plan_locked
                && (self.turn_limit - turn < 3
                    || self.budget()?.turns < 3
                    || self.delivery.remaining_attempts() <= 3)
            {
                budget_reminded = true;
                self.remind(work, SUBMISSION_BUDGET_PROMPT);
            }
            let mut response = self
                .request_turn(turn, work, &mut tools, remaining, max_output)
                .await?;
            let definitions = tools.definitions();
            let mut finish = response.finish;
            if finish == Finish::Length {
                if truncated == MAX_LENGTH_RETRIES || !self.can_continue(turn)? {
                    return Err(Failure::TokenLimit);
                }
                truncated += 1;
                self.remind(work, LENGTH_PROMPT);
                self.collect_steer().await?;
                continue;
            }
            truncated = 0;
            let mut retry_textual_call = false;
            let forced = self.force_submission;
            if response.calls.is_empty() && matches!(finish, Finish::Stop | Finish::ToolCalls) {
                if let Some(parsed) = super::output::textual_calls(&response.text, definitions) {
                    let prose = parsed.prose.to_owned();
                    if let Some(calls) = self
                        .harness
                        .settings
                        .recover_textual_tool_calls
                        .then(|| {
                            parsed.recover(
                                self.textual_call_nonce,
                                turn,
                                self.harness.provider_credential.as_deref(),
                                &work.messages,
                            )
                        })
                        .flatten()
                    {
                        self.discard_response_text();
                        self.text.push_str(&prose);
                        response.text = prose;
                        response.calls = calls;
                        response.replay = None;
                    } else if textual_call_reminders < MAX_TEXTUAL_CALL_REMINDERS
                        && self.can_continue(turn)?
                        && self.delivery.remaining_attempts() > 0
                    {
                        retry_textual_call = true;
                        self.discard_response_text();
                    } else {
                        self.port
                            .event(Event::TextualToolCallUnexecuted { turn }, self.cancel)
                            .await?;
                        finish = Finish::Stop;
                    }
                } else if finish == Finish::ToolCalls {
                    return Err(ProviderError::Invalid(
                        "Tool call finish without a tool call".into(),
                    )
                    .into());
                }
            }
            self.port
                .assistant_message(turn, &response.text, self.cancel)
                .await?;
            let dispatched = self.dispatch(turn, work, definitions, response).await?;
            for hook in &self.harness.hooks {
                hook.finish_turn(turn, self.cancel).await?;
            }
            self.active()?;
            if let Some(submission) = dispatched.accepted {
                return Ok(Outcome {
                    text: std::mem::take(&mut self.text),
                    submission: Some(submission),
                });
            }
            if self.can_continue(turn)? && self.collect_steer().await? {
                self.repetition = Default::default();
                continue;
            }
            let attempted = dispatched.attempted_calls;
            if self.correction_start.is_some() {
                // Only a controller correction has its own retry budget.
                // A submission blocked by the plan never reached it.
                self.repetition = Default::default();
            } else if attempted > 0 {
                let [Message::Assistant { calls, .. }, results @ ..] =
                    &work.messages[dispatched.response_index..]
                else {
                    return Err(Failure::Port("Missing recorded tool exchange".into()));
                };
                // Compare only calls attempted before a skipped suffix.
                if self
                    .repetition
                    .observe(&calls[..attempted], &results[..attempted])?
                {
                    self.remind(
                        work,
                        if work.submission_required {
                            super::repetition::SUBMISSION_PROMPT
                        } else {
                            super::repetition::PROMPT
                        },
                    );
                }
            } else {
                self.repetition = Default::default();
                if retry_textual_call {
                    textual_call_reminders += 1;
                    self.force_submission = forced;
                    self.remind(work, TEXTUAL_CALL_PROMPT);
                    continue;
                }
                if finish == Finish::Stop {
                    if let Some(outcome) = self
                        .complete(turn, work, definitions, dispatched.response_index)
                        .await?
                    {
                        return Ok(outcome);
                    }
                }
            }
        }
        Err(Failure::TurnLimit)
    }

    fn start_turn(&self) -> Result<(Option<u64>, u32), Failure> {
        self.active()?;
        self.check_child_attempts()?;
        let mut budget = self.budget()?;
        if matches!(self.request_kind, super::RequestKind::Turn) {
            budget.submission_reserved = false;
        }
        budget.turns = budget.turns.checked_sub(1).ok_or(Failure::TurnLimit)?;
        let max_output = self.output_limit(budget.tokens);
        if max_output < self.harness.provider.min_output_tokens() {
            return Err(Failure::TokenLimit);
        }
        Ok((budget.tokens, max_output))
    }

    fn check_child_attempts(&self) -> Result<(), Failure> {
        if self.delivery.preserve_parent_attempt {
            if self.delivery.remaining_run_attempts() == 0 {
                return Err(ProviderError::RunRequestLimit.into());
            }
            if self.delivery.remaining_work_attempts() <= 1 {
                return Err(ProviderError::RequestLimit.into());
            }
        }
        Ok(())
    }

    pub(super) fn output_limit(&self, remaining: Option<u64>) -> u32 {
        u64::from(self.output_ceiling).min(remaining.unwrap_or(u64::MAX)) as u32
    }

    fn can_continue(&self, turn: u32) -> Result<bool, Failure> {
        Ok(turn < self.turn_limit && self.budget()?.has_turn())
    }

    fn remind(&mut self, work: &mut Work, text: &str) {
        work.messages.push(Message::User(text.into()));
        self.history_end = work.messages.len();
    }

    fn discard_response_text(&mut self) {
        if let Some(start) = self.response_text_start.take() {
            self.text.truncate(start);
        }
    }

    async fn request_turn(
        &mut self,
        turn: u32,
        work: &mut Work,
        tools: &mut TurnTools<'_>,
        remaining: Option<u64>,
        max_output: u32,
    ) -> Result<Response, Failure> {
        let tool_bytes = tools.prepare(self).await?;
        if matches!(self.request_kind, super::RequestKind::Turn) {
            self.guidance_context = self
                .harness
                .registry
                .guidance_context(
                    &self.output,
                    self.tracker,
                    self.cancel,
                    self.harness.context_window,
                )
                .await;
        }
        let mut compaction_bytes = tool_bytes
            .saturating_add(self.plan_context.as_ref().map_or(0, String::len))
            .saturating_add(self.guidance_context.as_ref().map_or(0, String::len));
        if self.delivery.preserve_parent_attempt {
            // A summary or a retry can make the next attempt the last one.
            compaction_bytes = compaction_bytes.saturating_add(delegate::FINAL_TURN.len() + 32);
        }
        self.compact(turn, work, compaction_bytes, remaining, max_output, None)
            .instrument(tracing::info_span!(
                "argentic.compaction",
                turn,
                recovering = false
            ))
            .await?;
        let mut remaining = self.budget()?.tokens;
        if turn > 1 && compaction::history_bytes(&work.messages) > compaction::MAX_HISTORY_BYTES {
            return Err(Failure::HistoryLimit);
        }
        let deadline = Instant::now()
            + Duration::from_millis(u64::from(self.harness.settings.limit("maxTurnMs")));
        let response = async {
            let mut interruptions = 0;
            let mut compacted = false;
            let mut attempt = TurnAttempt {
                deadline,
                retries: 0,
                reduced_output: false,
                requested_output: 0,
            };
            let min_output = self.harness.provider.min_output_tokens().max(1);
            loop {
                self.active()?;
                self.check_child_attempts()?;
                if Instant::now() >= attempt.deadline {
                    return Err(ProviderError::TurnTimeout.into());
                }
                self.response_text_start = Some(self.text.len());
                attempt.requested_output = 0;
                let extra = self.shell_outputs.schema_bytes();
                if extra > 0 {
                    tools.enable_shell_output();
                }
                let response = match self
                    .request(
                        turn,
                        work,
                        tools.definitions(),
                        tool_bytes.saturating_add(extra),
                        remaining,
                        &mut attempt,
                    )
                    .await
                {
                    Ok(Some(response)) => Ok(response),
                    Ok(None) => continue,
                    Err(error) => Err(error),
                };
                self.persist_steer(&mut work.messages);
                let lower = match &response {
                    Err(Failure::Provider(ProviderError::OutputLimitExceeded {
                        requested,
                        limit,
                    })) => Some(
                        limit
                            .filter(|&limit| limit < *requested)
                            .unwrap_or_else(|| FALLBACK_OUTPUT_TOKENS.min(requested / 2)),
                    ),
                    Err(Failure::Provider(ProviderError::ContextBudgetExceeded {
                        window,
                        input,
                        requested,
                    })) => {
                        self.reported_window =
                            Some(self.reported_window.unwrap_or(*window).min(*window));
                        match input {
                            Some(input) => {
                                // Retry with the room the provider reported only when it
                                // is useful. A nearly full prompt needs compaction.
                                let lower = window
                                    .saturating_sub(*input)
                                    .saturating_sub(CONTEXT_MARGIN_TOKENS);
                                (lower >= useful_output(*requested) && lower < *requested)
                                    .then_some(lower)
                            }
                            None => (self.harness.context_window.is_none()
                                && *requested > FALLBACK_OUTPUT_TOKENS)
                                .then_some(FALLBACK_OUTPUT_TOKENS),
                        }
                    }
                    Err(Failure::Provider(ProviderError::ContextWindowExceeded))
                        if self.harness.context_window.is_none()
                            && self.reported_window.is_none()
                            && attempt.requested_output > FALLBACK_OUTPUT_TOKENS =>
                    {
                        Some(FALLBACK_OUTPUT_TOKENS)
                    }
                    _ => None,
                };
                if let Some(lower) =
                    lower.filter(|&lower| !attempt.reduced_output && lower >= min_output)
                {
                    self.discard_response_text();
                    if matches!(
                        &response,
                        Err(Failure::Provider(ProviderError::OutputLimitExceeded { .. }))
                    ) {
                        self.output_ceiling = self.output_ceiling.min(lower);
                    } else {
                        self.retry_output_cap = Some(lower);
                    }
                    remaining = self.budget()?.tokens;
                    self.reset_request_delivery();
                    attempt.reduced_output = true;
                    attempt.retries += 1;
                    continue;
                }
                match response {
                    Err(Failure::Provider(ProviderError::Interrupted { retryable, message })) => {
                        self.discard_response_text();
                        let limit = if message == LM_STUDIO_ENGINE_INTERRUPTION {
                            1
                        } else {
                            MAX_INTERRUPTION_RETRIES
                        };
                        if !retryable || interruptions >= limit {
                            return response;
                        }
                        remaining = self.budget()?.tokens;
                        if remaining == Some(0) {
                            return Err(Failure::TokenLimit);
                        }
                        self.reset_request_delivery();
                        let delay = Duration::from_millis(100 << interruptions);
                        interruptions += 1;
                        attempt.retries += 1;
                        tokio::select! {
                            biased;
                            _ = self.cancel.cancelled() => return Err(Failure::Cancelled),
                            _ = time::timeout_at(attempt.deadline, time::sleep(delay)) => {}
                        }
                    }
                    Err(
                        Failure::Provider(
                            ProviderError::ContextWindowExceeded
                            | ProviderError::ContextBudgetExceeded { .. },
                        )
                        | Failure::ContextWindowLimit,
                    ) if !compacted => {
                        self.discard_response_text();
                        let before = compaction::history_bytes(&work.messages);
                        remaining = self.budget()?.tokens;
                        self.reset_request_delivery();
                        self.compact(
                            turn,
                            work,
                            compaction_bytes,
                            remaining,
                            self.output_limit(remaining),
                            Some(&mut attempt.deadline),
                        )
                        .instrument(tracing::info_span!(
                            "argentic.compaction",
                            turn,
                            recovering = true
                        ))
                        .await?;
                        remaining = self.budget()?.tokens;
                        if compaction::history_bytes(&work.messages) >= before {
                            return response;
                        }
                        compacted = true;
                        attempt.retries += 1;
                    }
                    _ => return response,
                }
            }
        }
        .await;
        self.persist_steer(&mut work.messages);
        // A denied attempt leaves the parent's reservation intact. Use the
        // denial itself: other works can release run capacity at any time.
        let reserved = self.delivery.preserve_parent_attempt
            && matches!(
                response,
                Err(Failure::Provider(
                    ProviderError::RequestLimit | ProviderError::RunRequestLimit
                ))
            );
        if response.is_err()
            && matches!(self.request_kind, super::RequestKind::Delegate)
            && !reserved
        {
            // A failed delegate cannot hand a submission back to its parent
            // on the same budget. Report the measured charge independently.
            self.budget()?.exhaust();
        }
        let response = response?;
        if response.finish == Finish::Length {
            self.discard_response_text();
        }
        Ok(response)
    }

    async fn dispatch(
        &mut self,
        turn: u32,
        work: &mut Work,
        definitions: &[ToolDefinition],
        response: Response,
    ) -> Result<Dispatched, Failure> {
        let Response {
            free_tokens,
            calls,
            text,
            reasoning,
            replay,
            refused,
            ..
        } = response;
        // Count the final dispatch list, including any calls recovered from
        // a textual response by an explicitly enabled host setting.
        let reads = calls.iter().filter(|call| call.name == "read").count();
        let excerpts = calls
            .iter()
            .filter(|call| {
                call.name == shell_output::TOOL
                    && !refused.contains(&call.id)
                    && self.shell_outputs.can_read(&call.arguments)
            })
            .count();
        self.output.budget_reads(free_tokens, reads, excerpts);
        if matches!(self.request_kind, super::RequestKind::Turn) {
            self.output
                .begin_tool_batch(self.pending_read_exchange.is_some());
            self.pending_read_exchange = (reads > 0).then_some(work.messages.len());
        }
        if !calls.is_empty() {
            let budget = ReviewBudget {
                shared: self.budget.clone(),
                turn,
            };
            for hook in &self.harness.hooks {
                hook.begin_tool_batch(&budget);
            }
        }
        self.response_text_start = None;
        self.correction_start = None;
        self.force_submission = false;
        work.messages.push(Message::Assistant {
            text,
            reasoning,
            replay,
            calls: calls.clone(),
        });

        let response_index = work.messages.len() - 1;
        let mut pending = calls.as_slice();
        let mut attempted_calls = calls.len();
        let mut accepted = None;
        let mut stale_shell = false;
        while !pending.is_empty() {
            let read_count = pending
                .iter()
                .take_while(|call| call.name != SUBMIT_RESULT)
                .count();
            let (reads, tail) = pending.split_at(read_count);
            let batch = self
                .tool_batch(turn, reads, &refused, work, &mut stale_shell)
                .await?;
            let stop = match batch {
                BatchOutcome::RevisePlan { remaining } => Some((
                    remaining + tail.len(),
                    "Call not executed because the plan must be revised.",
                )),
                // The proposed result predates the failed change. Let the model
                // see the error before the host considers any submission.
                BatchOutcome::FileChangeFailed if !tail.is_empty() => Some((
                    tail.len(),
                    "Call not executed because a file change failed.",
                )),
                _ => None,
            };
            if let Some((skipped, reason)) = stop {
                attempted_calls -= skipped;
                for call in &calls[attempted_calls..] {
                    self.publish_tool(turn, call, reason, &mut work.messages)
                        .await?;
                }
                if matches!(batch, BatchOutcome::FileChangeFailed) {
                    // This survives even if compaction omits the whole exchange.
                    self.remind(work, "Result not submitted. A file change failed. Inspect the current files, correct the problem if permitted, or report the blocker when you submit.");
                }
                break;
            }
            let Some((call, tail)) = tail.split_first() else {
                break;
            };
            self.before(turn, call).await?;
            if self.plan_locked {
                self.publish_tool(turn, call, PLAN_REQUIRED, &mut work.messages)
                    .await?;
                pending = tail;
                continue;
            }
            // A proposed result cannot incorporate a shell response from
            // this same model turn. Do not silently drop an action after a
            // submission, or execute it after the model tried to finish.
            if stale_shell
                || reads.iter().any(|action| action.name == "shell")
                || tail.iter().any(|action| {
                    action.name == "shell" || crate::tools::file_mutation(&action.name)
                })
            {
                attempted_calls -= tail.len();
                for skipped in std::iter::once(call).chain(tail) {
                    self.publish_tool(
                        turn,
                        skipped,
                        "Call not executed. Submit separately after reviewing the actions.",
                        &mut work.messages,
                    )
                    .await?;
                }
                self.remind(work, REVIEW_ACTIONS);
                break;
            }
            let validation = if refused.contains(&call.id) {
                Err(CREDENTIAL_ARGUMENTS.into())
            } else if self.port.validates_submission() {
                serde_json::from_str(&call.arguments).map_err(|e| e.to_string())
            } else {
                self.harness.registry.validate_submission(&call.arguments)
            };
            let decision = self
                .decide(
                    Proposal::Submit { turn, call },
                    validation.as_ref().err().map(String::as_str),
                )
                .instrument(tracing::info_span!("argentic.tool.submit", turn))
                .await?;
            self.check_review_budget()?;
            let invalid = matches!(decision, Decision::CorrectSubmission(_));
            match self.apply(decision, work.max_corrections)? {
                None => {
                    accepted = Some(validation.map_err(Failure::OutputInvalid)?);
                    self.publish_tool(turn, call, "Result accepted.", &mut work.messages)
                        .await?;
                    let Message::Assistant {
                        calls: reported, ..
                    } = &mut work.messages[response_index]
                    else {
                        unreachable!("response message is an assistant message");
                    };
                    reported.truncate(calls.len() - tail.len());
                    break;
                }
                Some(error) => {
                    self.correction_start = Some(response_index);
                    let error = if invalid && !work.submission_required {
                        super::optional_submission_prompt(definitions, &error)
                    } else if invalid {
                        format!("Correct the result arguments and call {SUBMIT_RESULT} again.\n\n{error}")
                    } else {
                        error
                    };
                    self.publish_tool(turn, call, &error, &mut work.messages)
                        .await?;
                }
            }
            pending = tail;
        }
        if stale_shell {
            self.remind(work, STALE_SHELL);
        }
        self.history_end = work.messages.len();
        Ok(Dispatched {
            accepted,
            response_index,
            attempted_calls,
        })
    }

    async fn complete(
        &mut self,
        turn: u32,
        work: &mut Work,
        definitions: &[ToolDefinition],
        response_index: usize,
    ) -> Result<Option<Outcome>, Failure> {
        if self.plan_locked {
            self.remind(work, PLAN_REQUIRED);
            return Ok(None);
        }
        // An ending work leaves any later arrivals unacknowledged.
        let validation = work
            .submission_required
            .then_some("Submit the required result before completing this work.");
        let decision = self.decide(Proposal::EndTurn { turn }, validation).await?;
        let missing_submission = matches!(decision, Decision::RequireSubmission(_))
            || (work.submission_required && matches!(decision, Decision::CorrectSubmission(_)));
        match self.apply(decision, work.max_corrections)? {
            None if validation.is_none() => {
                return Ok(Some(Outcome {
                    text: std::mem::take(&mut self.text),
                    submission: None,
                }));
            }
            None => {
                return Err(Failure::OutputInvalid(
                    "Required submission is missing".into(),
                ))
            }
            Some(error) => {
                self.correction_start = Some(response_index);
                let error = if missing_submission {
                    self.force_submission = self.harness.settings.force_submission_on_correction;
                    missing_submission_prompt(definitions, &error)
                } else {
                    error
                };
                work.messages.push(Message::User(error));
                self.history_end = work.messages.len();
            }
        }
        Ok(None)
    }
}
