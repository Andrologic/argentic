use std::{borrow::Cow, time::Duration};

use serde_json::Value;
use tokio::time::{self, Instant};

use super::{
    compaction, delegate, missing_submission_prompt, plan, Decision, Failure, Finish, Harness,
    Instance, Message, Outcome, PlanMode, Proposal, ProviderError, Response, ReviewBudget, Work,
    CREDENTIAL_ARGUMENTS, PLAN_REQUIRED, SUBMIT_RESULT,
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

pub(super) fn textual_tool_call(text: &str, definitions: &[ToolDefinition]) -> bool {
    let text = text.trim();
    let text = text
        .strip_prefix("<tool_call>")
        .and_then(|text| text.strip_suffix("</tool_call>"))
        .map_or(text, str::trim);
    let known_tool = |name: &str| definitions.iter().any(|tool| tool.name == name);
    if let Some((name, body)) = text
        .strip_prefix("<function=")
        .and_then(|text| text.split_once('>'))
    {
        return known_tool(name)
            && body.strip_suffix("</function>").is_some_and(|body| {
                let body = body.trim();
                body.is_empty() || body.starts_with("<parameter=")
            });
    }
    serde_json::from_str::<Value>(text).is_ok_and(|value| {
        let call = value.get("function").unwrap_or(&value);
        if !call["name"].as_str().is_some_and(known_tool) || call.get("description").is_some() {
            return false;
        }
        if let Some(args) = call.get("arguments") {
            return args.is_object()
                || args.as_str().is_some_and(|args| {
                    serde_json::from_str::<Value>(args).is_ok_and(|args| args.is_object())
                });
        }
        let parameters = &call["parameters"];
        parameters.is_object()
            && parameters["$schema"].is_null()
            && parameters["type"] != "object"
            && !parameters["properties"].is_object()
    })
}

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
            revision: None,
            active: Vec::new(),
            active_bytes: 0,
            dynamic: harness
                .registry
                .extension_definitions_change_between_turns(),
            ready: false,
        }
    }

    async fn prepare(
        &mut self,
        instance: &Instance<'_>,
    ) -> Result<(&[ToolDefinition], usize), Failure> {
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
                return Ok((&self.active, self.active_bytes));
            }
        }
        Ok((&self.base, self.base_bytes))
    }
}

struct Dispatched {
    accepted: Option<Value>,
    response_index: usize,
    had_calls: bool,
}

impl Instance<'_> {
    pub(super) async fn execute(&mut self, work: &mut Work) -> Result<Outcome, Failure> {
        let delivery = self.budget()?.delivery();
        self.delivery = delivery;
        let mut tools = TurnTools::new(self.harness);
        let mut truncated = 0;
        let mut budget_reminded = false;
        let mut textual_call_reminded = false;
        for turn in 1..=self.turn_limit {
            let (remaining, max_output) = self.start_turn()?;
            if turn == 1 {
                self.prune_start_history(work).await?;
            }
            let (definitions, tool_bytes) = tools.prepare(self).await?;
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
            let response = self
                .request_turn(turn, work, (definitions, tool_bytes), remaining, max_output)
                .await?;
            let finish = response.finish;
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
            let retry_textual_call = !textual_call_reminded
                && matches!(finish, Finish::Stop | Finish::ToolCalls)
                && response.calls.is_empty()
                && textual_tool_call(&response.text, definitions)
                && self.can_continue(turn)?
                && self.delivery.remaining_attempts() > 0;
            let forced = self.force_submission;
            if retry_textual_call {
                self.discard_response_text();
            }
            let dispatched = self.dispatch(turn, work, response).await?;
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
            if dispatched.had_calls {
                let (response, results) = work.messages[dispatched.response_index..]
                    .split_first()
                    .ok_or_else(|| Failure::Port("Missing recorded tool exchange".into()))?;
                if self.repetition.observe(response, results)? {
                    self.remind(work, super::repetition::PROMPT);
                }
            } else {
                self.repetition = Default::default();
                if retry_textual_call {
                    textual_call_reminded = true;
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
        let mut budget = self.budget()?;
        budget.turns = budget.turns.checked_sub(1).ok_or(Failure::TurnLimit)?;
        let max_output = self.output_limit(budget.tokens);
        if max_output < self.harness.provider.min_output_tokens() {
            return Err(Failure::TokenLimit);
        }
        Ok((budget.tokens, max_output))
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
        tools: (&[ToolDefinition], usize),
        remaining: Option<u64>,
        max_output: u32,
    ) -> Result<Response, Failure> {
        let (definitions, tool_bytes) = tools;
        let compaction_bytes =
            tool_bytes.saturating_add(self.plan_context.as_ref().map_or(0, String::len));
        let charged = self
            .compact(turn, work, compaction_bytes, remaining, max_output, false)
            .await;
        let mut remaining = self.account(charged)?;
        if turn > 1 && compaction::history_bytes(&work.messages) > compaction::MAX_HISTORY_BYTES {
            return Err(Failure::HistoryLimit);
        }
        let deadline = Instant::now()
            + Duration::from_millis(u64::from(self.harness.settings.limit("maxTurnMs")));
        let recovery = async {
            let mut interruptions = 0;
            let mut compacted = false;
            let mut reduced_output = false;
            let min_output = self.harness.provider.min_output_tokens().max(1);
            loop {
                self.active()?;
                if Instant::now() >= deadline {
                    return Err(ProviderError::TurnTimeout.into());
                }
                self.response_text_start = Some(self.text.len());
                let mut requested_output = 0;
                let response = self
                    .request(
                        turn,
                        work,
                        definitions,
                        tool_bytes,
                        remaining,
                        &mut requested_output,
                    )
                    .await;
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
                            && requested_output > FALLBACK_OUTPUT_TOKENS =>
                    {
                        Some(FALLBACK_OUTPUT_TOKENS)
                    }
                    _ => None,
                };
                if let Some(lower) = lower.filter(|&lower| !reduced_output && lower >= min_output) {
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
                    reduced_output = true;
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
                        tokio::select! {
                            biased;
                            _ = self.cancel.cancelled() => return Err(Failure::Cancelled),
                            _ = time::sleep(delay) => {}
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
                        let charged = self
                            .compact(
                                turn,
                                work,
                                compaction_bytes,
                                remaining,
                                self.output_limit(remaining),
                                true,
                            )
                            .await;
                        remaining = self.account(charged)?;
                        if compaction::history_bytes(&work.messages) >= before {
                            return response;
                        }
                        compacted = true;
                    }
                    _ => return response,
                }
            }
        };
        let response = time::timeout_at(deadline, recovery)
            .await
            .unwrap_or(Err(ProviderError::TurnTimeout.into()));
        self.persist_steer(&mut work.messages);
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                self.budget()?.exhaust();
                return Err(error);
            }
        };
        if response.finish == Finish::Length {
            self.discard_response_text();
        }
        let charge = if response.finish == Finish::Length && response.usage.is_none() {
            Ok(response
                .input_tokens
                .saturating_add(u64::from(response.max_output_tokens)))
        } else {
            compaction::token_charge(response.usage, remaining, response.max_output_tokens)
        };
        self.account(charge)?;
        Ok(response)
    }

    async fn dispatch(
        &mut self,
        turn: u32,
        work: &mut Work,
        response: Response,
    ) -> Result<Dispatched, Failure> {
        let Response {
            calls,
            text,
            reasoning,
            replay,
            refused,
            ..
        } = response;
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
        let mut accepted = None;
        while !pending.is_empty() {
            let read_count = pending
                .iter()
                .take_while(|call| call.name != SUBMIT_RESULT)
                .count();
            let (reads, tail) = pending.split_at(read_count);
            if let Some(skipped) = self.tool_batch(turn, reads, &refused, work).await? {
                for call in skipped.iter().chain(tail) {
                    self.publish_tool(
                        turn,
                        call,
                        "Call not executed because the plan must be revised.",
                        &mut work.messages,
                    )
                    .await?;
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
                    let error = if invalid {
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
        self.history_end = work.messages.len();
        Ok(Dispatched {
            accepted,
            response_index,
            had_calls: !calls.is_empty(),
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
