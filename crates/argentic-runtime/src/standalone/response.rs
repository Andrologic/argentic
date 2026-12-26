//! Read a single response from a verified controller journal.
use super::{previous_scope_matches, Host, Inputs};
use crate::{
    api::JsonText,
    persistence::{
        dto::EngineFailure,
        failure,
        flow030::{Activation030, FlowPlan030, FlowState030, WorkResultRecord030},
        replay_verify030::restart_history_matches,
        start030::StartCapture030,
        Result,
    },
};
use argentic_core::durable_json;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::SqliteConnection;
use std::collections::BTreeMap;

/// How the accepted turn proposed completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum ArgenticFinish {
    /// The assistant ended its turn without a submission.
    TurnEnded,
    /// The assistant submitted structured results, possibly alongside text.
    Submit,
}

/// The accepted turn of a successful agent activation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArgenticResponse {
    /// Visible message on that turn only, verbatim. Absent for a silent turn.
    pub text: Option<String>,
    /// Original proposal, even when acceptance came from a completion check.
    pub finished_by: ArgenticFinish,
    /// Named results as exact JSON fragments, including string quotes.
    pub results: BTreeMap<String, JsonText>,
}

pub(super) fn incomplete() -> EngineFailure {
    failure(
        "ARGENTIC_RESPONSE_INCOMPLETE",
        "work",
        "The journal does not confirm a unique accepted turn",
    )
}

fn unrelated() -> EngineFailure {
    failure(
        "CORRELATION",
        "work",
        "No matching agent activation for this run, source and response protocol",
    )
}

impl Host {
    /// Read a successful Argentic, Claude Code or OpenCode activation under the
    /// current source, workspace and approved policy. This may return private
    /// workspace content.
    ///
    /// `Ok(None)` covers ongoing, failed and cancelled activations. Consult
    /// the run projection to distinguish them. A silent success has a
    /// response with `text == None`. Read before changing workspace scope,
    /// permissions or approved host policy, or handle `CAPTURE_CHANGED`.
    /// Missing or inconsistent proof of success yields an error. This verifies
    /// the retained flow and work history for the run without executing effects.
    ///
    /// ```no_run
    /// # use argentic_runtime::{standalone::Host, persistence::Result};
    /// # async fn read(host: &Host, run: &str, activation: &str) -> Result<()> {
    /// if let Some(response) = host.read_argentic_response(run, activation).await? {
    ///     let answer = response.text.as_deref();
    ///     let report_json = response.results.get("report").map(|v| v.as_str());
    ///     let mode = response.finished_by;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn read_argentic_response(
        &self,
        system_start_id: &str,
        activation_id: &str,
    ) -> Result<Option<ArgenticResponse>> {
        self.read_verified_response(system_start_id, activation_id, false)
            .await
    }

    /// Read the accepted turn for Argentic, Claude Code, OpenCode or Codex.
    /// The same verification and privacy rules as [`Self::read_argentic_response`]
    /// apply. An ambiguous legacy Codex journal returns
    /// `ARGENTIC_RESPONSE_INCOMPLETE` instead of guessing from visible history.
    pub async fn read_response(
        &self,
        system_start_id: &str,
        activation_id: &str,
    ) -> Result<Option<ArgenticResponse>> {
        self.read_verified_response(system_start_id, activation_id, true)
            .await
    }

    async fn read_verified_response(
        &self,
        system_start_id: &str,
        activation_id: &str,
        include_codex: bool,
    ) -> Result<Option<ArgenticResponse>> {
        let inputs = self.policies.acquire().await?;
        let mut tx = self.pool.begin().await?;
        let work = verified_activation(&mut tx, &inputs, system_start_id, activation_id).await?;
        if !work.supports_response(include_codex) {
            return Err(unrelated());
        }
        let response = work.response(&mut tx).await?;
        tx.commit().await?;
        Ok(response)
    }
}

/// A flow, its frozen agent and one activation from the caller's read snapshot.
pub(super) struct VerifiedActivation {
    pub(super) capture: StartCapture030,
    pub(super) state: FlowState030,
    pub(super) index: usize,
    pub(super) agent: Value,
}

pub(super) async fn verified_activation(
    db: &mut SqliteConnection,
    inputs: &Inputs,
    system_start_id: &str,
    activation_id: &str,
) -> Result<VerifiedActivation> {
    let (capture, state): (String, String) = sqlx::query_as(
        "SELECT s.capture_json,r.state_json FROM engine_start030_requests s
             JOIN engine_flow030_runs r USING(system_id,invocation_id)
             WHERE s.system_id=?",
    )
    .bind(system_start_id)
    .fetch_optional(&mut *db)
    .await?
    .ok_or_else(unrelated)?;
    let capture: StartCapture030 = serde_json::from_str(&capture)?;
    let state: FlowState030 = serde_json::from_str(&state)?;
    let id = &capture.identity;
    if id.system_start_id != system_start_id
        || state.identity != *id
        || capture.source != inputs.source
        || capture.authored_source != inputs.opened.authored_json()
    {
        return Err(unrelated());
    }
    let private: Value = serde_json::from_str(&capture.private_capture_json)?;
    let scope = serde_json::from_str(private["callScopeJson"].as_str().ok_or_else(unrelated)?)?;
    if !previous_scope_matches(&scope, &inputs.scope)
        || private["callPermissionsJson"].as_str() != Some(&inputs.permissions().to_string())
        || private["hostPolicySha256"].as_str() != Some(&inputs.policy_digest)
    {
        return Err(failure(
            "CAPTURE_CHANGED",
            "source",
            "Workspace or policy differs from Start",
        ));
    }
    let index = state
        .activations
        .iter()
        .position(|a| a.id == activation_id)
        .ok_or_else(unrelated)?;
    let name = state.activations[index]
        .agent
        .as_deref()
        .ok_or_else(unrelated)?;
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    let agent = plan
        .agents
        .into_iter()
        .find(|a| a["agentName"] == name)
        .ok_or_else(unrelated)?;
    let doc = durable_json::value(&capture.authored_source)?;
    if agent["harness"].as_str().is_none() || agent["harness"] != doc["agents"][name]["harness"] {
        return Err(unrelated());
    }
    // Replay binds authorizations, tickets, checks and receipts to the Start,
    // compares the live journal byte for byte and verifies the joined WorkResult.
    if !restart_history_matches(db, id).await? {
        return Err(incomplete());
    }
    Ok(VerifiedActivation {
        capture,
        state,
        index,
        agent,
    })
}

impl VerifiedActivation {
    pub(super) fn supports_response(&self, include_codex: bool) -> bool {
        matches!(
            self.agent["harness"].as_str(),
            Some("argentic" | "claude-code" | "opencode")
        ) || (include_codex
            && self.agent["harness"] == "codex"
            && self.agent["adapterId"] == crate::api::CODEX_ADAPTER)
    }

    pub(super) fn activation(&self) -> &Activation030 {
        &self.state.activations[self.index]
    }

    pub(super) async fn response(
        &self,
        db: &mut SqliteConnection,
    ) -> Result<Option<ArgenticResponse>> {
        let activation = self.activation();
        let Some(WorkResultRecord030::Completed { output_json, .. }) = &activation.result else {
            return Ok(None);
        };
        let id = &self.capture.identity;
        let journal: String = sqlx::query_scalar(
            "SELECT state_json FROM engine_flow030_work_state
             WHERE system_id=? AND invocation_id=? AND activation_id=?",
        )
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&activation.id)
        .fetch_optional(db)
        .await?
        .ok_or_else(incomplete)?;
        project(&journal, output_json, self.agent["harness"] == "codex")
            .map(Some)
            .ok_or_else(incomplete)
    }
}

#[derive(Deserialize)]
struct Journal {
    events: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    event_json: String,
    receipt_json: String,
}

fn turn_number(id: &str) -> Option<u32> {
    let digits = id.strip_prefix("turn-")?;
    let turn = digits.parse::<u32>().ok()?;
    (turn > 0 && digits == turn.to_string()).then_some(turn)
}

fn numbered_proposal(event: &Value) -> Option<(u32, ArgenticFinish)> {
    match event["kind"].as_str()? {
        "turnEnded" => Some((
            turn_number(event["turnId"].as_str()?)?,
            ArgenticFinish::TurnEnded,
        )),
        "submit" => {
            // The port only includes turnId when requiredResponse is "text".
            let (id, index) = event["callId"].as_str()?.rsplit_once('-')?;
            if index.is_empty()
                || !index.bytes().all(|b| b.is_ascii_digit())
                || event.get("turnId").is_some_and(|explicit| explicit != id)
            {
                return None;
            }
            Some((turn_number(id)?, ArgenticFinish::Submit))
        }
        _ => None,
    }
}

impl Entry {
    fn decode(&self) -> Option<(Value, Value)> {
        let mut envelope = durable_json::value(&self.event_json).ok()?;
        let mut receipt = durable_json::value(&self.receipt_json).ok()?;
        Some((envelope["event"].take(), receipt["decision"].take()))
    }
}

fn project(journal: &str, output_json: &str, codex: bool) -> Option<ArgenticResponse> {
    let journal: Journal = serde_json::from_str(journal).ok()?;
    let (history, [acceptance, end]) = journal.events.split_last_chunk()?;
    let (event, decision) = acceptance.decode()?;
    let (physical, finished) = end.decode()?;
    if decision["kind"] != "accepted"
        || physical["kind"] != "physicalEnded"
        || finished["kind"] != "finished"
        || finished["outcome"] != "success"
        || decision["output"] != finished["output"]
    {
        return None;
    }

    // A check can finish later. Follow the reservation by ID even if other
    // events were committed in the meantime.
    let (proposal, messages) = if event["kind"] == "checkEnded" {
        let check_id = event["checkId"].as_str()?;
        let mut previous = history.iter();
        loop {
            let (candidate, requested) = previous.next_back()?.decode()?;
            if requested["kind"] == "checkRequested" {
                if requested["check"]["checkId"].as_str()? != check_id {
                    return None;
                }
                break (candidate, previous.as_slice());
            }
        }
    } else {
        (event, history)
    };

    let (text, finished_by) = if codex {
        codex_answer(messages, &proposal)?
    } else {
        numbered_answer(messages, &proposal)?
    };
    let results = durable_json::at_path(output_json, &["results"]).ok()??;
    Some(ArgenticResponse {
        text,
        finished_by,
        results: durable_json::object(results.get())
            .ok()?
            .into_iter()
            .map(|(key, value)| (key, JsonText::from(value.get())))
            .collect(),
    })
}

fn parts(event: &Value) -> Option<String> {
    event["textParts"]
        .as_array()?
        .iter()
        .map(Value::as_str)
        .collect()
}

// The Argentic, Claude Code and OpenCode adapters share this turn numbering
// convention. Replay has already checked the controller protocol.
fn numbered_answer(
    history: &[Entry],
    proposal: &Value,
) -> Option<(Option<String>, ArgenticFinish)> {
    let (turn, finished_by) = numbered_proposal(proposal)?;
    let mut text = None;
    let mut last_message = 0;
    for entry in history {
        let envelope = durable_json::value(&entry.event_json).ok()?;
        let event = &envelope["event"];
        if event["kind"] != "visibleText" {
            continue;
        }
        let message = turn_number(event["messageId"].as_str()?)?;
        if message <= last_message || message > turn {
            return None;
        }
        last_message = message;
        if message == turn {
            text = Some(parts(event)?);
        }
    }
    Some((text, finished_by))
}

fn codex_answer(history: &[Entry], proposal: &Value) -> Option<(Option<String>, ArgenticFinish)> {
    let (turn, finished_by) = match proposal["kind"].as_str()? {
        "submit" => (proposal["callId"].as_str()?, ArgenticFinish::Submit),
        "turnEnded" => (proposal["turnId"].as_str()?, ArgenticFinish::TurnEnded),
        _ => return None,
    };
    if turn.trim().is_empty() {
        return None;
    }
    let final_id = match proposal.get("finalMessageId") {
        Some(Value::String(id))
            if !id.trim().is_empty() && finished_by == ArgenticFinish::Submit =>
        {
            Some(id.as_str())
        }
        Some(Value::Null) | None => None,
        _ => return None,
    };
    let mut text = None;
    for entry in history {
        let envelope = durable_json::value(&entry.event_json).ok()?;
        let event = &envelope["event"];
        if event["kind"] != "visibleText" {
            continue;
        }
        // Older Codex journals have no phase or turn binding. The last visible
        // message may be progress or belong to an earlier rejected submission.
        proposal.get("finalMessageId")?;
        let same_turn = event["turnId"].as_str()? == turn;
        let same_message = Some(event["messageId"].as_str()?) == final_id;
        match event["phase"].as_str()? {
            "final_answer" if same_turn && same_message && text.is_none() => {
                text = Some(parts(event).filter(|answer| !answer.is_empty())?);
            }
            "final_answer" if !same_turn && !same_message => (),
            "commentary" if !same_message => (),
            "partial_answer" | "unknown" if !same_message && (!same_turn || final_id.is_some()) => {
                ()
            }
            _ => return None,
        }
    }
    (text.is_some() == final_id.is_some()).then_some((text, finished_by))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn codex_correction_separates_visible_history_from_the_accepted_turn() {
        for (mode, expected) in [("answer", Some("Accepted")), ("silent", None)] {
            let (journal, output) = crate::agsdl_host_codex030::completed_work_fixture(mode).await;
            let visible = durable_json::value(&output).unwrap();
            let history = visible["text"].as_str().unwrap();
            assert!(history.contains("Rejected") && history.contains("Working"));
            let response = project(&journal, &output, true).unwrap();
            assert_eq!(response.text.as_deref(), expected);
            assert_eq!(response.finished_by, ArgenticFinish::Submit);
            assert_eq!(response.results["summary"].as_str(), r#""Done""#);
            assert!(project(&journal, &output, false).is_none());
        }
    }

    #[test]
    fn codex_requires_a_unique_final_message_bound_to_the_accepted_turn() {
        let visible = |turn: &str, id: &str, phase: &str| Entry {
            event_json: json!({"event":{"kind":"visibleText","messageId":id,
                "turnId":turn,"phase":phase,"textParts":["one"," two"]}})
            .to_string(),
            receipt_json: String::new(),
        };
        let submit = json!({"kind":"submit","callId":"t","finalMessageId":"f"});
        let answer = || visible("t", "f", "final_answer");
        assert_eq!(
            codex_answer(&[answer()], &submit).unwrap().0.as_deref(),
            Some("one two")
        );
        for messages in [
            vec![],
            vec![visible("earlier", "f", "final_answer")],
            vec![visible("t", "f", "commentary")],
            vec![visible("t", "other", "final_answer")],
            vec![answer(), answer()],
            vec![answer(), visible("t", "other", "final_answer")],
        ] {
            assert!(codex_answer(&messages, &submit).is_none());
        }
        let legacy = json!({"kind":"submit","callId":"t"});
        assert!(codex_answer(&[answer()], &legacy).is_none());
        assert_eq!(
            codex_answer(&[], &legacy),
            Some((None, ArgenticFinish::Submit))
        );
        let end = json!({"kind":"turnEnded","turnId":"t","finalMessageId":null});
        assert!(codex_answer(&[answer()], &end).is_none());
        for phase in ["partial_answer", "unknown"] {
            let partial = || visible("t", "p", phase);
            assert!(codex_answer(&[partial()], &end).is_none());
            assert_eq!(
                codex_answer(&[partial(), answer()], &submit),
                codex_answer(&[answer()], &submit)
            );
        }
        assert_eq!(
            codex_answer(&[visible("t", "p", "commentary")], &end),
            Some((None, ArgenticFinish::TurnEnded))
        );
    }
}
