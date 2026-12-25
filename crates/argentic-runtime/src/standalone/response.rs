//! Read a single response from a verified controller journal.
use super::{previous_scope_matches, Host};
use crate::{
    api::JsonText,
    persistence::{
        dto::EngineFailure,
        failure,
        flow030::{FlowState030, WorkResultRecord030},
        replay_verify030::restart_history_matches,
        start030::StartCapture030,
        Result,
    },
};
use argentic_core::durable_json;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// How the accepted turn proposed completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum ArgenticFinish {
    /// The assistant ended its turn without a submission.
    TurnEnded,
    /// The assistant called `agsdl_submit_result`, possibly alongside text.
    Submit,
}

/// The accepted turn of a successful Argentic, Claude Code or OpenCode activation.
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

fn incomplete() -> EngineFailure {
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
        "No matching Argentic, Claude Code or OpenCode activation for this run and source",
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
        let inputs = self.policies.acquire().await?;
        let mut tx = self.pool.begin().await?;
        let (capture, state): (String, String) = sqlx::query_as(
            "SELECT s.capture_json,r.state_json FROM engine_start030_requests s
             JOIN engine_flow030_runs r USING(system_id,invocation_id)
             WHERE s.system_id=?",
        )
        .bind(system_start_id)
        .fetch_optional(&mut *tx)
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
        let activation = state
            .activations
            .iter()
            .find(|a| a.id == activation_id)
            .ok_or_else(unrelated)?;
        let agent = activation.agent.as_deref().ok_or_else(unrelated)?;
        let doc = durable_json::value(&capture.authored_source)?;
        if !matches!(
            doc["agents"][agent]["harness"].as_str(),
            Some("argentic" | "claude-code" | "opencode")
        ) {
            return Err(unrelated());
        }

        // Use the same read snapshot for the native proof and the projection.
        // Replay binds authorizations, tickets, checks and receipts to the Start,
        // compares the live journal byte for byte and verifies the joined WorkResult.
        if !restart_history_matches(&mut tx, id).await? {
            return Err(incomplete());
        }
        let Some(WorkResultRecord030::Completed { output_json, .. }) = &activation.result else {
            return Ok(None);
        };
        let journal: String = sqlx::query_scalar(
            "SELECT state_json FROM engine_flow030_work_state
             WHERE system_id=? AND invocation_id=? AND activation_id=?",
        )
        .bind(system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(activation_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(incomplete)?;
        tx.commit().await?;
        project(&journal, output_json)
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

fn proposal(event: &Value) -> Option<(u32, ArgenticFinish)> {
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

// The Argentic, Claude Code and OpenCode adapters share this turn numbering
// convention. Replay has already checked the controller protocol.
fn project(journal: &str, output_json: &str) -> Option<ArgenticResponse> {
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
    let (turn, finished_by) = if event["kind"] == "checkEnded" {
        let check_id = event["checkId"].as_str()?;
        let mut previous = history.iter().rev();
        loop {
            let (candidate, requested) = previous.next()?.decode()?;
            if requested["kind"] == "checkRequested" {
                if requested["check"]["checkId"].as_str()? != check_id {
                    return None;
                }
                break proposal(&candidate)?;
            }
        }
    } else {
        proposal(&event)?
    };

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
            text = Some(
                event["textParts"]
                    .as_array()?
                    .iter()
                    .map(Value::as_str)
                    .collect::<Option<String>>()?,
            );
        }
    }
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
