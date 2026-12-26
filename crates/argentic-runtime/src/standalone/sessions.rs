//! Read-only session projections bound to one verified Start and activation.
use super::{
    response::{incomplete, verified_activation, VerifiedActivation},
    Host, SessionCapabilities,
};
use crate::{
    agsdl_host_argentic030::session::retained_checkpoint,
    api::OperatorWorkState,
    harness::captured_observation,
    persistence::{
        flow030::{Instance030, WorkResultRecord030},
        Result,
    },
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sqlx::SqliteConnection;
use std::collections::BTreeMap;

/// Whether the accepted turn can be read separately from visible history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum SessionResponseStatus {
    /// There is no successful joined result for this activation.
    NotAccepted,
    /// [`Host::read_response`] can return this turn, including a silent one.
    Available,
    /// The journal proves success but cannot isolate a unique final answer.
    Incomplete,
    /// This adapter has no supported response reader.
    Unsupported,
}

/// State of an explicit import into a new Start, independent of live holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum SessionCheckpointStatus {
    /// The host cannot restore an external provider session from this adapter.
    Unsupported,
    /// No eligible, readable checkpoint is retained for this activation.
    Unavailable,
    /// The latest accepted history is eligible for revalidation at Start.
    /// No permission, live credential or remote session is implied.
    Retained,
}

/// A point-in-time view of one agent activation. Deliberately excludes native
/// session handles, prompts, model output and provider authentication details.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActivationSession {
    /// Owner of the captured session.
    pub system_start_id: String,
    /// Local activation within that Start.
    pub activation_id: String,
    /// Flow revision of the read snapshot.
    pub revision: String,
    /// Agent name from the frozen plan.
    pub agent: String,
    /// AgSDL harness name.
    pub harness: String,
    /// Installed version observed at Start.
    pub harness_version: String,
    /// Native adapter identity fixed for this run.
    pub adapter_id: String,
    /// Actual selected model, including any Start override.
    pub model: String,
    /// Model effort when selected.
    pub model_effort: Option<String>,
    /// Adapter profile retained at Start. Absent for legacy observations.
    pub capabilities: Option<SessionCapabilities>,
    /// Requested instance selection, defaulting to shared.
    pub selector: Instance030,
    /// Local instance assigned by the reducer, possibly before admission.
    pub instance_id: Option<String>,
    /// Last earlier activation in this instance with its own Start effect.
    /// This is a history link, independent of provider availability.
    pub previous_activation_id: Option<String>,
    /// Whether the assigned instance has been discarded.
    pub discarded: Option<bool>,
    /// Requested AgSDL message delivery.
    pub delivery: String,
    /// Activation that consumed this message as a steer, when confirmed.
    pub steered_into: Option<String>,
    /// A failed steering attempt, including a late failure after Stop.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steer_failure: Option<String>,
    /// Last committed activation phase.
    pub phase: String,
    /// The reducer still awaits physical completion. This does not imply
    /// that any process survived a host interruption.
    pub physical: bool,
    /// A durable handoff exists for this activation's own Start. Remains true
    /// after completion. This does not imply a provider request was sent.
    #[serde(default)]
    pub admitted: bool,
    /// Provider-independent failure category when a work failure was joined.
    pub failure_code: Option<String>,
    /// Optional closed diagnostic reported by the executor. Independent of
    /// the work failure code and never used to replay or authorize a result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor_failure_code: Option<String>,
    /// Terminal run verdict, including an interruption recorded on reopen.
    pub run_verdict: Option<String>,
    /// Operator hold state for the activation, when present.
    pub operator: Option<OperatorWorkState>,
    /// Availability of the accepted answer and named results.
    pub response: SessionResponseStatus,
    /// Eligibility of retained history for an explicit new Start.
    pub checkpoint: SessionCheckpointStatus,
}

impl Host {
    /// Declared operations of the registered adapters, without starting an
    /// executable or accessing a provider. Registration grants no opt-in.
    pub fn session_capabilities(&self) -> BTreeMap<String, SessionCapabilities> {
        self.context
            .harnesses()
            .iter()
            .filter_map(|adapter| Some((adapter.id().to_owned(), adapter.session_capabilities()?)))
            .collect()
    }

    /// Inspect a session using the same scope, policy and verified history as
    /// [`Self::read_response`]. This never resumes or contacts a provider.
    pub async fn session(
        &self,
        system_start_id: &str,
        activation_id: &str,
    ) -> Result<ActivationSession> {
        let inputs = self.policies.acquire().await?;
        let mut tx = self.pool.begin().await?;
        let mut work =
            verified_activation(&mut tx, &inputs, system_start_id, activation_id).await?;
        if work.state.stopping && work.activation().delivery == "steer" {
            crate::persistence::flow_store030::hydrate_steer_resolutions(&mut tx, &mut work.state)
                .await
                .map_err(|_| incomplete())?;
        }
        let session = work.session(&mut tx).await?;
        tx.commit().await?;
        Ok(session)
    }
}

impl VerifiedActivation {
    async fn session(&self, db: &mut SqliteConnection) -> Result<ActivationSession> {
        let activation = self.activation();
        let state = &self.state;
        let system = &state.identity.system_start_id;
        let registry = argentic_core::durable_json::value(&self.capture.registry_json)?;
        let observed = captured_observation(&registry, &self.agent)?;
        let capabilities = SessionCapabilities::retained(observed)?;
        // verified_activation already replayed the handoff, Start settlement
        // and matching admission in this snapshot. A steer can share the
        // recipient's instance without ever receiving a Start of its own.
        let (interrupted, admitted): (bool, bool) = sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM engine_flow030_interruptions WHERE system_id=?1),
                    EXISTS(SELECT 1 FROM engine_flow030_work_admissions
                           WHERE system_id=?1 AND invocation_id=?2
                             AND activation_id=?3 AND start_effect_id=?4)",
        )
        .bind(system)
        .bind(&state.identity.flow_invocation_id)
        .bind(&activation.id)
        .bind(&activation.start_effect_id)
        .fetch_one(&mut *db)
        .await?;
        let operator = state.operator_holds.get(&activation.id).map(|hold| {
            if interrupted {
                OperatorWorkState::Interrupted {
                    code: "INTERRUPTED".into(),
                }
            } else if hold.ready {
                OperatorWorkState::Held
            } else {
                OperatorWorkState::Holding
            }
        });
        let instance = activation
            .instance_id
            .as_ref()
            .and_then(|id| state.instances.iter().find(|instance| &instance.id == id));
        let previous = instance.and_then(|instance| {
            state.activations[..self.index]
                .iter()
                .rev()
                .find(|earlier| {
                    earlier.instance_id.as_ref() == Some(&instance.id)
                        && earlier.start_effect_id.is_some()
                })
        });
        let steer = if activation.delivery == "steer" {
            crate::persistence::runtime_projection030::steer_outcomes(
                state,
                argentic_core::uses_040_flow(&self.capture.versions.contract),
            )
            .map_err(|_| incomplete())?
            .remove(&activation.id)
        } else {
            None
        };
        let steered_into = steer
            .as_ref()
            .filter(|s| s.consumed)
            .and_then(|s| s.target)
            .map(str::to_owned);
        let steer_failure = steer.and_then(|s| s.failure);
        let response = if self.supports_response(true) {
            match self.response(db).await {
                Ok(None) => SessionResponseStatus::NotAccepted,
                Ok(Some(_)) => SessionResponseStatus::Available,
                Err(error) if error.code == "ARGENTIC_RESPONSE_INCOMPLETE" => {
                    SessionResponseStatus::Incomplete
                }
                Err(error) => return Err(error),
            }
        } else {
            SessionResponseStatus::Unsupported
        };
        let checkpoint = if self.agent["harness"] != "argentic"
            || capabilities.is_some_and(|profile| !profile.restart_checkpoint)
        {
            SessionCheckpointStatus::Unsupported
        } else if response == SessionResponseStatus::Available
            && retained_checkpoint(db, &self.capture.source, system, &activation.id).await?
        {
            SessionCheckpointStatus::Retained
        } else {
            SessionCheckpointStatus::Unavailable
        };
        let field = |key: &str| {
            self.agent[key]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(incomplete)
        };
        let failure_code = match &activation.result {
            Some(WorkResultRecord030::Failed { error }) => Some(error.code.clone()),
            _ => None,
        };
        let executor_failure_code = if failure_code.is_some() {
            let code: Option<String> = sqlx::query_scalar(
                "SELECT code FROM engine_executor_failures
                 WHERE system_id=? AND invocation_id=? AND activation_id=?
                   AND length(CAST(code AS BLOB)) <= 96",
            )
            .bind(system)
            .bind(&state.identity.flow_invocation_id)
            .bind(&activation.id)
            .fetch_optional(&mut *db)
            .await?;
            code.as_deref()
                .and_then(crate::engine::diagnostics::retained_code)
                .map(str::to_owned)
        } else {
            None
        };
        Ok(ActivationSession {
            system_start_id: system.clone(),
            activation_id: activation.id.clone(),
            revision: state.revision.clone(),
            agent: field("agentName")?,
            harness: field("harness")?,
            harness_version: field("harnessVersion")?,
            adapter_id: field("adapterId")?,
            model: field("modelName")?,
            model_effort: self.agent["modelEffort"].as_str().map(str::to_owned),
            capabilities,
            selector: activation.selector.clone().unwrap_or(Instance030::Shared),
            instance_id: activation.instance_id.clone(),
            previous_activation_id: previous.map(|a| a.id.clone()),
            discarded: instance.map(|i| i.discarded),
            delivery: activation.delivery.clone(),
            steered_into,
            steer_failure,
            phase: activation.phase.clone(),
            physical: activation.physical,
            admitted,
            failure_code,
            executor_failure_code,
            run_verdict: if interrupted {
                Some("interrupted".into())
            } else {
                state.verdict.clone()
            },
            operator,
            response,
            checkpoint,
        })
    }
}
