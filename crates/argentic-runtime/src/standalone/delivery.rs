//! Resolve a caller's delivery key without re-entering the dispatcher.
use super::{api, Host, Result};
use crate::{
    engine::{flow::delivery_event_id, projection},
    persistence::{
        flow030::{FlowState030, Instance030},
        replay_verify030::{delivery_mismatch as mismatch, delivery_receipt},
    },
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sqlx::SqliteConnection;

/// One committed snapshot. Absence of a receipt does not rule out an
/// in-flight command committing later under the same key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliveryLookup {
    /// Retained run and source.
    pub scope: api::RuntimeProjectionScope030,
    /// The caller's exact key within this run.
    pub delivery_id: String,
    /// Current flow revision, including events after acceptance.
    pub revision: String,
    /// Current verdict, if any.
    pub verdict: Option<String>,
    /// A Stop is in progress.
    pub stopping: bool,
    /// The run is paused. Reading a receipt never resumes it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    /// An operator attested termination of a previous host's work.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stop_attested: bool,
    /// Physical termination is unconfirmed for this run.
    pub termination_uncertain: bool,
    /// Only accepted Deliver commands have an activation.
    pub delivery: Option<DeliveryStatus>,
}

/// Receipt and current disposition of one host delivery, without its body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliveryStatus {
    /// Stable event from the original delivery receipt.
    pub event_id: String,
    /// Revision at which the message was accepted by the host.
    pub accepted_revision: String,
    /// The message activation, distinct from a recipient of steering.
    pub activation_id: String,
    /// Agent named by the caller.
    pub agent_name: String,
    /// Named instance, or null for the shared instance.
    pub instance: Option<String>,
    /// Requested queue or steer mode.
    pub delivery: String,
    /// Current activation phase.
    pub phase: String,
    /// Position in the same reducer order as the inspect command.
    pub sequence: String,
    /// Message states reported by the runtime projection.
    pub statuses: Vec<String>,
    /// Attempted steer target, even on failure or fallback.
    pub target_activation_id: Option<String>,
    /// Failure code for a failed steer.
    pub steer_failure: Option<String>,
    /// The host admitted a separate work for this message. This does not
    /// establish that a provider saw it.
    pub admitted: bool,
    /// Recipient of a confirmed steer. A queued fallback never sets this.
    pub steered_into: Option<String>,
}

impl Host {
    /// Find a delivery in one read transaction, including after shutdown or
    /// restart. This cannot create a message, release a hold or start work.
    pub async fn lookup_delivery(
        &self,
        query: &api::RuntimeProjectionQuery030,
        delivery_id: &str,
    ) -> Result<DeliveryLookup> {
        let event_id = delivery_event_id(delivery_id)?;
        let mut tx = self.pool.begin().await?;
        let (page, state) =
            projection::read_delivery_on(&self.engine, &mut tx, query.clone(), &event_id).await?;
        let delivery = read_status(&mut tx, state, page.items, event_id).await?;
        tx.commit().await?;
        Ok(DeliveryLookup {
            scope: page.scope,
            delivery_id: delivery_id.to_owned(),
            revision: page.revision,
            verdict: page.verdict,
            stopping: page.stopping,
            paused: page.paused,
            stop_attested: page.stop_resolution.is_some(),
            termination_uncertain: page.termination_uncertain,
            delivery,
        })
    }
}

async fn read_status(
    db: &mut SqliteConnection,
    state: FlowState030,
    items: Vec<projection::RuntimeProjectionItem030>,
    event_id: String,
) -> Result<Option<DeliveryStatus>> {
    let Some((receipt, admitted)) = delivery_receipt(db, &state, &event_id).await? else {
        return if items.is_empty() {
            Ok(None)
        } else {
            Err(mismatch())
        };
    };
    let id = &state.identity;
    let [projection::RuntimeProjectionItem030::Activation { value: work }] = items.as_slice()
    else {
        return Err(mismatch());
    };
    let activation_id = id.delivery_activation_id(&event_id);
    let activation = state
        .activations
        .iter()
        .find(|a| a.id == activation_id)
        .ok_or_else(mismatch)?;
    let message = work.message.as_ref().ok_or_else(mismatch)?;
    if work.id != activation_id
        || work.step.is_some()
        || activation.sender.as_deref() != Some("host")
        || !matches!(message.delivery.as_str(), "steer" | "queue")
    {
        return Err(mismatch());
    }
    let instance = match &activation.selector {
        Some(Instance030::Named { name }) => Some(name.clone()),
        Some(Instance030::Shared) => None,
        _ => return Err(mismatch()),
    };
    let steered_into = message.target_activation_id.clone().filter(|_| {
        activation.start_effect_id.is_none()
            && message.statuses.iter().any(|s| s == "consumed")
            && !message.statuses.iter().any(|s| s == "fallback")
    });
    Ok(Some(DeliveryStatus {
        event_id,
        accepted_revision: receipt.revision,
        activation_id,
        agent_name: work.agent.clone().ok_or_else(mismatch)?,
        instance,
        delivery: message.delivery.clone(),
        phase: work.phase.clone(),
        sequence: message.sequence.clone(),
        statuses: message.statuses.clone(),
        target_activation_id: message.target_activation_id.clone(),
        steer_failure: message.steer_failure.clone(),
        admitted,
        steered_into,
    }))
}
