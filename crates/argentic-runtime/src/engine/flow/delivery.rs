//! Graphless message admission against the retained 0.3 capture.
use super::*;
use crate::engine::projection::RuntimeProjectionScope030;
use crate::persistence::flow030::{FlowPlan030, Instance030};
use std::{
    collections::BTreeSet,
    num::{NonZeroU32, NonZeroU64},
};

pub(super) struct BacklogLimits {
    messages: NonZeroU32,
    message_bytes: NonZeroU64,
}

impl HostState {
    /// Configure the per-run backlog of external deliveries once, before use.
    /// The byte limit counts UTF-8 bytes of the original message JSON.
    pub fn set_delivery_backlog_limits(
        &self,
        messages: NonZeroU32,
        message_bytes: NonZeroU64,
    ) -> Result<()> {
        self.flow030()
            .delivery_backlog_limits
            .set(BacklogLimits {
                messages,
                message_bytes,
            })
            .map_err(|_| {
                failure(
                    "CORRELATION",
                    "delivery",
                    "Delivery backlog limits are already configured",
                )
            })
    }
}

impl BacklogLimits {
    async fn check(
        &self,
        db: &mut SqliteConnection,
        state: &FlowState030,
        message_bytes: u64,
    ) -> Result<()> {
        if message_bytes > self.message_bytes.get() {
            return Err(failure(
                "INPUT_LIMIT",
                "message",
                "Message exceeds the delivery backlog byte limit",
            ));
        }
        let pending = state.activations.iter().filter(|activation| {
            activation.step.is_none()
                && activation.sender.as_deref() == Some("host")
                && activation.phase != "done"
        });
        let starts: Vec<_> = pending
            .clone()
            .filter_map(|activation| activation.start_effect_id.as_deref())
            .collect();
        let admitted_starts: BTreeSet<String> = sqlx::query_scalar(
            "SELECT o.effect_id FROM json_each(?3) AS live
             CROSS JOIN engine_flow030_outbox AS o
               ON o.system_id=?1 AND o.invocation_id=?2 AND o.effect_id=live.value
             WHERE o.status='settled' AND json_extract(o.effect_json,'$.id')=o.effect_id
               AND json_extract(o.effect_json,'$.kind.kind')='start'
               AND json_extract(o.settlement_json,'$.kind')='nativeOwnedHandoff030'",
        )
        .bind(&state.identity.system_start_id)
        .bind(&state.identity.flow_invocation_id)
        .bind(serde_json::to_string(&starts)?)
        .fetch_all(db)
        .await?
        .into_iter()
        .collect();
        let mut count = 1u32;
        let mut bytes = message_bytes;
        for activation in pending {
            if activation
                .start_effect_id
                .as_deref()
                .is_some_and(|id| admitted_starts.contains(id))
            {
                continue;
            }
            count = count.saturating_add(1);
            bytes = bytes
                .saturating_add(activation.message_json.as_ref().map_or(0, String::len) as u64);
            if count > self.messages.get() || bytes > self.message_bytes.get() {
                return Err(failure(
                    "DELIVERY_BUSY",
                    "delivery",
                    "Pending deliveries have reached this run's backlog limit",
                ));
            }
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliveryRequest030 {
    pub scope: RuntimeProjectionScope030,
    pub delivery_id: String,
    pub agent_name: String,
    /// Absent selects the shared instance. A name selects an existing or new named instance.
    pub instance: Option<String>,
    pub delivery: String,
    pub message_json: String,
}
#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeliveryReceipt030 {
    pub scope: RuntimeProjectionScope030,
    pub delivery_id: String,
    pub event_id: String,
    pub revision: String,
}

pub(crate) fn delivery_event_id(key: &str) -> Result<String> {
    if key.is_empty() || key.len() > 128 {
        return Err(failure(
            "INPUT_CONSTRAINT",
            "deliveryId",
            "A delivery ID must contain 1 to 128 UTF-8 bytes",
        ));
    }
    Ok(format!("deliver030:{:x}", Sha256::digest(key.as_bytes())))
}

pub(crate) async fn deliver030(
    host: &HostState,
    pool: &SqlitePool,
    request: DeliveryRequest030,
) -> Result<DeliveryReceipt030> {
    let event_id = delivery_event_id(&request.delivery_id)?;
    if request.message_json.len() > 1_000_000
        || !["queue", "steer"].contains(&request.delivery.as_str())
        || request.instance.as_ref().is_some_and(|s| {
            s == "new"
                || s.is_empty()
                || s.len() > 64
                || !s
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        })
    {
        return Err(failure(
            "INPUT_CONSTRAINT",
            "message",
            "Invalid message delivery",
        ));
    }
    crate::persistence::validate_json(&request.message_json)?;
    let lease = host.start_lease().await?;
    let owner = lease.owner(&request.scope.system_start_id)?;
    #[cfg(test)]
    host.flow030().operator_test_yield("delivery.inspect").await;
    let (capture, pump_clock) = {
        let (_gate, mut tx, capture) = begin_run_inspection(host, pool, &owner, &lease).await?;
        let authority = Authority {
            runtime: host.flow030(),
            lease: &lease,
            owner: owner.clone(),
        };
        let state = flow_store030::read_state_tx(&mut tx, &authority, &capture.identity)
            .await
            .map_err(store_error)?;
        tx.commit().await?;
        lease.ensure_live()?;
        (capture, !state.stopping && state.verdict.is_none())
    };
    if capture.source != request.scope.source
        || capture.identity.snapshot_id != request.scope.snapshot_id
    {
        return Err(failure(
            "CORRELATION",
            "scope",
            "Message target differs from the retained run",
        ));
    }
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    let current = argentic_core::uses_040_flow(&plan.versions.contract);
    if (plan.entry.is_some() && !current)
        || !plan
            .graphless_submission_contracts
            .contains_key(&request.agent_name)
    {
        return Err(failure(
            "INPUT_CONSTRAINT",
            "agent",
            "External messages require an agent in a document without a flow",
        ));
    }
    if !lease
        .validate_delivery(plan.document_json, request.message_json.clone())
        .await?
    {
        return Err(failure(
            "INPUT_CONSTRAINT",
            "message",
            "Message does not satisfy this agent's input contract",
        ));
    }
    let dispatcher = current
        .then(|| {
            host.flow030()
                .supervisors
                .dispatcher(&request.scope.system_start_id)
        })
        .flatten();
    #[cfg(test)]
    host.flow030()
        .operator_test_yield("delivery.dispatch")
        .await;
    let _dispatch = match dispatcher
        .as_ref()
        .and_then(|dispatch| dispatch.lock.as_ref())
    {
        Some(gate) => Some(gate.lock().await),
        None => None,
    };
    let broker = if dispatcher.is_some() {
        Some(
            host.flow030()
                .humans
                .broker(host, pool, &capture.identity)
                .await?,
        )
    } else {
        None
    };
    let _clock = match &broker {
        Some(broker) => {
            let guard = broker.operation.lock().await;
            if pump_clock {
                broker
                    .pump(host, &tokio_util::sync::CancellationToken::new())
                    .await?;
            }
            Some(guard)
        }
        None => None,
    };
    #[cfg(test)]
    host.flow030()
        .operator_test_yield("delivery.admission")
        .await;
    let _admission = host
        .run_admission_lock(&request.scope.system_start_id)
        .lock_owned()
        .await;
    let authority = Authority {
        runtime: host.flow030(),
        lease: &lease,
        owner,
    };
    let mut db = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous=FULL")
        .execute(&mut *db)
        .await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    let state = flow_store030::read_state_tx(&mut tx, &authority, &capture.identity)
        .await
        .map_err(store_error)?;
    let kind = FlowEventKind030::Deliver {
        agent: request.agent_name,
        instance: request
            .instance
            .map(|name| Instance030::Named { name })
            .unwrap_or(Instance030::Shared),
        delivery: request.delivery,
        message_json: request.message_json,
        sender: "host".into(),
    };
    // Reuse the retained event's revision for exact idempotent readback. A changed
    // payload with the same id conflicts instead of creating a second message.
    let previous: Option<String> = sqlx::query_scalar("SELECT event_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND event_id=?")
        .bind(&capture.identity.system_start_id).bind(&capture.identity.flow_invocation_id).bind(&event_id).fetch_optional(&mut *tx).await?;
    let expected_revision = match previous {
        Some(raw) => serde_json::from_str::<Value>(&raw)?["expectedRevision"]
            .as_str()
            .ok_or_else(refused)?
            .to_owned(),
        None => {
            if let FlowEventKind030::Deliver {
                agent,
                instance,
                delivery,
                message_json,
                ..
            } = &kind
            {
                crate::harness::require_delivery(
                    &capture.registry_json,
                    &plan.agents,
                    agent,
                    delivery,
                )?;
                let hold = state
                    .instances
                    .iter()
                    .find(|i| &i.agent == agent && &i.selector == instance && !i.discarded)
                    .and_then(|i| state.operator_holds.get(i.current.as_ref()?));
                if plan.entry.is_some() && hold.is_none() {
                    return Err(failure(
                        "INPUT_CONSTRAINT",
                        "agent",
                        "Messages in a flow require a held agent instance",
                    ));
                }
                if !state.paused && hold.is_some_and(|hold| !hold.ready) {
                    return Err(operator::conflict("The turn interruption is still pending"));
                }
                if let Some(limits) = host.flow030().delivery_backlog_limits.get() {
                    limits
                        .check(&mut tx, &state, message_json.len() as u64)
                        .await?;
                }
            }
            state.revision.clone()
        }
    };
    let event = FlowEvent030 {
        identity: capture.identity,
        event_id: event_id.clone(),
        expected_revision,
        kind,
    };
    let applied = apply_native_event_transaction030(
        host.flow030(),
        &lease,
        tx,
        &event,
        // Deliver can release a hold but only an operator transition creates
        // one. With no existing hold there is no clock change to reserve.
        broker
            .as_deref()
            .filter(|_| !state.operator_holds.is_empty())
            .map(|broker| (broker, &state)),
    )
    .await?;
    host.flow030()
        .supervisors
        .wake(&request.scope.system_start_id);
    let revision = match applied {
        Apply030::Applied(r) | Apply030::Replayed(r) => r.revision,
        Apply030::Diagnostic(_) => {
            return Err(failure(
                "UNSPECIFIED_SHARED_CANCELLATION",
                "delivery",
                "Shared cancellation requires a specification decision; stop this run",
            ))
        }
    };
    Ok(DeliveryReceipt030 {
        scope: request.scope,
        delivery_id: request.delivery_id,
        event_id,
        revision,
    })
}
