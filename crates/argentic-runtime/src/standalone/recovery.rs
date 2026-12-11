use super::Host;
use crate::{
    agsdl_host_argentic030::session::restart_checkpoint,
    engine::runtime::Executors030,
    persistence::{dto::EngineOwner, flow030::FlowState030, start030::StartCapture030, Result},
};
use sqlx::SqliteConnection;
use std::{collections::BTreeMap, sync::Arc};

impl Host {
    pub(super) async fn prepare_restart_executors(
        &self,
        db: &mut SqliteConnection,
        capture: &StartCapture030,
        owner: &EngineOwner,
        state: &FlowState030,
        approvals: &BTreeMap<String, String>,
    ) -> Result<Option<Executors030>> {
        let id = &capture.identity;
        let handoffs: Vec<(String, String, String, String)> = sqlx::query_as(
            "SELECT a.value ->> '$.harness', h.effect_id, a.key, h.receipt_json ->> '$.workAttempt.work.activationId'
             FROM engine_flow030_handoffs h
             JOIN json_each(?, '$.agents') a ON a.key=h.receipt_json ->> '$.workAttempt.agent'
             WHERE h.system_id=? AND h.invocation_id=? AND a.value ->> '$.harness' IN ('argentic', 'codex')
             LIMIT 2",
        )
        .bind(&capture.authored_source)
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .fetch_all(&mut *db)
        .await?;
        let checkpoint = match handoffs.as_slice() {
            [] => None,
            [(harness, effect, agent, activation)]
                if harness == "argentic" && !approvals.is_empty() =>
            {
                // The run budget in this one checkpoint accounts for every Argentic
                // request only when this was the sole agent handoff. All remaining
                // physical work must already be waiting for native approval.
                if state
                    .activations
                    .iter()
                    .any(|a| a.physical && !approvals.contains_key(&a.id))
                {
                    return Ok(None);
                }
                let checkpoint =
                    restart_checkpoint(db, capture, state, effect, agent, activation).await?;
                let Some(checkpoint) = checkpoint else {
                    return Ok(None);
                };
                Some(checkpoint)
            }
            _ => return Ok(None),
        };
        let prepared = self
            .engine
            .prepare_executors030(
                &self.pool,
                &self.context,
                &self.tasks,
                owner,
                capture,
                Arc::new(self.policies.clone()),
            )
            .and_then(|mut executors| {
                if let Some(checkpoint) = checkpoint {
                    let executor = executors
                        .agents
                        .get_mut("argentic")
                        .and_then(Arc::get_mut)
                        .ok_or_else(crate::agsdl_host_argentic030::session::unavailable)?;
                    checkpoint.restore(executor, capture)?;
                }
                Ok(executors)
            });
        match prepared {
            Ok(executors) => Ok(Some(executors)),
            Err(error) if error.code == "STORAGE" => Err(error),
            Err(_) => Ok(None),
        }
    }
}
