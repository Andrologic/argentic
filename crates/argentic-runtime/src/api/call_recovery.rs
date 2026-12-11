//! Exclusive startup of an embedded Engine with pre-authorized Call runs.
use super::*;
use crate::engine::{calls::executor, runtime::spawn_recovered_supervisors030};

impl HostState {
    /// Recover pending normal routes of completed entry Calls at exclusive startup.
    ///
    /// Call once on a fresh Engine after migrations, instead of
    /// [interrupt_previous_runs] and [Self::recover_pending_stops]. The embedding
    /// must exclude other owners and reauthorize the exact source, workspace,
    /// policy and harness registry of each supplied Start capture. An empty list
    /// authorizes no resumption. Other open runs are interrupted or continue Stop.
    /// Returns the identities attached to supervisors, not their final verdicts.
    /// On storage or startup error, discard the Engine before reopening.
    pub async fn recover_call_routes(
        &self,
        pool: &SqlitePool,
        context: &HostContext,
        tasks: &StreamTasks,
        approved: &[StartCapture030],
        current_policy: Arc<dyn crate::host::ActionPolicySource>,
    ) -> Result<Vec<FlowIdentity030>> {
        let runtime = self.flow030();
        let _startup = runtime.start_admission.write().await;
        runtime.ensure_accepting_starts()?;
        let lease = self.start_lease().await?;
        crate::sqlite::prepare_argentic_journals(pool).await?;
        let mut recovered = Vec::new();
        let mut identities = Vec::new();
        for capture in approved {
            let _policy = match executor::restart_policy(context, capture).await {
                Ok(lease) => lease,
                Err(error) if error.code == "PERMISSION" => continue,
                Err(error) => return Err(error),
            };
            let candidate = flow::recovery::adopt(
                self,
                &lease,
                pool,
                capture,
                flow::recovery::Profile::EngineCall,
                async |_, owner, _, _| match self.prepare_executors030(
                    pool,
                    context,
                    tasks,
                    owner,
                    capture,
                    current_policy.clone(),
                ) {
                    Ok(executors) => Ok(Some(executors)),
                    Err(error) if error.code == "STORAGE" => Err(error),
                    Err(_) => Ok(None),
                },
            )
            .await;
            let (adoption, executors) = match candidate {
                Ok(Some(run)) => run,
                Ok(None) => continue,
                Err(error) if matches!(error.code.as_str(), "CORRELATION" | "AUTHORITY") => {
                    continue
                }
                // A failed attachment can happen after the transfer committed.
                Err(error) => return Err(error),
            };
            let id = &capture.identity;
            // A crash immediately after the terminal commit can leave its
            // retirement ticket reserved. Reconcile and replay before dispatch.
            let ready = async {
                let broker = runtime.humans.broker(self, pool, id).await?;
                broker.observe_deadlines(self).await?;
                let mut tx = pool.begin().await?;
                persistence::replay_verify030::verify_recovered_call(&mut tx, id).await
            }
            .await;
            if let Err(error) = ready {
                // A failed read or clock write isn't evidence of divergence.
                // A fresh Engine can reconcile this committed owner on retry.
                if error.code == "STORAGE" {
                    runtime.discard_unattached_recovery(&id.system_start_id)?;
                    return Err(error);
                }
                flow::interrupt_run030(pool, &id.system_start_id, false).await?;
                runtime.discard_unattached_recovery(&id.system_start_id)?;
                continue;
            }
            recovered.push((adoption, executors));
            identities.push(id.clone());
        }
        flow::interrupt_previous_runs_except030(pool, Some(lease.generation())).await?;
        self.recover_pending_stops(pool).await?;
        spawn_recovered_supervisors030(self, pool, context, tasks, recovered)?;
        Ok(identities)
    }
}
