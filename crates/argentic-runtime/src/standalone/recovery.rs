use super::Host;
use crate::{
    agsdl_host_argentic030::session::{
        restart_checkpoint, unavailable, RestartCheckpoint, SessionResume,
    },
    engine::{flow::work_terminal_event_id030, runtime::Executors030},
    permissions::{normalize_requested, EffectivePolicy, PathContext},
    persistence::{
        dto::{EngineContext, EngineOwner, EngineWork},
        failure,
        flow030::{
            number, Activation030, FlowEffect030, FlowEffectKind030, FlowPlan030, FlowReceipt030,
            FlowState030, Instance030, Step030, WorkRef030, WorkResultRecord030,
        },
        flow_store030::{event_record_tx, retained_event_matches, StoreError030},
        start030::StartCapture030,
        Result,
    },
};
use serde_json::{json, Value};
use sqlx::{Row, SqliteConnection};
use std::{collections::BTreeMap, sync::Arc};

impl Host {
    /// Do not fence a sleeping run simply because the executable was
    /// accidentally reopened without its restart opt-in.
    pub(super) async fn protect_pending_waits(&self) -> Result<()> {
        let sleeping: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM engine_flow030_runs r
              JOIN engine_flow030_owners o USING(system_id,invocation_id)
              WHERE o.status='live' AND NOT json_extract(r.state_json,'$.stopping')
                AND json_extract(r.state_json,'$.verdict') IS NULL
                AND EXISTS(SELECT 1 FROM json_each(r.state_json,'$.waits'))
                AND NOT EXISTS(SELECT 1 FROM engine_flow030_interruptions i
                  WHERE i.system_id=o.system_id))",
        )
        .fetch_one(&self.pool)
        .await?;
        if sleeping {
            return Err(failure(
                "HOST_CAPABILITY",
                "data",
                "A durable wait is pending. Reopen with --resume-after-restart or Host::open_resuming.",
            ));
        }
        Ok(())
    }

    /// Only advertise native wait support after checking the whole graph.
    /// Standalone recovery can restore approvals and one continuous Argentic
    /// conversation with its cumulative provider budget.
    pub(super) fn qualify_waits(&self, document: &Value) -> Result<bool> {
        if document["contract"] != argentic_core::AGSDL_070 {
            return Ok(false);
        }
        let Some((pointer, _)) =
            crate::api::declared_steps(document).find(|(_, step)| step["type"] == "wait")
        else {
            return Ok(false);
        };
        let missing = |message| failure("HOST_CAPABILITY", &pointer, message);
        if !self.durable_waits {
            return Err(missing(
                "Durable wait requires --resume-after-restart or Host::open_resuming.",
            ));
        }
        let now = self
            .engine
            .flow030()
            .humans
            .clock()
            .wall_now_ms()
            .ok_or_else(|| missing("Durable wait requires a UTC clock."))?;
        for (address, step) in
            crate::api::declared_steps(document).filter(|(_, s)| s["type"] == "wait")
        {
            if let Some(duration) =
                argentic_core::durable_json::positive_integer(&step["durationMs"].to_string())
                    .and_then(|n| n.parse::<u64>().ok())
            {
                if now.checked_add(duration).is_none() {
                    return Err(failure(
                        "HOST_CAPABILITY",
                        &format!("{address}/durationMs"),
                        "Durable wait requires a representable UTC deadline.",
                    ));
                }
            }
        }

        if crate::api::declared_steps(document).any(|(_, step)| step["type"] == "call") {
            return Err(missing(
                "Standalone durable wait cannot restore a direct host call.",
            ));
        }
        Ok(true)
    }

    /// The compiler expands each composition at its call site and resolves
    /// forwarded parameter bindings. Two uses of one declaration can therefore
    /// refer to different conversations.
    pub(super) fn qualify_wait_agents(&self, document: &Value, steps: &[Step030]) -> Result<()> {
        let Some((pointer, _)) =
            crate::api::declared_steps(document).find(|(_, step)| step["type"] == "wait")
        else {
            return Ok(());
        };
        let missing = || {
            failure(
                "HOST_CAPABILITY",
                &pointer,
                "Durable wait requires a single checkpointable Argentic conversation for agent steps.",
            )
        };
        let mut session = None;
        for step in steps.iter().filter(|step| step.r#type == "agent") {
            let name = step.agent.as_deref().ok_or_else(missing)?;
            let selector = step.instance.as_ref().ok_or_else(missing)?;
            let harness = document["agents"][name]["harness"].as_str();
            if !self.context.argentic_session_checkpoints
                || harness != Some("argentic")
                || !harness
                    .and_then(|id| self.context.harnesses().get(id))
                    .and_then(|adapter| adapter.session_capabilities())
                    .is_some_and(|capabilities| capabilities.restart_checkpoint)
                || selector == &Instance030::New
                || session.is_some_and(|existing| existing != (name, selector))
            {
                return Err(missing());
            }
            session = Some((name, selector));
        }
        Ok(())
    }

    pub(super) async fn prepare_restart_executors(
        &self,
        db: &mut SqliteConnection,
        capture: &StartCapture030,
        owner: &EngineOwner,
        state: &FlowState030,
        approvals: &BTreeMap<String, String>,
    ) -> Result<Option<Executors030>> {
        if capture.versions.contract == argentic_core::AGSDL_070 {
            let Ok(plan) = serde_json::from_str::<FlowPlan030>(&capture.compiled_plan_json) else {
                return Ok(None);
            };
            let document = argentic_core::durable_json::value(&capture.authored_source)?;
            if self.qualify_wait_agents(&document, &plan.steps).is_err() {
                return Ok(None);
            }
        }
        let checkpoint = match approval_checkpoint(db, capture, state, approvals).await {
            Ok(checkpoint) => checkpoint,
            Err(error) if error.code == "STORAGE" => return Err(error),
            Err(_) => return Ok(None),
        };
        // Even an approval before the first handoff depends on the captured entry.
        // Preserve storage errors from the eligibility queries before replay.
        if !crate::persistence::replay_verify030::restart_history_matches(db, &state.identity)
            .await?
        {
            return Ok(None);
        }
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
                        .ok_or_else(unavailable)?;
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

// Called inside the same transaction that will transfer ownership.
// Every Argentic handoff shares the run allowance. Only a single serial instance
// can prove that its last idle snapshot covers every request.
async fn approval_checkpoint(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    state: &FlowState030,
    approvals: &BTreeMap<String, String>,
) -> Result<Option<RestartCheckpoint>> {
    let id = &state.identity;
    let handoffs: Vec<Option<String>> = sqlx::query_scalar(
        "SELECT h.receipt_json ->> '$.workAttempt.agent' FROM engine_flow030_handoffs h
         LEFT JOIN engine_flow030_outbox o USING(system_id,invocation_id,effect_id)
         WHERE h.system_id=? AND h.invocation_id=? AND
           (json_type(h.receipt_json,'$.workAttempt') IS NOT NULL OR o.effect_json ->> '$.kind.agent' IS NOT NULL)",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_all(&mut *db)
    .await?;
    // A missing handoff must not turn a previously admitted run into a fresh one.
    let admissions: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM engine_flow030_work_admissions WHERE system_id=? AND invocation_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_one(&mut *db)
    .await?;
    if admissions != handoffs.len() as i64 {
        return Err(unavailable());
    }
    if handoffs.is_empty() {
        return Ok(None);
    }
    let document = argentic_core::durable_json::value(&capture.authored_source)?;
    let mut agent = None;
    for name in &handoffs {
        let name = name.as_ref().ok_or_else(unavailable)?;
        match document["agents"][name]["harness"].as_str() {
            Some("argentic") => agent = Some(name),
            _ => return Err(unavailable()),
        }
    }
    let Some(agent) = agent else {
        return Ok(None);
    };
    let private: Value = serde_json::from_str(&capture.private_capture_json)?;
    // restartable_effects already proved that any remaining occurrence is
    // a never-admitted recipient with its original preparation. It has no history yet.
    let pending = |a: &Activation030| {
        capture.versions.contract == argentic_core::AGSDL_070
            && a.physical
            && a.occurrence.is_some()
            && !approvals.contains_key(&a.id)
    };
    let continuing = capture.versions.contract == argentic_core::AGSDL_070
        && (state.preparations.iter().any(|p| p.status == "pending")
            || state.activations.iter().any(&pending));
    if (approvals.is_empty() && state.waits.is_empty() && !continuing)
        || state
            .activations
            .iter()
            .any(|a| a.physical && !approvals.contains_key(&a.id) && !pending(a))
        || private.get(SessionResume::CAPTURE_KEY).is_some()
        || !number::canonical(&state.revision)
    {
        return Err(unavailable());
    }
    let works: Vec<_> = state
        .activations
        .iter()
        .filter(|a| a.agent.is_some() && a.start_effect_id.is_some() && !pending(a))
        .collect();
    let latest = *works.last().ok_or_else(unavailable)?;
    let instance = latest.instance_id.as_deref().ok_or_else(unavailable)?;
    let consistent: bool = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM engine_argentic_session_checkpoints WHERE system_id=?1 AND invocation_id=?2)=?3
          AND NOT EXISTS(SELECT 1 FROM engine_flow030_work_checks WHERE system_id=?1 AND invocation_id=?2 AND status!='ended')
          AND NOT EXISTS(SELECT 1 FROM engine_flow030_work_events WHERE system_id=?1 AND invocation_id=?2 AND decision_json IS NULL)
          AND NOT EXISTS(SELECT 1 FROM engine_flow030_clock_controls WHERE system_id=?1 AND invocation_id=?2 AND joined=0)
          AND NOT EXISTS(SELECT 1 FROM engine_argentic_publication_intents WHERE system_id=?1 AND invocation_id=?2)
          AND NOT EXISTS(SELECT 1 FROM engine_flow030_agent_mcp_http_intents WHERE system_id=?1 AND invocation_id=?2)",
    )
    .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(works.len() as i64)
    .fetch_one(&mut *db).await?;
    let [session] = state.instances.as_slice() else {
        return Err(unavailable());
    };
    if !consistent
        || works.len() != handoffs.len()
        || session.id != instance
        || session.agent != *agent
        || session.selector == Instance030::New
        || session
            .current
            .as_ref()
            .is_some_and(|id| !state.activations.iter().any(|a| a.id == *id && pending(a)))
        || session.discarded
        || (!session.queue.is_empty()
            && !crate::engine::flow::recovery::prepared_queue(db, state, session).await?)
    {
        return Err(unavailable());
    }
    let admission = expected_admission(capture, &private, &document["agents"][agent])?;
    let mut previous_end = String::from("0");
    let mut attempt = String::new();
    for work in &works {
        if work.agent.as_ref() != Some(agent)
            || work.instance_id != latest.instance_id
            || work.selector.as_ref() != Some(&session.selector)
            || work.phase != "done"
            || work.physical
            || work.stop_effect_id.is_some()
        {
            return Err(unavailable());
        }
        (previous_end, attempt) = completed_work(
            db,
            state,
            work,
            &admission,
            &previous_end,
            work.id == latest.id,
        )
        .await?;
    }
    restart_checkpoint(db, capture, latest, attempt, works.len() > 1)
        .await
        .map(Some)
}

struct Admission<'a> {
    plan: FlowPlan030,
    permissions: &'a str,
    scope: &'a str,
    evidence: Value,
}

// Rebuild the same effective policy as standalone admission, including resolved
// paths. A different home or a changed directory grant must not inherit history.
fn expected_admission<'a>(
    capture: &StartCapture030,
    private: &'a Value,
    agent: &Value,
) -> Result<Admission<'a>> {
    let scope = private["callScopeJson"].as_str().ok_or_else(unavailable)?;
    let permissions = private["callPermissionsJson"]
        .as_str()
        .ok_or_else(unavailable)?;
    let workspace: Value = serde_json::from_str(scope)?;
    let approved: Value = serde_json::from_str(permissions)?;
    let paths = PathContext {
        workspace: workspace["root"].as_str().ok_or_else(unavailable)?.into(),
        home: std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .ok_or_else(unavailable)?
            .into(),
    };
    let requested = normalize_requested(
        serde_json::from_value(agent["permissions"].clone())?,
        paths.clone(),
    )
    .map_err(|_| unavailable())?;
    let host = normalize_requested(
        serde_json::from_value(approved["agsdlHostPermissions"].clone())?,
        paths,
    )
    .map_err(|_| unavailable())?;
    let policy = EffectivePolicy::new(requested, host.clone(), host);
    Ok(Admission {
        plan: serde_json::from_str(&capture.compiled_plan_json)?,
        permissions,
        scope,
        evidence: json!({
            "effectivePolicy":policy, "policyDigest":policy.fingerprint(),
            "hostCeilingDigest":private["hostPolicySha256"]
        }),
    })
}

async fn completed_work(
    db: &mut SqliteConnection,
    state: &FlowState030,
    activation: &Activation030,
    admission: &Admission<'_>,
    previous_end: &str,
    latest: bool,
) -> Result<(String, String)> {
    let id = &state.identity;
    let effect = activation
        .start_effect_id
        .as_deref()
        .ok_or_else(unavailable)?;
    let row = sqlx::query(
        "SELECT o.effect_json,o.event_id,h.receipt_json,h.generation,h.owner_epoch,
                a.context_json,a.policy_evidence_json,a.contract_json
         FROM engine_flow030_outbox o
         JOIN engine_flow030_handoffs h USING(system_id,invocation_id,effect_id,owner_epoch)
         JOIN engine_flow030_work_admissions a ON a.system_id=h.system_id AND a.invocation_id=h.invocation_id
              AND a.start_effect_id=h.effect_id AND a.owner_epoch=h.owner_epoch AND a.generation=h.generation
         JOIN engine_flow030_work_events w ON w.system_id=a.system_id AND w.invocation_id=a.invocation_id
              AND w.activation_id=a.activation_id AND w.decision_json IS NOT NULL
              AND w.event_id='physical:' || (h.receipt_json ->> '$.workAttempt.providerAttemptId')
         JOIN engine_flow030_owners r ON r.system_id=a.system_id AND r.invocation_id=a.invocation_id AND r.capture_sha256=a.capture_sha256
         JOIN engine_argentic_session_checkpoints c ON c.system_id=a.system_id AND c.invocation_id=a.invocation_id
              AND c.activation_id=a.activation_id AND c.owner_epoch=a.owner_epoch
         WHERE o.system_id=? AND o.invocation_id=? AND o.effect_id=? AND a.activation_id=? AND c.instance_id=?
           AND (length(c.history)>0)=? AND o.status='settled' AND o.settlement_json=h.receipt_json
           AND ((h.owner_epoch=r.owner_epoch AND h.generation=r.generation) OR EXISTS(
             SELECT 1 FROM engine_flow030_previous_owners p WHERE p.system_id=h.system_id AND p.invocation_id=h.invocation_id
               AND p.owner_epoch=h.owner_epoch AND p.generation=h.generation))",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(effect)
    .bind(&activation.id)
    .bind(&activation.instance_id)
    .bind(latest)
    .fetch_optional(&mut *db)
    .await?
    .ok_or_else(unavailable)?;
    let start: FlowEffect030 = serde_json::from_str(row.try_get("effect_json")?)?;
    let FlowEffectKind030::Start {
        work, step, agent, ..
    } = &start.kind
    else {
        return Err(unavailable());
    };
    let (origin, _) = accepted_event(db, state, row.try_get("event_id")?).await?;
    let context: EngineContext = serde_json::from_str(row.try_get("context_json")?)?;
    let evidence: Value = serde_json::from_str(row.try_get("policy_evidence_json")?)?;
    let receipt: Value = serde_json::from_str(row.try_get("receipt_json")?)?;
    let generation: &str = row.try_get("generation")?;
    let epoch: &str = row.try_get("owner_epoch")?;
    let attempt = receipt["workAttempt"]["providerAttemptId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(unavailable)?;
    // A queued activation can start in the transition that joins its predecessor.
    if start.id != effect
        || start.identity != *id
        || start.revision != origin.revision
        || !origin.effect_ids.contains(&start.id)
        || number::cmp(&start.revision, previous_end).is_lt()
        || work.activation_id != activation.id
        || work.start_effect_id != effect
        || work.agent_instance_id != activation.instance_id
        || *agent != activation.agent
        || *step != activation.step
    {
        return Err(unavailable());
    }
    let owner = EngineOwner {
        system_start_id: id.system_start_id.clone(),
        owner_epoch: epoch.into(),
    };
    let admitted = EngineWork {
        system_start_id: id.system_start_id.clone(),
        flow_invocation_id: id.flow_invocation_id.clone(),
        activation_id: activation.id.clone(),
        step: step.clone(),
        agent_instance_id: work.agent_instance_id.clone(),
    };
    let contract = match step {
        Some(address) => admission
            .plan
            .steps
            .iter()
            .find(|step| {
                step.address == *address
                    && step.agent == *agent
                    && step.instance == activation.selector
            })
            .and_then(|step| step.submission_contract_json.as_ref()),
        None => admission
            .plan
            .graphless_submission_contracts
            .get(agent.as_ref().ok_or_else(unavailable)?),
    };
    if contract.map(String::as_str) != Some(row.try_get("contract_json")?)
        || context.owner != owner
        || context.work != admitted
        || context.scope_json != admission.scope
        || context.permissions_json != admission.permissions
        || context.registry_version != admission.plan.versions.registry
        || evidence != admission.evidence
        || receipt
            != json!({
                "kind":"nativeOwnedHandoff030", "identity":id, "effectId":effect,
                "ownerEpoch":epoch,"generation":generation,"requestId":format!("flow030:{}:{effect}",id.system_start_id),
                "workAttempt":{"identity":id,"owner":owner,"generation":generation,"work":admitted,
                    "startEffectId":effect,"agent":agent,"providerAttemptId":attempt}
            })
    {
        return Err(unavailable());
    }
    let end = physical_end(db, state, activation, work, attempt, &start.revision).await?;
    Ok((end, attempt.to_owned()))
}

async fn physical_end(
    db: &mut SqliteConnection,
    state: &FlowState030,
    activation: &Activation030,
    work: &WorkRef030,
    attempt: &str,
    start_revision: &str,
) -> Result<String> {
    let id = &state.identity;
    let Some(WorkResultRecord030::Completed {
        output_json,
        route_key,
    }) = &activation.result
    else {
        return Err(unavailable());
    };
    let physical = format!("physical:{attempt}");
    let terminal = work_terminal_event_id030(id, &physical)?;
    let (end, event) = accepted_event(db, state, &terminal).await?;
    if number::cmp(start_revision, &end.revision).is_ge()
        || event["kind"]
            != json!({"WorkResult":{
                "work":work, "result":{"Completed":{"output_json":output_json,"route_key":route_key}},
                "physical":{"native_receipt_id":physical,"descendants_joined":true}
            }})
    {
        return Err(unavailable());
    }
    Ok(end.revision)
}

async fn accepted_event(
    db: &mut SqliteConnection,
    state: &FlowState030,
    event: &str,
) -> Result<(FlowReceipt030, Value)> {
    let id = &state.identity;
    let (raw, receipt): (String, String) = sqlx::query_as(
        "SELECT event_json,receipt_json FROM engine_flow030_events
         WHERE system_id=? AND invocation_id=? AND event_id=? AND receipt_json IS NOT NULL
           AND json_type(event_json,'$.kind')='object'",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(event)
    .fetch_optional(&mut *db)
    .await?
    .ok_or_else(unavailable)?;
    let record = event_record_tx(db, state, event)
        .await
        .map_err(|error| match error {
            StoreError030::Sql(error) => crate::persistence::dto::EngineFailure::from(error),
            _ => unavailable(),
        })?
        .ok_or_else(unavailable)?;
    let receipt: FlowReceipt030 = serde_json::from_str(&receipt)?;
    let body: Value = serde_json::from_str(&raw)?;
    let expected = body["expectedRevision"]
        .as_str()
        .filter(|r| number::canonical(r))
        .ok_or_else(unavailable)?;
    if !retained_event_matches(&record, &raw, &receipt).map_err(|_| unavailable())?
        || body["identity"] != json!(id)
        || body["eventId"] != event
        || receipt.event_id != event
        || number::increment(expected) != receipt.revision
        || number::cmp(&receipt.revision, &state.revision).is_gt()
    {
        return Err(unavailable());
    }
    Ok((receipt, body))
}

#[cfg(test)]
mod waits {
    use super::*;
    use crate::standalone::HostOptions;
    use std::collections::BTreeSet;

    #[tokio::test]
    async fn restart_finishes_only_the_unpublished_parallel_approval_at_its_original_time() {
        approval_crash("approval.admission", false).await;
    }

    #[tokio::test]
    async fn crash_before_an_approval_handoff_rolls_back_the_claim() {
        approval_crash("effect.handoff.commit", false).await;
    }

    #[tokio::test]
    async fn an_already_uncertain_approval_is_never_reclaimed() {
        approval_crash("effect.handoff.commit", true).await;
    }

    async fn approval_crash(point: &'static str, legacy_uncertain: bool) {
        use crate::persistence::{dto::EngineEntry, public030::HumanScope030};
        use crate::standalone::HumanSubmission;
        use std::time::Duration;
        use tokio::time::timeout;

        let document = json!({
            "contract":"agsdl-0.7.0","id":"cross-approval","agents":{},
            "flow":{"entry":"root","steps":{
                "root":{"type":"approval","title":"Root","next":{"yes":["left","right"]}},
                "left":{"type":"approval","title":"Left","timeoutMs":86400000,"next":{"yes":"gather"}},
                "right":{"type":"wait","durationMs":100,"next":"gather"},
                "gather":{"type":"join"}
            }}
        });
        let temp = tempfile::tempdir().unwrap();
        let data = temp.path().join("data");
        let workspace = temp.path().join("workspace");
        let policy = temp.path().join("policy.json");
        let source = temp.path().join("source.json");
        let approval = br#"{"owner":{"projectId":"project","planId":"plan","branch":"standalone"},"sourceRevision":"1","permissions":"workspace","readOnly":false}"#;
        std::fs::create_dir(&workspace).unwrap();
        std::fs::write(&policy, approval).unwrap();
        std::fs::write(&source, document.to_string()).unwrap();
        let digest = crate::source::sha256(approval);
        let allowed = BTreeSet::new();
        let open = || {
            Host::open_resuming(
                HostOptions::new(&data, &workspace, &source, &policy, &digest),
                &allowed,
                Ok,
            )
        };
        let host = open().await.unwrap();
        let start = host
            .start(
                "start".into(),
                Some(EngineEntry {
                    delivery_id: "entry".into(),
                    message_json: r#"{"prompt":"Review"}"#.into(),
                }),
                false,
            )
            .await
            .unwrap();
        let id = start.receipt.identity;
        let scope = HumanScope030 {
            system_start_id: id.system_start_id.clone(),
            source: start.capture.source,
        };
        let submit = |request: crate::persistence::public030::PublicHumanRequest030,
                      answer: &str| HumanSubmission {
            answer_id: Some(answer.to_owned()),
            scope: scope.clone(),
            request_id: request.id,
            expected_revision: request.revision,
            answer: crate::api::HumanAnswer030::Approval {
                choice: "yes".into(),
                comment: "Approved".into(),
            },
        };
        let root = timeout(Duration::from_secs(10), async {
            loop {
                if let Some(request) = host
                    .humans(scope.clone(), None)
                    .await
                    .unwrap()
                    .requests
                    .into_iter()
                    .next()
                {
                    break request;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let runtime = host.engine.flow030();
        let gap = runtime.install_operator_test_hook(point);
        host.submit_person(submit(root, "first")).await.unwrap();
        timeout(Duration::from_secs(10), gap.reached())
            .await
            .unwrap();
        let row = sqlx::query(
            "SELECT o.effect_id,o.status,t.started_ms,h.receipt_json
             FROM engine_flow030_outbox o LEFT JOIN engine_flow030_handoffs h USING(effect_id)
             LEFT JOIN engine_flow030_handoff_clock t ON t.start_effect_id=h.effect_id
             WHERE o.effect_json ->> '$.kind.step[0]'='left'",
        )
        .fetch_one(&host.pool)
        .await
        .unwrap();
        let effect: String = row.get("effect_id");
        let started: Option<String> = row.get("started_ms");
        let receipt: Option<String> = row.get("receipt_json");
        let published = point == "approval.admission";
        assert_eq!(
            row.get::<&str, _>("status"),
            if published { "settled" } else { "pending" }
        );
        assert_eq!(started.is_some(), published);
        assert_eq!(receipt.is_some(), published);
        runtime
            .supervisors
            .crash_operator_fixture(&id.system_start_id)
            .await;
        host.tasks
            .cancel_owned(&format!("flow030:{}:{effect}", id.system_start_id))
            .await
            .unwrap();
        if legacy_uncertain {
            // Simulate the durable intermediate state written by a two-commit
            // host. No evidence proves whether the claim reached its owner.
            let changed = sqlx::query(
                "UPDATE engine_flow030_outbox SET status='uncertain' WHERE effect_id=? AND status='pending'",
            ).bind(&effect).execute(&host.pool).await.unwrap();
            assert_eq!(changed.rows_affected(), 1);
        }
        host.pool.close().await;
        drop(host);

        let after = open().await.unwrap();
        if legacy_uncertain {
            assert!(after.runs().await.unwrap()[0].interrupted);
            assert_eq!(after.humans(scope.clone(), None).await.unwrap().total, "1");
            after.shutdown(&[]).await.unwrap();
            after.close().await.unwrap();
            return;
        }
        let page = timeout(Duration::from_secs(10), async {
            loop {
                let page = after.humans(scope.clone(), None).await.unwrap();
                if page.total != "1" {
                    break page;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(page.total, "2", "{page:?}");
        let mut open_requests = page.requests.into_iter().filter(|e| e.status == "open");
        let left = open_requests.next().unwrap();
        assert!(open_requests.next().is_none());
        let recorded: (String, String, String) = sqlx::query_as(
            "SELECT h.receipt_json,w.admitted_ms,r.opened_ms FROM engine_flow030_clock_works w
             JOIN engine_flow030_handoffs h ON h.effect_id=w.start_effect_id
             JOIN engine_flow030_human_requests r ON r.work_ids_json=json_array(w.activation_id)
             WHERE w.start_effect_id=? AND r.request_id=?",
        )
        .bind(&effect)
        .bind(&left.id)
        .fetch_one(&after.pool)
        .await
        .unwrap();
        assert_eq!(recorded.1, recorded.2);
        if let (Some(receipt), Some(started)) = (receipt, started) {
            assert_eq!(recorded.0, receipt);
            assert_eq!(recorded.1, started);
        }
        after.submit_person(submit(left, "second")).await.unwrap();
        timeout(
            Duration::from_secs(10),
            after.engine.flow030().supervisors.wait(&id.system_start_id),
        )
        .await
        .unwrap()
        .unwrap();
        let verdict: String =
            sqlx::query_scalar("SELECT state_json ->> '$.verdict' FROM engine_flow030_runs")
                .fetch_one(&after.pool)
                .await
                .unwrap();
        assert_eq!(verdict, "succeeded");
        after.shutdown(&[]).await.unwrap();
        after.close().await.unwrap();
        let replay = crate::persistence::replay_verify030::verify_path030(
            &data.join("engine.sqlite"),
            &id.system_start_id,
            &id.flow_invocation_id,
        )
        .await;
        assert!(replay.ok, "{replay:?}");
    }

    #[tokio::test]
    async fn unsupported_graph_and_unrepresentable_wait_refuse_before_start() {
        let application = include_str!("../../../argentic-core/tests/fixtures/conformance-070/cases/application-follow-up.json");
        let bounds = include_str!(
            "../../../argentic-core/tests/fixtures/conformance-070/cases/duration-bounds.json"
        );
        for (document, overflow, diagnostic) in [
            (application, false, "resume-after-restart"),
            (bounds, true, "representable UTC deadline"),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let data = root.join("data");
            let workspace = root.join("workspace");
            let policy = root.join("policy.json");
            let source = root.join("source.json");
            let approval = br#"{"owner":{"projectId":"project","planId":"plan","branch":"standalone"},"sourceRevision":"1","permissions":"workspace","readOnly":false}"#;
            std::fs::create_dir(&workspace).unwrap();
            std::fs::write(&policy, approval).unwrap();
            std::fs::write(&source, document).unwrap();
            let digest = crate::source::sha256(approval);
            let options = HostOptions::new(&data, &workspace, &source, &policy, &digest);
            let allowed = BTreeSet::new();
            let host = Host::open_configured(options, overflow.then_some(&allowed), Ok)
                .await
                .unwrap();
            if overflow {
                let clock = host.engine.flow030().humans.virtual_clock().await.unwrap();
                clock.advance_to(u64::MAX - 1).unwrap();
            }
            let entry = crate::persistence::dto::EngineEntry {
                delivery_id: "start".into(),
                message_json: "{}".into(),
            };
            let failure = host
                .preflight_with_harnesses(Some(&entry), &allowed)
                .await
                .unwrap_err()
                .into_failure();
            assert_eq!(failure.code, "HOST_CAPABILITY");
            assert!(failure.message.contains(diagnostic), "{failure:?}");
            let failure = host
                .start_with_harnesses("refused".into(), Some(entry), &allowed)
                .await
                .unwrap_err();
            assert_eq!(failure.code, "HOST_CAPABILITY");
            let created:i64 = sqlx::query_scalar(
                "SELECT (SELECT count(*) FROM engine_flow030_runs) + (SELECT count(*) FROM engine_flow030_outbox)"
            ).fetch_one(&host.pool).await.unwrap();
            assert_eq!(created, 0);
            host.shutdown(&[]).await.unwrap();
            host.close().await.unwrap();
        }
    }
}
