use super::Host;
use crate::{
    agsdl_host_argentic030::{
        run_checkpoint,
        session::{unavailable, RestartCheckpoint, RestartSession, SessionResume},
    },
    engine::{flow::work_terminal_event_id030, runtime::Executors030},
    permissions::{normalize_requested, EffectivePolicy, PathContext},
    persistence::{
        dto::{EngineContext, EngineOwner, EngineWork},
        failure,
        flow030::{
            number, Activation030, DeferredOperator030, FlowEffect030, FlowEffectKind030,
            FlowPlan030, FlowReceipt030, FlowState030, Instance030, InstanceState030, Step030,
            WorkRef030, WorkResultRecord030,
        },
        flow_store030::{event_record_tx, retained_event_matches, StoreError030},
        start030::StartCapture030,
        Result,
    },
};
use serde_json::{json, Value};
use sqlx::{Row, SqliteConnection};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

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
    /// The resolved plan determines which conversations need history and
    /// whether independent native instances need an ordered budget journal.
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
    pub(super) fn qualify_wait_agents(
        &self,
        document: &Value,
        steps: &[Step030],
        registry: &Value,
    ) -> Result<BTreeSet<String>> {
        let mut external = BTreeSet::new();
        // An unreferenced composition can declare a wait without adding one
        // to the executable graph. Keep ordinary approval recovery in that case.
        if !steps.iter().any(|step| step.r#type == "wait") {
            return Ok(external);
        }
        let Some((pointer, _)) =
            crate::api::declared_steps(document).find(|(_, step)| step["type"] == "wait")
        else {
            return Ok(external);
        };
        let missing = || {
            failure(
                "HOST_CAPABILITY",
                &pointer,
                "Durable wait requires checkpointable Argentic conversations or fresh instances of the built-in Codex, Claude Code or OpenCode adapters.",
            )
        };
        let mut has_native = false;
        for step in steps.iter().filter(|step| step.r#type == "agent") {
            let name = step.agent.as_deref().ok_or_else(missing)?;
            let selector = step.instance.as_ref().ok_or_else(missing)?;
            let harness = document["agents"][name]["harness"]
                .as_str()
                .ok_or_else(missing)?;
            if selector == &Instance030::New {
                // A missing selector means shared. Cross-check the declaration
                // because the executor also reads it when leasing a session.
                if step.delivery.is_some()
                    || argentic_core::durable_json::value(&step.declaration_json)?["instance"]
                        != "new"
                {
                    return Err(missing());
                }
                if harness != "argentic" {
                    if external.insert(name.to_owned()) {
                        self.context
                            .harnesses()
                            .require_discardable(registry, name, harness)
                            .map_err(|_| missing())?;
                    }
                    continue;
                }
            }
            if !self.context.argentic_session_checkpoints
                || harness != "argentic"
                || !self
                    .context
                    .harnesses()
                    .get(harness)
                    .and_then(|adapter| adapter.session_capabilities())
                    .is_some_and(|capabilities| capabilities.restart_checkpoint)
            {
                return Err(missing());
            }
            has_native = true;
        }
        let shared_budget = run_checkpoint::independent_instances(steps, |name| {
            document["agents"][name]["harness"] == "argentic"
        });
        if (shared_budget && !self.context.retain_argentic_run_checkpoints)
            || ((shared_budget || (!external.is_empty() && has_native))
                && !self.context.harnesses().has_native_argentic())
        {
            return Err(missing());
        }
        Ok(external)
    }

    /// Validate the installed profiles before opening the ownership
    /// transaction. adopt() subsequently rechecks these exact capture bytes.
    pub(super) async fn wait_recovery_agents(
        &self,
        capture: &StartCapture030,
        document: &Value,
        workspace: &std::path::Path,
    ) -> Result<BTreeSet<String>> {
        if !self.qualify_waits(document)? {
            return Ok(BTreeSet::new());
        }
        let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
        let registry = argentic_core::durable_json::value(&capture.registry_json)?;
        let external = self.qualify_wait_agents(document, &plan.steps, &registry)?;
        let mut installed = BTreeMap::new();
        for name in &external {
            let frozen = plan
                .agents
                .iter()
                .find(|a| a["agentName"] == *name)
                .ok_or_else(unavailable)?;
            let harness = document["agents"][name]["harness"]
                .as_str()
                .ok_or_else(unavailable)?;
            let observed = crate::harness::captured_observation(&registry, frozen)?;
            if capture.versions.contract != argentic_core::AGSDL_070
                || plan.versions.contract != argentic_core::AGSDL_070
                || frozen["harness"] != harness
                || !observed["capabilities"].as_array().is_some_and(|caps| {
                    caps.iter().any(|cap| {
                        cap["name"] == "instance.new"
                            && cap["support"] == "native"
                            && cap["evidenceJson"] == frozen["evidenceJson"]
                    })
                })
            {
                return Err(unavailable());
            }
            if let Some(previous) = installed.insert(harness, &frozen["evidenceJson"]) {
                if previous != &frozen["evidenceJson"] {
                    return Err(unavailable());
                }
            } else {
                self.context
                    .harnesses()
                    .check_discardable_installation(&self.context, workspace, harness, frozen)
                    .await?;
            }
        }
        Ok(external)
    }

    pub(super) async fn prepare_restart_executors(
        &self,
        db: &mut SqliteConnection,
        capture: &StartCapture030,
        owner: &EngineOwner,
        state: &FlowState030,
        approvals: &BTreeMap<String, String>,
        external: &BTreeSet<String>,
    ) -> Result<Option<Executors030>> {
        let mut deferred = PausedResults::default();
        if capture.versions.contract == argentic_core::AGSDL_070 {
            let Ok(plan) = serde_json::from_str::<FlowPlan030>(&capture.compiled_plan_json) else {
                return Ok(None);
            };
            let Some(results) = paused_results(db, state, &plan).await? else {
                return Ok(None);
            };
            deferred = results;
        }
        let checkpoint =
            match verified_checkpoint(db, capture, state, approvals, &deferred, external).await {
                Ok(checkpoint) => checkpoint,
                Err(error) if error.code == "STORAGE" => return Err(error),
                Err(_) => return Ok(None),
            };
        // The entire clock prefix must agree before the owner can change.
        // Even idle workflows can depend on a previously consumed approval.
        let verified = crate::persistence::replay_verify030::restart_history_with_clocks(
            db,
            &state.identity,
            &deferred.approvals,
            approvals,
        )
        .await?;
        if !verified {
            return Ok(None);
        }
        let prepared = async {
            let mut executors = self.engine.prepare_executors030(
                &self.pool,
                &self.context,
                &self.tasks,
                owner,
                capture,
                Arc::new(self.policies.clone()),
            )?;
            if let Some(checkpoint) = checkpoint {
                let executor = executors
                    .agents
                    .get_mut("argentic")
                    .and_then(Arc::get_mut)
                    .ok_or_else(unavailable)?;
                checkpoint.restore(db, executor, capture).await?;
            }
            Ok::<_, crate::persistence::dto::EngineFailure>(executors)
        }
        .await;
        match prepared {
            Ok(executors) => Ok(Some(executors)),
            Err(error) if error.code == "STORAGE" => Err(error),
            Err(_) => Ok(None),
        }
    }
}

#[derive(Default)]
struct PausedResults {
    approvals: BTreeSet<String>,
    agents: BTreeMap<String, String>,
}

impl PausedResults {
    fn is_empty(&self) -> bool {
        self.approvals.is_empty() && self.agents.is_empty()
    }
}

/// A pause defers routing even after physical work has ended. At most one
/// result per instance can be the last work of that instance.
async fn paused_results(
    db: &mut SqliteConnection,
    state: &FlowState030,
    plan: &FlowPlan030,
) -> Result<Option<PausedResults>> {
    let mut pending = Vec::new();
    if state.paused {
        for action in &state.operator_deferred {
            if let DeferredOperator030::Result {
                activation_id,
                origin_event_id,
            } = action
            {
                pending.push((activation_id, "deferred", origin_event_id.is_some()));
            }
        }
    }
    // A cut just after ResumeRun has consumed the deferred list, but the
    // same physical result now owns a still-unclaimed route. The transfer
    // also verifies that outbox effect and the complete operator journal.
    // A composition can already own the continuation. Its producer is
    // then done and the composition itself was never a physical work.
    for p in state
        .preparations
        .iter()
        .filter(|p| p.status == "pending" && p.reference.activation_id == p.producer.activation_id)
    {
        match crate::engine::flow::wait::emitted_by_resume(db, &p.reference, &p.producer).await {
            Ok(true) => pending.push((&p.reference.activation_id, "preparing", false)),
            Ok(false) => (),
            Err(StoreError030::Sql(error)) => return Err(error.into()),
            Err(_) => return Ok(None),
        }
    }
    let mut results = PausedResults::default();
    for (activation_id, phase, failed) in pending {
        let Some(a) = state.activations.iter().find(|a| a.id == *activation_id) else {
            return Ok(None);
        };
        if a.phase != phase
            || a.physical
            || a.stop_effect_id.is_some()
            || a.start_effect_id.is_none()
            || a.result.is_none()
            || state.operator_holds.contains_key(&a.id)
        {
            return Ok(None);
        }
        if a.agent.is_some() {
            let Some(instance) = &a.instance_id else {
                return Ok(None);
            };
            if failed
                || !matches!(a.result, Some(WorkResultRecord030::Completed { .. }))
                || results
                    .agents
                    .insert(instance.clone(), a.id.clone())
                    .is_some()
            {
                return Ok(None);
            }
        } else if plan
            .steps
            .iter()
            .any(|step| Some(&step.address) == a.step.as_ref() && step.r#type == "approval")
        {
            let Some(request) = acknowledged_approval(db, state, a).await? else {
                return Ok(None);
            };
            results.approvals.insert(request);
        }
    }
    Ok(Some(results))
}

/// During Pause the native approval result can already be acknowledged
/// while its route is still deferred. Correlate that terminal event with
/// the exact request. Never recreate the waiter or acknowledge it again.
async fn acknowledged_approval(
    db: &mut SqliteConnection,
    state: &FlowState030,
    activation: &Activation030,
) -> Result<Option<String>> {
    if activation.instance_id.is_some() {
        return Ok(None);
    }
    let requests: Vec<String> = sqlx::query_scalar(
        "SELECT r.request_id FROM engine_flow030_human_requests r
         JOIN engine_flow030_human_resolution_proofs p USING(system_id,invocation_id,request_id)
         JOIN engine_flow030_events e ON e.system_id=r.system_id AND e.invocation_id=r.invocation_id
           AND e.event_id='human:' || r.request_id || ':terminal'
         WHERE r.system_id=? AND r.invocation_id=? AND r.kind='approval' AND r.work_ids_json=?
           AND r.delivery='acknowledged' AND p.resolution_json=r.resolution_json
           AND e.receipt_json IS NOT NULL AND e.diagnostic_json IS NULL
           AND e.event_json ->> '$.kind.WorkResult.work.activationId'=?
           AND e.event_json ->> '$.kind.WorkResult.work.startEffectId'=?
           AND e.event_json ->> '$.kind.WorkResult.physical.native_receipt_id'=r.request_id
           AND e.event_json ->> '$.kind.WorkResult.physical.descendants_joined'=1",
    )
    .bind(&state.identity.system_start_id)
    .bind(&state.identity.flow_invocation_id)
    .bind(json!([activation.id]).to_string())
    .bind(&activation.id)
    .bind(&activation.start_effect_id)
    .fetch_all(&mut *db)
    .await?;
    Ok(match requests.as_slice() {
        [request] => Some(request.clone()),
        _ => None,
    })
}

struct Conversation<'a> {
    instance: &'a InstanceState030,
    works: Vec<&'a Activation030>,
}

struct AgentHistory<'a> {
    conversations: BTreeMap<&'a str, Conversation<'a>>,
    discarded: Vec<&'a Activation030>,
}

fn agent_history<'a>(
    state: &'a FlowState030,
    external: &BTreeSet<String>,
    ordered: bool,
    pending: &impl Fn(&Activation030) -> bool,
) -> Result<AgentHistory<'a>> {
    // Each fresh Start owns exactly one instance. A finished fresh instance
    // has been discarded and can neither own a queue nor donate history.
    // The same native agent can also have distinct continuing conversations.
    let mut fresh = BTreeMap::new();
    let mut conversations = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for session in &state.instances {
        if !seen.insert(&session.id) {
            return Err(unavailable());
        }
        let cli = external.contains(&session.agent);
        if session.selector == Instance030::New {
            if (!cli && !ordered) || !session.queue.is_empty() {
                return Err(unavailable());
            }
            fresh.insert(&session.id, session);
        } else {
            if cli || session.discarded || (!ordered && !conversations.is_empty()) {
                return Err(unavailable());
            }
            conversations.insert(
                session.id.as_str(),
                Conversation {
                    instance: session,
                    works: Vec::new(),
                },
            );
        }
    }
    let mut discarded = Vec::new();
    for work in state
        .activations
        .iter()
        .filter(|a| a.agent.is_some() && a.start_effect_id.is_some())
    {
        let name = work.agent.as_ref().ok_or_else(unavailable)?;
        let instance = work.instance_id.as_ref().ok_or_else(unavailable)?;
        let unclaimed = pending(work);
        if let Some(session) = fresh.remove(instance) {
            if session.agent != *name
                || work.selector != Some(Instance030::New)
                || session.current.as_ref() != unclaimed.then_some(&work.id)
                || session.discarded == unclaimed
            {
                return Err(unavailable());
            }
            if !unclaimed {
                discarded.push(work);
            }
        } else {
            let history = conversations
                .get_mut(instance.as_str())
                .ok_or_else(unavailable)?;
            let session = history.instance;
            if session.agent != *name || work.selector.as_ref() != Some(&session.selector) {
                return Err(unavailable());
            }
            if unclaimed {
                if session.current.as_ref() != Some(&work.id) {
                    return Err(unavailable());
                }
            } else {
                history.works.push(work);
            }
        }
    }
    if !fresh.is_empty() {
        return Err(unavailable());
    }
    Ok(AgentHistory {
        conversations,
        discarded,
    })
}

// The outbox separately proves that the physical result emitted this
// unclaimed route and that there was no handoff, claim or reservation.
fn preparing_result(state: &FlowState030, work: &Activation030) -> bool {
    work.phase == "preparing"
        && state.preparations.iter().any(|p| {
            p.status == "pending"
                && p.reference.activation_id == work.id
                && p.producer.activation_id == work.id
        })
}

fn route_error(error: StoreError030) -> crate::persistence::dto::EngineFailure {
    match error {
        StoreError030::Sql(error) => error.into(),
        _ => unavailable(),
    }
}

#[derive(Default)]
struct FinishedAgents<'a> {
    physical: BTreeMap<&'a str, String>,
    native_attempts: BTreeMap<String, String>,
}

impl<'a> FinishedAgents<'a> {
    fn remember(
        &mut self,
        work: &'a Activation030,
        attempt: &str,
        count_budget: bool,
    ) -> Result<()> {
        if self
            .physical
            .insert(&work.id, format!("physical:{attempt}"))
            .is_some()
        {
            return Err(unavailable());
        }
        if count_budget {
            self.native_attempts
                .insert(work.id.clone(), attempt.to_owned());
        }
        Ok(())
    }
}

async fn verify_discarded<'a>(
    db: &mut SqliteConnection,
    state: &FlowState030,
    plan: &FlowPlan030,
    private: &Value,
    document: &Value,
    discarded: &[&'a Activation030],
    deferred: &PausedResults,
) -> Result<FinishedAgents<'a>> {
    // Fresh works may overlap. Each must independently prove a successful
    // submission, the original policy and a joined terminal event.
    let mut policies = BTreeMap::new();
    let mut finished = FinishedAgents::default();
    let mut codex_count = 0;
    for &work in discarded {
        let name = work.agent.as_ref().ok_or_else(unavailable)?;
        let instance = work.instance_id.as_ref().ok_or_else(unavailable)?;
        if (work.phase != "done"
            && !preparing_result(state, work)
            && deferred.agents.get(instance) != Some(&work.id))
            || work.physical
            || work.stop_effect_id.is_some()
            || work.step.is_none()
        {
            return Err(unavailable());
        }
        let admission =
            match policies.entry(name) {
                std::collections::btree_map::Entry::Vacant(slot) => slot.insert(
                    expected_admission(plan, private, &document["agents"][name])?,
                ),
                std::collections::btree_map::Entry::Occupied(slot) => slot.into_mut(),
            };
        let (_, attempt) =
            completed_work(db, state, work, admission, "0", StoredHistory::Absent).await?;
        if document["agents"][name]["harness"] == "codex" {
            crate::engine::executors::codex::bindings::verify(db, &state.identity, work, &attempt)
                .await?;
            codex_count += 1;
        }
        finished.remember(
            work,
            &attempt,
            document["agents"][name]["harness"] == "argentic",
        )?;
    }
    crate::engine::executors::codex::bindings::verify_count(db, &state.identity, codex_count)
        .await?;
    Ok(finished)
}

// Called inside the same transaction that will transfer ownership.
// Each conversation proves its own continuity. An independent ordered receipt
// restores the shared request allowance when the sessions can overlap.
async fn verified_checkpoint<'a>(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    state: &'a FlowState030,
    approvals: &BTreeMap<String, String>,
    deferred: &PausedResults,
    external: &BTreeSet<String>,
) -> Result<Option<RestartCheckpoint<'a>>> {
    let id = &state.identity;
    let handoffs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM engine_flow030_handoffs h
         LEFT JOIN engine_flow030_outbox o USING(system_id,invocation_id,effect_id)
         WHERE h.system_id=? AND h.invocation_id=? AND
           (json_type(h.receipt_json,'$.workAttempt') IS NOT NULL OR o.effect_json ->> '$.kind.agent' IS NOT NULL)",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_one(&mut *db)
    .await?;
    // A missing handoff must not turn a previously admitted run into a fresh one.
    let admissions: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM engine_flow030_work_admissions WHERE system_id=? AND invocation_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_one(&mut *db)
    .await?;
    if admissions != handoffs {
        return Err(unavailable());
    }
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    let ordered = run_checkpoint::required(&plan);
    if handoffs == 0 && external.is_empty() && !ordered {
        return if deferred.agents.is_empty() {
            Ok(None)
        } else {
            Err(unavailable())
        };
    }
    let document = argentic_core::durable_json::value(&capture.authored_source)?;
    let private: Value = serde_json::from_str(&capture.private_capture_json)?;
    // restartable_effects proved the Start never left the queue. The
    // initial recipient is the only one with no previous preparation.
    let pending = |a: &Activation030| {
        capture.versions.contract == argentic_core::AGSDL_070
            && a.physical
            && !approvals.contains_key(&a.id)
            && (a.occurrence.is_some()
                || ((!external.is_empty() || ordered)
                    && handoffs == 0
                    && state.activations.len() == 1
                    && a.producer.is_none()
                    && a.step == plan.entry
                    && plan.steps.iter().any(|s| {
                        matches!(s.r#type.as_str(), "approval" | "agent")
                            && Some(&s.address) == a.step.as_ref()
                            && s.agent == a.agent
                    })))
    };
    let continuing = capture.versions.contract == argentic_core::AGSDL_070
        && (!deferred.is_empty()
            || state.preparations.iter().any(|p| p.status == "pending")
            || state.activations.iter().any(&pending));
    if (handoffs != 0 && approvals.is_empty() && state.waits.is_empty() && !continuing)
        || state
            .activations
            .iter()
            .any(|a| a.physical && !approvals.contains_key(&a.id) && !pending(a))
        || private.get(SessionResume::CAPTURE_KEY).is_some()
        || !number::canonical(&state.revision)
    {
        return Err(unavailable());
    }
    let AgentHistory {
        conversations,
        discarded,
    } = agent_history(state, external, ordered, &pending)?;
    let continuous: usize = conversations
        .values()
        .map(|session| session.works.len())
        .sum();
    if (continuous + discarded.len()) as i64 != handoffs {
        return Err(unavailable());
    }
    let consistent: bool = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM engine_argentic_session_checkpoints WHERE system_id=?1 AND invocation_id=?2)=?3
          AND NOT EXISTS(SELECT 1 FROM engine_flow030_work_checks WHERE system_id=?1 AND invocation_id=?2 AND status!='ended')
          AND NOT EXISTS(SELECT 1 FROM engine_flow030_work_events WHERE system_id=?1 AND invocation_id=?2 AND decision_json IS NULL)
          AND NOT EXISTS(SELECT 1 FROM engine_flow030_clock_controls WHERE system_id=?1 AND invocation_id=?2 AND joined=0)
          AND NOT EXISTS(SELECT 1 FROM engine_argentic_publication_intents WHERE system_id=?1 AND invocation_id=?2)
          AND NOT EXISTS(SELECT 1 FROM engine_flow030_agent_mcp_http_intents WHERE system_id=?1 AND invocation_id=?2)",
    )
    .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(continuous as i64)
    .fetch_one(&mut *db).await?;
    if !consistent {
        return Err(unavailable());
    }
    let mut finished = if !external.is_empty() || ordered {
        verify_discarded(db, state, &plan, &private, &document, &discarded, deferred).await?
    } else {
        FinishedAgents::default()
    };
    let mut sessions = Vec::new();
    for Conversation {
        instance: session,
        works,
    } in conversations.into_values()
    {
        let agent = &session.agent;
        let deferred_agent = deferred.agents.get(&session.id);
        if document["agents"][agent]["harness"] != "argentic"
            || session
                .current
                .as_ref()
                .is_some_and(|id| !state.activations.iter().any(|a| a.id == *id && pending(a)))
            || (!session.queue.is_empty()
                && !crate::engine::flow::recovery::prepared_queue(
                    db,
                    state,
                    session,
                    deferred_agent.map(String::as_str),
                )
                .await?)
        {
            return Err(unavailable());
        }
        let Some(&latest) = works.last() else {
            // The first work may be queued behind a per-run capacity limit.
            if deferred_agent.is_some() || session.current.is_none() {
                return Err(unavailable());
            }
            continue;
        };
        if deferred_agent.is_some_and(|id| *id != latest.id) {
            return Err(unavailable());
        }
        let admission = expected_admission(&plan, &private, &document["agents"][agent])?;
        let mut previous_end = String::from("0");
        for work in &works {
            let last = work.id == latest.id;
            if (work.phase != "done"
                && deferred_agent != Some(&work.id)
                && !(last && preparing_result(state, work)))
                || work.physical
                || work.stop_effect_id.is_some()
            {
                return Err(unavailable());
            }
            let (end, attempt) = completed_work(
                db,
                state,
                work,
                &admission,
                &previous_end,
                if last {
                    StoredHistory::Latest
                } else {
                    StoredHistory::Superseded
                },
            )
            .await?;
            previous_end = end;
            finished.remember(work, &attempt, ordered)?;
            if last {
                sessions.push(RestartSession {
                    latest,
                    attempt,
                    multiple: works.len() > 1,
                });
            }
        }
    }
    if plan.versions.contract == argentic_core::AGSDL_070
        && plan.steps.iter().any(|s| s.r#type == "wait")
    {
        // A Wake or a composition can relay an earlier result, even after
        // another turn in the same conversation. Check the original work
        // for every retained source, not just the most recent checkpoint.
        crate::engine::flow::route_preparation::verify_retained_routes(
            db,
            state,
            &finished.physical,
        )
        .await
        .map_err(route_error)?;
    }
    let run_budget = if ordered {
        run_checkpoint::verified(db, id, &finished.native_attempts).await?
    } else {
        if sessions.is_empty() {
            return Ok(None);
        }
        None
    };
    Ok(Some(RestartCheckpoint {
        sessions,
        run_budget,
    }))
}

struct Admission<'a> {
    plan: &'a FlowPlan030,
    permissions: &'a str,
    scope: &'a str,
    evidence: Value,
}

// Rebuild the same effective policy as standalone admission, including resolved
// paths. A different home or a changed directory grant must not inherit history.
fn expected_admission<'a>(
    plan: &'a FlowPlan030,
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
        plan,
        permissions,
        scope,
        evidence: json!({
            "effectivePolicy":policy, "policyDigest":policy.fingerprint(),
            "hostCeilingDigest":private["hostPolicySha256"]
        }),
    })
}

enum StoredHistory {
    // Fresh instances never own native history, even an empty snapshot.
    Absent,
    Superseded,
    Latest,
}

async fn completed_work(
    db: &mut SqliteConnection,
    state: &FlowState030,
    activation: &Activation030,
    admission: &Admission<'_>,
    previous_end: &str,
    history: StoredHistory,
) -> Result<(String, String)> {
    let id = &state.identity;
    let effect = activation
        .start_effect_id
        .as_deref()
        .ok_or_else(unavailable)?;
    let row = sqlx::query(
        "SELECT o.effect_json,o.event_id,h.receipt_json,h.generation,h.owner_epoch,
                a.context_json,a.policy_evidence_json,a.contract_json,
                c.instance_id AS checkpoint_instance,length(c.history)>0 AS has_history
         FROM engine_flow030_outbox o
         JOIN engine_flow030_handoffs h USING(system_id,invocation_id,effect_id,owner_epoch)
         JOIN engine_flow030_work_admissions a ON a.system_id=h.system_id AND a.invocation_id=h.invocation_id
              AND a.start_effect_id=h.effect_id AND a.owner_epoch=h.owner_epoch AND a.generation=h.generation
         JOIN engine_flow030_work_events w ON w.system_id=a.system_id AND w.invocation_id=a.invocation_id
              AND w.activation_id=a.activation_id AND w.decision_json IS NOT NULL
              AND w.event_id='physical:' || (h.receipt_json ->> '$.workAttempt.providerAttemptId')
         JOIN engine_flow030_owners r ON r.system_id=a.system_id AND r.invocation_id=a.invocation_id AND r.capture_sha256=a.capture_sha256
         LEFT JOIN engine_argentic_session_checkpoints c ON c.system_id=a.system_id AND c.invocation_id=a.invocation_id
              AND c.activation_id=a.activation_id AND c.owner_epoch=a.owner_epoch
         WHERE o.system_id=? AND o.invocation_id=? AND o.effect_id=? AND a.activation_id=?
           AND o.status='settled' AND o.settlement_json=h.receipt_json
           AND ((h.owner_epoch=r.owner_epoch AND h.generation=r.generation) OR EXISTS(
             SELECT 1 FROM engine_flow030_previous_owners p WHERE p.system_id=h.system_id AND p.invocation_id=h.invocation_id
               AND p.owner_epoch=h.owner_epoch AND p.generation=h.generation))",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(effect)
    .bind(&activation.id)
    .fetch_optional(&mut *db)
    .await?
    .ok_or_else(unavailable)?;
    let retained_history = match history {
        StoredHistory::Absent => None,
        StoredHistory::Superseded => Some(false),
        StoredHistory::Latest => Some(true),
    };
    if row.try_get::<Option<bool>, _>("has_history")? != retained_history
        || row.try_get::<Option<&str>, _>("checkpoint_instance")?
            != retained_history.and(activation.instance_id.as_deref())
    {
        return Err(unavailable());
    }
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
    use crate::api::{
        OperatorAction, OperatorRequest, RuntimeProjectionQuery030, RuntimeProjectionScope030,
    };
    use crate::persistence::{
        dto::EngineEntry,
        flow030::FlowIdentity030,
        public030::{HumanScope030, PublicHumanRequest030},
    };
    use crate::standalone::{HostOptions, HumanSubmission, ReplayArea, ReplayStatus};
    use std::{collections::BTreeSet, time::Duration};
    use tokio::time::timeout;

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

    #[tokio::test]
    async fn paused_approval_settles_only_an_exact_pending_clock_ack() {
        for damaged in [false, true] {
            crash_before_clock_ack(Review::Parallel, damaged).await;
        }
    }

    #[tokio::test]
    async fn fenced_terminal_approval_verifies_the_exact_ack_without_finishing_it() {
        for (contract, expires) in [
            ("agsdl-0.7.0", false),
            ("agsdl-0.7.0", true),
            ("agsdl-0.5.0", false),
        ] {
            for damaged in [false, true] {
                crash_before_clock_ack(Review::Terminal { contract, expires }, damaged).await;
            }
        }
    }

    const POLICY: &[u8] = br#"{"owner":{"projectId":"project","planId":"plan","branch":"standalone"},"sourceRevision":"1","permissions":"workspace","readOnly":false}"#;

    async fn open_review(temp: &tempfile::TempDir) -> Host {
        let root = temp.path();
        Host::open_resuming(
            HostOptions::new(
                &root.join("data"),
                &root.join("workspace"),
                &root.join("source.json"),
                &root.join("policy.json"),
                &crate::source::sha256(POLICY),
            ),
            &BTreeSet::new(),
            Ok,
        )
        .await
        .unwrap()
    }

    fn submit(
        scope: &HumanScope030,
        request: PublicHumanRequest030,
        answer: &str,
    ) -> HumanSubmission {
        HumanSubmission {
            answer_id: Some(answer.to_owned()),
            scope: scope.clone(),
            request_id: request.id,
            expected_revision: request.revision,
            answer: crate::api::HumanAnswer030::Approval {
                choice: "yes".into(),
                comment: "Approved".into(),
            },
        }
    }

    fn operator(
        id: &FlowIdentity030,
        scope: &HumanScope030,
        action: OperatorAction,
    ) -> OperatorRequest {
        OperatorRequest {
            scope: RuntimeProjectionScope030 {
                system_start_id: id.system_start_id.clone(),
                snapshot_id: id.snapshot_id.clone(),
                source: scope.source.clone(),
            },
            request_id: if action == OperatorAction::PauseRun {
                "pause"
            } else {
                "resume"
            }
            .into(),
            action,
        }
    }

    #[derive(Clone, Copy)]
    enum Review {
        Parallel,
        Expiring,
        Terminal {
            contract: &'static str,
            expires: bool,
        },
    }

    async fn review(
        kind: Review,
    ) -> (
        tempfile::TempDir,
        Host,
        FlowIdentity030,
        HumanSubmission,
        Option<Arc<crate::engine::runtime::clock::VirtualClock030>>,
    ) {
        let mut document = json!({
            "contract":"agsdl-0.7.0","id":"cross-approval","agents":{},
            "flow":{"entry":"root","steps":{
                "root":{"type":"approval","title":"Root","next":{"yes":["left","right"]}},
                "left":{"type":"approval","title":"Left","timeoutMs":86400000,"next":{"yes":"gather"}},
                "right":{"type":"wait","durationMs":100,"next":"gather"},
                "gather":{"type":"join"}
            }}
        });
        let expires = matches!(
            kind,
            Review::Expiring | Review::Terminal { expires: true, .. }
        );
        if let Review::Terminal { contract, .. } = kind {
            document["contract"] = json!(contract);
            document["flow"]["steps"] = json!({
                "root":{"type":"approval","title":"Root","next":{"yes":[]}}
            });
            if expires {
                document["flow"]["steps"]["root"]["timeoutMs"] = json!(480);
            }
        } else if expires {
            document["flow"]["steps"] = json!({
                "root":{"type":"approval","title":"Root","timeoutMs":480,"next":{"yes":"left"},"onError":"delay"},
                "delay":{"type":"wait","durationMs":100,"next":"left"},
                "left":{"type":"approval","title":"Left","next":{"yes":[]}}
            });
        }
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp.path().join("workspace")).unwrap();
        std::fs::write(temp.path().join("policy.json"), POLICY).unwrap();
        std::fs::write(temp.path().join("source.json"), document.to_string()).unwrap();
        let host = open_review(&temp).await;
        let clock = if expires {
            Some(host.engine.flow030().humans.virtual_clock().await.unwrap())
        } else {
            None
        };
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
        (temp, host, id, submit(&scope, root, "first"), clock)
    }

    async fn crash_before_clock_ack(kind: Review, damaged: bool) {
        let (temp, host, id, answer, clock) = review(kind).await;
        let terminal = matches!(kind, Review::Terminal { .. });
        let verdict = if clock.is_some() {
            "failed"
        } else {
            "succeeded"
        };
        let runtime = host.engine.flow030();
        let query = RuntimeProjectionQuery030 {
            system_start_id: id.system_start_id.clone(),
            source: answer.scope.source.clone(),
            snapshot_id: None,
        };
        if !terminal {
            host.control_run(operator(&id, &answer.scope, OperatorAction::PauseRun))
                .await
                .unwrap();
        }
        let gap = runtime.install_operator_test_hook("approval.acknowledged");
        let request = answer.request_id.clone();
        if let Some(clock) = clock {
            clock.advance_to(480).unwrap();
            runtime.supervisors.wake(&id.system_start_id);
        } else {
            host.submit_person(answer).await.unwrap();
        }
        timeout(Duration::from_secs(10), gap.reached())
            .await
            .unwrap();
        let retained: String = sqlx::query_scalar(
            "SELECT ticket_json FROM engine_flow030_clock_events WHERE output_json IS NULL",
        )
        .fetch_one(&host.pool)
        .await
        .unwrap();
        let mut ticket: crate::agsdl_host_clock030::HostClockInput030 =
            serde_json::from_str(&retained).unwrap();
        let mut event: Value = serde_json::from_str(&ticket.event_json).unwrap();
        assert_eq!(event["event"], json!({"kind":"ack","requestId":request}));
        assert_eq!(
            host.verify(&query).await.unwrap().status,
            ReplayStatus::Unsettled
        );
        runtime
            .supervisors
            .crash_operator_fixture(&id.system_start_id)
            .await;
        if damaged {
            // Preserve both identifiers and the request. An extended ack
            // still cannot have been emitted by the native broker.
            event["event"]["extra"] = json!(true);
            ticket.event_json = event.to_string();
            let mut tx = host.pool.begin().await.unwrap();
            sqlx::query("DROP TRIGGER engine_flow030_clock_ticket_immutable")
                .execute(&mut *tx)
                .await
                .unwrap();
            let changed = sqlx::query(
                "UPDATE engine_flow030_clock_events SET ticket_json=?
                 WHERE ticket_json=? AND output_json IS NULL",
            )
            .bind(serde_json::to_string(&ticket).unwrap())
            .bind(&retained)
            .execute(&mut *tx)
            .await
            .unwrap();
            assert_eq!(changed.rows_affected(), 1);
            sqlx::query(concat!(
                "CREATE TRIGGER engine_flow030_clock_ticket_immutable BEFORE UPDATE OF ticket_json ",
                "ON engine_flow030_clock_events\nBEGIN SELECT RAISE(ABORT,'immutable clock ticket'); END"
            )).execute(&mut *tx).await.unwrap();
            tx.commit().await.unwrap();
        }
        host.pool.close().await;
        drop(host);
        let after = open_review(&temp).await;
        assert_eq!(
            after.runs().await.unwrap()[0].interrupted,
            !terminal && damaged
        );
        let owners: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_previous_owners")
            .fetch_one(&after.pool)
            .await
            .unwrap();
        assert_eq!(owners, i64::from(!terminal && !damaged));
        if terminal {
            let report = after.verify(&query).await.unwrap();
            assert_eq!(report.verdict.as_deref(), Some(verdict));
            if damaged {
                assert_eq!(report.status, ReplayStatus::Diverged);
                assert_eq!(report.difference, Some(ReplayArea::Human));
            } else {
                assert_eq!(report.status, ReplayStatus::Consistent);
            }
            assert_eq!(after.verify(&query).await.unwrap(), report);
            let undecided: String = sqlx::query_scalar(
                "SELECT ticket_json FROM engine_flow030_clock_events WHERE output_json IS NULL",
            )
            .fetch_one(&after.pool)
            .await
            .unwrap();
            assert_eq!(undecided, serde_json::to_string(&ticket).unwrap());
        } else if !damaged {
            let committed: bool = sqlx::query_scalar(
                "SELECT output_json IS NOT NULL FROM engine_flow030_clock_events WHERE ticket_json=?",
            )
            .bind(retained).fetch_one(&after.pool).await.unwrap();
            assert!(committed);
            assert_eq!(
                after.verify(&query).await.unwrap().status,
                ReplayStatus::Consistent
            );
            assert!(after.projection(query, None).await.unwrap().paused);
        }
        after.drain_on_disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn restart_after_resume_only_continues_an_unclaimed_route() {
        crash_after_resume(false).await;
    }

    #[tokio::test]
    async fn restart_after_resume_of_an_expired_approval_requires_the_exact_failure_origin() {
        crash_after_resume(true).await;
    }

    async fn crash_after_resume(expires: bool) {
        for (attested, damaged) in [(false, false), (true, false), (true, true)] {
            let (temp, host, id, answer, clock) = review(if expires {
                Review::Expiring
            } else {
                Review::Parallel
            })
            .await;
            let scope = answer.scope.clone();
            host.control_run(operator(&id, &scope, OperatorAction::PauseRun))
                .await
                .unwrap();
            let runtime = host.engine.flow030();
            let ack = runtime.install_operator_test_hook("approval.acknowledged");
            if let Some(clock) = clock {
                clock.advance_to(480).unwrap();
                runtime.supervisors.wake(&id.system_start_id);
            } else {
                host.submit_person(answer).await.unwrap();
            }
            timeout(Duration::from_secs(10), ack.reached())
                .await
                .unwrap();
            ack.release();
            // The operator owns the admission and dispatcher locks until
            // this yield, immediately after committing the resume receipt.
            let gap = runtime.install_operator_test_hook("operator.return");
            let resume = operator(&id, &scope, OperatorAction::ResumeRun);
            let mut action = Box::pin(host.control_run(resume.clone()));
            timeout(Duration::from_secs(10), async {
                tokio::select! {
                    _ = gap.reached() => (),
                    result = &mut action => panic!("Resume returned early: {result:?}"),
                }
            })
            .await
            .unwrap();
            runtime
                .supervisors
                .crash_operator_fixture(&id.system_start_id)
                .await;
            drop(action);
            let (effect, receipt): (String, String) = sqlx::query_as(
                "SELECT o.effect_id,e.receipt_json FROM engine_flow030_outbox o
                 JOIN engine_flow030_events e USING(system_id,invocation_id,event_id)
                 WHERE o.status='pending' AND e.event_json ->> '$.kind.Operator'='ResumeRun'
                   AND o.effect_json ->> '$.kind.kind'='prepareRoute'",
            )
            .fetch_one(&host.pool)
            .await
            .unwrap();
            if attested {
                let lease = host.engine.start_lease().await.unwrap();
                let owner = lease.owner(&id.system_start_id).unwrap();
                let view = crate::engine::flow::inspect_run_with_lease(
                    runtime,
                    &host.engine,
                    &host.pool,
                    &owner,
                    &lease,
                )
                .await
                .unwrap();
                let preparation = view
                    .flow
                    .state
                    .preparations
                    .iter()
                    .find(|p| p.status == "pending")
                    .unwrap();
                let writer = crate::engine::route::attestations::RouteAttestor030::capture(
                    &host.engine,
                    &owner,
                )
                .await
                .unwrap();
                let mut tx = host.pool.begin().await.unwrap();
                writer
                    .attest_source_tx(
                        &mut tx,
                        &lease,
                        runtime,
                        &view.capture,
                        &preparation.reference,
                    )
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
            }
            if damaged && expires {
                let changed = sqlx::query(
                    "UPDATE engine_flow030_outbox SET effect_json=json_set(effect_json,'$.kind.originEventId','not-the-terminal')
                     WHERE effect_json ->> '$.kind.kind'='failure' AND status='pending'"
                ).execute(&host.pool).await.unwrap();
                assert_eq!(changed.rows_affected(), 1);
            } else if damaged {
                // A receipt contradicts the pending flag. Reusing the
                // preparation here could repeat a previously committed job.
                let recorded = sqlx::query(
                    "INSERT INTO engine_flow030_preparations
                     SELECT o.system_id,o.invocation_id,o.effect_json ->> '$.kind.reference.prepareId',
                       'already-prepared',o.owner_epoch,h.generation,
                       o.effect_json ->> '$.kind.reference',o.effect_json ->> '$.kind.producer','{}','[]','{}'
                     FROM engine_flow030_outbox o JOIN engine_flow030_owners h USING(system_id,invocation_id)
                     WHERE o.effect_id=?"
                ).bind(&effect).execute(&host.pool).await.unwrap();
                assert_eq!(recorded.rows_affected(), 1);
            }
            host.pool.close().await;
            drop(host);
            let after = open_review(&temp).await;
            assert_eq!(after.runs().await.unwrap()[0].interrupted, damaged);
            let owners: i64 =
                sqlx::query_scalar("SELECT count(*) FROM engine_flow030_previous_owners")
                    .fetch_one(&after.pool)
                    .await
                    .unwrap();
            assert_eq!(owners, i64::from(!damaged));
            if !damaged {
                assert_eq!(
                    after.control_run(resume).await.unwrap(),
                    serde_json::from_str::<FlowReceipt030>(&receipt).unwrap()
                );
                let left = timeout(Duration::from_secs(10), async {
                    loop {
                        if let Some(request) = after
                            .humans(scope.clone(), None)
                            .await
                            .unwrap()
                            .requests
                            .into_iter()
                            .find(|r| r.status == "open")
                        {
                            break request;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                after
                    .submit_person(submit(&scope, left, "second"))
                    .await
                    .unwrap();
                timeout(
                    Duration::from_secs(10),
                    after.engine.flow030().supervisors.wait(&id.system_start_id),
                )
                .await
                .unwrap()
                .unwrap();
                let query = RuntimeProjectionQuery030 {
                    system_start_id: id.system_start_id.clone(),
                    source: scope.source.clone(),
                    snapshot_id: None,
                };
                let report = after.verify(&query).await.unwrap();
                assert_eq!(report.verdict.as_deref(), Some("succeeded"));
                assert_eq!(report.status, ReplayStatus::Consistent);
                assert_eq!(after.humans(scope, None).await.unwrap().total, "2");
            }
            after.drain_on_disconnect().await.unwrap();
        }
    }

    async fn approval_crash(point: &'static str, damaged: bool) {
        let (temp, host, id, answer, _) = review(Review::Parallel).await;
        let scope = answer.scope.clone();
        let runtime = host.engine.flow030();
        let gap = runtime.install_operator_test_hook(point);
        host.submit_person(answer).await.unwrap();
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
        if damaged {
            // Simulate the durable intermediate state written by a two-commit
            // host. No evidence proves whether the claim reached its owner.
            let changed = sqlx::query(
                "UPDATE engine_flow030_outbox SET status='uncertain' WHERE effect_id=? AND status='pending'",
            ).bind(&effect).execute(&host.pool).await.unwrap();
            assert_eq!(changed.rows_affected(), 1);
        }
        host.pool.close().await;
        drop(host);

        let after = open_review(&temp).await;
        if damaged {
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
        after
            .submit_person(submit(&scope, left, "second"))
            .await
            .unwrap();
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
            &temp.path().join("data/engine.sqlite"),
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
