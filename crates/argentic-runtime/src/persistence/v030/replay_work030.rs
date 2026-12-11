//! Replay 036 against the Start capture and already replayed flow effects.
use super::{equal, mismatch, parse, storage, ReadEvent, Result};
use crate::{
    agsdl_host_work::{captured_work_contract030, reserved_check030, CapturedWorkPlan030},
    persistence::{
        self,
        dto::EngineContext,
        flow030::*,
        flow_work_protocol030::{terminal_result030, FlowWorkTicket030, EMPTY_JOURNAL},
        start030::StartCapture030,
        work_dto030::ProtocolDecision030,
    },
};
use argentic_core::calculation::{WorkJournalEvaluator, WorkJournalInput};
use futures::TryStreamExt;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{sqlite::SqliteRow, Row, SqliteConnection};
use std::collections::{BTreeMap, BTreeSet};

fn text<'a>(row: &'a SqliteRow, key: &str) -> Result<&'a str> {
    row.try_get(key).map_err(storage)
}

fn decoded<T>(field: &str, result: persistence::Result<T>) -> Result<T> {
    result.map_err(|error| mismatch(field, "valid retained work record", error.message))
}

// Snapshots and receipts can contain megabytes of output. Compare the bytes
// directly and include only their fingerprints in an operator's error report.
fn exact(field: &str, expected: &str, stored: &str) -> Result<()> {
    if expected == stored {
        return Ok(());
    }
    let digest = |s: &str| format!("sha256:{:x}", Sha256::digest(s.as_bytes()));
    Err(mismatch(field, digest(expected), digest(stored)))
}

pub(super) async fn verify(
    db: &mut SqliteConnection,
    flow: &FlowState030,
    capture_json: &str,
    effects: &[FlowEffect030],
    outbox: &[SqliteRow],
    work_results: &BTreeSet<String>,
) -> Result<()> {
    let id = &flow.identity;
    // The historical schema has no work-events index by activation. Group only
    // integer row addresses; fetch one ticket/decision pair at a time by rowid.
    let mut keys: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    let mut rows = sqlx::query("SELECT activation_id,rowid FROM engine_flow030_work_events WHERE system_id=? AND invocation_id=? ORDER BY rowid")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch(&mut *db);
    while let Some(row) = rows.try_next().await.map_err(storage)? {
        keys.entry(row.try_get("activation_id").map_err(storage)?)
            .or_default()
            .push(row.try_get("rowid").map_err(storage)?);
    }
    drop(rows);

    // Flow replay has already correlated each joined Stop with the original
    // handoff and PhysicalEnded event. A check can end there instead of in
    // the agent mailbox, which is closed to provider events during Stop.
    let mut joined_checks = BTreeMap::new();
    for (effect, row) in effects.iter().zip(outbox) {
        let FlowEffectKind030::StopWork { work, .. } = &effect.kind else {
            continue;
        };
        let Some(raw) = row
            .try_get::<Option<&str>, _>("settlement_json")
            .map_err(storage)?
        else {
            continue;
        };
        let receipt: Value = parse("work.stop", raw)?;
        if let Some(id) = receipt.get("joinedCheckId") {
            let check = id
                .as_str()
                .ok_or_else(|| mismatch("work.stop.check", "check id", id))?;
            if receipt["kind"] != "nativeJoinedGroupStop030"
                || joined_checks
                    .insert(&work.activation_id, check.to_owned())
                    .is_some()
            {
                return Err(mismatch("work.stop.check", "single joined agent stop", id));
            }
        }
    }

    let mut capture = None;
    let mut admissions = 0i64;
    let mut states = 0i64;
    let mut authorizations = 0i64;
    let mut checks = 0i64;
    for (effect, row) in effects.iter().zip(outbox) {
        let FlowEffectKind030::Start {
            work,
            agent: Some(agent),
            ..
        } = &effect.kind
        else {
            continue;
        };
        let Some(raw) = row
            .try_get::<Option<&str>, _>("settlement_json")
            .map_err(storage)?
        else {
            continue;
        };
        let receipt: Value = parse("work.handoff", raw)?;
        let Some(attempt) = receipt.get("workAttempt") else {
            continue;
        };
        // Flow-only captures can predate the native admission fields.
        if capture.is_none() {
            let start: StartCapture030 = parse("work.capture", capture_json)?;
            let digest = format!(
                "{:x}",
                Sha256::digest(serde_json::to_vec(&start).expect("serializable capture"))
            );
            let private: Value = parse("work.capture.private", &start.private_capture_json)?;
            capture = Some((start, digest, private));
        }
        let (start, digest, private) = capture.as_ref().unwrap();
        let admission = sqlx::query("SELECT capture_sha256,context_json,contract_json,options_json,generation,owner_epoch,start_effect_id FROM engine_flow030_work_admissions WHERE system_id=? AND invocation_id=? AND activation_id=?")
            .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&work.activation_id)
            .fetch_optional(&mut *db).await.map_err(storage)?
            .ok_or_else(|| mismatch("work.admission", &work.activation_id, Value::Null))?;
        let context: EngineContext =
            parse("work.admission.context", text(&admission, "context_json")?)?;
        equal(
            "work.admission.owner",
            &attempt["owner"],
            &json!(context.owner),
        )?;
        equal(
            "work.admission.work",
            &attempt["work"],
            &json!(context.work),
        )?;
        equal(
            "work.admission.registry",
            &start.versions.registry,
            &context.registry_version,
        )?;
        equal(
            "work.admission.permissions",
            &private["callPermissionsJson"],
            &json!(context.permissions_json),
        )?;
        equal(
            "work.admission.scope",
            &private["callScopeJson"],
            &json!(context.scope_json),
        )?;
        equal(
            "work.admission.capture",
            &digest.as_str(),
            &text(&admission, "capture_sha256")?,
        )?;
        equal(
            "work.admission.start",
            &effect.id.as_str(),
            &text(&admission, "start_effect_id")?,
        )?;
        equal(
            "work.admission.ownerEpoch",
            &context.owner.owner_epoch.as_str(),
            &text(&admission, "owner_epoch")?,
        )?;
        let generation = text(&admission, "generation")?;
        equal(
            "work.admission.generation",
            &attempt["generation"],
            &json!(generation),
        )?;
        let contract = decoded(
            "work.admission.contract",
            captured_work_contract030(
                &CapturedWorkPlan030 {
                    system_start_id: &id.system_start_id,
                    source: &start.source,
                    versions: &start.versions,
                    compiled_plan_json: &start.compiled_plan_json,
                },
                &context.work,
                agent,
            ),
        )?;
        exact(
            "work.admission.contract",
            &contract,
            text(&admission, "contract_json")?,
        )?;

        let binding = Binding {
            id,
            context: &context,
            context_json: serde_json::to_string(&context).expect("serializable context"),
            contract: &contract,
            options: text(&admission, "options_json")?,
            generation,
            attempt: attempt["providerAttemptId"]
                .as_str()
                .ok_or_else(|| mismatch("work.attempt", "provider attempt", attempt))?,
            start_revision: &effect.revision,
            flow_revision: &flow.revision,
        };
        let mut history = History::new();
        let rowids = keys.remove(&work.activation_id).unwrap_or_default();
        let has_events = !rowids.is_empty();
        let live: Option<(String, String)> = sqlx::query_as("SELECT revision,state_json FROM engine_flow030_work_state WHERE system_id=? AND invocation_id=? AND activation_id=?")
            .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&work.activation_id).fetch_optional(&mut *db).await.map_err(storage)?;
        equal("work.state.present", &has_events, &live.is_some())?;
        let journal = live.as_ref().map_or("", |(_, state)| state.as_str());
        authorizations += rowids.len() as i64;
        for rowid in rowids {
            let row = sqlx::query("SELECT e.event_id,e.ticket_json,e.decision_json,a.input_json,a.provider_attempt_id,a.native_call_id,
                    c.check_id,c.request_json,c.status AS check_status,c.activation_id AS check_activation
                FROM engine_flow030_work_events e
                LEFT JOIN engine_flow030_work_authorizations a USING(system_id,invocation_id,event_id,activation_id)
                LEFT JOIN engine_flow030_work_checks c USING(system_id,invocation_id,event_id)
                WHERE e.rowid=?")
                .bind(rowid).fetch_one(&mut *db).await.map_err(storage)?;
            let event_id = text(&row, "event_id")?;
            history
                .visit(&binding, &row, event_id, journal)
                .map_err(|mut err| {
                    err.event_id = Some(event_id.into());
                    err
                })?;
        }
        if work_results.contains(&effect.id) && history.terminal.is_none() {
            return Err(mismatch(
                "work.terminal.missing",
                "finished work decision for agent result",
                &effect.id,
            ));
        }
        if let Some(check) = joined_checks.remove(&work.activation_id) {
            let (_, ended) = history.checks.get_mut(&check).ok_or_else(|| {
                mismatch("work.stop.check", "check of the stopped activation", &check)
            })?;
            equal("work.stop.ended", &false, ended)?;
            *ended = true;
        }
        if let Some((revision, state)) = live {
            equal(
                "work.state.revision",
                &history.revision.to_string(),
                &revision,
            )?;
            exact("work.state.journal", &history.state, &state)?;
        }
        history.finish(db, &binding, work).await?;
        checks += history.checks.len() as i64;
        states += i64::from(has_events);
        admissions += 1;
    }
    if let Some((_, check)) = joined_checks.first_key_value() {
        return Err(mismatch("work.stop.check", "admitted agent", check));
    }
    if let Some((activation, _)) = keys.first_key_value() {
        return Err(mismatch(
            "work.events.activation",
            "admitted agent",
            activation,
        ));
    }
    // Count in both directions. An inner join alone would silently discard
    // orphaned evidence from a damaged or partially copied journal.
    let counts: (i64,i64,i64,i64) = sqlx::query_as("SELECT
        (SELECT count(*) FROM engine_flow030_work_admissions WHERE system_id=?1 AND invocation_id=?2),
        (SELECT count(*) FROM engine_flow030_work_state WHERE system_id=?1 AND invocation_id=?2),
        (SELECT count(*) FROM engine_flow030_work_authorizations WHERE system_id=?1 AND invocation_id=?2),
        (SELECT count(*) FROM engine_flow030_work_checks WHERE system_id=?1 AND invocation_id=?2)")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_one(&mut *db).await.map_err(storage)?;
    equal("work.admission.count", &admissions, &counts.0)?;
    equal("work.state.count", &states, &counts.1)?;
    equal("work.authorization.count", &authorizations, &counts.2)?;
    equal("work.check.count", &checks, &counts.3)
}

struct Binding<'a> {
    id: &'a FlowIdentity030,
    context: &'a EngineContext,
    context_json: String,
    contract: &'a str,
    options: &'a str,
    generation: &'a str,
    attempt: &'a str,
    start_revision: &'a str,
    flow_revision: &'a str,
}

impl Binding<'_> {
    fn verify_ticket(
        &self,
        ticket: &FlowWorkTicket030,
        row: &SqliteRow,
        event_id: &str,
    ) -> Result<Value> {
        let input = &ticket.input;
        equal("work.ticket.identity", self.id, &ticket.identity)?;
        equal("work.ticket.eventId", &event_id, &input.event_id.as_str())?;
        equal("work.ticket.context", self.context, &input.context)?;
        equal(
            "work.ticket.generation",
            &self.generation,
            &ticket.generation.as_str(),
        )?;
        exact("work.ticket.contract", self.contract, &ticket.contract_json)?;
        exact("work.ticket.options", self.options, &ticket.options_json)?;
        decoded("work.ticket.id", persistence::opaque(&ticket.ticket_id))?;
        decoded("work.event.id", persistence::opaque(event_id))?;
        decoded(
            "work.ticket.flowRevision",
            persistence::decimal(&ticket.flow_revision),
        )?;
        if persistence::order(&ticket.flow_revision, self.start_revision).is_lt()
            || persistence::order(&ticket.flow_revision, self.flow_revision).is_gt()
        {
            return Err(mismatch(
                "work.ticket.flowRevision",
                [self.start_revision, self.flow_revision],
                &ticket.flow_revision,
            ));
        }

        let authorized = row
            .try_get::<Option<&str>, _>("input_json")
            .map_err(storage)?
            .ok_or_else(|| mismatch("work.authorization", event_id, Value::Null))?;
        exact(
            "work.authorization.input",
            &serde_json::to_string(input).expect("serializable input"),
            authorized,
        )?;
        let call = input.native_call.as_ref();
        equal(
            "work.authorization.control",
            &call.is_none(),
            &input.control,
        )?;
        equal(
            "work.authorization.providerAttempt",
            &call.map(|_| self.attempt),
            &row.try_get::<Option<&str>, _>("provider_attempt_id")
                .map_err(storage)?,
        )?;
        equal(
            "work.authorization.nativeCall",
            &call.map(|c| c.native_call_id.as_str()),
            &row.try_get::<Option<&str>, _>("native_call_id")
                .map_err(storage)?,
        )?;
        let event = argentic_core::durable_json::value(&input.event_json)
            .map_err(|error| mismatch("work.event", "valid event envelope", error.to_string()))?;
        let owner = json!({"systemStartId":self.id.system_start_id,"activationId":self.context.work.activation_id,
                "agentInstanceId":self.context.work.agent_instance_id,"ownerEpoch":self.context.owner.owner_epoch});
        equal("work.event.owner", &owner, &event["owner"])?;
        equal("work.event.id", &json!(event_id), &event["eventId"])?;
        if let Some(call) = call {
            equal(
                "work.event.providerAttempt",
                &self.attempt,
                &call.provider_attempt_id.as_str(),
            )?;
            decoded(
                "work.event.nativeCall",
                persistence::opaque(&call.native_call_id),
            )?;
            equal(
                "work.event.physical",
                &false,
                &(event["event"]["kind"] == "physicalEnded"),
            )?;
        } else {
            equal(
                "work.event.physicalId",
                &format!("physical:{}", self.attempt).as_str(),
                &event_id,
            )?;
            equal(
                "work.event.physical",
                &json!({"kind":"physicalEnded","providerEnded":true,"effectsEnded":true}),
                &event["event"],
            )?;
        }

        Ok(event)
    }
}

struct History {
    controller: WorkJournalEvaluator,
    state: String,
    revision: usize,
    previous: Option<String>,
    last_reserved_revision: String,
    // Check ID -> (stored status, observed ended event)
    checks: BTreeMap<String, (String, bool)>,
    terminal: Option<WorkResult030>,
}

impl History {
    fn new() -> Self {
        Self {
            controller: WorkJournalEvaluator::new(crate::native_numbers::normalize),
            state: EMPTY_JOURNAL.into(),
            revision: 0,
            previous: None,
            last_reserved_revision: "0".into(),
            checks: BTreeMap::new(),
            terminal: None,
        }
    }

    fn visit(
        &mut self,
        b: &Binding<'_>,
        row: &SqliteRow,
        event_id: &str,
        journal: &str,
    ) -> Result<()> {
        let ticket = decoded(
            "work.ticket",
            FlowWorkTicket030::from_storage(text(row, "ticket_json")?, journal),
        )?;
        let event = b.verify_ticket(&ticket, row, event_id)?;
        let input = &ticket.input;
        let decision = row
            .try_get::<Option<&str>, _>("decision_json")
            .map_err(storage)?;
        let revision = &input.expected_revision;
        if persistence::order(revision, &self.last_reserved_revision).is_lt() {
            return Err(mismatch(
                "work.ticket.revision",
                &self.last_reserved_revision,
                revision,
            ));
        }
        self.last_reserved_revision.clone_from(revision);
        // Two reservations can precede the same CAS. The losing ticket may
        // follow the winning ticket in insertion order at the same revision.
        let prefix = if decision.is_none()
            && self
                .revision
                .checked_sub(1)
                .is_some_and(|r| r.to_string() == *revision)
        {
            self.previous.as_deref().expect("previous committed prefix")
        } else {
            equal("work.ticket.revision", &self.revision.to_string(), revision)?;
            &self.state
        };
        exact("work.ticket.state", prefix, &ticket.state_json)?;
        let check_id = row
            .try_get::<Option<&str>, _>("check_id")
            .map_err(storage)?;
        let Some(raw) = decision else {
            return equal("work.pending.check", &None, &check_id);
        };
        let stored = decoded(
            "work.decision",
            ProtocolDecision030::from_storage(raw, journal),
        )?;
        let (next, receipt) = self
            .controller
            .evaluate(WorkJournalInput {
                context_json: &b.context_json,
                contract_json: b.contract,
                options_json: b.options,
                expected_revision: revision,
                state_json: &self.state,
                event_id,
                event_json: &input.event_json,
            })
            .map_err(|error| {
                mismatch(
                    "work.controller",
                    "reproducible transition",
                    error.to_string(),
                )
            })?;
        exact("work.decision.receipt", &receipt, &stored.receipt_json)?;
        exact("work.decision.state", &next, &stored.state_json)?;
        let check = decoded(
            "work.decision.check",
            reserved_check030(b.context, &receipt),
        )?;
        equal("work.decision.check", &check, &stored.check)?;
        equal(
            "work.check.id",
            &check.as_ref().map(|c| c.check_id.as_str()),
            &check_id,
        )?;
        if let Some(check) = check {
            equal(
                "work.check.activation",
                &b.context.work.activation_id.as_str(),
                &text(row, "check_activation")?,
            )?;
            exact(
                "work.check.request",
                &check.invocation_json,
                text(row, "request_json")?,
            )?;
            self.checks
                .insert(check.check_id, (text(row, "check_status")?.into(), false));
        }
        if event["event"]["kind"] == "checkEnded" && event["event"]["physicalState"] == "ended" {
            let id = event["event"]["checkId"].as_str().unwrap_or_default();
            let (_, ended) = self
                .checks
                .get_mut(id)
                .ok_or_else(|| mismatch("work.check.end", "previous reserved check", id))?;
            equal("work.check.ended", &false, ended)?;
            *ended = true;
        }
        if let Some(result) = decoded("work.terminal", terminal_result030(&receipt))? {
            equal("work.terminal.control", &true, &input.control)?;
            self.terminal = Some(result);
        }
        self.previous = Some(std::mem::replace(&mut self.state, next));
        self.revision += 1;
        Ok(())
    }

    async fn finish(
        &self,
        db: &mut SqliteConnection,
        b: &Binding<'_>,
        work: &WorkRef030,
    ) -> Result<()> {
        for (id, (status, ended)) in &self.checks {
            if !matches!(
                (status.as_str(), ended),
                ("ended", true) | ("reserved" | "uncertain", false)
            ) {
                return Err(mismatch(
                    "work.check.status",
                    if *ended {
                        "ended"
                    } else {
                        "reserved or uncertain"
                    },
                    json!({"id":id,"status":status}),
                ));
            }
        }
        let physical_id = format!("physical:{}", b.attempt);
        let id = decoded(
            "work.terminal.id",
            crate::engine::flow::work_terminal_event_id030(b.id, &physical_id),
        )?;
        let raw: Option<String> = sqlx::query_scalar("SELECT event_json FROM engine_flow030_events WHERE system_id=? AND invocation_id=? AND event_id=?")
            .bind(&b.id.system_start_id).bind(&b.id.flow_invocation_id).bind(id).fetch_optional(&mut *db).await.map_err(storage)?;
        equal(
            "work.terminal.present",
            &self.terminal.is_some(),
            &raw.is_some(),
        )?;
        if let (Some(result), Some(raw)) = (&self.terminal, raw) {
            let event = parse::<ReadEvent>("work.terminal.event", &raw)?.0;
            equal(
                "work.terminal.event",
                &FlowEventKind030::WorkResult {
                    work: work.clone(),
                    result: result.clone(),
                    physical: Some(PhysicalEvidence030 {
                        native_receipt_id: physical_id,
                        descendants_joined: true,
                    }),
                },
                &event.kind,
            )?;
        }
        Ok(())
    }
}
