//! Readback of 040 uses the same native deadline and pause checks as COMMIT.
use super::*;
use crate::agsdl_host_flow030::{NativeSystemStopReceipt030, SupersededClockTicket030};
use crate::engine::human::presentation::native_id;
use crate::persistence::{
    clock_journal030,
    human_answer030::HumanAnswer030,
    human_clock_verify030::{
        duration, ms, validate_projection, verify_existing, Request, Submission, VerificationError,
        Work,
    },
};

type NativeError = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, NativeError>;

// Keep storage failures typed for recovery. A divergent proof must retain
// the original readback message without the EngineFailure display prefix.
fn readback_error(error: crate::persistence::dto::EngineFailure) -> NativeError {
    if error.code == "STORAGE" {
        error.into()
    } else {
        error.message.into()
    }
}

fn failure(_: &str, _: &str, message: &str) -> NativeError {
    message.to_owned().into()
}
fn require(ok: bool, message: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(failure("CORRELATION", "human", message))
    }
}

impl From<VerificationError> for NativeError {
    fn from(error: VerificationError) -> Self {
        match error {
            VerificationError::Correlation { message, .. } => message.to_owned().into(),
            VerificationError::Json(error) => error.into(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanProjection030 {
    pub answers: Vec<Value>,
    pub timeout_ids: Vec<String>,
}
fn parsed(row: &sqlx::sqlite::SqliteRow, key: &str) -> Result<Value> {
    Ok(argentic_core::durable_json::value(row.try_get(key)?)?)
}
fn rows_json(value: &Value, key: &str) -> Result<Vec<Value>> {
    Ok(value[key].as_array().ok_or("Missing clock array")?.clone())
}
fn index_rows(
    rows: Vec<sqlx::sqlite::SqliteRow>,
    key: &str,
) -> Result<BTreeMap<String, sqlx::sqlite::SqliteRow>> {
    let mut indexed = BTreeMap::new();
    for row in rows {
        require(
            indexed.insert(row.try_get(key)?, row).is_none(),
            "Duplicate native clock row",
        )?;
    }
    Ok(indexed)
}

fn clock_output(
    segment: Option<&clock_journal030::Segment>,
    ticket: &crate::agsdl_host_clock030::HostClockInput030,
) -> Result<crate::agsdl_host_clock030::HostClockOutput030> {
    let raw = if let Some(segment) = segment {
        let job = segment.job(ticket).map_err(|e| e.message)?;
        clock_journal030::evaluate(&job.to_string())
    } else {
        // A pre-checkpoint ticket carries the whole clock prefix.
        crate::calculation::route(&json!({"operation":"humanClock","input":ticket}).to_string())
    }
    .map_err(|e| e.message)?;
    let response: Value = argentic_core::durable_json::value(&raw)?;
    Ok(serde_json::from_str(
        response["resultJson"]
            .as_str()
            .ok_or("Cannot reduce clock event")?,
    )?)
}

// A terminal run has no supervisor to finish a reserved clock calculation.
// Only its final, physically joined approval can explain an unfinished ack.
// The request, resolution, answer and work snapshots are verified below.
fn terminal_approval_ack(state: &FlowState030, request: &Request) -> Result<()> {
    let id = format!("human:{}:terminal", request.id);
    let record = state.events.get(&id).ok_or("Missing terminal approval")?;
    let ReadEvent(event) = serde_json::from_str(&record.event_json)?;
    let FlowEventKind030::WorkResult {
        work,
        physical: Some(proof),
        ..
    } = event.kind
    else {
        return Err("Missing terminal approval proof".into());
    };
    require(
        request.kind == "approval"
            && request.acknowledged
            && request.works.as_slice() == [work.activation_id.as_str()]
            && state.last_event_id.as_ref() == Some(&id)
            && record.receipt.revision == state.revision
            && record.receipt.event_id == id
            && event.event_id == id
            && event.identity == state.identity
            && proof.native_receipt_id == request.id
            && proof.descendants_joined
            && work.agent_instance_id.is_none()
            && state.activations.iter().any(|a| {
                a.id == work.activation_id
                    && a.agent.is_none()
                    && a.instance_id.is_none()
                    && a.start_effect_id.as_ref() == Some(&work.start_effect_id)
                    && a.stop_effect_id.is_none()
                    && !a.physical
                    && a.phase == "done"
                    && a.result.is_some()
            }),
        "Unrelated terminal acknowledgment",
    )
}

// The clock may expire (or have already arbitrated an answer for) an
// approval stopped by a quorum. Only an exact, joined StopWork can
// explain the absence of a terminal result without fencing the whole run.
fn joined_approval_stop(state: &FlowState030, request: &Request) -> bool {
    let [id] = request.works.as_slice() else {
        return false;
    };
    let Some(a) = state.activations.iter().find(|a| &a.id == id) else {
        return false;
    };
    let (Some(start), Some(stop)) = (&a.start_effect_id, &a.stop_effect_id) else {
        return false;
    };
    let key = format!("approval-stop:{stop}");
    let Some(record) = state.events.get(&key) else {
        return false;
    };
    let Ok(ReadEvent(event)) = serde_json::from_str(&record.event_json) else {
        return false;
    };
    !a.physical
        && a.phase == "done"
        && a.result.is_none()
        && a.agent.is_none()
        && a.instance_id.is_none()
        && event.identity == state.identity
        && event.event_id == key
        && !state
            .events
            .contains_key(&format!("human:{}:terminal", request.id))
        && matches!(event.kind, FlowEventKind030::PhysicalEnded {
            work, stop_effect_id: Some(effect), evidence
        } if work.activation_id == *id && work.start_effect_id == *start
            && work.agent_instance_id.is_none() && effect == *stop && evidence.descendants_joined
            && evidence.native_receipt_id == format!("flow030:{}:{start}", state.identity.system_start_id))
}

fn undelivered_ticket(
    kind: &str,
    event: &Value,
    openings: &BTreeMap<String, Value>,
    requests: &[Request],
    submissions: &[Submission],
) -> Result<Value> {
    let request = requests
        .iter()
        .find(|r| event["requestId"] == r.id)
        .ok_or("Pending approval absent")?;
    let opening = openings
        .get(&request.id)
        .ok_or("Unrelated pending approval")?;
    require(
        request.kind == "approval" && !request.acknowledged && request.resolution.is_none(),
        "Approval has already been resolved",
    )?;
    if kind == "approval" {
        return Ok(opening.clone());
    }
    let submission = submissions.last().ok_or("Pending submission absent")?;
    let HumanAnswer030::Approval { choice, comment } = &submission.answer else {
        return Err("Not an approval submission".into());
    };
    require(
        submission.request == request.id
            && submission.accepted.is_none()
            && opening["choices"]
                .as_array()
                .is_some_and(|keys| keys.iter().any(|key| key == choice)),
        "Unrelated pending answer",
    )?;
    Ok(json!({"kind":"approvalAnswer","requestId":request.id,
        "nativeReceiptId":submission.id,"choice":choice,"comment":comment}))
}

pub(super) async fn verify(
    db: &mut SqliteConnection,
    state: &FlowState030,
    plan: &FlowPlan030,
    capture_json: &str,
    recovery: Option<RecoveryApprovals<'_>>,
) -> Result<HumanProjection030> {
    let id = &state.identity;
    let active = recovery.map(|scope| scope.active);
    let mut openings = BTreeMap::new();
    let mut document = None;
    let mut host_budget_calls = std::collections::BTreeSet::new();
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='engine_flow030_clock')",
    )
    .fetch_one(&mut *db)
    .await?;
    // Both Start and StopWork own a native task. Only Start admits a
    // clock. A quorum can join several losing branches before a restart.
    let admitted = sqlx::query_scalar::<_, String>(
        "SELECT h.effect_id FROM engine_flow030_handoffs h
         JOIN engine_flow030_outbox e USING(system_id,invocation_id,effect_id)
         WHERE h.system_id=? AND h.invocation_id=? AND h.receipt_json ->> '$.kind'='nativeOwnedHandoff030'
           AND e.effect_json ->> '$.kind.kind'='start'",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_all(&mut *db)
    .await?
    .into_iter()
    .collect::<std::collections::BTreeSet<_>>();
    let requires_clock = state
        .activations
        .iter()
        .filter(|a| {
            a.start_effect_id
                .as_ref()
                .is_some_and(|effect| admitted.contains(effect))
        })
        .any(|a| {
            let step = plan
                .steps
                .iter()
                .find(|s| Some(&s.address) == a.step.as_ref());
            step.is_some_and(|s| s.r#type == "approval" || s.timeout_ms_json.is_some())
                || a.agent.as_ref().is_some_and(|name| {
                    plan.agents.iter().any(|agent| {
                        agent["agentName"] == *name
                            && agent["agentDeclarationJson"]
                                .as_str()
                                .and_then(|s| argentic_core::durable_json::value(s).ok())
                                .is_some_and(|a| {
                                    a.get("answerTimeoutMs").is_some() || a["planFirst"] == "ask"
                                })
                    })
                })
        });
    if exists == 0 {
        require(!requires_clock, "Required human clock schema absent")?;
        return Ok(HumanProjection030::default());
    }
    let clocks =
        sqlx::query("SELECT * FROM engine_flow030_clock WHERE system_id=? AND invocation_id=?")
            .bind(&id.system_start_id)
            .bind(&id.flow_invocation_id)
            .fetch_all(&mut *db)
            .await?;
    let events=sqlx::query("SELECT * FROM engine_flow030_clock_events WHERE system_id=? AND invocation_id=? ORDER BY rowid").bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_all(&mut *db).await?;
    let work_rows=sqlx::query("SELECT * FROM engine_flow030_clock_works WHERE system_id=? AND invocation_id=? ORDER BY rowid").bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_all(&mut *db).await?;
    let work_rows = index_rows(work_rows, "activation_id")?;
    let request_rows=sqlx::query("SELECT * FROM engine_flow030_human_requests WHERE system_id=? AND invocation_id=? ORDER BY rowid").bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_all(&mut *db).await?;
    let request_rows = index_rows(request_rows, "request_id")?;
    if active.is_some() {
        // Every standalone handoff has a native clock, including
        // agents without an authored timeout. A missing row cannot turn
        // a completed attempt into an apparently empty work history.
        let matching: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM engine_flow030_clock_works w
             JOIN engine_flow030_handoffs h USING(system_id,invocation_id,owner_epoch,generation)
             WHERE w.system_id=? AND w.invocation_id=? AND h.effect_id=w.start_effect_id
               AND h.receipt_json ->> '$.kind'='nativeOwnedHandoff030'
               AND (json_type(h.receipt_json,'$.approvalStartedAtMs') IS NULL OR
                    (w.kind='approval' AND json_type(h.receipt_json,'$.approvalStartedAtMs')='text'
                     AND (h.receipt_json ->> '$.approvalStartedAtMs')=w.admitted_ms))
               AND json_type(w.work_json,'$.providerAttemptId') IS NOT NULL
               AND (w.work_json ->> '$.providerAttemptId') IS (h.receipt_json ->> '$.workAttempt.providerAttemptId')"
        )
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .fetch_one(&mut *db)
        .await?;
        require(
            matching == admitted.len() as i64 && admitted.len() == work_rows.len(),
            "Native clock handoff differs",
        )?;
    }
    if clocks.is_empty() {
        require(
            !requires_clock && events.is_empty() && work_rows.is_empty() && request_rows.is_empty(),
            "Clock parent absent",
        )?;
        return Ok(HumanProjection030::default());
    }
    require(clocks.len() == 1, "Duplicate clock")?;
    let clock = &clocks[0];
    let retained_observed = ms(clock.try_get("observed_ms")?)?;
    let native_owner = sqlx::query(
        "SELECT o.owner_epoch,o.generation,o.status,EXISTS (
            SELECT 1 FROM engine_flow030_interruptions i WHERE i.system_id=o.system_id
        ) AS interrupted FROM engine_flow030_owners o WHERE o.system_id=? AND o.invocation_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_one(&mut *db)
    .await?;
    let stops = sqlx::query(
        "SELECT request_id,request_json,receipt_json,event_id
         FROM engine_flow030_system_stop_requests
         WHERE system_id=? AND invocation_id=? AND owner_epoch=? AND generation=? AND event_id IS NOT NULL",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(native_owner.try_get::<&str, _>("owner_epoch")?)
    .bind(native_owner.try_get::<&str, _>("generation")?)
    .fetch_all(&mut *db)
    .await?;
    require(stops.len() <= 1, "Duplicate native Stop")?;
    let stop = if let Some(row) = stops.first() {
        let receipt: NativeSystemStopReceipt030 =
            serde_json::from_str(row.try_get("receipt_json")?)?;
        let request: Value = parsed(row, "request_json")?;
        let event_id: &str = row.try_get("event_id")?;
        let record = state
            .events
            .get(event_id)
            .ok_or("Missing native Stop event")?;
        let event: Value = argentic_core::durable_json::value(&record.event_json)?;
        require(
            state.stopping
                && receipt.identity == *id
                && receipt.owner_epoch == native_owner.try_get::<&str, _>("owner_epoch")?
                && receipt.generation == native_owner.try_get::<&str, _>("generation")?
                && receipt.request_id == row.try_get::<&str, _>("request_id")?
                && request["requestId"] == receipt.request_id
                && request["systemStartId"] == id.system_start_id
                && request["activationId"].is_null()
                && receipt.flow_event_id.as_deref() == Some(event_id)
                && event_id == format!("system-stop:{}", receipt.request_id)
                && event["kind"] == "Stop"
                && event["expectedRevision"] == receipt.before_revision
                && record.receipt.revision == receipt.revision
                && receipt.stopping,
            "Native Stop differs",
        )?;
        Some(receipt)
    } else {
        None
    };
    let interrupted = native_owner.try_get::<&str, _>("status")? == "revoked"
        && native_owner.try_get::<bool, _>("interrupted")?;
    let interruption_schema: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='engine_flow030_interruption_clock')",
    ).fetch_one(&mut *db).await?;
    let interruption: Option<Option<String>> = if interruption_schema {
        sqlx::query_scalar(
            "SELECT ticket_json FROM engine_flow030_interruption_clock WHERE system_id=?",
        )
        .bind(&id.system_start_id)
        .fetch_optional(&mut *db)
        .await?
    } else {
        None
    };
    require(
        interruption.is_none() || interrupted,
        "Clock interruption has no fenced owner",
    )?;
    let interrupted_ticket: Option<SupersededClockTicket030> = interruption
        .as_ref()
        .and_then(|raw| raw.as_deref())
        .map(serde_json::from_str)
        .transpose()?;
    let mut observed_interruption = false;
    let superseded = stop
        .as_ref()
        .and_then(|stop| stop.superseded_clock_ticket.as_ref());
    let fenced_stop = argentic_core::uses_040_flow(&plan.versions.contract)
        && native_owner.try_get::<&str, _>("status")? == "revoked"
        && stop.is_some()
        && superseded.is_none();
    let mut observed_supersession = false;
    let mut superseded_retirement = None;
    let clock_epoch: &str = clock.try_get("owner_epoch")?;
    let clock_generation: &str = clock.try_get("generation")?;
    let native_epoch: &str = native_owner.try_get("owner_epoch")?;
    let native_generation: &str = native_owner.try_get("generation")?;
    require(
        (clock_epoch == native_epoch && clock_generation == native_generation)
            || crate::engine::flow::recovery::previous_owner(
                db,
                id,
                clock_epoch,
                Some(clock_generation),
            )
            .await?,
        "Clock owner differs",
    )?;
    let owner = json!({"systemStartId":id.system_start_id,"ownerEpoch":clock.try_get::<&str,_>("owner_epoch")?});
    // A branch StopWork joins one work while the run continues. Its proof is
    // the PhysicalEnded of that StopWork applied before any global Stop: once
    // the run is stopping, the global Stop receipt attributes the control.
    let parsed_events = state
        .events
        .values()
        .filter_map(|record| serde_json::from_str::<ReadEvent>(&record.event_json).ok())
        .map(|ReadEvent(event)| event)
        .collect::<Vec<_>>();
    let global_stop = parsed_events
        .iter()
        .find(|event| matches!(event.kind, FlowEventKind030::Stop))
        .map(|event| event.expected_revision.clone());
    let branch_stop_ended = |activation_id: &str, stop_effect: Option<&String>| {
        stop_effect.is_some_and(|stop| {
            parsed_events.iter().any(|event| {
                matches!(&event.kind, FlowEventKind030::PhysicalEnded {
                    work, stop_effect_id: Some(effect), evidence,
                } if work.activation_id == activation_id && effect == stop && evidence.descendants_joined)
                    && global_stop.as_ref().is_none_or(|stop| {
                        argentic_core::flow::number::cmp(&event.expected_revision, stop).is_lt()
                    })
            })
        })
    };
    let mut works = Vec::<Work>::new();
    let mut requests = Vec::<Request>::new();
    let mut abandoned_questions = std::collections::BTreeSet::new();
    let mut closed_asks = std::collections::BTreeSet::new();
    let mut operator_closures = std::collections::BTreeSet::new();
    let mut submissions = Vec::<Submission>::new();
    let compact = clock_journal030::is_compact(clock.try_get("state_json")?);
    let mut previous = if compact {
        clock_journal030::initial_head()
    } else {
        String::new()
    };
    let mut segment = clock_journal030::Segment::default();
    let index_rows = if compact {
        clock_journal030::index_tx(db, id)
            .await
            .map_err(readback_error)?
    } else {
        Vec::new()
    };
    let mut observed = 0u64;
    let mut last = json!({});
    let mut journal = Vec::<Value>::new();
    let mut committed = 0;
    let mut last_ticket = None;
    for (index, row) in events.iter().enumerate() {
        let ticket: crate::agsdl_host_clock030::HostClockInput030 =
            serde_json::from_str(row.try_get("ticket_json")?)?;
        require(
            ticket.identity == *id
                && serde_json::to_value(&ticket.owner)? == owner
                && ticket.event_id == row.try_get::<&str, _>("event_id")?
                && ticket.expected_revision == index.to_string()
                && ticket.state_json == previous,
            "Clock ticket correlation",
        )?;
        let options: Value = argentic_core::durable_json::value(&ticket.options_json)?;
        require(
            options == json!({"maxSliceMs":2147483647}),
            "Clock options differ",
        )?;
        let envelope: Value = argentic_core::durable_json::value(&ticket.event_json)?;
        let event = &envelope["event"];
        let kind = event["kind"].as_str().ok_or("Clock event kind absent")?;
        let now = ms(envelope["nowMs"].as_str().ok_or("Clock time absent")?)?;
        require(
            now >= observed && envelope["owner"] == owner && envelope["eventId"] == ticket.event_id,
            "Clock event identity/time",
        )?;
        match kind {
            "admit" | "approval" => {
                let work_id = event["workId"].as_str().ok_or("Work id absent")?;
                require(
                    !works.iter().any(|w| w.id == work_id),
                    "Duplicate work clock",
                )?;
                let r = work_rows.get(work_id).ok_or("Clock work row absent")?;
                let work = parsed(r, "work_json")?;
                let activation = state
                    .activations
                    .iter()
                    .find(|a| a.id == work_id)
                    .ok_or("Clock activation absent")?;
                let step = match &activation.step {
                    Some(address) => Some(
                        plan.steps
                            .iter()
                            .find(|s| &s.address == address)
                            .ok_or("Clock step absent")?,
                    ),
                    None if activation.agent.is_some() => None,
                    None => return Err("Clock work has no captured declaration".into()),
                };
                let work_kind = step.map(|s| s.r#type.as_str()).unwrap_or("agent");
                let declaration: Value = step
                    .map(|s| argentic_core::durable_json::value(&s.declaration_json))
                    .transpose()?
                    .unwrap_or(Value::Null);

                let recorded_timeout: Option<String> = r.try_get("timeout_json")?;
                let mut timeout = step.and_then(|s| s.timeout_ms_json.clone());
                if work_kind == "call" && timeout.is_none() && recorded_timeout.is_some() {
                    if document.is_none() {
                        document = Some(argentic_core::durable_json::value(&plan.document_json)?);
                    }
                    require(
                        crate::persistence::call_protocol030::is_remote_mcp_call(
                            document.as_ref().expect("parsed call document"),
                            &declaration,
                        ) && recorded_timeout
                            .as_deref()
                            .is_some_and(|value| value.parse::<std::num::NonZeroU64>().is_ok()),
                        "Invalid host remote MCP budget",
                    )?;
                    timeout = recorded_timeout.clone();
                    host_budget_calls.insert(work_id.to_owned());
                }
                let work_epoch: &str = r.try_get("owner_epoch")?;
                let work_generation: &str = r.try_get("generation")?;
                require(
                    ((work_epoch == native_epoch && work_generation == native_generation)
                        || crate::engine::flow::recovery::previous_owner(
                            db,
                            id,
                            work_epoch,
                            Some(work_generation),
                        )
                        .await?)
                        && work["identity"] == serde_json::to_value(id)?
                        && work["owner"]
                            == json!({"systemStartId":id.system_start_id,"ownerEpoch":work_epoch})
                        && work["generation"] == work_generation
                        && work["kind"] == work_kind,
                    "Clock work metadata",
                )?;
                let start = r.try_get::<&str, _>("start_effect_id")?;
                require(
                    activation.start_effect_id.as_deref() == Some(start)
                        && work["reference"]
                            == json!({"activationId":activation.id,"startEffectId":start,"agentInstanceId":activation.instance_id})
                        && recorded_timeout == timeout,
                    "Clock work reference/duration",
                )?;
                let origin=sqlx::query("SELECT started_ms FROM engine_flow030_handoff_clock WHERE system_id=? AND invocation_id=? AND start_effect_id=? AND owner_epoch=? AND generation=?")
                    .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(start).bind(work_epoch).bind(work_generation).fetch_one(&mut *db).await?;
                let started = r.try_get::<&str, _>("admitted_ms")?;
                require(
                    origin.try_get::<&str, _>("started_ms")? == started
                        && event["startedAtMs"] == started
                        && event["timeoutMs"] == json!(timeout),
                    "Clock origin/duration",
                )?;
                require(
                    (kind == "approval") == (work_kind == "approval"),
                    "Clock admission kind differs",
                )?;
                if kind == "approval" {
                    let choices = declaration["next"]
                        .as_object()
                        .ok_or("Approval choices absent")?
                        .keys()
                        .collect::<Vec<_>>();
                    require(
                        !choices.is_empty() && event["choices"] == json!(choices),
                        "Approval ticket choices differ",
                    )?;
                    if let Some(active) = active {
                        let request_id = event["requestId"].as_str().ok_or("Missing approval")?;
                        let row = request_rows
                            .get(request_id)
                            .ok_or("Approval request absent")?;
                        // verify_flow already checked the complete presentation
                        // against the Start, including any unfinished opening.
                        require(
                            row.try_get::<&str, _>("kind")? == "approval",
                            "Wrong request kind",
                        )?;
                        if let Some(effect) = active.get(work_id) {
                            require(
                                effect == start
                                    && activation.physical
                                    && activation.phase == "running"
                                    && activation.result.is_none()
                                    && activation.agent.is_none()
                                    && activation.instance_id.is_none()
                                    && activation.stop_effect_id.is_none()
                                    && !state
                                        .events
                                        .contains_key(&format!("human:{request_id}:terminal"))
                                    && row.try_get::<&str, _>("delivery")? == "pending",
                                "Approval has already been delivered",
                            )?;
                            let opening = json!({"kind":"approval","requestId":request_id,
                                "workId":work_id,"choices":choices,"timeoutMs":timeout,"startedAtMs":started});
                            require(
                                *event == opening
                                    && openings.insert(request_id.to_owned(), opening).is_none(),
                                "Opening differs from the retained approval",
                            )?;
                        }
                    }
                }
                let agent_declaration = activation
                    .agent
                    .as_ref()
                    .and_then(|name| plan.agents.iter().find(|a| a["agentName"] == *name))
                    .and_then(|a| a["agentDeclarationJson"].as_str())
                    .map(argentic_core::durable_json::value)
                    .transpose()?;
                let answer_limit = agent_declaration
                    .as_ref()
                    .unwrap_or(&declaration)
                    .get("answerTimeoutMs")
                    .map(Value::to_string);
                require(
                    r.try_get::<Option<String>, _>("answer_timeout_json")? == answer_limit
                        && event
                            .get("answerTimeoutMs")
                            .map_or(kind == "approval", |limit| *limit == json!(answer_limit)),
                    "Authored answer duration differs",
                )?;
                works.push(Work {
                    id: work_id.into(),
                    kind: work_kind.into(),
                    start: ms(started)?,
                    timeout: recorded_timeout,
                    answer_timeout: r.try_get("answer_timeout_json")?,
                    snapshot: json!({}),
                    retired: false,
                });
            }
            "open" | "associate" | "answer" | "approvalAnswer" | "ack" | "retire" | "tick"
            | "operatorHold" | "withdrawAsk" | "withdrawQuestion" => {}
            _ => return Err("Unknown clock event".into()),
        }
        if kind == "open" || kind == "approval" {
            let request_id = event["requestId"].as_str().ok_or("Request id absent")?;
            require(
                !requests.iter().any(|r| r.id == request_id),
                "Duplicate request",
            )?;
            let r = request_rows.get(request_id).ok_or("Request row absent")?;
            if kind == "approval" {
                require(
                    parsed(r, "payload_json")?["choices"] == event["choices"],
                    "Approval presentation choices differ",
                )?;
            }
            let ids = if kind == "approval" {
                vec![event["workId"]
                    .as_str()
                    .ok_or("Approval work absent")?
                    .to_owned()]
            } else {
                serde_json::from_value(event["workIds"].clone())?
            };
            require(
                ids.len() == 1
                    && works.iter().any(|w| w.id == ids[0])
                    && (kind == "approval" || event["reviewer"] == "person"),
                "Request ownership",
            )?;
            let mut request = Request {
                id: request_id.into(),
                kind: r.try_get("kind")?,
                works: ids,
                opened: ms(r.try_get("opened_ms")?)?,
                duration: None,
                resolution: None,
                acknowledged: false,
                proven: false,
            };
            require(
                (kind == "approval" && request.kind == "approval"
                    || event["requestKind"] == request.kind)
                    && request.opened
                        == if kind == "approval" {
                            ms(event["startedAtMs"]
                                .as_str()
                                .ok_or("Approval time absent")?)?
                        } else {
                            now
                        },
                "Request opening",
            )?;
            request.duration = duration(&request, &works)?;
            requests.push(request);
        }
        if kind == "associate" {
            require(
                requests.iter().any(|r| {
                    Some(r.id.as_str()) == event["requestId"].as_str() && r.kind == "question"
                }),
                "Only questions can reassociate",
            )?;
        }
        if kind == "answer" || kind == "approvalAnswer" {
            let receipt_id = event["nativeReceiptId"]
                .as_str()
                .ok_or("Answer receipt absent")?;
            let row=sqlx::query("SELECT * FROM engine_flow030_human_submissions WHERE system_id=? AND invocation_id=? AND receipt_id=?")
                .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(receipt_id).fetch_one(&mut *db).await?;
            require(
                !submissions.iter().any(|s| s.id == receipt_id)
                    && event["requestId"] == row.try_get::<&str, _>("request_id")?
                    && now == ms(row.try_get("received_ms")?)?,
                "Native answer receipt",
            )?;
            let answer: HumanAnswer030 = serde_json::from_str(row.try_get("answer_json")?)?;
            let origin = row.try_get::<&str, _>("origin")?;
            if active.is_some() {
                let serialized = serde_json::to_string(&answer)?;
                require(
                    origin == "person"
                        && native_id(receipt_id)
                        && serialized.len() <= 65_536
                        && row.try_get::<&str, _>("answer_json")? == serialized,
                    "Retained answer differs from the native submission",
                )?;
            } else {
                require(
                    ["person", "synthetic-person"].contains(&origin),
                    "Answer origin differs",
                )?;
            }
            let matches = match &answer {
                HumanAnswer030::Approval { choice, comment } => {
                    kind == "approvalAnswer"
                        && event["choice"] == *choice
                        && event["comment"] == *comment
                }
                HumanAnswer030::Decision { decision, comment } => {
                    kind == "answer"
                        && event["answer"] == json!({"decision":decision,"comment":comment})
                }
                HumanAnswer030::Question { answer_json } => {
                    let _: Value = argentic_core::durable_json::value(answer_json)?;
                    kind == "answer" && event["answer"].is_null()
                }
            };
            require(matches, "Answer event differs from native submission")?;
            submissions.push(Submission {
                id: receipt_id.into(),
                request: row.try_get("request_id")?,
                received: now,
                answer,
                accepted: None,
            });
        }
        if kind == "withdrawQuestion" {
            let r = requests
                .iter()
                .find(|r| Some(r.id.as_str()) == event["requestId"].as_str())
                .ok_or("Unknown withdrawn question")?;
            // Only a withdrawal *after* resolution explains an undelivered
            // reservation. The clock verifier also checks the live agent work.
            if r.resolution.is_some() {
                let payload = parsed(
                    request_rows.get(&r.id).ok_or("Missing question")?,
                    "payload_json",
                )?;
                require(
                    r.kind == "question"
                        && !r.acknowledged
                        && payload["providerAttemptId"].is_string()
                        && payload["nativeCallId"].is_string()
                        && abandoned_questions.insert(r.id.clone()),
                    "Invalid agent question withdrawal",
                )?;
            }
        }
        if kind == "ack" {
            let r = requests
                .iter_mut()
                .find(|r| Some(r.id.as_str()) == event["requestId"].as_str())
                .ok_or("Ack request absent")?;
            require(
                r.resolution.is_some()
                    && !r.acknowledged
                    && !closed_asks.contains(&r.id)
                    && !abandoned_questions.contains(&r.id),
                "Invalid request acknowledgment",
            )?;
            r.acknowledged = true;
        }
        if kind == "operatorHold" && event.get("closedAsks").is_some() {
            let closed = &event["closedAsks"];
            let operator_id = closed["operatorEventId"]
                .as_str()
                .ok_or("Missing operator event")?;
            let event_record = state
                .events
                .get(operator_id)
                .ok_or("Missing operator event record")?;
            let operator: Value = argentic_core::durable_json::value(&event_record.event_json)?;
            let hold = &operator["kind"]["Operator"];
            require(
                operator["eventId"] == operator_id
                    && operator["identity"] == json!(id)
                    && operator_closures.insert(operator_id.to_owned()),
                "Foreign or duplicate operator closure",
            )?;
            let affected = rows_json(closed, "requestIds")?;
            require(!affected.is_empty(), "Missing closed action requests")?;
            for request_id in affected {
                let r = requests
                    .iter()
                    .find(|r| request_id == r.id)
                    .ok_or("Unknown closed action request")?;
                let cancelled_here = rows_json(event, "cancelAsks")?.contains(&request_id);
                require(
                    r.kind == "ask"
                        && (if cancelled_here {
                            r.resolution.is_none()
                        } else {
                            r.resolution
                                .as_ref()
                                .is_some_and(|value| value["operatorCancelled"] != true)
                        })
                        && !r.acknowledged
                        && r.works.len() == 1
                        && rows_json(event, "held")?.contains(&json!(r.works[0]))
                        && (hold.pointer("/Hold/activation_id") == Some(&json!(r.works[0]))
                            || hold
                                .pointer("/Pause/activation_ids")
                                .and_then(Value::as_array)
                                .is_some_and(|ids| ids.contains(&json!(r.works[0]))))
                        && closed_asks.insert(r.id.clone()),
                    "Invalid action closure",
                )?;
            }
        }
        let Some(output) = row.try_get::<Option<&str>, _>("output_json")? else {
            // Verify facts written at reservation above. A fenced Stop can
            // retain an undecided tail, but it contributes no clock output.
            let exact =
                SupersededClockTicket030::new(&ticket.event_id, row.try_get("ticket_json")?);
            observed_supersession = superseded == Some(&exact);
            observed_interruption = interrupted_ticket.as_ref() == Some(&exact);
            // A completed flow retains its verdict on reopen, so there is no
            // interruption receipt to attest its last call's retirement.
            let mut terminal_call_retirement = false;
            if kind == "retire"
                && state.verdict.is_some()
                && !state.stopping
                && native_owner.try_get::<&str, _>("status")? == "revoked"
            {
                if let Some(work) = works
                    .iter()
                    .find(|work| work.kind == "call" && !work.retired && event["workId"] == work.id)
                {
                    let terminal: Option<(String, String)> = sqlx::query_as(
                        "SELECT 'call:' || call_id || ':terminal',
                                json_extract(receipt_json,'$.received.physical.receiptId')
                         FROM engine_flow030_calls
                         WHERE system_id=? AND invocation_id=? AND activation_id=? AND status='terminal'
                             AND json_extract(receipt_json,'$.eventId') = 'call:' || call_id || ':terminal'",
                    )
                    .bind(&id.system_start_id)
                    .bind(&id.flow_invocation_id)
                    .bind(&work.id)
                    .fetch_optional(&mut *db)
                    .await?;
                    if let Some((event_id, receipt_id)) = terminal {
                        terminal_call_retirement = state.events.get(&event_id).is_some_and(|record| {
                            serde_json::from_str::<ReadEvent>(&record.event_json).is_ok_and(
                                |ReadEvent(event)| matches!(
                                    event.kind,
                                    FlowEventKind030::WorkResult { work: visit, physical: Some(proof), .. }
                                    | FlowEventKind030::PhysicalEnded { work: visit, evidence: proof, .. }
                                    if visit.activation_id == work.id
                                        && proof.descendants_joined
                                        && proof.native_receipt_id == receipt_id
                                ),
                            )
                        });
                    }
                }
            }
            // The same holds for a branch StopWork whose physical end was the
            // run's last work: that commit reserved its retirement with the verdict.
            let branch_stop_retirement = kind == "retire"
                && state.verdict.is_some()
                && !state.stopping
                && native_owner.try_get::<&str, _>("status")? == "revoked"
                && works
                    .iter()
                    .any(|work| !work.retired && event["workId"] == work.id)
                && state.activations.iter().any(|a| {
                    event["workId"] == a.id
                        && !a.physical
                        && a.result.is_none()
                        && branch_stop_ended(&a.id, a.stop_effect_id.as_ref())
                });
            let terminal_call_retirement = terminal_call_retirement || branch_stop_retirement;
            if kind == "retire"
                && (observed_supersession || observed_interruption || terminal_call_retirement)
            {
                superseded_retirement = event["workId"].as_str().map(str::to_owned);
            }
            // The broker reserves the ack in the same commit that marks
            // delivery acknowledged. Verify the exact reservation, including
            // its native serialization, before accepting an undecided tail.
            let expected = if let Some(scope) = recovery {
                require(
                    !state.stopping
                        && state.verdict.is_none()
                        && argentic_core::uses_040_flow(&plan.versions.contract)
                        && native_owner.try_get::<&str, _>("status")? == "live"
                        && !interrupted
                        && stop.is_none(),
                    "Invalid recovering clock owner",
                )?;
                let paused = state.paused && !scope.paused.is_empty();
                Some(match kind {
                    "ack" if paused => {
                        let request = event["requestId"]
                            .as_str()
                            .ok_or("Missing paused approval")?;
                        require(
                            scope.paused.contains(request),
                            "Unrelated paused acknowledgment",
                        )?;
                        json!({"kind":"ack","requestId":request})
                    }
                    "tick" => json!({"kind":"tick"}),
                    "approval" | "approvalAnswer" => {
                        undelivered_ticket(kind, event, &openings, &requests, &submissions)?
                    }
                    _ => return Err("Unexpected pending clock operation".into()),
                })
            } else if compact
                && kind == "ack"
                && !state.paused
                && !state.stopping
                && matches!(state.verdict.as_deref(), Some("succeeded" | "failed"))
                && native_owner.try_get::<&str, _>("status")? == "revoked"
                && !interrupted
                && stop.is_none()
            {
                let request = requests
                    .iter()
                    .find(|r| event["requestId"] == r.id)
                    .ok_or("Missing terminal request")?;
                terminal_approval_ack(state, request)?;
                Some(json!({"kind":"ack","requestId":request.id}))
            } else {
                None
            };
            let verified_tail = if let Some(expected) = expected {
                let expected_event = serde_json::to_string(&json!({
                    "owner":owner, "eventId":ticket.event_id, "nowMs":now.to_string(), "event":expected
                }))?;
                require(
                    native_id(&ticket.event_id)
                        && ticket.options_json == r#"{"maxSliceMs":2147483647}"#
                        && ticket.event_json == expected_event
                        && serde_json::to_string(&ticket)?
                            == row.try_get::<&str, _>("ticket_json")?,
                    "Invalid native clock reservation",
                )?;
                // Read-only. Only the adopting broker can finish a live ticket.
                // A terminal acknowledgment is never applied by verification.
                let output = clock_output(compact.then_some(&segment), &ticket)?;
                let receipt = argentic_core::durable_json::value(&output.receipt_json)?;
                validate_projection(
                    works.clone(),
                    requests.clone(),
                    submissions.clone(),
                    observed,
                    &envelope,
                    &receipt,
                    compact,
                )?;
                true
            } else {
                false
            };
            let legacy_interrupted_hold =
                interruption.is_none() && interrupted && kind == "operatorHold";
            require(
                (observed_supersession
                    || observed_interruption
                    || fenced_stop
                    || legacy_interrupted_hold
                    || terminal_call_retirement
                    || verified_tail)
                    && index + 1 == events.len(),
                "Uncommitted clock ticket",
            )?;
            require(
                index != 0 || now >= retained_observed,
                "Initial clock observation is later than its reservation",
            )?;
            break;
        };
        let output: Value = argentic_core::durable_json::value(output)?;
        let receipt: Value = argentic_core::durable_json::value(
            output["receiptJson"]
                .as_str()
                .ok_or("Clock receipt absent")?,
        )?;
        validate_projection(
            works.clone(),
            requests.clone(),
            submissions.clone(),
            observed,
            &envelope,
            &receipt,
            compact,
        )?;
        let state_json = output["stateJson"].as_str().ok_or("Clock state absent")?;
        if compact {
            require(
                index_rows.get(index) == Some(&((index + 1) as i64, ticket.event_id.clone())),
                "Clock event index differs",
            )?;
            let recomputed = clock_output(Some(&segment), &ticket)?;
            let (recomputed, _) = segment.seal(&ticket, recomputed).map_err(|e| e.message)?;
            require(
                recomputed.receipt_json == output["receiptJson"]
                    && recomputed.state_json == state_json,
                "Compact clock decision differs from replay",
            )?;
        } else {
            journal
                .push(json!({"eventJson":ticket.event_json,"receiptJson":output["receiptJson"]}));
            let clock_state: Value = argentic_core::durable_json::value(state_json)?;
            require(
                clock_state
                    == json!({"format":"macro-agsdl-human-clock-journal/1","owner":owner,"options":options,"entries":journal}),
                "Clock journal differs",
            )?;
        }
        for w in &mut works {
            if kind == "retire" && event["workId"] == w.id {
                w.retired = true;
            }
            for item in rows_json(&receipt, if w.retired { "retiredClocks" } else { "clocks" })? {
                if item["workId"] == w.id {
                    w.snapshot = item["snapshot"].clone();
                }
            }
        }
        for r in &mut requests {
            for snapshot in rows_json(&receipt, "requests")? {
                if snapshot["requestId"] == r.id {
                    r.works = serde_json::from_value(snapshot["workIds"].clone())?;
                    r.duration = serde_json::from_value(snapshot["answerTimeoutMs"].clone())?;
                }
            }
            for resolution in rows_json(&receipt, "pendingResolutions")? {
                if resolution["requestId"] == r.id {
                    r.resolution = Some(resolution);
                    r.proven = true;
                }
            }
        }
        for s in &mut submissions {
            for a in rows_json(&receipt, "nativeAnswers")? {
                if a["nativeReceiptId"] == s.id {
                    s.accepted = a["accepted"].as_bool();
                }
            }
        }
        previous = state_json.into();
        observed = now;
        last = receipt;
        committed += 1;
        last_ticket = Some(ticket);
    }
    if compact {
        require(index_rows.len() == committed, "Orphan clock event index")?;
        if let Some(mut ticket) = last_ticket {
            ticket.expected_revision = committed.to_string();
            ticket.state_json = previous.clone();
            let retained = clock_journal030::load_segment_tx(db, &ticket)
                .await
                .map_err(readback_error)?;
            require(retained == segment, "Clock checkpoint differs from replay")?;
        }
    }
    require(
        interrupted_ticket.is_none() || observed_interruption,
        "Interrupted clock ticket differs",
    )?;
    require(
        superseded.is_none() || observed_supersession,
        "Superseded clock ticket differs",
    )?;
    require(
        clock.try_get::<&str, _>("revision")? == committed.to_string()
            && clock.try_get::<&str, _>("state_json")? == previous
            && parsed(clock, "receipt_json")? == last
            && (committed == 0 || retained_observed == observed),
        "Final clock differs",
    )?;
    require(
        works.len() == work_rows.len()
            && requests.len() == request_rows.len()
            && active.is_none_or(|active| active.len() == openings.len()),
        "Orphan clock facts",
    )?;
    let submission_rows=sqlx::query("SELECT receipt_id,accepted FROM engine_flow030_human_submissions WHERE system_id=? AND invocation_id=?").bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_all(&mut *db).await?;
    require(
        submission_rows.len() == submissions.len(),
        "Orphan native submission",
    )?;
    for row in submission_rows {
        let receipt: &str = row.try_get("receipt_id")?;
        let accepted: Option<i64> = row.try_get("accepted")?;
        require(
            submissions
                .iter()
                .any(|s| s.id == receipt && s.accepted.map(i64::from) == accepted),
            "Submission arbitration differs",
        )?;
    }
    let mut projection = HumanProjection030::default();
    for w in &works {
        let r = work_rows.get(&w.id).unwrap();
        require(
            r.try_get::<i64, _>("retired")? == i64::from(w.retired)
                && parsed(r, "snapshot_json")? == w.snapshot,
            "Stored work snapshot differs",
        )?;
        let a = state.activations.iter().find(|a| a.id == w.id).unwrap();
        require(
            w.kind == "approval"
                || a.result.is_none()
                || w.retired
                || superseded_retirement.as_ref() == Some(&w.id),
            "Terminal clock remains active",
        )?;
    }
    for r in &requests {
        verify_existing(r, &submissions)?;
        let row = request_rows.get(&r.id).unwrap();
        require(
            parsed(row, "work_ids_json")? == json!(r.works)
                && parsed(row, "deadline_json")?
                    == json!({"openedAtMs":r.opened.to_string(),"timeoutMs":r.duration}),
            "Request snapshot differs",
        )?;
        if let Some(resolution) = &r.resolution {
            let mut expected = resolution.clone();
            expected["reason"] = json!(if resolution["expired"] != true {
                "answer"
            } else if r.kind == "approval" {
                "approvalTimeout"
            } else {
                "answerTimeout"
            });
            let delivery: &str = row.try_get("delivery")?;
            let pending_approval =
                delivery == "pending" && !r.acknowledged && openings.contains_key(&r.id);
            let stopped_approval = r.kind == "approval"
                && delivery == "pending"
                && !r.acknowledged
                && joined_approval_stop(state, r);
            let fenced_before_delivery = (stop.is_some() || interrupted)
                && !r.acknowledged
                && matches!(delivery, "pending" | "reserved");
            // A terminal approval commits its physical proof before the
            // clock acknowledges delivery. A restart fences that exact gap
            // even when the run already has a verdict.
            let terminal_before_ack = native_owner.try_get::<&str, _>("status")? == "revoked"
                && r.kind == "approval"
                && !r.acknowledged
                && delivery == "reserved"
                && state.verdict.is_some()
                && state.events.get(&format!("human:{}:terminal", r.id)).is_some_and(|record| {
                    serde_json::from_str::<ReadEvent>(&record.event_json).is_ok_and(|ReadEvent(event)| {
                        matches!(event.kind, FlowEventKind030::WorkResult { work, physical: Some(proof), .. }
                            if r.works.as_slice() == [work.activation_id.as_str()] && proof.native_receipt_id == r.id
                                && proof.descendants_joined)
                    })
                });
            let call_failed_before_ack = if r.kind == "question"
                && delivery == "reserved"
                && !r.acknowledged
                && !fenced_before_delivery
                && !abandoned_questions.contains(&r.id)
            {
                let [work] = r.works.as_slice() else {
                    return Err("MCP question has no unique work".into());
                };
                // An unsuccessful transport send leaves the answer reserved.
                // Only a correlated, joined call failure closes this gap.
                crate::persistence::call_protocol030::verify_joined_mcp_failure_tx(
                    db,
                    state,
                    capture_json,
                    work,
                    parsed(row, "payload_json")?["nativeCallId"]
                        .as_str()
                        .ok_or("MCP question native call ID absent")?,
                    native_owner.try_get("owner_epoch")?,
                    native_owner.try_get("generation")?,
                )
                .await
                .map_err(readback_error)?
            } else {
                false
            };
            require(
                parsed(row, "resolution_json")? == expected
                    && row.try_get::<&str, _>("revision")? == "1"
                    && (resolution["operatorCancelled"] == true
                        || resolution["withdrawn"] == true
                        || (delivery == "acknowledged" && r.acknowledged)
                        || (delivery == "reserved"
                            && (closed_asks.contains(&r.id)
                                || abandoned_questions.contains(&r.id)))
                        || fenced_before_delivery
                        || pending_approval
                        || stopped_approval
                        || terminal_before_ack
                        || call_failed_before_ack),
                "Resolution/readback differs",
            )?;
            let proof=sqlx::query("SELECT p.resolution_json,e.output_json FROM engine_flow030_human_resolution_proofs p JOIN engine_flow030_clock_events e USING(system_id,invocation_id,event_id) WHERE p.system_id=? AND p.invocation_id=? AND p.request_id=?")
                .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&r.id).fetch_one(&mut *db).await?;
            require(
                parsed(&proof, "resolution_json")? == expected,
                "Native resolution proof differs",
            )?;
            let proof_output = parsed(&proof, "output_json")?;
            let proof_receipt: Value = argentic_core::durable_json::value(
                proof_output["receiptJson"]
                    .as_str()
                    .ok_or("Proof receipt absent")?,
            )?;
            require(
                rows_json(&proof_receipt, "pendingResolutions")?.contains(resolution),
                "Proof event differs",
            )?;
            if r.kind == "approval" {
                let a = state
                    .activations
                    .iter()
                    .find(|a| r.works == [a.id.clone()])
                    .ok_or("Approval activation absent")?;
                let payload = parsed(row, "payload_json")?;
                let step = plan
                    .steps
                    .iter()
                    .find(|s| Some(&s.address) == a.step.as_ref())
                    .ok_or("Approval step absent")?;
                let declaration: Value =
                    argentic_core::durable_json::value(&step.declaration_json)?;
                let choices = declaration["next"]
                    .as_object()
                    .ok_or("Approval choices absent")?
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>();
                let message = a
                    .message_json
                    .as_ref()
                    .map(|s| argentic_core::durable_json::value(s))
                    .transpose()?
                    .unwrap_or(json!({}));
                require(
                    payload["choices"] == json!(choices)
                        && payload["message"] == message
                        && payload["step"] == json!(a.step)
                        && payload["work"]
                            == json!({"activationId":a.id,"startEffectId":a.start_effect_id,"agentInstanceId":a.instance_id}),
                    "Approval presentation differs",
                )?;

                let expected = if resolution["expired"] == true {
                    json!(WorkResultRecord030::Failed {
                        error: Failure030::new("APPROVAL_TIMEOUT")
                    })
                } else {
                    json!(WorkResultRecord030::Completed {output_json:json!({"choice":resolution["answer"]["choice"],"comment":resolution["answer"]["comment"],"message":payload["message"]}).to_string(), route_key:resolution["answer"]["choice"].as_str().map(str::to_owned)})
                };
                require(
                    serde_json::to_value(&a.result)? == expected
                        || ((fenced_before_delivery || pending_approval || stopped_approval)
                            && a.result.is_none()),
                    "Approval terminal differs",
                )?;
            } else if resolution["expired"] == true {
                for id in &r.works {
                    let a = state
                        .activations
                        .iter()
                        .find(|a| &a.id == id)
                        .ok_or("Answered work absent")?;
                    let mut answer = json!({"work":a.step.as_ref().map(|s|s.join("/")).unwrap_or_default(),"answer":"no"});
                    if let Some(occurrence) = &a.occurrence {
                        answer["item"] = serde_json::from_str(&occurrence.item_index)?;
                    }
                    projection.answers.push(answer);
                }
            }
        } else {
            require(
                row.try_get::<Option<String>, _>("resolution_json")?
                    .is_none(),
                "Invented resolution",
            )?;
            require(
                row.try_get::<&str, _>("revision")? == "0"
                    && row.try_get::<&str, _>("delivery")? == "pending",
                "Unresolved request must have initial revision and pending delivery",
            )?;
        }
    }
    let controls = sqlx::query(
        "SELECT * FROM engine_flow030_clock_controls WHERE system_id=? AND invocation_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_all(&mut *db)
    .await?;
    let control_ids = controls
        .iter()
        .map(|row| row.try_get::<&str, _>("activation_id"))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    for a in &state.activations {
        if matches!(&a.result,Some(WorkResultRecord030::Failed {error}) if error.code=="TIMEOUT") {
            require(
                control_ids.contains(&a.id.as_str()),
                "Missing timeout control",
            )?;
        }
    }
    let mut stopped_controls = stop
        .as_ref()
        .map(|stop| stop.superseded_timeout_controls.clone())
        .unwrap_or_default();
    for (id, row) in control_ids.into_iter().zip(&controls) {
        let w = works
            .iter()
            .find(|w| w.id == id)
            .ok_or("Timeout work absent")?;
        require(
            w.snapshot["expired"] == true && row.try_get::<&str, _>("reason")? == "TIMEOUT",
            "Timeout control differs",
        )?;
        let a = state
            .activations
            .iter()
            .find(|a| a.id == id)
            .ok_or("Timed out activation absent")?;
        let joined = row.try_get::<i64, _>("joined")?;
        if let Some(receipt_id) = stopped_controls.remove(id) {
            require(
                receipt_id == row.try_get::<&str, _>("receipt_id")?,
                "Stop deadline receipt differs",
            )?;
            let stop = stop.as_ref().unwrap();
            let physical_end = state.events.values().any(|record| {
                let Ok(ReadEvent(event)) = serde_json::from_str::<ReadEvent>(&record.event_json) else {
                    return false;
                };
                matches!(&event.kind, FlowEventKind030::PhysicalEnded {
                    work, stop_effect_id: Some(effect), evidence,
                } if work.activation_id == id
                    && a.stop_effect_id.as_ref() == Some(effect)
                    && evidence.descendants_joined
                    && argentic_core::flow::number::cmp(&event.expected_revision, &stop.revision).is_ge())
            });
            require(
                a.result.is_none()
                    && (joined, physical_end) == (if a.physical { (0, false) } else { (1, true) }),
                "Stopped timeout lacks its physical proof",
            )?;
        } else {
            // A branch StopWork can win after the deadline committed. Its
            // joined physical end settles the control without a work result.
            // The global Stop's own end does not count: that Stop must name
            // the control in supersededTimeoutControls.
            let branch_stopped = joined == 1
                && a.result.is_none()
                && !a.physical
                && branch_stop_ended(id, a.stop_effect_id.as_ref());
            require(
                (joined == 1
                    && matches!(&a.result, Some(WorkResultRecord030::Failed {error})
                        if error.code == "TIMEOUT"
                            || (error.code == "CALL_FAILED" && host_budget_calls.contains(id))))
                    || branch_stopped
                    || (joined == 0 && a.physical && a.result.is_none()),
                "Timeout terminal differs",
            )?;
        }
        let observed = row.try_get::<&str, _>("observed_ms")?;
        let mut proven = false;
        for event in events.iter().take(committed) {
            let ticket = parsed(event, "ticket_json")?;
            let envelope: Value = argentic_core::durable_json::value(
                ticket["eventJson"].as_str().ok_or("Clock event absent")?,
            )?;
            let output = parsed(event, "output_json")?;
            let receipt: Value = argentic_core::durable_json::value(
                output["receiptJson"]
                    .as_str()
                    .ok_or("Clock output absent")?,
            )?;
            if envelope["nowMs"] == observed {
                proven = receipt["expiredWorkIds"]
                    .as_array()
                    .is_some_and(|ids| ids.contains(&json!(id)));
                if proven {
                    break;
                }
            }
        }
        require(proven, "Timeout control has no native clock decision")?;
        projection.timeout_ids.push(id.into());
    }
    require(stopped_controls.is_empty(), "Stop names an absent deadline")?;
    Ok(projection)
}
