//! Read-only verification of native 04/11 attestations for route preparation.
//! These tables have native-only writers. Helper/model JSON cannot create an
//! attestation; a digest checks correlation and is never a permission grant.
use crate::content::{ContentPayload, ResolvedContentReceipt};
use crate::engine::flow::{
    route_preparation::{NativeRouteMaterial030, RouteMaterialVerifier030},
    work_terminal_event_id030,
};
use crate::engine::host::HostState;
use crate::persistence::{
    dto::{EngineContext, EngineOwner},
    flow030::{
        FlowEffect030, FlowEffectKind030, FlowEvent030, FlowEventKind030, FlowPlan030,
        FlowState030, PhysicalEvidence030, PrepareRef030, PreparedResult030, Producer030,
        Target030, WorkResult030,
    },
    flow_store030::{event_record_tx, CheckFuture, StoreError030},
    start030::StartCapture030,
    Result,
};
use crate::source::sha256 as sha;
use base64::Engine;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::{Row, SqliteConnection};
use std::collections::BTreeSet;

mod path_failure;
mod wait;
pub(crate) use wait::wait_source_origin_tx;

type Verified<T> = std::result::Result<T, StoreError030>;
fn require(value: bool) -> Verified<()> {
    if value {
        Ok(())
    } else {
        Err(StoreError030::Authority)
    }
}
pub(crate) fn state_plan_matches(
    state: &FlowState030,
    retained: &str,
    captured: &str,
) -> serde_json::Result<bool> {
    if retained != captured {
        return Ok(false);
    }
    match (&state.plan_json, &state.plan_sha256) {
        (Some(inline), None) => Ok(serde_json::from_str::<FlowPlan030>(inline)?
            == serde_json::from_str::<FlowPlan030>(retained)?),
        (None, Some(digest)) => Ok(*digest == sha(retained.as_bytes())),
        _ => Ok(false),
    }
}
fn string<'a>(value: &'a Value, key: &str) -> Verified<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or(StoreError030::Authority)
}
fn exact(left: &str, right: &str) -> Verified<bool> {
    crate::persistence::json_lexemes030::document_tokens_equal(left, right)
        .map_err(|_| StoreError030::Authority)
}

fn failure_output(raw: &str) -> Verified<&str> {
    let mut output = argentic_core::durable_json::object(raw)?;
    require(output.len() == 1)?;
    Ok(output
        .remove("error")
        .ok_or(StoreError030::Authority)?
        .get())
}

/// Keep accepted numeric lexemes verbatim rather than decoding/re-encoding them.
pub(crate) fn accepted_output_json(output: &Value) -> Verified<String> {
    let results = string(output, "resultsJson")?;
    argentic_core::durable_json::validate(results)?;
    let results = results.trim_matches([' ', '\n', '\r', '\t']);
    require(results.starts_with('{'))?;
    let choice = output.get("choice").filter(|v| !v.is_null());
    require(choice.is_none_or(Value::is_string))?;
    let instructions = output.get("instructions").filter(|v| !v.is_null());
    require(instructions.is_none_or(|v| {
        v.is_string()
            || v.as_array()
                .is_some_and(|items| items.iter().all(Value::is_string))
    }))?;
    let text = serde_json::to_string(string(output, "text")?)?;
    let mut encoded = format!(r#"{{"text":{text},"results":{results}"#);
    for (name, value) in [("choice", choice), ("instructions", instructions)] {
        if let Some(value) = value {
            use std::fmt::Write as _;
            write!(encoded, r#","{name}":{}"#, serde_json::to_string(value)?)
                .expect("writing to a String");
        }
    }
    encoded.push('}');
    Ok(encoded)
}

fn content_identity(identity: &Value) -> Verified<()> {
    let fields = ["captureId", "sourceDigest", "agent", "policyDigest"];
    require(
        identity
            .as_object()
            .is_some_and(|o| o.len() == fields.len()),
    )?;
    for field in fields {
        require(!string(identity, field)?.is_empty())?;
    }
    Ok(())
}
fn value_equal(left: &Value, right: &Value) -> Verified<bool> {
    exact(
        &serde_json::to_string(left)?,
        &serde_json::to_string(right)?,
    )
}

/// Created from a current native lease, never Deserialize/IPC. The facade also
/// checks its own current lease and admission transaction at both boundaries.
pub(crate) struct SqlRouteMaterialVerifier030 {
    owner: EngineOwner,
    generation: String,
}
impl SqlRouteMaterialVerifier030 {
    pub(crate) async fn capture(host: &HostState, owner: &EngineOwner) -> Result<Self> {
        let lease = host.start_lease().await?;
        if lease.owner(&owner.system_start_id)? != *owner {
            return Err(crate::persistence::failure(
                "CORRELATION",
                "route",
                "Foreign route owner",
            ));
        }
        Ok(Self {
            owner: owner.clone(),
            generation: lease.generation().into(),
        })
    }

    async fn verify(
        &self,
        db: &mut SqliteConnection,
        capture: &StartCapture030,
        reference: &PrepareRef030,
        producer: &Producer030,
        material: &NativeRouteMaterial030,
    ) -> Verified<()> {
        let id = &capture.identity;
        require(reference.identity == *id && self.owner.system_start_id == id.system_start_id)?;
        let capture_sha = sha(&serde_json::to_vec(capture)?);
        let row = sqlx::query("SELECT owner_epoch,generation,status,capture_sha256 FROM engine_flow030_owners WHERE system_id=? AND invocation_id=? AND snapshot_id=? AND capture_epoch=?")
            .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&id.snapshot_id).bind(&id.epoch).fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
        require(
            row.try_get::<&str, _>("owner_epoch")? == self.owner.owner_epoch
                && row.try_get::<&str, _>("generation")? == self.generation
                && row.try_get::<&str, _>("status")? == "live"
                && row.try_get::<&str, _>("capture_sha256")? == capture_sha,
        )?;
        for text in [&material.source_json, &material.content_receipts_json] {
            argentic_core::durable_json::validate(text)?;
        }
        let source: Value = argentic_core::durable_json::value(&material.source_json)?;
        require(
            string(&source, "terminalId")? == producer.activation_id
                && string(&source, "outputJson")? == producer.output_json
                && source.get("producerStep") == Some(&serde_json::to_value(&producer.step)?),
        )?;
        let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
        let row = sqlx::query("SELECT preparation_effect_id,owner_epoch,generation,capture_sha256,native_receipt_id,receipt_kind,work_event_id,producer_json,source_json FROM engine_flow030_route_source_attestations WHERE system_id=? AND invocation_id=? AND prepare_id=?")
            .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&reference.prepare_id).fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
        require(
            crate::engine::flow::wait::route_owner_matches(
                db,
                reference,
                producer,
                (row.try_get("owner_epoch")?, row.try_get("generation")?),
                (&self.owner.owner_epoch, &self.generation),
            )
            .await?
                && row.try_get::<&str, _>("capture_sha256")? == capture_sha
                && !row.try_get::<&str, _>("native_receipt_id")?.is_empty(),
        )?;
        require(
            serde_json::from_str::<Producer030>(row.try_get("producer_json")?)? == *producer
                && exact(row.try_get("source_json")?, &material.source_json)?,
        )?;
        let encoded: String = sqlx::query_scalar("SELECT effect_json FROM engine_flow030_outbox WHERE system_id=? AND invocation_id=? AND effect_id=? AND owner_epoch=?")
            .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(row.try_get::<&str,_>("preparation_effect_id")?).bind(&self.owner.owner_epoch).fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
        let effect: FlowEffect030 = serde_json::from_str(&encoded)?;
        require(
            effect.identity == *id
                && matches!(&effect.kind, FlowEffectKind030::PrepareRoute { reference: r, producer: p } if r == reference && p == producer),
        )?;
        let kind = if reference.route.kind == "error"
            || source.get("kind").and_then(Value::as_str) == Some("error")
        {
            "error"
        } else {
            match producer.kind.as_str() {
                "agent" => "agentWork",
                "call" => "call",
                "join" => "join",
                "approval" => "human",
                _ => return Err(StoreError030::Authority),
            }
        };
        require(
            row.try_get::<&str, _>("receipt_kind")? == kind
                && string(&source, "kind")?
                    == if kind == "error" {
                        "error"
                    } else {
                        producer.kind.as_str()
                    },
        )?;
        if kind == "agentWork" {
            let event_id: &str = row
                .try_get::<Option<&str>, _>("work_event_id")?
                .ok_or(StoreError030::Authority)?;
            let historical =
                wait_source_origin_tx(db, capture, reference, producer, &material.source_json)
                    .await?;
            let (owner, generation) = historical
                .as_ref()
                .map_or((&self.owner, &self.generation), |(owner, generation)| {
                    (owner, generation)
                });
            verify_accepted_work(db, capture, producer, &source, event_id, owner, generation)
                .await?;
        } else {
            require(
                row.try_get::<Option<&str>, _>("work_event_id")?.is_none()
                    && source.get("producerAgent") == Some(&Value::Null)
                    && source.pointer("/provenance/instructions") == Some(&json!([])),
            )?;
            let prestart_failure = kind == "error"
                && producer.kind != "join"
                && verify_native_failure_source_tx(db, capture, producer, &self.owner).await?;
            if prestart_failure {
                // The accepted failure has no physical work to join.
            } else if producer.kind == "approval" || producer.kind == "compose" {
                verify_human_compose_source_tx(
                    db,
                    capture,
                    producer,
                    &self.owner,
                    &self.generation,
                )
                .await?;
                if producer.kind == "approval" && kind == "human" {
                    require(
                        source.pointer("/provenance/prompt")
                            == Some(
                                &human::received_prompt_tx(
                                    db,
                                    capture,
                                    producer,
                                    &self.owner,
                                    &self.generation,
                                )
                                .await?,
                            ),
                    )?;
                }
            } else if kind == "join" {
                verify_join_source(db, capture, producer).await?;
            } else if producer.kind == "call" {
                verify_call_source_tx(db, capture, producer, &self.owner, &self.generation).await?;
            } else if kind == "error" && producer.kind == "join" && reference.route.kind != "error"
            {
                verify_native_failure_source_tx(db, capture, producer, &self.owner).await?;
            } else if kind == "error" && producer.kind == "join" {
                verify_join_error_source_tx(
                    db,
                    capture,
                    reference,
                    producer,
                    &self.owner,
                    &self.generation,
                )
                .await?;
            } else if kind == "error" {
                require(producer.kind == "agent")?;
            }
        }
        verify_content(
            db,
            capture,
            reference,
            &plan,
            &material.content_receipts_json,
            &self.owner,
            &self.generation,
            &capture_sha,
        )
        .await
    }
}

/// Re-read 039 through its sealed SQL reader. A transport payload, an agent
/// work-event foreign key or a caller-supplied physical flag is never evidence.
pub(crate) async fn verify_call_source_tx(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    producer: &Producer030,
    owner: &EngineOwner,
    generation: &str,
) -> Verified<crate::engine::calls::CallReceipt030> {
    require(producer.kind == "call")?;
    let raw: String = sqlx::query_scalar(
        "SELECT state_json FROM engine_flow030_runs WHERE system_id=? AND invocation_id=?",
    )
    .bind(&capture.identity.system_start_id)
    .bind(&capture.identity.flow_invocation_id)
    .fetch_one(&mut *db)
    .await?;
    let state: FlowState030 = serde_json::from_str(&raw)?;
    let activations = state
        .activations
        .iter()
        .filter(|a| a.id == producer.activation_id)
        .collect::<Vec<_>>();
    require(state.identity == capture.identity && activations.len() == 1)?;
    let a = activations[0];
    require(
        !a.physical
            && a.instance_id.is_none()
            && a.agent.is_none()
            && a.step == producer.step
            && a.input_json == producer.input_json
            && a.message_json == producer.message_json
            && a.item_json == producer.item_json,
    )?;
    let work = crate::persistence::flow030::WorkRef030 {
        activation_id: a.id.clone(),
        start_effect_id: a.start_effect_id.clone().ok_or(StoreError030::Authority)?,
        agent_instance_id: None,
    };
    let receipt = crate::persistence::call_protocol030::read_route_receipt_tx(
        db, capture, owner, generation, &work,
    )
    .await
    .map_err(|error| {
        // The sealed reader has already erased the SQL cause. Preserve its
        // storage classification so recovery can retry a failed read.
        if error.code == "STORAGE" {
            StoreError030::Sql(sqlx::Error::Io(std::io::Error::other(error)))
        } else {
            StoreError030::Authority
        }
    })?
    .ok_or(StoreError030::Authority)?;
    let result = receipt
        .work_result()
        .map_err(|_| StoreError030::Authority)?
        .ok_or(StoreError030::Authority)?;
    match &result {
        WorkResult030::Completed { output_json, .. } => {
            require(exact(output_json, &producer.output_json)?)?
        }
        WorkResult030::Failed { error } => require(exact(
            &json!({"error":error}).to_string(),
            &producer.output_json,
        )?)?,
    }
    use crate::persistence::flow030::WorkResultRecord030;
    require(match (&a.result, &result) {
        (
            Some(WorkResultRecord030::Completed {
                output_json: a,
                route_key: ak,
            }),
            WorkResult030::Completed {
                output_json: b,
                route_key: bk,
            },
        ) => a == b && ak == bk,
        (Some(WorkResultRecord030::Failed { error: a }), WorkResult030::Failed { error: b }) => {
            a == b
        }
        _ => false,
    })?;
    let event = event_record_tx(db, &state, receipt.event_id())
        .await?
        .ok_or(StoreError030::Authority)?;
    let expected: Value = argentic_core::durable_json::value(&event.event_json)?;
    require(
        expected["identity"] == serde_json::to_value(&capture.identity)?
            && expected["eventId"] == receipt.event_id()
            && value_equal(
                &expected["kind"]["WorkResult"],
                &json!({"work":work,"result":result,"physical":receipt.physical()}),
            )?,
    )?;
    Ok(receipt)
}
impl RouteMaterialVerifier030 for SqlRouteMaterialVerifier030 {
    fn attest_tx<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        capture: &'a StartCapture030,
        reference: &'a PrepareRef030,
        producer: &'a Producer030,
        material: &'a NativeRouteMaterial030,
    ) -> CheckFuture<'a> {
        Box::pin(async move {
            self.verify(db, capture, reference, producer, material)
                .await
        })
    }
}

/// Select the unique successful terminal, never an intermediate acceptance.
/// The durable Flow result must be the result of that same native 04 event.
pub(crate) async fn unique_agent_work_event_tx(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    producer: &Producer030,
) -> Verified<String> {
    let id = &capture.identity;
    let rows = sqlx::query("SELECT event_id,decision_json FROM engine_flow030_work_events WHERE system_id=? AND invocation_id=? AND activation_id=? AND decision_json IS NOT NULL")
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&producer.activation_id)
        .fetch_all(&mut *db)
        .await?;
    let mut terminals = Vec::new();
    for row in rows {
        let decision: Value = argentic_core::durable_json::value(row.try_get("decision_json")?)?;
        let receipt: Value = argentic_core::durable_json::value(string(&decision, "receiptJson")?)?;
        let decision = receipt.get("decision").ok_or(StoreError030::Authority)?;
        if decision.get("kind").and_then(Value::as_str) == Some("finished")
            && decision.get("outcome").and_then(Value::as_str) == Some("success")
        {
            terminals.push(row.try_get::<String, _>("event_id")?);
        }
    }
    require(terminals.len() == 1)?;
    let event_id = terminals.remove(0);
    let terminal_id =
        work_terminal_event_id030(id, &event_id).map_err(|_| StoreError030::Authority)?;
    let row = sqlx::query("SELECT f.event_json,a.context_json,a.start_effect_id FROM engine_flow030_events f JOIN engine_flow030_work_admissions a ON a.system_id=f.system_id AND a.invocation_id=f.invocation_id AND a.activation_id=? WHERE f.system_id=? AND f.invocation_id=? AND f.event_id=? AND f.receipt_json IS NOT NULL AND f.diagnostic_json IS NULL")
        .bind(&producer.activation_id)
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&terminal_id)
        .fetch_optional(&mut *db)
        .await?
        .ok_or(StoreError030::Authority)?;
    let context: EngineContext = serde_json::from_str(row.try_get("context_json")?)?;
    let event: Value = argentic_core::durable_json::value(row.try_get("event_json")?)?;
    let result = event
        .pointer("/kind/WorkResult")
        .ok_or(StoreError030::Authority)?;
    require(
        event.get("identity") == Some(&serde_json::to_value(id)?)
            && event.get("eventId").and_then(Value::as_str) == Some(terminal_id.as_str())
            && context.work.system_start_id == id.system_start_id
            && context.work.flow_invocation_id == id.flow_invocation_id
            && context.work.activation_id == producer.activation_id
            && context.work.step == producer.step
            && result.get("work")
                == Some(&json!({
                    "activationId": producer.activation_id,
                    "startEffectId": row.try_get::<&str, _>("start_effect_id")?,
                    "agentInstanceId": context.work.agent_instance_id,
                }))
            && result.get("physical")
                == Some(&serde_json::to_value(PhysicalEvidence030 {
                    native_receipt_id: event_id.clone(),
                    descendants_joined: true,
                })?),
    )?;
    let output = result
        .pointer("/result/Completed/output_json")
        .and_then(Value::as_str)
        .ok_or(StoreError030::Authority)?;
    require(exact(output, &producer.output_json)?)?;
    Ok(event_id)
}

async fn verify_accepted_work(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    producer: &Producer030,
    source: &Value,
    event_id: &str,
    owner: &EngineOwner,
    generation: &str,
) -> Verified<()> {
    let id = &capture.identity;
    require(unique_agent_work_event_tx(db, capture, producer).await? == event_id)?;
    let row = sqlx::query("SELECT e.ticket_json,e.decision_json,a.context_json,a.contract_json,a.owner_epoch,a.generation,a.capture_sha256 FROM engine_flow030_work_events e JOIN engine_flow030_work_admissions a USING(system_id,invocation_id,activation_id) WHERE e.system_id=? AND e.invocation_id=? AND e.event_id=? AND e.activation_id=?")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(event_id).bind(&producer.activation_id).fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
    require(
        row.try_get::<&str, _>("owner_epoch")? == owner.owner_epoch
            && row.try_get::<&str, _>("generation")? == generation
            && row.try_get::<&str, _>("capture_sha256")? == sha(&serde_json::to_vec(capture)?),
    )?;
    let context: EngineContext = serde_json::from_str(row.try_get("context_json")?)?;
    let ticket: Value = argentic_core::durable_json::value(row.try_get("ticket_json")?)?;
    require(
        context.owner == *owner
            && context.work.system_start_id == id.system_start_id
            && context.work.flow_invocation_id == id.flow_invocation_id
            && context.work.activation_id == producer.activation_id
            && context.work.step == producer.step
            && ticket.get("identity") == Some(&serde_json::to_value(id)?)
            && ticket.get("generation").and_then(Value::as_str) == Some(generation)
            && ticket.pointer("/input/eventId").and_then(Value::as_str) == Some(event_id)
            && ticket.pointer("/input/context") == Some(&serde_json::to_value(&context)?),
    )?;
    let decision: Value = argentic_core::durable_json::value(
        row.try_get::<Option<&str>, _>("decision_json")?
            .ok_or(StoreError030::Authority)?,
    )?;
    let receipt: Value = argentic_core::durable_json::value(string(&decision, "receiptJson")?)?;
    let receipt_owner = json!({"systemStartId":owner.system_start_id,"activationId":producer.activation_id,"agentInstanceId":context.work.agent_instance_id,"ownerEpoch":owner.owner_epoch});
    require(receipt.get("owner") == Some(&receipt_owner))?;
    let accepted = receipt.get("decision").ok_or(StoreError030::Authority)?;
    require(
        accepted.get("kind").and_then(Value::as_str) == Some("finished")
            && accepted.get("outcome").and_then(Value::as_str) == Some("success"),
    )?;
    let output = accepted.get("output").ok_or(StoreError030::Authority)?;
    require(exact(
        &accepted_output_json(output)?,
        &producer.output_json,
    )?)?;
    let contract: Value = argentic_core::durable_json::value(row.try_get("contract_json")?)?;
    let agent: Value = argentic_core::durable_json::value(string(&contract, "agentJson")?)?;
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    let name = producer
        .step
        .as_ref()
        .and_then(|address| plan.steps.iter().find(|step| &step.address == address))
        .and_then(|step| step.agent.as_deref())
        .ok_or(StoreError030::Authority)?;
    require(source.get("producerAgent").and_then(Value::as_str) == Some(name))?;
    let instructions = source
        .pointer("/provenance/instructions")
        .and_then(Value::as_array)
        .ok_or(StoreError030::Authority)?;
    let expected_instructions = if output.get("instructions").is_some_and(|v| !v.is_null()) {
        require(agent.get("instructs") == Some(&Value::Bool(true)))?;
        vec![
            json!({"pathJson":"[\"instructions\"]","producerAgent":name,"terminalId":producer.activation_id}),
        ]
    } else {
        Vec::new()
    };
    require(instructions == &expected_instructions)?;
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ContentEnvelope030 {
    format: String,
    occurrences: Vec<ContentOccurrence030>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ContentOccurrence030 {
    target_ordinal: usize,
    item_index: String,
    context_id: String,
    identity: Value,
    receipts: Vec<Value>,
}

#[allow(
    clippy::too_many_arguments,
    reason = "Content proof checks bind independently captured facts"
)]
async fn verify_content(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    reference: &PrepareRef030,
    plan: &FlowPlan030,
    raw: &str,
    owner: &EngineOwner,
    generation: &str,
    capture_sha: &str,
) -> Verified<()> {
    let envelope: ContentEnvelope030 = serde_json::from_str(raw)?;
    require(envelope.format == "macro-agsdl-route-content/1")?;
    let routes = plan
        .routes
        .iter()
        .filter(|r| {
            r.source == reference.route.source
                && r.kind == reference.route.kind
                && r.key == reference.route.key
        })
        .collect::<Vec<_>>();
    require(routes.len() == 1)?;
    let id = &capture.identity;
    let mut seen = BTreeSet::new();
    for use_ in envelope.occurrences {
        content_identity(&use_.identity)?;
        let index: usize = use_
            .item_index
            .parse()
            .map_err(|_| StoreError030::Authority)?;
        require(
            index.to_string() == use_.item_index
                && seen.insert((use_.target_ordinal, use_.item_index.clone()))
                && !use_.context_id.is_empty(),
        )?;
        let address = match routes[0].targets.get(use_.target_ordinal) {
            Some(Target030::Step { address, .. }) => address,
            _ => return Err(StoreError030::Authority),
        };
        let step = plan
            .message_recipient(address)
            .ok_or(StoreError030::Authority)?;
        require(matches!(
            step.r#type.as_str(),
            "agent" | "approval" | "compose"
        ))?;
        let row=sqlx::query("SELECT context_id,owner_epoch,generation,capture_sha256,target_address_json,recipient_kind,recipient_agent,identity_json,policy_evidence_json,status FROM engine_flow030_route_content_contexts WHERE system_id=? AND invocation_id=? AND prepare_id=? AND target_ordinal=? AND item_index=?")
            .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&reference.prepare_id).bind(i64::try_from(use_.target_ordinal).map_err(|_| StoreError030::Authority)?).bind(&use_.item_index).fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
        require(
            row.try_get::<&str, _>("context_id")? == use_.context_id
                && row.try_get::<&str, _>("owner_epoch")? == owner.owner_epoch
                && row.try_get::<&str, _>("generation")? == generation
                && row.try_get::<&str, _>("capture_sha256")? == capture_sha
                && row.try_get::<&str, _>("status")? == "live"
                && row.try_get::<&str, _>("recipient_kind")? == step.r#type
                && row.try_get::<Option<String>, _>("recipient_agent")? == step.agent
                && exact(
                    row.try_get("target_address_json")?,
                    &serde_json::to_string(address)?,
                )?
                && value_equal(
                    &argentic_core::durable_json::value(row.try_get("identity_json")?)?,
                    &use_.identity,
                )?,
        )?;
        argentic_core::durable_json::validate(row.try_get("policy_evidence_json")?)?;
        if let Some(agent) = &step.agent {
            require(string(&use_.identity, "agent")? == agent)?;
        }
        for receipt in use_.receipts {
            require(receipt.as_object().is_some_and(|fields| {
                fields.len() == 3
                    && fields.contains_key("sourceJson")
                    && fields.contains_key("payload")
                    && fields.contains_key("provenance")
            }))?;
            let digest = content_receipt_fingerprint030(&receipt)?;
            let row=sqlx::query("SELECT source_json,native_receipt_json,transport_receipt_json FROM engine_flow030_route_content_receipts WHERE system_id=? AND invocation_id=? AND context_id=? AND receipt_sha256=?")
                .bind(&id.system_start_id).bind(&id.flow_invocation_id).bind(&use_.context_id).bind(&digest).fetch_optional(&mut *db).await?.ok_or(StoreError030::Authority)?;
            require(value_equal(
                &argentic_core::durable_json::value(row.try_get("transport_receipt_json")?)?,
                &receipt,
            )?)?;
            let native: ResolvedContentReceipt =
                serde_json::from_str(row.try_get("native_receipt_json")?)?;
            verify_native_content(
                &native,
                row.try_get("source_json")?,
                &receipt,
                &use_.identity,
                &plan.document_json,
            )?;
        }
    }
    Ok(())
}

/// Correlation key only. A matching hash without an attestation row grants nothing.
pub(crate) fn content_receipt_fingerprint030(receipt: &Value) -> Verified<String> {
    Ok(sha(&serde_json::to_vec(receipt)?))
}
fn verify_native_content(
    native: &ResolvedContentReceipt,
    source_json: &str,
    receipt: &Value,
    identity: &Value,
    document_json: &str,
) -> Verified<()> {
    argentic_core::durable_json::validate(source_json)?;
    let source: Value = argentic_core::durable_json::value(source_json)?;
    let expanded = if let Some(name) = source.get("ref").and_then(Value::as_str) {
        require(source.as_object().is_some_and(|o| o.len() == 1))?;
        argentic_core::durable_json::at_path(document_json, &["content", name])?
            .ok_or(StoreError030::Authority)?
            .get()
    } else {
        source_json
    };
    // Compare before decoding numeric values: serde_json's Value encoding may
    // normalize a number's exponent spelling even with arbitrary_precision.
    require(exact(expanded, string(receipt, "sourceJson")?)?)?;
    let expanded: Value = argentic_core::durable_json::value(expanded)?;
    let p = &native.provenance;
    require(
        p.source_json_digest == sha(source_json.as_bytes())
            && p.capture_id == string(identity, "captureId")?
            && p.source_digest == string(identity, "sourceDigest")?
            && p.agent == string(identity, "agent")?
            && p.policy_digest == string(identity, "policyDigest")?,
    )?;
    require(receipt.get("payload") == Some(&serde_json::to_value(&native.payload)?))?;
    let provenance = json!({"captureId":p.capture_id,"sourceDigest":p.source_digest,"agent":p.agent,"usage":p.usage,"pointer":p.pointer,"requestedUri":expanded.get("uri").cloned().unwrap_or(Value::Null),"mediaType":p.media_type,"sha256":p.sha256,"policyDigest":p.policy_digest});
    require(receipt.get("provenance") == Some(&provenance))?;
    let bytes = match &native.payload {
        ContentPayload::Text { text } => text.as_bytes().to_vec(),
        ContentPayload::Json { json } => {
            argentic_core::durable_json::validate(json)?;
            json.as_bytes().to_vec()
        }
        ContentPayload::Media { base64 } => base64::engine::general_purpose::STANDARD
            .decode(base64)
            .map_err(|_| StoreError030::Authority)?,
    };
    require(p.sha256 == sha(&bytes) && p.size_bytes == bytes.len().to_string())
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;

mod human;
pub(crate) use human::received_prompt_tx;
pub(crate) use human::verify_human_compose_source_tx;

mod failure;
use failure::verify_join_source;
pub(crate) use failure::{verify_join_error_source_tx, verify_native_failure_source_tx};
