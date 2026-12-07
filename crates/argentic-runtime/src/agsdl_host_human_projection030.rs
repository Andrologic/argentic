//! Read the retained flow tables, including after host interruption. No replay.
use crate::persistence::{
    failure, flow030::FlowState030, public030::*, start030::StartCapture030, Result,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqlitePool};

const CONTENT_UNAVAILABLE: &str = "Content unavailable";

pub(crate) async fn read(
    host: &crate::agsdl_host::HostState,
    pool: &SqlitePool,
    scope: HumanScope030,
    continuation: Option<HumanContinuation030>,
) -> Result<HumanPage030> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query("SELECT c.capture_json,r.state_json,i.interrupted_at,
        EXISTS(SELECT 1 FROM engine_flow030_owners o WHERE o.system_id=r.system_id AND o.status='revoked') AS revoked FROM engine_start030_requests c JOIN engine_flow030_runs r USING(system_id,invocation_id) LEFT JOIN engine_flow030_interruptions i USING(system_id) WHERE c.system_id=?")
        .bind(&scope.system_start_id).fetch_optional(&mut *tx).await?
        .ok_or_else(|| failure("NOT_FOUND", "scope", "Flow capture not found"))?;
    let capture: StartCapture030 = serde_json::from_str(row.try_get("capture_json")?)?;
    if capture.source != scope.source {
        return Err(failure("CORRELATION", "scope", "Human scope differs"));
    }
    let state: FlowState030 = serde_json::from_str(row.try_get("state_json")?)?;
    let interrupted = row
        .try_get::<Option<String>, _>("interrupted_at")?
        .is_some();
    let termination_uncertain = interrupted
        || (state.verdict.is_none()
            && (row.try_get::<bool, _>("revoked")?
                || host
                    .flow030()
                    .supervisor_registry()
                    .mcp_termination_uncertain(&scope.system_start_id)));
    let clock = sqlx::query("SELECT revision,receipt_json,observed_ms FROM engine_flow030_clock WHERE system_id=? AND invocation_id=?")
        .bind(&scope.system_start_id).bind(&capture.identity.flow_invocation_id).fetch_optional(&mut *tx).await?;
    let observed: Option<String> = clock
        .as_ref()
        .map(|c| c.try_get("observed_ms"))
        .transpose()?;
    let rows = sqlx::query("SELECT * FROM engine_flow030_human_requests WHERE system_id=? AND invocation_id=? ORDER BY rowid")
        .bind(&scope.system_start_id).bind(&capture.identity.flow_invocation_id).fetch_all(&mut *tx).await?;
    let mut requests = Vec::new();
    for row in rows {
        let id: String = row.try_get("request_id")?;
        let kind: &str = row.try_get("kind")?;
        let parsed = argentic_core::durable_json::value(row.try_get("payload_json")?);
        let readable = parsed.is_ok();
        let payload = parsed
            .unwrap_or_else(|_| {
                // A legacy request can exceed the parser's depth limit. Keep
                // it visible, with its state and deadline, without content.
                tracing::warn!(request_id = %id, "Unreadable human request payload");
                json!({"title":CONTENT_UNAVAILABLE,"description":"The stored request content cannot be read.",
                    "message":null,"choices":[],"plan":CONTENT_UNAVAILABLE,"question":CONTENT_UNAVAILABLE})
            });
        let work_ids: Vec<String> = serde_json::from_str(row.try_get("work_ids_json")?)?;
        let resolution: Option<Value> = row
            .try_get::<Option<String>, _>("resolution_json")?
            .map(|s| argentic_core::durable_json::value(&s))
            .transpose()?;
        let submission = sqlx::query("SELECT receipt_id,received_ms,origin,answer_json,accepted FROM engine_flow030_human_submissions WHERE system_id=? AND invocation_id=? AND request_id=? ORDER BY rowid DESC LIMIT 1")
            .bind(&scope.system_start_id).bind(&capture.identity.flow_invocation_id).bind(&id).fetch_optional(&mut *tx).await?;
        let human_answer = submission.as_ref().map(|s| -> Result<Value> { Ok(json!({"answer":argentic_core::durable_json::value(s.try_get("answer_json")?)?,"origin":if s.try_get::<&str,_>("origin")?=="person" {"person"} else {"syntheticPerson"},"receivedAtMs":s.try_get::<String,_>("received_ms")?})) }).transpose()?;
        let content = match kind {
            "approval" => {
                json!({"kind":"flowChoice","title":payload["title"].as_str().or_else(||payload["step"].as_array().and_then(|s|s.last()).and_then(Value::as_str)).unwrap_or(""),"description":payload["description"].as_str().unwrap_or(""),"messageJson":payload["message"].to_string(),"choices":payload["choices"]})
            }
            "ask" => {
                json!({"kind":"actionApproval","title":payload["title"].as_str().unwrap_or(""),"actionJson":payload.to_string()})
            }
            "plan" => json!({"kind":"plan","plan":payload["plan"].as_str().unwrap_or("")}),
            "question" => {
                // An unreadable stored question cannot be answered: the broker
                // parses the same payload again and would refuse the reply.
                let contract = if readable {
                    json!({"kind":"available","value":{"schemaJson":payload["schema"].to_string(),"protocol":"mcp"}})
                } else {
                    json!({"kind":"unavailable","gap":"human-request-content"})
                };
                json!({"kind":"question","question":payload["question"].as_str().unwrap_or(""),"expectedResponse":payload["expectedResponse"].as_str().unwrap_or(""),"answerContract":contract})
            }
            _ => return Err(failure("CORRELATION", "human", "Unknown request kind")),
        };
        let mut status = json!({"kind":"open"});
        if let Some(resolution) = resolution {
            let expired = resolution["expired"] == true;
            let receipt = match &submission {
                Some(s) if s.try_get::<Option<i64>, _>("accepted")? == Some(1) => {
                    s.try_get("receipt_id")?
                }
                _ => format!("human:{id}:timeout"),
            };
            let answer = if expired && kind != "approval" {
                json!({"answer":{"kind":"decision","decision":"no","comment":""},"origin":"automaticTimeout","receivedAtMs":resolution["resolvedAtMs"]})
            } else if expired {
                Value::Null
            } else {
                human_answer.clone().unwrap_or(Value::Null)
            };
            let reason = if expired {
                if kind == "approval" {
                    "approvalTimeout"
                } else {
                    "answerTimeout"
                }
            } else {
                "person"
            };
            let resolved = json!({"receiptId":receipt,"resolvedAtMs":resolution["resolvedAtMs"],"accepted":true,"reason":reason,"answer":answer});
            let delivery: &str = row.try_get("delivery")?;
            status = if resolution["operatorCancelled"] == true || resolution["withdrawn"] == true {
                json!({"kind":"cancelled","resolution":{"receiptId":format!("human:{id}:closed"),"resolvedAtMs":resolution["resolvedAtMs"],"accepted":false,"reason":"workEnded","answer":null}})
            } else if kind == "question"
                && delivery == "reserved"
                && termination_uncertain
                && state
                    .activations
                    .iter()
                    .any(|activation| activation.physical && work_ids.contains(&activation.id))
            {
                // The AgSDL run UI contract (Macro) names this state
                // `uncertain` after resolution.
                json!({"kind":"uncertain","receiptId":receipt,"phase":"afterResolution","resolution":resolved})
            } else if expired {
                json!({"kind":"expired","resolution":resolved})
            } else if delivery == "acknowledged" {
                json!({"kind":"consumed","receiptId":receipt,"resolutionReceiptId":id,"resolution":resolved})
            } else {
                json!({"kind":"resolved","receiptId":receipt,"resolution":resolved})
            };
        } else if interrupted || state.stopping || state.verdict.is_some() {
            status = json!({"kind":"cancelled","resolution":{"receiptId":format!("human:{id}:closed"),"resolvedAtMs":observed,"accepted":false,"reason":if interrupted {"revocation"} else if state.stopping {"stop"} else {"workEnded"},"answer":null}});
        } else if let (Some(submission), Some(answer)) = (&submission, &human_answer) {
            status = json!({"kind":"submitted","receiptId":submission.try_get::<String,_>("receipt_id")?,"answer":answer});
        }
        let deadline: Value = argentic_core::durable_json::value(row.try_get("deadline_json")?)?;
        let mut works = Vec::new();
        for work in &work_ids {
            // Waiting for a person is the approval itself, not machine work.
            if kind == "approval" {
                continue;
            }
            let row = sqlx::query("SELECT snapshot_json,timeout_json FROM engine_flow030_clock_works WHERE system_id=? AND invocation_id=? AND activation_id=?")
                .bind(&scope.system_start_id).bind(&capture.identity.flow_invocation_id).bind(work).fetch_one(&mut *tx).await?;
            let snapshot: Value =
                argentic_core::durable_json::value(row.try_get("snapshot_json")?)?;
            let elapsed = snapshot["elapsedMachineMs"].as_str().unwrap_or("0");
            let remaining = row
                .try_get::<Option<String>, _>("timeout_json")?
                .map(|raw| {
                    crate::agsdl_host_human030::machine_remaining_ms030(
                        &raw,
                        elapsed.parse().map_err(|_| {
                            failure("CORRELATION", "clock", "Invalid elapsed machine time")
                        })?,
                    )
                })
                .transpose()?
                .flatten();
            works.push(json!({"workId":work,"machineElapsedMs":elapsed,"machineRemainingMs":remaining,"machinePaused":snapshot["operatorHeld"] == true || snapshot["openHumanRequests"].as_array().is_some_and(|a|!a.is_empty())}));
        }
        let clock_fact = observed.as_ref().map(|at|json!({"kind":"available","value":{"openedAtMs":deadline["openedAtMs"],"observedAtMs":at,"timeoutMs":deadline["timeoutMs"],"works":works}})).unwrap_or(json!({"kind":"unavailable","gap":"human-clock-observation"}));
        let occurrences: Vec<Value> = work_ids.iter().map(|work|json!({"workId":work,"activation":{"kind":"available","scope":{"systemStartId":scope.system_start_id,"source":scope.source,"snapshotId":capture.identity.snapshot_id},"activationId":work}})).collect();
        let facts = json!({"scope":scope,"id":id,"revision":row.try_get::<String,_>("revision")?,"workIds":work_ids,"occurrences":occurrences,"content":content,"state":status,"clock":clock_fact});
        let legacy_content = match kind {
            "approval" => HumanContent030::Approval {
                message: payload["message"].to_string(),
                title: content["title"].as_str().unwrap_or("").into(),
                description: content["description"].as_str().unwrap_or("").into(),
                choices: serde_json::from_value(payload["choices"].clone())?,
            },
            "plan" => HumanContent030::Plan {
                plan: content["plan"].as_str().unwrap_or("").into(),
            },
            _ => HumanContent030::Question {
                question: content["question"].as_str().unwrap_or("").into(),
                expected_response: content["expectedResponse"].as_str().unwrap_or("").into(),
            },
        };
        requests.push(PublicHumanRequest030 {
            id,
            revision: row.try_get("revision")?,
            status: status["kind"].as_str().unwrap().into(),
            work_ids,
            content: legacy_content,
            flow_json: Some(facts.to_string()),
        });
    }
    let cursor = format!("{:x}", Sha256::digest(serde_json::to_vec(&requests)?));
    let offset = match continuation {
        Some(next) if next.scope == scope && next.cursor == cursor => next.offset as usize,
        None => 0,
        _ => {
            return Err(failure(
                "CONFLICT",
                "continuation",
                "Human projection changed",
            ))
        }
    };
    if offset > requests.len() {
        return Err(failure(
            "CONFLICT",
            "continuation",
            "Human offset exceeds projection",
        ));
    }
    let total = requests.len();
    let page = requests.into_iter().skip(offset).take(64).collect();
    let next_page = (offset + 64 < total).then(|| HumanContinuation030 {
        scope: scope.clone(),
        cursor: cursor.clone(),
        offset: (offset + 64) as u32,
    });
    tx.commit().await?;
    Ok(HumanPage030 {
        scope,
        cursor,
        total: total.to_string(),
        requests: page,
        next_page,
    })
}

#[cfg(test)]
mod tests {
    use crate::agsdl_host_human030::machine_remaining_ms030;
    #[test]
    fn machine_budget_display_preserves_exponent_notation_and_exact_integers() {
        assert_eq!(
            machine_remaining_ms030("1e3", 250).unwrap().as_deref(),
            Some("750")
        );
        assert_eq!(
            machine_remaining_ms030("1000.0", 1001).unwrap().as_deref(),
            Some("0")
        );
        assert_eq!(
            machine_remaining_ms030("9007199254740993", 1)
                .unwrap()
                .as_deref(),
            Some("9007199254740992")
        );
        assert!(machine_remaining_ms030("1e9999999999999999999999", 0)
            .unwrap()
            .is_none());
    }
}
