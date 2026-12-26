//! Read the retained flow tables, including after host interruption. No replay.
use crate::persistence::{dto::EngineSourceRevision, failure, public030::*, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{sqlite::SqliteRow, Connection, Row, SqliteConnection, SqlitePool};
use std::collections::{BTreeMap, BTreeSet};

const CONTENT_UNAVAILABLE: &str = "Content unavailable";
const PAGE_SIZE: u32 = 64;

async fn inventory_version(
    db: &mut SqliteConnection,
    system: &str,
    invocation: &str,
) -> Result<(i64, String)> {
    if crate::sqlite::has_human_observation(db).await? {
        let version: Option<(i64, i64)> = sqlx::query_as(
            "SELECT request_count,revision FROM engine_human_observation
             WHERE system_id=? AND invocation_id=?",
        )
        .bind(system)
        .bind(invocation)
        .fetch_optional(db)
        .await?;
        let (count, revision) = version.unwrap_or_default();
        return Ok((count, format!("indexed:{revision}")));
    }
    // Raw-pool embedders can still read older engine tables without DDL
    // privileges. Read version metadata without reconstructing any items.
    let (count, requests, submissions): (i64, String, String) = sqlx::query_as(
        "SELECT count(*),
            json_group_array(json_array(rowid,revision,delivery) ORDER BY rowid),
            (SELECT json_group_array(json_array(rowid,accepted) ORDER BY rowid)
             FROM engine_flow030_human_submissions WHERE system_id=?1 AND invocation_id=?2)
         FROM engine_flow030_human_requests WHERE system_id=?1 AND invocation_id=?2",
    )
    .bind(system)
    .bind(invocation)
    .fetch_one(db)
    .await?;
    Ok((count, format!("{requests}:{submissions}")))
}

pub(crate) async fn read(
    host: &crate::engine::host::HostState,
    pool: &SqlitePool,
    scope: HumanScope030,
    continuation: Option<HumanContinuation030>,
) -> Result<HumanPage030> {
    let mut db = pool.acquire().await?;
    read_on(host, &mut db, scope, continuation).await
}

// This filter is also used to count candidates across runs. Keep the
// request alias and the predicate identical in both reads. A submission
// awaiting arbitration already takes the request out of the inbox.
macro_rules! pending_filter {
    () => {
        "r.resolution_json IS NULL AND r.delivery='pending' AND NOT EXISTS(
             SELECT 1 FROM engine_flow030_human_submissions submitted
             WHERE submitted.system_id=r.system_id AND submitted.invocation_id=r.invocation_id
               AND submitted.request_id=r.request_id)"
    };
}
pub(crate) use pending_filter;

// Materialize only the selected keys before checking tickets and evidence.
// Older hosts could record a rejected submission after accepting a different
// answer. Prefer the accepted one, then the newest pending one.
macro_rules! requests {
    ($selection:expr, $order:literal) => {
        concat!(
         "WITH page AS MATERIALIZED (",
         $selection,
         ")
         SELECT r.rowid AS request_rowid,r.request_id,r.kind,r.payload_json,r.work_ids_json,
            r.resolution_json,r.delivery,r.deadline_json,r.revision,r.opened_ms,",
            super::tickets::open_proof!(), ",
            s.receipt_id,s.received_ms,s.origin,s.answer_json,s.accepted,
            CASE WHEN r.kind='question' AND r.delivery='reserved' THEN EXISTS(
                SELECT 1 FROM engine_flow030_clock_events e
                WHERE e.system_id=r.system_id AND e.invocation_id=r.invocation_id
                    AND e.output_json IS NOT NULL
                    AND json_extract(e.ticket_json ->> '$.eventJson', '$.event.kind')='withdrawQuestion'
                    AND json_extract(e.ticket_json ->> '$.eventJson', '$.event.requestId')=r.request_id
            ) ELSE 0 END AS abandoned
         FROM page JOIN engine_flow030_human_requests r ON r.rowid=page.rowid
         LEFT JOIN engine_flow030_human_submissions s ON s.rowid=(
             SELECT rowid FROM engine_flow030_human_submissions
             WHERE system_id=r.system_id AND invocation_id=r.invocation_id
                AND request_id=r.request_id ORDER BY (accepted IS 1) DESC,rowid DESC LIMIT 1
         )
         ORDER BY ", $order)
    };
}

const PAGE: &str = requests!(
    "SELECT rowid FROM engine_flow030_human_requests
            WHERE system_id=?1 AND invocation_id=?2 AND rowid>=?3
                AND (?4 IS NULL OR rowid<>?4)
            ORDER BY rowid LIMIT ?5",
    "r.rowid"
);

const PENDING: &str = requests!(
    concat!(
        "SELECT r.rowid FROM engine_flow030_human_requests r
         INDEXED BY engine_flow030_live_clock_requests_v1
         WHERE r.system_id=?1 AND r.invocation_id=?2 AND ",
        pending_filter!(),
        " ORDER BY r.request_id LIMIT ?3 OFFSET ?4"
    ),
    "r.request_id"
);

// A reservation can remove an invitation before its clock receipt
// arrives. A quorum can stop just one visit without stopping the run.
// Bind both facts to the scoped and cross-run cursors, without including
// unrelated clock ticks or the entire flow revision.
macro_rules! closing_facts {
    () => {
        "(SELECT json_group_object(a.value ->> '$.id', coalesce(w.retired,0))
          FROM json_each(f.state_json, '$.activations') a
          LEFT JOIN engine_flow030_clock_works w ON w.system_id=f.system_id
            AND w.invocation_id=f.invocation_id AND w.activation_id=a.value ->> '$.id'
          WHERE a.value ->> '$.stopEffectId' IS NOT NULL AND a.value ->> '$.result' IS NULL
         ) AS stopped_works,
         (SELECT e.ticket_json ->> '$.eventJson' FROM engine_flow030_clock_events e
          WHERE e.system_id=f.system_id AND e.invocation_id=f.invocation_id AND e.output_json IS NULL
            AND (json_extract(e.ticket_json ->> '$.eventJson', '$.event.kind') IN ('withdrawAsk','withdrawQuestion')
              OR (json_extract(e.ticket_json ->> '$.eventJson', '$.event.kind')='operatorHold'
                AND json_array_length(e.ticket_json ->> '$.eventJson', '$.event.cancelAsks')>0))
         ) AS withdrawing"
    };
}
pub(crate) use closing_facts;

#[derive(serde::Serialize)]
pub(crate) struct Closures {
    stopped: BTreeMap<String, i64>,
    withdrawing: Option<Value>,
}

impl Closures {
    pub(crate) fn read(row: &SqliteRow) -> Result<Self> {
        Ok(Self {
            stopped: serde_json::from_str(row.try_get("stopped_works")?)?,
            withdrawing: row
                .try_get::<Option<&str>, _>("withdrawing")?
                .map(argentic_core::durable_json::value)
                .transpose()?,
        })
    }

    fn pending(&self, id: &str, kind: &str, works: &[String]) -> bool {
        let Some(ticket) = &self.withdrawing else {
            return false;
        };
        let event = &ticket["event"];
        match (event["kind"].as_str(), kind) {
            (Some("withdrawAsk"), "ask") | (Some("withdrawQuestion"), "question") => {
                event["requestId"] == id && works.len() == 1 && event["workId"] == works[0]
            }
            (Some("operatorHold"), "ask") => {
                event["cancelAsks"]
                    .as_array()
                    .is_some_and(|ids| ids.iter().any(|key| key == id))
                    && event["held"]
                        .as_array()
                        .is_some_and(|held| works.iter().any(|w| held.iter().any(|h| h == w)))
            }
            _ => false,
        }
    }
}

struct Observation {
    snapshot: String,
    invocation: String,
    interrupted: bool,
    stopping: bool,
    ended: bool,
    observed: Option<String>,
    clock_revision: Option<String>,
    physical: BTreeSet<String>,
    closures: Closures,
}

async fn observe(
    host: &crate::engine::host::HostState,
    db: &mut SqliteConnection,
    scope: &HumanScope030,
) -> Result<Observation> {
    let system = &scope.system_start_id;
    let row = sqlx::query(concat!(
        "SELECT f.source_json,f.snapshot_id,f.invocation_id,
            f.state_json ->> '$.stopping' AS stopping,
            f.state_json ->> '$.verdict' AS verdict,
            EXISTS(SELECT 1 FROM engine_flow030_interruptions i WHERE i.system_id=f.system_id) AS interrupted,
            EXISTS(SELECT 1 FROM engine_flow030_owners o WHERE o.system_id=f.system_id AND o.status='revoked') AS revoked,
            c.revision AS clock_revision,c.observed_ms,",
         closing_facts!(),
        " FROM engine_start030_requests s JOIN engine_flow030_runs f USING(system_id,invocation_id)
         LEFT JOIN engine_flow030_clock c USING(system_id,invocation_id) WHERE s.system_id=?"
    ))
    .bind(system)
    .fetch_optional(&mut *db)
    .await?
    .ok_or_else(|| failure("NOT_FOUND", "scope", "Flow capture not found"))?;
    let source: EngineSourceRevision = serde_json::from_str(row.try_get("source_json")?)?;
    if source != scope.source {
        return Err(failure("CORRELATION", "scope", "Human scope differs"));
    }
    let snapshot: String = row.try_get("snapshot_id")?;
    let invocation: String = row.try_get("invocation_id")?;
    let interrupted: bool = row.try_get("interrupted")?;
    let stopping: bool = row.try_get("stopping")?;
    let ended = row.try_get::<Option<String>, _>("verdict")?.is_some();
    let observed: Option<String> = row.try_get("observed_ms")?;
    let clock_revision: Option<String> = row.try_get("clock_revision")?;
    let termination_uncertain = interrupted
        || (!ended
            && (row.try_get::<bool, _>("revoked")?
                || host
                    .flow030()
                    .supervisor_registry()
                    .mcp_termination_uncertain(system)));
    let physical = if termination_uncertain {
        sqlx::query_scalar(
            "SELECT a.value ->> '$.id' FROM engine_flow030_runs r,
                    json_each(r.state_json, '$.activations') a
             WHERE r.system_id=? AND r.invocation_id=? AND a.value ->> '$.physical'=1",
        )
        .bind(system)
        .bind(&invocation)
        .fetch_all(&mut *db)
        .await?
        .into_iter()
        .collect::<BTreeSet<String>>()
    } else {
        BTreeSet::new()
    };
    Ok(Observation {
        closures: Closures::read(&row)?,
        snapshot,
        invocation,
        interrupted,
        stopping,
        ended,
        observed,
        clock_revision,
        physical,
    })
}

/// Read a window of inbox candidates in the caller's transaction. The
/// window precedes proof checks so withheld entries keep their positions.
pub(crate) async fn pending_on(
    host: &crate::engine::host::HostState,
    db: &mut SqliteConnection,
    scope: HumanScope030,
    offset: i64,
    limit: u32,
) -> Result<Vec<PublicHumanRequest030>> {
    let observation = observe(host, db, &scope).await?;
    let rows = sqlx::query(PENDING)
        .bind(&scope.system_start_id)
        .bind(&observation.invocation)
        .bind(limit)
        .bind(offset)
        .fetch_all(&mut *db)
        .await?;
    project(db, &scope, observation, rows).await
}

/// Keep human decisions on the same connection as the observation cursor.
pub(crate) async fn read_on(
    host: &crate::engine::host::HostState,
    db: &mut SqliteConnection,
    scope: HumanScope030,
    continuation: Option<HumanContinuation030>,
) -> Result<HumanPage030> {
    let mut tx = db.begin().await?;
    let observation = observe(host, &mut tx, &scope).await?;
    let Observation {
        snapshot,
        invocation,
        interrupted,
        stopping,
        ended,
        observed,
        clock_revision,
        physical,
        closures,
    } = &observation;
    let system = &scope.system_start_id;
    let (total, version) = inventory_version(&mut tx, system, invocation).await?;
    #[cfg(test)]
    host.flow030().operator_test_yield("humans.inventory").await;
    let mut facts = serde_json::to_vec(&(
        snapshot,
        clock_revision,
        observed,
        interrupted,
        stopping,
        ended,
        physical,
        version,
    ))?;
    if !closures.stopped.is_empty() || closures.withdrawing.is_some() {
        serde_json::to_writer(&mut facts, closures)?;
    }
    let cursor = format!("{:x}", Sha256::digest(&facts));
    let cursor_digest = |offset: u32, rowid: i64| {
        let digest = Sha256::new()
            .chain_update(&facts)
            .chain_update(offset.to_be_bytes())
            .chain_update(rowid.to_be_bytes())
            .finalize();
        format!("{digest:x}")
    };
    let stale = || failure("CONFLICT", "continuation", "Human projection changed");
    let (offset, after) = if let Some(next) = continuation {
        let (digest, rowid) = next.cursor.split_once(':').ok_or_else(stale)?;
        let rowid = rowid.parse::<i64>().map_err(|_| stale())?;
        if next.scope != scope
            || i64::from(next.offset) > total
            || digest != cursor_digest(next.offset, rowid)
        {
            return Err(stale());
        }
        (next.offset, Some(rowid))
    } else {
        (0, None)
    };
    let rows = sqlx::query(PAGE)
        .bind(system)
        .bind(invocation)
        .bind(after.unwrap_or(i64::MIN))
        .bind(after)
        .bind(PAGE_SIZE)
        .fetch_all(&mut *tx)
        .await?;
    let next_page = if i64::from(offset) + (rows.len() as i64) < total {
        let rowid: i64 = rows.last().ok_or_else(stale)?.try_get("request_rowid")?;
        let offset = offset.checked_add(PAGE_SIZE).ok_or_else(|| {
            failure(
                "INPUT_LIMIT",
                "continuation",
                "Human projection is too large",
            )
        })?;
        Some(HumanContinuation030 {
            scope: scope.clone(),
            cursor: format!("{}:{rowid}", cursor_digest(offset, rowid)),
            offset,
        })
    } else {
        None
    };
    let requests = project(&mut tx, &scope, observation, rows).await?;
    tx.commit().await?;
    Ok(HumanPage030 {
        scope,
        cursor,
        total: total.to_string(),
        requests,
        next_page,
    })
}

fn work_clocks(clocks: Vec<super::tickets::ClockWork>, work_ids: &[String]) -> Option<Vec<Value>> {
    let mut works = Vec::with_capacity(clocks.len());
    for (work, clock) in work_ids.iter().zip(clocks) {
        let snapshot = argentic_core::durable_json::value(&clock.snapshot).ok()?;
        let elapsed = match snapshot.as_object()?.get("elapsedMachineMs") {
            Some(value) => value.as_str()?,
            None => "0",
        };
        let remaining = match clock.timeout.as_deref() {
            Some(timeout) => super::machine_remaining_ms030(timeout, elapsed.parse().ok()?).ok()?,
            None => None,
        };
        works.push(json!({
            "workId":work, "machineElapsedMs":elapsed, "machineRemainingMs":remaining,
            "machinePaused":snapshot["operatorHeld"] == true
                || snapshot["openHumanRequests"].as_array().is_some_and(|a| !a.is_empty())
        }));
    }
    Some(works)
}

async fn project(
    db: &mut SqliteConnection,
    scope: &HumanScope030,
    observation: Observation,
    rows: Vec<SqliteRow>,
) -> Result<Vec<PublicHumanRequest030>> {
    let Observation {
        snapshot,
        invocation,
        interrupted,
        stopping,
        ended,
        observed,
        physical,
        closures,
        ..
    } = observation;
    let approvals =
        super::presentation::for_page(db, &scope.system_start_id, &invocation, &rows).await?;
    let mut requests = Vec::new();
    for row in rows {
        let id: String = row.try_get("request_id")?;
        let kind: &str = row.try_get("kind")?;
        let parsed = argentic_core::durable_json::value(row.try_get("payload_json")?)
            .ok()
            .filter(|_| kind != "approval" || approvals.contains(&id));
        let readable = parsed.is_some();
        let payload = parsed
            .unwrap_or_else(|| {
                // Keep the request visible without inviting a decision on
                // mismatched content or a legacy payload too deep to read.
                tracing::warn!(request_id = %id, "Unreadable human request payload");
                json!({"title":CONTENT_UNAVAILABLE,"description":"The stored request content cannot be read.",
                    "message":null,"choices":[],"plan":CONTENT_UNAVAILABLE,"question":CONTENT_UNAVAILABLE})
            });
        // A broken visit must not hide another actionable request on the page.
        // An empty list cannot authorize an answer.
        let work_ids: Vec<String> =
            serde_json::from_str(row.try_get("work_ids_json")?).unwrap_or_default();
        let unresolved = row.try_get::<Option<&str>, _>("resolution_json")?.is_none();
        let redacted_choice = kind == "approval"
            && unresolved
            && row.try_get::<Option<&str>, _>("receipt_id")?.is_none();
        let valid_revision = !unresolved
            || (row.try_get::<&str, _>("revision")? == "0"
                && row.try_get::<&str, _>("delivery")? == "pending");
        let deadline = argentic_core::durable_json::value(row.try_get("deadline_json")?).ok();
        // Retiring a stopped agent removes the last work from an open
        // binary request. The immutable opening and the retired clock
        // distinguish this case from a missing or misattributed work.
        let retired = unresolved
            && matches!(kind, "ask" | "plan")
            && row.try_get::<&str, _>("work_ids_json")? == "[]"
            && deadline.as_ref()
                == Some(
                    &json!({"openedAtMs":row.try_get::<&str,_>("opened_ms")?,"timeoutMs":null}),
                )
            && super::tickets::opened_work(&row, kind)?
                .is_some_and(|work| closures.stopped.get(&work) == Some(&1));
        let clocks = match deadline {
            _ if unresolved && closures.pending(&id, kind, &work_ids) => None,
            _ if !valid_revision || (!readable && !redacted_choice) => None,
            Some(d) if retired => Some((d, Vec::new())),
            _ if work_ids.is_empty() => None,
            // A flow choice has no machine clock of its own.
            Some(d) if kind == "approval" => Some((d, Vec::new())),
            Some(d) => super::tickets::open_clocks(&row, kind, &work_ids, &d)?
                .and_then(|clocks| work_clocks(clocks, &work_ids))
                .map(|works| (d, works)),
            None => None,
        };
        let Some((deadline, works)) = clocks else {
            // Keep the place on the page without exposing an unverified
            // invitation to act or a decision that cannot be attributed.
            requests.push(PublicHumanRequest030 {
                id,
                revision: row.try_get("revision")?,
                status: "unavailable".into(),
                work_ids,
                content: match kind {
                    "approval" => HumanContent030::Approval {
                        message: "null".into(),
                        title: CONTENT_UNAVAILABLE.into(),
                        description: "The decision cannot be verified.".into(),
                        choices: Vec::new(),
                    },
                    "plan" => HumanContent030::Plan {
                        plan: CONTENT_UNAVAILABLE.into(),
                    },
                    _ => HumanContent030::Question {
                        question: CONTENT_UNAVAILABLE.into(),
                        expected_response: String::new(),
                    },
                },
                flow_json: None,
            });
            continue;
        };
        let resolution: Option<Value> = row
            .try_get::<Option<String>, _>("resolution_json")?
            .map(|s| argentic_core::durable_json::value(&s))
            .transpose()?;
        let receipt_id: Option<&str> = row.try_get("receipt_id")?;
        let human_answer = receipt_id
            .map(|_| -> Result<Value> {
                let origin = if row.try_get::<&str, _>("origin")? == "person" {
                    "person"
                } else {
                    "syntheticPerson"
                };
                Ok(json!({
                    "answer": argentic_core::durable_json::value(row.try_get("answer_json")?)?,
                    "origin": origin,
                    "receivedAtMs": row.try_get::<&str, _>("received_ms")?,
                }))
            })
            .transpose()?;
        let content = match kind {
            "approval" => {
                json!({"kind":"flowChoice","title":payload["title"].as_str().or_else(||payload["step"].as_array().and_then(|s|s.last()).and_then(Value::as_str)).unwrap_or(""),"description":payload["description"].as_str().unwrap_or(""),"messageJson":payload["message"].to_string(),"choices":payload["choices"]})
            }
            "ask" => {
                json!({"kind":"actionApproval","title":payload["title"].as_str().unwrap_or(""),"actionJson":payload.to_string()})
            }
            "plan" => json!({"kind":"plan","plan":payload["text"].as_str()
                .or_else(|| payload["plan"].as_str()).unwrap_or("")}),
            "question" => {
                let contract = json!({"kind":"available","value":{"schemaJson":payload["schema"].to_string(),"protocol":"mcp"}});
                json!({"kind":"question","question":payload["question"].as_str().unwrap_or(""),"expectedResponse":payload["expectedResponse"].as_str().unwrap_or(""),"answerContract":contract})
            }
            _ => return Err(failure("CORRELATION", "human", "Unknown request kind")),
        };
        let mut status = json!({"kind":"open"});
        if retired
            || (unresolved
                || (kind == "approval" && row.try_get::<&str, _>("delivery")? == "pending"))
                && work_ids.iter().any(|id| closures.stopped.contains_key(id))
        {
            status = json!({"kind":"cancelled","resolution":{
                "receiptId":format!("human:{id}:closed"), "resolvedAtMs":observed,
                "accepted":false,"reason":if stopping {"stop"} else {"workEnded"},"answer":null
            }});
        } else if let Some(resolution) = resolution {
            let expired = resolution["expired"] == true;
            let accepted: Option<i64> = row.try_get("accepted")?;
            let receipt = receipt_id
                .filter(|_| accepted == Some(1))
                .map(str::to_owned)
                .unwrap_or_else(|| format!("human:{id}:timeout"));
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
                && (work_ids.iter().any(|id| physical.contains(id))
                    || row.try_get::<bool, _>("abandoned")?)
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
        } else if interrupted
            || stopping
            || ended
            || (kind == "question"
                && payload["providerAttemptId"].is_string()
                && work_ids.iter().any(|id| physical.contains(id)))
        {
            status = json!({"kind":"cancelled","resolution":{"receiptId":format!("human:{id}:closed"),"resolvedAtMs":observed,"accepted":false,"reason":if interrupted {"revocation"} else if stopping {"stop"} else {"workEnded"},"answer":null}});
        } else if let (Some(receipt), Some(answer)) = (receipt_id, &human_answer) {
            status = json!({"kind":"submitted","receiptId":receipt,"answer":answer});
        }
        let clock_fact = observed.as_ref().filter(|_|kind != "approval" || readable).map(|at|json!({"kind":"available","value":{"openedAtMs":deadline["openedAtMs"],"observedAtMs":at,"timeoutMs":deadline["timeoutMs"],"works":works}})).unwrap_or(json!({"kind":"unavailable","gap":"human-clock-observation"}));
        let occurrences: Vec<Value> = work_ids.iter().map(|work|json!({"workId":work,"activation":{"kind":"available","scope":{"systemStartId":scope.system_start_id,"source":scope.source,"snapshotId":snapshot},"activationId":work}})).collect();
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
    Ok(requests)
}

#[cfg(test)]
mod pending_tests;

#[cfg(test)]
mod tests {
    use crate::engine::human::machine_remaining_ms030;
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
