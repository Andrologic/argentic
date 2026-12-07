//! SQL facts for the shared native human/clock verifier.
use super::*;
use crate::persistence::{dto::EngineFailure, human_clock_verify030 as verifier};
use verifier::{
    duration, validate_projection, verify_existing, Request, Submission, VerificationError, Work,
};

impl From<VerificationError> for EngineFailure {
    fn from(error: VerificationError) -> Self {
        match error {
            VerificationError::Correlation { pointer, message } => {
                failure("CORRELATION", pointer, message)
            }
            VerificationError::Json(error) => error.into(),
        }
    }
}

pub(super) fn ms(raw: &str) -> Result<u64> {
    verifier::ms(raw).map_err(Into::into)
}
fn strip_reason(mut value: Value) -> Value {
    if let Some(object) = value.as_object_mut() {
        object.remove("reason");
    }
    value
}

async fn facts(
    broker: &HumanBroker030,
    db: &mut SqliteConnection,
    event: Option<&Value>,
) -> Result<(Vec<Work>, Vec<Request>, Vec<Submission>)> {
    let system = &broker.identity.system_start_id;
    let invocation = &broker.identity.flow_invocation_id;
    let touched = event.map(verifier::touched_requests);
    let rows = sqlx::query(
        "WITH selected(request_id) AS (
            SELECT request_id FROM engine_flow030_human_requests
            WHERE system_id=?1 AND invocation_id=?2 AND (resolution_json IS NULL OR delivery != 'acknowledged')
            UNION SELECT request_id FROM engine_flow030_human_requests
            WHERE ?3 IS NULL AND system_id=?1 AND invocation_id=?2
            UNION SELECT value FROM json_each(?3)
         )
         SELECT r.*,p.resolution_json AS proof_json,e.output_json IS NOT NULL AS proof_committed
         FROM selected JOIN engine_flow030_human_requests r USING(request_id)
         LEFT JOIN engine_flow030_human_resolution_proofs p USING(system_id,invocation_id,request_id)
         LEFT JOIN engine_flow030_clock_events e ON e.system_id=p.system_id AND e.invocation_id=p.invocation_id AND e.event_id=p.event_id
         WHERE r.system_id=?1 AND r.invocation_id=?2 ORDER BY r.rowid",
    )
    .bind(system).bind(invocation).bind(touched.as_ref().map(serde_json::to_string).transpose()?)
    .fetch_all(&mut *db).await?;
    let mut requests = rows
        .iter()
        .map(|r| {
            Ok(Request {
                id: r.try_get("request_id")?,
                kind: r.try_get("kind")?,
                works: serde_json::from_str(r.try_get("work_ids_json")?)?,
                opened: ms(r.try_get("opened_ms")?)?,
                duration: None,
                resolution: r
                    .try_get::<Option<String>, _>("resolution_json")?
                    .map(|s| serde_json::from_str(&s).map(strip_reason))
                    .transpose()?,
                acknowledged: r.try_get::<&str, _>("delivery")? == "acknowledged",
                proven: r.try_get::<Option<String>, _>("resolution_json")?.is_some()
                    && r.try_get::<Option<String>, _>("proof_json")?
                        == r.try_get::<Option<String>, _>("resolution_json")?
                    && r.try_get::<bool, _>("proof_committed")?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let work_ids = event.map(|_| requests.iter().flat_map(|r| &r.works).collect::<Vec<_>>());
    let works = sqlx::query(
        "WITH selected(activation_id) AS (
            SELECT activation_id FROM engine_flow030_clock_works
            WHERE system_id=?1 AND invocation_id=?2 AND retired=0 AND kind!='approval'
            UNION SELECT activation_id FROM engine_flow030_clock_works
            WHERE ?3 IS NULL AND system_id=?1 AND invocation_id=?2
            UNION SELECT value FROM json_each(?3)
         )
         SELECT w.* FROM selected JOIN engine_flow030_clock_works w USING(activation_id)
         WHERE w.system_id=?1 AND w.invocation_id=?2 ORDER BY w.rowid",
    )
    .bind(system)
    .bind(invocation)
    .bind(work_ids.as_ref().map(serde_json::to_string).transpose()?)
    .fetch_all(&mut *db)
    .await?;
    let works = works
        .iter()
        .map(|r| {
            Ok(Work {
                id: r.try_get("activation_id")?,
                kind: r.try_get("kind")?,
                start: ms(r.try_get("admitted_ms")?)?,
                timeout: r.try_get("timeout_json")?,
                answer_timeout: r.try_get("answer_timeout_json")?,
                snapshot: serde_json::from_str(r.try_get("snapshot_json")?)?,
                retired: r.try_get::<i64, _>("retired")? != 0,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    for request in &mut requests {
        request.duration = duration(request, &works)?;
    }
    let rows = if event.is_some() {
        let ids = requests
            .iter()
            .map(|request| &request.id)
            .collect::<Vec<_>>();
        sqlx::query("SELECT s.* FROM json_each(?) j JOIN engine_flow030_human_submissions s ON s.request_id=j.value WHERE s.system_id=? AND s.invocation_id=? ORDER BY s.rowid")
            .bind(serde_json::to_string(&ids)?).bind(system).bind(invocation).fetch_all(&mut *db).await?
    } else {
        sqlx::query("SELECT * FROM engine_flow030_human_submissions WHERE system_id=? AND invocation_id=? ORDER BY rowid")
            .bind(system).bind(invocation).fetch_all(&mut *db).await?
    };
    let submissions = rows
        .iter()
        .map(|r| {
            Ok(Submission {
                id: r.try_get("receipt_id")?,
                request: r.try_get("request_id")?,
                received: ms(r.try_get("received_ms")?)?,
                answer: serde_json::from_str(r.try_get("answer_json")?)?,
                accepted: r.try_get("accepted")?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((works, requests, submissions))
}

pub(super) async fn validate_stored(
    broker: &HumanBroker030,
    db: &mut SqliteConnection,
    request_id: &str,
) -> Result<()> {
    let (_, requests, submissions) =
        facts(broker, db, Some(&json!({"requestId":request_id}))).await?;
    let request = requests
        .iter()
        .find(|r| r.id == request_id)
        .ok_or_else(|| failure("CORRELATION", "human", "Native request absent"))?;
    require(request.resolution.is_some(), "Native resolution absent")?;
    verify_existing(request, &submissions).map_err(Into::into)
}

/// Validate ALL authorities and their metadata before the caller writes any of
/// them. The pure journal's byte correlation alone grants no decision.
pub(super) async fn validate(
    broker: &HumanBroker030,
    db: &mut SqliteConnection,
    envelope: &Value,
    receipt: &Value,
    compact: bool,
) -> Result<()> {
    let row = broker.clock_row(db).await?;
    let previous = ms(row.try_get("observed_ms")?)?;
    let (works, requests, submissions) =
        facts(broker, db, compact.then_some(&envelope["event"])).await?;
    validate_projection(
        works,
        requests,
        submissions,
        previous,
        envelope,
        receipt,
        compact,
    )
    .map_err(Into::into)
}

/// Reuse the deadline verifier's bounded exact-integer conversion for display.
pub(crate) fn machine_remaining_ms030(raw: &str, elapsed: u64) -> Result<Option<String>> {
    Ok(verifier::bounded(raw, u64::MAX as u128)?
        .map(|limit| limit.saturating_sub(elapsed as u128).to_string()))
}
