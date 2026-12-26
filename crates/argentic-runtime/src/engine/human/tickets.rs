//! The request must still be bound to the immutable ticket that opened
//! it, even when the owner exited before committing the clock output.
use super::{HumanAnswer030, Result};
use serde_json::{json, Value};
use sqlx::{sqlite::SqliteRow, Row};

// Keep this expression identical to human_event_request.sql. A request
// can have several tickets (opening, answer, acknowledgement). Require
// exactly one for the event being checked, including in older raw pools
// that do not yet have the optional index.
macro_rules! event {
    ($column:literal, $condition:literal) => {
        concat!(
            "(SELECT CASE count(*) WHEN 1 THEN CASE WHEN
                 (e.ticket_json ->> '$.eventId')=e.event_id AND
                 json_extract(e.ticket_json ->> '$.eventJson', '$.eventId')=e.event_id THEN ",
            $column,
            " END END
              FROM engine_flow030_clock_events e
              WHERE e.system_id=r.system_id AND e.invocation_id=r.invocation_id
                AND CAST(CASE WHEN json_valid(e.ticket_json ->> '$.eventJson')
                    THEN json_extract(e.ticket_json ->> '$.eventJson', '$.event.requestId')
                END AS TEXT)=r.request_id AND ",
            $condition,
            ")"
        )
    };
}
pub(super) use event;

// Binary decisions and MCP questions use an open ticket. A mutated
// approval row must never turn into an invitation to accept an action.
macro_rules! open_proof {
    () => {
        concat!(
            "CASE WHEN r.kind<>'approval' THEN ",
            $crate::engine::human::tickets::event!(
                "e.ticket_json ->> '$.eventJson'",
                "json_extract(e.ticket_json ->> '$.eventJson', '$.event.kind')='open'"
            ),
            " END AS open_event"
        )
    };
}
pub(super) use open_proof;

pub(super) fn matches_open(row: &SqliteRow, kind: &str, works: &[String]) -> Result<bool> {
    let Some(raw) = row.try_get::<Option<&str>, _>("open_event")? else {
        return Ok(false);
    };
    let envelope = argentic_core::durable_json::value(raw)?;
    let event = &envelope["event"];
    // Only protocol questions can acquire associations after opening.
    Ok(envelope["nowMs"] == row.try_get::<&str, _>("opened_ms")?
        && event["requestId"] == row.try_get::<&str, _>("request_id")?
        && event["requestKind"] == kind
        && event["reviewer"] == "person"
        && event["workIds"]
            .as_array()
            .is_some_and(|ids| ids.len() == 1 && ids[0].is_string())
        && !works.is_empty()
        && (kind == "question" || event["workIds"] == json!(works)))
}

macro_rules! answer_proof {
    () => {
        $crate::engine::human::tickets::event!(
            "json_object('input',e.ticket_json ->> '$.eventJson','decisions',
                CASE WHEN json_valid(e.output_json ->> '$.receiptJson') THEN
                  json_extract(e.output_json ->> '$.receiptJson', '$.nativeAnswers') END)",
            "json_extract(e.ticket_json ->> '$.eventJson', '$.event.nativeReceiptId')=s.receipt_id"
        )
    };
}
pub(super) use answer_proof;

pub(super) fn answer_event(request: &str, receipt: &str, answer: &HumanAnswer030) -> Value {
    match answer {
        HumanAnswer030::Approval { choice, comment } => {
            json!({"kind":"approvalAnswer","requestId":request,"nativeReceiptId":receipt,"choice":choice,"comment":comment})
        }
        HumanAnswer030::Decision { decision, comment } => {
            json!({"kind":"answer","requestId":request,"nativeReceiptId":receipt,"answer":{"decision":decision,"comment":comment}})
        }
        HumanAnswer030::Question { .. } => {
            json!({"kind":"answer","requestId":request,"nativeReceiptId":receipt,"answer":null})
        }
    }
}

pub(super) fn matches_answer(
    row: &SqliteRow,
    request: &str,
    receipt: &str,
    answer: &HumanAnswer030,
) -> Result<bool> {
    let Some(raw) = row.try_get::<Option<&str>, _>("answer_event")? else {
        return Ok(false);
    };
    let proof = argentic_core::durable_json::value(raw)?;
    let Some(input) = proof["input"].as_str() else {
        return Ok(false);
    };
    let envelope = argentic_core::durable_json::value(input)?;
    // A durable submission can still be awaiting arbitration or have
    // arrived after the deadline. The receipt alone says neither.
    let accepted: Option<i64> = row.try_get("accepted")?;
    let arbitration = match (&proof["decisions"], accepted) {
        (Value::Null, None) => true,
        (Value::Array(items), Some(value @ (0 | 1))) => {
            let mut matching = items
                .iter()
                .filter(|item| item["nativeReceiptId"] == receipt);
            matching.next().is_some_and(|item| {
                item["requestId"] == request && item["accepted"] == (value == 1)
            }) && matching.next().is_none()
        }
        _ => false,
    };
    Ok(super::presentation::native_id(receipt)
        && arbitration
        && envelope["nowMs"] == row.try_get::<&str, _>("received_ms")?
        && envelope["event"] == answer_event(request, receipt, answer))
}
