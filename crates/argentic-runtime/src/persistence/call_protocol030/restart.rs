//! Exclusive startup only. This path can publish a verified result under the
//! original SQL owner. It never reconstitutes a live launch or join capability.
use super::*;
use crate::engine::{calls::CallDataBroker030, flow::FlowControl030, host::HostStartLease};

pub(crate) async fn apply_received_tx(
    db: &mut SqliteConnection,
    lease: &HostStartLease,
    control: &FlowControl030,
    capture: &StartCapture030,
    state: &FlowState030,
    work: &WorkRef030,
) -> Result<FlowState030> {
    let id = &capture.identity;
    let attempt = stored_attempt_tx(db, id, work)
        .await?
        .ok_or_else(|| denied("Received Call missing"))?;
    owned_capture_tx(
        db,
        id,
        attempt.owner_epoch(),
        attempt.generation(),
        Some(capture),
    )
    .await?;
    require(
        flow_store030::eligible(state, attempt.effect()),
        "Received Call is no longer eligible",
    )?;
    verify_captured_start_tx(db, &attempt, capture, state).await?;
    let row = row_tx(db, &attempt).await?;
    require(
        row.try_get::<&str, _>("status")? == "received"
            && row.try_get::<Option<&str>, _>("receipt_json")?.is_none(),
        "Expected an uncommitted Call result",
    )?;
    let prepared_raw: &str = row.try_get("prepared_json")?;
    let prepared: PreparedCall030 = serde_json::from_str(prepared_raw)?;
    validate_prepared(&attempt, &prepared)?;
    let raw: &str = row.try_get("received_json")?;
    let received = decode_received(raw)?;
    let CallEnd030::Returned {
        event: event @ CallEvent030::ToolReturned { .. },
    } = &received.end
    else {
        return Err(denied("Missing MCP tool response"));
    };
    let executor = restart_executor_tx(db, &attempt, capture).await?;
    require(
        executor["kind"] == "mcpHttp"
            && executor["identity"].get("sessionId").is_none()
            && matches!(&received.physical, CallPhysical030::Joined { receipt_id } if !receipt_id.is_empty())
            && serde_json::to_string(&received)? == raw
            && serde_json::to_string(&prepared)? == prepared_raw
            && executor["receivedSha256"] == received_digest(&attempt, &prepared, &received)?,
        "Unbound HTTP Call receipt",
    )?;
    let result = CallDataBroker030::normalize_recovered(lease, &attempt, &prepared, event).await?;
    require(
        matches!(result, CallResult030::Completed { .. }),
        "No normal Call result",
    )?;
    validate_result_tx(db, &attempt, &prepared, &received, &result).await?;
    let settlement = publish_received_tx(db, control, state, &attempt, received, result).await?;
    require(
        matches!(settlement, CallSettlement030::Terminal { .. }),
        "Recovered Call produced a diagnostic",
    )?;
    state_tx(db, id).await
}
