use super::*;

/// The original output or handled failure was attested before entry to
/// the wait. Only accept that same evidence from a recorded previous owner.
/// Never manufacture a live executor, join handle or new authority.
pub(crate) async fn wait_source_origin_tx(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    reference: &PrepareRef030,
    producer: &Producer030,
    source_json: &str,
) -> Verified<Option<(EngineOwner, String)>> {
    if capture.versions.contract != argentic_core::AGSDL_070 || reference.route.kind != "normal" {
        return Ok(None);
    }
    let source = argentic_core::durable_json::value(source_json)?;
    let kind = match source["kind"].as_str() {
        Some("error") => "error",
        Some("agent") if producer.kind == "agent" => "agentWork",
        Some("call") if producer.kind == "call" => "call",
        _ => return Ok(None),
    };
    let id = &capture.identity;
    let history: Option<(String, String)> = sqlx::query_as(
        "SELECT s.owner_epoch,s.generation FROM engine_flow030_route_source_attestations s
         JOIN engine_flow030_previous_owners o USING(system_id,invocation_id,owner_epoch,generation)
         JOIN engine_flow030_preparations p USING(system_id,invocation_id,prepare_id,owner_epoch,generation,source_json,producer_json)
         WHERE s.system_id=? AND s.invocation_id=?
           AND s.receipt_kind=? AND s.producer_json=? AND s.source_json=?
           AND s.capture_sha256=? ORDER BY s.rowid LIMIT 1",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(kind)
    .bind(serde_json::to_string(producer)?)
    .bind(source_json)
    .bind(sha(&serde_json::to_vec(capture)?))
    .fetch_optional(&mut *db)
    .await?;
    let Some((owner_epoch, generation)) = history else {
        return Ok(None);
    };
    require(crate::engine::flow::wait::emitted_by_wake(db, reference, producer).await?)?;
    Ok(Some((
        EngineOwner {
            system_start_id: id.system_start_id.clone(),
            owner_epoch,
        },
        generation,
    )))
}
