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
    if kind == "agentWork" {
        if let Some(origin) =
            recovered_agent_origin(db, capture, reference, producer, source_json).await?
        {
            return Ok(Some(origin));
        }
    }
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

/// An agent may finish before a pause ends or before a fresh external
/// result is routed. The previous owner admitted the work, but the new owner prepares its
/// first route. verify_accepted_work still checks the exact physical receipt,
/// submitted output, agent and instructions against this original writer.
async fn recovered_agent_origin(
    db: &mut SqliteConnection,
    capture: &StartCapture030,
    reference: &PrepareRef030,
    producer: &Producer030,
    source_json: &str,
) -> Verified<Option<(EngineOwner, String)>> {
    use crate::engine::flow::wait::{emitted_by_external_work, emitted_by_resume, emitted_by_wake};
    let id = &capture.identity;
    let capture_sha = sha(&serde_json::to_vec(capture)?);
    let prior: Option<(String, String)> = sqlx::query_as(
        "SELECT w.owner_epoch,w.generation FROM engine_flow030_work_admissions w
         JOIN engine_flow030_previous_owners o USING(system_id,invocation_id,owner_epoch,generation)
         WHERE w.system_id=? AND w.invocation_id=? AND w.activation_id=? AND w.capture_sha256=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&producer.activation_id)
    .bind(&capture_sha)
    .fetch_optional(&mut *db)
    .await?;
    let Some((owner_epoch, generation)) = prior else {
        return Ok(None);
    };
    let origin = (
        EngineOwner {
            system_start_id: id.system_start_id.clone(),
            owner_epoch,
        },
        generation,
    );
    if emitted_by_resume(db, reference, producer).await?
        || emitted_by_external_work(db, reference, producer).await?
    {
        return Ok(Some(origin));
    }
    if !emitted_by_wake(db, reference, producer).await? {
        return Ok(None);
    }
    // A wait can follow an adopted ResumeRun or the first preparation of
    // a finished external result. Retain the exact source across later cuts.
    let resumed = sqlx::query(
        "SELECT p.reference_json,p.owner_epoch,p.generation,
                s.owner_epoch AS source_epoch,s.generation AS source_generation
         FROM engine_flow030_route_source_attestations s
         JOIN engine_flow030_preparations p USING(system_id,invocation_id,prepare_id,source_json,producer_json)
         JOIN engine_flow030_outbox e ON e.system_id=s.system_id AND e.invocation_id=s.invocation_id
            AND e.effect_id=s.preparation_effect_id AND e.status='settled'
            AND (e.event_id LIKE 'operator:%' OR e.event_id LIKE 'work030:terminal:%')
            AND e.owner_epoch=p.owner_epoch
         JOIN engine_flow030_owners a USING(system_id,invocation_id,capture_sha256)
         WHERE s.system_id=? AND s.invocation_id=? AND s.receipt_kind='agentWork'
           AND s.producer_json=? AND s.source_json=? AND s.capture_sha256=?
           AND ((p.owner_epoch=a.owner_epoch AND p.generation=a.generation) OR
             EXISTS(SELECT 1 FROM engine_flow030_previous_owners h WHERE h.system_id=s.system_id
               AND h.invocation_id=s.invocation_id AND h.owner_epoch=p.owner_epoch AND h.generation=p.generation))",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(serde_json::to_string(producer)?)
    .bind(source_json)
    .bind(&capture_sha)
    .fetch_all(&mut *db)
    .await?;
    if let [previous] = resumed.as_slice() {
        // The source may have been attested just before the cut and the
        // preparation committed by the replacement writer. Check both.
        let reference: PrepareRef030 = serde_json::from_str(previous.try_get("reference_json")?)?;
        if reference.identity == *id
            && (emitted_by_resume(db, &reference, producer).await?
                || emitted_by_external_work(db, &reference, producer).await?)
            && crate::engine::flow::wait::route_owner_matches(
                db,
                &reference,
                producer,
                (
                    previous.try_get("source_epoch")?,
                    previous.try_get("source_generation")?,
                ),
                (
                    previous.try_get("owner_epoch")?,
                    previous.try_get("generation")?,
                ),
            )
            .await?
        {
            return Ok(Some(origin));
        }
    }
    Ok(None)
}
