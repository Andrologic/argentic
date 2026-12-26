//! Ownership boundaries shared by the native 0.3 dispatcher and supervisor.
use crate::{
    engine::flow::{self, FlowWorkAttempt030},
    engine::host::HostState,
    engine::route::attestations::RouteAttestor030,
    engine::route::verifier::SqlRouteMaterialVerifier030,
    persistence::{
        dto::EngineOwner, failure, flow030::PrepareRef030, flow_store030::Apply030,
        start030::StartCapture030, Result,
    },
    tasks::StreamTasks,
};
use sqlx::{Connection, SqlitePool};
use tokio_util::sync::CancellationToken;

pub(crate) use crate::tasks::JoinedOwnedAgent030;

#[derive(Clone, Copy)]
pub(crate) enum SourceOwnership030<'a> {
    Host,
    Agent(&'a JoinedOwnedAgent030),
    Call(&'a crate::engine::calls::JoinedCall030),
    RecoveredCall(&'a flow::recovery::CallRoute),
    Join,
}

/// The 037 writer authenticates creation. A launched Call requires its live
/// join or the exact terminal receipt verified at exclusive startup.
pub(crate) async fn dispatch_source_route030(
    host: &HostState,
    pool: &SqlitePool,
    owner: &EngineOwner,
    reference: &PrepareRef030,
    ownership: SourceOwnership030<'_>,
    cancelled: &CancellationToken,
) -> Result<Apply030> {
    #[cfg(test)]
    host.flow030()
        .operator_test_yield("route.source.selected")
        .await;
    let joined = match ownership {
        SourceOwnership030::Agent(joined) => Some(joined),
        _ => None,
    };
    let attestor = RouteAttestor030::capture(host, owner).await?;
    let verifier = SqlRouteMaterialVerifier030::capture(host, owner).await?;
    let lease = host.start_lease().await?;
    let gate = host
        .run_admission_lock(&owner.system_start_id)
        .lock_owned()
        .await;
    let mut pending = host.flow030().pending_route_source_commit(reference)?;
    let mut db = pool.acquire().await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    let raw: String = sqlx::query_scalar(
        "SELECT capture_json FROM engine_start030_requests WHERE system_id=? AND invocation_id=?",
    )
    .bind(&reference.identity.system_start_id)
    .bind(&reference.identity.flow_invocation_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| failure("CORRELATION", "route", "Captured flow is absent"))?;
    let capture: StartCapture030 = serde_json::from_str(&raw)?;
    let source = attestor
        .inspect_source_tx(&mut tx, &lease, host.flow030(), &capture, reference)
        .await?;
    let mut created = false;
    let source = match source {
        Some(source) => source,
        None if pending.is_some() => {
            return Err(failure(
                "UNCERTAIN",
                "route",
                "Error source commit is unresolved",
            ));
        }
        None => {
            let source = attestor
                .attest_source_tx(&mut tx, &lease, host.flow030(), &capture, reference)
                .await?;
            created = true;
            source
        }
    };
    if let Some(joined) = joined {
        let attempt = joined.attempt();
        let producer = source.producer();
        if attempt.identity() != &reference.identity
            || attempt.owner() != owner
            || attempt.generation() != lease.generation()
            || attempt.work().activation_id != producer.activation_id
            || attempt.work().step != producer.step
        {
            return Err(failure(
                "CORRELATION",
                "route",
                "Joined producer differs from the captured route source",
            ));
        }
    }
    use crate::engine::route::attestations::SourceOwnershipKind030;
    match (ownership, source.ownership_kind()) {
        (SourceOwnership030::Host, SourceOwnershipKind030::Host) => {}
        (SourceOwnership030::Host, SourceOwnershipKind030::Agent) => {
            if crate::engine::route::verifier::wait_source_origin_tx(
                &mut tx,
                &capture,
                reference,
                source.producer(),
                &source.source_only_material().source_json,
            )
            .await
            .map_err(|_| failure("AUTHORITY", "route", "Wait producer proof differs"))?
            .is_none()
            {
                return Err(failure(
                    "CORRELATION",
                    "route",
                    "Agent route requires its joined producer or a verified wait continuation",
                ));
            }
        }
        (SourceOwnership030::Agent(_), SourceOwnershipKind030::Agent) => {}
        (SourceOwnership030::Join, SourceOwnershipKind030::Join) => {}
        (ownership, SourceOwnershipKind030::Call) => {
            let receipt = crate::engine::route::verifier::verify_call_source_tx(
                &mut tx,
                &capture,
                source.producer(),
                owner,
                lease.generation(),
            )
            .await
            .map_err(|_| failure("AUTHORITY", "route", "Call source receipt differs"))?;
            let authorized = match ownership {
                SourceOwnership030::Host => {
                    receipt.not_started()
                        || crate::engine::route::verifier::wait_source_origin_tx(
                            &mut tx,
                            &capture,
                            reference,
                            source.producer(),
                            &source.source_only_material().source_json,
                        )
                        .await
                        .map_err(|_| failure("AUTHORITY", "route", "Wait call proof differs"))?
                        .is_some()
                }
                SourceOwnership030::RecoveredCall(proof) => proof.matches(reference, &receipt)?,
                SourceOwnership030::Call(joined) => {
                    joined.attempt().owner_epoch() == owner.owner_epoch
                        && joined.attempt().generation() == lease.generation()
                        && receipt.matches_joined(joined)?
                }
                SourceOwnership030::Agent(_) | SourceOwnership030::Join => false,
            };
            if !authorized {
                return Err(failure(
                    "CORRELATION",
                    "route",
                    "Call source requires its exact physical receipt and routing authority",
                ));
            }
        }
        _ => {
            return Err(failure(
                "CORRELATION",
                "route",
                "Route source ownership kind differs",
            ))
        }
    }
    if created {
        pending = Some(host.flow030().begin_route_source_commit(&source)?);
    }
    let material = source.source_only_material();
    lease.ensure_live()?;
    tx.commit()
        .await
        .map_err(|_| failure("UNCERTAIN", "route", "Source readback did not complete"))?;
    if let Some(marker) = pending {
        lease
            .acknowledge_route_source_commit(host.flow030(), &marker)
            .map_err(|_| failure("UNCERTAIN", "route", "Source readback was not acknowledged"))?;
    }
    drop(db);
    drop(gate);
    drop(lease);
    #[cfg(test)]
    host.flow030()
        .operator_test_yield("route.source.committed")
        .await;
    flow::route_preparation::prepare_route(
        host.flow030(),
        host,
        pool,
        owner,
        reference,
        material,
        &verifier,
        cancelled,
    )
    .await
}

/// Request cancellation, then wait until the existing native owner has joined
/// the future and attached cleanups. Call outside lifecycle/admission guards.
/// A missing owner or uncertain cleanup never yields a join witness.
#[cfg(test)]
pub(crate) async fn cancel_and_join_owned_agent030(
    tasks: &StreamTasks,
    attempt: &FlowWorkAttempt030,
) -> Result<JoinedOwnedAgent030> {
    tasks.join_agent030(attempt, true).await.map_err(|_| {
        failure(
            "STOP_PENDING",
            "work",
            "The owned work and its attached cleanups have not joined",
        )
    })
}

/// Observe normal completion without aborting the parent. The registry's
/// completion includes the parent's registered cleanups.
pub(crate) async fn join_owned_agent030(
    tasks: &StreamTasks,
    attempt: &FlowWorkAttempt030,
) -> Result<JoinedOwnedAgent030> {
    tasks
        .join_agent030(attempt, false)
        .await
        .map_err(|_| failure("STOP_PENDING", "work", "Owned work did not finish cleanly"))
}

/// Claim one exact StopWork before signalling the already-owned parent. The
/// claim remains uncertain if joining or its physical commit cannot complete.
#[cfg(test)]
pub(crate) async fn dispatch_stop_work030(
    host: &HostState,
    pool: &SqlitePool,
    tasks: &StreamTasks,
    owner: &EngineOwner,
    effect: &crate::persistence::flow030::FlowEffect030,
    attempt: &FlowWorkAttempt030,
) -> Result<Apply030> {
    if attempt.owner() != owner || attempt.identity() != &effect.identity {
        return Err(failure("CORRELATION", "stop", "Stop owner differs"));
    }
    let claim = flow::claim_expected_stop_work(
        host.flow030(),
        host,
        pool,
        effect,
        attempt,
        &flow::DispatchCapacity030::default(),
    )
    .await?
    .ok_or_else(|| failure("STALE_REFERENCE", "stop", "Stop effect changed"))?;
    if claim.effect() != effect {
        return Err(failure("CORRELATION", "stop", "Stop effect differs"));
    }
    let claim = claim.into_stop_work(attempt)?;
    // No admission lock or SQLite transaction is held while joining.
    let joined = cancel_and_join_owned_agent030(tasks, attempt).await?;
    claim
        .control()
        .settle_joined_diagnostic(host.flow030(), pool, &joined, Some(&claim), None)
        .await
}
