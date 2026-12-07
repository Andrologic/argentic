use super::{receipt::read_system_stop_tx, FlowHost030};
use crate::persistence::{dto::EngineStopRequest, failure, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sqlx::{Connection, SqliteConnection, SqlitePool};

/// An operator's disposition of a Stop that has no physical-end proof.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct StopResolution {
    /// Run whose retained Stop is being resolved.
    pub system_start_id: String,
    /// ID of the original whole-run Stop.
    pub stop_request_id: String,
    /// Operator identifier, supplied by the trusted host integration.
    pub operator: String,
    /// What the operator verified outside the runtime.
    pub attestation: String,
}

pub(crate) async fn read(
    db: &mut SqliteConnection,
    system: &str,
) -> Result<Option<StopResolution>> {
    if !crate::sqlite::has_stop_resolutions(db).await? {
        return Ok(None);
    }
    let raw: Option<String> = sqlx::query_scalar(
        "SELECT resolution_json FROM engine_flow030_stop_resolutions WHERE system_id=?",
    )
    .bind(system)
    .fetch_optional(db)
    .await?;
    let resolution: Option<StopResolution> =
        raw.as_deref().map(serde_json::from_str).transpose()?;
    if resolution
        .as_ref()
        .is_some_and(|r| r.system_start_id != system)
    {
        return Err(super::super::refused());
    }
    Ok(resolution)
}

pub(crate) async fn resolve(
    runtime: &FlowHost030,
    pool: &SqlitePool,
    generation: &str,
    resolution: StopResolution,
) -> Result<StopResolution> {
    for (field, value, max) in [
        ("systemStartId", &resolution.system_start_id, 512),
        ("stopRequestId", &resolution.stop_request_id, 512),
        ("operator", &resolution.operator, 512),
        ("attestation", &resolution.attestation, 4096),
    ] {
        if value.trim().is_empty() || value.len() > max || value.contains('\0') {
            return Err(failure(
                "INVALID_INPUT",
                field,
                "Invalid Stop resolution field",
            ));
        }
    }
    if runtime
        .supervisors
        .is_registered(&resolution.system_start_id)?
    {
        return Err(failure(
            "STOP_PENDING",
            "stop",
            "The current host still owns this run",
        ));
    }
    let request = EngineStopRequest {
        system_start_id: resolution.system_start_id.clone(),
        request_id: resolution.stop_request_id.clone(),
        activation_id: None,
    };
    let mut db = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous=FULL")
        .execute(&mut *db)
        .await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    let (receipt, state) = read_system_stop_tx(&mut tx, &request, Some(generation))
        .await?
        .ok_or_else(|| failure("STALE_REFERENCE", "stop", "No Stop from a previous host"))?;
    if let Some(retained) = read(&mut tx, &request.system_start_id).await? {
        return if retained == resolution {
            Ok(retained)
        } else {
            Err(failure(
                "CONFLICT",
                "stop",
                "This Stop already has an operator resolution",
            ))
        };
    }
    let recoverable: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM engine_flow030_runs r
         WHERE r.system_id=? AND r.invocation_id=?
         AND json_extract(r.plan_json,'$.versions.contract') IN (SELECT value FROM json_each(?))
         AND NOT EXISTS(SELECT 1 FROM engine_flow030_interruptions i WHERE i.system_id=r.system_id))",
    )
    .bind(&request.system_start_id)
    .bind(&receipt.identity.flow_invocation_id)
    .bind(super::flow040_contracts_json()?)
    .fetch_one(&mut *tx)
    .await?;
    if !recoverable
        || receipt.flow_event_id.is_none()
        || !state.stopping
        || state.verdict.is_some()
        || !state.activations.iter().any(|work| work.physical)
    {
        return Err(failure(
            "STALE_REFERENCE",
            "stop",
            "No unresolved durable whole-run Stop",
        ));
    }
    sqlx::query(crate::sqlite::STOP_RESOLUTIONS_SCHEMA)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO engine_flow030_stop_resolutions(system_id,invocation_id,stop_request_id,resolution_json) VALUES(?,?,?,?)",
    )
    .bind(&request.system_start_id)
    .bind(&receipt.identity.flow_invocation_id)
    .bind(&request.request_id)
    .bind(serde_json::to_string(&resolution)?)
    .execute(&mut *tx)
    .await?;
    tx.commit().await.map_err(|_| super::super::uncertain())?;
    Ok(resolution)
}
