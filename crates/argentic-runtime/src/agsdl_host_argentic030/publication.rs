use std::time::Duration;

use argentic_harness::tools::PublicationSummary;
use serde_json::json;
use sqlx::{Connection, SqlitePool};

use crate::{
    harness::FlowWorkAttempt030,
    persistence::{flow030::FlowIdentity030, Result},
};

pub(super) async fn record(
    pool: &SqlitePool,
    attempt: &FlowWorkAttempt030,
    summary: PublicationSummary,
) {
    let identity = attempt.identity();
    let activation_id = &attempt.work().activation_id;
    // Keep this diagnostic write off the critical path of an unbounded
    // SQLite lock wait. The normal Stop transaction still owns the verdict.
    let persisted = tokio::time::timeout(Duration::from_secs(1), async {
        let mut connection = pool.acquire().await?;
        sqlx::query("PRAGMA synchronous=FULL")
            .execute(&mut *connection)
            .await?;
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(crate::sqlite::ARGENTIC_PUBLICATION_SUMMARIES_SCHEMA)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO engine_argentic_publication_summaries
                (system_id,invocation_id,activation_id,failed_operations,applied_changes,planned_changes)
             VALUES(?,?,?,?,?,?) ON CONFLICT(system_id,invocation_id,activation_id) DO NOTHING",
        )
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .bind(activation_id)
        .bind(summary.failed_operations)
        .bind(summary.applied_changes)
        .bind(summary.planned_changes)
        .execute(&mut *tx)
        .await?;
        tx.commit().await
    })
    .await;
    if !matches!(persisted, Ok(Ok(()))) {
        crate::agsdl_host_diagnostics030::report(json!({
            "kind": "argentic.publicationSummaryUnconfirmed",
            "identity": identity,
            "activationId": activation_id,
            "failedOperations": summary.failed_operations,
            "appliedChanges": summary.applied_changes,
            "plannedChanges": summary.planned_changes,
        }));
    }
}

pub(crate) async fn read(
    pool: &SqlitePool,
    identity: &FlowIdentity030,
    activation_id: &str,
) -> Result<Option<PublicationSummary>> {
    let mut tx = pool.begin().await?;
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_argentic_publication_summaries')",
    )
    .fetch_one(&mut *tx)
    .await?;
    if !exists {
        return Ok(None);
    }
    let row: Option<(i64, i64, i64)> = sqlx::query_as(
        "SELECT failed_operations,applied_changes,planned_changes
         FROM engine_argentic_publication_summaries
         WHERE system_id=? AND invocation_id=? AND activation_id=?",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .bind(activation_id)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(row.map(
        |(failed_operations, applied_changes, planned_changes)| PublicationSummary {
            failed_operations,
            applied_changes,
            planned_changes,
        },
    ))
}
