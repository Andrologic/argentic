use std::{sync::Arc, time::Duration};

use argentic_harness::tools::{PublicationJournal, PublicationSummary};
use serde_json::json;
use sqlx::{pool::PoolConnection, Connection, Sqlite, SqliteConnection, SqlitePool};
use tokio::sync::Mutex;

use crate::{
    harness::{AgentWork030, FlowWorkAttempt030},
    persistence::{flow030::FlowIdentity030, Result},
};

const JOURNAL_WAIT: Duration = Duration::from_secs(1);

pub(super) struct Journal {
    pool: SqlitePool,
    admission: Arc<Mutex<()>>,
    attempt: FlowWorkAttempt030,
    #[cfg(test)]
    operator: crate::agsdl_host_flow030::operator030::AgentOperator030,
}

impl Journal {
    pub(super) fn new(work: &AgentWork030) -> Self {
        Self {
            pool: work.operator.work_store(),
            admission: work.operator.admission_lock(),
            attempt: work.attempt.clone(),
            #[cfg(test)]
            operator: work.operator.clone(),
        }
    }

    async fn writable_connection(&self) -> Result<PoolConnection<Sqlite>> {
        let mut connection = self.pool.acquire().await?;
        sqlx::query("PRAGMA synchronous=FULL")
            .execute(&mut *connection)
            .await?;
        Ok(connection)
    }

    async fn record_intent(&self, planned_changes: i64) -> Result<bool> {
        // Order lazy schema creation with native read snapshots and other writers.
        let _admission = self.admission.lock().await;
        let mut connection = self.writable_connection().await?;
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(crate::sqlite::ARGENTIC_PUBLICATION_INTENTS_SCHEMA)
            .execute(&mut *tx)
            .await?;
        #[cfg(test)]
        self.operator
            .test_yield("argentic.publication.schema")
            .await;
        let identity = self.attempt.identity();
        let work = self.attempt.work();
        // The instance key fences subsequent work even if its activation changed.
        let inserted = sqlx::query(
            "INSERT INTO engine_argentic_publication_intents
                (system_id,invocation_id,activation_id,instance_id,planned_changes)
             SELECT o.system_id,o.invocation_id,?,?,?
             FROM engine_flow030_owners o JOIN engine_flow030_runs r USING(system_id,invocation_id)
             WHERE o.system_id=? AND o.invocation_id=? AND o.owner_epoch=? AND o.generation=?
               AND o.status='live' AND coalesce(r.state_json ->> '$.stopping', 0)=0
               AND r.state_json ->> '$.verdict' IS NULL
             ON CONFLICT DO NOTHING",
        )
        .bind(&work.activation_id)
        .bind(&work.agent_instance_id)
        .bind(planned_changes)
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .bind(&self.attempt.owner().owner_epoch)
        .bind(self.attempt.generation())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(inserted.rows_affected() == 1)
    }

    async fn record_outcome(&self, failure: Option<PublicationSummary>) -> Result<bool> {
        let _admission = self.admission.lock().await;
        let mut connection = self.writable_connection().await?;
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
        let identity = self.attempt.identity();
        let activation_id = &self.attempt.work().activation_id;
        let removed = sqlx::query(
            "DELETE FROM engine_argentic_publication_intents
             WHERE system_id=? AND invocation_id=? AND activation_id=?",
        )
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .bind(activation_id)
        .execute(&mut *tx)
        .await?;
        if removed.rows_affected() != 1 {
            return Ok(false);
        }
        if let Some(summary) = failure {
            sqlx::query(crate::sqlite::ARGENTIC_PUBLICATION_SUMMARIES_SCHEMA)
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "INSERT INTO engine_argentic_publication_summaries (
                    system_id,invocation_id,activation_id,failed_operations,applied_changes,planned_changes
                 ) VALUES(?,?,?,?,?,?)
                 ON CONFLICT(system_id,invocation_id,activation_id) DO UPDATE SET
                    failed_operations=failed_operations+excluded.failed_operations,
                    applied_changes=applied_changes+excluded.applied_changes,
                    planned_changes=planned_changes+excluded.planned_changes",
            )
            .bind(&identity.system_start_id)
            .bind(&identity.flow_invocation_id)
            .bind(activation_id)
            .bind(summary.failed_operations)
            .bind(summary.applied_changes)
            .bind(summary.planned_changes)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(true)
    }

    fn report_unconfirmed(&self, kind: &str, failure: Option<PublicationSummary>) {
        crate::agsdl_host_diagnostics030::report(json!({
            "kind": kind,
            "identity": self.attempt.identity(),
            "activationId": self.attempt.work().activation_id,
            "failure": failure.map(|summary| json!({
                "failedOperations": summary.failed_operations,
                "appliedChanges": summary.applied_changes,
                "plannedChanges": summary.planned_changes,
            })),
        }));
    }
}

#[async_trait::async_trait]
impl PublicationJournal for Journal {
    async fn begin(&self, planned_changes: usize) -> std::result::Result<(), String> {
        #[cfg(test)]
        self.operator
            .test_yield("argentic.publication.before")
            .await;
        let planned_changes = i64::try_from(planned_changes)
            .map_err(|_| "Workspace publication exceeds the change limit")?;
        match tokio::time::timeout(JOURNAL_WAIT, self.record_intent(planned_changes)).await {
            Ok(Ok(true)) => {
                #[cfg(test)]
                self.operator
                    .test_yield("argentic.publication.intent")
                    .await;
                Ok(())
            }
            Ok(Ok(false)) => {
                Err("Workspace publication has an unfinished intent or this run is stopping".into())
            }
            _ => {
                self.report_unconfirmed("argentic.publicationIntentUnconfirmed", None);
                Err("Workspace publication could not be durably admitted".into())
            }
        }
    }

    async fn settle(&self, failure: Option<PublicationSummary>) -> std::result::Result<(), String> {
        if !matches!(
            tokio::time::timeout(JOURNAL_WAIT, self.record_outcome(failure)).await,
            Ok(Ok(true))
        ) {
            self.report_unconfirmed("argentic.publicationOutcomeUnconfirmed", failure);
            return Err(
                "Workspace publication outcome could not be recorded. Files may have changed"
                    .into(),
            );
        }
        #[cfg(test)]
        self.operator
            .test_yield("argentic.publication.settled")
            .await;
        Ok(())
    }

    #[cfg(test)]
    fn after_change(&self, applied_changes: usize) {
        if applied_changes == 1 {
            tokio::runtime::Handle::current().block_on(
                self.operator
                    .test_yield("argentic.publication.first_change"),
            );
        }
    }
}

/// A workspace publication without a durably recorded outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArgenticPublicationIntent {
    pub activation_id: String,
    pub planned_changes: i64,
}

async fn intent_table_exists(connection: &mut SqliteConnection) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_argentic_publication_intents')",
    )
    .fetch_one(connection)
    .await?)
}

pub(super) async fn instance_has_intent(
    connection: &mut SqliteConnection,
    identity: &FlowIdentity030,
    instance: &str,
) -> Result<bool> {
    if !intent_table_exists(connection).await? {
        return Ok(false);
    }
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM engine_argentic_publication_intents
         WHERE system_id=? AND invocation_id=? AND instance_id=?)",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .bind(instance)
    .fetch_one(connection)
    .await?)
}

pub(crate) async fn read_intents(
    pool: &SqlitePool,
    identity: &FlowIdentity030,
) -> Result<Vec<ArgenticPublicationIntent>> {
    let mut tx = pool.begin().await?;
    if !intent_table_exists(&mut tx).await? {
        return Ok(Vec::new());
    }
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT activation_id,planned_changes FROM engine_argentic_publication_intents
         WHERE system_id=? AND invocation_id=? ORDER BY activation_id",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(rows
        .into_iter()
        .map(
            |(activation_id, planned_changes)| ArgenticPublicationIntent {
                activation_id,
                planned_changes,
            },
        )
        .collect())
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
