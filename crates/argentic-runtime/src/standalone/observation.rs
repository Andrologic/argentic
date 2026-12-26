//! Run-scoped observation. One SQLite snapshot anchors both public views and
//! the cursor. Subsequent reads only visit the indexed suffix of that run.
//! No observer owns work or a database connection between reads.
use super::{api, failure, Host, Result};
use crate::{
    api::{RuntimeProjectionPage030, RuntimeProjectionQuery030, RuntimeProjectionScope030},
    persistence::public030::{HumanPage030, HumanScope030},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};
use std::time::Duration;
use tokio::time::Instant;

mod signals;
pub(super) use signals::Signals;

const PAGE_SIZE: i64 = 128;
const MAX_WAIT: Duration = Duration::from_secs(30);

/// Keep the entire cursor. The stamp distinguishes different histories even
/// if a database backup has subsequently reached the same sequence number.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChangeCursor {
    /// Immutable run, source and snapshot identities.
    pub scope: RuntimeProjectionScope030,
    /// Last change included, as an exact decimal string.
    pub sequence: String,
    /// Opaque identifier for this position.
    pub stamp: String,
}

/// Committed facts that invalidate one or more run views. A work result is
/// local to its activation. Only the projection determines the run verdict.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum ChangeKind {
    /// Baseline for a run that predates the observation index.
    Snapshot,
    /// Start capture committed.
    Started,
    /// A flow transition, including delivery confirmation.
    Flow,
    /// A route was prepared.
    Route,
    /// A delivery entered the flow.
    Delivery,
    /// Operator hold, pause or resumption.
    Control,
    /// A wait reached its deadline.
    WaitElapsed,
    /// Native work admission.
    Admitted,
    /// A work journal advanced.
    Work,
    /// An activation returned a successful result.
    Completed,
    /// An activation returned an error.
    Failed,
    /// Physical termination was recorded.
    Ended,
    /// An effect was handed off.
    Handoff,
    /// Call state changed.
    Call,
    /// A human request opened.
    HumanOpened,
    /// A human request changed, including its resolution or delivery.
    HumanChanged,
    /// The host retained an answer for arbitration.
    AnswerSubmitted,
    /// The host decided on a submitted answer.
    AnswerDecided,
    /// Usage telemetry became available.
    Usage,
    /// A diagnostic was recorded.
    Diagnostic,
    /// A whole-run Stop entered the flow.
    Stopping,
    /// A run was interrupted.
    Interrupted,
    /// The run changed owners or an owner was revoked.
    Ownership,
    /// A Stop could not be reconciled.
    Quarantined,
    /// An operator resolved an uncertain Stop.
    StopResolved,
}

/// An ordered, content-free notification. Fetch the corresponding attested
/// view for its current value before taking an action.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunChange {
    /// Sequence within this run. Wall-clock order is not reliable.
    pub sequence: String,
    /// Host recording time in Unix milliseconds, as an exact decimal string.
    pub recorded_at_ms: String,
    /// Which fact changed.
    pub kind: ChangeKind,
    /// Activation to refresh when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub activation_id: Option<String>,
    /// Human request to refresh when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

/// Why a client must initialize its local state from the supplied snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum SnapshotReason {
    /// No cursor was supplied.
    Initial,
    /// The requested position fell outside the retained history.
    Expired,
    /// The same sequence no longer names the same history.
    Replaced,
}

/// First pages at the same committed point. Use inspect and humans to fetch
/// further pages. A stale continuation requires a fresh cursorless read.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChangeSnapshot {
    /// Reason for refreshing the entire view.
    pub reason: SnapshotReason,
    /// First runtime page.
    pub projection: RuntimeProjectionPage030,
    /// First human page, including any retained decisions on that page.
    pub humans: HumanPage030,
}

/// A replacement snapshot, an ordered delta or an empty heartbeat.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChangePage {
    /// Save this cursor only after applying the complete page.
    pub cursor: ChangeCursor,
    /// Present on the first read or if replay is impossible.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Box<ChangeSnapshot>>,
    /// Committed changes since the supplied cursor, oldest first.
    pub changes: Vec<RunChange>,
    /// More committed changes were available at read time.
    pub has_more: bool,
}

/// A resumable, pull-driven subscription. Dropping it leaves the run alone.
pub struct RunSubscription<'a> {
    host: &'a Host,
    query: RuntimeProjectionQuery030,
    after: Option<ChangeCursor>,
}

impl RunSubscription<'_> {
    /// Await the next page, returning an empty heartbeat after at most 30 s
    /// of idle time. Cancellation never advances the cursor.
    pub async fn next(&mut self, wait: Duration) -> Result<ChangePage> {
        if wait > MAX_WAIT {
            return Err(failure("INPUT_LIMIT", "waitMs", "Wait exceeds 30000 ms"));
        }
        let deadline = Instant::now() + wait;
        // Register before the first read to close the read-to-wait race.
        // A listener has its own stored permit, including during that read.
        let listener = self
            .after
            .as_ref()
            .filter(|_| !wait.is_zero())
            .map(|cursor| {
                self.host.signals.listen(
                    &self.query.system_start_id,
                    &cursor.sequence,
                    &cursor.stamp,
                )
            });
        loop {
            let page = self.host.changes(&self.query, self.after.as_ref()).await?;
            let Some(listener) = listener.as_ref().filter(|_| {
                page.snapshot.is_none() && page.changes.is_empty() && Instant::now() < deadline
            }) else {
                self.after = Some(page.cursor.clone());
                return Ok(page);
            };
            // The hook can run just before SQLite publishes the transaction.
            // Recheck on a bounded timer too. Neither path holds a pool slot.
            let check = (Instant::now() + Duration::from_millis(500)).min(deadline);
            tokio::select! {
                _ = listener.wait(&self.host.pool) => {}
                _ = tokio::time::sleep_until(check) => {}
                _ = self.host.pool.close_event() => {
                    return Err(failure("RUNTIME_UNAVAILABLE", "host", "Observation host closed"));
                }
            }
        }
    }
}

impl Host {
    /// Follow a captured run. Use the same query and cursor after reconnecting.
    pub fn subscribe(
        &self,
        query: RuntimeProjectionQuery030,
        after: Option<ChangeCursor>,
    ) -> RunSubscription<'_> {
        RunSubscription {
            host: self,
            query,
            after,
        }
    }

    /// Read a consistent initial snapshot or up to 128 later changes.
    pub async fn changes(
        &self,
        query: &RuntimeProjectionQuery030,
        after: Option<&ChangeCursor>,
    ) -> Result<ChangePage> {
        let mut tx = self.pool.begin().await?;
        let (head, high) = position(&mut tx, query).await?;
        let scope = &head.scope;
        let reason = match after {
            None => SnapshotReason::Initial,
            Some(cursor) if cursor == &head => {
                tx.commit().await?;
                return Ok(ChangePage {
                    cursor: head,
                    snapshot: None,
                    changes: Vec::new(),
                    has_more: false,
                });
            }
            Some(cursor) => {
                if &cursor.scope != scope {
                    return Err(failure(
                        "CORRELATION",
                        "after",
                        "Cursor identifies a different run",
                    ));
                }
                let seq = cursor
                    .sequence
                    .parse::<i64>()
                    .ok()
                    .filter(|n| *n > 0 && n.to_string() == cursor.sequence)
                    .ok_or_else(|| failure("CONFLICT", "after", "Invalid change sequence"))?;
                let stamp: Option<String> = sqlx::query_scalar(
                    "SELECT stamp FROM engine_run_changes WHERE system_id=? AND sequence=?",
                )
                .bind(&scope.system_start_id)
                .bind(seq)
                .fetch_optional(&mut *tx)
                .await?;
                if stamp.as_ref() == Some(&cursor.stamp) {
                    let page = suffix(&mut tx, cursor, seq, high).await?;
                    tx.commit().await?;
                    return Ok(page);
                }
                if stamp.is_none() && seq < high {
                    SnapshotReason::Expired
                } else {
                    SnapshotReason::Replaced
                }
            }
        };
        let mut projection =
            crate::engine::projection::read_on(&self.engine, &mut tx, query.clone(), None).await?;
        projection.stop_recovery_quarantined = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM engine_stop_quarantine WHERE system_id=?)",
        )
        .bind(&scope.system_start_id)
        .fetch_one(&mut *tx)
        .await?;
        projection.termination_uncertain |= projection.stop_recovery_quarantined;
        let humans = crate::engine::human::projection::read_on(
            &self.engine,
            &mut tx,
            HumanScope030 {
                system_start_id: scope.system_start_id.clone(),
                source: scope.source.clone(),
            },
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(ChangePage {
            cursor: head,
            snapshot: Some(Box::new(ChangeSnapshot {
                reason,
                projection,
                humans,
            })),
            changes: Vec::new(),
            has_more: false,
        })
    }
}

async fn position(
    db: &mut SqliteConnection,
    query: &RuntimeProjectionQuery030,
) -> Result<(ChangeCursor, i64)> {
    let row = sqlx::query(
        "SELECT r.source_json,r.snapshot_id,c.sequence,c.stamp FROM engine_start030_requests s
         JOIN engine_flow030_runs r USING(system_id,invocation_id,snapshot_id)
         JOIN engine_run_changes c USING(system_id)
         WHERE s.system_id=? ORDER BY c.sequence DESC LIMIT 1",
    )
    .bind(&query.system_start_id)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| {
        failure(
            "NOT_FOUND",
            "query",
            "Run is absent from the observation index",
        )
    })?;
    let snapshot_id: String = row.try_get("snapshot_id")?;
    let source: api::EngineSourceRevision = serde_json::from_str(row.try_get("source_json")?)?;
    if source != query.source
        || query
            .snapshot_id
            .as_ref()
            .is_some_and(|id| id != &snapshot_id)
    {
        return Err(failure(
            "CORRELATION",
            "query",
            "Run source or snapshot differs",
        ));
    }
    let scope = RuntimeProjectionScope030 {
        system_start_id: query.system_start_id.clone(),
        source,
        snapshot_id,
    };
    let high = row.try_get::<i64, _>("sequence")?;
    let cursor = ChangeCursor {
        scope,
        sequence: high.to_string(),
        stamp: row.try_get("stamp")?,
    };
    Ok((cursor, high))
}

async fn suffix(
    db: &mut SqliteConnection,
    after: &ChangeCursor,
    seq: i64,
    high: i64,
) -> Result<ChangePage> {
    let mut cursor = after.clone();
    let mut changes = Vec::new();
    if seq < high {
        let rows = sqlx::query(
            "SELECT sequence,stamp,recorded_ms,kind,activation_id,request_id
             FROM engine_run_changes WHERE system_id=? AND sequence>? ORDER BY sequence LIMIT ?",
        )
        .bind(&after.scope.system_start_id)
        .bind(seq)
        .bind(PAGE_SIZE)
        .fetch_all(db)
        .await?;
        for row in rows {
            let number: i64 = row.try_get("sequence")?;
            if number != seq + changes.len() as i64 + 1 {
                return Err(failure(
                    "CORRELATION",
                    "changes",
                    "Observation history has a gap",
                ));
            }
            cursor.sequence = number.to_string();
            cursor.stamp = row.try_get("stamp")?;
            let label: &str = row.try_get("kind")?;
            changes.push(RunChange {
                sequence: cursor.sequence.clone(),
                recorded_at_ms: row.try_get::<i64, _>("recorded_ms")?.to_string(),
                kind: ChangeKind::deserialize(serde::de::value::StrDeserializer::<
                    serde_json::Error,
                >::new(label))?,
                activation_id: row.try_get("activation_id")?,
                request_id: row.try_get("request_id")?,
            });
        }
    }
    Ok(ChangePage {
        has_more: seq + (changes.len() as i64) < high,
        cursor,
        changes,
        snapshot: None,
    })
}
