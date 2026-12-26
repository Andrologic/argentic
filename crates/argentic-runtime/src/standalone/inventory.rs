//! Reconnect operators only to the exact Start proved by the inventory.
//! Page over stored rows, including withheld ones, to keep cursors advancing.
use super::{failure, start030, EngineSourceRevision, Host, Result};
use serde::{Deserialize, Serialize};
use sqlx::{sqlite::SqliteRow, Row};

const RUN_INVENTORY_PAGE_SIZE: i64 = 100;

enum Inventory<'a> {
    All,
    Page(Option<&'a str>),
    Request(&'a str),
}

/// A retained Start and its source.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunRecord {
    /// The durable Start receipt.
    pub receipt: start030::StartReceipt030,
    /// Identity of the source captured at Start.
    pub source: EngineSourceRevision,
    /// Whether a previous native owner was interrupted.
    pub interrupted: bool,
    /// A retained Stop failed its restart checks and needs operator attention.
    #[serde(
        default,
        rename = "stopRecoveryQuarantined",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub stop_recovery_quarantined: bool,
}

/// A retained Start with its caller-supplied request ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(deny_unknown_fields)]
pub struct RunInventoryEntry {
    /// The idempotency key supplied by the Start caller.
    pub request_id: String,
    /// Receipt and retained source.
    #[serde(flatten)]
    pub run: RunRecord,
}

/// One page of retained Starts, ordered by Start request ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub struct RunInventoryPage {
    /// Retained Starts in this page.
    pub runs: Vec<RunInventoryEntry>,
    /// Number of inconsistent Start records withheld from this page.
    #[serde(default, skip_serializing_if = "super::stdio::is_zero")]
    pub unavailable_runs: u32,
    /// Exclusive cursor for the next page, when more records exist.
    pub next_page: Option<String>,
}

impl Host {
    /// Captured source identities and receipts, including interrupted earlier runs.
    pub async fn runs(&self) -> Result<Vec<RunRecord>> {
        Ok(self
            .run_inventory(Inventory::All)
            .await?
            .runs
            .into_iter()
            .map(|entry| entry.run)
            .collect())
    }

    /// Fetch at most 100 retained Starts. Pass back `next_page` unchanged.
    pub async fn runs_page(&self, after: Option<&str>) -> Result<RunInventoryPage> {
        self.run_inventory(Inventory::Page(after)).await
    }

    /// Find a committed Start by its exact idempotency key, including after
    /// restart or shutdown. An absent key is never reserved by this read.
    pub async fn lookup_run(&self, request_id: &str) -> Result<Option<RunInventoryEntry>> {
        Ok(self
            .run_inventory(Inventory::Request(request_id))
            .await?
            .runs
            .pop())
    }

    async fn run_inventory(&self, selection: Inventory<'_>) -> Result<RunInventoryPage> {
        let mut tx = self.pool.begin().await?;
        let mut query = inventory_query();
        match selection {
            Inventory::All | Inventory::Page(None) => {}
            Inventory::Page(Some(after)) => {
                query.push(" WHERE s.request_id > ").push_bind(after);
            }
            Inventory::Request(id) => {
                start030::check_request_key(&mut tx, id).await?;
                query.push(" WHERE s.request_id = ").push_bind(id);
            }
        }
        query.push(" ORDER BY s.request_id");
        let paged = matches!(selection, Inventory::Page(_));
        if paged {
            query.push(" LIMIT ").push_bind(RUN_INVENTORY_PAGE_SIZE + 1);
        }
        let mut rows = query.build().fetch_all(&mut *tx).await?;
        tx.commit().await?;
        let next_page = if paged && rows.len() > RUN_INVENTORY_PAGE_SIZE as usize {
            rows.pop();
            Some(rows.last().expect("nonempty page").try_get("request_id")?)
        } else {
            None
        };
        let mut unavailable_runs = 0;
        let mut runs = Vec::with_capacity(rows.len());
        for row in rows {
            match inventory_entry(&row) {
                Some(run) => runs.push(run),
                None if paged => unavailable_runs += 1,
                None => return Err(failure(
                    "CORRELATION",
                    "requestId",
                    "Stored Start key, entry and receipt do not agree. Use paged runs for unaffected records.",
                )),
            }
        }
        Ok(RunInventoryPage {
            runs,
            unavailable_runs,
            next_page,
        })
    }
}

// The inbox must use the same verified Start key as runs and lookupRun,
// without switching connections between the index and the request proofs.
pub(super) async fn system_on(
    db: &mut sqlx::SqliteConnection,
    system: &str,
) -> Result<Option<RunInventoryEntry>> {
    let row = inventory_query()
        .push(" WHERE s.system_id = ")
        .push_bind(system)
        .build()
        .fetch_optional(db)
        .await?;
    Ok(row.as_ref().and_then(inventory_entry))
}

fn inventory_query() -> sqlx::QueryBuilder<sqlx::Sqlite> {
    // Unary + removes the column affinity without converting the key.
    // This lets SQLite seek the json_extract expression index for each
    // row, including when many displaced keys predate the upgrade.
    sqlx::QueryBuilder::<sqlx::Sqlite>::new(
        "SELECT s.request_id,s.system_id,s.invocation_id,s.snapshot_id,s.capture_epoch,
            s.receipt_json, r.source_json, s.request_json -> '$.source' AS requested_source,
            e.delivery_id, initial.receipt_json AS enter_receipt,
            (l.request_id=s.request_id
             AND l.delivery_id IS e.delivery_id
             AND json_extract(s.request_json,'$.profile')='macro-agsdl-030-v1'
             AND json_type(s.request_json,'$.requestId')='text'
             AND json_extract(s.request_json,'$.requestId')=s.request_id
             AND NOT EXISTS(SELECT 1 FROM engine_start030_requests d
                 WHERE json_extract(d.request_json,'$.requestId') IS NOT d.request_id
                   AND json_extract(d.request_json,'$.requestId')=+s.request_id)
             AND (CASE WHEN e.delivery_id IS NULL
                 THEN initial.event_id IS NULL AND coalesce(json_type(s.request_json,'$.entry'),'null')='null'
                 ELSE json_type(s.request_json,'$.entry.deliveryId')='text'
                      AND json_extract(s.request_json,'$.entry.deliveryId')=e.delivery_id
                      AND json_type(s.request_json,'$.entry.messageJson')='text'
                      AND json_extract(s.request_json,'$.entry.messageJson')=
                          json_extract(initial.event_json,'$.kind.Enter.message_json')
                      AND json_extract(initial.event_json,'$.identity.systemStartId')=s.system_id
                      AND json_extract(initial.event_json,'$.identity.flowInvocationId')=s.invocation_id
                      AND json_extract(initial.event_json,'$.identity.snapshotId')=s.snapshot_id
                      AND json_extract(initial.event_json,'$.identity.epoch')=s.capture_epoch
                      AND json_extract(initial.event_json,'$.eventId')=initial.event_id
                      AND json_extract(initial.event_json,'$.expectedRevision')='0'
                      AND NOT EXISTS(
                          SELECT 1 FROM json_each(initial.receipt_json,'$.effectIds') id
                          WHERE NOT EXISTS(
                              SELECT 1 FROM engine_flow030_outbox o
                              WHERE o.system_id=s.system_id AND o.invocation_id=s.invocation_id
                                AND o.effect_id=id.value AND o.event_id=initial.event_id)) END)
            ) AS linked,
            EXISTS(SELECT 1 FROM engine_flow030_interruptions i WHERE i.system_id=s.system_id) AS interrupted,
            EXISTS(SELECT 1 FROM engine_stop_quarantine q WHERE q.system_id=s.system_id) AS quarantined
         FROM engine_start030_requests s
         LEFT JOIN engine_start_request_links l USING(system_id)
         LEFT JOIN engine_start030_entries e USING(system_id)
         LEFT JOIN engine_flow030_runs r ON r.system_id=s.system_id AND r.invocation_id=s.invocation_id
             AND r.snapshot_id=s.snapshot_id AND r.epoch=s.capture_epoch
         LEFT JOIN engine_flow030_events initial ON initial.system_id=s.system_id
             AND initial.invocation_id=s.invocation_id AND initial.event_id='start:enter'",
    )
}

// Decode only public fields. A malformed receipt cannot supply another run's
// identity, nor can it block the ready greeting or an unrelated lookup.
fn inventory_entry(row: &SqliteRow) -> Option<RunInventoryEntry> {
    if !row.try_get::<bool, _>("linked").ok()? {
        return None;
    }
    let source: EngineSourceRevision =
        serde_json::from_str(row.try_get("source_json").ok()?).ok()?;
    let requested: EngineSourceRevision =
        serde_json::from_str(row.try_get("requested_source").ok()?).ok()?;
    let receipt: start030::StartReceipt030 =
        serde_json::from_str(row.try_get("receipt_json").ok()?).ok()?;
    let identity = &receipt.identity;
    if identity.system_start_id != row.try_get::<&str, _>("system_id").ok()?
        || identity.flow_invocation_id != row.try_get::<&str, _>("invocation_id").ok()?
        || identity.snapshot_id != row.try_get::<&str, _>("snapshot_id").ok()?
        || identity.epoch != row.try_get::<&str, _>("capture_epoch").ok()?
        || source != requested
        || !receipt.matches_enter(
            row.try_get::<Option<&str>, _>("delivery_id")
                .ok()?
                .is_some(),
            row.try_get("enter_receipt").ok()?,
        )
    {
        return None;
    }
    Some(RunInventoryEntry {
        request_id: row.try_get("request_id").ok()?,
        run: RunRecord {
            source,
            receipt,
            interrupted: row.try_get("interrupted").ok()?,
            stop_recovery_quarantined: row.try_get("quarantined").ok()?,
        },
    })
}
