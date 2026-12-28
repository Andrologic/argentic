//! Embedded SQLite uses one schema and transaction implementation in both modes.
use sha2::{Digest, Sha256};
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
    Connection, SqliteConnection, SqlitePool,
};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::Notify;

pub(crate) const BUSY_TIMEOUT: Duration = Duration::from_secs(30);

/// Initial engine-only schema equivalent to Macro after its migration 042.
/// Macro keeps its migration ledger and must not replay this initializer.
pub const INITIAL_SCHEMA: &str = include_str!("../assets/schema/post042.sql");
pub const SCHEMA_REVISION: &str = "standalone-025";
const LEGACY_REVISION: &str = "post-042";
const REVISION_SCHEMA: &str =
    "CREATE TABLE argentic_schema_revision (revision TEXT PRIMARY KEY NOT NULL)";
const LEDGER_SCHEMA: &str = "CREATE TABLE argentic_schema_migrations (
    id TEXT PRIMARY KEY NOT NULL,
    applied_at TEXT NOT NULL CHECK(datetime(applied_at) IS NOT NULL),
    checksum TEXT NOT NULL CHECK(length(checksum) = 64)
)";

// External embedders can still create this table when fencing an interruption.
pub(crate) const INTERRUPTION_CLOCK_SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS engine_flow030_interruption_clock (
    system_id TEXT PRIMARY KEY NOT NULL REFERENCES engine_flow030_interruptions(system_id),
    ticket_json TEXT CHECK(ticket_json IS NULL OR json_valid(ticket_json))
)";

// Also used by external embedders that opt in to session checkpoints.
pub(crate) const ARGENTIC_CHECKPOINT_SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS engine_argentic_session_checkpoints (
    system_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    owner_epoch TEXT NOT NULL,
    history BLOB NOT NULL CHECK(length(history) <= 67108864),
    PRIMARY KEY(system_id, invocation_id, activation_id),
    FOREIGN KEY(system_id, invocation_id, activation_id)
        REFERENCES engine_flow030_work_admissions(system_id, invocation_id, activation_id)
)";

pub(crate) const AGENT_MCP_HTTP_INTENTS_SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS engine_flow030_agent_mcp_http_intents (
    system_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    PRIMARY KEY(system_id, invocation_id, activation_id, attempt_id),
    FOREIGN KEY(system_id, invocation_id, activation_id)
        REFERENCES engine_flow030_work_admissions(system_id, invocation_id, activation_id)
)";

pub(crate) const ARGENTIC_PUBLICATION_SUMMARIES_SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS engine_argentic_publication_summaries (
    system_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    failed_operations INTEGER NOT NULL CHECK(failed_operations > 0),
    applied_changes INTEGER NOT NULL CHECK(applied_changes >= 0),
    planned_changes INTEGER NOT NULL CHECK(planned_changes >= failed_operations AND planned_changes >= applied_changes),
    PRIMARY KEY(system_id, invocation_id, activation_id),
    FOREIGN KEY(system_id, invocation_id, activation_id)
        REFERENCES engine_flow030_work_admissions(system_id, invocation_id, activation_id)
)";

pub(crate) const ARGENTIC_PUBLICATION_INTENTS_SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS engine_argentic_publication_intents (
    system_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    instance_id TEXT,
    planned_changes INTEGER NOT NULL CHECK(planned_changes > 0),
    PRIMARY KEY(system_id, invocation_id, activation_id),
    UNIQUE(system_id, invocation_id, instance_id),
    FOREIGN KEY(system_id, invocation_id, activation_id)
        REFERENCES engine_flow030_work_admissions(system_id, invocation_id, activation_id)
)";

const PRIVATE_MCP_SCHEMA: &str = include_str!("../assets/schema/private_mcp.sql");

const CALL_RECOVERY_SCHEMA: &str = include_str!("../assets/schema/call_recovery.sql");

const STOP_RESOLUTIONS_SCHEMA: &str = include_str!("../assets/schema/stop_resolutions.sql");

pub(crate) const ARGENTIC_USAGE_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS engine_argentic_usage (
    system_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    entry_json TEXT NOT NULL CHECK(json_valid(entry_json)),
    PRIMARY KEY(system_id, invocation_id, activation_id, attempt_id, sequence),
    FOREIGN KEY(system_id, invocation_id, activation_id)
        REFERENCES engine_flow030_work_admissions(system_id, invocation_id, activation_id)
)";

const HUMAN_OBSERVATION_SCHEMA: &str = include_str!("../assets/schema/human_observation.sql");
const FLOW_EVENT_RECORDS_SCHEMA: &str = include_str!("../assets/schema/flow_event_records_v1.sql");
const CLOCK_CHECKPOINTS_SCHEMA: &str = include_str!("../assets/schema/clock_checkpoints_v1.sql");
const HUMAN_ANSWER_IDS_SCHEMA: &str = include_str!("../assets/schema/human_answer_ids.sql");
const STOP_QUARANTINE_SCHEMA: &str = include_str!("../assets/schema/stop_quarantine.sql");
const HUMAN_OBSERVATION_SEED: &str = "INSERT INTO engine_human_observation
    SELECT system_id, invocation_id, count(*), 0
    FROM engine_flow030_human_requests GROUP BY system_id, invocation_id";

struct Migration {
    id: &'static str,
    sql: &'static str,
    // A legacy release may have installed this entire group without a ledger.
    legacy_marker: Option<&'static str>,
    seed: &'static str,
}

impl Migration {
    const fn new(id: &'static str, sql: &'static str) -> Self {
        Self {
            id,
            sql,
            legacy_marker: None,
            seed: "",
        }
    }

    const fn legacy(mut self, marker: &'static str) -> Self {
        self.legacy_marker = Some(marker);
        self
    }

    const fn with_seed(mut self, seed: &'static str) -> Self {
        self.seed = seed;
        self
    }

    fn checksum(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(self.sql.replace("\r\n", "\n"));
        hash.update([0]);
        hash.update(self.seed.replace("\r\n", "\n"));
        format!("{:x}", hash.finalize())
    }

    async fn apply(&self, db: &mut SqliteConnection) -> Result<(), sqlx::Error> {
        sqlx::raw_sql(self.sql).execute(&mut *db).await?;
        if !self.seed.is_empty() {
            sqlx::query(self.seed).execute(db).await?;
        }
        Ok(())
    }

    async fn record(&self, db: &mut SqliteConnection) -> Result<(), sqlx::Error> {
        sqlx::query("INSERT INTO argentic_schema_migrations VALUES(?,strftime('%Y-%m-%dT%H:%M:%fZ','now'),?)")
            .bind(self.id)
            .bind(self.checksum())
            .execute(db)
            .await?;
        Ok(())
    }
}

const PRIVATE_MCP_PREVIEW: Migration = Migration::new("015-private-mcp", PRIVATE_MCP_SCHEMA);
const PRIVATE_MCP_PREVIEW_PREFIX: usize = 14;

const MIGRATIONS: &[Migration] = &[
    Migration::new("001-post-042", INITIAL_SCHEMA),
    Migration::new("002-interruption-clock", INTERRUPTION_CLOCK_SCHEMA)
        .legacy("engine_flow030_interruption_clock"),
    Migration::new("003-session-checkpoints", ARGENTIC_CHECKPOINT_SCHEMA)
        .legacy("engine_argentic_session_checkpoints"),
    Migration::new("004-agent-mcp-http-intents", AGENT_MCP_HTTP_INTENTS_SCHEMA)
        .legacy("engine_flow030_agent_mcp_http_intents"),
    Migration::new(
        "005-publication-summaries",
        ARGENTIC_PUBLICATION_SUMMARIES_SCHEMA,
    )
    .legacy("engine_argentic_publication_summaries"),
    Migration::new(
        "006-publication-intents",
        ARGENTIC_PUBLICATION_INTENTS_SCHEMA,
    )
    .legacy("engine_argentic_publication_intents"),
    Migration::new("007-human-observation", HUMAN_OBSERVATION_SCHEMA)
        .legacy("engine_human_observation")
        .with_seed(HUMAN_OBSERVATION_SEED),
    Migration::new("008-flow-event-records", FLOW_EVENT_RECORDS_SCHEMA)
        .legacy("engine_flow030_event_records_v1"),
    Migration::new("009-clock-checkpoints", CLOCK_CHECKPOINTS_SCHEMA)
        .legacy("engine_flow030_clock_checkpoints_v1"),
    Migration::new("010-human-answer-ids", HUMAN_ANSWER_IDS_SCHEMA),
    Migration::new("011-stop-quarantine", STOP_QUARANTINE_SCHEMA),
    Migration::new("012-call-recovery", CALL_RECOVERY_SCHEMA)
        .legacy("engine_flow030_call_recovery"),
    Migration::new("013-stop-resolutions", STOP_RESOLUTIONS_SCHEMA)
        .legacy("engine_flow030_stop_resolutions"),
    Migration::new("014-argentic-usage", ARGENTIC_USAGE_SCHEMA).legacy("engine_argentic_usage"),
    Migration::new(
        "015-previous-owners",
        include_str!("../assets/schema/previous_owners.sql"),
    ),
    Migration::new(
        "016-retain-previous-owners",
        include_str!("../assets/schema/retain_previous_owners.sql"),
    ),
    Migration::new("017-private-mcp", PRIVATE_MCP_SCHEMA),
    Migration::new(
        "018-run-changes",
        include_str!("../assets/schema/run_changes.sql"),
    ),
    Migration::new(
        "019-observation-coverage",
        include_str!("../assets/schema/observation_coverage.sql"),
    ),
    Migration::new(
        "020-executor-failures",
        include_str!("../assets/schema/executor_failures.sql"),
    ),
    Migration::new(
        "021-codex-bindings",
        include_str!("../assets/schema/codex_bindings.sql"),
    ),
    Migration::new(
        "022-codex-profile",
        include_str!("../assets/schema/codex_profile.sql"),
    ),
    Migration::new(
        "023-human-event-request",
        include_str!("../assets/schema/human_event_request.sql"),
    ),
    Migration::new(
        "024-start-request-links",
        include_str!("../assets/schema/start_request_links.sql"),
    ),
    Migration::new(
        "025-argentic-run-checkpoints",
        include_str!("../assets/schema/argentic_run_checkpoints.sql"),
    ),
];

#[cfg(test)]
const DROP_CLOCK_CHECKPOINTS: &str = "DROP INDEX engine_flow030_clock_answers_v1;
    DROP INDEX engine_flow030_live_clock_requests_v1;
    DROP INDEX engine_flow030_live_clock_works_v1;
    DROP TABLE engine_flow030_clock_checkpoints_v1;
    DROP TABLE engine_flow030_clock_deltas_v1";

#[cfg(test)]
pub(crate) async fn use_legacy_clock_schema(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(DROP_CLOCK_CHECKPOINTS).execute(pool).await?;
    Ok(())
}

pub(crate) async fn has_flow_event_records(db: &mut SqliteConnection) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_flow030_event_records_v1')",
    )
    .fetch_one(db)
    .await
}

pub(crate) async fn has_clock_checkpoints(db: &mut SqliteConnection) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_flow030_clock_checkpoints_v1')",
    )
    .fetch_one(db)
    .await
}

// Embedded hosts run this at startup, before any work or clock tick can read
// the schema. Standalone pools get these tables from the migration ledger.
pub(crate) async fn prepare_argentic_journals(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    let mut connection = pool.acquire().await?;
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN (
            'engine_argentic_publication_intents', 'engine_argentic_publication_summaries',
            'engine_argentic_usage', 'engine_flow030_private_mcp'
         )",
    )
    .fetch_one(&mut *connection)
    .await?;
    if count != 4 {
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(ARGENTIC_PUBLICATION_INTENTS_SCHEMA)
            .execute(&mut *tx)
            .await?;
        sqlx::query(ARGENTIC_PUBLICATION_SUMMARIES_SCHEMA)
            .execute(&mut *tx)
            .await?;
        sqlx::query(ARGENTIC_USAGE_SCHEMA).execute(&mut *tx).await?;
        sqlx::query(PRIVATE_MCP_SCHEMA).execute(&mut *tx).await?;
        tx.commit().await?;
    }
    Ok(())
}

pub(crate) async fn has_human_observation(db: &mut SqliteConnection) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_human_observation')",
    )
    .fetch_one(db)
    .await
}

fn options() -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .foreign_keys(true)
        .synchronous(SqliteSynchronous::Full)
        .busy_timeout(BUSY_TIMEOUT)
}
async fn connect(options: SqliteConnectOptions) -> Result<SqlitePool, sqlx::Error> {
    connect_observed(options, None, 1).await
}

async fn connect_observed(
    options: SqliteConnectOptions,
    changed: Option<Arc<Notify>>,
    min_connections: u32,
) -> Result<SqlitePool, sqlx::Error> {
    // memdb needs a live connection. For files connect_with already opens
    // one eagerly. A background minimum can race that first connection on
    // PRAGMA journal_mode=WAL, which fails with SQLITE_BUSY on an empty file.
    let mut pool = SqlitePoolOptions::new()
        .min_connections(min_connections)
        .max_connections(4)
        .max_lifetime(None)
        .idle_timeout(None);
    if let Some(changed) = changed {
        pool = pool.after_connect(move |db, _| {
            let changed = changed.clone();
            Box::pin(async move {
                // This hint can arrive before COMMIT is visible or even before
                // a rollback. A subscriber only delivers committed index rows.
                db.lock_handle().await?.set_commit_hook(move || {
                    // A single waiting reader dispatches for all observers.
                    // Keep a permit across handoffs between readers.
                    changed.notify_one();
                    true
                });
                Ok(())
            })
        });
    }
    pool.connect_with(options).await
}
async fn initialize(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    let objects: i64 = sqlx::query_scalar("SELECT count(*) FROM sqlite_schema")
        .fetch_one(&mut *tx)
        .await?;
    if objects != 0 {
        return Err(sqlx::Error::Protocol(
            "Standalone engine initialization requires an empty database".into(),
        ));
    }
    sqlx::query(REVISION_SCHEMA).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO argentic_schema_revision VALUES (?)")
        .bind(SCHEMA_REVISION)
        .execute(&mut *tx)
        .await?;
    sqlx::query(LEDGER_SCHEMA).execute(&mut *tx).await?;
    for migration in MIGRATIONS {
        migration.apply(&mut tx).await?;
        migration.record(&mut tx).await?;
    }
    tx.commit().await
}

/// New, isolated in-memory SQLite database shared by this pool's connections.
/// The bundled SQLite `memdb` VFS defaults to a 1 GiB limit per database.
pub async fn memory() -> Result<SqlitePool, sqlx::Error> {
    // The memdb VFS shares the database without sharing SQLite's page cache.
    // Its database-level locks let the busy handler arbitrate concurrent
    // transactions without shared-cache table lock cycles.
    let pool = connect(
        options()
            .filename(format!("/argentic-{}", uuid::Uuid::new_v4()))
            .vfs("memdb")
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Memory),
    )
    .await?;
    initialize(&pool).await?;
    Ok(pool)
}

/// Validate existing private storage before SQLite can read or create sidecars.
#[cfg(unix)]
pub(crate) fn require_private(
    path: &Path,
    metadata: &std::fs::Metadata,
    mode: u32,
) -> crate::persistence::Result<()> {
    use std::os::unix::fs::MetadataExt;
    // SAFETY: geteuid has no arguments or memory preconditions.
    let expected_uid = unsafe { libc::geteuid() };
    let uid = metadata.uid();
    let actual_mode = metadata.mode() & 0o7777;
    if uid != expected_uid || actual_mode != mode {
        return Err(crate::persistence::failure(
            "PERMISSION",
            "data",
            &format!(
                "Standalone storage {path:?}: expected UID {expected_uid} and mode {mode:04o}, found UID {uid} and mode {actual_mode:04o}"
            ),
        ));
    }
    Ok(())
}

pub(crate) async fn open_standalone(
    path: &Path,
    changed: Arc<Notify>,
) -> crate::persistence::Result<SqlitePool> {
    let mut exists = false;
    for candidate in [
        path.to_path_buf(),
        path.with_extension("sqlite-wal"),
        path.with_extension("sqlite-shm"),
        path.with_extension("sqlite-journal"),
    ] {
        match std::fs::symlink_metadata(&candidate) {
            Ok(metadata) => {
                if !metadata.is_file() {
                    return Err(crate::persistence::failure(
                        "PERMISSION",
                        "data",
                        &format!("Standalone database path {candidate:?} must be a regular file"),
                    ));
                }
                #[cfg(unix)]
                require_private(&candidate, &metadata, 0o600)?;
                #[cfg(windows)]
                crate::standalone::windows_storage::require_private_file(&candidate)?;
                exists |= candidate == path;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(sqlx::Error::Io(e).into()),
        }
    }
    if !exists {
        return Ok(create_observed(path, Some(changed)).await?);
    }
    // Check read-only first so an incompatible populated database is untouched.
    let mut reader =
        SqliteConnection::connect_with(&options().filename(path).read_only(true)).await?;
    let empty: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM sqlite_schema)")
        .fetch_one(&mut reader)
        .await?;
    reader.close().await?;
    if empty {
        // The standalone lock is held. initialize rechecks emptiness inside
        // BEGIN IMMEDIATE before submitting any schema changes.
        Ok(create_observed(path, Some(changed)).await?)
    } else {
        open_observed(path, Some(changed))
            .await
            .map_err(|error| match error {
                sqlx::Error::Protocol(message) => {
                    crate::persistence::failure("STORAGE_SCHEMA", "data", &message)
                }
                other => other.into(),
            })
    }
}

/// Initialize a new standalone file database. Existing Macro databases are
/// migrated by Macro and attached to Engine explicitly, never initialized here.
pub async fn create_file(path: &Path) -> Result<SqlitePool, sqlx::Error> {
    create_observed(path, None).await
}

async fn create_observed(
    path: &Path,
    changed: Option<Arc<Notify>>,
) -> Result<SqlitePool, sqlx::Error> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // SQLite inherits the database mode when it creates WAL/SHM files.
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
        {
            Ok(_) => (),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
            Err(e) => return Err(e.into()),
        }
    }
    let pool = connect_observed(
        options()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal),
        changed,
        0,
    )
    .await?;
    initialize(&pool).await?;
    Ok(pool)
}

/// Validate and upgrade only standalone databases. Callers must exclude other
/// application processes. Macro uses its own migration history and opener.
pub async fn open_file(path: &Path) -> Result<SqlitePool, sqlx::Error> {
    open_observed(path, None).await
}

async fn open_observed(
    path: &Path,
    changed: Option<Arc<Notify>>,
) -> Result<SqlitePool, sqlx::Error> {
    let mut reader =
        SqliteConnection::connect_with(&options().filename(path).read_only(true)).await?;
    let mut snapshot = reader.begin().await?;
    validate_existing(&mut snapshot).await?;
    snapshot.commit().await?;
    reader.close().await?;

    let pool = connect_observed(
        options().filename(path).create_if_missing(false),
        changed,
        0,
    )
    .await?;
    // Verify the same snapshot we upgrade. The revision, all changes and all
    // ledger rows commit together, including adoption of any legacy groups.
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    match validate_existing(&mut tx).await? {
        StandaloneSchema::Legacy(installed) => {
            sqlx::query(LEDGER_SCHEMA).execute(&mut *tx).await?;
            for (migration, present) in MIGRATIONS.iter().zip(installed) {
                if !present {
                    migration.apply(&mut tx).await?;
                }
                migration.record(&mut tx).await?;
            }
            set_current_revision(&mut tx).await?;
        }
        StandaloneSchema::PrivateMcpPreview => {
            let owners = &MIGRATIONS[PRIVATE_MCP_PREVIEW_PREFIX..PRIVATE_MCP_PREVIEW_PREFIX + 2];
            for migration in owners {
                migration.apply(&mut tx).await?;
                migration.record(&mut tx).await?;
            }
            // The preview already installed the identical MCP table.
            sqlx::query("UPDATE argentic_schema_migrations SET id='017-private-mcp' WHERE id=?")
                .bind(PRIVATE_MCP_PREVIEW.id)
                .execute(&mut *tx)
                .await?;
            for migration in &MIGRATIONS[PRIVATE_MCP_PREVIEW_PREFIX + 3..] {
                migration.apply(&mut tx).await?;
                migration.record(&mut tx).await?;
            }
            set_current_revision(&mut tx).await?;
        }
        StandaloneSchema::Versioned(applied) if applied < MIGRATIONS.len() => {
            for migration in &MIGRATIONS[applied..] {
                migration.apply(&mut tx).await?;
                migration.record(&mut tx).await?;
            }
            set_current_revision(&mut tx).await?;
        }
        StandaloneSchema::Versioned(_) => {}
    }
    tx.commit().await?;
    drop(connection);
    Ok(pool)
}

async fn set_current_revision(db: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE argentic_schema_revision SET revision=?")
        .bind(SCHEMA_REVISION)
        .execute(db)
        .await?;
    Ok(())
}

enum StandaloneSchema {
    Legacy(Vec<bool>),
    Versioned(usize),
    PrivateMcpPreview,
}

type SchemaObject = (String, String, String, String);

async fn schema_objects(db: &mut SqliteConnection) -> Result<Vec<SchemaObject>, sqlx::Error> {
    let mut objects: Vec<SchemaObject> = sqlx::query_as(
        "SELECT type,name,tbl_name,coalesce(sql,'') FROM sqlite_schema
         WHERE name NOT GLOB 'sqlite_*' ORDER BY type,name",
    )
    .fetch_all(db)
    .await?;
    for (_, _, _, sql) in &mut objects {
        *sql = sql.replace("\r\n", "\n");
    }
    Ok(objects)
}

async fn validate_existing(db: &mut SqliteConnection) -> Result<StandaloneSchema, sqlx::Error> {
    let actual = schema_objects(db).await?;
    let has = |needle| actual.iter().any(|(_, name, _, _)| name == needle);
    if !actual.iter().any(|(kind, name, _, sql)| {
        kind == "table" && name == "argentic_schema_revision" && sql == REVISION_SCHEMA
    }) {
        return Err(sqlx::Error::Protocol(
            "Missing or incompatible standalone schema revision table. Open a standalone Argentic data directory.".into(),
        ));
    }
    let revisions: Vec<String> =
        sqlx::query_scalar("SELECT revision FROM argentic_schema_revision")
            .fetch_all(&mut *db)
            .await?;
    let schema = match revisions.as_slice() {
        [revision] if revision == LEGACY_REVISION => StandaloneSchema::Legacy(
            MIGRATIONS
                .iter()
                .enumerate()
                .map(|(index, migration)| index == 0 || migration.legacy_marker.is_some_and(has))
                .collect(),
        ),
        [revision] if revision == "standalone-015" && has("engine_flow030_private_mcp") => {
            StandaloneSchema::PrivateMcpPreview
        }
        [revision] => StandaloneSchema::Versioned(
            revision
                .strip_prefix("standalone-")
                .and_then(|number| number.parse::<usize>().ok())
                .filter(|&version| {
                    (1..=MIGRATIONS.len()).contains(&version)
                        && revision == &format!("standalone-{version:03}")
                })
                .ok_or_else(|| sqlx::Error::Protocol(format!(
                    "Unsupported standalone schema revision. Use the host version that wrote the database, or restore a compatible backup. This host supports revisions through {SCHEMA_REVISION}."
                )))?,
        ),
        _ => return Err(sqlx::Error::Protocol(
            "Invalid standalone schema revision. The revision table must have exactly one row.".into(),
        )),
    };
    let mut expected = SqliteConnection::connect("sqlite::memory:").await?;
    sqlx::query(REVISION_SCHEMA).execute(&mut expected).await?;
    if !matches!(schema, StandaloneSchema::Legacy(_)) {
        sqlx::query(LEDGER_SCHEMA).execute(&mut expected).await?;
    }
    let installed: Vec<&Migration> = match &schema {
        StandaloneSchema::Legacy(installed) => MIGRATIONS
            .iter()
            .zip(installed)
            .filter_map(|(migration, present)| present.then_some(migration))
            .collect(),
        StandaloneSchema::Versioned(applied) => MIGRATIONS[..*applied].iter().collect(),
        StandaloneSchema::PrivateMcpPreview => MIGRATIONS[..PRIVATE_MCP_PREVIEW_PREFIX]
            .iter()
            .chain(std::iter::once(&PRIVATE_MCP_PREVIEW))
            .collect(),
    };
    for migration in &installed {
        sqlx::raw_sql(migration.sql).execute(&mut expected).await?;
    }
    if actual != schema_objects(&mut expected).await? {
        return Err(sqlx::Error::Protocol(
            "Incompatible standalone engine schema. Restore a compatible backup or use the host version that wrote it.".into(),
        ));
    }
    expected.close().await?;
    if matches!(schema, StandaloneSchema::Legacy(_)) {
        return Ok(schema);
    }

    let ledger: Vec<(String, String, bool)> = sqlx::query_as(
        "SELECT id,checksum,datetime(applied_at) IS NOT NULL
         FROM argentic_schema_migrations ORDER BY id",
    )
    .fetch_all(db)
    .await?;
    if ledger.len() != installed.len()
        || ledger
            .iter()
            .zip(installed)
            .any(|((id, checksum, dated), migration)| {
                id != migration.id || checksum != &migration.checksum() || !dated
            })
    {
        return Err(sqlx::Error::Protocol(
            "Standalone migration ledger differs from this host. Use the host version that wrote it or restore a compatible backup.".into(),
        ));
    }
    Ok(schema)
}

#[cfg(test)]
pub(crate) fn changes_rollback_sql() -> &'static str {
    let (_, section) = include_str!("../HOST.md")
        .split_once("### Roll back to standalone-017")
        .unwrap();
    section
        .split("```sql")
        .nth(1)
        .unwrap()
        .split_once("```")
        .unwrap()
        .0
}

#[cfg(test)]
pub(crate) fn ledger_rollback_sql() -> &'static str {
    let (_, section) = include_str!("../HOST.md")
        .split_once("### Roll back the migration ledger")
        .unwrap();
    let sql = section.split("```sql").nth(2).unwrap();
    sql.trim_start_matches(['\r', '\n'])
        .split_once("```")
        .unwrap()
        .0
}

#[cfg(test)]
pub(crate) fn previous_release_rollback_sql() -> &'static str {
    let (_, section) = include_str!("../HOST.md")
        .split_once("### Roll back to standalone-011")
        .unwrap();
    let sql = section.split("```sql").nth(2).unwrap();
    sql.trim_start_matches(['\r', '\n'])
        .split_once("```")
        .unwrap()
        .0
}

#[cfg(test)]
pub(crate) fn journal_rollback_sql() -> &'static str {
    let (_, section) = include_str!("../HOST.md")
        .split_once("### Roll back journal tables")
        .unwrap();
    // The section has the check query first, then the rollback script.
    let sql = section.split("```sql").nth(2).unwrap();
    let sql = sql.trim_start_matches(['\r', '\n']);
    sql.split_once("```").unwrap().0
}

#[cfg(test)]
pub(crate) fn human_observation_rollback_sql() -> &'static str {
    let (_, section) = include_str!("../HOST.md")
        .split_once("### Roll back human observation indexes")
        .unwrap();
    // Windows checkouts may convert HOST.md to CRLF line endings.
    let sql = section.split_once("```sql").unwrap().1;
    let sql = sql.trim_start_matches(['\r', '\n']);
    sql.split_once("```").unwrap().0
}

#[cfg(test)]
mod tests {
    use super::*;

    // Existing data directories record these checksums. Editing a migration's
    // SQL makes every upgraded directory fail with "migration ledger differs",
    // so a change here must come with a new migration instead.
    const PINNED_MIGRATION_CHECKSUMS: &[(&str, &str)] = &[
        (
            "001-post-042",
            "222af9120fc510cbf7b350b3e859a7fd3245610241fa9eeb09d096ce2f339373",
        ),
        (
            "002-interruption-clock",
            "724875f56cd3000cae95427b3034bd21a6372c8ee2a34e9f9abd94d616a80dd3",
        ),
        (
            "003-session-checkpoints",
            "a7646e430a14feb38ee7e0cb4a620f07b5523873db860808923086cc8492cc96",
        ),
        (
            "004-agent-mcp-http-intents",
            "4a686c2eed29bec3e3b79d6140e3c750b207c29e962bf9496dc171db3ad9c68b",
        ),
        (
            "005-publication-summaries",
            "4f2749ca969f2d5455155f329dc25ae90ef2e41c88d314e5d8f6f62e9a0d335b",
        ),
        (
            "006-publication-intents",
            "0a7e7a8cf7a6f0a6de70169b4899b031a5f567fc7f16b367ccf282314294d725",
        ),
        (
            "007-human-observation",
            "ba7effc9dcb2a774367656f85fcd58e4933d050c135a3e5df51ab7edc1522260",
        ),
        (
            "008-flow-event-records",
            "f203b5c8483e700aa51491f62a763c092937a4500816c6e58aea56757d4e7010",
        ),
        (
            "009-clock-checkpoints",
            "12a7e6ee41ce7b3ed783f0e05bb0df56b95916d8a7cc87d0d4d88a5783cc38a0",
        ),
        (
            "010-human-answer-ids",
            "52beee1ff25382bf0cdc76a02d044bc93e5e2b0def5593a74c48020e5d436afc",
        ),
        (
            "011-stop-quarantine",
            "9c1b8b45273fc2c3a0a3f6cd9a222b632698974ca92a579e796343e5a07fd8e4",
        ),
        (
            "012-call-recovery",
            "0e33f422dd332975ea45f60d03af9a933d5378e418938ecfa535e6585a0f9572",
        ),
        (
            "013-stop-resolutions",
            "7821c049f1b0fd6cb81bfb75af3bb27380859906790d82871b4c4eccf47093ef",
        ),
        (
            "014-argentic-usage",
            "2f4f47fc6a13379afea9fdb7e4a82c9943bb9f401023ff623a33326bced5b396",
        ),
        (
            "015-previous-owners",
            "7c75685a09c41948e76dcfe4291b2bfccd02d23d2a3f20e4d1d6b2bc0a2bf6eb",
        ),
        (
            "016-retain-previous-owners",
            "73d0dab92104878e82738dcf8c198297382fea6b398f3ae2c03d70688194cb78",
        ),
        (
            "017-private-mcp",
            "fa2024067d38c114ac964aafb979ccfec52aa27606dd0ed09215386715caa306",
        ),
        (
            "018-run-changes",
            "0787cd5280beb0888b4ae8d3109a40131ebfb569054b44a401ddd177f5d21eff",
        ),
        (
            "019-observation-coverage",
            "ec76c836248c14d7cb510043a4e1efbf79e471976b78636de86623c95e1744d7",
        ),
        (
            "020-executor-failures",
            "ecc3d0bb0304b2ee22cdc1d86704ae55a2550e8a6db0be0f64e4944039324fb6",
        ),
        (
            "021-codex-bindings",
            "74b06d3c93d10708216a229e1286ac37561945067e6d5a157a1e6fc7d326e52c",
        ),
        (
            "022-codex-profile",
            "4aab94c155d4f066001a561de20c4ef2a061d726fba45e72e1c649ed0b18c401",
        ),
        (
            "023-human-event-request",
            "0835838f6e643ed0f9b43e6f250a26605e93357f047afd9f279c67c470d1b8f0",
        ),
        (
            "024-start-request-links",
            "3ca6d8523bd033586184401f31ddfbbba66c0daa56e881580a8bc411c7872511",
        ),
        (
            "025-argentic-run-checkpoints",
            "30c6507275cfde24785f32f965ab77bbe9a3eae25c78c41c60597f1f7ab99e78",
        ),
    ];

    #[test]
    fn migration_checksums_are_pinned() {
        let actual: Vec<(&str, String)> = MIGRATIONS
            .iter()
            .map(|migration| (migration.id, migration.checksum()))
            .collect();
        let pinned: Vec<(&str, String)> = PINNED_MIGRATION_CHECKSUMS
            .iter()
            .map(|(id, checksum)| (*id, checksum.to_string()))
            .collect();
        assert_eq!(actual, pinned);
    }

    async fn begin_legacy_file(
        path: &Path,
    ) -> (SqlitePool, sqlx::Transaction<'static, sqlx::Sqlite>) {
        // Keep the legacy fixture independent of the current initializer.
        let pool = connect(options().filename(path).create_if_missing(true))
            .await
            .unwrap();
        let mut fixture = pool.begin().await.unwrap();
        sqlx::raw_sql(INITIAL_SCHEMA)
            .execute(&mut *fixture)
            .await
            .unwrap();
        sqlx::query(REVISION_SCHEMA)
            .execute(&mut *fixture)
            .await
            .unwrap();
        sqlx::query("INSERT INTO argentic_schema_revision VALUES ('post-042')")
            .execute(&mut *fixture)
            .await
            .unwrap();
        // Commit the schema and the scenario's seed data together before reopening.
        (pool, fixture)
    }

    async fn assert_current_ledger(pool: &SqlitePool) {
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            SCHEMA_REVISION,
            format!("standalone-{:03}", MIGRATIONS.len())
        );
        assert!(matches!(
            validate_existing(&mut connection).await.unwrap(),
            StandaloneSchema::Versioned(applied) if applied == MIGRATIONS.len()
        ));
    }

    #[tokio::test]
    async fn fresh_file_has_a_complete_migration_ledger() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let pool = create_file(&path).await.unwrap();
        assert_eq!(pool.options().get_min_connections(), 0);
        assert_current_ledger(&pool).await;
        pool.close().await;
        let pool = open_file(&path).await.unwrap();
        assert_eq!(pool.options().get_min_connections(), 0);
        assert_current_ledger(&pool).await;
    }

    #[tokio::test]
    async fn only_memory_needs_a_permanent_connection() {
        let pool = memory().await.unwrap();
        assert_eq!(pool.options().get_min_connections(), 1);
        assert_current_ledger(&pool).await;
    }

    #[tokio::test]
    async fn upgrade_adopts_lazily_created_stop_recovery_rows() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let (pool, mut fixture) = begin_legacy_file(&path).await;
        sqlx::raw_sql(CALL_RECOVERY_SCHEMA)
            .execute(&mut *fixture)
            .await
            .unwrap();
        sqlx::raw_sql(STOP_RESOLUTIONS_SCHEMA)
            .execute(&mut *fixture)
            .await
            .unwrap();
        sqlx::raw_sql(
            "INSERT INTO engine_flow030_runs VALUES('system','flow','snapshot','epoch','{}','{}','{}');
             INSERT INTO engine_flow030_events VALUES('system','flow','event','{}','{}',NULL);
             INSERT INTO engine_flow030_outbox VALUES('system','flow','effect','event','{}','owner','pending',NULL);
             INSERT INTO engine_flow030_calls VALUES('system','flow','work','effect','call','{}','launched','{}',NULL,NULL);
             INSERT INTO engine_flow030_system_stop_requests VALUES('stop','system','flow','owner','generation','{}','{}','event');
             INSERT INTO engine_flow030_call_recovery VALUES('call',NULL,'transportJoined');
             INSERT INTO engine_flow030_stop_resolutions VALUES('system','flow','stop','{}');",
        )
        .execute(&mut *fixture)
        .await
        .unwrap();
        fixture.commit().await.unwrap();
        pool.close().await;

        let pool = open_file(&path).await.unwrap();
        assert_current_ledger(&pool).await;
        let recovery: (String, String) =
            sqlx::query_as("SELECT call_id,physical_end FROM engine_flow030_call_recovery")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(recovery, ("call".into(), "transportJoined".into()));
        let disposition: (String, String) =
            sqlx::query_as("SELECT system_id,stop_request_id FROM engine_flow030_stop_resolutions")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(disposition, ("system".into(), "stop".into()));
    }

    #[tokio::test]
    async fn upgrade_backfills_legacy_requests_without_changing_their_history() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let (pool, mut fixture) = begin_legacy_file(&path).await;
        sqlx::raw_sql(
            "INSERT INTO engine_flow030_runs VALUES('system','flow','snapshot','epoch','{}','{}','{}');
             INSERT INTO engine_flow030_clock(system_id,invocation_id,owner_epoch,generation,observed_ms)
             VALUES('system','flow','owner','generation','1');
             INSERT INTO engine_flow030_human_requests(
                 system_id,invocation_id,request_id,kind,work_ids_json,payload_json,opened_ms,deadline_json
             ) VALUES('system','flow','one','approval','[]','{}','0','{}');",
        )
        .execute(&mut *fixture)
        .await
        .unwrap();
        fixture.commit().await.unwrap();
        pool.close().await;

        for _ in 0..2 {
            let pool = open_file(&path).await.unwrap();
            assert_current_ledger(&pool).await;
            let metadata: (i64, i64) =
                sqlx::query_as("SELECT request_count,revision FROM engine_human_observation")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(metadata, (1, 0));
            let retained: String =
                sqlx::query_scalar("SELECT request_id FROM engine_flow030_human_requests")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(retained, "one");
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn adopts_existing_legacy_groups_and_installs_missing_groups() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let (pool, mut fixture) = begin_legacy_file(&path).await;
        for sql in [
            HUMAN_OBSERVATION_SCHEMA,
            CLOCK_CHECKPOINTS_SCHEMA,
            ARGENTIC_CHECKPOINT_SCHEMA,
        ] {
            sqlx::raw_sql(sql).execute(&mut *fixture).await.unwrap();
        }
        sqlx::query("INSERT INTO engine_human_observation VALUES('system','flow',1,27)")
            .execute(&mut *fixture)
            .await
            .unwrap();
        fixture.commit().await.unwrap();
        pool.close().await;

        let pool = open_file(&path).await.unwrap();
        assert_current_ledger(&pool).await;
        let revision: i64 = sqlx::query_scalar("SELECT revision FROM engine_human_observation")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(revision, 27);
    }

    #[tokio::test]
    async fn upgrade_preserves_start_links_and_finds_displaced_preexisting_keys() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let (pool, mut fixture) = begin_legacy_file(&path).await;
        sqlx::raw_sql(
            r#"INSERT INTO engine_flow030_runs VALUES
               ('a','flow','snapshot','epoch','{}','{}','{}'),
               ('b','flow','snapshot','epoch','{}','{}','{}');
               INSERT INTO engine_start030_requests VALUES
               ('moved','{"requestId":"old"}','a','flow','snapshot','epoch','{}','{}'),
               ('ok','{"requestId":"ok"}','b','flow','snapshot','epoch','{}','{}');"#,
        )
        .execute(&mut *fixture)
        .await
        .unwrap();
        fixture.commit().await.unwrap();
        pool.close().await;
        for _ in 0..2 {
            let pool = open_file(&path).await.unwrap();
            let mut db = pool.acquire().await.unwrap();
            let keys: Vec<(String, String)> = sqlx::query_as(
                "SELECT system_id,request_id FROM engine_start_request_links ORDER BY system_id",
            )
            .fetch_all(&mut *db)
            .await
            .unwrap();
            assert_eq!(
                keys,
                [("a".into(), "moved".into()), ("b".into(), "ok".into())]
            );
            use crate::persistence::start030::check_request_key;
            assert_eq!(
                check_request_key(&mut db, "old").await.unwrap_err().code,
                "CORRELATION"
            );
            check_request_key(&mut db, "ok").await.unwrap();
            check_request_key(&mut db, "unused").await.unwrap();
            for mutation in [
                "DELETE FROM engine_start_request_links WHERE system_id='a'",
                "UPDATE engine_start_request_links SET request_id='new' WHERE system_id='a'",
            ] {
                assert!(sqlx::query(mutation).execute(&mut *db).await.is_err());
            }
            drop(db);
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn resumes_from_a_verified_ledger_prefix_without_rewriting_history() {
        let temp = tempfile::tempdir().unwrap();
        const HISTORY: &str =
            "SELECT id, applied_at, checksum FROM argentic_schema_migrations ORDER BY id";
        for prefix in [1, 11, 17, 18, 19, 20, 21, 22, 23, 24] {
            let revision = format!("standalone-{prefix:03}");
            let path = temp.path().join(format!("{revision}.sqlite"));
            let (pool, mut fixture) = begin_legacy_file(&path).await;
            sqlx::query(LEDGER_SCHEMA)
                .execute(&mut *fixture)
                .await
                .unwrap();
            for migration in &MIGRATIONS[1..prefix] {
                migration.apply(&mut fixture).await.unwrap();
            }
            sqlx::query("UPDATE argentic_schema_revision SET revision=?")
                .bind(&revision)
                .execute(&mut *fixture)
                .await
                .unwrap();
            let mut original = Vec::new();
            for &(id, checksum) in &PINNED_MIGRATION_CHECKSUMS[..prefix] {
                let timestamp = "2026-01-01T00:00:00.000Z";
                sqlx::query("INSERT INTO argentic_schema_migrations VALUES(?,?,?)")
                    .bind(id)
                    .bind(timestamp)
                    .bind(checksum)
                    .execute(&mut *fixture)
                    .await
                    .unwrap();
                original.push((id.to_owned(), timestamp.to_owned(), checksum.to_owned()));
            }
            fixture.commit().await.unwrap();
            pool.close().await;

            let pool = open_file(&path).await.unwrap();
            assert_current_ledger(&pool).await;
            let upgraded: Vec<(String, String, String)> =
                sqlx::query_as(HISTORY).fetch_all(&pool).await.unwrap();
            assert_eq!(upgraded[..prefix], original);
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn tampered_ledger_and_incomplete_legacy_groups_are_refused_read_only() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let pool = create_file(&path).await.unwrap();
        sqlx::query("UPDATE argentic_schema_migrations SET checksum=hex(zeroblob(32)) WHERE id='007-human-observation'")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        let before = std::fs::read(&path).unwrap();
        let Err(error) = open_file(&path).await else {
            panic!("tampered ledger accepted")
        };
        assert!(error.to_string().contains("migration ledger"));
        assert_eq!(std::fs::read(&path).unwrap(), before);

        let path = temp.path().join("legacy.sqlite");
        let (pool, mut fixture) = begin_legacy_file(&path).await;
        sqlx::raw_sql(HUMAN_OBSERVATION_SCHEMA)
            .execute(&mut *fixture)
            .await
            .unwrap();
        sqlx::query("DROP INDEX engine_human_observation_submissions")
            .execute(&mut *fixture)
            .await
            .unwrap();
        fixture.commit().await.unwrap();
        pool.close().await;
        let before = std::fs::read(&path).unwrap();
        assert!(open_file(&path).await.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[tokio::test]
    async fn upgrades_the_published_private_mcp_preview_ledger() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let pool = create_file(&path).await.unwrap();
        sqlx::raw_sql(changes_rollback_sql())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(
            "DROP TABLE engine_flow030_previous_owners;
             DELETE FROM argentic_schema_migrations
                WHERE id IN ('015-previous-owners','016-retain-previous-owners');
             UPDATE argentic_schema_migrations SET id='015-private-mcp',applied_at='2026-12-09'
                WHERE id='017-private-mcp';
             UPDATE argentic_schema_revision SET revision='standalone-015';",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let pool = open_file(&path).await.unwrap();
        assert_current_ledger(&pool).await;
        let applied_at: String = sqlx::query_scalar(
            "SELECT applied_at FROM argentic_schema_migrations WHERE id='017-private-mcp'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(applied_at, "2026-12-09");
    }

    #[tokio::test]
    async fn previous_release_rollback_leaves_standalone_011_and_reupgrades() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let pool = create_file(&path).await.unwrap();
        sqlx::raw_sql(changes_rollback_sql())
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(previous_release_rollback_sql())
            .execute(&pool)
            .await
            .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let schema = validate_existing(&mut connection).await.unwrap();
        assert!(matches!(schema, StandaloneSchema::Versioned(11)));
        drop(connection);
        pool.close().await;
        let pool = open_file(&path).await.unwrap();
        assert_current_ledger(&pool).await;
    }

    #[tokio::test]
    async fn rollback_scripts_leave_a_valid_legacy_database() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let pool = create_file(&path).await.unwrap();
        for script in [
            changes_rollback_sql(),
            ledger_rollback_sql(),
            journal_rollback_sql(),
            human_observation_rollback_sql(),
        ] {
            sqlx::raw_sql(script).execute(&pool).await.unwrap();
        }
        let mut connection = pool.acquire().await.unwrap();
        let StandaloneSchema::Legacy(installed) = validate_existing(&mut connection).await.unwrap()
        else {
            panic!("rollback did not restore the legacy revision");
        };
        let missing: Vec<_> = MIGRATIONS
            .iter()
            .zip(installed)
            .filter_map(|(migration, present)| (!present).then_some(migration.id))
            .collect();
        assert_eq!(
            missing,
            [
                "007-human-observation",
                "008-flow-event-records",
                "009-clock-checkpoints",
                "010-human-answer-ids",
                "011-stop-quarantine",
                "012-call-recovery",
                "013-stop-resolutions",
                "014-argentic-usage",
                "015-previous-owners",
                "016-retain-previous-owners",
                "017-private-mcp",
                "018-run-changes",
                "019-observation-coverage",
                "020-executor-failures",
                "021-codex-bindings",
                "022-codex-profile",
                "023-human-event-request",
                "024-start-request-links",
                "025-argentic-run-checkpoints",
            ]
        );
        drop(connection);
        pool.close().await;
        let pool = open_file(&path).await.unwrap();
        assert_current_ledger(&pool).await;
    }

    #[tokio::test]
    async fn reopen_preserves_data_and_refuses_incompatible_storage_without_writes() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        assert!(open_file(&path).await.is_err());
        assert!(!path.exists());
        let pool = create_file(&path).await.unwrap();
        pool.close().await;
        let reopened = open_file(&path).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT revision FROM argentic_schema_revision")
                .fetch_one(&reopened)
                .await
                .unwrap(),
            SCHEMA_REVISION
        );
        sqlx::query("UPDATE argentic_schema_revision SET revision='future'")
            .execute(&reopened)
            .await
            .unwrap();
        reopened.close().await;
        let before = std::fs::read(&path).unwrap();
        assert!(open_file(&path).await.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let pool = connect(options().filename(&path)).await.unwrap();
        sqlx::query("UPDATE argentic_schema_revision SET revision='post-042'")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE macro_application_data(value TEXT)")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        let before = std::fs::read(&path).unwrap();
        assert!(open_file(&path).await.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let pool = connect(options().filename(&path)).await.unwrap();
        sqlx::query("DROP TABLE macro_application_data")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DROP TABLE engine_flow030_owners")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        assert!(open_file(&path).await.is_err());
    }
    #[tokio::test]
    async fn memory_pool_shares_connections_and_isolates_instances() {
        let first = memory().await.unwrap();
        let other = memory().await.unwrap();
        let mut writer = first.acquire().await.unwrap();
        let mut reader = first.acquire().await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
                .fetch_one(&mut *reader)
                .await
                .unwrap(),
            1
        );
        sqlx::query("CREATE TABLE pool_probe(value TEXT)")
            .execute(&mut *writer)
            .await
            .unwrap();
        sqlx::query("INSERT INTO pool_probe VALUES('shared')")
            .execute(&mut *writer)
            .await
            .unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT value FROM pool_probe")
                .fetch_one(&mut *reader)
                .await
                .unwrap(),
            "shared"
        );
        assert!(
            sqlx::query_scalar::<_, String>("SELECT value FROM pool_probe")
                .fetch_one(&other)
                .await
                .is_err()
        );
        drop(writer);
        drop(reader);
        tokio::task::yield_now().await;
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT value FROM pool_probe")
                .fetch_one(&first)
                .await
                .unwrap(),
            "shared"
        );
        first.close().await;
        other.close().await;
    }
    #[tokio::test]
    async fn file_and_memory_have_identical_engine_objects_and_enforce_foreign_keys() {
        let temp = tempfile::tempdir().unwrap();
        let file = create_file(&temp.path().join("engine.sqlite"))
            .await
            .unwrap();
        let memory = memory().await.unwrap();
        let query = "SELECT type,name,tbl_name,coalesce(sql,'') FROM sqlite_schema WHERE tbl_name LIKE 'engine_flow030_%' OR tbl_name LIKE 'engine_start030_%' ORDER BY type,name";
        let left: Vec<(String, String, String, String)> =
            sqlx::query_as(query).fetch_all(&file).await.unwrap();
        let right = sqlx::query_as::<_, (String, String, String, String)>(query)
            .fetch_all(&memory)
            .await
            .unwrap();
        assert_eq!(left, right);
        for pool in [&file, &memory] {
            assert!(
                sqlx::query("INSERT INTO engine_start030_entries VALUES('delivery','absent')")
                    .execute(pool)
                    .await
                    .is_err()
            );
            assert_eq!(
                sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
                    .fetch_one(pool)
                    .await
                    .unwrap(),
                1
            );
            assert!(initialize(pool).await.is_err());
        }
        file.close().await;
        memory.close().await;
    }
}
