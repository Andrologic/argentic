//! Embedded SQLite uses one schema and transaction implementation in both modes.
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
    Connection, SqliteConnection, SqlitePool,
};
use std::{path::Path, time::Duration};

/// Initial engine-only schema equivalent to Macro after its migration 042.
/// Macro keeps its migration ledger and must not replay this initializer.
pub const INITIAL_SCHEMA: &str = include_str!("../assets/schema/post042.sql");
pub const SCHEMA_REVISION: &str = "post-042";

// Created with the first fenced interruption. Embedded hosts and existing
// standalone files can retain the post-042 schema until recovery needs it.
pub(crate) const INTERRUPTION_CLOCK_SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS engine_flow030_interruption_clock (
    system_id TEXT PRIMARY KEY NOT NULL REFERENCES engine_flow030_interruptions(system_id),
    ticket_json TEXT CHECK(ticket_json IS NULL OR json_valid(ticket_json))
)";

// Opt-in: old standalone files retain their original schema until an
// Argentic executor first stages a checkpoint.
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

const ARGENTIC_PUBLICATION_SUMMARIES_SCHEMA: &str =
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

const ARGENTIC_PUBLICATION_INTENTS_SCHEMA: &str =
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

const HUMAN_OBSERVATION_SCHEMA: &str = include_str!("../assets/schema/human_observation.sql");
const FLOW_EVENT_RECORDS_SCHEMA: &str = include_str!("../assets/schema/flow_event_records_v1.sql");
const CLOCK_CHECKPOINTS_SCHEMA: &str = include_str!("../assets/schema/clock_checkpoints_v1.sql");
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

async fn prepare_journals(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    let mut connection = pool.acquire().await?;
    if !has_flow_event_records(&mut connection).await?
        || !has_clock_checkpoints(&mut connection).await?
    {
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::raw_sql(FLOW_EVENT_RECORDS_SCHEMA)
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(CLOCK_CHECKPOINTS_SCHEMA)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
    }
    Ok(())
}

// Run during storage startup, before any work or clock tick can read the schema.
pub(crate) async fn prepare_argentic_publication(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    let mut connection = pool.acquire().await?;
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN (
            'engine_argentic_publication_intents', 'engine_argentic_publication_summaries'
         )",
    )
    .fetch_one(&mut *connection)
    .await?;
    if count != 2 {
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(ARGENTIC_PUBLICATION_INTENTS_SCHEMA)
            .execute(&mut *tx)
            .await?;
        sqlx::query(ARGENTIC_PUBLICATION_SUMMARIES_SCHEMA)
            .execute(&mut *tx)
            .await?;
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

// Run only after standalone schema validation, under the exclusive host lock.
// A legacy file gets its initial count and indexes in the same transaction.
pub(crate) async fn prepare_human_observation(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    let mut connection = pool.acquire().await?;
    if has_human_observation(&mut connection).await? {
        return Ok(());
    }
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    sqlx::raw_sql(HUMAN_OBSERVATION_SCHEMA)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO engine_human_observation
         SELECT system_id, invocation_id, count(*), 0
         FROM engine_flow030_human_requests GROUP BY system_id, invocation_id",
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

fn options() -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .foreign_keys(true)
        .synchronous(SqliteSynchronous::Full)
        .busy_timeout(Duration::from_secs(30))
}
async fn connect(options: SqliteConnectOptions) -> Result<SqlitePool, sqlx::Error> {
    // Keep a connection alive for the entire pool lifetime, including idle runs.
    SqlitePoolOptions::new()
        .min_connections(1)
        .max_connections(4)
        .max_lifetime(None)
        .idle_timeout(None)
        .connect_with(options)
        .await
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
    sqlx::raw_sql(INITIAL_SCHEMA).execute(&mut *tx).await?;
    sqlx::query("CREATE TABLE argentic_schema_revision (revision TEXT PRIMARY KEY NOT NULL)")
        .execute(&mut *tx)
        .await?;
    sqlx::query("INSERT INTO argentic_schema_revision VALUES (?)")
        .bind(SCHEMA_REVISION)
        .execute(&mut *tx)
        .await?;
    tx.commit().await
}

/// New, isolated shared-memory SQLite database. Every connection in the pool
/// sees this database; another pool gets a different name and different data.
pub async fn memory() -> Result<SqlitePool, sqlx::Error> {
    let pool = memory_for_validation().await?;
    prepare_argentic_publication(&pool).await?;
    Ok(pool)
}

async fn memory_for_validation() -> Result<SqlitePool, sqlx::Error> {
    // SQLx gives sqlite::memory: a unique URI name shared by this pool's connections.
    let parsed: SqliteConnectOptions = "sqlite::memory:".parse()?;
    let pool = connect(
        parsed
            .foreign_keys(true)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(Duration::from_secs(30))
            .journal_mode(SqliteJournalMode::Memory),
    )
    .await?;
    initialize(&pool).await?;
    prepare_journals(&pool).await?;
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

pub(crate) async fn open_standalone(path: &Path) -> crate::persistence::Result<SqlitePool> {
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
        return Ok(create_file(path).await?);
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
        Ok(create_file(path).await?)
    } else {
        Ok(open_file(path).await?)
    }
}

/// Initialize a new standalone file database. Existing Macro databases are
/// migrated by Macro and attached to Engine explicitly, never initialized here.
pub async fn create_file(path: &Path) -> Result<SqlitePool, sqlx::Error> {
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
    let pool = connect(
        options()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal),
    )
    .await?;
    initialize(&pool).await?;
    prepare_journals(&pool).await?;
    prepare_argentic_publication(&pool).await?;
    Ok(pool)
}

/// Validate existing standalone storage before adding the journal tables.
/// Macro databases and unknown revisions are rejected read-only first.
pub async fn open_file(path: &Path) -> Result<SqlitePool, sqlx::Error> {
    let mut reader =
        SqliteConnection::connect_with(&options().filename(path).read_only(true)).await?;
    validate_existing(&mut reader).await?;
    reader.close().await?;
    let pool = connect(options().filename(path).create_if_missing(false)).await?;
    // Recheck the connection actually used; a replacement cannot bypass validation.
    let mut connection = pool.acquire().await?;
    validate_existing(&mut connection).await?;
    drop(connection);
    prepare_journals(&pool).await?;
    prepare_argentic_publication(&pool).await?;
    Ok(pool)
}

async fn validate_existing(connection: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    let expected = memory_for_validation().await?;
    let query = "SELECT type,name,tbl_name,coalesce(sql,'') FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' ORDER BY type,name";
    let mut tx = connection.begin().await?;
    let actual = sqlx::query_as::<_, (String, String, String, String)>(query)
        .fetch_all(&mut *tx)
        .await?;
    if actual
        .iter()
        .any(|(_, name, _, _)| name == "engine_flow030_interruption_clock")
    {
        sqlx::query(INTERRUPTION_CLOCK_SCHEMA)
            .execute(&expected)
            .await?;
    }
    if actual
        .iter()
        .any(|(_, name, _, _)| name == "engine_argentic_session_checkpoints")
    {
        sqlx::query(ARGENTIC_CHECKPOINT_SCHEMA)
            .execute(&expected)
            .await?;
    }
    if actual
        .iter()
        .any(|(_, name, _, _)| name == "engine_flow030_agent_mcp_http_intents")
    {
        sqlx::query(AGENT_MCP_HTTP_INTENTS_SCHEMA)
            .execute(&expected)
            .await?;
    }
    if actual
        .iter()
        .any(|(_, name, _, _)| name == "engine_argentic_publication_summaries")
    {
        sqlx::query(ARGENTIC_PUBLICATION_SUMMARIES_SCHEMA)
            .execute(&expected)
            .await?;
    }
    if actual
        .iter()
        .any(|(_, name, _, _)| name == "engine_argentic_publication_intents")
    {
        sqlx::query(ARGENTIC_PUBLICATION_INTENTS_SCHEMA)
            .execute(&expected)
            .await?;
    }
    if actual
        .iter()
        .any(|(_, name, _, _)| name == "engine_human_observation")
    {
        sqlx::raw_sql(HUMAN_OBSERVATION_SCHEMA)
            .execute(&expected)
            .await?;
    }
    if !actual
        .iter()
        .any(|(_, name, _, _)| name == "engine_flow030_event_records_v1")
    {
        sqlx::raw_sql(
            "DROP INDEX engine_flow030_diagnostics_v1; DROP TABLE engine_flow030_event_records_v1",
        )
        .execute(&expected)
        .await?;
    }
    if !actual
        .iter()
        .any(|(_, name, _, _)| name == "engine_flow030_clock_checkpoints_v1")
    {
        sqlx::raw_sql(DROP_CLOCK_CHECKPOINTS)
            .execute(&expected)
            .await?;
    }
    let wanted = sqlx::query_as::<_, (String, String, String, String)>(query)
        .fetch_all(&expected)
        .await?;
    expected.close().await;
    if actual != wanted {
        return Err(sqlx::Error::Protocol(
            "Incompatible standalone engine schema".into(),
        ));
    }
    let revisions: Vec<String> =
        sqlx::query_scalar("SELECT revision FROM argentic_schema_revision ORDER BY revision")
            .fetch_all(&mut *tx)
            .await?;
    if revisions != [SCHEMA_REVISION] {
        return Err(sqlx::Error::Protocol(
            "Incompatible standalone engine revision".into(),
        ));
    }
    tx.commit().await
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

    #[tokio::test]
    async fn journal_rollback_script_removes_only_the_added_objects() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let pool = create_file(&path).await.unwrap();
        let schema_names = "SELECT name FROM sqlite_schema ORDER BY name";
        let added = [
            "engine_flow030_event_records_v1",
            "engine_flow030_clock_checkpoints_v1",
            "engine_flow030_clock_deltas_v1",
        ];
        let before: Vec<String> = sqlx::query_scalar(schema_names)
            .fetch_all(&pool)
            .await
            .unwrap();
        assert!(added
            .iter()
            .all(|name| before.iter().any(|seen| seen == name)));
        let unused: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM engine_flow030_event_records_v1),
                    (SELECT COUNT(*) FROM engine_flow030_clock_deltas_v1)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(unused, (0, 0));
        sqlx::raw_sql(journal_rollback_sql())
            .execute(&pool)
            .await
            .unwrap();
        let after: Vec<String> = sqlx::query_scalar(schema_names)
            .fetch_all(&pool)
            .await
            .unwrap();
        let removed: Vec<&String> = before.iter().filter(|name| !after.contains(name)).collect();
        assert!(
            removed.iter().all(|name| name.contains("_v1")),
            "{removed:?}"
        );
        assert!(after.iter().all(|name| !name.ends_with("_v1")), "{after:?}");
        pool.close().await;
        // This host recreates the objects when it opens the directory again.
        let pool = open_file(&path).await.unwrap();
        let reopened: Vec<String> = sqlx::query_scalar(schema_names)
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(reopened, before);
    }

    #[tokio::test]
    async fn publication_journal_is_created_when_a_legacy_file_opens() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let pool = create_file(&path).await.unwrap();
        sqlx::raw_sql(
            "DROP TABLE engine_argentic_publication_intents;
             DROP TABLE engine_argentic_publication_summaries",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let pool = open_file(&path).await.unwrap();
        let tables: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM engine_argentic_publication_intents),
                    (SELECT count(*) FROM engine_argentic_publication_summaries)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(tables, (0, 0));
        pool.close().await;
        assert!(open_file(&path).await.is_ok());
    }

    #[tokio::test]
    async fn human_observation_upgrade_counts_existing_requests_and_reopens() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("engine.sqlite");
        let pool = create_file(&path).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO engine_flow030_runs VALUES('system','flow','snapshot','epoch','{}','{}','{}');
             INSERT INTO engine_flow030_clock(system_id,invocation_id,owner_epoch,generation,observed_ms)
             VALUES('system','flow','owner','generation','1');
             INSERT INTO engine_flow030_human_requests(
                 system_id,invocation_id,request_id,kind,work_ids_json,payload_json,opened_ms,deadline_json
             ) VALUES('system','flow','one','approval','[]','{}','0','{}');",
        )
        .execute(&pool)
        .await
        .unwrap();
        let schema_names = "SELECT name FROM sqlite_schema ORDER BY name";
        let original_schema: Vec<String> = sqlx::query_scalar(schema_names)
            .fetch_all(&pool)
            .await
            .unwrap();
        pool.close().await;
        let pool = open_file(&path).await.unwrap();
        prepare_human_observation(&pool).await.unwrap();
        pool.close().await;

        let pool = open_file(&path).await.unwrap();
        prepare_human_observation(&pool).await.unwrap();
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

        sqlx::raw_sql(human_observation_rollback_sql())
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;

        let pool = open_file(&path).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>(schema_names)
                .fetch_all(&pool)
                .await
                .unwrap(),
            original_schema
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT request_id FROM engine_flow030_human_requests")
                .fetch_one(&pool)
                .await
                .unwrap(),
            retained
        );
        prepare_human_observation(&pool).await.unwrap();
        sqlx::query("DROP INDEX engine_human_observation_submissions")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        assert!(open_file(&path).await.is_err());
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
