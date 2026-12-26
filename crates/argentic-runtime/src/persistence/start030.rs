//! Native-only Start 0.3. The caller provides authenticated capture and authority;
//! neither this module nor its inputs are an IPC contract.
use super::{
    decimal,
    dto::{EngineEntry, EngineSourceRevision, EngineStartRequest, EngineVersions},
    failure,
    flow030::{FlowEvent030, FlowEventKind030, FlowIdentity030, FlowPlan030, FlowReceipt030},
    flow_store030::{self, Apply030, Authority030, StoreError030},
    json_lexemes030::document_tokens_equal,
    opaque, validate_json, Result,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};

/// Built exclusively by the native capture owner. The host must exclude secrets.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StartCapture030 {
    pub identity: FlowIdentity030,
    pub source: EngineSourceRevision,
    pub versions: EngineVersions,
    pub authored_source: String,
    pub compiled_plan_json: String,
    pub registry_json: String,
    pub private_capture_json: String,
}

#[derive(schemars::JsonSchema, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StartReceipt030 {
    pub identity: FlowIdentity030,
    pub enter: Option<FlowReceipt030>,
}

impl StartReceipt030 {
    /// Only an entry-bearing Start can have an Enter receipt. Check the
    /// journal in both discovery and exact retry paths before returning it.
    pub(crate) fn matches_enter(&self, has_entry: bool, journal: Option<&str>) -> bool {
        match (has_entry, &self.enter, journal) {
            (false, None, None) => true,
            (true, Some(enter), Some(raw)) => {
                enter.event_id == "start:enter"
                    && enter.revision == "1"
                    && serde_json::from_str::<FlowReceipt030>(raw).as_ref().ok() == Some(enter)
            }
            _ => false,
        }
    }
}

fn enter_event(identity: &FlowIdentity030, entry: &EngineEntry) -> FlowEvent030 {
    FlowEvent030 {
        identity: identity.clone(),
        event_id: "start:enter".into(),
        expected_revision: "0".into(),
        kind: FlowEventKind030::Enter {
            message_json: entry.message_json.clone(),
        },
    }
}

#[derive(Debug, Clone)]
pub struct RetainedStart030 {
    pub receipt: StartReceipt030,
    pub capture: StartCapture030,
}

pub(crate) enum StartOutcome030 {
    Created(RetainedStart030),
    Replayed(RetainedStart030),
}

impl StartOutcome030 {
    fn retained(self) -> RetainedStart030 {
        match self {
            Self::Created(retained) | Self::Replayed(retained) => retained,
        }
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "Boxing the retained start changes the public inspection type"
)]
pub enum StartInspection030 {
    Committed(RetainedStart030),
    /// Absence alone cannot prove that the submitted commit has settled.
    AbsentUnresolved,
}

/// Implemented by 09. `lock_source` holds the metadata lock through commit.
/// `bind_capture_tx` authenticates the complete capture and entry, registers the
/// 030 owner under the current epoch, and uses only this SQLite transaction.
/// It must not perform provider, filesystem or other external IO.
#[allow(
    async_fn_in_trait,
    reason = "Preserve the public trait’s existing future bounds"
)]
pub trait StartAuthority030: Authority030 {
    type SourceGuard;
    /// The native barrier is shared with capture, claims, dispatch and fencing.
    fn require_clear(&self, request: &EngineStartRequest) -> Result<()>;
    /// Install the exclusion before submitting COMMIT; cancellation retains it.
    fn begin_commit(&self, request: &EngineStartRequest, identity: &FlowIdentity030) -> Result<()>;
    /// Release only after an acknowledged successful commit.
    fn commit_acknowledged(&self, request: &EngineStartRequest, identity: &FlowIdentity030);
    #[cfg(test)]
    async fn before_commit(&self) {}
    #[cfg(test)]
    async fn lose_commit_reply(&self) -> bool {
        false
    }
    async fn capture(&self, request: &EngineStartRequest) -> Result<StartCapture030>;
    /// Check host-specific immutable inputs before replaying a retained Start.
    fn verify_retained(&self, _capture: &StartCapture030) -> Result<()> {
        Ok(())
    }
    async fn lock_source(&self, request: &EngineStartRequest) -> Result<Self::SourceGuard>;
    async fn bind_capture_tx(
        &self,
        db: &mut SqliteConnection,
        request: &EngineStartRequest,
        capture: &StartCapture030,
    ) -> Result<()>;
}

fn store_error(error: StoreError030) -> super::dto::EngineFailure {
    match error {
        StoreError030::Sql(_) => failure("STORAGE", "", "Flow 0.3 transaction failed"),
        StoreError030::Authority => failure("AUTHORITY", "", "Flow 0.3 owner is not current"),
        _ => failure(
            "CORRELATION",
            "",
            "Flow 0.3 capture or transition was refused",
        ),
    }
}

pub fn validate_capture(
    request: &EngineStartRequest,
    capture: &StartCapture030,
) -> Result<FlowPlan030> {
    opaque(&request.request_id)?;
    decimal(&request.source.revision)?;
    for part in [
        &request.source.owner.project_id,
        &request.source.owner.plan_id,
        &request.source.owner.branch,
        &capture.identity.system_start_id,
        &capture.identity.flow_invocation_id,
        &capture.identity.snapshot_id,
        &capture.identity.epoch,
        &capture.versions.compiler,
        &capture.versions.runtime,
        &capture.versions.registry,
    ] {
        opaque(part)?;
    }
    if request.source != capture.source
        || request.profile != "macro-agsdl-030-v1"
        || capture.versions.snapshot != "2"
        || !argentic_core::supports_contract(&capture.versions.contract)
        || capture.versions.profile != request.profile
        || format!("{:x}", Sha256::digest(capture.authored_source.as_bytes()))
            != capture.source.source_sha256
    {
        return Err(failure(
            "CORRELATION",
            "source",
            "Source or version does not match the native capture",
        ));
    }
    for raw in [
        &capture.authored_source,
        &capture.compiled_plan_json,
        &capture.registry_json,
        &capture.private_capture_json,
    ] {
        validate_json(raw)?;
    }
    if let Some(entry) = &request.entry {
        opaque(&entry.delivery_id)?;
        if let Err(error) = validate_json(&entry.message_json) {
            // A scalar at the nesting limit fails the durable parser before
            // we can check the recipient in the new Start transaction.
            check_message_depth(&entry.message_json, false)?;
            return Err(error);
        }
    }
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    let source_json = serde_json::to_string(&capture.source)?;
    let registry = argentic_core::durable_json::value(&capture.registry_json)?;
    let authored = argentic_core::durable_json::value(&capture.authored_source)?;
    if argentic_core::supports_run_input(&capture.versions.contract) {
        let input = argentic_core::accept_run_input(
            &capture.authored_source,
            request
                .entry
                .as_ref()
                .map(|entry| entry.message_json.as_str()),
            &argentic_core::SourceBudget::default(),
        )
        .map_err(|error| failure(&error.code, &error.pointer, &error.message))?;
        if input != plan.run_input_json {
            return Err(failure(
                "CORRELATION",
                "/entry",
                "Compiled run input differs from its capture",
            ));
        }
    } else if plan.run_input_json.is_some() {
        return Err(failure(
            "CORRELATION",
            "/entry",
            "Unexpected compiled run input",
        ));
    }
    if plan.format != "macro-agsdl-compiled-plan/2"
        || serde_json::to_value(&plan.versions)? != serde_json::to_value(&capture.versions)?
        || !argentic_core::durable_json::equal(&serde_json::to_string(&plan.source)?, &source_json)?
        || !document_tokens_equal(&plan.document_json, &capture.authored_source)?
        || authored.get("contract").and_then(|v| v.as_str())
            != Some(capture.versions.contract.as_str())
        || registry.get("format").and_then(|v| v.as_str()) != Some("macro-agsdl-registry/030")
        || registry.get("version").and_then(|v| v.as_str())
            != Some(capture.versions.registry.as_str())
        || plan.entry.is_some() != request.entry.is_some()
    {
        return Err(failure(
            "CORRELATION",
            "compiler",
            "Compiled plan does not match the authenticated capture",
        ));
    }
    crate::capture::verify_model_overrides(&plan, &registry)?;
    Ok(plan)
}

fn check_message_depth(message: &str, approval: bool) -> Result<()> {
    if argentic_core::message_depth_excess(message, approval).is_some() {
        let limit = argentic_core::MAX_SOURCE_JSON_DEPTH;
        return Err(failure(
            "INPUT_LIMIT",
            "/entry/messageJson",
            &format!(
                "Entry messages allow at most {} levels of JSON nesting, or {} for an approval.",
                limit - 1,
                limit - 2
            ),
        ));
    }
    Ok(())
}

/// ENTRY bypasses route preparation. Apply the recipient's depth limit
/// during preflight and before a new Start commits, after resolving any
/// content references. A retry of a committed Start skips this check.
pub(crate) fn validate_entry_depth(entry: &EngineEntry, plan: &FlowPlan030) -> Result<()> {
    if let Some(address) = &plan.entry {
        let approval = plan
            .message_recipient(address)
            .is_some_and(|step| step.r#type == "approval");
        let message = plan
            .entry_message(&entry.message_json)
            .map_err(|error| failure(&error.code, &error.pointer, &error.message))?;
        check_message_depth(&message, approval)?;
    }
    Ok(())
}

async fn lookup_tx<A: StartAuthority030, H: StartIntentHook + ?Sized>(
    db: &mut SqliteConnection,
    request: &EngineStartRequest,
    authority: &A,
    hook: &H,
) -> Result<Option<RetainedStart030>> {
    hook.reserve(db, request).await?;
    let Some(retained) = read_retained_tx(db, request).await? else {
        return Ok(None);
    };
    authority.verify_retained(&retained.capture)?;
    authority
        .owner(db, &retained.receipt.identity)
        .await
        .map_err(store_error)?;
    hook.verify(db, &retained.receipt.identity.system_start_id)
        .await?;
    Ok(Some(retained))
}

/// Check both directions before treating an idempotency key as available.
/// A pre-upgrade file can already have a displaced key, so consult the
/// partial index of original requests as well as the separate key links.
/// The caller must be in the same snapshot as its Start lookup.
pub(crate) async fn check_request_key(db: &mut SqliteConnection, request_id: &str) -> Result<()> {
    let displaced: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM engine_start030_requests
             WHERE json_extract(request_json,'$.requestId') IS NOT request_id
               AND json_extract(request_json,'$.requestId')=?1
         ) OR EXISTS(
             SELECT 1 FROM engine_start_request_links l
             LEFT JOIN engine_start030_requests s USING(system_id)
             LEFT JOIN engine_start030_entries e ON e.system_id=l.system_id
             WHERE l.request_id=?1 AND (s.request_id IS NOT l.request_id OR e.delivery_id IS NOT l.delivery_id)
         ) OR EXISTS(
             SELECT 1 FROM engine_start030_requests s
             LEFT JOIN engine_start_request_links l USING(system_id)
             WHERE s.request_id=?1 AND s.request_id IS NOT l.request_id
         )",
    )
    .bind(request_id)
    .fetch_one(db)
    .await?;
    if displaced {
        return Err(failure(
            "CORRELATION",
            "requestId",
            "Stored Start key no longer identifies its original run",
        ));
    }
    Ok(())
}

// Embedded applications can use their own schema. Keep their original
// delivery registry contract until they install the optional Start links.
async fn has_request_links(db: &mut SqliteConnection) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='engine_start_request_links')",
    )
    .fetch_one(db)
    .await?)
}

async fn delivery_taken(db: &mut SqliteConnection, id: &str) -> Result<bool> {
    let query = if has_request_links(db).await? {
        "SELECT EXISTS(SELECT 1 FROM engine_start030_entries WHERE delivery_id=?1)
             OR EXISTS(SELECT 1 FROM engine_start_request_links WHERE delivery_id=?1)
             OR EXISTS(SELECT 1 FROM engine_start030_requests
                       WHERE json_extract(request_json,'$.entry.deliveryId')=?1)"
    } else {
        "SELECT EXISTS(SELECT 1 FROM engine_start030_entries WHERE delivery_id=?1)"
    };
    Ok(sqlx::query_scalar(query).bind(id).fetch_one(db).await?)
}

/// Read and correlate the immutable Start. The caller verifies the owner
/// and host-specific capture before returning the record.
pub(crate) async fn read_retained_tx(
    db: &mut SqliteConnection,
    request: &EngineStartRequest,
) -> Result<Option<RetainedStart030>> {
    if has_request_links(db).await? {
        check_request_key(db, &request.request_id).await?;
    }
    let Some(row) = sqlx::query(
        "SELECT s.request_json,s.capture_json,s.receipt_json,s.system_id,s.invocation_id,
                s.snapshot_id,s.capture_epoch,e.delivery_id,r.source_json,
                initial.event_json,initial.receipt_json AS enter_receipt
         FROM engine_start030_requests s
         LEFT JOIN engine_start030_entries e USING(system_id)
         LEFT JOIN engine_flow030_runs r ON r.system_id=s.system_id AND r.invocation_id=s.invocation_id
             AND r.snapshot_id=s.snapshot_id AND r.epoch=s.capture_epoch
         LEFT JOIN engine_flow030_events initial ON initial.system_id=s.system_id
             AND initial.invocation_id=s.invocation_id AND initial.event_id='start:enter'
         WHERE s.request_id=?",
    )
    .bind(&request.request_id)
    .fetch_optional(&mut *db)
    .await? else { return Ok(None); };
    let prior: EngineStartRequest = serde_json::from_str(row.try_get("request_json")?)?;
    if prior != *request
        || prior.entry.as_ref().map(|entry| entry.delivery_id.as_str())
            != row.try_get::<Option<&str>, _>("delivery_id")?
    {
        return Err(failure(
            "CORRELATION",
            "requestId",
            "Conflicting Start request",
        ));
    }
    let capture: StartCapture030 = serde_json::from_str(row.try_get("capture_json")?)?;
    let receipt: StartReceipt030 = serde_json::from_str(row.try_get("receipt_json")?)?;
    if capture.identity != receipt.identity
        || row.try_get::<&str, _>("system_id")? != capture.identity.system_start_id
        || row.try_get::<&str, _>("invocation_id")? != capture.identity.flow_invocation_id
        || row.try_get::<&str, _>("snapshot_id")? != capture.identity.snapshot_id
        || row.try_get::<&str, _>("capture_epoch")? != capture.identity.epoch
        || row
            .try_get::<Option<&str>, _>("source_json")?
            .and_then(|raw| serde_json::from_str::<EngineSourceRevision>(raw).ok())
            .as_ref()
            != Some(&capture.source)
        || !receipt.matches_enter(request.entry.is_some(), row.try_get("enter_receipt")?)
    {
        return Err(failure(
            "CORRELATION",
            "capture",
            "Stored capture and receipt differ",
        ));
    }
    validate_capture(request, &capture)?;
    let raw = row.try_get::<Option<&str>, _>("event_json")?;
    match (&request.entry, &receipt.enter, raw) {
        (None, None, None) => {}
        (Some(entry), Some(enter), Some(raw)) => {
            let event = enter_event(&capture.identity, entry);
            if serde_json::to_string(&event)? != raw {
                return Err(failure(
                    "CORRELATION",
                    "entry",
                    "Stored entry and event differ",
                ));
            }
            flow_store030::verify_input_readback_tx(db, &event, raw, enter)
                .await
                .map_err(store_error)?;
        }
        _ => {
            return Err(failure(
                "CORRELATION",
                "entry",
                "Missing or unexpected entry event",
            ))
        }
    }
    Ok(Some(RetainedStart030 { receipt, capture }))
}

/// Read-only reconciliation. Absence is deliberately not called a rollback:
/// 09 must independently establish that the submitted commit has finished and
/// that its native exclusion still blocks effects before releasing the barrier.
pub async fn inspect<A: StartAuthority030>(
    pool: &SqlitePool,
    request: &EngineStartRequest,
    authority: &A,
) -> Result<StartInspection030> {
    inspect_linked(pool, request, authority, &UnlinkedStart).await
}

pub async fn inspect_linked<A: StartAuthority030, H: StartIntentHook + ?Sized>(
    pool: &SqlitePool,
    request: &EngineStartRequest,
    authority: &A,
    hook: &H,
) -> Result<StartInspection030> {
    opaque(&request.request_id)?;
    let mut connection = pool.acquire().await?;
    let mut tx = connection.begin().await?;
    let result = match lookup_tx(&mut tx, request, authority, hook).await? {
        Some(retained) => StartInspection030::Committed(retained),
        None => StartInspection030::AbsentUnresolved,
    };
    tx.commit().await?;
    Ok(result)
}

/// Caller must discard any receipt after an uncertain commit and read durable state.
pub async fn start<A: StartAuthority030>(
    pool: &SqlitePool,
    request: &EngineStartRequest,
    authority: &A,
) -> Result<RetainedStart030> {
    start_linked(pool, request, authority, &UnlinkedStart).await
}

pub(crate) async fn start_with_outcome<A: StartAuthority030>(
    pool: &SqlitePool,
    request: &EngineStartRequest,
    authority: &A,
) -> Result<StartOutcome030> {
    start_linked_with_outcome(pool, request, authority, &UnlinkedStart).await
}

/// A new writer can acquire this transaction only after the earlier write
/// transaction settled. Absence here establishes that the Start rolled back.
pub(crate) async fn read_settled_start<A: StartAuthority030>(
    pool: &SqlitePool,
    request: &EngineStartRequest,
    authority: &A,
) -> Result<Option<RetainedStart030>> {
    let mut db = pool.acquire().await?;
    let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
    let retained = lookup_tx(&mut tx, request, authority, &UnlinkedStart).await?;
    tx.commit().await?;
    Ok(retained)
}

pub async fn start_linked<A: StartAuthority030, H: StartIntentHook + ?Sized>(
    pool: &SqlitePool,
    request: &EngineStartRequest,
    authority: &A,
    hook: &H,
) -> Result<RetainedStart030> {
    start_linked_with_outcome(pool, request, authority, hook)
        .await
        .map(StartOutcome030::retained)
}

async fn start_linked_with_outcome<A: StartAuthority030, H: StartIntentHook + ?Sized>(
    pool: &SqlitePool,
    request: &EngineStartRequest,
    authority: &A,
    hook: &H,
) -> Result<StartOutcome030> {
    opaque(&request.request_id)?;
    authority.require_clear(request)?;
    // This lookup is before compilation or metadata locking. Every decision,
    // including intent reservations and owner epoch, uses one immediate transaction.
    let mut connection = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous = FULL")
        .execute(&mut *connection)
        .await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    authority.require_clear(request)?;
    if let Some(retained) = lookup_tx(&mut tx, request, authority, hook).await? {
        tx.commit().await?;
        return Ok(StartOutcome030::Replayed(retained));
    }
    tx.commit().await?;
    drop(connection);
    let capture = authority.capture(request).await?;
    let plan = validate_capture(request, &capture)?;
    let _guard = authority.lock_source(request).await?;
    let mut connection = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous = FULL")
        .execute(&mut *connection)
        .await?;
    let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
    authority.require_clear(request)?;
    let request_json = serde_json::to_string(request)?;
    if let Some(retained) = lookup_tx(&mut tx, request, authority, hook).await? {
        tx.commit().await?;
        return Ok(StartOutcome030::Replayed(retained));
    }
    // After the second lookup, so a concurrent commit of the same request id
    // reports its key conflict first; before the first write of a new run.
    if let Some(entry) = &request.entry {
        validate_entry_depth(entry, &plan)?;
    }
    authority
        .bind_capture_tx(&mut tx, request, &capture)
        .await?;
    authority
        .owner(&mut tx, &capture.identity)
        .await
        .map_err(store_error)?;
    // Both request lookups and native admission take precedence. BEGIN IMMEDIATE
    // keeps this check and the entry-recording trigger under the same writer
    // lock, even if another Start committed while we prepared the capture.
    if let Some(entry) = &request.entry {
        if delivery_taken(&mut tx, &entry.delivery_id).await? {
            return Err(failure(
                "CONFLICT",
                "/entry/deliveryId",
                "Entry delivery ID belongs to another Start request",
            ));
        }
    }
    let source_json = serde_json::to_string(&capture.source)?;
    flow_store030::initialize_tx(
        &mut tx,
        authority,
        &capture.identity,
        &source_json,
        &capture.compiled_plan_json,
    )
    .await
    .map_err(store_error)?;
    let enter = if plan.entry.is_some() {
        let event = enter_event(
            &capture.identity,
            request.entry.as_ref().expect("validated entry"),
        );
        match flow_store030::apply_tx(&mut tx, authority, &event)
            .await
            .map_err(store_error)?
        {
            Apply030::Applied(receipt) => Some(receipt),
            _ => {
                return Err(failure(
                    "CORRELATION",
                    "entry",
                    "Initial flow transition was not applied",
                ))
            }
        }
    } else {
        None
    };
    let receipt = StartReceipt030 {
        identity: capture.identity.clone(),
        enter,
    };
    sqlx::query("INSERT INTO engine_start030_requests(request_id,request_json,system_id,invocation_id,snapshot_id,capture_epoch,capture_json,receipt_json) VALUES(?,?,?,?,?,?,?,?)")
        .bind(&request.request_id).bind(request_json).bind(&capture.identity.system_start_id)
        .bind(&capture.identity.flow_invocation_id).bind(&capture.identity.snapshot_id).bind(&capture.identity.epoch)
        .bind(serde_json::to_string(&capture)?).bind(serde_json::to_string(&receipt)?)
        .execute(&mut *tx).await?;
    hook.attach(&mut tx, &capture.identity.system_start_id)
        .await?;
    authority
        .owner(&mut tx, &capture.identity)
        .await
        .map_err(store_error)?;
    // Set the shared native exclusion before the commit future can be polled.
    // If cancellation or an error follows, 09 retains it until reconciliation.
    authority.begin_commit(request, &capture.identity)?;
    #[cfg(test)]
    authority.before_commit().await;
    let committed = tx.commit().await;
    #[cfg(test)]
    let committed = if committed.is_ok() && authority.lose_commit_reply().await {
        Err(sqlx::Error::Protocol("Test lost Start commit reply".into()))
    } else {
        committed
    };
    if committed.is_err() {
        return Err(failure(
            "UNCERTAIN",
            "requestId",
            "Start commit outcome is unknown; inspect durable state",
        ));
    }
    authority.commit_acknowledged(request, &capture.identity);
    Ok(StartOutcome030::Created(RetainedStart030 {
        receipt,
        capture,
    }))
}

/// Host-owned UI reservation hooks. Each callback receives the exact active
/// Start connection, before COMMIT. No callback can acknowledge that commit.
pub type HookFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>;
pub trait StartIntentHook: Sync {
    fn reserve<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        request: &'a EngineStartRequest,
    ) -> HookFuture<'a>;
    fn verify<'a>(&'a self, db: &'a mut SqliteConnection, system: &'a str) -> HookFuture<'a>;
    fn attach<'a>(&'a self, db: &'a mut SqliteConnection, system: &'a str) -> HookFuture<'a>;
}
/// Explicitly select this only for a host that has no UI intention domain.
pub struct UnlinkedStart;
impl StartIntentHook for UnlinkedStart {
    fn reserve<'a>(
        &'a self,
        _: &'a mut SqliteConnection,
        _: &'a EngineStartRequest,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn verify<'a>(&'a self, _: &'a mut SqliteConnection, _: &'a str) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn attach<'a>(&'a self, _: &'a mut SqliteConnection, _: &'a str) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}
