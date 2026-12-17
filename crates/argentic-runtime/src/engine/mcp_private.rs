//! Native, one-shot credential prompts for retained HTTPS Call activations.
use super::{
    calls::{
        executor::NoHuman,
        native::{raw_mcp, CallError, CallIdentity, Control},
        CallAttempt030, CallEvent030,
    },
    mcp_http::RemoteMcp,
};
use crate::{
    host::{
        McpHttpSecret, McpPrivateBearer, McpPrivateDecision, McpPrivateHost, McpPrivateRequest,
    },
    persistence::{call_protocol030::CallEnd030, failure, Result},
};
use reqwest::header::{HeaderMap, AUTHORIZATION};
use sqlx::{SqliteConnection, SqlitePool};
use std::{sync::Arc, time::Duration};

struct PrivateCall {
    pool: SqlitePool,
    host: Arc<dyn McpPrivateHost>,
    request: Arc<McpPrivateRequest>,
    admit: raw_mcp::ToolAdmission,
}

impl PrivateCall {
    fn admission(&self) -> raw_mcp::ToolAdmission {
        let Self {
            pool,
            host,
            request,
            admit,
        } = self;
        let (pool, host, request, admit) =
            (pool.clone(), host.clone(), request.clone(), admit.clone());
        Arc::new(move |identity| {
            let (pool, host, request, admit) =
                (pool.clone(), host.clone(), request.clone(), admit.clone());
            Box::pin(async move {
                let current = host
                    .lock_current(&request)
                    .await
                    .ok()
                    .flatten()
                    .ok_or_else(|| {
                        CallError::new("MCP_PRIVATE_REVOKED", "Private MCP consent changed")
                    })?;
                // Retain the request identity for restart. The private transport
                // excludes the server-controlled session identifier.
                let dispatch = identity.is_some();
                let run = admit(identity).await?;
                if dispatch {
                    let mut db = durable_connection(&pool).await.map_err(storage)?;
                    let written = sqlx::query(
                        "UPDATE engine_flow030_private_mcp SET intent_ms=unixepoch('subsec')*1000
                         WHERE call_id=? AND intent_ms IS NULL AND prompt_state IN ('vault','supplied')",
                    )
                    .bind(&request.call_id)
                    .execute(&mut *db)
                    .await
                    .map_err(storage)?;
                    if written.rows_affected() != 1 {
                        return Err(CallError::new(
                            "MCP_TERMINATION_UNCERTAIN",
                            "Private MCP intent already exists",
                        ));
                    }
                }
                Ok(Box::new((current.0, run)) as Box<dyn Send>)
            })
        })
    }

    async fn prompt_state(&self, state: &str) -> Result<()> {
        sqlx::query(
            "UPDATE engine_flow030_private_mcp SET prompt_state=?,closed_ms=CASE
                     WHEN ?='awaiting' THEN NULL ELSE unixepoch('subsec')*1000 END
                     WHERE call_id=? AND intent_ms IS NULL
                     AND (prompt_state IN ('checking','awaiting')
                          OR (?='revoked' AND prompt_state IN ('vault','supplied'))) ",
        )
        .bind(state)
        .bind(state)
        .bind(&self.request.call_id)
        .bind(state)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn record_result(&self, is_error: bool) -> Result<()> {
        let mut db = durable_connection(&self.pool).await?;
        let written = sqlx::query(
            "UPDATE engine_flow030_private_mcp SET result=?,result_ms=unixepoch('subsec')*1000
                     WHERE call_id=? AND intent_ms IS NOT NULL AND result IS NULL
                     AND EXISTS(SELECT 1 FROM engine_flow030_owners
                        WHERE system_id=? AND invocation_id=? AND owner_epoch=? AND generation=? AND status='live')",
        )
        .bind(if is_error { "failed" } else { "passed" })
        .bind(&self.request.call_id)
        .bind(&self.request.system_start_id)
        .bind(&self.request.flow_invocation_id)
        .bind(&self.request.owner_epoch)
        .bind(&self.request.generation)
        .execute(&mut *db)
        .await?;
        crate::persistence::require(
            written.rows_affected() == 1,
            "Private MCP result has no exact intent",
        )
    }

    async fn has_intent(&self) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT intent_ms IS NOT NULL FROM engine_flow030_private_mcp WHERE call_id=?",
        )
        .bind(&self.request.call_id)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn credential(
        &self,
        remote: &RemoteMcp,
        control: &Control,
    ) -> Result<(&'static str, Option<McpPrivateBearer>)> {
        if let Some(values) =
            remote
                .config
                .mcp_secrets(&remote.source, &remote.server, &remote.names)
        {
            let bearer = if values.len() == 1 {
                values
                    .get(&self.request.secret_name)
                    .and_then(|token| McpPrivateBearer::from_token(token))
            } else {
                None
            };
            let state = if bearer.is_some() {
                "vault"
            } else {
                "unavailable"
            };
            self.prompt_state(state).await?;
            return Ok((state, bearer));
        }

        self.prompt_state("awaiting").await?;
        let decision = tokio::select! {
            biased;
            error = control.cancelled() => {
                let state = if error.code == "STOPPED" { "interrupted" } else { "expired" };
                self.prompt_state(state).await?;
                return Ok((state, None));
            }
            _ = tokio::time::sleep(Duration::from_millis(self.request.timeout_ms)) => None,
            result = self.host.request(&self.request) => Some(result),
        };
        let (state, bearer) = match decision {
            Some(Ok(McpPrivateDecision::Supplied(bearer))) => ("supplied", Some(bearer)),
            Some(Ok(McpPrivateDecision::Declined)) => ("declined", None),
            Some(_) => ("unavailable", None),
            None => ("expired", None),
        };
        self.prompt_state(state).await?;
        Ok((state, bearer))
    }
}

async fn durable_connection(pool: &SqlitePool) -> Result<sqlx::pool::PoolConnection<sqlx::Sqlite>> {
    let mut db = pool.acquire().await?;
    sqlx::query("PRAGMA synchronous=FULL")
        .execute(&mut *db)
        .await?;
    Ok(db)
}

fn storage(_: impl Sized) -> CallError {
    CallError::new("STORAGE", "Private MCP journal could not be updated")
}

fn before_send_failure(control: &Control) -> CallEnd030 {
    if control.stop.is_cancelled() {
        CallEnd030::Stopped
    } else if control.machine_timeout.is_cancelled() {
        CallEnd030::TimedOut
    } else {
        CallEnd030::Returned {
            event: CallEvent030::StartFailed,
        }
    }
}

pub(super) async fn run(
    remote: RemoteMcp,
    tool: &str,
    arguments: &str,
    attempt: &CallAttempt030,
    control: &Control,
    pool: SqlitePool,
    admit: raw_mcp::ToolAdmission,
) -> Result<CallEnd030> {
    let Some(host) = remote.config.mcp_private().cloned() else {
        return Ok(before_send_failure(control));
    };
    if remote.url.scheme() != "https"
        || remote.url.query().is_some()
        || remote.names.len() != 1
        || crate::source::mcp_secret_is_reserved(&remote.names[0])
    {
        return Ok(before_send_failure(control));
    }
    let Ok(destination) = remote.authorize(control).await else {
        return Ok(before_send_failure(control));
    };
    if !matches!(&destination.mapping[..], [(_, McpHttpSecret::Bearer, _)]) {
        return Ok(before_send_failure(control));
    }
    let step = argentic_core::durable_json::value(attempt.declaration_json())?;
    let request = Arc::new(McpPrivateRequest {
        request_id: uuid::Uuid::new_v4().to_string(),
        system_start_id: attempt.identity().system_start_id.clone(),
        flow_invocation_id: attempt.identity().flow_invocation_id.clone(),
        owner_epoch: attempt.owner_epoch().into(),
        generation: attempt.generation().into(),
        source: remote.source.clone(),
        step: attempt.address().to_vec(),
        activation_id: attempt.work().activation_id.clone(),
        effect_id: attempt.effect().id.clone(),
        call_id: attempt.call_id().into(),
        server: remote.server.clone(),
        tool: tool.into(),
        url: remote.url.to_string(),
        addresses: destination.addresses.clone(),
        secret_name: remote.names[0].clone(),
        timeout_ms: step["answerTimeoutMs"]
            .as_u64()
            .unwrap_or(120_000)
            .min(120_000),
    });
    let call = PrivateCall {
        pool,
        host,
        request,
        admit,
    };
    let admission = call.admission();
    {
        let lease = tokio::select! {
            biased;
            _ = control.cancelled() => return Ok(before_send_failure(control)),
            lease = admission(None) => lease,
        };
        let Ok(_lease) = lease else {
            return Ok(before_send_failure(control));
        };
        sqlx::query(
            "INSERT INTO engine_flow030_private_mcp(call_id,request_json,opened_ms,prompt_state)
                     VALUES(?,?,unixepoch('subsec')*1000,'checking')",
        )
        .bind(attempt.call_id())
        .bind(serde_json::to_string(&*call.request)?)
        .execute(&call.pool)
        .await?;
    }
    let (prompt_state, bearer) = call.credential(&remote, control).await?;
    let Some(bearer) = bearer else {
        return Ok(
            if prompt_state == "expired" && !control.stop.is_cancelled() {
                CallEnd030::TimedOut
            } else {
                before_send_failure(control)
            },
        );
    };
    if !matches!(remote.authorize(control).await, Ok(current) if current == destination) {
        if control.check().is_ok() {
            call.prompt_state("revoked").await?;
        }
        return Ok(before_send_failure(control));
    }

    let mut session = match remote.session(
        destination.addresses,
        HeaderMap::from_iter([(AUTHORIZATION, bearer.0)]),
        vec![],
    ) {
        Ok(session) => session,
        Err(_) => return Ok(before_send_failure(control)),
    };
    session.set_private_admission(admission, attempt.call_id());
    let identity = CallIdentity {
        system_id: call.request.system_start_id.clone(),
        run_id: call.request.flow_invocation_id.clone(),
        group_id: String::new(),
        work_id: call.request.activation_id.clone(),
        epoch: call.request.generation.clone(),
        effect_id: call.request.effect_id.clone(),
        provider_attempt_id: None,
        native_call_id: call.request.call_id.clone(),
    };
    let result = session
        .call_private(tool, arguments, Arc::new(NoHuman), &identity, control)
        .await;
    let end = match result {
        Ok(is_error) => {
            call.record_result(is_error).await?;
            CallEnd030::Returned {
                event: CallEvent030::ToolReturned {
                    is_error,
                    text: String::new(),
                    structured_content_json: Some("{}".into()),
                },
            }
        }
        Err(error) if error.code == "STORAGE" => {
            return Err(failure("STORAGE", "call", "Private MCP journal failed"))
        }
        Err(_) if call.has_intent().await? => {
            return Err(failure(
                "MCP_TERMINATION_UNCERTAIN",
                "call",
                "Private MCP tool result was not confirmed",
            ));
        }
        Err(error) => {
            if matches!(error.code.as_str(), "MCP_PRIVATE_REVOKED" | "PERMISSION") {
                call.prompt_state("revoked").await?;
            }
            before_send_failure(control)
        }
    };
    session.close_private(control).await;
    Ok(end)
}

pub(crate) async fn journal_installed(db: &mut SqliteConnection) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_flow030_private_mcp')",
    )
    .fetch_one(db)
    .await?)
}

/// Once a terminal response commits, session cleanup no longer consumes the
/// Call's machine budget. A timeout already committed before it is preserved.
pub(crate) async fn outcome_recorded(
    db: &mut SqliteConnection,
    system: &str,
    invocation: &str,
    activation: Option<&str>,
) -> Result<bool> {
    if !journal_installed(db).await? {
        return Ok(false);
    }
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM engine_flow030_private_mcp p
         JOIN engine_flow030_calls c USING(call_id)
         WHERE c.system_id=? AND c.invocation_id=? AND c.activation_id=?
         AND p.result IS NOT NULL)",
    )
    .bind(system)
    .bind(invocation)
    .bind(activation)
    .fetch_one(db)
    .await?)
}

/// Retire cards owned by a process or runtime generation that can no longer
/// receive an IPC reply. Intent and terminal status stay available for inspection.
pub(crate) async fn interrupt_cards(
    db: &mut SqliteConnection,
    generation: Option<&str>,
    system: Option<&str>,
    adopted_generation: Option<&str>,
) -> Result<()> {
    if !journal_installed(db).await? {
        return Ok(());
    }
    sqlx::query(
        "UPDATE engine_flow030_private_mcp SET prompt_state='interrupted',closed_ms=unixepoch('subsec')*1000
         WHERE prompt_state IN ('checking','awaiting')
         AND call_id IN (SELECT c.call_id FROM engine_flow030_calls c
             JOIN engine_flow030_owners o USING(system_id,invocation_id)
             WHERE o.status='live' AND (? IS NULL OR o.generation=?) AND (? IS NULL OR c.system_id=?) AND (? IS NULL OR o.generation<>?))",
    )
    .bind(generation).bind(generation).bind(system).bind(system).bind(adopted_generation).bind(adopted_generation).execute(db).await?;
    Ok(())
}
