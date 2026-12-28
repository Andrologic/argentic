pub(super) mod credential;

use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    },
};

use argentic_core::durable_json;
use argentic_harness::{
    providers::{Message, RunRequestBudget, RunRequestCheckpoint},
    r#loop::history_bytes,
};
use flate2::{read::DeflateDecoder, write::DeflateEncoder, Compression};
use serde::{de::IgnoredAny, Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{SqliteConnection, SqlitePool};

use self::credential::{ProviderBinding, ProviderCredential};

use crate::{
    harness::FlowWorkAttempt030,
    persistence::{
        dto::{EngineFailure, EngineSourceRevision},
        failure,
        flow030::{Activation030, FlowState030, Instance030, WorkResultRecord030},
        start030::StartCapture030,
        Result,
    },
};

// JSON escaping can enlarge a history beyond its retained message bytes.
// Oversized serializations stay in the in-memory representation.
const MAX_IDLE_JSON_BYTES: usize = 64 * 1024 * 1024;

/// Identifies an accepted work from which to restore one continuous session.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArgenticSessionCheckpoint {
    /// Run whose retained history is eligible for import.
    pub system_start_id: String,
    /// Last accepted activation in the continuous instance.
    pub activation_id: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SessionResume {
    pub(crate) checkpoint: ArgenticSessionCheckpoint,
    agent: String,
    selector: Instance030,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CheckpointHistory<T> {
    provider_binding: ProviderBinding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    run_budget: Option<RunRequestCheckpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restart_digest: Option<String>,
    messages: T,
}

impl SessionResume {
    pub(crate) const CAPTURE_KEY: &str = "argenticSessionResume";

    pub(crate) fn from_capture(private: &Value) -> Result<Option<Self>> {
        private
            .get(Self::CAPTURE_KEY)
            .map(|resume| serde_json::from_value(resume.clone()).map_err(Into::into))
            .transpose()
    }

    pub(super) async fn take_history(
        &self,
        pool: &SqlitePool,
        attempt: &FlowWorkAttempt030,
        source: &EngineSourceRevision,
        consumed: &AtomicBool,
        provider: &ProviderCredential<'_>,
    ) -> Result<Option<Vec<Message>>> {
        if consumed.load(Ordering::Relaxed) || self.agent != attempt.agent() {
            return Ok(None);
        }
        let selector: String = sqlx::query_scalar(
            "SELECT i.value ->> '$.selector'
             FROM engine_flow030_runs r, json_each(r.state_json,'$.instances') i
             WHERE r.system_id=? AND r.invocation_id=? AND i.value ->> '$.id'=?",
        )
        .bind(&attempt.identity().system_start_id)
        .bind(&attempt.identity().flow_invocation_id)
        .bind(&attempt.work().agent_instance_id)
        .fetch_optional(pool)
        .await?
        .ok_or_else(unavailable)?;
        if serde_json::from_str::<Instance030>(&selector)? != self.selector {
            return Ok(None);
        }
        let history = load_checkpoint(
            pool,
            source,
            &self.checkpoint.system_start_id,
            &self.checkpoint.activation_id,
            Some(provider),
        )
        .await?;
        // A failed read cannot consume an import and let a later onError
        // branch silently create an empty conversation for this instance.
        if consumed.swap(true, Ordering::Relaxed) {
            return Err(unavailable());
        }
        Ok(Some(history))
    }
}

pub(crate) fn unavailable() -> EngineFailure {
    failure(
        "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE",
        "work",
        "No eligible Argentic session checkpoint for this work and source",
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CheckpointUse {
    Inspect,
    Import,
    /// Host::session already replayed the same activation in this transaction.
    VerifiedSession,
}

async fn eligible_checkpoint(
    db: &mut SqliteConnection,
    source: &EngineSourceRevision,
    system_id: &str,
    activation_id: &str,
    purpose: CheckpointUse,
) -> Result<(StartCapture030, String, Instance030)> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_argentic_session_checkpoints')",
    ).fetch_one(&mut *db).await?;
    if !exists {
        return Err(unavailable());
    }
    let row: Option<(String, String, String, bool)> = sqlx::query_as(
        "SELECT c.instance_id,s.capture_json,r.state_json,
                EXISTS(SELECT 1 FROM engine_flow030_interruptions i WHERE i.system_id=c.system_id)
         FROM engine_argentic_session_checkpoints c
         JOIN engine_flow030_work_admissions a USING(system_id,invocation_id,activation_id)
         JOIN engine_flow030_runs r USING(system_id,invocation_id)
         JOIN engine_start030_requests s USING(system_id,invocation_id)
         WHERE c.system_id=? AND c.activation_id=? AND c.owner_epoch=a.owner_epoch
         AND length(c.history) BETWEEN 1 AND ?
         AND (NOT ? OR substr(c.history,1,1)=x'7B')
         AND EXISTS (
             SELECT 1 FROM engine_flow030_events e
             WHERE e.system_id=c.system_id AND e.invocation_id=c.invocation_id
             AND e.receipt_json IS NOT NULL
             AND json_extract(e.event_json,'$.kind.WorkResult.work.activationId')=c.activation_id
             AND json_extract(e.event_json,'$.kind.WorkResult.work.agentInstanceId')=c.instance_id
             AND json_extract(e.event_json,'$.kind.WorkResult.work.startEffectId')=a.start_effect_id
             AND json_extract(e.event_json,'$.kind.WorkResult.physical.descendants_joined')=1
             AND json_type(e.event_json,'$.kind.WorkResult.result.Completed')='object'
         )",
    )
    .bind(system_id)
    .bind(activation_id)
    .bind(MAX_IDLE_JSON_BYTES as i64)
    .bind(purpose != CheckpointUse::Inspect)
    .fetch_optional(&mut *db)
    .await?;
    let (instance, capture, state, interrupted) = row.ok_or_else(unavailable)?;
    let capture: StartCapture030 = serde_json::from_str(&capture)?;
    let state: FlowState030 = serde_json::from_str(&state)?;
    if capture.source != *source
        || capture.identity.system_start_id != system_id
        || capture.identity != state.identity
        || (state.verdict.is_none() && !interrupted)
        || state.activations.iter().any(|work| work.physical)
        || super::publication::instance_has_intent(db, &capture.identity, &instance).await?
    {
        return Err(unavailable());
    }
    let mcp_intents: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='engine_flow030_agent_mcp_http_intents')",
    )
    .fetch_one(&mut *db)
    .await?;
    if mcp_intents
        && sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(
                SELECT 1 FROM engine_flow030_agent_mcp_http_intents i
                JOIN engine_flow030_runs r USING(system_id,invocation_id)
                JOIN json_each(r.state_json,'$.activations') a
                    ON a.value ->> '$.id'=i.activation_id
                WHERE i.system_id=? AND a.value ->> '$.instanceId'=?
            )",
        )
        .bind(system_id)
        .bind(&instance)
        .fetch_one(&mut *db)
        .await?
    {
        return Err(unavailable());
    }
    let latest = state.activations.iter().rev().find(|work| {
        work.instance_id.as_deref() == Some(&instance) && work.start_effect_id.is_some()
    });
    if !latest.is_some_and(|work| {
        work.id == activation_id
            && matches!(work.result, Some(WorkResultRecord030::Completed { .. }))
    }) {
        return Err(unavailable());
    }
    let session = state
        .instances
        .into_iter()
        .find(|state| {
            state.id == instance && !state.discarded && state.selector != Instance030::New
        })
        .ok_or_else(unavailable)?;
    // A readable transcript alone is not proof of an accepted result. Replay
    // the source flow and work in this snapshot before import and before use.
    // An interrupted source can still have an unsettled human clock ticket.
    if purpose != CheckpointUse::VerifiedSession
        && !crate::persistence::replay_verify030::restart_history_matches(db, &capture.identity)
            .await?
    {
        return Err(unavailable());
    }
    Ok((capture, session.agent, session.selector))
}

/// Only verified terminal work may supply history to the replacement owner.
/// Keep coordinates until restore so only one uncompressed payload is read
/// at a time, even when many named instances were active before the wait.
pub(crate) struct RestartSession<'a> {
    pub(crate) latest: &'a Activation030,
    pub(crate) attempt: String,
    pub(crate) multiple: bool,
}

pub(crate) struct RestartCheckpoint<'a> {
    pub(crate) sessions: Vec<RestartSession<'a>>,
    /// Authoritative for parallel conversations and discarded instances.
    /// Older serial runs keep their budget in the last conversation payload.
    pub(crate) run_budget: Option<RunRequestCheckpoint>,
}

impl RestartCheckpoint<'_> {
    pub(crate) async fn restore(
        self,
        db: &mut SqliteConnection,
        executor: &mut dyn crate::harness::AgentExecutor030,
        capture: &StartCapture030,
    ) -> Result<()> {
        let executor = executor
            .as_any_mut()
            .and_then(|executor| executor.downcast_mut::<super::Executor>())
            .ok_or_else(unavailable)?;
        let plan: crate::persistence::flow030::FlowPlan030 =
            serde_json::from_str(&capture.compiled_plan_json)?;
        let ordered = super::run_checkpoint::required(&plan);
        let limit = executor.run_requests.limit();
        if ordered {
            // A discarded instance has no conversation to restore. Its model
            // and configured allowance still belong to this same execution.
            for frozen in plan.agents.iter().filter(|a| a["harness"] == "argentic") {
                executor.verify_evidence(frozen)?;
            }
            if let Some(budget) = self.run_budget {
                executor.run_requests = budget.restore(limit).ok_or_else(unavailable)?;
            } else if !self.sessions.is_empty() {
                return Err(unavailable());
            }
        } else if self.run_budget.is_some() || self.sessions.len() != 1 {
            return Err(unavailable());
        }
        let id = &capture.identity;
        for session in self.sessions {
            let latest = session.latest;
            let agent = latest.agent.as_ref().ok_or_else(unavailable)?;
            let instance = latest.instance_id.as_ref().ok_or_else(unavailable)?;
            let frozen = plan
                .agents
                .iter()
                .find(|entry| entry["agentName"] == *agent)
                .ok_or_else(unavailable)?;
            if !ordered {
                executor.verify_evidence(frozen)?;
            }
            let model = super::required(frozen, "modelName")?
                .parse()
                .map_err(|_| unavailable())?;
            let (_, key) = executor
                .config
                .provider(&model, executor.http.clone())
                .await?;
            let provider = ProviderCredential {
                root: executor.host.root(),
                value: key.as_deref().map(String::as_str),
            };
            let raw: Vec<u8> = sqlx::query_scalar(
                "SELECT history FROM engine_argentic_session_checkpoints
                 WHERE system_id=? AND invocation_id=? AND activation_id=? AND instance_id=?
                   AND length(history) BETWEEN 1 AND ? AND substr(history,1,1)=x'7B'",
            )
            .bind(&id.system_start_id)
            .bind(&id.flow_invocation_id)
            .bind(&latest.id)
            .bind(instance)
            .bind(MAX_IDLE_JSON_BYTES as i64)
            .fetch_optional(&mut *db)
            .await?
            .ok_or_else(unavailable)?;
            let (history, budget) = decode_checkpoint(
                &raw,
                &id.system_start_id,
                &latest.id,
                Some(&provider),
                &session.attempt,
                ordered || session.multiple,
            )?;
            if !ordered {
                executor.run_requests = budget
                    .and_then(|budget| budget.restore(limit))
                    .ok_or_else(unavailable)?;
            }
            let idle = (provider.live_digest(), IdleHistory::sleep(history));
            if executor
                .sessions
                .lock()
                .unwrap()
                .insert(instance.clone(), idle)
                .is_some()
            {
                return Err(unavailable());
            }
        }
        Ok(())
    }
}

pub(crate) async fn prepare_resume(
    pool: &SqlitePool,
    source: &EngineSourceRevision,
    current: &Value,
    checkpoint: &ArgenticSessionCheckpoint,
) -> Result<SessionResume> {
    let mut tx = pool.begin().await?;
    let (capture, agent, selector) = eligible_checkpoint(
        &mut tx,
        source,
        &checkpoint.system_start_id,
        &checkpoint.activation_id,
        CheckpointUse::Import,
    )
    .await?;
    // Validate the retained transcript before reserving a new Start. The
    // executor repeats this check with the live provider before transmission.
    checked_history(
        &mut tx,
        &checkpoint.system_start_id,
        &checkpoint.activation_id,
        None,
    )
    .await?;
    tx.commit().await?;
    let prior: Value = serde_json::from_str(&capture.private_capture_json)?;
    for key in [
        "callScopeJson",
        "callPermissionsJson",
        "nativeCatalogueJson",
        "hostPolicySha256",
    ] {
        if !current[key].is_string() || prior[key] != current[key] {
            return Err(failure(
                "ARGENTIC_SESSION_CONTEXT_CHANGED",
                "work",
                "Checkpoint scope, permissions or provider configuration changed",
            ));
        }
    }
    Ok(SessionResume {
        checkpoint: checkpoint.clone(),
        agent,
        selector,
    })
}

pub(crate) async fn read_checkpoint(
    pool: &SqlitePool,
    source: &EngineSourceRevision,
    system_id: &str,
    activation_id: &str,
) -> Result<Vec<Message>> {
    load_checkpoint(pool, source, system_id, activation_id, None).await
}

/// Inspect the same snapshot as the run projection. This only confirms an
/// import candidate. The next Start must still match the catalogue, context
/// and live provider binding before using any history.
pub(crate) async fn retained_checkpoint(
    db: &mut SqliteConnection,
    source: &EngineSourceRevision,
    system_id: &str,
    activation_id: &str,
) -> Result<bool> {
    if let Err(error) = eligible_checkpoint(
        db,
        source,
        system_id,
        activation_id,
        CheckpointUse::VerifiedSession,
    )
    .await
    {
        return match error.code.as_str() {
            "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE" => Ok(false),
            _ => Err(error),
        };
    }
    match checked_history(db, system_id, activation_id, None).await {
        Ok(_) => Ok(true),
        Err(error) if error.code == "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE" => Ok(false),
        Err(error) => Err(error),
    }
}

async fn load_checkpoint(
    pool: &SqlitePool,
    source: &EngineSourceRevision,
    system_id: &str,
    activation_id: &str,
    provider: Option<&ProviderCredential<'_>>,
) -> Result<Vec<Message>> {
    let mut tx = pool.begin().await?;
    eligible_checkpoint(
        &mut tx,
        source,
        system_id,
        activation_id,
        if provider.is_some() {
            CheckpointUse::Import
        } else {
            CheckpointUse::Inspect
        },
    )
    .await?;
    let history = checked_history(&mut tx, system_id, activation_id, provider).await?;
    tx.commit().await?;
    Ok(history)
}

async fn checked_history(
    db: &mut SqliteConnection,
    system_id: &str,
    activation_id: &str,
    provider: Option<&ProviderCredential<'_>>,
) -> Result<Vec<Message>> {
    let (raw, attempt, multiple): (Vec<u8>, Option<String>, bool) = sqlx::query_as(
        "SELECT c.history, h.receipt_json ->> '$.workAttempt.providerAttemptId',
                EXISTS(SELECT 1 FROM engine_argentic_session_checkpoints p
                       WHERE p.system_id=c.system_id AND p.invocation_id=c.invocation_id
                         AND p.instance_id=c.instance_id AND p.activation_id<>c.activation_id)
         FROM engine_argentic_session_checkpoints c
         JOIN engine_flow030_work_admissions a USING(system_id,invocation_id,activation_id,owner_epoch)
         JOIN engine_flow030_handoffs h ON h.system_id=a.system_id AND h.invocation_id=a.invocation_id
              AND h.effect_id=a.start_effect_id AND h.owner_epoch=a.owner_epoch AND h.generation=a.generation
         WHERE c.system_id=? AND c.activation_id=?",
    )
    .bind(system_id)
    .bind(activation_id)
    .fetch_optional(db)
    .await?
    .ok_or_else(unavailable)?;
    let attempt = attempt
        .filter(|id| !id.is_empty())
        .ok_or_else(unavailable)?;
    decode_checkpoint(&raw, system_id, activation_id, provider, &attempt, multiple)
        .map(|(history, _)| history)
}

fn decode_checkpoint(
    raw: &[u8],
    system_id: &str,
    activation_id: &str,
    provider: Option<&ProviderCredential<'_>>,
    attempt: &str,
    multiple: bool,
) -> Result<(Vec<Message>, Option<RunRequestCheckpoint>)> {
    let raw = std::str::from_utf8(raw).map_err(|_| unavailable())?;
    let (messages, budget, digest) = if raw.starts_with('[') {
        // Existing arrays remain available to the native operator, but the
        // eligibility check refuses to send them to a provider.
        (raw, None, None)
    } else {
        let history: CheckpointHistory<IgnoredAny> =
            serde_json::from_str(raw).map_err(|_| unavailable())?;
        if let Some(provider) = provider {
            provider.verify(system_id, activation_id, &history.provider_binding)?;
        }
        (
            checkpoint_messages(raw)?,
            history.run_budget,
            history.restart_digest,
        )
    };
    let history = decode_history(messages).map_err(|_| unavailable())?;
    if history
        .iter()
        .any(|message| matches!(message, Message::System(_)))
    {
        return Err(unavailable());
    }
    if !raw.starts_with('[') {
        match digest {
            Some(stored) if stored == restart_digest(attempt, &budget, &history)? => (),
            // Older single-work runs already supported restart with a budget.
            None if !multiple => (),
            _ => return Err(unavailable()),
        }
    }
    Ok((history, budget))
}

// The retained predecessor rows have no payload. Bind the cumulative snapshot
// to the unique native attempt even for a provider without a credential.
fn restart_digest(
    attempt: &str,
    budget: &Option<RunRequestCheckpoint>,
    messages: &[Message],
) -> Result<String> {
    let mut digest = Sha256::new();
    serde_json::to_writer(&mut digest, &(attempt, budget, messages))?;
    Ok(format!("{:x}", digest.finalize()))
}

fn checkpoint_messages(raw: &str) -> Result<&str> {
    Ok(durable_json::at_path(raw, &["messages"])
        .map_err(|_| unavailable())?
        .ok_or_else(unavailable)?
        .get())
}

fn decode_history(raw: &str) -> serde_json::Result<Vec<Message>> {
    let Value::Array(messages) = durable_json::value(raw)? else {
        return Err(serde::de::Error::custom("Expected a message history array"));
    };
    messages
        .into_iter()
        .map(Message::from_checkpoint_value)
        .collect()
}

/// Stage context before the controller's terminal transaction. A row is
/// evidence of stored context only, never evidence that work ended.
pub(super) async fn stage_checkpoint(
    pool: &SqlitePool,
    attempt: &FlowWorkAttempt030,
    messages: &[Message],
    run_requests: &RunRequestBudget,
    provider: &ProviderCredential<'_>,
) -> Result<()> {
    let work = attempt.work();
    let Some(instance) = &work.agent_instance_id else {
        return Ok(());
    };
    let identity = attempt.identity();
    let run_budget = run_requests.idle_checkpoint();
    let checkpoint = CheckpointHistory {
        provider_binding: provider.bind(&identity.system_start_id, &work.activation_id)?,
        restart_digest: Some(restart_digest(
            attempt.provider_attempt_id(),
            &run_budget,
            messages,
        )?),
        run_budget,
        messages,
    };
    let mut history = Vec::new();
    serde_json::to_writer(&mut history, &checkpoint)?;
    if history.len() > MAX_IDLE_JSON_BYTES
        || std::str::from_utf8(&history)
            .ok()
            .and_then(|raw| checkpoint_messages(raw).ok())
            .is_none_or(|messages| decode_history(messages).is_err())
    {
        return Err(failure(
            "ARGENTIC_SESSION_HISTORY",
            "work",
            "Session history cannot be checkpointed",
        ));
    }
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
    if super::publication::instance_has_intent(&mut tx, identity, instance).await? {
        return Ok(());
    }
    sqlx::query(crate::sqlite::ARGENTIC_CHECKPOINT_SCHEMA)
        .execute(&mut *tx)
        .await?;
    let inserted = sqlx::query(
        "INSERT INTO engine_argentic_session_checkpoints
         (system_id, invocation_id, activation_id, instance_id, owner_epoch, history)
         SELECT ?1, ?2, ?3, ?4, ?5, ?6
         WHERE EXISTS(SELECT 1 FROM engine_flow030_owners
             WHERE system_id=?1 AND invocation_id=?2 AND owner_epoch=?5 AND generation=?7 AND status='live')
         AND ?3 = (
             SELECT a.value ->> '$.id'
             FROM engine_flow030_runs r, json_each(r.state_json,'$.activations') a
             WHERE r.system_id=?1 AND r.invocation_id=?2 AND a.value ->> '$.instanceId'=?4
             AND a.value ->> '$.startEffectId' IS NOT NULL
             ORDER BY a.key DESC LIMIT 1
         )
         AND NOT EXISTS (
             SELECT 1 FROM engine_flow030_runs r, json_each(r.state_json,'$.activations') a
             WHERE r.system_id=?1 AND r.invocation_id=?2
             AND a.value ->> '$.instanceId'=?4 AND a.value ->> '$.id'<>?3
             AND a.value ->> '$.startEffectId' IS NOT NULL
             AND (a.value ->> '$.result.kind' IS NOT 'completed' OR NOT EXISTS (
                 SELECT 1 FROM engine_argentic_session_checkpoints p
                 WHERE p.system_id=?1 AND p.invocation_id=?2 AND p.activation_id=a.value ->> '$.id'
             ))
         )
         ON CONFLICT(system_id, invocation_id, activation_id) DO NOTHING",
    )
    .bind(&identity.system_start_id)
    .bind(&identity.flow_invocation_id)
    .bind(&work.activation_id)
    .bind(instance)
    .bind(&attempt.owner().owner_epoch)
    .bind(history)
    .bind(attempt.generation())
    .execute(&mut *tx)
    .await?;
    if inserted.rows_affected() == 1 {
        // The latest started work already makes earlier checkpoints ineligible.
        // Keep their rows as continuity evidence for the next checkpoint.
        sqlx::query(
            "UPDATE engine_argentic_session_checkpoints SET history=x''
             WHERE system_id=? AND invocation_id=? AND instance_id=?
               AND activation_id<>? AND length(history)>0",
        )
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .bind(instance)
        .bind(&work.activation_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(super) enum IdleHistory {
    Messages(Vec<Message>),
    Compressed(Box<[u8]>),
}

pub(super) type IdleSessions = Mutex<BTreeMap<String, (Option<[u8; 32]>, IdleHistory)>>;

impl IdleHistory {
    pub(super) fn sleep(mut messages: Vec<Message>) -> Self {
        let bytes = history_bytes(&messages);
        if bytes >= 64 * 1024 {
            let mut encoder = DeflateEncoder::new(Vec::new(), Compression::fast());
            if serde_json::to_writer(&mut encoder, &messages).is_ok() {
                if let Ok(encoded) = encoder.finish() {
                    if encoded.len() <= bytes * 3 / 4
                        && Self::decode(&encoded).is_ok_and(|decoded| decoded == messages)
                    {
                        return Self::Compressed(encoded.into_boxed_slice());
                    }
                }
            }
        }
        messages.shrink_to_fit();
        Self::Messages(messages)
    }

    fn decode(bytes: &[u8]) -> std::io::Result<Vec<Message>> {
        Self::decode_bounded(bytes, MAX_IDLE_JSON_BYTES)
    }

    fn decode_bounded(bytes: &[u8], limit: usize) -> std::io::Result<Vec<Message>> {
        use std::io::Read;

        // Inflate first: serde_json reads byte by byte from a reader.
        let mut json = Vec::with_capacity(bytes.len().saturating_mul(4).min(limit));
        DeflateDecoder::new(bytes)
            .take(limit as u64 + 1)
            .read_to_end(&mut json)?;
        if json.len() > limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "The decoded Argentic session history exceeds its byte limit",
            ));
        }
        let raw = std::str::from_utf8(&json).map_err(std::io::Error::other)?;
        Ok(decode_history(raw)?)
    }

    /// Removes the instance history and decodes it outside the sessions lock.
    /// A history that cannot be decoded is put back unchanged.
    pub(super) fn take(
        sessions: &IdleSessions,
        instance: &str,
        provider_digest: Option<[u8; 32]>,
    ) -> Result<Vec<Message>> {
        let mut saved = sessions.lock().unwrap();
        if saved
            .get(instance)
            .is_some_and(|(prior, _)| *prior != provider_digest)
        {
            return Err(credential::changed());
        }
        let Some((_, idle)) = saved.remove(instance) else {
            return Ok(Vec::new());
        };
        drop(saved);
        let bytes = match idle {
            Self::Messages(messages) => return Ok(messages),
            Self::Compressed(bytes) => bytes,
        };
        Self::decode(&bytes).map_err(|_| {
            sessions
                .lock()
                .unwrap()
                .insert(instance.to_owned(), (provider_digest, Self::Compressed(bytes)));
            failure(
                "ARGENTIC_SESSION_HISTORY",
                "work",
                "Could not restore the continuous session history. The stored history was retained.",
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_history_preserves_private_keys_in_provider_replay() {
        let messages = r#"[{"Assistant":{"text":"","reasoning":"","calls":[],"replay":{"format":"Responses","model":{"provider":"local","model":"model","variant":null},"items":[{"$serde_json::private::RawValue":1,"type":"reasoning"}]}}}]"#;
        let checkpoint = format!(r#"{{"providerBinding":{{}},"messages":{messages}}}"#);
        let raw = checkpoint_messages(&checkpoint).unwrap();
        let history = decode_history(raw).unwrap();
        assert!(durable_json::equal(raw, &serde_json::to_string(&history).unwrap()).unwrap());
    }

    #[test]
    fn idle_history_decode_bounds_inflated_bytes() {
        let history = vec![Message::User("repeat ".repeat(512))];
        let expected = serde_json::to_vec(&history).unwrap();
        let mut encoder = DeflateEncoder::new(Vec::new(), Compression::fast());
        serde_json::to_writer(&mut encoder, &history).unwrap();
        let compressed = encoder.finish().unwrap();
        assert!(compressed.len() < expected.len() / 4);
        assert_eq!(
            IdleHistory::decode_bounded(&compressed, expected.len()).unwrap(),
            history,
        );
        let error = IdleHistory::decode_bounded(&compressed, expected.len() - 1).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn idle_history_round_trips_provider_replay() {
        let mut history = vec![Message::User("texte français".repeat(8192))];
        history.push(
            serde_json::from_value(serde_json::json!({
                "Assistant": {
                    "text": "done",
                    "reasoning": "private",
                    "calls": [{"id":"call-1","name":"read","arguments":"{\"path\":\"file\"}"}],
                    "replay": {
                        "format": "Responses",
                        "model": {"provider":"local","model":"model","variant":null},
                        "items": [{"type":"reasoning","encrypted_content":"opaque"}]
                    }
                }
            }))
            .unwrap(),
        );
        history.push(Message::Tool {
            call_id: "call-1".into(),
            content: "résultat".into(),
        });
        let initial = history_bytes(&history);
        let idle = IdleHistory::sleep(history.clone());
        let IdleHistory::Compressed(compressed) = &idle else {
            panic!("large idle history should hibernate");
        };
        let retained = compressed.len() + std::mem::size_of::<IdleHistory>();
        println!("idle instance: {retained} B retained for {initial} B of conversation");
        assert!(retained < initial / 4);
        let provider = Some([1; 32]);
        let sessions = Mutex::new(BTreeMap::from([("worker".into(), (provider, idle))]));
        let error = IdleHistory::take(&sessions, "worker", Some([2; 32])).unwrap_err();
        assert_eq!(error.code, "ARGENTIC_SESSION_PROVIDER_CHANGED");
        assert_eq!(
            IdleHistory::take(&sessions, "worker", provider).unwrap(),
            history
        );
        assert!(sessions.lock().unwrap().is_empty());
    }

    #[test]
    fn provider_replay_at_the_json_depth_limit_stays_live() {
        let wire = format!(
            r#"{{"item":{{"type":"reasoning","metadata":{}0{}}}}}"#,
            "[".repeat(124),
            "]".repeat(124)
        );
        let event: serde_json::Value = serde_json::from_str(&wire).unwrap();
        let assistant = serde_json::from_value(serde_json::json!({
            "Assistant": {
                "text": "",
                "reasoning": "",
                "calls": [],
                "replay": {
                    "format": "Responses",
                    "model": {"provider":"local","model":"model","variant":null},
                    "items": [event["item"].clone()]
                }
            }
        }))
        .unwrap();
        let history = vec![Message::User("large".repeat(16384)), assistant];
        let mut encoder = DeflateEncoder::new(Vec::new(), Compression::fast());
        serde_json::to_writer(&mut encoder, &history).unwrap();
        let compressed = encoder.finish().unwrap();
        assert!(IdleHistory::decode(&compressed).is_err());

        let idle = IdleHistory::sleep(history.clone());
        assert!(matches!(idle, IdleHistory::Messages(_)));
        let sessions = Mutex::new(BTreeMap::from([("worker".into(), (None, idle))]));
        assert_eq!(
            IdleHistory::take(&sessions, "worker", None).unwrap(),
            history
        );

        // Verify waking a stored history from an older implementation is non-destructive.
        sessions.lock().unwrap().insert(
            "worker".into(),
            (
                None,
                IdleHistory::Compressed(compressed.clone().into_boxed_slice()),
            ),
        );
        let error = IdleHistory::take(&sessions, "worker", None).unwrap_err();
        assert_eq!(error.code, "ARGENTIC_SESSION_HISTORY");
        assert!(
            matches!(&sessions.lock().unwrap()["worker"], (None, IdleHistory::Compressed(bytes)) if **bytes == compressed)
        );
    }
}
