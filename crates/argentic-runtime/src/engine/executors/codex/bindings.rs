//! A resumed supervisor gets a new in-memory thread map. A fresh Codex
//! instance must still reject a thread already used by the host, before
//! turn/start. The journal stores no thread ID and cannot resume a thread.
use super::{missing, steer::SteerContext030};
use crate::persistence::{
    flow030::{Activation030, FlowIdentity030},
    Result,
};
use futures::TryStreamExt;
use sha2::{Digest, Sha256};
use sqlx::SqliteConnection;

fn digest(fields: &[&[u8]]) -> [u8; 32] {
    let mut hash = Sha256::new();
    for field in fields {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    hash.finalize().into()
}

fn binding(
    version: i64,
    id: &FlowIdentity030,
    activation: &str,
    instance: &str,
    start: &str,
    attempt: &str,
    thread_digest: &[u8],
) -> [u8; 32] {
    digest(&[
        if version == 1 {
            b"argentic.codex.binding.v1"
        } else {
            b"argentic.codex.binding.v2"
        },
        id.system_start_id.as_bytes(),
        id.flow_invocation_id.as_bytes(),
        id.snapshot_id.as_bytes(),
        id.epoch.as_bytes(),
        activation.as_bytes(),
        instance.as_bytes(),
        start.as_bytes(),
        attempt.as_bytes(),
        thread_digest,
    ])
}

// Only pre-upgrade rows need this check. Their opaque, run-specific keys
// cannot be converted to host-wide keys without the native thread ID.
async fn check_legacy(db: &sqlx::SqlitePool, thread: &str) -> Result<()> {
    let mut rows = sqlx::query_as::<_, (String, String, Vec<u8>)>(
        "SELECT system_id,invocation_id,thread_digest FROM engine_codex_thread_bindings
         WHERE digest_version=1",
    )
    .fetch(db);
    while let Some((system, invocation, key)) = rows.try_next().await? {
        if key
            == digest(&[
                b"argentic.codex.thread.v1",
                system.as_bytes(),
                invocation.as_bytes(),
                thread.as_bytes(),
            ])
        {
            return Err(missing("thread"));
        }
    }
    Ok(())
}

pub(super) async fn record(context: &SteerContext030, thread: &str) -> Result<()> {
    let pool = context
        .operator
        .as_ref()
        .ok_or_else(|| missing("operator"))?
        .work_store();
    let attempt = &context.attempt;
    let id = attempt.identity();
    let work = attempt.work();
    let instance = work
        .agent_instance_id
        .as_deref()
        .ok_or_else(|| missing("instance"))?;
    check_legacy(&pool, thread).await?;
    let key = digest(&[b"argentic.codex.thread.v2", thread.as_bytes()]);
    let proof = binding(
        2,
        id,
        &work.activation_id,
        instance,
        attempt.start_effect_id(),
        attempt.provider_attempt_id(),
        &key,
    );
    // The unique constraints serialize concurrent first turns. A lost
    // acknowledgement is never permission to send another turn.
    let inserted = sqlx::query(
        "INSERT INTO engine_codex_thread_bindings
            (system_id,invocation_id,activation_id,instance_id,thread_digest,binding_digest,digest_version)
         SELECT system_id,invocation_id,?,?,?,?,2 FROM engine_flow030_owners
         WHERE system_id=? AND invocation_id=? AND owner_epoch=? AND generation=? AND status='live'
         ON CONFLICT DO NOTHING",
    )
    .bind(&work.activation_id)
    .bind(instance)
    .bind(key.as_slice())
    .bind(proof.as_slice())
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&attempt.owner().owner_epoch)
    .bind(attempt.generation())
    .execute(&pool)
    .await?;
    if inserted.rows_affected() != 1 {
        return Err(missing("thread"));
    }
    Ok(())
}

pub(crate) async fn verify(
    db: &mut SqliteConnection,
    id: &FlowIdentity030,
    work: &Activation030,
    attempt: &str,
) -> Result<()> {
    let instance = work
        .instance_id
        .as_deref()
        .ok_or_else(|| missing("instance"))?;
    let start = work
        .start_effect_id
        .as_deref()
        .ok_or_else(|| missing("effect"))?;
    let (key, proof, version): (Vec<u8>, Vec<u8>, i64) = sqlx::query_as(
        "SELECT thread_digest,binding_digest,digest_version FROM engine_codex_thread_bindings
         WHERE system_id=? AND invocation_id=? AND activation_id=? AND instance_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&work.id)
    .bind(instance)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| missing("thread"))?;
    if !matches!(version, 1 | 2)
        || key.len() != 32
        || proof != binding(version, id, &work.id, instance, start, attempt, &key)
    {
        return Err(missing("thread"));
    }
    Ok(())
}

pub(crate) async fn verify_count(
    db: &mut SqliteConnection,
    id: &FlowIdentity030,
    expected: usize,
) -> Result<()> {
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM engine_codex_thread_bindings WHERE system_id=? AND invocation_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .fetch_one(db)
    .await?;
    if usize::try_from(count) != Ok(expected) {
        return Err(missing("thread"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_upgraded_run_key_still_prevents_reuse_by_another_run() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let legacy = digest(&[b"argentic.codex.thread.v1", b"s", b"i", b"previous"]);
        sqlx::query(
            "CREATE TABLE engine_codex_thread_bindings AS
             SELECT 's' AS system_id,'i' AS invocation_id,? AS thread_digest",
        )
        .bind(legacy.as_slice())
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql(include_str!("../../../../assets/schema/codex_profile.sql"))
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            check_legacy(&pool, "previous").await.unwrap_err().code,
            "CORRELATION"
        );
        check_legacy(&pool, "another").await.unwrap();
    }
}
