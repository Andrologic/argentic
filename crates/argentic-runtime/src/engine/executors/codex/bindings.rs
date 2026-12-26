//! A resumed supervisor gets a new in-memory thread map. A fresh Codex
//! instance must still reject a thread already used by the same run, before
//! turn/start. The journal stores no thread ID and cannot resume a thread.
use super::{missing, steer::SteerContext030};
use crate::persistence::{
    flow030::{Activation030, FlowIdentity030},
    Result,
};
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
    id: &FlowIdentity030,
    activation: &str,
    instance: &str,
    start: &str,
    attempt: &str,
    thread_digest: &[u8],
) -> [u8; 32] {
    digest(&[
        b"argentic.codex.binding.v1",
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
    let key = digest(&[
        b"argentic.codex.thread.v1",
        id.system_start_id.as_bytes(),
        id.flow_invocation_id.as_bytes(),
        thread.as_bytes(),
    ]);
    let proof = binding(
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
            (system_id,invocation_id,activation_id,instance_id,thread_digest,binding_digest)
         SELECT system_id,invocation_id,?,?,?,? FROM engine_flow030_owners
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
    let (key, proof): (Vec<u8>, Vec<u8>) = sqlx::query_as(
        "SELECT thread_digest,binding_digest FROM engine_codex_thread_bindings
         WHERE system_id=? AND invocation_id=? AND activation_id=? AND instance_id=?",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(&work.id)
    .bind(instance)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| missing("thread"))?;
    if key.len() != 32 || proof != binding(id, &work.id, instance, start, attempt, &key) {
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
