//! A retry can outlive the original supervisor. Verify the retained receipt
//! against the exact submission in the same snapshot as its idempotency key.
use super::{failure, HumanAnswerKey, HumanScope030, Result};
use crate::{api::HumanSubmission, engine::flow, persistence::opaque};
use futures::TryStreamExt;
use sqlx::{sqlite::SqliteRow, Row, SqliteConnection, SqlitePool};

// Keep an orphan visible. An inner join would turn an invalid key into
// permission to submit a second answer.
const ANSWERS: &str = concat!("SELECT k.answer_id,k.payload_sha256,k.receipt_id,k.invocation_id,
            f.source_json,r.request_id,r.revision,r.resolution_json,s.answer_json,s.origin,s.received_ms,s.accepted,",
     super::tickets::answer_proof!(),
     " AS answer_event
     FROM engine_human_answer_ids k
     LEFT JOIN engine_flow030_human_submissions s USING(system_id,invocation_id,receipt_id)
     LEFT JOIN engine_flow030_human_requests r USING(system_id,invocation_id,request_id)
     LEFT JOIN engine_flow030_runs f USING(system_id,invocation_id)
     WHERE k.system_id=?");

fn mismatch() -> crate::persistence::dto::EngineFailure {
    failure(
        "CORRELATION",
        "answerId",
        "Human receipt differs from the original submission",
    )
}

fn verified_receipt(row: &SqliteRow, system: &str) -> Result<String> {
    let field = |name: &str| row.try_get::<Option<&str>, _>(name)?.ok_or_else(mismatch);
    let answer_id = field("answer_id")?;
    let receipt = field("receipt_id")?;
    opaque(answer_id).map_err(|_| mismatch())?;
    if field("origin")? != "person" {
        return Err(mismatch());
    }
    let mut input = HumanSubmission {
        scope: HumanScope030 {
            system_start_id: system.into(),
            source: serde_json::from_str(field("source_json")?).map_err(|_| mismatch())?,
        },
        request_id: field("request_id")?.into(),
        // A request opens at revision zero.
        expected_revision: "0".into(),
        answer_id: Some(answer_id.into()),
        answer: serde_json::from_str(field("answer_json")?).map_err(|_| mismatch())?,
    };
    if !super::tickets::matches_answer(row, &input.request_id, receipt, &input.answer)? {
        return Err(mismatch());
    }
    let stored = field("payload_sha256")?;
    if flow::digest(&input)? != stored {
        // Earlier hosts could record a second submission after resolution.
        // Honor only the exact old receipt and its *rejected* arbitration.
        if row.try_get::<Option<i64>, _>("accepted")? != Some(0)
            || field("revision")? != "1"
            || row.try_get::<Option<&str>, _>("resolution_json")?.is_none()
        {
            return Err(mismatch());
        }
        input.expected_revision = "1".into();
        if flow::digest(&input)? != stored {
            return Err(mismatch());
        }
    }
    Ok(receipt.into())
}

impl HumanAnswerKey {
    pub(crate) async fn read_receipt(
        &self,
        pool: &SqlitePool,
        system_id: &str,
    ) -> Result<Option<String>> {
        let query = format!("{ANSWERS} AND k.answer_id=?");
        let Some(row) = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(system_id)
            .bind(&self.id)
            .fetch_optional(pool)
            .await?
        else {
            return Ok(None);
        };
        let receipt = verified_receipt(&row, system_id)?;
        if row.try_get::<&str, _>("payload_sha256")? != self.payload_sha256 {
            return Err(failure(
                "CONFLICT",
                "answerId",
                "answerId was already used with a different submission",
            ));
        }
        Ok(Some(receipt))
    }
}

pub(crate) async fn verify(
    db: &mut SqliteConnection,
    system: &str,
    invocation: &str,
) -> Result<()> {
    // Older captures and embedded hosts can predate keyed submissions.
    let indexed: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='engine_human_answer_ids')",
    )
    .fetch_one(&mut *db)
    .await?;
    if !indexed {
        return Ok(());
    }
    let mut receipts = std::collections::BTreeSet::new();
    let mut rows = sqlx::query(ANSWERS).bind(system).fetch(db);
    while let Some(row) = rows.try_next().await? {
        if row.try_get::<&str, _>("invocation_id")? != invocation
            || !receipts.insert(verified_receipt(&row, system)?)
        {
            return Err(mismatch());
        }
    }
    Ok(())
}
