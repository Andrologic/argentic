//! Versioned native clock storage. Tickets and decisions retain a short head
//! reference. A checkpoint and its indexed, committed suffix are read together.
use crate::agsdl_host_clock030::{HostClockInput030, HostClockOutput030};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::SqliteConnection;

use super::{flow030::FlowIdentity030, require, validate_json, Result};

const FORMAT: &str = "macro-agsdl-human-clock-journal/2";
const CHECKPOINT_INTERVAL: i64 = 32;

pub(crate) fn evaluate(job: &str) -> std::result::Result<String, crate::calculation::Failure> {
    argentic_core::calculation::clock_checkpoint(job, crate::native_numbers::normalize)
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Head {
    format: String,
    revision: i64,
    digest: String,
    checkpoint_sha256: Option<String>,
}

pub(crate) fn is_compact(head: &str) -> bool {
    head.starts_with("{\"format\":\"macro-agsdl-human-clock-journal/2\",")
}

pub(crate) fn initial_head() -> String {
    serde_json::to_string(&Head {
        format: FORMAT.into(),
        revision: 0,
        digest: String::new(),
        checkpoint_sha256: None,
    })
    .expect("serializable clock head")
}

fn sha(raw: &str) -> String {
    format!("{:x}", Sha256::digest(raw.as_bytes()))
}

fn revision(input: &HostClockInput030) -> Result<i64> {
    let rev = input.expected_revision.parse::<i64>().ok();
    require(
        rev.is_some_and(|r| (0..i64::MAX).contains(&r) && r.to_string() == input.expected_revision),
        "Invalid compact clock revision",
    )?;
    Ok(rev.expect("validated revision"))
}

fn next_head(
    input: &HostClockInput030,
    receipt: &str,
    checkpoint: Option<String>,
) -> Result<String> {
    Ok(serde_json::to_string(&Head {
        format: FORMAT.into(),
        revision: revision(input)? + 1,
        digest: sha(&serde_json::to_string(&(
            &input.state_json,
            &input.event_json,
            receipt,
            &checkpoint,
        ))?),
        checkpoint_sha256: checkpoint,
    })?)
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Segment {
    checkpoint: Option<String>,
    tail: Vec<String>,
}

impl Segment {
    pub(crate) fn job(&self, input: &HostClockInput030) -> Result<Value> {
        Ok(json!({
            "operation": "humanClock", "input": input,
            "checkpointJson": self.checkpoint, "tail": self.tail,
            "writeCheckpoint": (revision(input)? + 1) % CHECKPOINT_INTERVAL == 0,
        }))
    }

    pub(crate) fn seal(
        &mut self,
        input: &HostClockInput030,
        output: HostClockOutput030,
    ) -> Result<(HostClockOutput030, Option<&str>)> {
        let write_checkpoint = (revision(input)? + 1) % CHECKPOINT_INTERVAL == 0;
        require(
            write_checkpoint != output.state_json.is_empty(),
            "Missing or unexpected clock checkpoint",
        )?;
        let checkpoint = if write_checkpoint {
            validate_json(&output.state_json)?;
            self.checkpoint = Some(output.state_json);
            self.tail.clear();
            self.checkpoint.as_deref()
        } else {
            self.tail.push(input.event_json.clone());
            None
        };
        Ok((
            HostClockOutput030 {
                state_json: next_head(input, &output.receipt_json, checkpoint.map(sha))?,
                receipt_json: output.receipt_json,
            },
            checkpoint,
        ))
    }
}

pub(crate) async fn load_segment_tx(
    db: &mut SqliteConnection,
    input: &HostClockInput030,
) -> Result<Segment> {
    let id = &input.identity;
    let end = revision(input)?;
    let base = end - end % CHECKPOINT_INTERVAL;
    let (checkpoint, mut head) = if base == 0 {
        (None, initial_head())
    } else {
        let row: (String, String, String) = sqlx::query_as(
            "SELECT c.checkpoint_json,e.ticket_json,e.output_json FROM engine_flow030_clock_checkpoints_v1 c
             JOIN engine_flow030_clock_deltas_v1 d USING(system_id,invocation_id,revision)
             JOIN engine_flow030_clock_events e USING(system_id,invocation_id,event_id)
             WHERE system_id=? AND invocation_id=? AND revision=?",
        )
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(base)
        .fetch_one(&mut *db)
        .await?;
        let ticket: HostClockInput030 = serde_json::from_str(&row.1)?;
        let output: HostClockOutput030 = serde_json::from_str(&row.2)?;
        require(
            ticket.identity == *id
                && ticket.owner == input.owner
                && ticket.options_json == input.options_json
                && revision(&ticket)? + 1 == base
                && next_head(&ticket, &output.receipt_json, Some(sha(&row.0)))?
                    == output.state_json,
            "Clock checkpoint differs from its committed decision",
        )?;
        (Some(row.0), output.state_json)
    };
    let rows: Vec<(i64, String, String, String)> = sqlx::query_as(
        "SELECT d.revision,e.event_id,e.ticket_json,e.output_json FROM engine_flow030_clock_deltas_v1 d
         JOIN engine_flow030_clock_events e USING(system_id,invocation_id,event_id)
         WHERE system_id=? AND invocation_id=? AND d.revision>? AND d.revision<=? ORDER BY d.revision",
    )
    .bind(&id.system_start_id)
    .bind(&id.flow_invocation_id)
    .bind(base)
    .bind(end)
    .fetch_all(db)
    .await?;
    require(
        rows.len() as i64 == end - base,
        "Missing clock journal suffix",
    )?;
    let mut tail = Vec::with_capacity(rows.len());
    for (offset, (rev, event_id, raw, output)) in rows.into_iter().enumerate() {
        let ticket: HostClockInput030 = serde_json::from_str(&raw)?;
        let output: HostClockOutput030 = serde_json::from_str(&output)?;
        require(
            rev == base + offset as i64 + 1
                && revision(&ticket)? + 1 == rev
                && ticket.identity == *id
                && ticket.owner == input.owner
                && ticket.options_json == input.options_json
                && ticket.event_id == event_id
                && ticket.state_json == head
                && next_head(&ticket, &output.receipt_json, None)? == output.state_json,
            "Clock journal suffix differs",
        )?;
        head = output.state_json;
        tail.push(ticket.event_json);
    }
    require(
        head == input.state_json,
        "Clock head differs from its committed decision",
    )?;
    Ok(Segment { checkpoint, tail })
}

pub(crate) async fn retain_tx(
    db: &mut SqliteConnection,
    input: &HostClockInput030,
    output: &HostClockOutput030,
    checkpoint: Option<&str>,
) -> Result<()> {
    let id = &input.identity;
    let rev = revision(input)? + 1;
    require(
        (rev % CHECKPOINT_INTERVAL == 0) == checkpoint.is_some()
            && next_head(input, &output.receipt_json, checkpoint.map(sha))? == output.state_json,
        "Compact clock decision differs from its ticket",
    )?;
    sqlx::query("INSERT INTO engine_flow030_clock_deltas_v1 VALUES(?,?,?,?)")
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(rev)
        .bind(&input.event_id)
        .execute(&mut *db)
        .await?;
    if let Some(raw) = checkpoint {
        sqlx::query(
            "INSERT INTO engine_flow030_clock_checkpoints_v1 VALUES(?,?,?,?)
             ON CONFLICT(system_id,invocation_id) DO UPDATE SET revision=excluded.revision,checkpoint_json=excluded.checkpoint_json",
        )
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(rev)
        .bind(raw)
        .execute(db)
        .await?;
    }
    Ok(())
}

pub(crate) async fn index_tx(
    db: &mut SqliteConnection,
    id: &FlowIdentity030,
) -> Result<Vec<(i64, String)>> {
    Ok(sqlx::query_as("SELECT revision,event_id FROM engine_flow030_clock_deltas_v1 WHERE system_id=? AND invocation_id=? ORDER BY revision")
        .bind(&id.system_start_id).bind(&id.flow_invocation_id).fetch_all(db).await?)
}
