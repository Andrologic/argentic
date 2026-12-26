//! Durable human clock tickets, evaluation, and deadline reconciliation.

use super::{require, uuid, validation, EngineOwner, FlowIdentity030, HumanBroker030};
use crate::{
    engine::{
        host::HostState,
        runtime::clock::{HostClockInput030, HostClockOutput030},
    },
    persistence::{clock_journal030, failure, flow030::FlowState030, validate_json, Result},
};
use serde_json::{json, Value};
use sqlx::{Connection, Row, SqliteConnection};
use tokio_util::sync::CancellationToken;
#[cfg(all(test, feature = "agsdl-engine-qa", debug_assertions))]
use {crate::engine::runtime::clock::Clock030, std::sync::Arc};

impl HumanBroker030 {
    /// Exactly one unresolved clock ticket per flow. An uncertain commit blocks
    /// new admissions/answers until pump/readback reconciles this exact ticket.
    pub(super) async fn reserve(
        &self,
        db: &mut SqliteConnection,
        event: Value,
        now: &str,
    ) -> Result<()> {
        let row = self.clock_row(db).await?;
        Self::reserve_ticket(db, &self.identity, &self.journal_owner, &row, event, now).await
    }

    // Exclusive restart has replayed the clock, with no pending ticket, holds
    // or human pauses. Downtime counts against the original machine budget.
    pub(crate) async fn reserve_recovered_call_tx(
        db: &mut SqliteConnection,
        identity: &FlowIdentity030,
        activation: &str,
        now: u64,
    ) -> Result<()> {
        let row = sqlx::query(
            "SELECT c.*,w.admitted_ms,w.timeout_json FROM engine_flow030_clock c
             JOIN engine_flow030_clock_works w USING(system_id,invocation_id)
             WHERE c.system_id=? AND c.invocation_id=? AND w.activation_id=?
               AND w.kind='call' AND w.retired=0 AND w.timeout_json IS NOT NULL
               AND NOT EXISTS(SELECT 1 FROM engine_flow030_clock_events e
                 WHERE e.system_id=c.system_id AND e.invocation_id=c.invocation_id AND e.output_json IS NULL)"
        )
        .bind(&identity.system_start_id)
        .bind(&identity.flow_invocation_id)
        .bind(activation)
        .fetch_optional(&mut *db)
        .await?
        .ok_or_else(|| failure("CORRELATION", "clock", "Missing active Call clock"))?;
        let started = validation::ms(row.try_get("admitted_ms")?)?;
        let elapsed = now
            .checked_sub(started)
            .ok_or_else(|| failure("CORRELATION", "clock", "Call clock origin is in the future"))?;
        let remaining = validation::machine_remaining_ms030(row.try_get("timeout_json")?, elapsed)?;
        require(
            remaining.as_deref() != Some("0"),
            "Recovered Call outside its machine budget",
        )?;
        let owner = EngineOwner {
            system_start_id: identity.system_start_id.clone(),
            owner_epoch: row.try_get("owner_epoch")?,
        };
        Self::reserve_ticket(
            db,
            identity,
            &owner,
            &row,
            json!({"kind":"retire","workId":activation}),
            &now.to_string(),
        )
        .await
    }

    /// Exclusive restart only. The caller has authenticated the settled,
    /// IO-free approval handoff against the captured plan and active visit.
    /// A gap before the native clock transaction is recoverable only when
    /// no request, clock admission or ticket exists for this work.
    pub(crate) async fn reserve_recovered_approval_tx(
        db: &mut SqliteConnection,
        effect: &crate::persistence::flow030::FlowEffect030,
        step: &crate::persistence::flow030::Step030,
        writer: (&str, &str),
        now: u64,
    ) -> Result<bool> {
        use crate::persistence::flow030::FlowEffectKind030;
        let FlowEffectKind030::Start {
            work,
            step: Some(address),
            agent: None,
            ..
        } = &effect.kind
        else {
            return Ok(false);
        };
        if step.r#type != "approval"
            || step.address != *address
            || work.agent_instance_id.is_some()
            || work.start_effect_id != effect.id
        {
            return Ok(false);
        }
        let id = &effect.identity;
        let row = sqlx::query(
            "SELECT c.*,h.started_ms FROM engine_flow030_clock c
             JOIN engine_flow030_handoff_clock h USING(system_id,invocation_id)
             JOIN engine_flow030_owners a ON a.system_id=h.system_id AND a.invocation_id=h.invocation_id
               AND a.owner_epoch=h.owner_epoch AND a.generation=h.generation AND a.status='live'
             WHERE c.system_id=?1 AND c.invocation_id=?2 AND h.start_effect_id=?3
               AND h.owner_epoch=?4 AND h.generation=?5
               AND NOT EXISTS(SELECT 1 FROM engine_flow030_clock_works
                 WHERE system_id=?1 AND invocation_id=?2 AND (activation_id=?6 OR start_effect_id=?3))
               AND NOT EXISTS(SELECT 1 FROM engine_flow030_work_admissions
                 WHERE system_id=?1 AND invocation_id=?2 AND (activation_id=?6 OR start_effect_id=?3))
               AND NOT EXISTS(SELECT 1 FROM engine_flow030_clock_controls
                 WHERE system_id=?1 AND invocation_id=?2 AND activation_id=?6)
               AND NOT EXISTS(SELECT 1 FROM engine_flow030_human_requests r,json_each(r.work_ids_json) w
                 WHERE r.system_id=?1 AND r.invocation_id=?2 AND w.value=?6)
               AND NOT EXISTS(SELECT 1 FROM engine_flow030_clock_events
                 WHERE system_id=?1 AND invocation_id=?2 AND (output_json IS NULL
                   OR json_extract(ticket_json ->> '$.eventJson','$.event.workId')=?6))",
        )
        .bind(&id.system_start_id)
        .bind(&id.flow_invocation_id)
        .bind(&work.start_effect_id)
        .bind(writer.0)
        .bind(writer.1)
        .bind(&work.activation_id)
        .fetch_optional(&mut *db)
        .await?;
        let Some(row) = row else { return Ok(false) };
        let started: &str = row.try_get("started_ms")?;
        let journal = (row.try_get("owner_epoch")?, row.try_get("generation")?);
        if validation::ms(started)? > now
            || (journal != writer
                && !crate::engine::flow::recovery::previous_owner(
                    db,
                    id,
                    journal.0,
                    Some(journal.1),
                )
                .await?)
        {
            return Ok(false);
        }
        let owner = |epoch: &str| EngineOwner {
            system_start_id: id.system_start_id.clone(),
            owner_epoch: epoch.into(),
        };
        let owned = super::OwnedHumanWork030 {
            identity: id.clone(),
            owner: owner(writer.0),
            generation: writer.1.into(),
            reference: work.clone(),
            kind: "approval".into(),
            provider_attempt_id: None,
        };
        let declaration = argentic_core::durable_json::value(&step.declaration_json)?;
        let answer_timeout = declaration.get("answerTimeoutMs").map(Value::to_string);
        let event = Self::insert_clock_admission(
            db,
            &owned,
            effect,
            &declaration,
            started,
            step.timeout_ms_json.as_deref(),
            answer_timeout.as_deref(),
        )
        .await?;
        Self::reserve_ticket(db, id, &owner(journal.0), &row, event, &now.to_string()).await?;
        Ok(true)
    }

    async fn reserve_ticket(
        db: &mut SqliteConnection,
        identity: &FlowIdentity030,
        owner: &EngineOwner,
        row: &sqlx::sqlite::SqliteRow,
        event: Value,
        now: &str,
    ) -> Result<()> {
        require(
            now.parse::<u64>().ok() >= row.try_get::<&str, _>("observed_ms")?.parse::<u64>().ok(),
            "Native time moved backwards",
        )?;
        let event_id = uuid();
        let input = HostClockInput030 {
            identity: identity.clone(),
            owner: owner.clone(),
            event_id: event_id.clone(),
            expected_revision: row.try_get("revision")?,
            state_json: row.try_get("state_json")?,
            event_json: json!({"owner":owner,"eventId":event_id,"nowMs":now,"event":event})
                .to_string(),
            options_json: json!({"maxSliceMs":2147483647}).to_string(),
        };
        let inserted = sqlx::query("INSERT INTO engine_flow030_clock_events(system_id,invocation_id,event_id,ticket_json) VALUES(?,?,?,?)")
            .bind(&identity.system_start_id).bind(&identity.flow_invocation_id).bind(event_id).bind(serde_json::to_string(&input)?).execute(db).await?;
        if inserted.rows_affected() != 1 {
            return Err(failure("STORAGE", "clock", "Clock ticket was not reserved"));
        }
        Ok(())
    }
    pub(crate) async fn reserve_operator_clock(
        &self,
        db: &mut SqliteConnection,
        before: &FlowState030,
        event_id: &str,
    ) -> Result<()> {
        let raw: String = sqlx::query_scalar(
            "SELECT state_json FROM engine_flow030_runs WHERE system_id=? AND invocation_id=?",
        )
        .bind(&self.identity.system_start_id)
        .bind(&self.identity.flow_invocation_id)
        .fetch_one(&mut *db)
        .await?;
        let after: FlowState030 = serde_json::from_str(&raw)?;
        let active: Vec<String> = sqlx::query_scalar("SELECT activation_id FROM engine_flow030_clock_works WHERE system_id=? AND invocation_id=? AND kind='agent' AND retired=0 ORDER BY rowid")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id)
            .fetch_all(&mut *db).await?;
        let mut held = Vec::new();
        let mut released = Vec::new();
        for id in active {
            match (
                before.operator_holds.contains_key(&id),
                after.operator_holds.contains_key(&id),
            ) {
                (false, true) => held.push(id),
                (true, false) => released.push(id),
                _ => (),
            }
        }
        if held.is_empty() && released.is_empty() {
            return Ok(());
        }
        let requests = sqlx::query("SELECT request_id,work_ids_json,resolution_json FROM engine_flow030_human_requests WHERE system_id=? AND invocation_id=? AND kind='ask' AND delivery='pending' ORDER BY rowid")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id)
            .fetch_all(&mut *db).await?;
        let mut cancel_asks = Vec::new();
        let mut close_asks = Vec::new();
        for request in requests {
            let works: Vec<String> = serde_json::from_str(request.try_get("work_ids_json")?)?;
            if works.iter().any(|id| held.contains(id)) {
                let request_id: String = request.try_get("request_id")?;
                if request
                    .try_get::<Option<&str>, _>("resolution_json")?
                    .is_some()
                {
                    self.reserve_resolution(db, &request_id).await?;
                } else {
                    cancel_asks.push(request_id.clone());
                }
                close_asks.push(request_id);
            }
        }
        let mut event =
            json!({"kind":"operatorHold","held":held,"released":released,"cancelAsks":cancel_asks});
        if !close_asks.is_empty() {
            event["closedAsks"] = json!({"operatorEventId":event_id,"requestIds":close_asks});
        }
        self.reserve(db, event, &self.clock.now_ms().to_string())
            .await
    }

    pub(super) async fn operator_held(&self, db: &mut SqliteConnection, id: &str) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (
            SELECT 1 FROM engine_flow030_runs r, json_each(r.state_json, '$.operatorHolds') h
            WHERE r.system_id=? AND r.invocation_id=? AND h.key=?)",
        )
        .bind(&self.identity.system_start_id)
        .bind(&self.identity.flow_invocation_id)
        .bind(id)
        .fetch_one(db)
        .await?)
    }
    /// The caller holds the broker operation lock through any dependent Stop.
    pub(crate) async fn observe_deadlines(&self, host: &HostState) -> Result<()> {
        let cancel = CancellationToken::new();
        self.pump(host, &cancel).await?;
        if self.next_wake_ms().await? == Some(0) {
            self.tick(host).await?;
            self.pump(host, &cancel).await?;
        }
        Ok(())
    }

    pub(crate) async fn tick(&self, host: &HostState) -> Result<()> {
        self.event(host, json!({"kind":"tick"})).await
    }
    // Flow transactions can reserve retirements and operator clock changes.
    // Clock writers hold the broker operation lock and apply that exact
    // reservation before appending their own event.
    pub(super) async fn settle_pending_flow_clock(&self, host: &HostState) -> Result<()> {
        let pending: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM engine_flow030_clock_events
              WHERE system_id=? AND invocation_id=? AND output_json IS NULL
                AND json_extract(ticket_json ->> '$.eventJson', '$.event.kind') IN ('retire','operatorHold'))",
        )
        .bind(&self.identity.system_start_id)
        .bind(&self.identity.flow_invocation_id)
        .fetch_one(&self.pool)
        .await?;
        if pending {
            self.pump(host, &CancellationToken::new()).await?;
        }
        Ok(())
    }

    pub(super) async fn event(&self, host: &HostState, event: Value) -> Result<()> {
        self.settle_pending_flow_clock(host).await?;
        let lease = host.start_lease().await?;
        let _gate = host
            .run_admission_lock(&self.identity.system_start_id)
            .lock_owned()
            .await;
        let mut connection = self.durable_connection().await?;
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
        self.guard(&mut tx, &lease).await?;
        self.reserve(&mut tx, event, &self.clock.now_ms().to_string())
            .await?;
        tx.commit().await?;
        Ok(())
    }
    /// Execute the distinct pure resident job OUTSIDE the admission/SQL locks.
    /// Calling pump again after a lost commit acknowledgment reads the journal;
    /// it cannot replay a delivery or allocate a new machine budget.
    pub(crate) async fn pump(
        &self,
        host: &HostState,
        cancelled: &CancellationToken,
    ) -> Result<Option<HostClockOutput030>> {
        let (input, mut segment) = {
            let lease = host.start_lease().await?;
            let _gate = host
                .run_admission_lock(&self.identity.system_start_id)
                .lock_owned()
                .await;
            let mut connection = self.durable_connection().await?;
            let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
            self.guard(&mut tx, &lease).await?;
            let raw: Option<String> = sqlx::query_scalar("SELECT ticket_json FROM engine_flow030_clock_events WHERE system_id=? AND invocation_id=? AND output_json IS NULL")
                .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).fetch_optional(&mut *tx).await?;
            let Some(raw) = raw else {
                tx.commit().await?;
                return Ok(None);
            };
            let input: HostClockInput030 = serde_json::from_str(&raw)?;
            let segment = if clock_journal030::is_compact(&input.state_json) {
                Some(clock_journal030::load_segment_tx(&mut tx, &input).await?)
            } else {
                None
            };
            tx.commit().await?;
            (input, segment)
        };
        #[cfg(test)]
        host.flow030().operator_test_yield("clock.reserved").await;
        let (output, checkpoint) = if let Some(segment) = &mut segment {
            let output = self
                .jobs
                .evaluate_segment(&self.generation, segment.job(&input)?, cancelled)
                .await?;
            segment.seal(&input, output)?
        } else {
            (
                self.jobs
                    .evaluate(&self.generation, input.clone(), cancelled)
                    .await?,
                None,
            )
        };
        #[cfg(test)]
        host.flow030().operator_test_yield("clock.evaluated").await;
        let lease = host.start_lease().await?;
        let _gate = host
            .run_admission_lock(&self.identity.system_start_id)
            .lock_owned()
            .await;
        let mut connection = self.durable_connection().await?;
        let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
        let capture = self.guard(&mut tx, &lease).await?;
        #[cfg(test)]
        host.flow030().operator_test_yield("clock.commit").await;
        let resolved = self
            .commit(
                &mut tx,
                &input,
                &output,
                checkpoint,
                &capture.versions.contract,
            )
            .await?;
        #[cfg(test)]
        if checkpoint.is_some() {
            host.flow030()
                .operator_test_yield("clock.checkpoint.written")
                .await;
        }
        lease.ensure_live()?;
        tx.commit().await?;
        if !resolved.is_empty() {
            if let Ok(mut validators) = self.question_validators.lock() {
                for request in &resolved {
                    validators.remove(request);
                }
            }
        }
        #[cfg(test)]
        host.flow030().operator_test_yield("clock.ack").await;
        Ok(Some(output))
    }
    async fn commit(
        &self,
        db: &mut SqliteConnection,
        input: &HostClockInput030,
        output: &HostClockOutput030,
        checkpoint: Option<&str>,
        contract: &str,
    ) -> Result<Vec<String>> {
        let stored: Option<String> = sqlx::query_scalar("SELECT output_json FROM engine_flow030_clock_events WHERE system_id=? AND invocation_id=? AND event_id=? AND ticket_json=?")
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&input.event_id).bind(serde_json::to_string(input)?).fetch_one(&mut *db).await?;
        if let Some(stored) = stored {
            require(
                stored == serde_json::to_string(output)?,
                "Conflicting clock completion",
            )?;
            return Ok(Vec::new());
        }
        validate_json(&output.state_json)?;
        validate_json(&output.receipt_json)?;
        let compact = clock_journal030::is_compact(&input.state_json);
        if !compact {
            let journal: Value = argentic_core::durable_json::value(&output.state_json)?;
            let old: Value = if input.state_json.is_empty() {
                json!({"entries":[]})
            } else {
                serde_json::from_str(&input.state_json)?
            };
            let entries = journal["entries"]
                .as_array()
                .ok_or_else(|| failure("CORRELATION", "clock", "Journal entries absent"))?;
            let previous = old["entries"]
                .as_array()
                .ok_or_else(|| failure("CORRELATION", "clock", "Stored journal invalid"))?;
            require(
                journal["format"] == "macro-agsdl-human-clock-journal/1"
                    && journal["owner"] == serde_json::to_value(&self.journal_owner)?
                    && journal["options"]
                        == argentic_core::durable_json::value(&input.options_json)?
                    && entries.len() == previous.len() + 1
                    && entries[..previous.len()] == previous[..]
                    && entries.last()
                        == Some(
                            &json!({"eventJson":input.event_json,"receiptJson":output.receipt_json}),
                        ),
                "Pure clock journal attribution differs",
            )?;
        }
        let event: Value = argentic_core::durable_json::value(&input.event_json)?;
        require(
            input.identity == self.identity
                && input.owner == self.journal_owner
                && event["owner"] == serde_json::to_value(&self.journal_owner)?
                && event["eventId"] == input.event_id
                && input.options_json == r#"{"maxSliceMs":2147483647}"#,
            "Clock ticket differs from its native owner or options",
        )?;
        let receipt: Value = argentic_core::durable_json::value(&output.receipt_json)?;
        validation::validate(self, db, &event, &receipt, compact).await?;
        let revision = crate::persistence::next(&input.expected_revision);
        let changed = sqlx::query("UPDATE engine_flow030_clock SET revision=?,state_json=?,receipt_json=?,observed_ms=? WHERE system_id=? AND invocation_id=? AND revision=? AND state_json=? AND owner_epoch=? AND generation=?")
            .bind(&revision).bind(&output.state_json).bind(&output.receipt_json).bind(event["nowMs"].as_str())
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&input.expected_revision).bind(&input.state_json).bind(&self.journal_owner.owner_epoch).bind(&self.journal_generation).execute(&mut *db).await?;
        require(changed.rows_affected() == 1, "Clock CAS conflict")?;
        for request in receipt["requests"]
            .as_array()
            .ok_or_else(|| failure("CORRELATION", "clock", "Missing request snapshots"))?
        {
            // Every receipt repeats the pending requests. Rewriting an
            // unchanged row would invalidate the cross-run decision cursor
            // on a tick or the retirement of an unrelated parallel work.
            sqlx::query(
                "UPDATE engine_flow030_human_requests SET work_ids_json=?1,deadline_json=?2
                 WHERE system_id=?3 AND invocation_id=?4 AND request_id=?5
                   AND (work_ids_json IS NOT ?1 OR deadline_json IS NOT ?2)",
            )
            .bind(request["workIds"].to_string())
            .bind(
                json!({"openedAtMs":request["openedAtMs"],"timeoutMs":request["answerTimeoutMs"]})
                    .to_string(),
            )
            .bind(&self.identity.system_start_id)
            .bind(&self.identity.flow_invocation_id)
            .bind(request["requestId"].as_str())
            .execute(&mut *db)
            .await?;
        }
        if event["event"]["kind"] == "retire" {
            sqlx::query("UPDATE engine_flow030_clock_works SET retired=1 WHERE system_id=? AND invocation_id=? AND activation_id=?")
                .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(event["event"]["workId"].as_str()).execute(&mut *db).await?;
        }
        let mut resolved = Vec::new();
        for resolution in receipt["pendingResolutions"]
            .as_array()
            .ok_or_else(|| failure("CORRELATION", "clock", "Missing resolutions"))?
        {
            let request = resolution["requestId"]
                .as_str()
                .ok_or_else(|| failure("CORRELATION", "clock", "Missing request identity"))?;
            let mut durable_resolution = resolution.clone();
            durable_resolution["reason"] = json!(if resolution["expired"] != true {
                "answer"
            } else if resolution["failure"] == "APPROVAL_TIMEOUT" {
                "approvalTimeout"
            } else {
                "answerTimeout"
            });
            let changed = sqlx::query("UPDATE engine_flow030_human_requests SET resolution_json=?,revision='1' WHERE system_id=? AND invocation_id=? AND request_id=? AND resolution_json IS NULL")
                .bind(durable_resolution.to_string()).bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(request).execute(&mut *db).await?;
            if changed.rows_affected() != 0 {
                resolved.push(request.to_owned());
            }
            // The deadline can win inside the hold projection. Keep the timeout
            // resolution, but close its delivery to the turn that is ending.
            if resolution["expired"] == true
                && event
                    .pointer("/event/cancelAsks")
                    .and_then(Value::as_array)
                    .is_some_and(|ids| ids.contains(&json!(request)))
                && event
                    .pointer("/event/closedAsks/requestIds")
                    .and_then(Value::as_array)
                    .is_some_and(|ids| ids.contains(&json!(request)))
            {
                self.reserve_resolution(db, request).await?;
            }
            sqlx::query("INSERT INTO engine_flow030_human_resolution_proofs(system_id,invocation_id,request_id,event_id,resolution_json) VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING")
                .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(request)
                .bind(&input.event_id).bind(durable_resolution.to_string()).execute(&mut *db).await?;
        }
        for answer in receipt["nativeAnswers"]
            .as_array()
            .ok_or_else(|| failure("CORRELATION", "clock", "Missing answers"))?
        {
            sqlx::query("UPDATE engine_flow030_human_submissions SET accepted=? WHERE system_id=? AND invocation_id=? AND receipt_id=? AND request_id=? AND accepted IS NULL")
                .bind(answer["accepted"].as_bool()).bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(answer["nativeReceiptId"].as_str()).bind(answer["requestId"].as_str()).execute(&mut *db).await?;
        }
        for key in ["clocks", "retiredClocks"] {
            for clock in receipt[key]
                .as_array()
                .ok_or_else(|| failure("CORRELATION", "clock", "Missing work clocks"))?
            {
                sqlx::query("UPDATE engine_flow030_clock_works SET snapshot_json=? WHERE system_id=? AND invocation_id=? AND activation_id=?")
                    .bind(clock["snapshot"].to_string()).bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(clock["workId"].as_str()).execute(&mut *db).await?;
            }
        }
        for work_id in receipt["expiredWorkIds"]
            .as_array()
            .ok_or_else(|| failure("CORRELATION", "clock", "Missing expirations"))?
        {
            // A deadline only controls a work that can still run. A branch Stop
            // may have joined it before its clock retirement was applied, as in
            // journals written before StopWork reserved that retirement.
            let physical: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM engine_flow030_runs r, json_each(r.state_json,'$.activations') a
                 WHERE system_id=? AND invocation_id=? AND a.value ->> '$.id'=? AND a.value ->> '$.physical'=1)",
            )
            .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id)
            .bind(work_id.as_str()).fetch_one(&mut *db).await?;
            if !physical {
                continue;
            }
            if argentic_core::uses_040_flow(contract) {
                // A committed acceptance ends the agent's work budget. The
                // registry may still be joining its process and reading proof
                // of a steer. Both decisions arbitrate under the admission lock.
                let finished: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                        SELECT 1 FROM engine_flow030_work_events
                        WHERE system_id=? AND invocation_id=? AND activation_id=?
                          AND json_extract(decision_json ->> '$.receiptJson', '$.decision.kind')
                              IN ('accepted', 'stopping', 'finished')
                    )",
                )
                .bind(&self.identity.system_start_id)
                .bind(&self.identity.flow_invocation_id)
                .bind(work_id.as_str())
                .fetch_one(&mut *db)
                .await?;
                if finished
                    || crate::engine::mcp_private::outcome_recorded(
                        db,
                        &self.identity.system_start_id,
                        &self.identity.flow_invocation_id,
                        work_id.as_str(),
                    )
                    .await?
                {
                    continue;
                }
            }
            sqlx::query("INSERT INTO engine_flow030_clock_controls(system_id,invocation_id,activation_id,receipt_id,reason,observed_ms) VALUES(?,?,?,?,'TIMEOUT',?) ON CONFLICT DO NOTHING")
                .bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(work_id.as_str()).bind(uuid()).bind(event["nowMs"].as_str()).execute(&mut *db).await?;
        }
        sqlx::query("UPDATE engine_flow030_clock_events SET output_json=? WHERE system_id=? AND invocation_id=? AND event_id=? AND output_json IS NULL")
            .bind(serde_json::to_string(output)?).bind(&self.identity.system_start_id).bind(&self.identity.flow_invocation_id).bind(&input.event_id).execute(&mut *db).await?;
        if compact {
            clock_journal030::retain_tx(db, input, output, checkpoint).await?;
        }
        Ok(resolved)
    }
    /// The QA driver supplies a pinned flow stabilizer that drains decisions,
    /// joined terminations and routes. A large Elapse is split at every actual
    /// wake boundary; newly admitted continuations receive only the remainder.
    #[cfg(all(test, feature = "agsdl-engine-qa", debug_assertions))]
    pub(crate) async fn elapse_qa<F, Fut>(
        &self,
        host: &HostState,
        clock: &Arc<crate::engine::runtime::clock::VirtualClock030>,
        ms: u64,
        cancelled: &CancellationToken,
        mut stabilize: F,
    ) -> Result<()>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let source: Arc<dyn Clock030> = clock.clone();
        require(
            Arc::ptr_eq(&source, &self.clock),
            "QA clock does not own this flow",
        )?;
        let end = clock.now_ms().checked_add(ms).ok_or_else(|| {
            failure(
                "INPUT_LIMIT",
                "clock",
                "Elapse exceeds exact native milliseconds",
            )
        })?;
        loop {
            stabilize().await?;
            if !self.flow_running().await? {
                clock.advance_to(end)?;
                return Ok(());
            }
            self.tick(host).await?;
            self.pump(host, cancelled).await?;
            stabilize().await?;
            if !self.flow_running().await? {
                clock.advance_to(end)?;
                return Ok(());
            }
            let now = clock.now_ms();
            if now == end {
                return Ok(());
            }
            let wake = self.next_wake_ms().await?.unwrap_or(end - now);
            require(wake != 0, "Due control was not stabilized or retired")?;
            clock.advance_to(end.min(now.checked_add(wake).unwrap_or(end)))?;
        }
    }

    #[cfg(all(test, feature = "agsdl-engine-qa", debug_assertions))]
    async fn flow_running(&self) -> Result<bool> {
        let raw: String = sqlx::query_scalar(
            "SELECT state_json FROM engine_flow030_runs WHERE system_id=? AND invocation_id=?",
        )
        .bind(&self.identity.system_start_id)
        .bind(&self.identity.flow_invocation_id)
        .fetch_one(&self.pool)
        .await?;
        let state: FlowState030 = serde_json::from_str(&raw)?;
        Ok(!state.stopping && state.verdict.is_none())
    }

    /// Native deadline slice; wakeups are hints, tick/pump arbitrates expiration.
    pub(crate) async fn next_wake_ms(&self) -> Result<Option<u64>> {
        let mut db = self.pool.acquire().await?;
        let row = self.clock_row(&mut db).await?;
        let receipt: Value = argentic_core::durable_json::value(row.try_get("receipt_json")?)?;
        let observed = validation::ms(row.try_get("observed_ms")?)?;
        let now = self.clock.now_ms();
        require(now >= observed, "Native wake time moved backwards")?;
        // The pure delay is relative to its captured observation, not the
        // later moment at which evaluation/commit/IO finishes.
        Ok(receipt["nextWakeMs"]
            .as_u64()
            .map(|delay| delay.saturating_sub(now - observed)))
    }
}
