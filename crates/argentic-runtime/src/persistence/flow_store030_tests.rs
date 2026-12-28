use super::*;
use sqlx::Connection;

// Test-only registry stands in for the authority that 09 must wire to the
// real versioned native registry in the same transaction.
struct Owner {
    epoch: &'static str,
    allow_effect: bool,
}
impl Authority030 for Owner {
    fn owner<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        id: &'a FlowIdentity030,
    ) -> CheckFuture<'a> {
        Box::pin(async move {
            let actual: Option<String> =
                sqlx::query_scalar("SELECT epoch FROM test_flow_owner WHERE system_id=?")
                    .bind(&id.system_start_id)
                    .fetch_optional(db)
                    .await?;
            if actual.as_deref() != Some(self.epoch) {
                return Err(StoreError030::Authority);
            }
            Ok(())
        })
    }
    fn effect<'a>(
        &'a self,
        _db: &'a mut SqliteConnection,
        _effect: &'a FlowEffect030,
    ) -> CheckFuture<'a> {
        Box::pin(async move {
            if self.allow_effect {
                Ok(())
            } else {
                Err(StoreError030::Authority)
            }
        })
    }
    fn settlement<'a>(
        &'a self,
        _db: &'a mut SqliteConnection,
        _effect: &'a FlowEffect030,
        receipt: &'a Value,
    ) -> CheckFuture<'a> {
        Box::pin(async move {
            if receipt.get("nativeProof") == Some(&json!(true)) {
                Ok(())
            } else {
                Err(StoreError030::Authority)
            }
        })
    }
    fn owner_epoch(&self) -> &str {
        self.epoch
    }
}

const SCHEMA: &str = r#"
CREATE TABLE test_flow_owner(system_id TEXT PRIMARY KEY,epoch TEXT NOT NULL);
INSERT INTO test_flow_owner VALUES('system','owner-1');
CREATE TABLE engine_systems(system_id TEXT PRIMARY KEY,request_id TEXT UNIQUE NOT NULL);
"#;
fn identity() -> FlowIdentity030 {
    FlowIdentity030 {
        system_start_id: "system".into(),
        flow_invocation_id: "run".into(),
        snapshot_id: "snapshot".into(),
        epoch: "capture-epoch".into(),
    }
}
fn owner() -> Owner {
    Owner {
        epoch: "owner-1",
        allow_effect: true,
    }
}
async fn install_schema(db: &mut SqliteConnection) {
    // SQLite ignores changes to foreign_keys inside a transaction.
    sqlx::query("PRAGMA foreign_keys=ON")
        .execute(&mut *db)
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    sqlx::raw_sql(SCHEMA).execute(&mut *tx).await.unwrap();
    sqlx::raw_sql(include_str!("../../tests/fixtures/030_execution_flow.sql"))
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}
async fn db() -> SqliteConnection {
    let mut db = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    install_schema(&mut db).await;
    db
}
async fn initialize(db: &mut SqliteConnection) {
    let raw = include_str!("../../tests/fixtures/agsdl030_compiled_plan.json");
    let plan: FlowPlan030 = serde_json::from_str(raw).unwrap();
    initialize_tx(
        db,
        &owner(),
        &identity(),
        &serde_json::to_string(&plan.source).unwrap(),
        raw,
    )
    .await
    .unwrap();
}
fn enter() -> FlowEvent030 {
    FlowEvent030 {
        identity: identity(),
        event_id: "enter".into(),
        expected_revision: "0".into(),
        kind: FlowEventKind030::Enter {
            message_json: "{}".into(),
        },
    }
}
async fn begin(db: &mut SqliteConnection) {
    sqlx::query("BEGIN IMMEDIATE").execute(db).await.unwrap();
}
async fn commit(db: &mut SqliteConnection) {
    sqlx::query("COMMIT").execute(db).await.unwrap();
}

#[tokio::test]
async fn initialization_and_transition_rollback_are_atomic() {
    let mut db = db().await;
    begin(&mut db).await;
    initialize(&mut db).await;
    apply_tx(&mut db, &owner(), &enter()).await.unwrap();
    sqlx::query("ROLLBACK").execute(&mut db).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_runs")
        .fetch_one(&mut db)
        .await
        .unwrap();
    assert_eq!(count, 0);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_outbox")
        .fetch_one(&mut db)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn compact_event_records_commit_with_state_receipt_and_outbox() {
    use super::super::flow030::OperatorEvent030;
    let mut db = db().await;
    sqlx::raw_sql(include_str!(
        "../../assets/schema/flow_event_records_v1.sql"
    ))
    .execute(&mut db)
    .await
    .unwrap();
    let mut plan: FlowPlan030 = serde_json::from_str(include_str!(
        "../../tests/fixtures/agsdl030_compiled_plan.json"
    ))
    .unwrap();
    plan.versions.contract = "agsdl-0.4.0".into();
    begin(&mut db).await;
    initialize_tx(
        &mut db,
        &owner(),
        &identity(),
        &plan.source.to_string(),
        &serde_json::to_string(&plan).unwrap(),
    )
    .await
    .unwrap();
    apply_tx(&mut db, &owner(), &enter()).await.unwrap();
    for rev in 1..INLINE_EVENT_RECORDS {
        let kind = if rev % 2 == 1 {
            OperatorEvent030::Pause {
                activation_ids: vec![],
            }
        } else {
            OperatorEvent030::ResumeRun
        };
        let event = FlowEvent030 {
            identity: identity(),
            event_id: format!("operator-{rev}"),
            expected_revision: rev.to_string(),
            kind: FlowEventKind030::Operator(kind),
        };
        apply_tx(&mut db, &owner(), &event).await.unwrap();
    }
    commit(&mut db).await;
    let stop = FlowEvent030 {
        identity: identity(),
        event_id: "stop".into(),
        expected_revision: INLINE_EVENT_RECORDS.to_string(),
        kind: FlowEventKind030::Stop,
    };
    // Dropping just one row during conversion must not discard the inline
    // journal. Retry the same transition after rolling back the partial batch.
    begin(&mut db).await;
    sqlx::query(
        "CREATE TRIGGER skip_record BEFORE INSERT ON engine_flow030_event_records_v1
         WHEN NEW.event_id='operator-1' BEGIN SELECT RAISE(IGNORE); END",
    )
    .execute(&mut db)
    .await
    .unwrap();
    assert!(matches!(
        apply_tx(&mut db, &owner(), &stop).await,
        Err(StoreError030::Sql(_))
    ));
    sqlx::query("ROLLBACK").execute(&mut db).await.unwrap();
    for commit_attempt in [false, true] {
        begin(&mut db).await;
        let Apply030::Applied(receipt) = apply_tx(&mut db, &owner(), &stop).await.unwrap() else {
            panic!("Stop must apply once");
        };
        assert!(!receipt.effect_ids.is_empty());
        let state = read_state_tx(&mut db, &owner(), &identity()).await.unwrap();
        assert!(state.stopping && state.events.is_empty());
        if commit_attempt {
            commit(&mut db).await;
        } else {
            sqlx::query("ROLLBACK").execute(&mut db).await.unwrap();
        }
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM engine_flow030_event_records_v1")
            .fetch_one(&mut db)
            .await
            .unwrap();
        let stop_effects: i64 =
            sqlx::query_scalar("SELECT count(*) FROM engine_flow030_outbox WHERE event_id='stop'")
                .fetch_one(&mut db)
                .await
                .unwrap();
        assert_eq!(
            count,
            if commit_attempt {
                INLINE_EVENT_RECORDS as i64 + 1
            } else {
                0
            }
        );
        assert_eq!(
            stop_effects,
            if commit_attempt {
                receipt.effect_ids.len() as i64
            } else {
                0
            }
        );
    }
    begin(&mut db).await;
    assert!(matches!(
        apply_tx(&mut db, &owner(), &stop).await.unwrap(),
        Apply030::Replayed(_)
    ));
    let view = read_tx(&mut db, &owner(), &identity()).await.unwrap();
    assert_eq!(view.state.events.len(), INLINE_EVENT_RECORDS + 1);
    assert_eq!(view.events.len(), INLINE_EVENT_RECORDS + 1);
    commit(&mut db).await;
    for (replacement, unreadable) in [("{", true), ("{}", false)] {
        begin(&mut db).await;
        sqlx::raw_sql(
            "DROP TRIGGER engine_flow030_event_record_v1_immutable;
             PRAGMA ignore_check_constraints=ON;",
        )
        .execute(&mut db)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE engine_flow030_event_records_v1 SET receipt_json=? WHERE event_id='enter'",
        )
        .bind(replacement)
        .execute(&mut db)
        .await
        .unwrap();
        let state = read_state_tx(&mut db, &owner(), &identity()).await.unwrap();
        for result in [
            accepted_event_tx(&mut db, &state, "enter")
                .await
                .map(|_| ()),
            read_tx(&mut db, &owner(), &identity()).await.map(|_| ()),
        ] {
            if unreadable {
                assert!(matches!(result, Err(StoreError030::Sql(_))));
            } else {
                assert!(matches!(result, Err(StoreError030::Conflict)));
            }
        }
        sqlx::raw_sql("ROLLBACK; PRAGMA ignore_check_constraints=OFF;")
            .execute(&mut db)
            .await
            .unwrap();
    }
    sqlx::query(
        "UPDATE engine_flow030_events SET event_json=event_json || ' ' WHERE event_id='enter'",
    )
    .execute(&mut db)
    .await
    .unwrap();
    assert!(matches!(
        read_tx(&mut db, &owner(), &identity()).await,
        Err(StoreError030::Conflict)
    ));
}

#[tokio::test]
async fn replay_conflict_claim_once_and_uncertain_settlement() {
    let mut db = db().await;
    begin(&mut db).await;
    initialize(&mut db).await;
    let receipt = match apply_tx(&mut db, &owner(), &enter()).await.unwrap() {
        Apply030::Applied(r) => r,
        _ => panic!("expected applied"),
    };
    assert_eq!(receipt.effect_ids.len(), 1);
    assert!(matches!(
        apply_tx(&mut db, &owner(), &enter()).await.unwrap(),
        Apply030::Replayed(_)
    ));
    let mut conflict = enter();
    conflict.kind = FlowEventKind030::Stop;
    assert!(matches!(
        apply_tx(&mut db, &owner(), &conflict).await,
        Err(StoreError030::Conflict)
    ));
    let denied = Owner {
        epoch: "owner-1",
        allow_effect: false,
    };
    assert!(matches!(
        claim_tx(&mut db, &denied, &identity(), &receipt.effect_ids[0]).await,
        Err(StoreError030::Authority)
    ));
    let start = claim_tx(&mut db, &owner(), &identity(), &receipt.effect_ids[0])
        .await
        .unwrap();
    let FlowEffectKind030::Start { work, .. } = start.kind else {
        panic!("expected Start");
    };
    let dispatch = read_dispatch_tx(&mut db, &owner(), &identity())
        .await
        .unwrap();
    assert_eq!(dispatch.effects[0]["status"], "uncertain");
    commit(&mut db).await;
    begin(&mut db).await;
    assert!(matches!(
        claim_tx(&mut db, &owner(), &identity(), &receipt.effect_ids[0]).await,
        Err(StoreError030::NotClaimable)
    ));
    assert!(matches!(
        settle_tx(
            &mut db,
            &owner(),
            &identity(),
            &receipt.effect_ids[0],
            &json!({})
        )
        .await,
        Err(StoreError030::Authority)
    ));
    let proof = json!({"nativeProof":true,"id":"receipt-1"});
    settle_tx(
        &mut db,
        &owner(),
        &identity(),
        &receipt.effect_ids[0],
        &proof,
    )
    .await
    .unwrap();
    settle_tx(
        &mut db,
        &owner(),
        &identity(),
        &receipt.effect_ids[0],
        &proof,
    )
    .await
    .unwrap();
    assert!(matches!(
        settle_tx(
            &mut db,
            &owner(),
            &identity(),
            &receipt.effect_ids[0],
            &json!({"nativeProof":true,"id":"other"})
        )
        .await,
        Err(StoreError030::Conflict)
    ));
    let dispatch = read_dispatch_tx(&mut db, &owner(), &identity())
        .await
        .unwrap();
    assert_eq!(dispatch.effects[0]["status"], "settled");
    assert_eq!(dispatch.effects[0]["settlement"], proof);
    let stopped = FlowEvent030 {
        identity: identity(),
        event_id: "stop".into(),
        expected_revision: dispatch.state.revision,
        kind: FlowEventKind030::Stop,
    };
    apply_tx(&mut db, &owner(), &stopped).await.unwrap();
    let dispatch = read_dispatch_tx(&mut db, &owner(), &identity())
        .await
        .unwrap();
    let stop = dispatch
        .state
        .activations
        .iter()
        .find(|work| work.physical)
        .unwrap();
    let joined = FlowEvent030 {
        identity: identity(),
        event_id: "joined".into(),
        expected_revision: dispatch.state.revision.clone(),
        kind: FlowEventKind030::PhysicalEnded {
            work,
            stop_effect_id: stop.stop_effect_id.clone(),
            evidence: super::super::flow030::PhysicalEvidence030 {
                native_receipt_id: "receipt-1".into(),
                descendants_joined: true,
            },
        },
    };
    apply_tx(&mut db, &owner(), &joined).await.unwrap();
    let dispatch = read_dispatch_tx(&mut db, &owner(), &identity())
        .await
        .unwrap();
    assert!(dispatch
        .effects
        .iter()
        .all(|row| row["effect"]["id"] != start.id));
    let journal = read_tx(&mut db, &owner(), &identity()).await.unwrap();
    assert_eq!(journal.events.len(), 3);
    assert!(journal
        .effects
        .iter()
        .any(|row| row["effect"]["id"] == start.id));
    commit(&mut db).await;
}

#[tokio::test]
async fn large_input_fingerprints_keep_replay_and_refuse_changed_journal_bytes() {
    let mut db = db().await;
    begin(&mut db).await;
    initialize(&mut db).await;
    let mut event = enter();
    event.kind = FlowEventKind030::Enter {
        message_json: json!({"prompt": "original".repeat(256)}).to_string(),
    };
    let raw = serde_json::to_string(&event).unwrap();
    let Apply030::Applied(receipt) = apply_tx(&mut db, &owner(), &event).await.unwrap() else {
        panic!("expected first admission");
    };
    let compact = read_state_tx(&mut db, &owner(), &identity()).await.unwrap();
    let record = &compact.events[&event.event_id];
    assert!(is_input_event_fingerprint(&record.event_json));
    assert!(record.event_json.len() < 80);

    let legacy = read_tx(&mut db, &owner(), &identity()).await.unwrap().state;
    assert_eq!(legacy.events[&event.event_id].event_json, raw);
    for state in [&legacy, &compact] {
        sqlx::query("UPDATE engine_flow030_runs SET state_json=?")
            .bind(serde_json::to_string(state).unwrap())
            .execute(&mut db)
            .await
            .unwrap();
        let replay = apply_tx(&mut db, &owner(), &event).await.unwrap();
        assert!(matches!(replay, Apply030::Replayed(found) if found == receipt));
    }

    event.kind = FlowEventKind030::Enter {
        message_json: json!({"prompt": "changed".repeat(256)}).to_string(),
    };
    let tampered = serde_json::to_string(&event).unwrap();
    sqlx::query("UPDATE engine_flow030_events SET event_json=?")
        .bind(&tampered)
        .execute(&mut db)
        .await
        .unwrap();
    assert!(matches!(
        apply_tx(&mut db, &owner(), &event).await,
        Err(StoreError030::Conflict)
    ));
    assert!(matches!(
        verify_input_readback_tx(&mut db, &event, &tampered, &receipt).await,
        Err(StoreError030::Conflict)
    ));
    assert!(matches!(
        read_tx(&mut db, &owner(), &identity()).await,
        Err(StoreError030::Conflict)
    ));
}

#[tokio::test]
async fn rotation_fences_old_owner_and_does_not_reclaim_old_pending() {
    let mut db = db().await;
    begin(&mut db).await;
    initialize(&mut db).await;
    let receipt = match apply_tx(&mut db, &owner(), &enter()).await.unwrap() {
        Apply030::Applied(r) => r,
        _ => unreachable!(),
    };
    sqlx::query("UPDATE test_flow_owner SET epoch='owner-2' WHERE system_id='system'")
        .execute(&mut db)
        .await
        .unwrap();
    assert!(matches!(
        read_tx(&mut db, &owner(), &identity()).await,
        Err(StoreError030::Authority)
    ));
    let new_owner = Owner {
        epoch: "owner-2",
        allow_effect: true,
    };
    assert!(read_tx(&mut db, &new_owner, &identity()).await.is_ok());
    assert!(matches!(
        claim_tx(&mut db, &new_owner, &identity(), &receipt.effect_ids[0]).await,
        Err(StoreError030::NotClaimable)
    ));
    commit(&mut db).await;
}

#[tokio::test]
async fn stop_revokes_new_starts_but_keeps_control_effect_claimable() {
    let mut db = db().await;
    begin(&mut db).await;
    initialize(&mut db).await;
    let enter = match apply_tx(&mut db, &owner(), &enter()).await.unwrap() {
        Apply030::Applied(r) => r,
        _ => unreachable!(),
    };
    let stop = FlowEvent030 {
        identity: identity(),
        event_id: "stop".into(),
        expected_revision: "1".into(),
        kind: FlowEventKind030::Stop,
    };
    let stop = match apply_tx(&mut db, &owner(), &stop).await.unwrap() {
        Apply030::Applied(r) => r,
        _ => unreachable!(),
    };
    assert!(matches!(
        claim_tx(&mut db, &owner(), &identity(), &enter.effect_ids[0]).await,
        Err(StoreError030::NotClaimable)
    ));
    let effects = read_tx(&mut db, &owner(), &identity())
        .await
        .unwrap()
        .effects;
    let stop_id = stop
        .effect_ids
        .iter()
        .find(|id| {
            effects.iter().any(|e| {
                e["effect"]["id"] == json!(id) && e["effect"]["kind"]["kind"] == "stopWork"
            })
        })
        .unwrap();
    assert!(matches!(
        claim_tx(&mut db, &owner(), &identity(), stop_id)
            .await
            .unwrap()
            .kind,
        FlowEffectKind030::StopWork { .. }
    ));
    commit(&mut db).await;
}

#[tokio::test]
async fn concurrent_claimers_cannot_both_receive_the_same_effect() {
    use sqlx::sqlite::SqliteConnectOptions;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let options = SqliteConnectOptions::new()
        .filename(dir.path().join("flow.sqlite"))
        .create_if_missing(true)
        .busy_timeout(Duration::from_secs(5));
    let mut first = SqliteConnection::connect_with(&options).await.unwrap();
    install_schema(&mut first).await;
    begin(&mut first).await;
    initialize(&mut first).await;
    let receipt = match apply_tx(&mut first, &owner(), &enter()).await.unwrap() {
        Apply030::Applied(r) => r,
        _ => unreachable!(),
    };
    commit(&mut first).await;
    let second = SqliteConnection::connect_with(&options).await.unwrap();
    let id = receipt.effect_ids[0].clone();
    async fn contender(mut db: SqliteConnection, id: String) -> bool {
        begin(&mut db).await;
        let claimed = claim_tx(&mut db, &owner(), &identity(), &id).await.is_ok();
        commit(&mut db).await;
        claimed
    }
    let (a, b) = tokio::join!(contender(first, id.clone()), contender(second, id));
    assert_ne!(a, b);
}

#[tokio::test]
async fn capture_identity_and_revision_are_checked_before_transition() {
    let mut db = db().await;
    begin(&mut db).await;
    initialize(&mut db).await;
    let mut other = enter();
    other.identity.epoch = "forged-capture".into();
    assert!(matches!(
        apply_tx(&mut db, &owner(), &other).await,
        Err(StoreError030::Authority)
    ));
    let mut stale = enter();
    stale.expected_revision = "9".into();
    assert!(matches!(
        apply_tx(&mut db, &owner(), &stale).await,
        Err(StoreError030::Reducer(FlowInputError030::Revision))
    ));
    let view = read_tx(&mut db, &owner(), &identity()).await.unwrap();
    assert_eq!(view.state.revision, "0");
    assert!(view.events.is_empty());
    assert!(view.effects.is_empty());
    commit(&mut db).await;
}

#[tokio::test]
async fn ambiguous_shared_stop_is_durable_without_transition_and_stop_is_available() {
    use super::super::flow030::{
        DeliveryOccurrence030, PhysicalEvidence030, PreparedBatch030, PreparedItem030,
        PreparedResult030, Target030, WorkRef030, WorkResult030,
    };
    let mut db = db().await;
    begin(&mut db).await;
    let raw = include_str!("../../tests/fixtures/agsdl030_shared_stop_pending_compiled_plan.json");
    let plan: FlowPlan030 = serde_json::from_str(raw).unwrap();
    initialize_tx(
        &mut db,
        &owner(),
        &identity(),
        &serde_json::to_string(&plan.source).unwrap(),
        raw,
    )
    .await
    .unwrap();
    apply_tx(&mut db, &owner(), &enter()).await.unwrap();
    let view = read_tx(&mut db, &owner(), &identity()).await.unwrap();
    let a = view
        .state
        .activations
        .iter()
        .find(|a| {
            a.step
                .as_ref()
                .is_some_and(|s| s.as_slice() == ["o".to_string()])
                && a.phase == "running"
        })
        .unwrap();
    let result = FlowEvent030 {
        identity: identity(),
        event_id: "origin-result".into(),
        expected_revision: view.state.revision.clone(),
        kind: FlowEventKind030::WorkResult {
            work: WorkRef030 {
                activation_id: a.id.clone(),
                start_effect_id: a.start_effect_id.clone().unwrap(),
                agent_instance_id: a.instance_id.clone(),
            },
            result: WorkResult030::Completed {
                output_json: json!({"choice":"approve","results":{"items":["x","y"]}}).to_string(),
                route_key: Some("approve".into()),
            },
            physical: Some(PhysicalEvidence030 {
                native_receipt_id: "physical-o".into(),
                descendants_joined: true,
            }),
        },
    };
    apply_tx(&mut db, &owner(), &result).await.unwrap();
    let before = read_tx(&mut db, &owner(), &identity()).await.unwrap();
    let p = before
        .state
        .preparations
        .iter()
        .find(|p| p.status == "pending")
        .unwrap();
    let route = plan
        .routes
        .iter()
        .find(|r| {
            r.source == p.reference.route.source
                && r.kind == p.reference.route.kind
                && r.key == p.reference.route.key
        })
        .unwrap();
    let batches = route
        .targets
        .iter()
        .enumerate()
        .map(|(ordinal, target)| {
            let Target030::Step {
                each_path_json,
                address,
                ..
            } = target
            else {
                panic!("unexpected output")
            };
            let values = if each_path_json.is_some() {
                vec![Some("\"x\"".to_owned()), Some("\"y\"".to_owned())]
            } else {
                vec![None]
            };
            let message = plan
                .steps
                .iter()
                .find(|s| s.address == *address)
                .unwrap()
                .r#type
                == "agent";
            PreparedBatch030 {
                target_ordinal: ordinal,
                target: target.clone(),
                items: values
                    .into_iter()
                    .enumerate()
                    .map(|(index, item_json)| PreparedItem030 {
                        message_json: message.then(|| "{}".into()),
                        item_json,
                        occurrence: DeliveryOccurrence030 {
                            native_receipt_id: "native-prepare".into(),
                            target_ordinal: ordinal,
                            item_index: index.to_string(),
                        },
                    })
                    .collect(),
            }
        })
        .collect();
    let event = FlowEvent030 {
        identity: identity(),
        event_id: "ambiguous".into(),
        expected_revision: before.state.revision.clone(),
        kind: FlowEventKind030::Prepared {
            reference: p.reference.clone(),
            native_receipt_id: "native-prepare".into(),
            result: PreparedResult030::Ready { batches },
        },
    };
    let diagnostic = match apply_tx(&mut db, &owner(), &event).await.unwrap() {
        Apply030::Diagnostic(d) => d,
        _ => panic!("expected diagnostic"),
    };
    assert_eq!(diagnostic["code"], "UNSPECIFIED_SHARED_CANCELLATION");
    assert!(matches!(
        apply_tx(&mut db, &owner(), &event).await.unwrap(),
        Apply030::Diagnostic(_)
    ));
    let after = read_tx(&mut db, &owner(), &identity()).await.unwrap();
    assert_eq!(after.state, before.state);
    assert_eq!(after.effects.len(), before.effects.len());
    let stop = FlowEvent030 {
        identity: identity(),
        event_id: "explicit-stop".into(),
        expected_revision: before.state.revision.clone(),
        kind: FlowEventKind030::Stop,
    };
    let stopped = match apply_tx(&mut db, &owner(), &stop).await.unwrap() {
        Apply030::Applied(receipt) => receipt,
        _ => panic!("expected explicit stop"),
    };
    let mut claimed_control = false;
    for effect_id in stopped.effect_ids {
        if matches!(
            claim_tx(&mut db, &owner(), &identity(), &effect_id).await,
            Ok(FlowEffect030 {
                kind: FlowEffectKind030::RunEnded { .. },
                ..
            })
        ) {
            claimed_control = true;
        }
    }
    assert!(claimed_control);
    commit(&mut db).await;
}

#[tokio::test]
async fn equal_fanout_values_keep_distinct_durable_delivery_occurrences() {
    use super::super::flow030::{
        DeliveryOccurrence030, PhysicalEvidence030, PreparedBatch030, PreparedItem030,
        PreparedResult030, Target030, WorkRef030, WorkResult030,
    };
    let mut db = db().await;
    begin(&mut db).await;
    let raw = include_str!("../../tests/fixtures/agsdl030_wait_boundary_compiled_plan.json");
    let plan: FlowPlan030 = serde_json::from_str(raw).unwrap();
    initialize_tx(
        &mut db,
        &owner(),
        &identity(),
        &serde_json::to_string(&plan.source).unwrap(),
        raw,
    )
    .await
    .unwrap();
    apply_tx(&mut db, &owner(), &enter()).await.unwrap();
    let view = read_tx(&mut db, &owner(), &identity()).await.unwrap();
    let a = view
        .state
        .activations
        .iter()
        .find(|a| {
            a.step
                .as_ref()
                .is_some_and(|s| s.as_slice() == ["start".to_string()])
                && a.phase == "running"
        })
        .unwrap();
    let result = FlowEvent030 {
        identity: identity(),
        event_id: "source-result".into(),
        expected_revision: view.state.revision.clone(),
        kind: FlowEventKind030::WorkResult {
            work: WorkRef030 {
                activation_id: a.id.clone(),
                start_effect_id: a.start_effect_id.clone().unwrap(),
                agent_instance_id: a.instance_id.clone(),
            },
            result: WorkResult030::Completed {
                output_json: json!({"choice":"split","results":{"items":["same","same"]}})
                    .to_string(),
                route_key: Some("split".into()),
            },
            physical: Some(PhysicalEvidence030 {
                native_receipt_id: "physical-start".into(),
                descendants_joined: true,
            }),
        },
    };
    apply_tx(&mut db, &owner(), &result).await.unwrap();
    let view = read_tx(&mut db, &owner(), &identity()).await.unwrap();
    let p = view
        .state
        .preparations
        .iter()
        .find(|p| p.status == "pending")
        .unwrap();
    let route = plan
        .routes
        .iter()
        .find(|r| r.source == p.reference.route.source && r.key == p.reference.route.key)
        .unwrap();
    let batches = route
        .targets
        .iter()
        .enumerate()
        .map(|(ordinal, target)| {
            let Target030::Step { each_path_json, .. } = target else {
                panic!("unexpected output")
            };
            let values = if each_path_json.is_some() {
                vec![Some("\"same\"".to_owned()), Some("\"same\"".to_owned())]
            } else {
                vec![None]
            };
            PreparedBatch030 {
                target_ordinal: ordinal,
                target: target.clone(),
                items: values
                    .into_iter()
                    .enumerate()
                    .map(|(index, item_json)| PreparedItem030 {
                        message_json: Some("{\"content\":\"equal\"}".into()),
                        item_json,
                        occurrence: DeliveryOccurrence030 {
                            native_receipt_id: "receipt-prepared".into(),
                            target_ordinal: ordinal,
                            item_index: index.to_string(),
                        },
                    })
                    .collect(),
            }
        })
        .collect();
    let event = FlowEvent030 {
        identity: identity(),
        event_id: "prepared".into(),
        expected_revision: view.state.revision.clone(),
        kind: FlowEventKind030::Prepared {
            reference: p.reference.clone(),
            native_receipt_id: "receipt-prepared".into(),
            result: PreparedResult030::Ready { batches },
        },
    };
    let receipt = match apply_tx(&mut db, &owner(), &event).await.unwrap() {
        Apply030::Applied(r) => r,
        _ => unreachable!(),
    };
    let mut tuples = Vec::new();
    for id in receipt.effect_ids {
        let effect = claim_tx(&mut db, &owner(), &identity(), &id).await.unwrap();
        if let FlowEffectKind030::Start {
            step: Some(step),
            occurrence: Some(occurrence),
            ..
        } = effect.kind
        {
            if step == ["a".to_string()] {
                tuples.push((
                    occurrence.native_receipt_id,
                    occurrence.target_ordinal,
                    occurrence.item_index,
                ));
            }
        }
    }
    tuples.sort();
    assert_eq!(
        tuples,
        vec![
            ("receipt-prepared".into(), 0, "0".into()),
            ("receipt-prepared".into(), 0, "1".into())
        ]
    );
    commit(&mut db).await;
}
