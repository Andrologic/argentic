use super::*;

/// Synthetic rows only: exercise the same independent SQL check used on reads.
#[tokio::test]
async fn failed_group_requires_one_exact_accepted_join_failure() {
    use crate::persistence::flow030::{
        EventRecord030, Failure030, FlowIdentity030, FlowReceipt030,
    };
    use sqlx::Connection;
    for fault in ["none", "missing", "duplicated", "different"] {
        let mut db = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        sqlx::query("CREATE TABLE engine_flow030_events(system_id TEXT,invocation_id TEXT,event_id TEXT,event_json TEXT,receipt_json TEXT,diagnostic_json TEXT)").execute(&mut db).await.unwrap();
        sqlx::query("CREATE TABLE engine_flow030_outbox(system_id TEXT,invocation_id TEXT,effect_id TEXT,effect_json TEXT,event_id TEXT,owner_epoch TEXT)").execute(&mut db).await.unwrap();
        let id = FlowIdentity030 {
            system_start_id: "system".into(),
            flow_invocation_id: "flow".into(),
            snapshot_id: "snapshot".into(),
            epoch: "epoch".into(),
        };
        let owner = EngineOwner {
            system_start_id: "system".into(),
            owner_epoch: "owner".into(),
        };
        let producer = Producer030 {
            activation_id: "join".into(),
            step: Some(vec!["merge".into()]),
            kind: "join".into(),
            input_json: "{}".into(),
            message_json: Some("{}".into()),
            item_json: None,
            output_json: "{}".into(),
        };
        let error = crate::persistence::flow030::Failure030::new("BRANCH_FAILED");
        let actual = if fault == "different" {
            Failure030::new("OTHER")
        } else {
            error.clone()
        };
        let effect = FlowEffect030 {
            id: "failure".into(),
            identity: id.clone(),
            revision: "1".into(),
            kind: FlowEffectKind030::Failure {
                activation_id: "join".into(),
                step: Some(vec!["merge".into()]),
                error: actual,
                counted: true,
                origin_event_id: None,
            },
        };
        let mut ids = vec!["failure".to_owned()];
        if fault == "duplicated" {
            ids.push("failure-2".into());
        }
        let receipt = FlowReceipt030 {
            wait_started_at_ms: None,
            event_id: "event".into(),
            revision: "1".into(),
            effect_ids: ids,
        };
        let event_json = json!({"identity":id,"eventId":"event"}).to_string();
        let mut state = FlowState030::new(id.clone());
        state.events.insert(
            "event".into(),
            EventRecord030 {
                event_json: event_json.clone(),
                receipt: receipt.clone(),
            },
        );
        sqlx::query("INSERT INTO engine_flow030_events VALUES (?,?,?,?,?,NULL)")
            .bind("system")
            .bind("flow")
            .bind("event")
            .bind(&event_json)
            .bind(serde_json::to_string(&receipt).unwrap())
            .execute(&mut db)
            .await
            .unwrap();
        if fault != "missing" {
            sqlx::query("INSERT INTO engine_flow030_outbox VALUES (?,?,?,?,?,?)")
                .bind("system")
                .bind("flow")
                .bind(&effect.id)
                .bind(serde_json::to_string(&effect).unwrap())
                .bind("event")
                .bind("owner")
                .execute(&mut db)
                .await
                .unwrap();
        }
        if fault == "duplicated" {
            let mut duplicate = effect.clone();
            duplicate.id = "failure-2".into();
            sqlx::query("INSERT INTO engine_flow030_outbox VALUES (?,?,?,?,?,?)")
                .bind("system")
                .bind("flow")
                .bind(&duplicate.id)
                .bind(serde_json::to_string(&duplicate).unwrap())
                .bind("event")
                .bind("owner")
                .execute(&mut db)
                .await
                .unwrap();
        }
        let result =
            verify_failure_effect_tx(&mut db, &id, &owner, &producer, &error, &state).await;
        assert_eq!(result.is_ok(), fault == "none", "fault {fault}");
    }
}

#[test]
fn failed_group_rejects_the_same_failed_path_twice() {
    use crate::persistence::flow030::{
        FlowIdentity030, Group030, GroupBranch030, Membership030, Path030,
    };
    let id = FlowIdentity030 {
        system_start_id: "s".into(),
        flow_invocation_id: "f".into(),
        snapshot_id: "snapshot".into(),
        epoch: "epoch".into(),
    };
    let mut state = FlowState030::new(id);
    state.paths.push(Path030 {
        id: "p".into(),
        memberships: vec![Membership030 {
            group_id: "g".into(),
            branch: "a".into(),
            phase: "ended".into(),
            result_json: None,
            producer: None,
            accepted: false,
            failed: true,
        }],
        batch_id: None,
        item_json: None,
        context: vec![],
        phase: "ended".into(),
    });
    let mut group = Group030 {
        id: "g".into(),
        join: vec!["j".into()],
        origin_activation_id: "o".into(),
        activation_id: "j".into(),
        context: vec![],
        branches: vec![GroupBranch030 {
            name: "a".into(),
            fanout: true,
            path_ids: vec!["p".into()],
        }],
        decision: None,
        decided_ordinal: None,
        output_json: None,
        error: None,
        continuation: None,
        released: false,
    };
    assert_eq!(failed_group_paths(&group, &state).unwrap().len(), 1);
    group.branches[0].path_ids.push("p".into());
    assert!(failed_group_paths(&group, &state).is_err());
}

#[test]
fn only_local_error_handlers_exclude_branch_failure_candidates() {
    let mut plan: FlowPlan030 = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/agsdl030_compiled_plan.json"
    ))
    .unwrap();
    let mut route = plan.routes[0].clone();
    route.source = vec!["a".into()];
    route.kind = "error".into();
    route.inherited = false;
    plan.routes.push(route);
    assert!(has_local_error_handler(&plan, &Some(vec!["a".into()])));
    assert!(!has_local_error_handler(
        &plan,
        &Some(vec!["handler".into()])
    ));
    plan.routes.last_mut().unwrap().inherited = true;
    assert!(!has_local_error_handler(&plan, &Some(vec!["a".into()])));
}
