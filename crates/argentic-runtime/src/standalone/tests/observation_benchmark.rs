use super::*;
use crate::{
    api::RuntimeProjectionQuery030,
    persistence::{
        flow030::{EventRecord030, FlowEvent030, FlowEventKind030, FlowState030, OperatorEvent030},
        flow_store030::{self, Apply030},
        public030::HumanScope030,
    },
};
use std::{future::Future, time::Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "report-only timing on a file-backed WAL"]
async fn flow_admission_report() {
    use super::argentic_tests::mock_chat::{document, Server};

    const RUNS: usize = 8;
    const DELIVERIES: usize = 24;
    let mut server = Server::start().await;
    let mut doc = document();
    doc.as_object_mut().unwrap().remove("flow");
    doc["content"] = json!({"retained": {"value": "x".repeat(64 * 1024)}});
    let f = Fixture::new(&doc.to_string());
    let host = f
        .open()
        .await
        .unwrap()
        .with_argentic(server.config(None))
        .unwrap();
    let harnesses = BTreeSet::from(["argentic".into()]);
    let mut runs = Vec::new();
    for index in 0..RUNS {
        let run = host
            .start_with_harnesses(format!("run-{index}"), None, &harnesses)
            .await
            .unwrap_or_else(|error| panic!("{} {}", error.code, error.message));
        runs.push(run);
    }
    let deliver = |run: &RetainedStart030, index: usize| {
        host.deliver(api::DeliveryRequest030 {
            scope: api::RuntimeProjectionScope030 {
                system_start_id: run.capture.identity.system_start_id.clone(),
                snapshot_id: run.capture.identity.snapshot_id.clone(),
                source: run.capture.source.clone(),
            },
            delivery_id: format!("delivery-{index}"),
            agent_name: "worker".into(),
            instance: None,
            delivery: "queue".into(),
            message_json: r#"{"prompt":"Benchmark message"}"#.into(),
        })
    };
    // Keep the first work in each run on a mock provider request so that the
    // measured deliveries append to the queue without completing a turn.
    let mut pending = Vec::new();
    for run in &runs {
        deliver(run, 0).await.unwrap();
        pending.push(server.next().await);
    }
    let session = host.engine.inspect_start_session().await.unwrap();
    let mut db = host.pool.acquire().await.unwrap();
    session
        .check_owner_tx(&mut db, &runs[0].capture.identity, None)
        .await
        .unwrap();
    let start = Instant::now();
    for _ in 0..200 {
        session
            .check_owner_tx(&mut db, &runs[0].capture.identity, None)
            .await
            .unwrap();
    }
    let owner_us = start.elapsed().as_secs_f64() * 1_000_000.0 / 200.0;
    drop(db);
    drop(session);
    let mut index = 0;
    let delivery_ms = median_ms(|| {
        index += 1;
        let delivery = deliver(&runs[0], index);
        async { delivery.await.unwrap() }
    })
    .await;
    let start = Instant::now();
    futures::future::join_all(runs.iter().map(|run| async {
        for index in 100..100 + DELIVERIES {
            deliver(run, index).await.unwrap();
        }
    }))
    .await;
    let throughput = (RUNS * DELIVERIES) as f64 / start.elapsed().as_secs_f64();
    println!("flow admission report: owner={owner_us:.2} us delivery={delivery_ms:.2} ms concurrent_runs={RUNS} deliveries_per_s={throughput:.2}");
    host.shutdown(&host.active_runs().await.unwrap())
        .await
        .unwrap();
    drop(pending);
    host.close().await.unwrap();
}

async fn median_ms<T, F: Future<Output = T>>(mut sample: impl FnMut() -> F) -> f64 {
    let mut samples = [0.0; 7];
    for elapsed in &mut samples {
        let start = Instant::now();
        std::hint::black_box(sample().await);
        *elapsed = start.elapsed().as_secs_f64() * 1_000.0;
    }
    samples.sort_by(f64::total_cmp);
    samples[samples.len() / 2]
}

async fn seed_inventory(pool: &SqlitePool, capture: &StartCapture030, count: i64) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i+1<?)
        INSERT INTO engine_flow030_runs
        SELECT printf('run-%04d',i),'flow','snapshot','epoch',?,?,'{}' FROM n",
    )
    .bind(count)
    .bind(serde_json::to_string(&capture.source).unwrap())
    .bind(&capture.compiled_plan_json)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("INSERT INTO engine_start030_requests
        SELECT system_id,json_object('requestId',system_id,'source',json(source_json),'profile','macro-agsdl-030-v1',
            'associations',json('{}'),'entry',null),system_id,invocation_id,snapshot_id,epoch,
        json_set(?,'$.identity',json_object('systemStartId',system_id,'flowInvocationId',invocation_id,'snapshotId',snapshot_id,'epoch',epoch)),
        json_object('identity',json_object('systemStartId',system_id,'flowInvocationId',invocation_id,'snapshotId',snapshot_id,'epoch',epoch),'enter',null)
        FROM engine_flow030_runs WHERE system_id LIKE 'run-%'")
        .bind(serde_json::to_string(capture).unwrap()).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
}

fn approval_id(index: i64) -> String {
    format!("00000000-0000-4000-8000-{index:012}")
}

fn receipt_id(index: i64, attempt: i64) -> String {
    format!("00000000-{attempt:04}-4000-8000-{index:012}")
}

async fn seed_humans(pool: &SqlitePool, system: &str, invocation: &str, count: i64) {
    sqlx::query("INSERT INTO engine_flow030_events VALUES(?,?,'approvals','{}','{}',NULL)")
        .bind(system)
        .bind(invocation)
        .execute(pool)
        .await
        .unwrap();
    seed_humans_for_event(pool, system, invocation, "approvals", count, 0).await;
}

async fn seed_humans_for_event(
    pool: &SqlitePool,
    system: &str,
    invocation: &str,
    event: &str,
    count: i64,
    open: i64,
) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO engine_flow030_clock(system_id,invocation_id,owner_epoch,generation,observed_ms) VALUES(?,?,'owner','generation','1')")
        .bind(system).bind(invocation).execute(&mut *tx).await.unwrap();
    // Include a real approval Start and its clock for each synthetic visit.
    // Rendering a page checks these before offering any choices.
    let identity = json!({"systemStartId":system,"flowInvocationId":invocation,
        "snapshotId":"snapshot","epoch":"epoch"});
    let message = json!({"text":"a".repeat(2048)});
    for index in 0..count + open {
        let visit = format!("activation-{index:04}");
        let effect = format!("start-{index:04}");
        let work = json!({"activationId":visit,"startEffectId":effect,"agentInstanceId":null});
        let start = json!({"id":effect,"identity":identity,"revision":"1",
            "kind":{"kind":"start","step":["wait"],"work":work,"inputJson":"null","messageJson":message.to_string()}});
        let payload = json!({"title":"Continue?","description":null,"message":message,
            "step":["wait"],"work":work,"choices":["no","yes"]});
        sqlx::query("INSERT INTO engine_flow030_outbox VALUES(?,?,?,?,?,'owner','uncertain',NULL)")
            .bind(system)
            .bind(invocation)
            .bind(&effect)
            .bind(event)
            .bind(start.to_string())
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO engine_flow030_handoffs VALUES(?,?,?,'owner','generation','{}')")
            .bind(system)
            .bind(invocation)
            .bind(&effect)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO engine_flow030_clock_works(system_id,invocation_id,activation_id,start_effect_id,
                owner_epoch,generation,kind,work_json,admitted_ms,timeout_json)
            VALUES(?,?,?,?,'owner','generation','approval','{}','0','86400000')")
            .bind(system).bind(invocation).bind(&visit).bind(&effect).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO engine_flow030_human_requests(system_id,invocation_id,request_id,kind,work_ids_json,payload_json,opened_ms,deadline_json)
            VALUES(?,?,?,'approval',json_array(?),?,'0','{\"openedAtMs\":\"0\",\"timeoutMs\":\"86400000\"}')")
            .bind(system).bind(invocation).bind(approval_id(index)).bind(&visit).bind(payload.to_string())
            .execute(&mut *tx).await.unwrap();
        let id = approval_id(index);
        let opening = json!({"eventId":id,"event":{"kind":"approval","requestId":id,"workId":visit,
            "startedAtMs":"0","timeoutMs":"86400000","choices":["no","yes"]}});
        sqlx::query("INSERT INTO engine_flow030_clock_events VALUES(?,?,?,?, '{}')")
            .bind(system)
            .bind(invocation)
            .bind(&id)
            .bind(json!({"eventId":id,"eventJson":opening.to_string()}).to_string())
            .execute(&mut *tx)
            .await
            .unwrap();

        if index >= count {
            continue;
        }
        // The last submission is waiting for arbitration. The others have an
        // accepted decision followed by a rejected submission from an old host.
        let submissions = if index + 1 == count {
            [("no", Some(false)), ("yes", None)]
        } else {
            [("yes", Some(true)), ("no", Some(false))]
        };
        for (i, (choice, accepted)) in submissions.into_iter().enumerate() {
            let receipt = receipt_id(index, (i + 1) as i64);
            let now = (i + 1).to_string();
            let answer = json!({"kind":"approval","choice":choice,"comment":""});
            let event = json!({"eventId":receipt,"nowMs":now,"event":{"kind":"approvalAnswer","choice":choice,
                "comment":"","requestId":id,"nativeReceiptId":receipt}});
            let mut decision = json!({"requestId":id,"answer":answer,"resolvedAtMs":now,
                "expired":false,"workActions":[]});
            let output = accepted.map(|value| {
                let result = json!({"nativeAnswers":[{"accepted":value,"requestId":id,"nativeReceiptId":receipt}],
                    "pendingResolutions": value.then_some(&decision).into_iter().collect::<Vec<_>>() });
                json!({"receiptJson":result.to_string()}).to_string()
            });
            sqlx::query("INSERT INTO engine_flow030_clock_events VALUES(?,?,?,?,?)")
                .bind(system)
                .bind(invocation)
                .bind(&receipt)
                .bind(json!({"eventId":receipt,"eventJson":event.to_string()}).to_string())
                .bind(output)
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query(
                "INSERT INTO engine_flow030_human_submissions VALUES(?,?,?,?,?,'person',?,?)",
            )
            .bind(system)
            .bind(invocation)
            .bind(&receipt)
            .bind(&id)
            .bind(&now)
            .bind(answer.to_string())
            .bind(accepted)
            .execute(&mut *tx)
            .await
            .unwrap();
            if accepted == Some(true) {
                decision["reason"] = json!("answer");
                let resolution = decision.to_string();
                sqlx::query(
                    "UPDATE engine_flow030_human_requests
                    SET revision='1',delivery='acknowledged',resolution_json=?
                    WHERE system_id=? AND invocation_id=? AND request_id=?",
                )
                .bind(&resolution)
                .bind(system)
                .bind(invocation)
                .bind(&id)
                .execute(&mut *tx)
                .await
                .unwrap();
                sqlx::query("INSERT INTO engine_flow030_human_resolution_proofs VALUES(?,?,?,?,?)")
                    .bind(system)
                    .bind(invocation)
                    .bind(&id)
                    .bind(&receipt)
                    .bind(resolution)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
            }
        }
    }
    tx.commit().await.unwrap();
}

// This fixture measures the real transaction and reducer without a supervisor
// concurrently changing the synthetic run or dispatching its effects.
struct ReportAuthority;
impl Authority030 for ReportAuthority {
    fn owner<'a>(&'a self, _: &'a mut SqliteConnection, _: &'a FlowIdentity030) -> CheckFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn effect<'a>(&'a self, _: &'a mut SqliteConnection, _: &'a FlowEffect030) -> CheckFuture<'a> {
        Box::pin(async { Err(StoreError030::Authority) })
    }
    fn settlement<'a>(
        &'a self,
        _: &'a mut SqliteConnection,
        _: &'a FlowEffect030,
        _: &'a Value,
    ) -> CheckFuture<'a> {
        Box::pin(async { Err(StoreError030::Authority) })
    }
    fn owner_epoch(&self) -> &str {
        "benchmark"
    }
}

fn stop_event(state: &FlowState030) -> FlowEvent030 {
    FlowEvent030 {
        identity: state.identity.clone(),
        event_id: "benchmark:stop".into(),
        expected_revision: state.revision.clone(),
        kind: FlowEventKind030::Stop,
    }
}

async fn append_ms(pool: &SqlitePool, event: &FlowEvent030) -> f64 {
    let start = Instant::now();
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    assert!(matches!(
        flow_store030::apply_tx(&mut tx, &ReportAuthority, event)
            .await
            .unwrap(),
        Apply030::Applied(_)
    ));
    tx.commit().await.unwrap();
    start.elapsed().as_secs_f64() * 1_000.0
}

async fn append_tail_ms(pool: &SqlitePool, state: &mut FlowState030) -> f64 {
    let mut samples = [0.0; 7];
    for (index, sample) in samples.iter_mut().enumerate() {
        let event = FlowEvent030 {
            identity: state.identity.clone(),
            event_id: format!("benchmark:operator-{index}"),
            expected_revision: state.revision.clone(),
            // Pause keeps the fixture available for the next measurement.
            kind: FlowEventKind030::Operator(OperatorEvent030::Pause {
                activation_ids: vec![],
            }),
        };
        *sample = append_ms(pool, &event).await;
        state.revision = persistence::next(&state.revision);
    }
    samples.sort_by(f64::total_cmp);
    samples[samples.len() / 2]
}

#[tokio::test]
#[ignore = "report-only timing on a file-backed history and large compiled plan"]
async fn flow_transition_report() {
    let mut doc: Value = serde_json::from_str(WAIT).unwrap();
    doc["contract"] = json!("agsdl-0.4.0");
    doc["content"] = json!({"retained": {"value": "x".repeat(512 * 1024)}});
    let f = Fixture::new(&doc.to_string());
    let host = f.open().await.unwrap();
    let started = host.start("seed".into(), entry(), false).await.unwrap();
    host.shutdown(&host.active_runs().await.unwrap())
        .await
        .unwrap();
    seed_inventory(&host.pool, &started.capture, 1).await;
    let mut state = FlowState030::new(FlowIdentity030 {
        system_start_id: "run-0000".into(),
        flow_invocation_id: "flow".into(),
        snapshot_id: "snapshot".into(),
        epoch: "epoch".into(),
    });
    state.entered = true;
    state.revision = "4000".into();
    state.last_event_id = Some("event-4000".into());
    let plan: persistence::flow030::FlowPlan030 =
        serde_json::from_str(&started.capture.compiled_plan_json).unwrap();
    state.plan_json = Some(serde_json::to_string(&plan).unwrap());
    let mut tx = host.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let records = sqlx::query_as::<_, (String, String, String)>(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4000)
         INSERT INTO engine_flow030_events
         SELECT 'run-0000','flow',printf('event-%04d',i),json_object('ordinal',i),
           json_object('eventId',printf('event-%04d',i),'revision',cast(i as text),'effectIds',json('[]')),NULL
         FROM n RETURNING event_id,event_json,receipt_json",
    )
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    for (id, event_json, receipt) in records {
        state.events.insert(
            id,
            EventRecord030 {
                event_json,
                receipt: serde_json::from_str(&receipt).unwrap(),
            },
        );
    }
    flow_store030::externalize_records(&mut tx, &state)
        .await
        .unwrap();
    state.events.clear();
    sqlx::query("UPDATE engine_flow030_runs SET state_json=? WHERE system_id='run-0000'")
        .bind(serde_json::to_string(&state).unwrap())
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let p50 = append_tail_ms(&host.pool, &mut state).await;
    let (plan_bytes, state_bytes): (i64, i64) = sqlx::query_as(
        "SELECT length(plan_json),length(state_json) FROM engine_flow030_runs WHERE system_id='run-0000'",
    ).fetch_one(&host.pool).await.unwrap();
    println!("flow transition report: events_before=4000 append_p50={p50:.2} ms plan_bytes={plan_bytes} state_bytes={state_bytes}");
    host.close().await.unwrap();
}

async fn reopen_flow_ms(path: &Path, identity: &FlowIdentity030, last_event: &str) -> f64 {
    median_ms(|| async {
        let pool = crate::sqlite::open_file(path).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let state = flow_store030::read_state_tx(&mut tx, &ReportAuthority, identity)
            .await
            .unwrap();
        assert_eq!(state.last_event_id.as_deref(), Some(last_event));
        tx.commit().await.unwrap();
        pool.close().await;
    })
    .await
}

#[tokio::test]
async fn inventory_pages_advance_even_when_every_receipt_on_the_page_is_withheld() {
    let f = Fixture::new(WAIT);
    let host = f.open().await.unwrap();
    let started = host.start("seed".into(), entry(), false).await.unwrap();
    host.shutdown(std::slice::from_ref(
        &started.receipt.identity.system_start_id,
    ))
    .await
    .unwrap();
    seed_inventory(&host.pool, &started.capture, 101).await;
    sqlx::raw_sql(
        "DROP TRIGGER engine_start030_immutable;
         UPDATE engine_start030_requests SET receipt_json='{}' WHERE request_id<='run-0099';",
    )
    .execute(&host.pool)
    .await
    .unwrap();
    let first = host.runs_page(None).await.unwrap();
    assert!(first.runs.is_empty());
    assert_eq!(first.unavailable_runs, 100);
    assert_eq!(first.next_page.as_deref(), Some("run-0099"));
    let second = host.runs_page(first.next_page.as_deref()).await.unwrap();
    assert_eq!(second.unavailable_runs, 0);
    assert_eq!(second.next_page, None);
    assert_eq!(second.runs.len(), 2);
    assert_eq!(second.runs[0].request_id, "run-0100");
    assert_eq!(second.runs[1].request_id, "seed");
    assert_eq!(host.runs().await.unwrap_err().code, "CORRELATION");
    assert_eq!(
        host.lookup_run("run-0099").await.unwrap_err().code,
        "CORRELATION"
    );
}

#[tokio::test]
async fn inbox_pages_bind_open_decisions_across_runs_without_tracking_clock_ticks() {
    let f = Fixture::new(WAIT);
    let host = f.open().await.unwrap();
    let started = host.start("seed".into(), entry(), false).await.unwrap();
    host.shutdown(std::slice::from_ref(
        &started.receipt.identity.system_start_id,
    ))
    .await
    .unwrap();
    seed_inventory(&host.pool, &started.capture, 2).await;
    // Two live snapshots with overlapping request IDs. The second has a
    // resolved answer and a submission still awaiting arbitration.
    for (system, submitted, open) in [("run-0000", 0, 7), ("run-0001", 2, 65)] {
        let state = FlowState030::new(FlowIdentity030 {
            system_start_id: system.into(),
            flow_invocation_id: "flow".into(),
            snapshot_id: "snapshot".into(),
            epoch: "epoch".into(),
        });
        sqlx::query("UPDATE engine_flow030_runs SET state_json=? WHERE system_id=?")
            .bind(serde_json::to_string(&state).unwrap())
            .bind(system)
            .execute(&host.pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO engine_flow030_owners VALUES(?,'flow','snapshot','epoch','owner','generation','live',?)")
            .bind(system).bind("a".repeat(64)).execute(&host.pool).await.unwrap();
        sqlx::query(
            "INSERT INTO engine_flow030_events VALUES(?,'flow','approvals','{}','{}',NULL)",
        )
        .bind(system)
        .execute(&host.pool)
        .await
        .unwrap();
        seed_humans_for_event(&host.pool, system, "flow", "approvals", submitted, open).await;
    }

    let first = host.inbox_page(None).await.unwrap();
    assert_eq!(first.unavailable_requests, 0);
    assert_eq!(first.requests.len(), 64);
    assert_eq!(first.requests[6].start_request_id, "run-0000");
    assert_eq!(first.requests[7].start_request_id, "run-0001");
    assert_eq!(first.requests[7].request_id, approval_id(2));
    let next = first.next_page.unwrap();
    assert_eq!(next.offset, 64);
    sqlx::query("UPDATE engine_flow030_clock SET observed_ms='9' WHERE system_id='run-0001'")
        .execute(&host.pool)
        .await
        .unwrap();
    let rest = host.inbox_page(Some(&next)).await.unwrap();
    assert_eq!(rest.requests.len(), 8);
    assert_eq!(rest.requests[0].request_id, approval_id(59));
    assert_eq!(rest.requests[7].request_id, approval_id(66));
    assert!(rest.next_page.is_none());
    let conflict = async |cursor: &InboxContinuation| {
        let err = host.inbox_page(Some(cursor)).await.unwrap_err();
        assert_eq!(err.code, "CONFLICT");
        assert_eq!(err.pointer, "continuation");
    };
    conflict(&InboxContinuation {
        offset: 63,
        ..next.clone()
    })
    .await;
    conflict(&InboxContinuation {
        cursor: "other".into(),
        ..next.clone()
    })
    .await;
    sqlx::query("UPDATE engine_flow030_runs SET state_json=json_set(state_json,'$.paused',json('true')) WHERE system_id='run-0000'")
        .execute(&host.pool).await.unwrap();
    conflict(&next).await;
    let after_pause = host.inbox_page(None).await.unwrap();
    assert!(after_pause.requests[0].paused);
    // Even a completely withheld page advances. The next eight invitations
    // must not be hidden or confused with earlier, now unreadable messages.
    sqlx::query("UPDATE engine_flow030_human_requests SET work_ids_json='[]'
        WHERE resolution_json IS NULL AND (system_id='run-0000' OR (system_id='run-0001' AND request_id < ?))")
        .bind(approval_id(59)).execute(&host.pool).await.unwrap();
    conflict(after_pause.next_page.as_ref().unwrap()).await;
    let withheld = host.inbox_page(None).await.unwrap();
    assert!(withheld.requests.is_empty());
    assert_eq!(withheld.unavailable_requests, 64);
    let tail = host.inbox_page(withheld.next_page.as_ref()).await.unwrap();
    assert_eq!(tail, rest);
    sqlx::query("INSERT INTO engine_flow030_human_submissions VALUES('run-0001','flow','receipt',?,'10','person','{}',NULL)")
        .bind(approval_id(66)).execute(&host.pool).await.unwrap();
    conflict(withheld.next_page.as_ref().unwrap()).await;
}

#[tokio::test]
async fn inventory_and_human_pages_seek_and_keep_the_latest_submission() {
    let f = Fixture::new(WAIT);
    let host = f.open().await.unwrap();
    let started = host.start("seed".into(), entry(), false).await.unwrap();
    host.shutdown(std::slice::from_ref(
        &started.receipt.identity.system_start_id,
    ))
    .await
    .unwrap();
    seed_inventory(&host.pool, &started.capture, 101).await;

    let first = host.runs_page(None).await.unwrap();
    assert_eq!(first.runs.len(), 100);
    let second = host.runs_page(first.next_page.as_deref()).await.unwrap();
    assert_eq!(second.runs.len(), 2);
    assert_eq!(second.next_page, None);
    assert_eq!(first.next_page.as_deref(), Some("run-0099"));
    assert_eq!(second.runs[0].request_id, "run-0100");
    assert_eq!(second.runs[1].request_id, "seed");
    for row in [
        &first.runs[0],
        &first.runs[99],
        &second.runs[0],
        &second.runs[1],
    ] {
        assert_eq!(
            host.lookup_run(&row.request_id).await.unwrap().as_ref(),
            Some(row)
        );
    }
    for missing in ["", "run-00", "run-0099a", "RUN-0100", "seed ", "%", "'"] {
        assert!(host.lookup_run(missing).await.unwrap().is_none());
    }
    let runs = [first.runs, second.runs]
        .concat()
        .into_iter()
        .map(|entry| entry.run)
        .collect::<Vec<_>>();
    assert_eq!(runs, host.runs().await.unwrap());

    let system = "run-0000";
    let state = FlowState030::new(FlowIdentity030 {
        system_start_id: system.into(),
        flow_invocation_id: "flow".into(),
        snapshot_id: "snapshot".into(),
        epoch: "epoch".into(),
    });
    sqlx::query("UPDATE engine_flow030_runs SET state_json=? WHERE system_id=?")
        .bind(serde_json::to_string(&state).unwrap())
        .bind(system)
        .execute(&host.pool)
        .await
        .unwrap();
    seed_humans(&host.pool, system, "flow", 65).await;
    let scope = HumanScope030 {
        system_start_id: system.into(),
        source: started.capture.source,
    };
    let first = host.humans(scope.clone(), None).await.unwrap();
    assert_eq!(first.total, "65");
    assert_eq!(first.requests.len(), 64);
    // Both old receipts remain retrievable. An answer sent at revision
    // one and rejected by the clock cannot replace the accepted decision.
    let facts = first.requests[0].flow_facts().unwrap().unwrap();
    let api::HumanFlowState::Consumed {
        receipt_id: accepted,
        resolution,
        ..
    } = facts.state
    else {
        panic!("Expected an accepted decision");
    };
    assert_eq!(accepted, receipt_id(0, 1));
    assert_eq!(
        resolution.answer.unwrap().answer.as_str(),
        r#"{"choice":"yes","comment":"","kind":"approval"}"#
    );
    for (revision, choice, attempt) in [("0", "yes", 1), ("1", "no", 2)] {
        let answer = api::HumanSubmission {
            scope: scope.clone(),
            request_id: approval_id(0),
            expected_revision: revision.into(),
            answer_id: Some(choice.into()),
            answer: api::HumanAnswer030::Approval {
                choice: choice.into(),
                comment: String::new(),
            },
        };
        let receipt = receipt_id(0, attempt);
        sqlx::query("INSERT INTO engine_human_answer_ids VALUES(?,'flow',?,?,?)")
            .bind(system)
            .bind(choice)
            .bind(crate::engine::flow::digest(&answer).unwrap())
            .bind(&receipt)
            .execute(&host.pool)
            .await
            .unwrap();
        assert_eq!(host.submit_person(answer).await.unwrap().receipt, receipt);
    }
    let next = first.next_page.unwrap();
    let mut tampered = next.clone();
    let (digest, rowid) = tampered.cursor.split_once(':').unwrap();
    tampered.cursor = format!("{digest}:{}", rowid.parse::<i64>().unwrap() + 1);
    assert_eq!(
        host.humans(scope.clone(), Some(tampered))
            .await
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    let second = host
        .humans(scope.clone(), Some(next.clone()))
        .await
        .unwrap();
    assert_eq!(second.requests.len(), 1);
    let request = &second.requests[0];
    assert_eq!(request.id, approval_id(64));
    let facts = request.flow_facts().unwrap().unwrap();
    let api::HumanFlowState::Submitted { receipt_id, answer } = facts.state else {
        panic!("Expected a retained submission");
    };
    assert_eq!(receipt_id, self::receipt_id(64, 2));
    assert_eq!(
        answer.answer.as_str(),
        r#"{"choice":"yes","comment":"","kind":"approval"}"#
    );
    assert!(second.next_page.is_none());

    sqlx::query("UPDATE engine_flow030_human_submissions SET accepted=1 WHERE request_id=? AND received_ms='2'")
        .bind(approval_id(64)).execute(&host.pool).await.unwrap();
    assert_eq!(
        host.humans(scope, Some(next)).await.unwrap_err().code,
        "CONFLICT"
    );
    host.close().await.unwrap();
}

#[tokio::test]
async fn human_page_reads_a_consistent_snapshot_during_a_memory_write() {
    let f = Fixture::new(WAIT);
    let mut host = f.open().await.unwrap();
    let started = host.start("seed".into(), entry(), false).await.unwrap();
    host.shutdown(&host.active_runs().await.unwrap())
        .await
        .unwrap();
    host.pool.close().await;
    host.pool = crate::sqlite::memory().await.unwrap();
    seed_inventory(&host.pool, &started.capture, 1).await;
    sqlx::query("UPDATE engine_flow030_runs SET state_json='{\"stopping\":false}'")
        .execute(&host.pool)
        .await
        .unwrap();
    seed_humans(&host.pool, "run-0000", "flow", 1).await;
    let scope = HumanScope030 {
        system_start_id: "run-0000".into(),
        source: started.capture.source,
    };

    let inventory = host
        .engine
        .flow030()
        .install_operator_test_hook("humans.inventory");
    let read = host.humans(scope.clone(), None);
    tokio::pin!(read);
    tokio::select! {
        _ = inventory.reached() => (),
        result = &mut read => panic!("Human page returned before reading its inventory: {result:?}"),
    }

    // The reader has read the clock and the inventory. Lock the work clock table
    // before it reads the page, then write the clock in the same transaction.
    let mut write = host.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("UPDATE engine_flow030_clock_works SET retired=1")
        .execute(&mut *write)
        .await
        .unwrap();
    inventory.release();
    let (page, write) = tokio::join!(&mut read, async move {
        sqlx::query("UPDATE engine_flow030_clock SET observed_ms='3'")
            .execute(&mut *write)
            .await?;
        Ok::<_, sqlx::Error>(write)
    });
    let page = page.unwrap();
    write.unwrap().commit().await.unwrap();

    let after = host.humans(scope, None).await.unwrap();
    for (page, observed) in [(page, "1"), (after, "3")] {
        let facts: Value =
            serde_json::from_str(page.requests[0].flow_json.as_ref().unwrap()).unwrap();
        assert_eq!(facts["content"]["title"], "Continue?");
        assert_eq!(facts["clock"]["value"]["observedAtMs"], observed);
    }
    host.close().await.unwrap();
}

#[tokio::test]
async fn human_pages_match_unpaged_approval_and_question_facts() {
    let f = Fixture::new(WAIT);
    let host = f.open().await.unwrap();
    let started = host.start("seed".into(), entry(), false).await.unwrap();
    host.shutdown(&host.active_runs().await.unwrap())
        .await
        .unwrap();
    seed_inventory(&host.pool, &started.capture, 1).await;
    let state = FlowState030::new(FlowIdentity030 {
        system_start_id: "run-0000".into(),
        flow_invocation_id: "flow".into(),
        snapshot_id: "snapshot".into(),
        epoch: "epoch".into(),
    });
    sqlx::query("UPDATE engine_flow030_runs SET state_json=? WHERE system_id='run-0000'")
        .bind(serde_json::to_string(&state).unwrap())
        .execute(&host.pool)
        .await
        .unwrap();
    seed_humans(&host.pool, "run-0000", "flow", 64).await;
    sqlx::raw_sql(
        r#"INSERT INTO engine_flow030_events VALUES('run-0000','flow','event','{}','{}',NULL);
        INSERT INTO engine_flow030_outbox VALUES('run-0000','flow','work-start','event','{}','owner','uncertain',NULL);
        INSERT INTO engine_flow030_handoffs VALUES('run-0000','flow','work-start','owner','generation','{}');
        INSERT INTO engine_flow030_clock_works(
            system_id,invocation_id,activation_id,start_effect_id,owner_epoch,generation,
            kind,work_json,admitted_ms,timeout_json,answer_timeout_json,snapshot_json
        ) VALUES('run-0000','flow','work','work-start','owner','generation','agent','{}','0','1e3','1000',
            '{"elapsedMachineMs":"250","openHumanRequests":["question"]}');
        INSERT INTO engine_flow030_human_requests(
            system_id,invocation_id,request_id,kind,work_ids_json,payload_json,opened_ms,deadline_json,
            revision,resolution_json,delivery
        ) VALUES('run-0000','flow','question','question','["work"]',
            '{"question":"Which file?","expectedResponse":"A file name","schema":{"type":"string"}}',
            '0','{"openedAtMs":"0","timeoutMs":1000}','2','{"resolvedAtMs":"1"}','acknowledged');
        INSERT INTO engine_flow030_clock_events VALUES('run-0000','flow','open-question',
            json_object('eventId','open-question','eventJson',
            '{"eventId":"open-question","nowMs":"0","event":{"kind":"open","requestId":"question","requestKind":"question","reviewer":"person","workIds":["work"]}}'),'{}');
        INSERT INTO engine_flow030_human_submissions
            VALUES('run-0000','flow','question:answer','question','1','synthetic-person',
            '{"kind":"question","answerJson":"\"notes.txt\""}',1);"#,
    )
    .execute(&host.pool)
    .await
    .unwrap();

    let scope = HumanScope030 {
        system_start_id: "run-0000".into(),
        source: started.capture.source,
    };
    let activation_scope = json!({
        "systemStartId":scope.system_start_id,"source":scope.source,"snapshotId":"snapshot",
    });
    // The full-build projection put these facts on opposite sides of its
    // 64-item slice. Verify the complete flowJson for both kinds.
    let approval = json!({
        "scope":scope, "id":approval_id(63), "revision":"0", "workIds":["activation-0063"],
        "occurrences":[{"workId":"activation-0063","activation":{
            "kind":"available","scope":activation_scope,"activationId":"activation-0063"}}],
        "content":{"kind":"flowChoice","title":"Continue?","description":"",
            "messageJson":json!({"text":"a".repeat(2048)}).to_string(),"choices":["no","yes"]},
        "state":{"kind":"submitted","receiptId":receipt_id(63,2),"answer":{
            "answer":{"kind":"approval","choice":"yes","comment":""},"origin":"person","receivedAtMs":"2"}},
        "clock":{"kind":"available","value":{"openedAtMs":"0","observedAtMs":"1",
            "timeoutMs":"86400000","works":[]}},
    });
    let question = json!({
        "scope":scope, "id":"question", "revision":"2", "workIds":["work"],
        "occurrences":[{"workId":"work","activation":{
            "kind":"available","scope":activation_scope,"activationId":"work"}}],
        "content":{"kind":"question","question":"Which file?","expectedResponse":"A file name",
            "answerContract":{"kind":"available","value":{"protocol":"mcp","schemaJson":r#"{"type":"string"}"#}}},
        "state":{"kind":"consumed","receiptId":"question:answer","resolutionReceiptId":"question",
            "resolution":{"receiptId":"question:answer","resolvedAtMs":"1","accepted":true,"reason":"person",
                "answer":{"answer":{"kind":"question","answerJson":"\"notes.txt\""},
                          "origin":"syntheticPerson","receivedAtMs":"1"}}},
        "clock":{"kind":"available","value":{"openedAtMs":"0","observedAtMs":"1","timeoutMs":1000,
            "works":[{"workId":"work","machineElapsedMs":"250","machineRemainingMs":"750","machinePaused":true}]}},
    });

    let read = || async {
        let first = host.humans(scope.clone(), None).await.unwrap();
        assert_eq!(first.total, "65");
        assert_eq!(first.requests.len(), 64);
        let second = host.humans(scope.clone(), first.next_page).await.unwrap();
        assert_eq!(second.total, "65");
        assert_eq!(second.requests.len(), 1);
        assert!(second.next_page.is_none());
        assert_eq!(
            first.requests[63].flow_json.as_deref(),
            Some(approval.to_string().as_str())
        );
        assert_eq!(
            second.requests[0].flow_json.as_deref(),
            Some(question.to_string().as_str())
        );
        [first.requests, second.requests].concat()
    };
    let indexed = read().await;
    sqlx::raw_sql(crate::sqlite::human_observation_rollback_sql())
        .execute(&host.pool)
        .await
        .unwrap();
    assert_eq!(read().await, indexed);
    host.close().await.unwrap();
}

async fn change_read_timings(host: &Host, query: &RuntimeProjectionQuery030) {
    let head = host.changes(query, None).await.unwrap().cursor;
    let initial = median_ms(|| async {
        let page = host.changes(query, None).await.unwrap();
        let snapshot = page.snapshot.as_ref().unwrap();
        assert_eq!(snapshot.projection.items.len(), 100);
        assert_eq!(snapshot.humans.requests.len(), 64);
        assert_eq!(page.cursor, head);
        page
    })
    .await;

    // Take a real retained cursor one change beyond a full page from the
    // head. The catch-up must cross a page boundary before going idle.
    let sequence = head.sequence.parse::<i64>().unwrap() - 129;
    let stamp =
        sqlx::query_scalar("SELECT stamp FROM engine_run_changes WHERE system_id=? AND sequence=?")
            .bind(&query.system_start_id)
            .bind(sequence)
            .fetch_one(&host.pool)
            .await
            .unwrap();
    let after = ChangeCursor {
        scope: head.scope.clone(),
        sequence: sequence.to_string(),
        stamp,
    };
    let full = median_ms(|| async {
        let page = host.changes(query, Some(&after)).await.unwrap();
        assert!(page.snapshot.is_none() && page.has_more);
        assert_eq!(page.changes.len(), 128);
        page
    })
    .await;
    let cursor = host.changes(query, Some(&after)).await.unwrap().cursor;
    let last = host.changes(query, Some(&cursor)).await.unwrap();
    assert!(last.snapshot.is_none() && !last.has_more);
    assert_eq!(last.changes.len(), 1);
    assert_eq!(last.cursor, head);
    let idle = median_ms(|| async {
        let page = host.changes(query, Some(&head)).await.unwrap();
        assert!(page.snapshot.is_none() && !page.has_more && page.changes.is_empty());
        assert_eq!(page.cursor, head);
        page
    })
    .await;
    println!("changes_initial={initial:.2} changes_page_128={full:.2} changes_idle={idle:.2}");
}

#[tokio::test]
#[ignore = "report-only timing on a synthetic file-backed history"]
async fn host_observation_report() {
    let doc = WAIT.replace("agsdl-0.3.0", "agsdl-0.4.0");
    let f = Fixture::new(&doc);
    let host = f.open().await.unwrap();
    let started = host.start("seed".into(), entry(), false).await.unwrap();
    host.shutdown(std::slice::from_ref(
        &started.receipt.identity.system_start_id,
    ))
    .await
    .unwrap();

    let mut capture = started.capture;
    let seed: FlowState030 = serde_json::from_str(
        &sqlx::query_scalar::<_, String>(
            "SELECT state_json FROM engine_flow030_runs WHERE system_id=?",
        )
        .bind(&capture.identity.system_start_id)
        .fetch_one(&host.pool)
        .await
        .unwrap(),
    )
    .unwrap();
    // Copies are test rows and have no owner. Give every inventory row a
    // realistic amount of capture data without starting 1,000 supervisors.
    capture.private_capture_json = json!({"retainedPayload":"x".repeat(64 * 1024)}).to_string();
    seed_inventory(&host.pool, &capture, 1_000).await;

    let identity = FlowIdentity030 {
        system_start_id: "run-0000".into(),
        flow_invocation_id: "flow".into(),
        snapshot_id: "snapshot".into(),
        epoch: "epoch".into(),
    };
    let mut long = FlowState030::new(identity.clone());
    long.entered = true;
    long.plan_json = seed.plan_json.clone();
    long.plan_sha256 = seed.plan_sha256.clone();
    let mut short = long.clone();
    short.identity.system_start_id = "run-0001".into();
    let activation = seed.activations.first().unwrap();
    for index in 0..1_500 {
        let mut activation = activation.clone();
        activation.id = format!("activation-{index:04}");
        activation.physical = false;
        long.activations.push(activation);
    }
    let mut tx = host.pool.begin().await.unwrap();
    for index in 1..=4_000 {
        let id = format!("event-{index:04}");
        let record = EventRecord030 {
            event_json: json!({"id":id,"data":"x".repeat(512)}).to_string(),
            receipt: persistence::flow030::FlowReceipt030 {
                wait_started_at_ms: None,
                event_id: id.clone(),
                revision: index.to_string(),
                effect_ids: vec![],
            },
        };
        sqlx::query("INSERT INTO engine_flow030_events(system_id,invocation_id,event_id,event_json,receipt_json) VALUES(?,?,?,?,?)")
            .bind(&identity.system_start_id).bind(&identity.flow_invocation_id).bind(&id).bind(&record.event_json)
            .bind(serde_json::to_string(&record.receipt).unwrap()).execute(&mut *tx).await.unwrap();
        long.events.insert(id, record);
    }
    long.revision = "4000".into();
    long.last_event_id = Some("event-4000".into());
    let long_json = serde_json::to_string(&long).unwrap();
    for (state, raw) in [
        (&long, long_json.clone()),
        (&short, serde_json::to_string(&short).unwrap()),
    ] {
        sqlx::query("UPDATE engine_flow030_runs SET state_json=? WHERE system_id=?")
            .bind(raw)
            .bind(&state.identity.system_start_id)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    // Both representations must contain the same 4,000 accepted events when
    // the inline journal is converted to separate records below.
    seed_humans_for_event(
        &host.pool,
        &identity.system_start_id,
        &identity.flow_invocation_id,
        "event-0001",
        1_024,
        0,
    )
    .await;

    let query = RuntimeProjectionQuery030 {
        system_start_id: identity.system_start_id.clone(),
        source: capture.source.clone(),
        snapshot_id: None,
    };
    let scope = HumanScope030 {
        system_start_id: identity.system_start_id,
        source: capture.source,
    };
    let ready = median_ms(|| async {
        let page = host.runs_page(None).await.unwrap();
        assert_eq!(page.runs.len(), 100);
        json!({"ready":true,"source":host.source().await,"runs":page.runs,"runsNextPage":page.next_page})
    }).await;
    let runs = median_ms(|| async {
        let page = host.runs_page(None).await.unwrap();
        assert_eq!(page.runs.len(), 100);
        serde_json::to_value(page).unwrap()
    })
    .await;
    let legacy_runs = median_ms(|| async { json!(host.runs().await.unwrap()) }).await;
    let lookup = median_ms(|| async {
        let run = host.lookup_run("run-0999").await.unwrap().unwrap();
        assert_eq!(run.request_id, "run-0999");
        serde_json::to_value(run).unwrap()
    })
    .await;
    let inspect = median_ms(|| async {
        let page = host.projection(query.clone(), None).await.unwrap();
        assert_eq!(page.items.len(), 100);
        page
    })
    .await;
    let humans = median_ms(|| async {
        let page = host.humans(scope.clone(), None).await.unwrap();
        assert_eq!(page.requests.len(), 64);
        page
    })
    .await;
    change_read_timings(&host, &query).await;
    let path = f.data.join("engine.sqlite");
    let legacy_reopen = reopen_flow_ms(&path, &long.identity, "event-4000").await;
    let mut tx = host.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    flow_store030::externalize_records(&mut tx, &long)
        .await
        .unwrap();
    long.events.clear();
    let compact_json = serde_json::to_string(&long).unwrap();
    sqlx::query("UPDATE engine_flow030_runs SET state_json=? WHERE system_id='run-0000'")
        .bind(&compact_json)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let short_ms = append_ms(&host.pool, &stop_event(&short)).await;
    let encode_ms = median_ms(|| async { serde_json::to_string(&long).unwrap() }).await;
    let tail_ms = append_tail_ms(&host.pool, &mut long).await;
    let long_ms = append_ms(&host.pool, &stop_event(&long)).await;
    println!("host observation report (ms, seven samples per read, one commit per append, {} bytes of long state)", long_json.len());
    println!("ready={ready:.2} runs_page={runs:.2} runs_legacy={legacy_runs:.2} lookup_run={lookup:.2} inspect={inspect:.2} humans={humans:.2} append_short={short_ms:.2} append_long={long_ms:.2} encode_long={encode_ms:.2}");
    host.close().await.unwrap();
    let reopen = reopen_flow_ms(&path, &long.identity, "benchmark:stop").await;
    println!(
        "append_long_p50={tail_ms:.2} reopen_and_load_inline={legacy_reopen:.2} reopen_and_load_compact={reopen:.2} compact_flow_state_bytes={}",
        compact_json.len()
    );
}

async fn pre_checkpoint_fixture() -> (Fixture, Host) {
    let doc = WAIT.replace("agsdl-0.3.0", "agsdl-0.4.0");
    let f = Fixture::new(&doc);
    let host = f.open().await.unwrap();
    // Restore a pre-checkpoint schema before writing the legacy journals.
    for script in [
        crate::sqlite::changes_rollback_sql(),
        crate::sqlite::ledger_rollback_sql(),
        crate::sqlite::journal_rollback_sql(),
    ] {
        sqlx::raw_sql(script).execute(&host.pool).await.unwrap();
    }
    (f, host)
}

#[tokio::test]
async fn resumes_an_uncommitted_legacy_approval_before_evaluating_it() {
    let (f, host) = pre_checkpoint_fixture().await;
    let runtime = host.engine.flow030();
    let gap = runtime.install_operator_test_hook("clock.reserved");
    let started = host.start("old".into(), entry(), false).await.unwrap();
    let system = started.receipt.identity.system_start_id;
    tokio::time::timeout(std::time::Duration::from_secs(8), gap.reached())
        .await
        .unwrap();
    runtime.supervisors.crash_operator_fixture(&system).await;
    let pending: String = sqlx::query_scalar(
        "SELECT request_id FROM engine_flow030_human_requests JOIN engine_flow030_clock_events
         USING(system_id,invocation_id) WHERE output_json IS NULL
          AND ticket_json ->> '$.stateJson'=''",
    )
    .fetch_one(&host.pool)
    .await
    .unwrap();
    host.pool.close().await;
    drop(host);

    let resumed = Host::open_resuming(
        HostOptions::new(&f.data, &f.workspace, &f.source, &f.policy, &f.digest),
        &BTreeSet::new(),
        Ok,
    )
    .await
    .unwrap();
    assert!(!resumed.runs().await.unwrap()[0].interrupted);
    let request = next_approval(&resumed.pool, &system).await;
    assert_eq!(request.0, pending);
    let scope = HumanScope030 {
        system_start_id: system.clone(),
        source: started.capture.source,
    };
    approve(&resumed, &scope, request, "yes").await;
    await_verdict(&resumed.pool, &system).await;
    resumed.shutdown(&[]).await.unwrap();
    resumed.close().await.unwrap();
}

#[tokio::test]
async fn opens_and_replays_a_pre_checkpoint_standalone_directory() {
    let (f, host) = pre_checkpoint_fixture().await;
    let started = host.start("old".into(), entry(), false).await.unwrap();
    let id = started.receipt.identity;
    let scope = HumanScope030 {
        system_start_id: id.system_start_id.clone(),
        source: started.capture.source,
    };
    let request = next_approval(&host.pool, &id.system_start_id).await;
    approve(&host, &scope, request, "yes").await;
    await_verdict(&host.pool, &id.system_start_id).await;
    restore_inline_plan(&host.pool, &id).await;
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();

    let path = f.data.join("engine.sqlite");
    let before = persistence::replay_verify030::verify_path030(
        &path,
        &id.system_start_id,
        &id.flow_invocation_id,
    )
    .await;
    assert!(before.ok, "{before:?}");
    let host = f.open().await.unwrap();
    let mut db = host.pool.acquire().await.unwrap();
    assert!(crate::sqlite::has_clock_checkpoints(&mut db).await.unwrap());
    assert!(crate::sqlite::has_flow_event_records(&mut db)
        .await
        .unwrap());
    let journal: String = sqlx::query_scalar("SELECT state_json FROM engine_flow030_clock")
        .fetch_one(&mut *db)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&journal).unwrap()["format"],
        "macro-agsdl-human-clock-journal/1"
    );
    drop(db);
    let query = api::RuntimeProjectionQuery030 {
        system_start_id: scope.system_start_id.clone(),
        source: scope.source.clone(),
        snapshot_id: None,
    };
    let page = host.changes(&query, None).await.unwrap();
    // The original snapshot and the one-time refresh of the human clock.
    assert_eq!(page.cursor.sequence, "2");
    let humans = host.humans(scope, None).await.unwrap();
    assert_eq!(humans.total, "1");
    assert_eq!(page.snapshot.unwrap().humans, humans);
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
    let after = persistence::replay_verify030::verify_path030(
        &path,
        &id.system_start_id,
        &id.flow_invocation_id,
    )
    .await;
    assert!(after.ok, "{after:?}");
}

async fn restore_inline_plan(pool: &SqlitePool, id: &FlowIdentity030) -> String {
    let raw: String =
        sqlx::query_scalar("SELECT plan_json FROM engine_flow030_runs WHERE system_id=?")
            .bind(&id.system_start_id)
            .fetch_one(pool)
            .await
            .unwrap();
    let plan: persistence::flow030::FlowPlan030 = serde_json::from_str(&raw).unwrap();
    // Older reducers stored the plan re-encoded in the Rust field order.
    sqlx::query(
        "UPDATE engine_flow030_runs
         SET state_json=json_set(json_remove(state_json,'$.planSha256'),'$.planJson',?)
         WHERE system_id=?",
    )
    .bind(serde_json::to_string(&plan).unwrap())
    .bind(&id.system_start_id)
    .execute(pool)
    .await
    .unwrap();
    raw
}

#[tokio::test]
async fn legacy_inline_plan_is_removed_on_the_next_transition() {
    let f = Fixture::new(WAIT);
    let host = f.open().await.unwrap();
    let started = host.start("old".into(), entry(), false).await.unwrap();
    let id = started.receipt.identity;
    let plan = restore_inline_plan(&host.pool, &id).await;
    host.shutdown(std::slice::from_ref(&id.system_start_id))
        .await
        .unwrap();
    let state: String = sqlx::query_scalar("SELECT state_json FROM engine_flow030_runs")
        .fetch_one(&host.pool)
        .await
        .unwrap();
    let state: FlowState030 = serde_json::from_str(&state).unwrap();
    assert!(state.plan_json.is_none());
    assert_eq!(state.plan_sha256, Some(digest(plan.as_bytes())));
    host.close().await.unwrap();

    let replay = persistence::replay_verify030::verify_path030(
        &f.data.join("engine.sqlite"),
        &id.system_start_id,
        &id.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{replay:?}");
}

#[tokio::test]
async fn owner_cache_rechecks_exact_capture_and_plan_bytes() {
    let f = Fixture::new(WAIT);
    let host = f.open().await.unwrap();
    let started = host.start("owner".into(), entry(), false).await.unwrap();
    let id = started.receipt.identity;
    let session = host.engine.inspect_start_session().await.unwrap();
    for sql in [
        "DROP TRIGGER engine_start030_immutable;
         UPDATE engine_start030_requests SET capture_json=json_set(capture_json,'$.privateCaptureJson','{}')",
        "DROP TRIGGER engine_flow030_capture_immutable;
         UPDATE engine_flow030_runs SET plan_json=json_set(plan_json,'$.documentJson','{}')",
    ] {
        let mut tx = host.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        session.check_owner_tx(&mut tx, &id, None).await.unwrap();
        sqlx::raw_sql(sql).execute(&mut *tx).await.unwrap();
        assert!(matches!(
            session.check_owner_tx(&mut tx, &id, None).await,
            Err(StoreError030::Authority)
        ));
        tx.rollback().await.unwrap();
    }
    let mut db = host.pool.acquire().await.unwrap();
    session.check_owner_tx(&mut db, &id, None).await.unwrap();
    drop(db);
    drop(session);
    host.shutdown(std::slice::from_ref(&id.system_start_id))
        .await
        .unwrap();
    host.close().await.unwrap();

    let reopened = f.open().await.unwrap();
    let lease = reopened.engine.start_lease().await.unwrap();
    assert!(lease.verified_capture(&id.system_start_id).is_none());
    drop(lease);
    reopened.shutdown(&[]).await.unwrap();
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn wal_admission_does_not_block_another_run() {
    let f = Fixture::new(WAIT);
    let host = f.open().await.unwrap();
    let start = |key: String| {
        let entry = entry().map(|mut entry| {
            entry.delivery_id = key.clone();
            entry
        });
        host.start(key, entry, false)
    };
    let first = start("first".into()).await.unwrap().receipt.identity;
    let first_gate = host.engine.run_admission_lock(&first.system_start_id);
    let mut second = None;
    for index in 0..4 {
        let candidate = start(format!("second-{index}"))
            .await
            .unwrap()
            .receipt
            .identity;
        if !Arc::ptr_eq(
            &first_gate,
            &host.engine.run_admission_lock(&candidate.system_start_id),
        ) {
            second = Some(candidate);
            break;
        }
    }
    let second = second.expect("fixture needs two distinct admission shards");
    let held = first_gate.lock().await;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        host.stop(EngineStopRequest {
            request_id: "stop-second".into(),
            system_start_id: second.system_start_id.clone(),
            activation_id: None,
        }),
    )
    .await
    .expect("another run waited for the first run's admission")
    .unwrap();
    let stopping: bool = sqlx::query_scalar(
        "SELECT state_json ->> '$.stopping' FROM engine_flow030_runs WHERE system_id=?",
    )
    .bind(&second.system_start_id)
    .fetch_one(&host.pool)
    .await
    .unwrap();
    assert!(stopping);

    let mut snapshot = Box::pin(host.active_runs());
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), &mut snapshot)
            .await
            .is_err()
    );
    drop(held);
    let active = snapshot.await.unwrap();
    assert!(active.contains(&first.system_start_id));
    host.shutdown(&active).await.unwrap();
    host.close().await.unwrap();
}

pub(super) async fn next_approval(pool: &SqlitePool, system: &str) -> (String, String) {
    let result = tokio::time::timeout(std::time::Duration::from_secs(8), async {
        loop {
            let request = sqlx::query_as(
                "SELECT request_id,revision FROM engine_flow030_human_requests
                 WHERE system_id=? AND resolution_json IS NULL
                   AND NOT EXISTS (SELECT 1 FROM engine_flow030_clock_events
                       WHERE system_id=? AND output_json IS NULL) ORDER BY rowid DESC LIMIT 1",
            )
            .bind(system)
            .bind(system)
            .fetch_optional(pool)
            .await
            .unwrap();
            if let Some(request) = request {
                return request;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await;
    match result {
        Ok(request) => request,
        Err(_) => {
            let last: Option<String> = sqlx::query_scalar(
                "SELECT state_json ->> '$.lastEventId' FROM engine_flow030_runs WHERE system_id=?",
            )
            .bind(system)
            .fetch_one(pool)
            .await
            .unwrap();
            panic!("flow must reach its next approval, last transition was {last:?}");
        }
    }
}

async fn approve(host: &Host, scope: &HumanScope030, request: (String, String), choice: &str) {
    host.submit_person(HumanSubmission {
        answer_id: None,
        scope: scope.clone(),
        request_id: request.0,
        expected_revision: request.1,
        answer: api::HumanAnswer030::Approval {
            choice: choice.into(),
            comment: String::new(),
        },
    })
    .await
    .unwrap();
}

pub(super) async fn await_verdict(pool: &SqlitePool, system: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(8), async {
        loop {
            let verdict: Option<String> = sqlx::query_scalar(
                "SELECT state_json ->> '$.verdict' FROM engine_flow030_runs WHERE system_id=?",
            )
            .bind(system)
            .fetch_one(pool)
            .await
            .unwrap();
            if verdict.is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("flow must end after the last approval");
}

#[test]
#[ignore = "report-only comparison on the same sequential clock workload"]
fn clock_calculation_report() {
    use crate::{
        agsdl_host_clock030::{HostClockInput030, HostClockOutput030},
        persistence::{clock_journal030, dto::EngineOwner},
    };
    for compact in [false, true] {
        let owner = EngineOwner {
            system_start_id: "run".into(),
            owner_epoch: "owner".into(),
        };
        let identity = FlowIdentity030 {
            system_start_id: "run".into(),
            flow_invocation_id: "flow".into(),
            snapshot_id: "snapshot".into(),
            epoch: "epoch".into(),
        };
        let mut segment = clock_journal030::Segment::default();
        let mut revision = 0;
        let mut state = if compact {
            clock_journal030::initial_head()
        } else {
            String::new()
        };
        let mut sample = Vec::new();
        let mut late = Vec::new();
        'works: for work in 0..520 {
            let id = format!("00000000-0000-0000-0000-{work:012}");
            for event in [
                json!({"kind":"admit","workId":id,"timeoutMs":null,"answerTimeoutMs":null}),
                json!({"kind":"tick"}),
                json!({"kind":"tick"}),
                json!({"kind":"retire","workId":id}),
            ] {
                let event_id = format!("10000000-0000-0000-0000-{revision:012}");
                let event_json = json!({"owner":owner,"eventId":event_id,"nowMs":revision.to_string(),"event":event}).to_string();
                let input = HostClockInput030 {
                    identity: identity.clone(),
                    owner: owner.clone(),
                    event_id,
                    expected_revision: revision.to_string(),
                    state_json: state,
                    options_json: r#"{"maxSliceMs":2147483647}"#.into(),
                    event_json,
                };
                let job = if compact {
                    segment.job(&input).unwrap()
                } else {
                    json!({"operation":"humanClock","input":input})
                }
                .to_string();
                let start = Instant::now();
                let raw = if compact {
                    clock_journal030::evaluate(&job)
                } else {
                    crate::calculation::route(&job)
                }
                .unwrap();
                let ms = start.elapsed().as_secs_f64() * 1000.0;
                if (98..102).contains(&work) {
                    sample.push(ms);
                }
                if (498..502).contains(&work) {
                    late.push(ms);
                }
                let response: Value = serde_json::from_str(&raw).unwrap();
                if response["kind"] == "failed" {
                    assert!(!compact);
                    assert_eq!(response["code"], "INPUT_LIMIT");
                    assert_eq!(response["pointer"], "/stateJson");
                    break 'works;
                }
                let output: HostClockOutput030 =
                    serde_json::from_str(response["resultJson"].as_str().unwrap()).unwrap();
                state = if compact {
                    segment.seal(&input, output).unwrap().0.state_json
                } else {
                    output.state_json
                };
                revision += 1;
            }
        }
        sample.sort_by(f64::total_cmp);
        late.sort_by(f64::total_cmp);
        assert_eq!(revision == 520 * 4, compact);
        println!("compact={compact} evaluation_at_work_100={:.2}ms evaluation_at_work_500={:?}ms fully_retired_works={} transitions={revision}",
            sample[sample.len()/2], late.get(late.len()/2), revision/4);
    }
}

#[tokio::test]
#[ignore = "file-backed benchmark with 520 real approval works in one invocation"]
async fn long_clock_report() {
    use crate::persistence::clock_journal030;
    let mut doc: Value = serde_json::from_str(WAIT).unwrap();
    doc["contract"] = json!("agsdl-0.4.0");
    doc["flow"]["steps"]["wait"]["maxVisits"] = json!(520);
    doc["flow"]["steps"]["wait"]["next"]["yes"] = json!("wait");
    let f = Fixture::new(&doc.to_string());
    let host = f.open().await.unwrap();
    let started = host
        .start("long-clock".into(), entry(), false)
        .await
        .unwrap();
    let id = started.receipt.identity;
    let scope = HumanScope030 {
        system_start_id: id.system_start_id.clone(),
        source: started.capture.source,
    };
    let start = Instant::now();
    let mut request = next_approval(&host.pool, &id.system_start_id).await;
    let mut late = Vec::new();
    for work in 1..520 {
        let cycle = Instant::now();
        approve(&host, &scope, request, "yes").await;
        request = next_approval(&host.pool, &id.system_start_id).await;
        if work >= 500 {
            late.push(cycle.elapsed().as_secs_f64() * 1_000.0);
        }
    }
    approve(&host, &scope, request, "no").await;
    await_verdict(&host.pool, &id.system_start_id).await;
    let elapsed = start.elapsed().as_secs_f64();
    late.sort_by(f64::total_cmp);
    assert_eq!(host.humans(scope, None).await.unwrap().total, "520");
    let (revision, head): (String, String) =
        sqlx::query_as("SELECT revision,state_json FROM engine_flow030_clock WHERE system_id=?")
            .bind(&id.system_start_id)
            .fetch_one(&host.pool)
            .await
            .unwrap();
    let last: String = sqlx::query_scalar(
        "SELECT ticket_json FROM engine_flow030_clock_events WHERE system_id=? AND output_json IS NOT NULL
         ORDER BY rowid DESC LIMIT 1",
    ).bind(&id.system_start_id).fetch_one(&host.pool).await.unwrap();
    let mut head_ticket: crate::agsdl_host_clock030::HostClockInput030 =
        serde_json::from_str(&last).unwrap();
    head_ticket.expected_revision = revision.clone();
    head_ticket.state_json = head;
    host.shutdown(&[]).await.unwrap();
    host.close().await.unwrap();
    let path = f.data.join("engine.sqlite");
    let reopen = median_ms(|| async {
        let pool = crate::sqlite::open_file(&path).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let segment = clock_journal030::load_segment_tx(&mut tx, &head_ticket)
            .await
            .unwrap();
        // Include restoring the checkpoint and reducing the bounded tail.
        let mut tick = head_ticket.clone();
        let mut event: Value = serde_json::from_str(&tick.event_json).unwrap();
        tick.event_id = "probe:tick".into();
        event["eventId"] = json!(&tick.event_id);
        event["event"] = json!({"kind":"tick"});
        tick.event_json = event.to_string();
        let job = segment.job(&tick).unwrap();
        let restored: Value =
            serde_json::from_str(&clock_journal030::evaluate(&job.to_string()).unwrap()).unwrap();
        assert_eq!(restored["kind"], "ready");
        tx.commit().await.unwrap();
        pool.close().await;
    })
    .await;
    let start = Instant::now();
    let replay = persistence::replay_verify030::verify_path030(
        &path,
        &id.system_start_id,
        &id.flow_invocation_id,
    )
    .await;
    assert!(replay.ok, "{replay:?}");
    println!("520 approval works: clock_events={revision} total={elapsed:.2}s late_cycle={:.2}ms reopen_and_reduce={reopen:.2}ms forensic_replay={:.2}s",
        late[late.len()/2], start.elapsed().as_secs_f64());
    let pool = crate::sqlite::open_file(&path).await.unwrap();
    sqlx::query(
        "UPDATE engine_flow030_clock_checkpoints_v1
                 SET checkpoint_json=json_set(checkpoint_json,'$.retired',json('[[]]'))",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let divergent = persistence::replay_verify030::verify_path030(
        &path,
        &id.system_start_id,
        &id.flow_invocation_id,
    )
    .await;
    assert!(!divergent.ok);
    assert_eq!(divergent.divergence.unwrap().field, "human.readback");
}
