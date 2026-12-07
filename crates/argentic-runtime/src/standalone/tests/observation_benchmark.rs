use super::*;
use crate::{
    api::RuntimeProjectionQuery030,
    persistence::{
        flow030::{EventRecord030, FlowEvent030, FlowEventKind030, FlowState030},
        flow_store030::{self, Apply030},
        public030::HumanScope030,
    },
};
use std::{future::Future, time::Instant};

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
        SELECT system_id,'{}',system_id,invocation_id,snapshot_id,epoch,
        json_set(?,'$.identity',json_object('systemStartId',system_id,'flowInvocationId',invocation_id,'snapshotId',snapshot_id,'epoch',epoch)),
        json_object('identity',json_object('systemStartId',system_id,'flowInvocationId',invocation_id,'snapshotId',snapshot_id,'epoch',epoch),'enter',null)
        FROM engine_flow030_runs WHERE system_id LIKE 'run-%'")
        .bind(serde_json::to_string(capture).unwrap()).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
}

async fn seed_humans(pool: &SqlitePool, system: &str, invocation: &str, count: i64) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO engine_flow030_clock(system_id,invocation_id,owner_epoch,generation,observed_ms) VALUES(?,?,'owner','generation','1')")
        .bind(system).bind(invocation).execute(&mut *tx).await.unwrap();
    sqlx::query("WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i+1 < ?)
        INSERT INTO engine_flow030_human_requests(system_id,invocation_id,request_id,kind,work_ids_json,payload_json,opened_ms,deadline_json)
        SELECT ?,?,printf('human-%04d',i),'approval','[]',?,'0','{\"openedAtMs\":\"0\",\"timeoutMs\":86400000}' FROM n")
        .bind(count).bind(system).bind(invocation)
        .bind(json!({"title":"Continue?","message":{"text":"a".repeat(2048)},"choices":["yes","no"]}).to_string())
        .execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO engine_flow030_human_submissions
        SELECT system_id,invocation_id,request_id || ':first',request_id,'1','person','{\"choice\":\"no\"}',0
        FROM engine_flow030_human_requests WHERE system_id=? AND invocation_id=?")
        .bind(system).bind(invocation).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO engine_flow030_human_submissions
        SELECT system_id,invocation_id,request_id || ':last',request_id,'2','person','{\"choice\":\"yes\"}',NULL
        FROM engine_flow030_human_requests WHERE system_id=? AND invocation_id=?")
        .bind(system).bind(invocation).execute(&mut *tx).await.unwrap();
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

async fn append_ms(pool: &SqlitePool, state: &FlowState030) -> f64 {
    let event = FlowEvent030 {
        identity: state.identity.clone(),
        event_id: "benchmark:stop".into(),
        expected_revision: state.revision.clone(),
        kind: FlowEventKind030::Stop,
    };
    let start = Instant::now();
    let mut tx = pool.begin().await.unwrap();
    assert!(matches!(
        flow_store030::apply_tx(&mut tx, &ReportAuthority, &event)
            .await
            .unwrap(),
        Apply030::Applied(_)
    ));
    tx.commit().await.unwrap();
    start.elapsed().as_secs_f64() * 1_000.0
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
    assert_eq!(second.runs[0]["requestId"], "run-0100");
    assert_eq!(second.runs[1]["requestId"], "seed");
    let runs = [first.runs, second.runs]
        .concat()
        .into_iter()
        .map(|mut run| {
            run.as_object_mut().unwrap().remove("requestId");
            run
        })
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
    assert_eq!(request.id, "human-0064");
    let facts: Value = serde_json::from_str(request.flow_json.as_deref().unwrap()).unwrap();
    assert_eq!(facts["state"]["receiptId"], "human-0064:last");
    assert_eq!(facts["state"]["answer"]["answer"]["choice"], "yes");
    assert!(second.next_page.is_none());

    sqlx::query("UPDATE engine_flow030_human_submissions SET accepted=1 WHERE request_id='human-0064' AND received_ms='2'")
        .execute(&host.pool).await.unwrap();
    assert_eq!(
        host.humans(scope, Some(next)).await.unwrap_err().code,
        "CONFLICT"
    );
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
            kind,work_json,admitted_ms,timeout_json,snapshot_json
        ) VALUES('run-0000','flow','work','work-start','owner','generation','agent','{}','0','1e3',
            '{"elapsedMachineMs":"250","openHumanRequests":["question"]}');
        INSERT INTO engine_flow030_human_requests(
            system_id,invocation_id,request_id,kind,work_ids_json,payload_json,opened_ms,deadline_json,
            revision,resolution_json,delivery
        ) VALUES('run-0000','flow','question','question','["work"]',
            '{"question":"Which file?","expectedResponse":"A file name","schema":{"type":"string"}}',
            '0','{"openedAtMs":"0","timeoutMs":1000}','2','{"resolvedAtMs":"1"}','acknowledged');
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
        "scope":scope, "id":"human-0063", "revision":"0", "workIds":[], "occurrences":[],
        "content":{"kind":"flowChoice","title":"Continue?","description":"",
            "messageJson":json!({"text":"a".repeat(2048)}).to_string(),"choices":["yes","no"]},
        "state":{"kind":"submitted","receiptId":"human-0063:last","answer":{
            "answer":{"choice":"yes"},"origin":"person","receivedAtMs":"2"}},
        "clock":{"kind":"available","value":{"openedAtMs":"0","observedAtMs":"1",
            "timeoutMs":86400000,"works":[]}},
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
    seed_humans(
        &host.pool,
        &identity.system_start_id,
        &identity.flow_invocation_id,
        1_024,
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
    let short_ms = append_ms(&host.pool, &short).await;
    let encode_ms = median_ms(|| async { serde_json::to_string(&long).unwrap() }).await;
    let long_ms = append_ms(&host.pool, &long).await;
    println!("host observation report (ms, seven samples per read, one commit per append, {} bytes of long state)", long_json.len());
    println!("ready={ready:.2} runs_page={runs:.2} runs_legacy={legacy_runs:.2} inspect={inspect:.2} humans={humans:.2} append_short={short_ms:.2} append_long={long_ms:.2} encode_long={encode_ms:.2}");
    host.close().await.unwrap();
}
