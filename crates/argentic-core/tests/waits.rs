//! Compiler, authenticated wait admission and deterministic replay.
use argentic_core::{calculation, flow::*};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const DOCUMENT: &str = r#"{
    "contract":"agsdl-0.7.0","id":"delay","agents":{},
    "flow":{"entry":"ask","steps":{
        "ask":{"type":"approval","next":{"go":"delay"}},
        "delay":{"type":"wait","durationMs":1e1,"next":"again"},
        "again":{"type":"wait","durationMs":9007199254740991,"next":[]}
    }}
}"#;

fn compile(support: Option<&str>) -> Value {
    compile_with(DOCUMENT, &json!({}), support)
}

fn compile_with(document: &str, message: &Value, support: Option<&str>) -> Value {
    let source = json!({
        "owner":{"projectId":"project","planId":"test","branch":"main"},
        "revision":"1","sourceSha256":format!("{:x}", Sha256::digest(document.as_bytes())),
    });
    let mut host = vec![
        json!({"name":"approval","support":"native","evidenceJson":"{\"fixture\":true}"}),
        json!({"name":"call.mcp","support":"native","evidenceJson":"{\"fixture\":true}"}),
    ];
    if let Some(support) = support {
        host.push(json!({"name":"wait","support":support,"evidenceJson":"{\"durable\":true}"}));
    }
    let registry = json!({"format":"macro-agsdl-registry/030","version":"test","modules":[],
        "harnesses":[],"agents":[],"hostCapabilities":host,"startEntry":{"messageJson":message.to_string()}});
    let report = calculation::compile(document, &source.to_string(), &registry.to_string(), |s| {
        Ok(s.into())
    })
    .unwrap();
    serde_json::from_str(&report).unwrap()
}

fn event(state: &FlowState030, kind: FlowEventKind030) -> FlowEvent030 {
    FlowEvent030 {
        identity: state.identity.clone(),
        event_id: format!("event-{}", state.revision),
        expected_revision: state.revision.clone(),
        kind,
    }
}

fn prepared(plan: &FlowPlan030, state: &FlowState030) -> FlowEvent030 {
    let reference = &state
        .preparations
        .iter()
        .find(|p| p.status == "pending")
        .unwrap()
        .reference;
    let route = plan
        .routes
        .iter()
        .find(|r| {
            r.source == reference.route.source
                && r.kind == reference.route.kind
                && r.key == reference.route.key
        })
        .unwrap();
    let receipt = format!("receipt-{}", state.revision);
    let batch = PreparedBatch030 {
        target_ordinal: 0,
        target: route.targets[0].clone(),
        items: vec![PreparedItem030 {
            message_json: None,
            item_json: None,
            occurrence: DeliveryOccurrence030 {
                native_receipt_id: receipt.clone(),
                target_ordinal: 0,
                item_index: "0".into(),
            },
        }],
    };
    event(
        state,
        FlowEventKind030::Prepared {
            reference: reference.clone(),
            native_receipt_id: receipt,
            result: PreparedResult030::Ready {
                batches: vec![batch],
            },
        },
    )
}

fn selected() -> (FlowPlan030, FlowState030) {
    selected_with(DOCUMENT, &json!({}))
}

fn selected_with(document: &str, message: &Value) -> (FlowPlan030, FlowState030) {
    let report = compile_with(document, message, Some("native"));
    let plan: FlowPlan030 = serde_json::from_str(
        report["compiledPlanJson"]
            .as_str()
            .unwrap_or_else(|| panic!("{report}")),
    )
    .unwrap();
    let initial = FlowState030::new(FlowIdentity030 {
        system_start_id: "system".into(),
        flow_invocation_id: "flow".into(),
        snapshot_id: "snapshot".into(),
        epoch: "epoch".into(),
    });
    let enter = event(
        &initial,
        FlowEventKind030::Enter {
            message_json: message.to_string(),
        },
    );
    let start = reduce(&plan, &initial, &enter).unwrap();
    let FlowEffectKind030::Start { work, .. } = &start.effects[0].kind else {
        panic!()
    };
    let done = event(
        &start.state,
        FlowEventKind030::WorkResult {
            work: work.clone(),
            result: WorkResult030::Completed {
                output_json: json!({"choice":"go","message":message,"comment":"approved"})
                    .to_string(),
                route_key: Some("go".into()),
            },
            physical: Some(PhysicalEvidence030 {
                native_receipt_id: "approved".into(),
                descendants_joined: true,
            }),
        },
    );
    let selected = reduce_at(&plan, &start.state, &done, 30).unwrap();
    assert!(selected.receipt.wait_started_at_ms.is_none());
    assert!(!serde_json::to_string(&selected.state)
        .unwrap()
        .contains("\"waitStartedAtMs\""));
    (plan, selected.state)
}

fn wake(state: &FlowState030, id: &str, now_ms: u64) -> FlowEvent030 {
    event(
        state,
        FlowEventKind030::Wake {
            activation_id: id.into(),
            now_ms,
        },
    )
}

#[test]
fn host_must_qualify_durable_waits_natively() {
    for support in [None, Some("approximate")] {
        let report = compile(support);
        assert_eq!(report["static"]["valid"], true, "{report}");
        assert_eq!(report["runtime"]["supported"], false);
        assert_eq!(
            report["runtime"]["diagnostics"][0]["code"], "HOST_CAPABILITY",
            "{report}"
        );
        assert!(report["plan"].is_null());
    }
}

#[test]
fn admission_is_durable_and_forwarding_preserves_the_original_producer() {
    let (plan, selected) = selected();
    let admission = prepared(&plan, &selected);
    assert!(matches!(
        reduce(&plan, &selected, &admission),
        Err(FlowInputError030::InvalidEvent(_))
    ));
    assert!(matches!(
        reduce_at(&plan, &selected, &admission, u64::MAX),
        Err(FlowInputError030::InvalidEvent(_))
    ));
    let admitted = reduce_owned_at(&plan, selected.clone(), &admission, 100).unwrap();
    assert_eq!(admitted.receipt.wait_started_at_ms, Some(100));
    assert!(admitted.effects.is_empty());
    assert_eq!(
        admitted,
        reduce_at(
            &plan,
            &selected,
            &admission,
            admitted.receipt.wait_started_at_ms.unwrap()
        )
        .unwrap()
    );
    let restored: FlowState030 =
        serde_json::from_str(&serde_json::to_string(&admitted.state).unwrap()).unwrap();
    assert_eq!(
        reduce_at(&plan, &restored, &admission, 999).unwrap().state,
        restored
    );
    let (id, wait) = restored.waits.first_key_value().unwrap();
    assert_eq!(
        wait,
        &Wait030 {
            started_at_ms: 100,
            deadline_ms: 110
        }
    );
    assert_eq!(
        reduce(&plan, &restored, &wake(&restored, id, 109)),
        Err(FlowInputError030::StaleReference)
    );
    let due = wake(&restored, id, 110);
    let mut corrupted = restored.clone();
    corrupted.waits.get_mut(id).unwrap().deadline_ms -= 1;
    assert!(matches!(
        reduce(&plan, &corrupted, &due),
        Err(FlowInputError030::InvalidState(_))
    ));
    let forwarded = reduce(&plan, &restored, &due).unwrap();
    let FlowEffectKind030::PrepareRoute {
        reference,
        producer,
    } = &forwarded.effects[0].kind
    else {
        panic!()
    };
    assert_eq!(reference.route.source, ["delay"]);
    assert_eq!(producer, &selected.preparations[0].producer);
    assert!(forwarded.state.waits.is_empty());
    assert!(reduce(&plan, &forwarded.state, &due)
        .unwrap()
        .effects
        .is_empty());
    assert_eq!(
        reduce(&plan, &forwarded.state, &wake(&forwarded.state, id, 200)),
        Err(FlowInputError030::StaleReference)
    );
    let again = reduce_at(
        &plan,
        &forwarded.state,
        &prepared(&plan, &forwarded.state),
        200,
    )
    .unwrap()
    .state;
    let (second, wait) = again.waits.first_key_value().unwrap();
    assert_ne!(id, second);
    assert_eq!(wait.deadline_ms, 9_007_199_254_741_191);
    let ended = reduce(&plan, &again, &wake(&again, second, wait.deadline_ms)).unwrap();
    assert_eq!(ended.state.verdict.as_deref(), Some("succeeded"));
    assert!(ended.state.waits.is_empty());
}

#[test]
fn pause_keeps_the_deadline_and_stop_withdraws_it_without_physical_work() {
    let (plan, selected) = selected();
    let state = reduce_at(&plan, &selected, &prepared(&plan, &selected), 100)
        .unwrap()
        .state;
    let id = state.waits.keys().next().unwrap();
    let pause = event(
        &state,
        FlowEventKind030::Operator(OperatorEvent030::Pause {
            activation_ids: vec![],
        }),
    );
    let held = reduce(&plan, &state, &pause).unwrap().state;
    assert_eq!(
        reduce(&plan, &held, &wake(&held, id, 110)),
        Err(FlowInputError030::StaleReference)
    );
    let resume = event(
        &held,
        FlowEventKind030::Operator(OperatorEvent030::ResumeRun),
    );
    let resumed = reduce_at(&plan, &held, &resume, 1_000).unwrap().state;
    assert_eq!(state.waits, resumed.waits);
    let stop = event(&resumed, FlowEventKind030::Stop);
    let stopped = reduce(&plan, &resumed, &stop).unwrap();
    assert_eq!(stopped.state.verdict.as_deref(), Some("cancelled"));
    assert!(stopped.state.waits.is_empty());
    assert_eq!(stopped.effects.len(), 1);
    assert!(matches!(
        stopped.effects[0].kind,
        FlowEffectKind030::RunEnded { .. }
    ));
    assert_eq!(
        reduce(&plan, &stopped.state, &wake(&stopped.state, id, 1_000)),
        Err(FlowInputError030::StaleReference)
    );
}

fn calculation_result(input: Value) -> Value {
    let report: Value =
        serde_json::from_str(&calculation::route(&input.to_string(), |s| Ok(s.into())).unwrap())
            .unwrap();
    assert_eq!(report["kind"], "ready", "{report}");
    serde_json::from_str(report["resultJson"].as_str().unwrap()).unwrap()
}

fn approved_delivery(target: Value, recipient: Value) -> (FlowPlan030, FlowState030, Value) {
    let mut document: Value = serde_json::from_str(DOCUMENT).unwrap();
    document["mcpServers"] = json!({"m":{"url":"https://m.example/tools"}});
    document["flow"]["input"] = json!({
        "type":"object", "properties":{"city":{"type":"string"}}, "required":["city"]
    });
    document["flow"]["steps"]["delay"]["next"] = target;
    document["flow"]["steps"]["again"] = recipient;
    let message = json!({"prompt":"Confirm publication","resources":{
        "input":{"mediaType":"application/json","value":{"city":"Lyon"}},
        "guide":{"value":{"value":{"city":"Lille"},"list":[{"value":1},{"value":2}]}},
        "notes":{"mediaType":"text/plain","value":"approved text"}
    }});
    let (plan, state) = selected_with(&document.to_string(), &message);
    let admitted = reduce_at(&plan, &state, &prepared(&plan, &state), 100).unwrap();
    let (id, wait) = admitted.state.waits.first_key_value().unwrap();
    let delivery = reduce(
        &plan,
        &admitted.state,
        &wake(&admitted.state, id, wait.deadline_ms),
    )
    .unwrap();
    let FlowEffectKind030::PrepareRoute {
        reference,
        producer,
    } = &delivery.effects[0].kind
    else {
        panic!("wait must forward the approval")
    };
    let source = json!({
        "terminalId":producer.activation_id, "producerStep":producer.step, "kind":producer.kind,
        "outputJson":producer.output_json, "provenance":{"instructions":[], "prompt":{"kind":"host"}}
    });
    let result = calculation_result(json!({
        "planJson":serde_json::to_string(&plan).unwrap(), "source":source,
        "reference":reference, "producer":producer, "nativeReceiptId":"published",
        "contentReceipts":{"format":"macro-agsdl-route-content/1","occurrences":[]}
    }));
    assert_eq!(result["kind"], "ready", "{result}");
    for proof in result["provenance"].as_array().unwrap() {
        assert_eq!(proof["source"], source);
        assert_eq!(proof["producer"], json!(producer));
        assert_eq!(proof["producer"]["messageJson"], message.to_string());
    }
    (plan, delivery.state, result)
}

#[test]
fn approved_values_are_selected_once_for_each_and_from() {
    let target = json!({"step":"again","each":["message","resources","guide","list"],
    "message":{"resources":{
        "city":{"from":["message","resources","input","city"]},
        "other":{"from":["message","resources","guide","value","city"]},
        "notes":{"from":["message","resources","notes"]},
        "number":{"from":["item","value"]}
    }}});
    let (_, _, ready) = approved_delivery(target, json!({"type":"approval","next":{"yes":[]}}));
    let items = ready["batches"][0]["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    for (index, item) in items.iter().enumerate() {
        let message: Value = serde_json::from_str(item["messageJson"].as_str().unwrap()).unwrap();
        assert_eq!(
            message,
            json!({"resources":{
            "city":{"value":"Lyon"}, "other":{"value":"Lille"},
            "notes":{"value":"approved text"}, "number":{"value":index + 1}
        },"item":{"value":index + 1}})
        );
    }
}

#[test]
fn default_approval_delivery_keeps_content_sources_and_prompt_authority() {
    let (_, _, ready) =
        approved_delivery(json!("again"), json!({"type":"approval","next":{"yes":[]}}));
    let proof = &ready["provenance"][0];
    let mut expected: Value =
        serde_json::from_str(proof["producer"]["messageJson"].as_str().unwrap()).unwrap();
    expected["comments"] = json!([{"step":"ask","comment":"approved"}]);
    let message: Value = serde_json::from_str(
        ready["batches"][0]["items"][0]["messageJson"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(message, expected);
    assert_eq!(proof["prompt"], json!({"kind":"host"}));
}

#[test]
fn approved_values_feed_mcp_paths_without_rewriting_the_replay_witness() {
    let call = json!({"type":"call","mcp":{"server":"m","tool":"publish"},"arguments":{
        "place":{"path":["message","resources","input"]},
        "city":{"path":["message","resources","guide","value","city"]},
        "notes":{"path":["message","resources","notes"]}
    }});
    let (plan, state, ready) = approved_delivery(json!("again"), call.clone());
    let reference = state
        .preparations
        .iter()
        .find(|p| p.status == "pending")
        .unwrap()
        .reference
        .clone();
    let prepared = event(
        &state,
        FlowEventKind030::Prepared {
            reference,
            native_receipt_id: "published".into(),
            result: PreparedResult030::Ready {
                batches: serde_json::from_value(ready["batches"].clone()).unwrap(),
            },
        },
    );
    let started = reduce(&plan, &state, &prepared).unwrap();
    let restored = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    assert_eq!(reduce(&plan, &restored, &prepared).unwrap(), started);
    let FlowEffectKind030::Start {
        input_json, sender, ..
    } = &started.effects[0].kind
    else {
        panic!("expected MCP call")
    };
    assert_eq!(json!(sender), ready["provenance"][0]["producer"]);
    let result = calculation_result(json!({"operation":"prepare","stepJson":call.to_string(),
        "source":{"kind":"entry","outputJson":input_json}
    }));
    assert_eq!(result["kind"], "prepared", "{result}");
    let arguments: Value =
        serde_json::from_str(result["prepared"]["argumentsJson"].as_str().unwrap()).unwrap();
    assert_eq!(
        arguments,
        json!({"place":{"city":"Lyon"},"city":"Lille","notes":"approved text"})
    );
}
