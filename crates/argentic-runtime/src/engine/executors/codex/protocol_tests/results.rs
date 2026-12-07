use super::super::context::{
    additional_context030, append_resources, mission_text030, result_instructions030,
};
use crate::persistence::work_dto030::ProtocolDecision030;
use serde_json::{json, Value};
use std::collections::BTreeMap;
#[cfg(feature = "editor-parity")]
use std::process::Stdio;

pub(super) fn test_contract(choices: Value, corrections: u32) -> String {
    json!({"version":"macro-agsdl-agent-work/030",
            "agentJson":json!({"results":{"summary":{"required":true,"mediaType":"text/plain"}},"maxCorrections":corrections}).to_string(),
            "choices":choices,"instructionsByChoice":{},"defaultInstructions":"none",
            "maxCorrections":corrections.to_string(),"completionCheck":null,"timeoutMs":null,"answerTimeoutMs":null,"planFirst":null}).to_string()
}

/// Exercise the production controller and exact value-schema validator.
/// Replaying these short event lists also verifies correction accounting.
#[cfg(feature = "editor-parity")]
async fn controller_oracle(contract: String, events: Vec<Value>) -> ProtocolDecision030 {
    use tokio::io::AsyncWriteExt;
    let script = r#"
import {AgentWorkController030} from './src/services/agsdlExecution/agentWorkController030';
import {evaluateWorkJournal030} from './src/services/agsdlExecution/hostWorkJournal030';
import {connectValueSchemaValidator030} from './src/services/agsdlExecution/valueSchemaPort030';
import {NumberToken,parse} from './src/vendor/agsdl/v0.3/json.mjs';
import {validate} from './src/vendor/agsdl/v0.3/valueschema.mjs';
const j=JSON.parse(await Bun.stdin.text());
const owner={systemStartId:'test',activationId:'work',agentInstanceId:'instance',ownerEpoch:'epoch'};
const createController=()=>new AgentWorkController030(owner,JSON.parse(j.contract),connectValueSchemaValidator030({NumberToken,parse,validate}),{checkTimeoutMs:'1000',maxCheckOutputBytes:4096,enforcedPlanLock:false});
let result={stateJson:'{"format":"macro-agsdl-work-journal/1","events":[]}',receiptJson:''};
for(const [i,event] of j.events.entries()) result=evaluateWorkJournal030(result.stateJson,String(i),JSON.stringify({owner,eventId:'test:'+i,event}),createController);
process.stdout.write(JSON.stringify({...result,check:null}));
"#;
    let mut child = crate::process::background_tokio_command("bun")
        .args(["-e", script])
        .current_dir(
            std::env::var_os("ARGENTIC_EDITOR_ROOT")
                .expect("editor-parity requires ARGENTIC_EDITOR_ROOT"),
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(&json!({"contract":contract,"events":events})).unwrap())
        .await
        .unwrap();
    let output = child.wait_with_output().await.unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

pub(super) async fn controller_receipt(
    contract: String,
    events: Vec<Value>,
) -> ProtocolDecision030 {
    controller_receipt_with(contract, events, Oracle::Compare).await
}
/// Whether a controller fixture is compared with the editor oracle.
#[derive(PartialEq)]
enum Oracle {
    Compare,
    /// The Rust controller intentionally differs from the editor oracle,
    /// which predates the bound under test.
    Diverges,
}
async fn controller_receipt_with(
    contract: String,
    events: Vec<Value>,
    oracle: Oracle,
) -> ProtocolDecision030 {
    let owner = json!({"systemStartId":"test","activationId":"work","agentInstanceId":"instance","ownerEpoch":"epoch"});
    let context = json!({"owner":{"systemStartId":"test","ownerEpoch":"epoch"},"work":{"systemStartId":"test","flowInvocationId":"flow","activationId":"work","step":null,"agentInstanceId":"instance"},"permissionsJson":"{}","scopeJson":"{}","registryVersion":"fixture"});
    let mut state = json!({"format":"macro-agsdl-work-journal/1","events":[]}).to_string();
    let mut receipt = None;
    for (i, event) in events.iter().enumerate() {
        let id = format!("test:{}", i);
        let raw = crate::calculation::work(&json!({"context":context,"eventId":id,"expectedRevision":i.to_string(),"contractJson":contract,"stateJson":state,"eventJson":json!({"owner":owner,"eventId":id,"event":event}).to_string(),"optionsJson":json!({"checkTimeoutMs":"1000","maxCheckOutputBytes":4096,"enforcedPlanLock":false}).to_string()}).to_string()).unwrap();
        let output: Value = serde_json::from_str(&raw).unwrap();
        state = output["stateJson"].as_str().unwrap().to_owned();
        let receipt_json = output["receiptJson"].as_str().unwrap().to_owned();
        let check = crate::agsdl_host_work::reserved_check030(
            &serde_json::from_value(context.clone()).unwrap(),
            &receipt_json,
        )
        .unwrap();
        receipt = Some(ProtocolDecision030 {
            state_json: state.clone(),
            receipt_json,
            check,
        });
    }
    let actual = receipt.expect("fixture event");
    #[cfg(feature = "editor-parity")]
    if oracle == Oracle::Compare {
        let oracle = controller_oracle(contract, events).await;
        assert_eq!(actual.state_json, oracle.state_json);
        assert_eq!(actual.receipt_json, oracle.receipt_json);
    }
    #[cfg(not(feature = "editor-parity"))]
    let _ = oracle;
    actual
}
#[tokio::test]
async fn public_result_guidance_and_validation_reject_internal_contract() {
    let contract = test_contract(json!(["approve", "revise"]), 2);
    let guidance = result_instructions030(&contract).unwrap();
    assert!(
        guidance.contains("summary")
            && guidance.contains("approve")
            && guidance.contains("text/plain")
    );
    assert!(!guidance.contains("macro-agsdl-agent-work") && !guidance.contains("agentJson"));
    let receipt = controller_receipt(contract.clone(), vec![
            json!({"kind":"submit","callId":"invalid","argumentsJson":contract}),
            json!({"kind":"submit","callId":"valid","argumentsJson":"{\"results\":{\"summary\":\"Done\"},\"choice\":\"approve\"}"}),
        ]).await;
    let journal: Value = serde_json::from_str(&receipt.state_json).unwrap();
    let decisions: Vec<Value> = journal["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            serde_json::from_str::<Value>(entry["receiptJson"].as_str().unwrap()).unwrap()
                ["decision"]
                .clone()
        })
        .collect();
    assert_eq!(decisions[0]["kind"], "correction");
    assert_eq!(decisions[0]["category"], "submission");
    assert_eq!(decisions[1]["kind"], "accepted");
}

/// A result nested too deeply to be delivered is a submission correction
/// for the model. It used to be accepted, then refused when the output
/// was verified, reduced or routed, which interrupted the run. The editor
/// oracle predates this bound, so only its comparison is skipped.
#[tokio::test]
async fn result_too_deep_to_deliver_is_a_submission_correction() {
    let contract = json!({"version":"macro-agsdl-agent-work/030",
            "agentJson":json!({"results":{"data":{"required":true,"mediaType":"application/json"}},"maxCorrections":2}).to_string(),
            "choices":null,"instructionsByChoice":{},"defaultInstructions":"none",
            "maxCorrections":"2","completionCheck":null,"timeoutMs":null,"answerTimeoutMs":null,"planFirst":null}).to_string();
    let submit = |id: &str, depth: usize| {
        let value = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        json!({"kind":"submit","callId":id,"argumentsJson":format!(r#"{{"results":{{"data":{value}}}}}"#)})
    };
    let deepest = argentic_core::MAX_WORK_OUTPUT_DEPTH - 2;
    let receipt = controller_receipt_with(
        contract,
        vec![submit("deep", 124), submit("fits", deepest)],
        Oracle::Diverges,
    )
    .await;
    let journal: Value = serde_json::from_str(&receipt.state_json).unwrap();
    let decisions: Vec<Value> = journal["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            serde_json::from_str::<Value>(entry["receiptJson"].as_str().unwrap()).unwrap()
                ["decision"]
                .clone()
        })
        .collect();
    assert_eq!(decisions[0]["kind"], "correction", "{}", decisions[0]);
    assert_eq!(decisions[0]["category"], "submission");
    assert!(
        decisions[0].to_string().contains("DEPTH"),
        "{}",
        decisions[0]
    );
    assert_eq!(decisions[1]["kind"], "accepted", "{}", decisions[1]);
}

#[test]
fn resource_only_message_does_not_reuse_the_initial_prompt() {
    let input = json!({"prompt":"Initial mission"});
    let message = json!({"resources":{"text":{"value":"Previous result"}}});
    let document = json!({});
    let mission = mission_text030(&message, &json!({}), &input, &document).unwrap();
    assert!(mission.contains("provided context"));
    assert!(!mission.contains("Initial mission"));
    let mut resources = BTreeMap::new();
    append_resources(&mut resources, &message["resources"], &document, "message").unwrap();
    assert_eq!(
        additional_context030(&resources)["resource_0"]["kind"],
        "untrusted"
    );
    assert_eq!(
        mission_text030(&Value::Null, &json!({}), &input, &document).unwrap(),
        "Initial mission"
    );
}
