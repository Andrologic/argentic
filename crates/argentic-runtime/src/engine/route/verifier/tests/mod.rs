//! Exact wire tokens are required for 030 source and terminal attestations.
use super::*;

#[test]
fn route_reverification_retains_literal_private_keys_and_number_tokens() {
    let results = r#"{"$serde_json::private::RawValue":[{"nested":{"$serde_json::private::RawValue":1e9999}}],"n":1.2300}"#;
    let receipt = json!({
        "text":"a \"quote\"", "resultsJson":format!(" {results}\n"),
        "choice":"approve", "instructions":["next"]
    });
    assert_eq!(
        accepted_output_json(&receipt).unwrap(),
        format!(
            r#"{{"text":"a \"quote\"","results":{results},"choice":"approve","instructions":["next"]}}"#
        )
    );
}

#[test]
fn exact_comparison_preserves_numeric_lexemes() {
    assert!(exact(
        r#"{"results":[1e0,9007199254740993]}"#,
        r#"{"results":[1e0,9007199254740993]}"#
    )
    .unwrap());
    assert!(!exact(r#"{"results":[1]}"#, r#"{"results":[1.0]}"#).unwrap());
    assert!(!exact(r#"{"results":[1]}"#, r#"{"results":[1e0]}"#).unwrap());
}

#[test]
fn failure_output_preserves_opaque_details_and_checks_the_envelope() {
    let error = r#"{"code":"OPERAND","message":"Missing property","details":[{"$serde_json::private::RawValue":1e9999}]}"#;
    let output = format!(r#"{{"error":{error}}}"#);
    assert_eq!(failure_output(&output).unwrap(), error);
    assert!(failure_output(r#"{"error":{},"other":true}"#).is_err());
}

#[test]
fn accepted_results_keep_exponent_and_large_integer_tokens() {
    let output = json!({"text":"ok", "resultsJson":"{\"x\":1e0,\"n\":9007199254740993}"});
    let encoded = accepted_output_json(&output).unwrap();
    assert!(exact(
        &encoded,
        r#"{"text":"ok","results":{"x":1e0,"n":9007199254740993}}"#
    )
    .unwrap());
    assert!(!exact(
        &encoded,
        r#"{"text":"ok","results":{"x":1.0,"n":9007199254740993}}"#
    )
    .unwrap());
    assert!(!exact(
        &encoded,
        r#"{"text":"ok","results":{"x":1,"n":9007199254740993}}"#
    )
    .unwrap());
}

#[test]
fn native_content_compares_inline_and_expanded_ref_before_number_decoding() {
    let identity = json!({"captureId":"capture","sourceDigest":"source","agent":"worker","policyDigest":"policy"});
    let opaque = r#"{"$serde_json::private::RawValue":1e0}"#;
    let entry = format!(r#"{{"value":{opaque}}}"#);
    let make = |source: &str, transported: &str| {
        let native: ResolvedContentReceipt = serde_json::from_value(json!({
            "payload":{"kind":"json","json":opaque},
            "provenance":{"captureId":"capture","sourceDigest":"source","agent":"worker","usage":"prompt",
                "pointer":"/message/prompt/0","sourceJsonDigest":sha(source.as_bytes()),"requestedUri":null,
                "finalUri":null,"fileParentIdentity":null,"declaredMediaType":null,"observedMediaType":null,
                "mediaType":"application/json","sizeBytes":opaque.len().to_string(),"sha256":sha(opaque.as_bytes()),"policyDigest":"policy"}
        })).unwrap();
        let receipt = json!({"sourceJson":transported,"payload":native.payload.clone(),
            "provenance":{"captureId":"capture","sourceDigest":"source","agent":"worker","usage":"prompt",
                "pointer":"/message/prompt/0","requestedUri":null,"mediaType":"application/json",
                "sha256":sha(opaque.as_bytes()),"policyDigest":"policy"}});
        (native, receipt)
    };
    let document = format!(r#"{{"content":{{"sample":{entry}}}}}"#);
    for source in [r#"{"ref":"sample"}"#, entry.as_str()] {
        let (native, valid) = make(source, &entry);
        assert!(verify_native_content(&native, source, &valid, &identity, &document).is_ok());
        for token in ["1", "1.0"] {
            let altered = entry.replace("1e0", token);
            let (_, receipt) = make(source, &altered);
            assert!(
                verify_native_content(&native, source, &receipt, &identity, &document).is_err()
            );
        }
    }
}

#[cfg(all(feature = "agsdl-engine-qa", debug_assertions))]
#[tokio::test]
async fn call_source_requires_exact_receipt_generation_visit_and_physical_end() {
    use crate::engine::calls::{tests as calls, CallDataBroker030};
    for invalid in [false, true] {
        let f = calls::Fixture::new(r#"{"type":"call","command":"never execute","parse":"json"}"#)
            .await;
        let broker = CallDataBroker030::default();
        let witness = calls::joined(
            &f,
            &broker,
            calls::command(
                1,
                if invalid {
                    "invalid"
                } else {
                    r#"{"n":9007199254740993}"#
                },
            ),
        )
        .await;
        let owner = EngineOwner {
            system_start_id: f.id.system_start_id.clone(),
            owner_epoch: "owner".into(),
        };
        let mut tx = f.pool.begin().await.unwrap();
        let raw: String = sqlx::query_scalar("SELECT capture_json FROM engine_start030_requests")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let capture: StartCapture030 = serde_json::from_str(&raw).unwrap();
        let (message_json, item_json) = match &witness.attempt().effect().kind {
            FlowEffectKind030::Start {
                message_json,
                item_json,
                ..
            } => (message_json.clone(), item_json.clone()),
            _ => unreachable!(),
        };
        let mut producer = Producer030 {
            activation_id: witness.attempt().work().activation_id.clone(),
            step: Some(witness.attempt().address().to_vec()),
            kind: "call".into(),
            input_json: witness.attempt().input_json().into(),
            message_json,
            item_json,
            output_json: "{}".into(),
        };
        assert!(
            verify_call_source_tx(&mut tx, &capture, &producer, &owner, "generation")
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        let receipt = calls::finish(&f, &broker, &witness).await;
        producer.output_json = match receipt.work_result().unwrap().unwrap() {
            WorkResult030::Completed { output_json, .. } => output_json,
            WorkResult030::Failed { error } => json!({"error":error}).to_string(),
        };
        let mut tx = f.pool.begin().await.unwrap();
        assert!(
            verify_call_source_tx(&mut tx, &capture, &producer, &owner, "generation")
                .await
                .is_ok()
        );
        assert!(
            verify_call_source_tx(&mut tx, &capture, &producer, &owner, "old-generation")
                .await
                .is_err()
        );
        let mut forged = producer.clone();
        forged.output_json = "{}".into();
        assert!(
            verify_call_source_tx(&mut tx, &capture, &forged, &owner, "generation")
                .await
                .is_err()
        );
        forged = producer.clone();
        forged.activation_id = "other-visit".into();
        assert!(
            verify_call_source_tx(&mut tx, &capture, &forged, &owner, "generation")
                .await
                .is_err()
        );
        let raw: String = sqlx::query_scalar("SELECT state_json FROM engine_flow030_runs")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let mut state: FlowState030 = serde_json::from_str(&raw).unwrap();
        state
            .activations
            .iter_mut()
            .find(|a| a.id == producer.activation_id)
            .unwrap()
            .physical = true;
        sqlx::query("UPDATE engine_flow030_runs SET state_json=?")
            .bind(serde_json::to_string(&state).unwrap())
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(
            verify_call_source_tx(&mut tx, &capture, &producer, &owner, "generation")
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
    }
}

mod path_failure_tests;
