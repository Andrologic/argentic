use argentic_core::{durable_json, source_document_tokens_equal, source_json_equal, SourceBudget};
use proptest::prelude::*;
use serde_json::{json, Map, Value};

#[path = "support/compiler.rs"]
mod compiler;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn authored_numbers_keep_exact_value_and_lexeme(
        coefficient in 9_007_199_254_740_993_u64..u64::MAX - 1,
        exponent in -600_i32..=600,
        negative in any::<bool>(),
    ) {
        let sign = if negative { "-" } else { "" };
        let original = format!(r#"{{"number":{sign}{coefficient}e{exponent}}}"#);
        let equivalent = format!(r#"{{"number":{sign}{coefficient}0e{}}}"#, exponent - 1);
        let adjacent = format!(r#"{{"number":{sign}{}e{exponent}}}"#, coefficient + 1);
        prop_assert!(durable_json::equal(&original, &equivalent).unwrap());
        prop_assert!(!durable_json::equal(&original, &adjacent).unwrap());
        let budget = SourceBudget::default();
        prop_assert!(source_json_equal(&original, &equivalent, "", &budget).unwrap());
        prop_assert!(!source_json_equal(&original, &adjacent, "", &budget).unwrap());
        prop_assert!(!source_document_tokens_equal(&original, &equivalent, "", &budget).unwrap());
    }

    #[test]
    fn validator_and_compiler_agree_on_approval_routes(
        count in 1_usize..12,
        dangling in any::<bool>(),
        contract in prop::sample::select(vec!["agsdl-0.3.0", "agsdl-0.4.0", "agsdl-0.5.0", "agsdl-0.7.0"]),
    ) {
        let steps = (0..count).map(|i| {
            let next = if i + 1 < count {
                json!(format!("step{}", i + 1))
            } else if dangling {
                json!("missing")
            } else {
                json!([])
            };
            (format!("step{i}"), json!({"type":"approval","title":"Continue?", "next":{"yes":next}}))
        }).collect::<Map<_, _>>();
        let authored = json!({"contract":contract,"id":"test","agents":{},"flow":{"entry":"step0","steps":steps}})
            .to_string();
        let validated: Value =
            serde_json::from_str(&argentic_core::validate_document_json(authored.as_bytes(), None).unwrap()).unwrap();
        let compiled: Value = serde_json::from_str(&compiler::compile(&authored).unwrap()).unwrap();
        prop_assert_eq!(&validated["valid"], &json!(!dangling), "{}", validated);
        prop_assert_eq!(&compiled["static"]["valid"], &validated["valid"]);
        if dangling {
            prop_assert!(compiled["plan"].is_null());
        } else {
            let Some(encoded) = compiled["compiledPlanJson"].as_str() else {
                return Err(TestCaseError::fail(format!("Missing compiled plan: {compiled}")));
            };
            let plan: Value = serde_json::from_str(encoded).unwrap();
            prop_assert_eq!(plan["steps"].as_array().unwrap().len(), count);
            prop_assert_eq!(&plan["entry"], &json!(["step0"]));
            for i in 0..count - 1 {
                let source = json!([format!("step{i}")]);
                let routes = plan["routes"].as_array().unwrap();
                let yes = routes.iter().find(|r| r["source"] == source && r["key"] == "yes").unwrap();
                prop_assert_eq!(&yes["targets"][0]["address"], &json!([format!("step{}", i + 1)]));
            }
        }
    }
}
