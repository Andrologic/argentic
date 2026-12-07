#![no_main]

use argentic_core::{calculation, durable_json, json_depth, SourceBudget, MAX_SOURCE_JSON_DEPTH};
use libfuzzer_sys::fuzz_target;

// Use the runtime's production scalar conversion without building the runtime.
#[path = "../../../argentic-runtime/src/native_numbers.rs"]
mod native_numbers;

fuzz_target!(|input: &str| {
    if let Ok(value) = durable_json::value(input) {
        let encoded = value.to_string();
        assert!(durable_json::equal(input, &encoded).unwrap());
    }
    if let Ok(value) = argentic_core::parse_source_json(input.as_bytes(), &SourceBudget::default())
    {
        assert!(argentic_core::source_json_equal(
            input,
            &value.to_string(),
            "",
            &SourceBudget::default()
        )
        .unwrap());
    }
    // Syntax-only validation also accepts isolated UTF-16 escape sequences.
    // Leave room for the two containers surrounding the input in the route.
    if durable_json::at_path(input, &[]).is_ok() && json_depth(input) + 2 <= MAX_SOURCE_JSON_DEPTH {
        if let Err(error) = calculation::work(input, native_numbers::normalize) {
            assert_ne!(error.code, "NATIVE_JSON", "{error}");
        }

        let envelope = format!(r#"{{"operation":"normalize","receipt":{{"text":{input}}}}}"#);
        let result = calculation::route(&envelope, native_numbers::normalize).unwrap();
        let result: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(result["kind"], "ready", "{result}");
    }
});
