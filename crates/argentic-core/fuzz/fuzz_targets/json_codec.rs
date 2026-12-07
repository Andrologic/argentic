#![no_main]

use argentic_core::{calculation, durable_json, SourceBudget};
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
    // Both operations decode the ordinary native envelope, including its numbers.
    let _ = calculation::work(input, native_numbers::normalize);
    let _ = calculation::route(input, native_numbers::normalize);
});
