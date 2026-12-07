#![no_main]

use argentic_core::{validate_document_json, validate_source, SourceBudget};
use libfuzzer_sys::fuzz_target;
use serde_json::Value;

fuzz_target!(|input: &[u8]| {
    if let Ok(report) = validate_document_json(input, None) {
        let report: Value = serde_json::from_str(&report).unwrap();
        assert_eq!(
            report["valid"].as_bool().unwrap(),
            validate_source(input, &SourceBudget::default()).is_ok()
        );
    }
});
