#![no_main]

use libfuzzer_sys::fuzz_target;
use serde_json::Value;

#[path = "../../tests/support/compiler.rs"]
mod compiler;

fuzz_target!(|authored: &str| {
    if let Ok(compiled) = compiler::compile(authored) {
        let compiled: Value = serde_json::from_str(&compiled).unwrap();
        if let Some(encoded) = compiled["compiledPlanJson"].as_str() {
            let plan: argentic_core::flow::FlowPlan030 = serde_json::from_str(encoded).unwrap();
            let steps: std::collections::BTreeSet<_> =
                plan.steps.iter().map(|s| &s.address).collect();
            assert_eq!(steps.len(), plan.steps.len());
            assert!(plan.entry.iter().all(|entry| steps.contains(entry)));
            assert!(plan
                .routes
                .iter()
                .all(|route| steps.contains(&route.source)));
        }
    }
});
