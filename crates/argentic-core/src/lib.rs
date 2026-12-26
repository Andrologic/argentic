//! Pure Argentic engine logic for AgSDL 0.3.0, 0.4.0, 0.5.0 and 0.7.0.
//!
//! This crate validates and compiles authored documents, and calculates route,
//! work and human-clock transitions from captured data. The runtime owns I/O,
//! storage and native number conversion. Authored JSON stays lossless.
pub(crate) mod calls_data;
pub(crate) mod clock;
pub(crate) mod compile;
pub(crate) mod contract;
pub(crate) mod error;
pub(crate) mod exact;
pub(crate) mod graph;
pub(crate) mod integers;
pub(crate) mod messages;
pub(crate) mod native;
pub(crate) mod reader;
mod resource;
pub(crate) mod route;
mod run_input;
pub use run_input::{accept_launch_input, accept_run_input, validate_run_input};
pub(crate) mod schema;

/// Whether an AgSDL result media type carries JSON, exactly as the published
/// AgSDL reference validator decides it.
pub fn is_json_media(media: &str) -> bool {
    media == "application/json" || media.ends_with("+json")
}

/// Version of the linked `argentic-core` crate.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub const AGSDL_030: &str = "agsdl-0.3.0";
pub const AGSDL_040: &str = "agsdl-0.4.0";
pub const AGSDL_050: &str = "agsdl-0.5.0";
pub const AGSDL_070: &str = "agsdl-0.7.0";
pub const RUN_INPUT_PROTOTYPE: &str = "agsdl-prototype-run-input";
pub const SUPPORTED_CONTRACTS: &[&str] = &[
    AGSDL_030,
    AGSDL_040,
    AGSDL_050,
    AGSDL_070,
    RUN_INPUT_PROTOTYPE,
];

/// Exact schema used by Argentic (including the legacy 0.5.0 host extension).
/// The experimental run-input contract is derived in memory.
pub fn document_schema_json(contract: &str) -> Option<&'static str> {
    match contract {
        AGSDL_030 => Some(schema::DOCUMENT_SCHEMA_JSON),
        AGSDL_040 => Some(schema::DOCUMENT_040_SCHEMA_JSON),
        AGSDL_050 => Some(schema::RUN_INPUT_SCHEMA_JSON),
        AGSDL_070 => Some(schema::DOCUMENT_070_SCHEMA_JSON),
        _ => None,
    }
}

/// Contracts that use the 0.4 flow lifecycle and host rules.
pub fn uses_040_flow(contract: &str) -> bool {
    contract == AGSDL_040 || supports_run_input(contract)
}

/// Contracts that support declared run input.
pub fn supports_run_input(contract: &str) -> bool {
    matches!(contract, AGSDL_050 | AGSDL_070 | RUN_INPUT_PROTOTYPE)
}

/// Document contracts understood by the reader and runtime.
pub fn supports_contract(contract: &str) -> bool {
    SUPPORTED_CONTRACTS.contains(&contract)
}
pub(crate) mod validate;
pub(crate) mod valueschema;
pub(crate) mod work;

extern crate self as argentic_core;

pub mod calculation;
mod native_json;

pub mod durable_json;
pub mod flow;

pub use graph::{
    GRAPH_LIMIT_CODE, MAX_COMPILED_GRAPH_JSON_BYTES, MAX_COMPOSITION_DEPTH,
    MAX_EXPANDED_GRAPH_EDGES, MAX_EXPANDED_GRAPH_NODES,
};
pub use reader::{
    check_source_json, parse_source_json, source_document_tokens_equal, source_json_equal,
    validate_document_json, validate_document_json_with_budget, validate_portable_document_json,
    validate_source,
};
pub use resource::{
    json_depth, json_string_bytes, message_depth_excess, work_envelope_bytes, work_event_fits,
    SourceBudget, MAX_CALL_OUTPUT_BYTES, MAX_HUMAN_CLOCK_JOURNAL_BYTES, MAX_ROUTE_RESULT_BYTES,
    MAX_SOURCE_BYTES, MAX_SOURCE_JSON_DEPTH, MAX_SOURCE_WORK, MAX_WORK_ENVELOPE_BYTES,
    MAX_WORK_OUTPUT_DEPTH, MAX_WORK_TRANSITION_BYTES, WORK_TRANSITION_MARGIN_BYTES,
};

/// Optional local version probe for a bundled descriptive harness.
pub fn harness_version_probe(name: &str) -> Option<(&'static str, &'static str)> {
    reader::BUNDLED_VERSION_PROBES
        .iter()
        .find(|(id, _, _)| *id == name)
        .map(|(_, executable, argument)| (*executable, *argument))
}

/// Exact bundled harness-module bytes. Descriptive support never grants an effect.
pub fn harness_module(name: &str) -> Option<&'static str> {
    reader::PINNED_MODULES
        .iter()
        .find(|(key, _)| *key == name)
        .map(|(_, text)| *text)
}
