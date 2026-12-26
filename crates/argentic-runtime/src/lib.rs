//! Owned AgSDL runtime.
#![deny(clippy::undocumented_unsafe_blocks)]
/// Version of the linked `argentic-runtime` crate.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

mod native_numbers;

/// Native calculations preserve the integrated codec's scalar conversions.
pub mod calculation {
    pub use argentic_core::calculation::Failure;
    pub fn compile(authored: &str, source: &str, registry: &str) -> Result<String, Failure> {
        argentic_core::calculation::compile(
            authored,
            source,
            registry,
            super::native_numbers::normalize,
        )
    }
    /// Compile as part of a source operation with a shared budget.
    pub fn compile_with_budget(
        authored: &str,
        source: &str,
        registry: &str,
        budget: &argentic_core::SourceBudget,
    ) -> Result<String, Failure> {
        argentic_core::calculation::compile_with_budget(
            authored,
            source,
            registry,
            super::native_numbers::normalize,
            budget,
        )
    }
    pub fn work(input: &str) -> Result<String, Failure> {
        argentic_core::calculation::work(input, super::native_numbers::normalize)
    }
    pub fn route(input: &str) -> Result<String, Failure> {
        argentic_core::calculation::route(input, super::native_numbers::normalize)
    }
}

pub mod permissions;

pub mod persistence;
pub mod sqlite;

pub use engine::harness;

pub mod host;

/// Native capture preparation shared with desktop and standalone hosts.
pub mod capture;
/// Open AgSDL documents, projects and portable archives.
pub mod source;

/// Small, explicitly configured single-process host.
pub mod standalone;

/// Shared physical process lifecycle and containment.
pub mod process;

pub mod content_io;

#[doc(hidden)]
pub mod skill_text;

pub mod content_network;

pub mod content;

#[doc(hidden)]
pub mod tool_policy;

mod engine;

// Import paths used by persistence, integration APIs, and the executor adapters.
use engine::agent_mcp as agsdl_host_agent_mcp030;
use engine::calls as agsdl_host_calls030;
use engine::calls::executor as agsdl_host_call_executor030;
use engine::calls::native as agsdl_host_calls;
use engine::content as agsdl_host_content030;
use engine::diagnostics as agsdl_host_diagnostics030;
use engine::executors::codex as agsdl_host_codex030;
use engine::flow as agsdl_host_flow030;
use engine::flow::stop as agsdl_host_stop030;
use engine::harness_config as agsdl_host_harness030;
use engine::host as agsdl_host;
use engine::human as agsdl_host_human030;
use engine::human::action_approval as agsdl_host_action_approval030;
use engine::human::executor as agsdl_host_human_executor030;
use engine::human::projection as agsdl_host_human_projection030;
use engine::projection as agsdl_host_projection030;
use engine::qualification as agsdl_host_qualification030;
#[cfg(all(test, unix))]
use engine::route as agsdl_host_route030;
use engine::route::verifier as agsdl_host_route_verifier030;
use engine::runtime as agsdl_host_runtime030;
use engine::runtime::clock as agsdl_host_clock030;
use engine::runtime::dispatch as agsdl_host_dispatch030;
use engine::steer as agsdl_host_steer030;
use engine::work as agsdl_host_work;
use engine::work::admission as agsdl_host_work_admission030;
use engine::work::completion as agsdl_host_completion030;

mod agsdl_host_argentic030;
#[cfg(feature = "dev-support")]
#[doc(hidden)]
pub use agsdl_host_argentic030::{evaluate_review_set, evaluate_reviews};
mod agsdl_host_codex;
mod agsdl_host_confinement;
mod tasks;

/// One independently owned execution incarnation; clones share it.
pub use engine::host::HostState as Engine;

pub mod api;

/// Runs the bounded synthetic native approval regressions. No caller-supplied
/// authority, native request, decision or physical reply can cross this entry.
#[cfg(feature = "dev-support")]
#[doc(hidden)]
pub async fn check_approval_boundary() {
    engine::human::HumanRuntime030::check_approval_boundary().await;
}

#[cfg(test)]
mod test_context;

#[cfg(any(test, feature = "dev-support"))]
#[doc(hidden)]
pub mod dev_fixture;
