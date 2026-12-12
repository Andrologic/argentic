//! In-process agent execution for AgSDL.
#![deny(clippy::unwrap_used, clippy::expect_used)]

/// Version of the linked `argentic-harness` crate.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub mod config;
mod json;
pub mod r#loop;
pub mod policy;
pub mod providers;
pub mod tools;

/// Standalone harness settings and capabilities. The AgSDL host adapter has its own
/// module in the `argentic-core` harness registry.
pub const MODULE_JSON: &str = include_str!("../module.json");

#[doc(hidden)]
pub mod seatbelt;
