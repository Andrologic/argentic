//! Engine host internals.

#[cfg(test)]
pub(crate) mod fixtures;
pub mod harness;

pub(crate) mod agent_mcp;
pub(crate) mod calls;
pub(crate) mod compiler;
pub(crate) mod content;
pub(crate) mod diagnostics;
pub(crate) mod executors;
pub(crate) mod flow;
pub(crate) mod harness_config;
pub(crate) mod host;
pub(crate) mod human;
pub(crate) mod mcp_http;
pub(crate) mod mcp_private;
pub(crate) mod projection;
pub(crate) mod qualification;
pub(crate) mod route;
pub(crate) mod runtime;
pub(crate) mod steer;
pub(crate) mod usage;
pub(crate) mod work;
