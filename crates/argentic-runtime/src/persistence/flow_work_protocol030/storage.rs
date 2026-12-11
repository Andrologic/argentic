//! SQLite-only encoding of the journal in a retained work ticket or decision.
//! Every row is independent, including a reservation whose decision is still NULL.
use super::{denied, json, require, FlowWorkTicket030, ProtocolDecision030, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use flate2::{write::ZlibEncoder, Compression, Decompress, FlushDecompress, Status};
use serde::Serialize;
use std::io::Write;

const PREFIX: &str = "@work-state/";
const VERSION: &str = "1:";
const MIN_BYTES: usize = 16 * 1024;
const MAX_BYTES: usize = argentic_core::MAX_WORK_TRANSITION_BYTES;

fn encode(record: &impl Serialize, state: &str) -> Result<String> {
    if !(MIN_BYTES..=MAX_BYTES).contains(&state.len()) {
        return json(record);
    }
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
    encoder
        .write_all(state.as_bytes())
        .map_err(serde_json::Error::io)?;
    let bytes = encoder.finish().map_err(serde_json::Error::io)?;
    // Include base64 overhead before choosing the stored representation.
    let encoded_len = bytes.len().div_ceil(3) * 4;
    let mut encoded = format!("{PREFIX}{VERSION}{}:", state.len());
    if encoded_len + encoded.len() > state.len() * 3 / 4 {
        return json(record);
    }
    STANDARD.encode_string(bytes, &mut encoded);
    let mut stored = serde_json::to_value(record)?;
    stored["stateJson"] = encoded.into();
    json(&stored)
}

fn restore(state: &mut String) -> Result<()> {
    let Some(header) = state.strip_prefix(PREFIX) else {
        return Ok(());
    };
    let invalid = || denied("Invalid retained work journal encoding");
    let (size, data) = header
        .strip_prefix(VERSION)
        .and_then(|v| v.split_once(':'))
        .ok_or_else(invalid)?;
    let size: usize = size
        .parse()
        .ok()
        .filter(|n| *n <= MAX_BYTES)
        .ok_or_else(invalid)?;
    require(
        data.len() <= MAX_BYTES.div_ceil(3) * 4,
        "Oversized retained work journal",
    )?;
    let compressed = STANDARD.decode(data).map_err(|_| invalid())?;
    let mut decoder = Decompress::new(true);
    let mut bytes = Vec::with_capacity(size + 1);
    let status = decoder
        .decompress_vec(&compressed, &mut bytes, FlushDecompress::Finish)
        .map_err(|_| invalid())?;
    require(
        status == Status::StreamEnd
            && decoder.total_in() == compressed.len() as u64
            && bytes.len() == size,
        "Incomplete or oversized retained work journal",
    )?;
    *state = String::from_utf8(bytes).map_err(|_| invalid())?;
    Ok(())
}

impl FlowWorkTicket030 {
    pub(super) fn storage_json(&self) -> Result<String> {
        encode(self, &self.state_json)
    }

    pub(crate) fn from_storage(raw: &str) -> Result<Self> {
        let mut ticket: Self = serde_json::from_str(raw)?;
        restore(&mut ticket.state_json)?;
        Ok(ticket)
    }
}

impl ProtocolDecision030 {
    pub(super) fn storage_json(&self) -> Result<String> {
        encode(self, &self.state_json)
    }

    pub(crate) fn from_storage(raw: &str) -> Result<Self> {
        let mut decision: Self = serde_json::from_str(raw)?;
        restore(&mut decision.state_json)?;
        Ok(decision)
    }
}
