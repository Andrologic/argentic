//! SQLite-only encoding of the journal in a retained work ticket or decision.
//! The live journal contains every canonical prefix, except for its closing
//! delimiters. Keep the byte length and digest in the retained row so an
//! unrelated or damaged live journal cannot silently change a reservation.
use super::{denied, json, require, FlowWorkTicket030, ProtocolDecision030, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use flate2::{Decompress, FlushDecompress, Status};
use serde::Serialize;
use std::fmt::Write;

const PREFIX: &str = "@work-state/";
const REFERENCE: &str = "@work-state/2:";
const END: &str = "]}";
const MAX_BYTES: usize = argentic_core::MAX_WORK_TRANSITION_BYTES;

fn reference(state: &str) -> String {
    // Use ring's accelerated SHA-256 on ARM as well as x86. Every transition
    // hashes the full prefix, even when the new event is small.
    let hash = ring::digest::digest(&ring::digest::SHA256, state.as_bytes());
    let mut frame = format!("{REFERENCE}{}:", state.len());
    for byte in hash.as_ref() {
        write!(frame, "{byte:02x}").expect("write to string");
    }
    frame
}

// A reference can take up to 86 bytes. Keep small records (in particular
// the empty journal) and legacy text with different closing bytes inline.
fn referenced(state: &str) -> bool {
    state.len() > 128 && state.ends_with(END)
}

fn encode(record: &impl Serialize, state: &str) -> Result<String> {
    require(state.len() <= MAX_BYTES, "Oversized retained work journal")?;
    if !referenced(state) {
        return json(record);
    }
    let mut stored = serde_json::to_value(record)?;
    stored["stateJson"] = reference(state).into();
    json(&stored)
}

// A cold controller may normalize an old journal (spaces, field order or
// escapes). Only in this case must we preserve the pre-normalization bytes
// separately for all reservations competing at the same revision.
pub(super) fn displaced_reference(previous: &str, next: &str) -> Option<String> {
    let extends = previous
        .strip_suffix(END)
        .and_then(|prefix| next.strip_prefix(prefix))
        .is_some_and(|tail| tail.starts_with(','));
    (referenced(previous) && !extends).then(|| reference(previous))
}

fn restore(state: &mut String, live: &str) -> Result<()> {
    let invalid = || denied("Invalid retained work journal encoding");
    if let Some(header) = state.strip_prefix(REFERENCE) {
        let (size, _) = header.split_once(':').ok_or_else(invalid)?;
        let size = size
            .parse::<usize>()
            .ok()
            .filter(|n| (super::EMPTY_JOURNAL.len()..=MAX_BYTES).contains(n))
            .ok_or_else(invalid)?;
        require(live.len() <= MAX_BYTES, "Oversized live work journal")?;
        let body = live.strip_suffix(END).ok_or_else(invalid)?;
        let (prefix, rest) = body
            .split_at_checked(size - END.len())
            .ok_or_else(invalid)?;
        require(
            rest.is_empty() || rest.starts_with(','),
            "Invalid work prefix boundary",
        )?;
        let journal = format!("{prefix}{END}");
        require(
            *state == reference(&journal),
            "Retained work prefix differs",
        )?;
        *state = journal;
        return Ok(());
    }
    let Some(header) = state.strip_prefix(PREFIX) else {
        return require(state.len() <= MAX_BYTES, "Oversized retained work journal");
    };
    // Version 1 stored one independent zlib stream per snapshot.
    let (size, data) = header
        .strip_prefix("1:")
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

    pub(crate) fn from_storage(raw: &str, live: &str) -> Result<Self> {
        let mut ticket: Self = serde_json::from_str(raw)?;
        restore(&mut ticket.state_json, live)?;
        Ok(ticket)
    }
}

impl ProtocolDecision030 {
    pub(super) fn storage_json(&self) -> Result<String> {
        encode(self, &self.state_json)
    }

    pub(crate) fn from_storage(raw: &str, live: &str) -> Result<Self> {
        let mut decision: Self = serde_json::from_str(raw)?;
        restore(&mut decision.state_json, live)?;
        Ok(decision)
    }
}

#[cfg(test)]
pub(crate) fn legacy_work_frame(state: &str) -> String {
    use flate2::{write::ZlibEncoder, Compression};
    use std::io::Write;
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(state.as_bytes()).unwrap();
    format!(
        "@work-state/1:{}:{}",
        state.len(),
        STANDARD.encode(encoder.finish().unwrap())
    )
}
