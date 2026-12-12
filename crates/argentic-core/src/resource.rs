//! Shared limits for work and allocation during source processing.
use crate::{calculation::Failure, GRAPH_LIMIT_CODE};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

/// Maximum work units spent on a source operation, including all its stages.
pub const MAX_SOURCE_WORK: usize = 8_000_000;
/// Maximum cumulative estimated allocation during a source operation.
pub const MAX_SOURCE_BYTES: usize = 256 * 1024 * 1024;
/// Maximum JSON container depth checked before allocating the parsed tree.
pub const MAX_SOURCE_JSON_DEPTH: usize = 128;
/// Deepest container nesting of an accepted work output (`outputJson`).
///
/// The engine parses an accepted output again after wrapping it, and every
/// such parse refuses JSON nested `MAX_SOURCE_JSON_DEPTH` levels or more (the
/// runtime's durable JSON and serde reads, the route source and message
/// checks). An output is therefore refused when it is accepted, while the
/// model can still correct it or the step can fail, rather than when it is
/// delivered, where the refusal is an engine error that stops the whole run.
///
/// The margin is the deepest wrapping the engine adds to an output:
/// - a default message nests at most two levels deeper than its source
///   output: a call message holds the output's `data`, one level below the
///   output, three levels down (`resources/result/value`); an agent message
///   holds each result, two levels below the output, three levels down
///   (`resources/<name>/value`);
/// - a fan-out join nests each branch output three levels deeper in its own
///   output (`branches/<name>/[i]`), a fixed branch two;
/// - two consecutive fan-out joins (`COVERED_JOIN_NESTING`), then one message.
///
/// So `depth + 3 * COVERED_JOIN_NESTING + 2` stays below the limit for
/// default messages. An authored resource with `from: []` wraps the whole
/// output in three levels. An approval request adds one level around its
/// message. A prepared message that reaches the depth limit, including this
/// wrapper for approvals, fails at its route target.
pub const MAX_WORK_OUTPUT_DEPTH: usize = MAX_SOURCE_JSON_DEPTH
    - 1
    - (JOIN_WRAPPING_DEPTH * COVERED_JOIN_NESTING + MESSAGE_WRAPPING_DEPTH);
/// Levels a default route message adds above its source output (see
/// [`MAX_WORK_OUTPUT_DEPTH`]).
const MESSAGE_WRAPPING_DEPTH: usize = 2;
/// Levels a fan-out join output adds above a branch output.
const JOIN_WRAPPING_DEPTH: usize = 3;
/// Nested fan-out joins whose wrapping [`MAX_WORK_OUTPUT_DEPTH`] leaves room for.
const COVERED_JOIN_NESTING: usize = 2;
/// Maximum size of an accepted call output (`outputJson`), counted as the
/// JSON string that carries it. Route preparation receives the output twice
/// (as the producer's and the source's `outputJson`) within its
/// 8,000,000-byte input; this limit leaves 1,000,000 bytes for the compiled
/// plan and the other fields. A larger normalized command or MCP output fails
/// the call with `OUTPUT_INVALID`, so the route's error handling applies.
pub const MAX_CALL_OUTPUT_BYTES: usize = 3_500_000;
/// Bytes of one work-broker transition: its input and its completion
/// (`stateJson` and `receiptJson` as JSON strings, with the ticket fields).
/// It matches the runtime's 8,000,000-byte work transport limit.
pub const MAX_WORK_TRANSITION_BYTES: usize = 8_000_000;
/// Part of [`MAX_WORK_TRANSITION_BYTES`] a submission may not use when it is
/// accepted, besides the work envelope ([`work_envelope_bytes`]). It covers
/// what the acceptance cannot measure yet: the ticket and receipt fields,
/// later journal events (visible text, a completion check's bounded output,
/// the physical end) and the visible text they add to the final receipt.
pub const WORK_TRANSITION_MARGIN_BYTES: usize = 1_000_000;
/// Largest work envelope ([`work_envelope_bytes`]) a host may admit. With an
/// empty journal and [`WORK_TRANSITION_MARGIN_BYTES`], it stays within
/// [`MAX_WORK_TRANSITION_BYTES`], so the first event of the work, or the
/// `OUTPUT_LIMIT` stop that replaces it, and the physical end always fit the
/// work transport.
pub const MAX_WORK_ENVELOPE_BYTES: usize = 6_999_000;
/// Bytes every transition input of a work carries besides its journal and
/// event: the work context as JSON (`context_json`), and the submission
/// contract and the controller options as JSON strings (`contractJson`,
/// `optionsJson`). The agent's description, for example, is part of the
/// contract. These fields are fixed when the work is admitted, so every
/// transition and every replay of the work measure the same envelope.
pub fn work_envelope_bytes(context_json: &str, contract_json: &str, options_json: &str) -> usize {
    context_json.len() + encoded_len(contract_json, 1) + encoded_len(options_json, 1)
}
/// Whether `event_json` can enter the work journal `state_json` while every
/// later transition of that work stays within [`MAX_WORK_TRANSITION_BYTES`].
/// The journal carries the event once more nested (as `eventJson` in the
/// journal, itself a string in the transition); every transition input also
/// carries the work's `envelope_bytes` ([`work_envelope_bytes`]), and
/// [`WORK_TRANSITION_MARGIN_BYTES`] covers this event's receipt and the small
/// events that end the work. An event that does not fit is not given to the
/// work controller: the host stops the work with `OUTPUT_LIMIT` instead, so
/// the work fails and its step's error handling applies, rather than a
/// transition the work broker refuses, which interrupts the run.
pub fn work_event_fits(state_json: &str, event_json: &str, envelope_bytes: usize) -> bool {
    encoded_len(state_json, 1)
        + encoded_len(event_json, 2)
        + envelope_bytes
        + WORK_TRANSITION_MARGIN_BYTES
        <= MAX_WORK_TRANSITION_BYTES
}
/// Bytes of `text` as a JSON string, with its delimiters and escapes, as
/// `serde_json` writes it.
pub fn json_string_bytes(text: &str) -> usize {
    quoted_bytes(text)
}
/// Maximum bytes of a prepared route result (`resultJson`). It matches the
/// runtime's 8,000,000-byte route transport limit, so preparation fails while
/// building instead of producing a result the host would refuse.
pub const MAX_ROUTE_RESULT_BYTES: usize = 8_000_000;
/// Maximum size of one flow invocation's human-clock journal, counted as the
/// JSON string (`stateJson`) that carries it. The runtime refuses a clock
/// input above 8,000,000 bytes; the difference leaves room for the next event
/// and its envelope, so a transition is refused before the journal it
/// produces could no longer be submitted.
pub const MAX_HUMAN_CLOCK_JOURNAL_BYTES: usize = 7_500_000;
pub(crate) const MAX_HUMAN_CLOCK_CHECKPOINT_BYTES: usize = 6_000_000;

/// Budget for one source operation. Clones share the same counters. Hosts that
/// parse and assemble components can pass the same budget to validation.
#[derive(Clone, Default)]
pub struct SourceBudget(Arc<Usage>);

#[derive(Default)]
struct Usage {
    work: AtomicUsize,
    bytes: AtomicUsize,
}

impl SourceBudget {
    fn spend(used: &AtomicUsize, count: usize, limit: usize) -> bool {
        used.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |before| {
            before.checked_add(count).filter(|total| *total <= limit)
        })
        .is_ok()
    }

    pub(crate) fn charge_work(&self, units: usize) -> bool {
        Self::spend(&self.0.work, units, MAX_SOURCE_WORK)
    }

    pub(crate) fn charge_bytes(&self, bytes: usize) -> bool {
        Self::spend(&self.0.bytes, bytes, MAX_SOURCE_BYTES)
    }

    /// Reserve units before an input-dependent traversal.
    pub fn work(&self, units: usize, pointer: &str) -> Result<(), Failure> {
        self.charge_work(units)
            .then_some(())
            .ok_or_else(|| limit(pointer, "source work units", MAX_SOURCE_WORK))
    }

    /// Reserve bytes before an input-dependent allocation.
    pub fn bytes(&self, bytes: usize, pointer: &str) -> Result<(), Failure> {
        self.charge_bytes(bytes)
            .then_some(())
            .ok_or_else(|| limit(pointer, "source allocation bytes", MAX_SOURCE_BYTES))
    }

    /// Reserve input scanning and tree allocation before parsing. The lexer
    /// only counts separators and nesting here. The parser checks JSON syntax.
    pub fn json_input(&self, input: &[u8], pointer: &str) -> Result<(), Failure> {
        self.work(input.len().div_ceil(8) + 1, pointer)?;
        self.bytes(input.len().saturating_mul(4), pointer)?;
        let mut depth = 0usize;
        let mut slots = 1usize;
        let mut string = None;
        let mut escape = false;
        for (offset, &byte) in input.iter().enumerate() {
            if let Some(start) = string {
                if escape {
                    escape = false;
                } else if byte == b'\\' {
                    escape = true;
                } else if byte == b'"' {
                    string = None;
                    const MAX_JSON_KEY_BYTES: usize = 4096;
                    if offset - start > MAX_JSON_KEY_BYTES
                        && input[offset + 1..]
                            .iter()
                            .copied()
                            .find(|byte| !byte.is_ascii_whitespace())
                            == Some(b':')
                    {
                        return Err(limit(
                            pointer,
                            "JSON property name bytes",
                            MAX_JSON_KEY_BYTES,
                        ));
                    }
                }
                continue;
            }
            match byte {
                b'"' => string = Some(offset + 1),
                b'{' | b'[' => {
                    depth += 1;
                    slots += 1;
                    if depth > MAX_SOURCE_JSON_DEPTH {
                        return Err(limit(pointer, "JSON nesting depth", MAX_SOURCE_JSON_DEPTH));
                    }
                }
                b'}' | b']' => depth = depth.saturating_sub(1),
                b',' | b':' => slots += 1,
                _ => {}
            }
        }
        self.work(slots, pointer)?;
        self.bytes(slots.saturating_mul(192), pointer)
    }

    /// Cumulative work units and estimated allocation bytes already reserved.
    pub fn usage(&self) -> (usize, usize) {
        (
            self.0.work.load(Ordering::Relaxed),
            self.0.bytes.load(Ordering::Relaxed),
        )
    }
}

/// Container nesting depth of JSON text, without parsing it. Brackets inside
/// strings do not count. Invalid text yields a meaningless but finite depth.
pub fn json_depth(text: &str) -> usize {
    let (mut depth, mut deepest) = (0usize, 0usize);
    let (mut string, mut escape) = (false, false);
    for byte in text.bytes() {
        if string {
            if escape {
                escape = false;
            } else if byte == b'\\' {
                escape = true;
            } else if byte == b'"' {
                string = false;
            }
            continue;
        }
        match byte {
            b'"' => string = true,
            b'{' | b'[' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

/// What makes a message too deep for its recipient, if anything: the message
/// itself at the JSON depth limit, or, for an approval, the durable request
/// payload, which stores the message inside an object and so reaches the
/// limit one level earlier.
pub fn message_depth_excess(message_json: &str, approval: bool) -> Option<&'static str> {
    let depth = json_depth(message_json);
    if depth >= MAX_SOURCE_JSON_DEPTH {
        Some("Prepared message")
    } else if approval && depth + 1 >= MAX_SOURCE_JSON_DEPTH {
        Some("Approval request payload")
    } else {
        None
    }
}

/// Counts encoded bytes without keeping them.
#[derive(Default)]
pub(crate) struct ByteCount(pub(crate) usize);
impl std::fmt::Write for ByteCount {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0 += s.len();
        Ok(())
    }
}

pub(crate) const MAX_DIAGNOSTICS: usize = 1024;
pub(crate) const MAX_DIAGNOSTIC_BYTES: usize = 512 * 1024;

/// Size of the string in JSON, including delimiters and escapes.
pub(crate) fn quoted_bytes(text: &str) -> usize {
    text.len()
        + 2
        + text
            .bytes()
            .map(|b| match b {
                b'"' | b'\\' | 8 | 9 | 10 | 12 | 13 => 1,
                0..=31 => 5,
                _ => 0,
            })
            .sum::<usize>()
}

/// Size of `text` once it is embedded `levels` times as a JSON string, as
/// the work journal nests an event in its entry and the journal in a
/// completion. Each level adds the delimiters and escapes every quote and
/// backslash, including those the previous levels added.
pub(crate) fn encoded_len(text: &str, levels: usize) -> usize {
    if levels == 0 {
        return text.len();
    }
    let (mut quotes, mut backslashes, mut short, mut long) = (0usize, 0usize, 0usize, 0usize);
    for b in text.bytes() {
        match b {
            b'"' => quotes += 1,
            b'\\' => backslashes += 1,
            8 | 9 | 10 | 12 | 13 => short += 1,
            0..=31 => long += 1,
            _ => {}
        }
    }
    // The first level also escapes control characters (`\n`, `\u0001`).
    let mut len = text.len() + 2 + quotes + backslashes + short + 5 * long;
    backslashes = 2 * backslashes + quotes + short + long;
    quotes += 2;
    for _ in 1..levels {
        len += 2 + quotes + backslashes;
        backslashes = 2 * backslashes + quotes;
        quotes += 2;
    }
    len
}

pub(crate) const DIAGNOSTIC_LIMIT_MESSAGE: &str =
    "Maximum validation diagnostic count or bytes exceeded.";

// Buffer a small amount of work to avoid a shared atomic update for every
// punctuation mark and character emitted by the JSON encoders.
pub(crate) struct EncodeCount<F> {
    pub(crate) bytes: usize,
    pub(crate) units: usize,
    pub(crate) error: Option<F>,
    pending: usize,
    max: usize,
}

impl<F> EncodeCount<F> {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            bytes: 0,
            units: 0,
            error: None,
            pending: 0,
            max,
        }
    }

    pub(crate) fn write(
        &mut self,
        text: &str,
        count_utf16: bool,
        charge: impl FnOnce(usize) -> Result<(), F>,
    ) -> std::fmt::Result {
        let fits = text.len() <= self.max - self.bytes;
        self.pending += if fits {
            text.len()
        } else {
            (self.max - self.bytes).min(text.len()) + 1
        };
        if !fits || self.pending >= 512 {
            self.flush(charge)?;
        }
        if !fits {
            return Err(std::fmt::Error);
        }
        self.bytes += text.len();
        if count_utf16 {
            self.units += if text.is_ascii() {
                text.len()
            } else {
                text.encode_utf16().count()
            };
        }
        Ok(())
    }

    pub(crate) fn flush(
        &mut self,
        charge: impl FnOnce(usize) -> Result<(), F>,
    ) -> std::fmt::Result {
        if self.error.is_some() {
            return Err(std::fmt::Error);
        }
        let pending = std::mem::take(&mut self.pending);
        if pending > 0 {
            if let Err(error) = charge(pending.div_ceil(16)) {
                self.error = Some(error);
                return Err(std::fmt::Error);
            }
        }
        Ok(())
    }
}

pub(crate) fn encode_string(
    budget: &SourceBudget,
    max: usize,
    pointer: &str,
    write: impl Fn(&mut dyn std::fmt::Write) -> std::fmt::Result,
) -> Result<Option<String>, Failure> {
    struct Count<'a> {
        count: EncodeCount<Failure>,
        budget: &'a SourceBudget,
        pointer: &'a str,
    }

    impl std::fmt::Write for Count<'_> {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            self.count
                .write(text, false, |work| self.budget.work(work, self.pointer))
        }
    }

    let mut counter = Count {
        count: EncodeCount::new(max),
        budget,
        pointer,
    };
    let measured = write(&mut counter);
    let finished = counter.count.flush(|work| budget.work(work, pointer));
    if let Some(error) = counter.count.error {
        return Err(error);
    }
    if measured.is_err() || finished.is_err() {
        return Ok(None);
    }
    let bytes = counter.count.bytes;
    budget.work(bytes.div_ceil(16), pointer)?;
    budget.bytes(bytes, pointer)?;
    let mut result = String::with_capacity(bytes);
    write(&mut result).expect("writing to a String");
    Ok(Some(result))
}

pub(crate) fn limit(pointer: &str, label: &str, maximum: usize) -> Failure {
    Failure {
        code: GRAPH_LIMIT_CODE.into(),
        pointer: pointer.into(),
        message: format!("Maximum {label} exceeded ({maximum})."),
    }
}

pub(crate) fn excerpt(text: &str) -> &str {
    const BYTES: usize = 160;
    &text[..text.floor_char_boundary(BYTES.min(text.len()))]
}

pub(crate) fn number_excerpt(text: &str) -> String {
    let prefix = excerpt(text);
    if prefix.len() == text.len() {
        prefix.to_owned()
    } else {
        format!("{prefix}…")
    }
}

pub(crate) fn value_excerpt(value: &crate::exact::Value) -> String {
    struct Excerpt(String);
    impl std::fmt::Write for Excerpt {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            let remaining = 160 - self.0.len();
            if text.len() > remaining {
                self.0
                    .push_str(&text[..text.floor_char_boundary(remaining)]);
                return Err(std::fmt::Error);
            }
            self.0.push_str(text);
            Ok(())
        }
    }
    let mut out = Excerpt(String::new());
    if crate::exact::values::stringify_to(&mut out, value).is_err() {
        out.0.push('…');
    }
    out.0
}

#[cfg(test)]
#[path = "resource_tests.rs"]
mod resource_tests;
