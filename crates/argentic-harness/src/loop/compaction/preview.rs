//! Shorten tool replies without breaking the envelope the model uses to
//! distinguish an error from a page or to request the next page.

use super::{estimated_input_tokens, history_bytes, truncate, Message, Range};
use serde_json::{json, Value};
use std::collections::HashMap;

pub(super) const DEFAULT: usize = 4096;
pub(super) const MIN: usize = 512;

fn saving(message: &Message, limit: usize) -> usize {
    match message {
        Message::Tool { content, .. } => content.len().saturating_sub(limit),
        _ => 0,
    }
}

// Only needed when the cheap upper bound would force an omission. Index
// savings by the original position, so a cut never needs another JSON parse.
pub(super) fn minimum_savings(
    messages: &[Message],
    ranges: &[Range<usize>],
) -> HashMap<usize, usize> {
    let mut savings = HashMap::new();
    for index in ranges.iter().cloned().flatten() {
        let Message::Tool { content, .. } = &messages[index] else {
            continue;
        };
        if content.len() > MIN {
            let size = envelope(content, MIN).map_or_else(
                || super::retained_prefix(content, MIN) + super::OMITTED.len(),
                |preview| preview.len(),
            );
            savings.insert(index, content.len() - size);
        }
    }
    savings
}

pub(super) fn bytes(messages: &[Message], ranges: &[Range<usize>], limit: usize) -> usize {
    let savings = ranges
        .iter()
        .flat_map(|range| &messages[range.clone()])
        .map(|message| saving(message, limit))
        .sum::<usize>();
    history_bytes(messages).saturating_sub(savings)
}

pub(super) fn fit(
    messages: &mut [Message],
    ranges: &[Range<usize>],
    fixed_bytes: usize,
    target: u64,
) -> usize {
    let mut limit = DEFAULT;
    while limit > MIN
        && estimated_input_tokens(bytes(messages, ranges, limit), fixed_bytes) as u64 > target
    {
        limit /= 2;
    }
    apply(messages, ranges, limit)
}

pub(super) fn apply(messages: &mut [Message], ranges: &[Range<usize>], limit: usize) -> usize {
    let mut count = 0;
    for range in ranges {
        for message in &mut messages[range.clone()] {
            let Message::Tool { content, .. } = message else {
                continue;
            };
            if content.len() > limit {
                if let Some(preview) = envelope(content, limit) {
                    *content = preview;
                } else {
                    // Embedders may supply free-form results in the history.
                    truncate(content, limit);
                }
                count += 1;
            }
        }
    }
    count
}

pub(super) fn envelope(content: &str, limit: usize) -> Option<String> {
    if limit < 32 || content.len() <= limit || !content.starts_with('{') {
        return None;
    }
    let mut reply = crate::json::value(content).ok()?;
    let field = if reply.get("error").is_some() {
        "error"
    } else {
        "text"
    };
    let Value::String(text) = reply.get_mut(field)?.take() else {
        return None;
    };
    // Measure the serialized marker and metadata first. A cursor must be
    // complete or absent, even for an oversized reply from an embedder.
    const MARKER: &str = "\n[truncated]\n";
    reply[field] = Value::String(MARKER.into());
    let overhead = reply.to_string().len();
    if overhead > limit {
        return Some(json!({(field): "[truncated]"}).to_string());
    }
    let mut keep = text.len().min(limit - overhead);
    loop {
        let head = text.floor_char_boundary(keep / 2);
        let tail = text.ceil_char_boundary(text.len() - (keep - head));
        reply[field] = Value::String(format!("{}{MARKER}{}", &text[..head], &text[tail..]));
        let encoded = reply.to_string();
        if encoded.len() <= limit {
            return Some(encoded);
        }
        // A raw control character can cost six bytes after JSON encoding.
        keep /= 2;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_previews_keep_metadata_and_diagnostics_within_the_limit() -> Result<(), String> {
        for sample in ["plain", "\u{0001}", "☕🍎", "\"\n\\"] {
            let original = json!({
                "error": format!("start {} final", sample.repeat(DEFAULT)),
                "code": "WORK_RESOURCE_UNAVAILABLE",
                "workResources": {"strict": true}
            });
            let result = envelope(&original.to_string(), MIN).ok_or("missing preview")?;
            assert!(result.len() <= MIN);
            let parsed = crate::json::value(&result).map_err(|error| error.to_string())?;
            assert_eq!(parsed["code"], original["code"]);
            assert_eq!(parsed["workResources"], original["workResources"]);
            let error = parsed["error"].as_str().ok_or("lost error")?;
            assert!(error.starts_with("start ") && error.ends_with(" final"));
            assert_eq!(error.matches("[truncated]").count(), 1);
        }
        Ok(())
    }

    #[test]
    fn oversized_metadata_never_leaves_a_partial_cursor() {
        let input = json!({"text": "a", "next_cursor": "x".repeat(DEFAULT)});
        assert_eq!(
            envelope(&input.to_string(), MIN),
            Some(json!({"text": "[truncated]"}).to_string())
        );
    }
}
