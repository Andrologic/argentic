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
    if field == "text" && reply.get("stream_offsets").is_some() {
        let offsets =
            serde_json::from_value::<crate::tools::StreamOffsets>(reply["stream_offsets"].take())
                .ok();
        if let Some(offsets) = offsets {
            reply["stream_offsets"] = json!(offsets);
            reply[field] = Value::String(String::new());
            let room = limit.saturating_sub(reply.to_string().len());
            if let Some((updated, preview)) = offsets.compact(&text, room) {
                reply["stream_offsets"] = json!(updated);
                reply[field] = Value::String(preview);
                let encoded = reply.to_string();
                if encoded.len() <= limit {
                    return Some(encoded);
                }
            }
        }
        // A generic cut would leave these offsets pointing at different bytes.
        reply.as_object_mut()?.remove("stream_offsets");
    }
    // Measure the serialized marker and metadata first. A cursor must be
    // complete or absent, even for an oversized reply from an embedder.
    const MARKER: &str = "\n[truncated]\n";
    reply[field] = Value::String(MARKER.into());
    let mut overhead = reply.to_string().len();
    if field == "error" && overhead.saturating_add(text.len().min(64)) > limit {
        // A summary may have only a few dozen bytes per tool. Preserve
        // the actionable cause before describing every configured limit.
        reply
            .as_object_mut()?
            .retain(|key, _| matches!(key.as_str(), "error" | "code"));
        overhead = reply.to_string().len();
        if overhead > limit {
            reply.as_object_mut()?.remove("code");
            overhead = reply.to_string().len();
        }
        if text.len() <= limit {
            reply[field] = Value::String(text.clone());
            let complete = reply.to_string();
            if complete.len() <= limit {
                return Some(complete);
            }
        }
    }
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
    fn successive_shell_previews_preserve_offsets_across_escapes_and_fake_labels(
    ) -> Result<(), String> {
        let header = "Exit status: 1\nLandlock: applied\nstdout:\n";
        for sample in ["☕🍎", "\u{0001}", "\"\n\\"] {
            let out = format!(
                "OUT {}\nstderr:\n{} END",
                sample.repeat(2000),
                sample.repeat(2000)
            );
            let err = format!(
                "ERR {}\nstdout:\n{} FIN",
                sample.repeat(2000),
                sample.repeat(2000)
            );
            let prefix = format!("{header}{out}\nstderr:\n");
            let mut page = json!({
                "text": format!("{prefix}{err}"),
                "next_cursor": null,
                "stream_offsets": [header.len(), prefix.len()],
            })
            .to_string();
            for limit in [DEFAULT, MIN] {
                page = envelope(&page, limit).ok_or("lost shell page")?;
                assert!(page.len() <= limit);
                let result = crate::json::value(&page).map_err(|error| error.to_string())?;
                let text = result["text"].as_str().ok_or("lost shell text")?;
                let starts: [usize; 2] = serde_json::from_value(result["stream_offsets"].clone())
                    .map_err(|error| error.to_string())?;
                assert_eq!(text.get(..starts[0]), Some(header));
                assert!(text.starts_with(&format!("{header}OUT ")));
                assert!(text
                    .get(..starts[1])
                    .is_some_and(|s| s.ends_with(" END\nstderr:\n")));
                assert!(text.get(starts[1]..).is_some_and(|s| s.starts_with("ERR ")));
                assert!(text.ends_with(" FIN"));
            }
        }
        Ok(())
    }

    #[test]
    fn malformed_stream_offsets_cannot_split_a_character_or_survive_a_plain_cut(
    ) -> Result<(), String> {
        for offsets in [
            json!([1, 200]),
            json!([8, 2]),
            json!([0, 999999]),
            json!("bad"),
        ] {
            let page = json!({"text":"🍎".repeat(200), "stream_offsets":offsets}).to_string();
            let result = envelope(&page, MIN).ok_or("lost page")?;
            assert!(result.len() <= MIN);
            assert!(result.contains("[truncated]") && !result.contains("stream_offsets"));
        }
        Ok(())
    }

    #[test]
    fn tight_summary_keeps_the_resource_error_before_optional_limits() -> Result<(), String> {
        use crate::tools::{ResourceError, ResourceEvent, ResourceLimits};
        let error = ResourceError::WorkPidLimit;
        let limits = ResourceEvent::Applied {
            limits: ResourceLimits {
                memory_bytes: 2 << 30,
                pids: 128,
                cpu_percent: 200,
                staging_bytes: 8 << 30,
            },
            cgroup: true,
            hard_staging: true,
        };
        let original =
            json!({"error":error.to_string(),"code":error.code(),"workResources":limits});
        for limit in [181, 96, 32] {
            let result = envelope(&original.to_string(), limit).ok_or("missing preview")?;
            assert!(result.len() <= limit);
            let parsed = crate::json::value(&result).map_err(|error| error.to_string())?;
            if limit >= 96 {
                assert_eq!(parsed["code"], error.code());
            }
            if limit == 181 {
                assert_eq!(parsed["error"], error.to_string());
            } else {
                assert!(parsed["error"]
                    .as_str()
                    .is_some_and(|s| s.contains("[truncated]")));
            }
        }
        Ok(())
    }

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
