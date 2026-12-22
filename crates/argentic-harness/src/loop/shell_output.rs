//! Only the receiving loop can resolve a native shell capture. Neither tool
//! extensions nor a later work inheriting the transcript get this index.

use super::{Artifact, Message, ToolDefinition};
use crate::tools::{ModelPage, ShellCapture, StreamOffsets, ToolOutput};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    borrow::Cow,
    hash::{BuildHasher, RandomState},
    io::{Read, Seek},
    ops::Range,
};
use tokio_util::task::TaskTracker;

pub(super) const TOOL: &str = "shell_output";
const UNAVAILABLE: &str = "Shell output unavailable in this work.";
const INVALID: &str = "Use output_id, stream, optional byte offset and optional literal find.";
const MAX_FIND: usize = 256;
// Keep a single batch of many commands from filling a small window again.
const NOTICE_IDS: usize = 8;
const NOTICE: &str = "\nShell output_id, latest first:";
const MORE: &str = " Earlier IDs via previous_output_id.";
const LOST: &str = " Some unavailable.";

pub(super) fn definition() -> ToolDefinition {
    ToolDefinition {
        name: TOOL.into(),
        description: "Read a saved shell output_id in this work without rerunning. Start at UTF-8 byte offset (default 0, continue with next_offset) or the first literal find from there (1-256 bytes).".into(),
        parameters: json!({
            "type":"object", "required":["output_id","stream"], "additionalProperties":false,
            "properties":{
                "output_id":{"type":"string"},
                "stream":{"type":"string","enum":["stdout","stderr","header"]},
                "offset":{"type":"integer","minimum":0},
                "find":{"type":"string"}
            }
        }),
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Stream {
    Header,
    Stdout,
    Stderr,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    output_id: String,
    stream: Stream,
    #[serde(default)]
    offset: usize,
    find: Option<String>,
}

#[derive(Default)]
pub(super) struct ShellOutputs {
    random: RandomState,
    captures: Vec<Capture>,
    // This work has issued at least one usable ID. Restored history, a
    // complete inline result or a failed reservation cannot enable the tool.
    available: bool,
}

struct Capture {
    message: usize,
    id: String,
    offsets: StreamOffsets,
    limited: bool,
    source: Source,
}

enum Source {
    // The full screened bytes are still in the tool message. Do not copy
    // them or spend storage just to plan a possible compaction.
    Inline,
    Artifact { index: usize, bytes: usize },
    Saved(Box<str>),
    Lost(&'static str),
}

impl Capture {
    fn save(&mut self, text: &str, output: &ToolOutput) {
        if matches!(self.source, Source::Inline) {
            self.source = if self.offsets.parts(text).is_none() {
                Source::Lost(UNAVAILABLE)
            } else if output.reserve(text.len()).is_err() {
                Source::Lost("Full shell output not retained: artifact byte budget exhausted.")
            } else {
                Source::Saved(text.into())
            };
        }
    }

    async fn text<'a>(
        &'a self,
        artifacts: &[Artifact],
        tracker: &TaskTracker,
    ) -> Result<Cow<'a, str>, &'static str> {
        let (index, bytes) = match &self.source {
            Source::Artifact { index, bytes } => (*index, *bytes),
            Source::Saved(text) => return Ok(Cow::Borrowed(text)),
            Source::Inline | Source::Lost(_) => return Err(UNAVAILABLE),
        };
        // Duplicate the accepted handle. Never open a path from the model,
        // the transcript or even the temporary file's directory entry.
        let mut file = artifacts
            .get(index)
            .ok_or(UNAVAILABLE)?
            .file
            .as_file()
            .try_clone()
            .map_err(|_| UNAVAILABLE)?;
        let text = tracker
            .spawn_blocking(move || {
                file.rewind()?;
                let mut text = String::new();
                file.take(bytes as u64).read_to_string(&mut text)?;
                Ok::<_, std::io::Error>(text)
            })
            .await
            .map_err(|_| UNAVAILABLE)?
            .map_err(|_| UNAVAILABLE)?;
        if text.len() != bytes {
            return Err(UNAVAILABLE);
        }
        Ok(Cow::Owned(text))
    }
}

impl ShellOutputs {
    pub(super) fn schema_bytes(&self) -> usize {
        static BYTES: std::sync::LazyLock<usize> =
            std::sync::LazyLock::new(|| definition().estimated_bytes());
        if self.available {
            *BYTES
        } else {
            0
        }
    }

    pub(super) fn accept(&mut self, message: usize, page: &mut ModelPage, artifact: Option<usize>) {
        let (offsets, source) = match page.shell_capture.take() {
            None => return,
            Some(ShellCapture::Complete(offsets)) => (offsets, Source::Inline),
            Some(ShellCapture::Truncated(offsets, bytes)) => (
                offsets,
                artifact.map_or(Source::Lost(UNAVAILABLE), |index| Source::Artifact {
                    index,
                    bytes,
                }),
            ),
        };
        // Call IDs can repeat across turns. Use a fresh, work-local namespace
        // and never encode an artifact path, call ID or workspace name.
        let index = self.captures.len();
        let id = format!("{:016x}{index:04x}", self.random.hash_one(index));
        if matches!(source, Source::Artifact { .. }) {
            page.output_id = Some(id.clone());
            self.available = true;
        }
        self.captures.push(Capture {
            message,
            id,
            offsets,
            limited: page.capture_limited,
            source,
        });
    }

    // Only positions recorded at native dispatch can acquire a reference.
    // Restored checkpoints, extension pages and text imitating labels cannot.
    fn position(&self, message: usize) -> usize {
        self.captures
            .partition_point(|entry| entry.message < message)
    }

    pub(super) fn preview(
        &mut self,
        message: usize,
        output: &ToolOutput,
        reply: &mut Value,
        text: &str,
    ) {
        let index = self.position(message);
        let Some(entry) = self
            .captures
            .get_mut(index)
            .filter(|entry| entry.message == message)
        else {
            return;
        };
        if matches!(entry.source, Source::Inline) {
            entry.save(text, output);
            // An initially tiny page can exceed the minimum preview after
            // JSON escaping even if it did not expose offsets on the wire.
            reply["stream_offsets"] = json!(entry.offsets);
        }
        if let Source::Lost(reason) = entry.source {
            reply["output_error"] = json!(reason);
        } else {
            reply["output_id"] = json!(entry.id);
            self.available = true;
        }
    }

    pub(super) fn needs_metadata(&self, message: usize) -> bool {
        self.captures
            .get(self.position(message))
            .is_some_and(|entry| {
                entry.message == message && matches!(entry.source, Source::Inline | Source::Lost(_))
            })
    }

    // Summaries and omission notices replace a whole range. Account for the
    // handles before deciding to replace it, independently of summary prose.
    pub(super) fn notice_bytes(&self, range: Range<usize>) -> usize {
        let count = self.position(range.end) - self.position(range.start);
        if count == 0 {
            return 0;
        }
        let id_bytes = 1 + self.captures.last().map_or(0, |entry| entry.id.len());
        NOTICE.len()
            + count.min(NOTICE_IDS) * id_bytes
            + if count > NOTICE_IDS {
                MORE.len() + LOST.len()
            } else {
                0
            }
    }

    pub(super) fn replace(
        &mut self,
        messages: &[Message],
        range: Range<usize>,
        output: &ToolOutput,
        replacement: &mut String,
    ) {
        let start = self.position(range.start);
        let end = self.position(range.end);
        let group = &mut self.captures[start..end];
        for entry in group.iter_mut() {
            if matches!(entry.source, Source::Inline) {
                let page = match &messages[entry.message] {
                    Message::Tool { content, .. } => crate::json::value(content).ok(),
                    _ => None,
                };
                let text = page
                    .as_ref()
                    .and_then(|p| p["text"].as_str())
                    .unwrap_or_default();
                entry.save(text, output);
            }
            entry.message = range.start;
        }
        if !group.is_empty() {
            replacement.push_str(NOTICE);
            let mut ids = group
                .iter()
                .rev()
                .filter(|c| !matches!(c.source, Source::Lost(_)));
            for entry in ids.by_ref().take(NOTICE_IDS) {
                replacement.push(' ');
                replacement.push_str(&entry.id);
                self.available = true;
            }
            if ids.next().is_some() {
                replacement.push_str(MORE);
            }
            if group.iter().any(|c| matches!(c.source, Source::Lost(_))) {
                replacement.push_str(LOST);
            }
        }
        for entry in &mut self.captures[end..] {
            entry.message -= range.len() - 1;
        }
    }

    // Validate the request without opening the capture. A missing handle or
    // malformed query should not consume another read's share of the batch.
    pub(super) fn can_read(&self, arguments: &str) -> bool {
        self.available && self.resolve(arguments).is_ok()
    }

    fn resolve(&self, arguments: &str) -> Result<(Query, usize), &'static str> {
        let value = crate::json::value(arguments).map_err(|_| INVALID)?;
        if !value.is_object() || value.get("find").is_some_and(serde_json::Value::is_null) {
            return Err(INVALID);
        }
        let query: Query = serde_json::from_value(value).map_err(|_| INVALID)?;
        if query
            .find
            .as_ref()
            .is_some_and(|s| s.is_empty() || s.len() > MAX_FIND)
        {
            return Err(INVALID);
        }
        let index = self
            .captures
            .iter()
            .position(|c| {
                c.id == query.output_id
                    && matches!(c.source, Source::Artifact { .. } | Source::Saved(_))
            })
            .ok_or(UNAVAILABLE)?;
        Ok((query, index))
    }

    pub(super) async fn read(
        &self,
        arguments: &str,
        artifacts: &[Artifact],
        budget: usize,
        tracker: &TaskTracker,
    ) -> Result<String, &'static str> {
        let (query, index) = self.resolve(arguments)?;
        let capture = &self.captures[index];
        let text = capture.text(artifacts, tracker).await?;
        let [header, stdout, stderr] = capture.offsets.parts(&text).ok_or(UNAVAILABLE)?;
        let stream = match query.stream {
            Stream::Header => header,
            Stream::Stdout => stdout,
            Stream::Stderr => stderr,
        };
        let remaining = stream
            .get(query.offset..)
            .ok_or("Invalid UTF-8 byte offset for this stream.")?;
        let start = match &query.find {
            Some(needle) => {
                query.offset
                    + remaining
                        .find(needle)
                        .ok_or("Literal not found in the retained stream at or after offset.")?
            }
            None => query.offset,
        };
        let length = budget.min(ToolOutput::MAX_SHELL_EXCERPT_BYTES);
        let end = stream.floor_char_boundary((start + length).min(stream.len()));
        if (start < stream.len() && start == end)
            || query.find.is_some_and(|s| s.len() > end - start)
        {
            return Err("Shell output read budget exhausted. Request fewer reads in one turn.");
        }
        let mut result = json!({
            "output_id":capture.id, "stream":query.stream, "offset":start,
            "text":&stream[start..end], "next_offset":(end < stream.len()).then_some(end),
            "capture_limited":capture.limited,
        });
        if let Some(previous) = self.captures[self.position(capture.message)..index]
            .iter()
            .rev()
            .find(|c| !matches!(c.source, Source::Lost(_)))
        {
            result["previous_output_id"] = json!(previous.id);
        }
        Ok(result.to_string())
    }
}
