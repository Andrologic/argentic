//! Only the receiving loop can resolve a native shell capture. Neither tool
//! extensions nor a later work inheriting the transcript get this index.

use super::{Artifact, ToolDefinition};
use crate::tools::{ModelPage, StreamOffsets};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    hash::{BuildHasher, RandomState},
    io::{Read, Seek},
};
use tokio_util::task::TaskTracker;

pub(super) const TOOL: &str = "shell_output";
const UNAVAILABLE: &str = "Shell output unavailable in this work.";
const INVALID: &str = "Use output_id, stream, optional byte offset and optional literal find.";
const MAX_FIND: usize = 256;
// Even when every byte needs a six-byte JSON escape the result fits the
// ordinary 4 KiB history preview, including its continuation metadata.
const PAGE_BYTES: usize = 512;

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
}

struct Capture {
    id: String,
    offsets: StreamOffsets,
    limited: bool,
    artifact: usize,
    bytes: usize,
}

impl ShellOutputs {
    pub(super) fn accept(&mut self, page: &mut ModelPage, artifact: usize) {
        let Some((offsets, bytes)) = page.shell_capture else {
            return;
        };
        // Call IDs can repeat across turns. Use a fresh, work-local namespace
        // and never encode an artifact path, call ID or workspace name.
        let index = self.captures.len();
        let id = format!("{:016x}{index:04x}", self.random.hash_one(index));
        page.output_id = Some(id.clone());
        self.captures.push(Capture {
            id,
            offsets,
            limited: page.capture_limited,
            artifact,
            bytes,
        });
    }

    pub(super) async fn read(
        &self,
        arguments: &str,
        artifacts: &[Artifact],
        budget: usize,
        tracker: &TaskTracker,
    ) -> Result<String, &'static str> {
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
        let capture = self
            .captures
            .iter()
            .find(|c| c.id == query.output_id)
            .ok_or(UNAVAILABLE)?;
        // Duplicate the accepted handle. Never open a path from the model,
        // the transcript or even the temporary file's directory entry.
        let mut file = artifacts
            .get(capture.artifact)
            .ok_or(UNAVAILABLE)?
            .file
            .as_file()
            .try_clone()
            .map_err(|_| UNAVAILABLE)?;
        let bytes = capture.bytes;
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
        let end = stream.floor_char_boundary((start + budget.min(PAGE_BYTES)).min(stream.len()));
        if (start < stream.len() && start == end)
            || query.find.is_some_and(|s| s.len() > end - start)
        {
            return Err("Shell output read budget exhausted. Request fewer reads in one turn.");
        }
        Ok(json!({
            "output_id":capture.id, "stream":query.stream, "offset":start,
            "text":&stream[start..end], "next_offset":(end < stream.len()).then_some(end),
            "capture_limited":capture.limited,
        })
        .to_string())
    }
}
