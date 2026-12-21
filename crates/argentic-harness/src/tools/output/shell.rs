use std::borrow::Cow;

use super::{
    preview_end, ModelPage, Page, ToolOutput, ARTIFACT_BUDGET_NOTE, ARTIFACT_IO_NOTE, MAX_BYTES,
    MAX_LINES,
};

const STDOUT: &str = "stdout:\n";
const STDERR: &str = "\nstderr:\n";
const OMITTED: &str = "\n[Shell output truncated]\n";

pub(in crate::tools) fn shell_text(header: &str, stdout: &str, stderr: &str) -> String {
    format!("{header}{STDOUT}{stdout}{STDERR}{stderr}")
}

/// Byte starts in screened, rendered UTF-8. Either stream may itself print
/// one or both delimiters. Never recover these positions by searching.
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct StreamOffsets(usize, usize);

#[derive(Debug)]
pub(crate) enum ShellCapture {
    Complete(StreamOffsets),
    Truncated(StreamOffsets, usize),
}

impl StreamOffsets {
    fn new(header: &str, stdout: &str) -> Self {
        let out = header.len() + STDOUT.len();
        Self(out, out + stdout.len() + STDERR.len())
    }

    fn page(self, page: Page) -> ModelPage {
        ModelPage {
            stream_offsets: (page.text.len() > 256).then_some(self),
            ..page.into()
        }
    }

    pub(crate) fn parts(self, text: &str) -> Option<[&str; 3]> {
        let (prefix, err) = text.split_at_checked(self.1)?;
        let (header, out) = prefix.split_at_checked(self.0)?;
        Some([header.strip_suffix(STDOUT)?, out.strip_suffix(STDERR)?, err])
    }

    /// `room` counts bytes inside the JSON string, excluding the quotes.
    pub(crate) fn compact(self, text: &str, room: usize) -> Option<(Self, String)> {
        let parts = self.parts(text)?;
        let encoded = |s: &str| serde_json::to_string(s).ok().map(|json| json.len() - 2);
        let room = room.checked_sub(encoded(STDOUT)? + encoded(STDERR)?)?;
        // Below this size (short summary inputs), prefer the generic preview.
        const MIN_PART: usize = 80;
        if room < MIN_PART * 3 {
            return None;
        }
        let [header, out, err] = parts.map(encoded);
        let budgets = allocate(room, MIN_PART, [header?, out?, err?]);
        let shorten = |i: usize| {
            let mut raw = budgets[i];
            loop {
                let part = preview(parts[i], usize::MAX, raw);
                if encoded(&part)? <= budgets[i] {
                    return Some(part);
                }
                if raw == OMITTED.len() {
                    return Some(Cow::Borrowed(OMITTED));
                }
                // Escaped control characters can take six bytes apiece.
                // Every nonempty part has room for the omission marker.
                raw = OMITTED.len() + (raw - OMITTED.len()) / 2;
            }
        };
        let (header, out, err) = (shorten(0)?, shorten(1)?, shorten(2)?);
        Some((Self::new(&header, &out), shell_text(&header, &out, &err)))
    }
}

impl ToolOutput {
    pub(crate) fn shell_page(&self, header: &str, stdout: &str, stderr: &str) -> ModelPage {
        // Screen each complete section before selecting the ends. Stream labels
        // can also occur in command output, so never parse the rendered result.
        let parts = [header, stdout, stderr].map(|text| self.screen_text(text));
        let full = shell_text(&parts[0], &parts[1], &parts[2]);
        let offsets = StreamOffsets::new(&parts[0], &parts[1]);
        if preview_end(&full, MAX_LINES, MAX_BYTES) == full.len() {
            let mut result = offsets.page(Page {
                text: full,
                next_cursor: None,
                overflow: None,
            });
            result.shell_capture = Some(ShellCapture::Complete(offsets));
            return result;
        }

        // Leave room for an artifact failure even if it happens at acceptance.
        let note = ARTIFACT_BUDGET_NOTE.len().max(ARTIFACT_IO_NOTE.len());
        let bytes = allocate(
            MAX_BYTES - STDOUT.len() - STDERR.len() - note,
            1024,
            parts.each_ref().map(|text| text.len()),
        );
        let lines = allocate(
            MAX_LINES - STDOUT.lines().count() - STDERR.lines().count() - 1,
            16,
            parts.each_ref().map(|text| text.lines().count()),
        );
        let [header, out, err] = [0, 1, 2].map(|i| preview(&parts[i], lines[i], bytes[i]));
        let mut page = Page {
            text: shell_text(&header, &out, &err),
            next_cursor: None,
            overflow: None,
        };
        match self.retain(&full) {
            Ok(file) => page.overflow = Some(file),
            Err(error) => page.note_artifact_loss(&error),
        }
        let mut result = StreamOffsets::new(&header, &out).page(page);
        result.shell_capture = Some(ShellCapture::Truncated(offsets, full.len()));
        result
    }
}

// Keep status and workspace notices first. Share the rest between the streams,
// returning unused capacity from a short or empty stream to the longer one.
fn allocate(total: usize, minimum: usize, sizes: [usize; 3]) -> [usize; 3] {
    let [header, out, err] = sizes.map(|size| if size == 0 { 0 } else { size.max(minimum) });
    let header = header.min(total - out.min(minimum) - err.min(minimum));
    let available = total - header;
    let out = out.min(available / 2).max(available.saturating_sub(err));
    [header, out, available - out]
}

fn preview(text: &str, lines: usize, bytes: usize) -> Cow<'_, str> {
    if text.len() <= bytes && text.lines().count() <= lines {
        return Cow::Borrowed(text);
    }
    let bytes = bytes - OMITTED.len();
    let lines = lines - 2;
    let head = preview_end(text, lines / 2, bytes / 2);
    let start = text.ceil_char_boundary(text.len().saturating_sub(bytes - bytes / 2));
    let tail = &text[start..];
    let first = tail
        .strip_suffix('\n')
        .unwrap_or(tail)
        .rmatch_indices('\n')
        .nth(lines - lines / 2 - 1)
        .map_or(0, |(index, _)| index + 1);
    Cow::Owned(format!("{}{OMITTED}{}", &text[..head], &tail[first..]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    const HEADER: &str = "Exit status: 7\nPublication status: partial (2 applied, 1 discarded)\n";

    #[test]
    fn shell_page_leaves_complete_output_verbatim_through_both_limits() {
        let frame = shell_text(HEADER, "", "error");
        for out in [
            "small\nstdout:\nembedded\nstderr:\n".into(),
            "x".repeat(MAX_BYTES - frame.len()),
            "\n".repeat(MAX_LINES - frame.lines().count()),
        ] {
            let page = ToolOutput::default().shell_page(HEADER, &out, "error").page;
            assert_eq!(page.text, shell_text(HEADER, &out, "error"));
            assert!(page.overflow.is_none() && page.next_cursor.is_none());
        }
    }

    #[test]
    fn shell_page_keeps_diagnostics_from_both_streams_and_the_screened_capture() -> io::Result<()> {
        const KEY: &str = "provider-credential-fixture";
        let output = ToolOutput::for_work(Some(KEY));
        let header = format!("{HEADER}Skipped {KEY}\n");
        let out = format!("first stdout {KEY}\n{}last stdout", "🦀".repeat(16_384));
        let err = format!(
            "first stderr\n{}last stderr {KEY}",
            "warning\n".repeat(6_000)
        );
        let full = shell_text(&header, &out, &err).replace(KEY, "[redacted]");
        let old = &full[..preview_end(&full, MAX_LINES, MAX_BYTES)];
        let page = output.shell_page(&header, &out, &err).page;
        let count = |text: &str| {
            ["first stdout", "last stdout", "first stderr", "last stderr"]
                .iter()
                .filter(|label| text.contains(**label))
                .count()
        };
        eprintln!(
            "Shell diagnostics {}/4 -> {}/4, preview {} -> {} bytes, {} lines",
            count(old),
            count(&page.text),
            old.len(),
            page.text.len(),
            page.text.lines().count()
        );
        assert_eq!((count(old), count(&page.text)), (1, 4));
        assert!(page.text.starts_with(HEADER));
        assert!(page.text.ends_with("last stderr [redacted]"));
        assert!(page.text.len() <= MAX_BYTES && page.text.lines().count() <= MAX_LINES);
        assert_eq!(page.text.matches(OMITTED).count(), 2);
        assert!(!page.text.contains(KEY));
        assert!(page.next_cursor.is_none());
        let file = page
            .overflow
            .ok_or_else(|| io::Error::other("missing capture"))?;
        assert_eq!(std::fs::read_to_string(file.path())?, full);
        Ok(())
    }

    #[test]
    fn shell_page_keeps_tails_without_artifact_space() -> io::Result<()> {
        let output = ToolOutput::for_work(None);
        output.reserve(super::super::MAX_ARTIFACT_BYTES_PER_WORK)?;
        for (header, out, err) in [
            (
                HEADER.to_string(),
                "message\n".repeat(MAX_LINES),
                "failure".to_string(),
            ),
            (
                HEADER.to_string(),
                String::new(),
                format!("{}failure", "é".repeat(MAX_BYTES)),
            ),
            (
                format!("{HEADER}{}last notice\n", "notice\n".repeat(MAX_LINES)),
                "ok".to_string(),
                "failure".to_string(),
            ),
        ] {
            let page = output.shell_page(&header, &out, &err).page;
            assert!(page.text.starts_with(HEADER));
            assert!(page.text.contains(OMITTED));
            assert!(page
                .text
                .ends_with(&format!("failure{ARTIFACT_BUDGET_NOTE}")));
            assert!(page.text.len() <= MAX_BYTES && page.text.lines().count() <= MAX_LINES);
            assert!(page.overflow.is_none() && page.next_cursor.is_none());
            if header != HEADER {
                assert!(page
                    .text
                    .contains("last notice\nstdout:\nok\nstderr:\nfailure"));
            }
        }
        Ok(())
    }
}
