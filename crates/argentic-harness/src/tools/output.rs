// Adapted from Macro's workspace_execution/tool_output.rs.
pub(super) mod shell;

use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

use serde::Serialize;
use tempfile::NamedTempFile;

use super::{mutation::FailedPublication, Arguments};

const MAX_LINES: usize = 2000;
const MAX_BYTES: usize = 50 * 1024;
// A file page cut below this size asks the loop to free some context.
const USEFUL_PAGE_BYTES: usize = 1024;
const DEFAULT_GREP_LINES: usize = 64;
const DEFAULT_GREP_BYTES: usize = 4 * 1024;
const MAX_ARTIFACT_BYTES_PER_WORK: usize = 64 * 1024 * 1024;
const MAX_RECENT_READS: usize = 16;
const MAX_NOTICE_PATH_BYTES: usize = 256;

const CONTINUED: &str =
    "[Page truncated. Pass next_cursor as cursor with the same query to continue.]";
const ARTIFACT_LIMIT: &str =
    "[Page truncated. Artifact byte budget exceeded. Pass next_cursor as cursor to continue.]";
const ARTIFACT_UNAVAILABLE: &str =
    "[Page truncated. Could not retain full output. Pass next_cursor as cursor to continue.]";
const ARTIFACT_BUDGET_NOTE: &str = "\n[Full output not retained: artifact byte budget exhausted.]";
const ARTIFACT_IO_NOTE: &str = "\n[Full output not retained: could not store the artifact.]";

enum PageMode<'a> {
    Paginated,
    OneShot,
    File(FilePreview<'a>),
}

#[derive(Clone, Copy, Default)]
pub(super) struct FilePreview<'a> {
    pub first_line: Option<usize>,
    pub read_size: Option<u64>,
    pub grep_lines: Option<usize>,
    pub notice: &'a str,
}

pub(super) struct Rendered {
    pub page: Page,
    /// Bytes of unnumbered, newline-normalized input, excluding notices.
    pub shown: std::ops::Range<usize>,
}

#[derive(Debug, thiserror::Error)]
#[error("Artifact byte budget exceeded for this work")]
struct ArtifactBudgetExceeded;

#[derive(Debug, Serialize)]
pub struct Page {
    pub text: String,
    pub next_cursor: Option<String>,
    #[serde(skip)]
    pub overflow: Option<OverflowFile>,
}

/// Carry native stream boundaries through history and checkpoints without
/// changing the Page constructor used by extensions and standalone callers.
#[derive(Debug, Serialize)]
pub(crate) struct ModelPage {
    #[serde(flatten)]
    pub(crate) page: Page,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_offsets: Option<shell::StreamOffsets>,
    /// Full screened capture, before the preview moved the stream boundaries.
    #[serde(skip)]
    pub(crate) shell_capture: Option<shell::ShellCapture>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) output_id: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(crate) capture_limited: bool,
    #[serde(skip)]
    pub(super) read_path: Option<(usize, PathBuf)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    shell_notice: Option<String>,
}

impl From<Page> for ModelPage {
    fn from(page: Page) -> Self {
        Self {
            page,
            stream_offsets: None,
            shell_capture: None,
            output_id: None,
            capture_limited: false,
            read_path: None,
            shell_notice: None,
        }
    }
}

impl Page {
    /// Bound a tool response without a cursor that would repeat the action.
    /// Extensions should prefer the supplied `ToolOutput`, which reserves
    /// space before writing. The harness charges standalone files on acceptance.
    pub fn one_shot(text: &str, scope: &str) -> io::Result<Self> {
        Self::one_shot_screened(text, scope, None)
    }

    /// Bound a one-shot response after screening its complete contents.
    pub fn one_shot_screened(
        text: &str,
        scope: &str,
        credential: Option<&str>,
    ) -> io::Result<Self> {
        ToolOutput {
            credential: credential.map(Arc::from),
            ..ToolOutput::default()
        }
        .one_shot(text, scope)
    }

    fn note_artifact_loss(&mut self, error: &io::Error) {
        let note = if error
            .get_ref()
            .is_some_and(|source| source.is::<ArtifactBudgetExceeded>())
        {
            ARTIFACT_BUDGET_NOTE
        } else {
            ARTIFACT_IO_NOTE
        };
        let end = preview_end(&self.text, MAX_LINES - 1, MAX_BYTES - note.len());
        self.text.truncate(end);
        if self.text.ends_with('\n') {
            self.text.pop();
        }
        self.text.push_str(note);
    }
}

/// Temporary overflow file and its reservation, if created with a work's output.
#[derive(Debug)]
pub struct OverflowFile {
    file: NamedTempFile,
    reserved: Option<(Arc<AtomicUsize>, usize)>,
}

impl OverflowFile {
    pub fn path(&self) -> &Path {
        self.file.path()
    }
}

impl From<NamedTempFile> for OverflowFile {
    /// Attach an existing file. The harness charges it on acceptance.
    fn from(file: NamedTempFile) -> Self {
        Self {
            file,
            reserved: None,
        }
    }
}

#[derive(Clone, Copy)]
struct ReadBudget {
    file: usize,
    excerpt: usize,
}

/// Screens output and reserves space for overflow files before creating them.
#[derive(Clone, Default)]
pub struct ToolOutput {
    pub(super) work_resources: Option<Arc<super::WorkResources>>,
    pub(super) read_versions: Option<Arc<super::mutation::ReadVersions>>,
    pub(super) guidance: Option<Arc<super::guidance::Guidance>>,
    pub(super) credential: Option<Arc<str>>,
    available: Option<Arc<AtomicUsize>>,
    read_budget: Option<ReadBudget>,
    // Set by the current batch, for the receiving model only.
    cramped_read: Arc<AtomicBool>,
    publication_failures: Option<Arc<PublicationReportStore>>,
    // Publication workers share the counter. Only the receiving model's
    // own dispatch loop can establish that it has a shell observation.
    revision: Option<Arc<AtomicUsize>>,
    shell_revision: Option<usize>,
    // Per receiving model, in dispatch order. Never used to grant access.
    pub(super) recent_reads: Arc<Vec<(usize, PathBuf)>>,
}

#[derive(Debug, Default)]
pub(crate) struct PublicationReportStore(Mutex<PublicationFailures>);

impl PublicationReportStore {
    pub(crate) fn snapshot(&self) -> PublicationFailures {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub(crate) fn summary(&self) -> PublicationSummary {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .summary
    }
}

#[derive(Clone, Debug)]
pub struct PublicationFailure {
    pub call_id: String,
    pub detail: String,
}

#[derive(Clone, Debug, Default)]
pub struct PublicationFailures {
    pub reports: Vec<PublicationFailure>,
    pub omitted: usize,
    bytes: usize,
    summary: PublicationSummary,
}

/// Counts from failed workspace publications, including details that exceeded the report budget.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublicationSummary {
    pub failed_operations: i64,
    pub applied_changes: i64,
    pub planned_changes: i64,
}

impl ToolOutput {
    // Even six-byte JSON escapes leave room for continuation metadata in
    // the default 4 KiB history preview.
    pub(crate) const MAX_SHELL_EXCERPT_BYTES: usize = 512;

    pub(crate) fn for_work(credential: Option<&str>) -> Self {
        Self {
            credential: credential.map(Arc::from),
            available: Some(Arc::new(AtomicUsize::new(MAX_ARTIFACT_BYTES_PER_WORK))),
            read_budget: None,
            cramped_read: Arc::default(),
            publication_failures: Some(Arc::default()),
            revision: Some(Arc::default()),
            shell_revision: None,
            recent_reads: Arc::default(),
            work_resources: None,
            read_versions: Some(Arc::default()),
            guidance: Some(Arc::default()),
        }
    }

    pub(crate) fn begin_tool_batch(&self, previous_reads_visible: bool) {
        if let Some(versions) = &self.read_versions {
            versions.begin_batch(previous_reads_visible);
        }
    }

    /// Share a quarter of free tokens at two bytes per token. Calculate the
    /// whole batch up front so dispatch order cannot affect page sizes.
    pub(crate) fn budget_reads(&mut self, free_tokens: Option<u64>, files: usize, excerpts: usize) {
        self.cramped_read = Arc::default();
        self.read_budget = free_tokens.and_then(|free| {
            let bytes = free / 4 * 2;
            let fair = bytes.checked_div((files + excerpts) as u64)?;
            // A paginated file needs room for its continuation hint and data.
            // In a small batch budget, prefer a useful file page while still
            // allowing one UTF-8 character per excerpt when possible.
            const MIN_FILE_PAGE: u64 = 256;
            let file_reserve = (files as u64).saturating_mul(MIN_FILE_PAGE);
            let excerpt = bytes
                .saturating_sub(file_reserve)
                .checked_div(excerpts as u64)
                .map_or(0, |share| {
                    share.clamp(
                        char::MAX.len_utf8() as u64,
                        Self::MAX_SHELL_EXCERPT_BYTES as u64,
                    )
                })
                .min(fair);
            let file = (bytes - excerpt * excerpts as u64)
                .checked_div(files as u64)
                .unwrap_or(0);
            Some(ReadBudget {
                file: file.min(MAX_BYTES as u64) as usize,
                excerpt: excerpt as usize,
            })
        });
    }

    /// Whether the last batch cut a file to a page too short to be useful.
    pub(crate) fn take_cramped_read(&self) -> bool {
        self.cramped_read.swap(false, Ordering::Relaxed)
    }

    pub(crate) fn excerpt_budget(&self) -> usize {
        self.read_budget
            .map_or(Self::MAX_SHELL_EXCERPT_BYTES, |budget| budget.excerpt)
    }

    pub(crate) fn with_work_resources(mut self, resources: Arc<super::WorkResources>) -> Self {
        self.work_resources = Some(resources);
        self
    }

    /// Resource ceilings applied to this tool call's work.
    pub fn work_resource_limits(&self) -> Option<super::ResourceEvent> {
        self.work_resources.as_ref()?.limits_in_effect()
    }

    pub(crate) fn publication_report_store(&self) -> Option<Arc<PublicationReportStore>> {
        self.publication_failures.clone()
    }

    pub(super) fn note_publication(&self, applied: usize) {
        if let Some(revision) = &self.revision {
            revision.fetch_add(applied, Ordering::Relaxed);
        }
    }

    pub(super) fn earlier_shell_is_stale(&self) -> bool {
        self.shell_revision
            .zip(self.revision.as_ref())
            .is_some_and(|(seen, revision)| seen != revision.load(Ordering::Relaxed))
    }

    /// Record only accepted native reads, in order even for parallel batches.
    /// Keep a notice separate from raw file text, cursors and artifacts.
    pub(crate) fn observe_read(&mut self, result: &mut ModelPage) {
        let Some(read) = result.read_path.take() else {
            return;
        };
        if read.1.as_os_str().len() > MAX_NOTICE_PATH_BYTES {
            return;
        }
        let recent = Arc::make_mut(&mut self.recent_reads);
        if let Some(index) = recent.iter().position(|entry| entry == &read) {
            // A continuation page should not repeat the same notice.
            recent.remove(index);
        } else if let Some(pattern) = read.1.ancestors().skip(1).find_map(|dir| {
            // Report literal built-in exclusions before a command can use
            // the file. Only staging knows the current local ignore rules.
            let name = dir.file_name()?.to_str()?;
            crate::config::SHELL_EXCLUDES
                .iter()
                .find(|pattern| pattern.strip_suffix('/') == Some(name))
        }) {
            result.shell_notice = Some(format!(
                "Shell staging excludes {pattern} by default. This read used the original file."
            ));
        }
        recent.insert(0, read);
        recent.truncate(MAX_RECENT_READS);
    }

    /// Return whether a separate reminder is needed. A completed command
    /// already reports its own publications in its tool result. If publication
    /// failed after making changes, that result may never have been rendered.
    pub(crate) fn observe_publication(&mut self, shell_result: bool) -> bool {
        if shell_result {
            self.shell_revision = self.revision.as_ref().map(|r| r.load(Ordering::Relaxed));
            false
        } else if self.earlier_shell_is_stale() {
            self.shell_revision = None;
            true
        } else {
            false
        }
    }

    pub(super) fn publication_error(&self, call_id: &str, failure: FailedPublication) -> String {
        let FailedPublication {
            mut detail,
            applied,
            planned,
            ..
        } = failure;
        let screened = self.screen_publication_field(&detail);
        if let Some(replacement) = screened {
            detail = replacement.into();
        }
        self.record_publication_failure(call_id, &detail, applied, planned);
        const NOTE: &str = "\n[See the work's publication report for the full list if retained.]";
        if detail.len() > MAX_BYTES {
            detail.truncate(preview_end(&detail, MAX_LINES - 1, MAX_BYTES - NOTE.len()));
            detail.push_str(NOTE);
        }
        detail
    }

    fn screen_publication_field(&self, value: &str) -> Option<&'static str> {
        self.credential
            .as_deref()
            .filter(|key| crate::providers::contains_credential(value, key))
            .map(|_| "[Publication detail removed]")
    }

    fn record_publication_failure(
        &self,
        call_id: &str,
        detail: &str,
        applied: usize,
        planned: usize,
    ) {
        let Some(failures) = &self.publication_failures else {
            return;
        };
        let mut failures = failures.0.lock().unwrap_or_else(|error| error.into_inner());
        let summary = &mut failures.summary;
        summary.failed_operations = summary.failed_operations.saturating_add(1);
        summary.applied_changes = summary
            .applied_changes
            .saturating_add(i64::try_from(applied).unwrap_or(i64::MAX));
        summary.planned_changes = summary
            .planned_changes
            .saturating_add(i64::try_from(planned).unwrap_or(i64::MAX));
        let bytes = failures
            .bytes
            .saturating_add(call_id.len() + detail.len() + 64);
        if bytes > MAX_ARTIFACT_BYTES_PER_WORK {
            failures.omitted = failures.omitted.saturating_add(1);
            return;
        }
        failures.bytes = bytes;
        failures.reports.push(PublicationFailure {
            call_id: self
                .screen_publication_field(call_id)
                .unwrap_or(call_id)
                .to_owned(),
            detail: detail.to_owned(),
        });
    }

    /// Bound a tool response without a cursor that would repeat the action.
    pub fn one_shot(&self, text: &str, scope: &str) -> io::Result<Page> {
        self.page(text, scope, None, None, PageMode::OneShot)
            .map(|rendered| rendered.page)
    }

    pub(crate) fn reserve(&self, bytes: usize) -> io::Result<()> {
        if let Some(available) = &self.available {
            available
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                    remaining.checked_sub(bytes)
                })
                .map_err(|_| io::Error::other(ArtifactBudgetExceeded))?;
        }
        Ok(())
    }

    fn retain(&self, text: &str) -> io::Result<OverflowFile> {
        self.reserve(text.len())?;
        let result = (|| {
            let mut file = NamedTempFile::new()?;
            file.write_all(text.as_bytes())?;
            let reserved = self.available.clone().map(|budget| (budget, text.len()));
            Ok(OverflowFile { file, reserved })
        })();
        if result.is_err() {
            if let Some(available) = &self.available {
                available.fetch_add(text.len(), Ordering::Relaxed);
            }
        }
        result
    }

    pub(crate) fn accept(&self, page: &mut Page) -> io::Result<Option<NamedTempFile>> {
        let Some(overflow) = page.overflow.take() else {
            return Ok(None);
        };
        match self.accept_file(overflow) {
            Err(error) if page.next_cursor.is_none() => {
                page.note_artifact_loss(&error);
                Ok(None)
            }
            result => result.map(Some),
        }
    }

    fn accept_file(&self, overflow: OverflowFile) -> io::Result<NamedTempFile> {
        let size = usize::try_from(overflow.file.as_file().metadata()?.len()).unwrap_or(usize::MAX);
        let reserved = overflow
            .reserved
            .filter(|(budget, _)| {
                self.available
                    .as_ref()
                    .is_some_and(|available| Arc::ptr_eq(available, budget))
            })
            .map_or(0, |(_, bytes)| bytes);
        self.reserve(size.saturating_sub(reserved))?;
        Ok(overflow.file)
    }

    pub(super) fn paginate(
        &self,
        text: &str,
        scope: &str,
        cursor: Option<&str>,
        limit: Option<usize>,
    ) -> io::Result<Page> {
        self.page(text, scope, cursor, limit, PageMode::Paginated)
            .map(|rendered| rendered.page)
    }

    pub(super) fn paginate_file(
        &self,
        text: &str,
        scope: &str,
        args: &Arguments,
        preview: FilePreview<'_>,
    ) -> io::Result<Rendered> {
        let notice = self.screen_text(preview.notice);
        self.page(
            text,
            scope,
            args.cursor.as_deref(),
            args.limit,
            PageMode::File(FilePreview {
                notice: &notice,
                ..preview
            }),
        )
    }

    fn screen_text<'a>(&self, text: &'a str) -> std::borrow::Cow<'a, str> {
        self.credential
            .as_deref()
            .filter(|key| key.len() >= crate::providers::MIN_SCREENED_CREDENTIAL_BYTES)
            .map_or_else(
                || std::borrow::Cow::Borrowed(text),
                |key| crate::providers::credential::redact(text, key),
            )
    }

    fn page(
        &self,
        text: &str,
        scope: &str,
        cursor: Option<&str>,
        limit: Option<usize>,
        mode: PageMode<'_>,
    ) -> io::Result<Rendered> {
        let screened = self.screen_text(text);
        let text = screened.as_ref();
        let hash = fingerprint(scope);
        let mut prefix = if matches!(mode, PageMode::File(_)) {
            format!("v2:{hash:016x}:")
        } else {
            format!("v1:{hash:016x}:")
        };
        let scope_len = prefix.len();
        if let PageMode::File(FilePreview { notice, .. }) = mode {
            prefix.push_str(&format!(
                "{:016x}:{:016x}:",
                fingerprint(text),
                fingerprint(notice)
            ));
        }
        let start = match cursor {
            None => 0,
            Some(cursor)
                if cursor.starts_with(&prefix[..scope_len]) && !cursor.starts_with(&prefix) =>
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Results changed since the previous page. Restart the query without a cursor.",
                ));
            }
            Some(cursor) => cursor
                .strip_prefix(&prefix)
                .and_then(|offset| offset.parse::<usize>().ok())
                .filter(|offset| text.is_char_boundary(*offset))
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "Invalid or mismatched cursor")
                })?,
        };

        let suffix = &text[start..];
        let limit = limit.map(|lines| lines.clamp(1, MAX_LINES));
        let mut continuation_range = None;
        let (end, preview) = if let PageMode::File(FilePreview {
            first_line,
            read_size,
            grep_lines,
            notice,
        }) = mode
        {
            let limit = match (limit, grep_lines) {
                (Some(lines), _) => lines,
                (None, Some(_)) => grep_page_lines(suffix),
                (None, None) => MAX_LINES,
            };
            let first = first_line.map(|number| {
                number
                    + text.as_bytes()[..start]
                        .iter()
                        .filter(|&&byte| byte == b'\n')
                        .count()
            });
            let note_bytes = if notice.is_empty() {
                0
            } else {
                notice.len() + 1
            };
            let note_lines = notice.lines().count();
            let page_bytes = read_size
                .and(self.read_budget)
                .map_or(MAX_BYTES, |budget| budget.file);
            let (mut end, mut preview) = file_preview(
                suffix,
                first,
                limit.min(MAX_LINES - note_lines),
                page_bytes.saturating_sub(note_bytes),
            );
            if end < suffix.len() {
                if page_bytes < USEFUL_PAGE_BYTES {
                    self.cramped_read.store(true, Ordering::Relaxed);
                }
                let hint = read_size.map(|size| {
                    format!(
                        "[Page truncated. {size} bytes in file. Continue with next_cursor as cursor, or grep with the parent directory as path and file name as include.]"
                    )
                }).or_else(|| grep_lines.map(|total| {
                    format!(
                        "[Page truncated. {total} result lines in this scan. Pass next_cursor as cursor with the same query to continue.]"
                    )
                }));
                let continued = hint.as_deref().unwrap_or(CONTINUED);
                let reserved = continued
                    .len()
                    .max(ARTIFACT_LIMIT.len())
                    .max(ARTIFACT_UNAVAILABLE.len());
                (end, preview) = file_preview(
                    suffix,
                    first,
                    limit.min(MAX_LINES - note_lines - 1),
                    page_bytes.saturating_sub(note_bytes + reserved + 1),
                );
                if end == 0 {
                    return Err(io::Error::other(
                        "Read budget exhausted. Use grep or request fewer files in one turn.",
                    ));
                }
                append_notice(&mut preview, continued);
                continuation_range = Some(preview.len() - continued.len()..preview.len());
            }
            append_notice(&mut preview, notice);
            (end, preview)
        } else {
            let end = preview_end(suffix, limit.unwrap_or(MAX_LINES), MAX_BYTES);
            (end, suffix[..end].into())
        };
        let next = start + end;
        let truncated = next < text.len();
        let overflow = (truncated && start == 0)
            .then(|| {
                if let PageMode::File(FilePreview { notice, .. }) = mode {
                    if !notice.is_empty() {
                        let mut full = text.to_owned();
                        append_notice(&mut full, notice);
                        return self.retain(&full);
                    }
                }
                self.retain(text)
            })
            .transpose();
        let mut page = Page {
            text: preview,
            next_cursor: (truncated && !matches!(mode, PageMode::OneShot))
                .then(|| format!("{prefix}{next}")),
            overflow: None,
        };
        match overflow {
            Ok(overflow) => page.overflow = overflow,
            Err(error) if matches!(mode, PageMode::OneShot) => page.note_artifact_loss(&error),
            // File pages can still be recovered by cursor when artifacts are full.
            Err(error) if matches!(mode, PageMode::File(_)) => {
                if let Some(range) = continuation_range {
                    let exhausted = error
                        .get_ref()
                        .is_some_and(|source| source.is::<ArtifactBudgetExceeded>());
                    if let PageMode::File(FilePreview {
                        read_size: Some(size),
                        ..
                    }) = mode
                    {
                        let reason = if exhausted {
                            "Artifact byte budget exceeded"
                        } else {
                            "Could not retain full output"
                        };
                        let note = format!(
                            "[Page truncated. {size} bytes. {reason}. Use next_cursor as cursor or grep with parent as path and name as include.]"
                        );
                        debug_assert!(note.len() <= range.len());
                        page.text.replace_range(range, &note);
                    } else {
                        let note = if exhausted {
                            ARTIFACT_LIMIT
                        } else {
                            ARTIFACT_UNAVAILABLE
                        };
                        page.text.replace_range(range, note);
                    }
                }
            }
            Err(error) => return Err(error),
        }

        // A redacted preview is not a faithful view of the original bytes.
        let shown = match screened {
            std::borrow::Cow::Borrowed(_) => start..next,
            std::borrow::Cow::Owned(_) => 0..0,
        };
        Ok(Rendered { page, shown })
    }
}

fn append_notice(text: &mut String, notice: &str) {
    if !notice.is_empty() {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        text.push_str(notice);
    }
}

// Grep renders newline-terminated records. Keep at least one even when its
// path alone exceeds the soft byte target. The hard page caps still apply.
fn grep_page_lines(suffix: &str) -> usize {
    suffix
        .bytes()
        .take(DEFAULT_GREP_BYTES)
        .filter(|&byte| byte == b'\n')
        .take(DEFAULT_GREP_LINES)
        .count()
        .max(1)
}

fn file_preview(
    suffix: &str,
    first_line: Option<usize>,
    lines: usize,
    bytes: usize,
) -> (usize, String) {
    let Some(first_line) = first_line else {
        let end = preview_end(suffix, lines, bytes);
        return (end, suffix[..end].into());
    };
    let mut end = 0;
    let mut preview = String::new();
    for (index, line) in suffix.split_inclusive('\n').take(lines).enumerate() {
        // A tab here looks like another data column in delimited files.
        let prefix = format!("{}: ", first_line + index);
        let capacity = bytes.saturating_sub(preview.len() + prefix.len());
        let len = line.floor_char_boundary(line.len().min(capacity));
        if len == 0 {
            break;
        }
        preview.push_str(&prefix);
        preview.push_str(&line[..len]);
        end += len;
        if len < line.len() {
            break;
        }
    }
    (end, preview)
}

fn preview_end(text: &str, lines: usize, bytes: usize) -> usize {
    let end = text.floor_char_boundary(text.len().min(bytes));
    text[..end]
        .match_indices('\n')
        .nth(lines - 1)
        .map_or(end, |(index, _)| index + 1)
}

fn fingerprint(scope: &str) -> u64 {
    scope.bytes().fold(0xcbf29ce484222325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_budgets_bound_each_batch_and_reset_without_a_window() -> Result<(), &'static str> {
        let mut output = ToolOutput::default();
        for (files, excerpts) in [(1, 0), (0, 3), (2, 0), (2, 3), (3, 7)] {
            for free in [0, 1, 7, 64, 512, 2_049, 8_192, 65_536, u64::MAX] {
                output.budget_reads(Some(free), files, excerpts);
                let budget = output
                    .read_budget
                    .ok_or("missing budget for a batch of reads")?;
                let used = files * budget.file + excerpts * budget.excerpt;
                let bytes = free / 4 * 2;
                assert!(used as u64 <= bytes);
                assert!(budget.file <= MAX_BYTES && budget.excerpt <= 512);
                if files > 0 {
                    let minimum = bytes.saturating_sub(512 * excerpts as u64) / files as u64;
                    assert!(budget.file as u64 >= minimum.min(MAX_BYTES as u64));
                }
            }
        }
        output.budget_reads(Some(3), 0, 0);
        assert!(output.read_budget.is_none());
        output.budget_reads(Some(0), 0, 1);
        assert_eq!(output.excerpt_budget(), 0);
        output.budget_reads(None, 1, 1);
        assert!(output.read_budget.is_none());
        assert_eq!(output.excerpt_budget(), 512);
        Ok(())
    }

    #[test]
    fn shell_reads_are_bounded_and_distinguish_roots_and_directories() -> io::Result<()> {
        fn read(output: &mut ToolOutput, root: usize, path: &str) -> io::Result<serde_json::Value> {
            let mut result = ModelPage::from(Page::one_shot("bytes", "read")?);
            result.read_path = Some((root, path.into()));
            output.observe_read(&mut result);
            Ok(serde_json::to_value(result)?)
        }
        let mut output = ToolOutput::for_work(None);
        let plain = serde_json::json!({"text":"bytes","next_cursor":null});
        let first = read(&mut output, 0, "nested/target/a")?;
        assert!(first["shell_notice"]
            .as_str()
            .is_some_and(|s| s.contains("target/")));
        assert_eq!(first["text"], "bytes");
        output.observe_publication(true);
        assert_eq!(read(&mut output, 0, "target")?, plain);
        assert_eq!(read(&mut output, 0, "targeted/a")?, plain);
        assert_eq!(read(&mut output, 1, "nested/target/a")?, first);
        assert_eq!(read(&mut output, 0, "nested/target/a")?, plain);
        assert_eq!(output.recent_reads.len(), 4);
        assert_eq!(output.recent_reads[0].0, 0);
        assert_eq!(output.recent_reads[1].0, 1);
        let worker = output.clone();
        for i in 0..MAX_RECENT_READS {
            read(&mut output, 0, &i.to_string())?;
        }
        read(&mut output, 0, &"x".repeat(MAX_NOTICE_PATH_BYTES + 1))?;
        assert_eq!(output.recent_reads.len(), MAX_RECENT_READS);
        assert_eq!(output.recent_reads[MAX_RECENT_READS - 1].1, Path::new("0"));
        assert_eq!(worker.recent_reads.len(), 4);
        Ok(())
    }

    #[test]
    fn a_shell_worker_observes_earlier_results_without_invalidating_its_own_output() {
        let mut output = ToolOutput::for_work(None);
        assert!(!output.observe_publication(true));
        let worker = output.clone();
        worker.note_publication(0);
        assert!(!worker.earlier_shell_is_stale());
        worker.note_publication(1);
        assert!(worker.earlier_shell_is_stale());
        // The worker has signalled the publication in its tool response.
        assert!(!output.observe_publication(true));
        assert!(!output.earlier_shell_is_stale());
        // A later native mutation still invalidates that response.
        output.note_publication(1);
        assert!(output.observe_publication(false));
        assert!(!output.observe_publication(false));
    }

    #[test]
    fn file_notice_is_screened_in_preview_and_overflow() -> io::Result<()> {
        const KEY: &str = "fixture-provider-credential";
        let output = ToolOutput::for_work(Some(KEY));
        let args = serde_json::from_str(r#"{"limit":1}"#).map_err(io::Error::other)?;
        let notice = format!("[Skipped \"{KEY}/node_modules\".]");
        let page = output
            .paginate_file(
                "one\ntwo\n",
                "glob",
                &args,
                FilePreview {
                    notice: &notice,
                    ..FilePreview::default()
                },
            )?
            .page;
        let overflow = page
            .overflow
            .ok_or_else(|| io::Error::other("Expected an overflow artifact"))?;
        let full = std::fs::read_to_string(overflow.path())?;
        for text in [&page.text, &full] {
            assert!(text.contains("[redacted]/node_modules"));
            assert!(!text.contains(KEY));
        }
        Ok(())
    }

    #[test]
    fn grep_keeps_the_cursor_when_the_artifact_budget_is_exhausted() -> io::Result<()> {
        let output = ToolOutput::for_work(None);
        output.reserve(MAX_ARTIFACT_BYTES_PER_WORK)?;
        let mut args: Arguments = serde_json::from_str("{}").map_err(io::Error::other)?;
        let lines = DEFAULT_GREP_LINES + 1;
        let text = "file:1:match\n".repeat(lines);
        let preview = FilePreview {
            grep_lines: Some(lines),
            ..FilePreview::default()
        };
        let page = output.paginate_file(&text, "grep", &args, preview)?.page;
        assert!(page.overflow.is_none());
        assert!(page.text.ends_with(ARTIFACT_LIMIT));
        args.cursor = page.next_cursor;
        let last = output.paginate_file(&text, "grep", &args, preview)?.page;
        assert_eq!(last.text, "file:1:match\n");
        assert!(last.next_cursor.is_none());
        Ok(())
    }

    #[test]
    fn publication_preview_is_bounded_and_the_report_preserves_screened_details() -> io::Result<()>
    {
        const KEY: &str = "test-provider-secret";
        let output = ToolOutput::for_work(Some(KEY));
        let store = output
            .publication_report_store()
            .ok_or_else(|| io::Error::other("work must have a publication report store"))?;
        let worker = output.clone();
        drop(output);
        let detail = format!("Partial publication\n{}", "é".repeat(MAX_BYTES));
        let failure = |detail, applied, planned| FailedPublication {
            detail,
            applied,
            planned,
            durability_uncertain: false,
        };
        let preview = worker.publication_error("patch", failure(detail.clone(), 1, 2));
        assert!(preview.len() <= MAX_BYTES);
        assert!(preview.contains("full list"));
        let secret =
            worker.publication_error("patch-secret", failure(format!("{detail}{KEY}"), 0, 1));
        assert_eq!(secret, "[Publication detail removed]");
        store
            .0
            .lock()
            .map_err(|_| io::Error::other("publication report store is poisoned"))?
            .bytes = MAX_ARTIFACT_BYTES_PER_WORK;
        worker.publication_error("patch-omitted", failure("unretained".into(), 2, 3));
        drop(worker);
        let retained = store.snapshot();
        assert_eq!(retained.reports[0].call_id, "patch");
        assert_eq!(retained.reports[0].detail, detail);
        assert_eq!(retained.reports[1].detail, secret);
        assert_eq!(retained.omitted, 1);
        assert_eq!(
            store.summary(),
            PublicationSummary {
                failed_operations: 3,
                applied_changes: 3,
                planned_changes: 6,
            }
        );
        Ok(())
    }

    #[test]
    fn one_shot_preserves_status_and_preview_when_artifact_budget_is_exhausted() -> io::Result<()> {
        let output = ToolOutput::for_work(None);
        output.reserve(MAX_ARTIFACT_BYTES_PER_WORK)?;
        let text = format!("Exit code: 7\n{}", "é".repeat(MAX_BYTES));

        let page = output.one_shot(&text, "completed-action")?;
        assert!(page.text.starts_with("Exit code: 7\né"));
        assert!(page.text.contains("artifact byte budget"));
        assert!(page.text.len() <= MAX_BYTES);
        assert!(page.next_cursor.is_none());
        assert!(page.overflow.is_none());
        assert!(output.paginate(&text, "read", None, None).is_err());
        Ok(())
    }
}
