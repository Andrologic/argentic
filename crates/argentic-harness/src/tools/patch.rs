//! Patch parser and hunk application adapted from Andrologic/Macro,
//! src-tauri/src/core/workspace_execution/mod.rs (a13d3bdb, AGPL-3.0-or-later).

use std::{collections::HashMap, ops::Range};

use tokio_util::sync::CancellationToken;

pub(super) const EXAMPLE: &str = "*** Begin Patch
*** Update File: a.txt
@@
-old
+new
*** End Patch";

#[derive(Debug, Clone)]
pub(crate) enum ParsedPatchOperation {
    Add {
        path: String,
        lines: Vec<String>,
    },
    Update {
        path: String,
        hunks: Vec<PatchHunk>,
        move_to: Option<String>,
    },
    Delete {
        path: String,
    },
}

impl ParsedPatchOperation {
    pub(crate) fn path(&self) -> &str {
        match self {
            Self::Add { path, .. } | Self::Update { path, .. } | Self::Delete { path } => path,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct PatchHunk {
    anchors: Vec<String>,
    pub(crate) lines: Vec<PatchHunkLine>,
}

#[derive(Debug, Clone)]
pub(crate) struct PatchHunkLine {
    pub(crate) kind: char,
    pub(crate) content: String,
}

pub(crate) fn parse_apply_patch(patch_text: &str) -> Result<Vec<ParsedPatchOperation>, String> {
    let lines: Vec<&str> = patch_text.trim_matches(['\r', '\n']).lines().collect();
    let missing = match (lines.first().copied(), lines.last().copied()) {
        (Some("*** Begin Patch"), Some("*** End Patch")) => None,
        (Some("*** Begin Patch"), _) => Some("'*** End Patch' footer"),
        (_, Some("*** End Patch")) => Some("'*** Begin Patch' header"),
        _ => Some("'*** Begin Patch' header and '*** End Patch' footer"),
    };
    if let Some(marker) = missing {
        return Err(format!(
            "Invalid apply_patch payload: missing {marker}. Wrap all files in one patch_text block like this:\n{EXAMPLE}"
        ));
    }

    let mut operations = Vec::new();
    let mut index = 1usize;
    while index + 1 < lines.len() {
        let line = lines[index];
        if line.trim().is_empty() {
            index += 1;
            continue;
        }

        if let Some(path) = line.strip_prefix("*** Add File: ") {
            let mut added_lines = Vec::new();
            index += 1;
            while index + 1 < lines.len() && !lines[index].starts_with("*** ") {
                let current = lines[index];
                let Some(content) = current.strip_prefix('+') else {
                    return Err(format!(
                        "Invalid add-file line for {}: expected '+' prefix.",
                        path
                    ));
                };
                added_lines.push(content.to_string());
                index += 1;
            }
            operations.push(ParsedPatchOperation::Add {
                path: path.trim().to_string(),
                lines: added_lines,
            });
            continue;
        }

        if let Some(path) = line.strip_prefix("*** Update File: ") {
            let mut hunks = Vec::new();
            let mut hunk = PatchHunk::default();
            index += 1;
            let move_to = lines
                .get(index)
                .and_then(|line| line.strip_prefix("*** Move to: "))
                .map(|path| path.trim().to_string());
            if move_to.is_some() {
                index += 1;
            }
            while index + 1 < lines.len() && !lines[index].starts_with("*** ") {
                let current = lines[index];
                if current == "@@" || current.starts_with("@@ ") {
                    if !hunk.lines.is_empty() {
                        hunks.push(std::mem::take(&mut hunk));
                    }
                    if let Some(anchor) = current.strip_prefix("@@ ") {
                        hunk.anchors.push(anchor.to_owned());
                    }
                    index += 1;
                    continue;
                }

                let Some(kind) = current.chars().next() else {
                    return Err(format!("Invalid update hunk line for {}.", path));
                };
                if !matches!(kind, ' ' | '+' | '-') {
                    return Err(format!(
                        "Invalid update hunk line for {}: expected ' ', '+', or '-'.",
                        path
                    ));
                }
                hunk.lines.push(PatchHunkLine {
                    kind,
                    content: current[1..].to_string(),
                });
                index += 1;
            }
            if !hunk.lines.is_empty() {
                hunks.push(hunk);
            } else if !hunk.anchors.is_empty() {
                return Err(format!(
                    "Patch hunk {} in {path} has an anchor but no body.",
                    hunks.len() + 1
                ));
            }
            if hunks.is_empty() {
                return Err(format!(
                    "Update patch for {} must contain at least one hunk.",
                    path
                ));
            }
            operations.push(ParsedPatchOperation::Update {
                path: path.trim().to_string(),
                hunks,
                move_to,
            });
            continue;
        }

        if let Some(path) = line.strip_prefix("*** Delete File: ") {
            operations.push(ParsedPatchOperation::Delete {
                path: path.trim().to_string(),
            });
            index += 1;
            continue;
        }

        return Err(format!("Invalid apply_patch section header: {}", line));
    }

    if operations.is_empty() {
        return Err(String::from(
            "Invalid apply_patch payload: no file operations were provided.",
        ));
    }

    Ok(operations)
}

fn split_text_lines<'a>(
    content: &'a str,
    cancel: &CancellationToken,
) -> Result<Vec<(&'a str, &'static str)>, String> {
    content
        .split_inclusive('\n')
        .map(|line| {
            super::check_cancel(cancel).map_err(|error| error.to_string())?;
            Ok(if let Some(text) = line.strip_suffix("\r\n") {
                (text, "\r\n")
            } else if let Some(text) = line.strip_suffix('\n') {
                (text, "\n")
            } else {
                (line, "")
            })
        })
        .collect()
}

pub(crate) fn join_text_lines(lines: &[String], trailing_newline: bool) -> String {
    let mut joined = lines.join("\n");
    if trailing_newline {
        joined.push('\n');
    }
    joined
}

// Bound total bytes examined across all files and hunks.
pub(super) const MAX_CONTEXT_SEARCH: usize = 64 * 1024 * 1024;

fn charge_patch_line(
    line: &str,
    remaining: &mut usize,
    cancel: &CancellationToken,
) -> Result<(), String> {
    super::check_cancel(cancel).map_err(|error| error.to_string())?;
    *remaining = remaining
        .checked_sub(line.len() + 1)
        .ok_or("Patch context search budget exceeded")?;
    Ok(())
}

fn find_line_sequence(
    lines: &[(&str, &str)],
    needle: &[&str],
    start_index: usize,
    remaining: &mut usize,
    cancel: &CancellationToken,
) -> Result<Option<usize>, String> {
    if needle.is_empty() {
        return Ok(Some(start_index.min(lines.len())));
    }
    if needle.len() > lines.len().saturating_sub(start_index) {
        return Ok(None);
    }

    // Intern the pattern's lines so each scanned line is hashed once and
    // KMP fallback only compares integers. The map checks exact line equality.
    let mut ids = HashMap::new();
    let mut pattern = Vec::with_capacity(needle.len());
    for (index, &line) in needle.iter().enumerate() {
        charge_patch_line(line, remaining, cancel)?;
        pattern.push(*ids.entry(line).or_insert(index));
    }
    let mut prefix = vec![0; pattern.len()];
    for index in 1..pattern.len() {
        prefix[index] = advance_match(&pattern, &prefix, prefix[index - 1], pattern[index]);
    }

    let mut matched = 0;
    for (index, (line, _)) in lines.iter().enumerate().skip(start_index) {
        charge_patch_line(line, remaining, cancel)?;
        matched = ids
            .get(line)
            .map_or(0, |&id| advance_match(&pattern, &prefix, matched, id));
        if matched == pattern.len() {
            return Ok(Some(index + 1 - matched));
        }
    }
    Ok(None)
}

fn advance_match(pattern: &[usize], prefix: &[usize], mut matched: usize, id: usize) -> usize {
    while matched > 0 && id != pattern[matched] {
        matched = prefix[matched - 1];
    }
    matched + usize::from(id == pattern[matched])
}

fn locate_hunks(
    path: &str,
    lines: &[(&str, &str)],
    hunks: &[PatchHunk],
    remaining: &mut usize,
    cancel: &CancellationToken,
) -> Result<Vec<Range<usize>>, String> {
    let mut ranges = Vec::with_capacity(hunks.len());
    let mut matches = Vec::new();
    let mut cursor = 0;
    for (index, hunk) in hunks.iter().enumerate() {
        let number = index + 1;
        let mut old_lines = Vec::new();
        for line in &hunk.lines {
            super::check_cancel(cancel).map_err(|error| error.to_string())?;
            if line.kind != '+' {
                old_lines.push(line.content.as_str());
            }
        }
        let old_len = old_lines.len();
        let anchors = hunk
            .anchors
            .iter()
            .map(|anchor| ("anchor", vec![anchor.as_str()]));
        for (kind, needle) in anchors.chain([("context", old_lines)]) {
            // Pure insertions stay at the cursor and consume no source lines.
            if needle.is_empty() {
                continue;
            }
            let start = find_line_sequence(lines, &needle, cursor, remaining, cancel)?
                .ok_or_else(|| {
                    format!(
                        "Patch hunk {number} in {path} has no matching {kind} from line {} onward. Check the exact source lines and hunk order.",
                        cursor + 1
                    )
                })?;
            cursor = start + needle.len();
            matches.push((number, kind, start, needle));
        }
        ranges.push(cursor - old_len..cursor);
    }

    // The forward pass chose the earliest ordered placement. In any other
    // placement the last displaced match must still fit before its successor.
    // Start one line later to include overlapping alternatives.
    let mut limit = lines.len();
    for (number, kind, start, needle) in matches.into_iter().rev() {
        super::check_cancel(cancel).map_err(|error| error.to_string())?;
        if let Some(other) =
            find_line_sequence(&lines[..limit], &needle, start + 1, remaining, cancel)?
        {
            return Err(format!(
                "Patch hunk {number} in {path} has ambiguous {kind} on lines {}, {}. Supply more context.",
                start + 1, other + 1
            ));
        }
        limit = start;
    }
    Ok(ranges)
}

pub(crate) fn apply_patch_hunks_to_content(
    path: &str,
    current_content: &str,
    hunks: &[PatchHunk],
    remaining: &mut usize,
    cancel: &CancellationToken,
) -> Result<String, String> {
    let mut lines = split_text_lines(current_content, cancel)?;
    // Older clients replace the empty string with a bare '-' deletion.
    // In that form only, preserve one unterminated line. It must never
    // satisfy an anchor or a context line on a zero-byte file.
    if lines.is_empty()
        && hunks.iter().all(|hunk| hunk.anchors.is_empty())
        && hunks
            .iter()
            .flat_map(|hunk| &hunk.lines)
            .any(|line| line.kind == '-' && line.content.is_empty())
    {
        lines.push(("", ""));
    }
    let ranges = locate_hunks(path, &lines, hunks, remaining, cancel)?;
    let newline = lines
        .iter()
        .map(|(_, ending)| *ending)
        .find(|ending| !ending.is_empty())
        .unwrap_or("\n");
    let mut source_start = 0;
    let mut output = String::with_capacity(current_content.len());
    let mut previous_ending = "";
    // Delay each separator to preserve the source file's final-newline convention.
    let mut push_line = |(text, ending): (&str, &'static str)| {
        output.push_str(previous_ending);
        output.push_str(text);
        previous_ending = if ending.is_empty() { newline } else { ending };
    };

    for (hunk, range) in hunks.iter().zip(ranges) {
        for &line in &lines[source_start..range.start] {
            super::check_cancel(cancel).map_err(|error| error.to_string())?;
            push_line(line);
        }
        source_start = range.end;
        let mut old = lines[range].iter().copied();
        for line in &hunk.lines {
            super::check_cancel(cancel).map_err(|error| error.to_string())?;
            match line.kind {
                '+' => {
                    charge_patch_line(&line.content, remaining, cancel)?;
                    push_line((line.content.as_str(), newline));
                }
                '-' => {
                    old.next();
                }
                _ => {
                    if let Some(line) = old.next() {
                        push_line(line);
                    }
                }
            }
        }
    }

    for &line in &lines[source_start..] {
        super::check_cancel(cancel).map_err(|error| error.to_string())?;
        push_line(line);
    }
    // With no source lines to match, an insertion uses Add File's convention.
    if lines.is_empty() || current_content.ends_with('\n') {
        output.push_str(previous_ending);
    }
    Ok(output)
}

#[cfg(test)]
#[path = "patch/properties.rs"]
mod properties;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_files_allow_explicit_replacement_but_have_no_blank_anchor() -> Result<(), String> {
        let apply = |source: &str, body: &str| {
            let patch = format!("*** Begin Patch\n*** Update File: memo\n{body}\n*** End Patch");
            let operations = parse_apply_patch(&patch)?;
            let [ParsedPatchOperation::Update { path, hunks, .. }] = operations.as_slice() else {
                return Err("expected one update".to_owned());
            };
            let mut remaining = MAX_CONTEXT_SEARCH;
            apply_patch_hunks_to_content(
                path,
                source,
                hunks,
                &mut remaining,
                &CancellationToken::new(),
            )
        };
        assert!(apply("", "@@ \n+new").is_err_and(|e| e.contains("no matching anchor")));
        assert!(apply("", "@@\n \n+new").is_err_and(|e| e.contains("no matching context")));
        assert_eq!(apply("", "@@\n-\n+new")?, "new");
        assert_eq!(apply("", "@@\n+new")?, "new\n");
        assert_eq!(apply("\n", "@@ \n+new")?, "\nnew\n");
        assert_eq!(apply("\r\n", "@@\n-\n+new")?, "new\r\n");
        Ok(())
    }

    #[test]
    fn insertion_only_patch_respects_cancellation() {
        let hunks = [PatchHunk {
            anchors: Vec::new(),
            lines: vec![PatchHunkLine {
                kind: '+',
                content: "inserted".into(),
            }],
        }];
        let cancel = CancellationToken::new();
        cancel.cancel();
        let mut remaining = MAX_CONTEXT_SEARCH;
        let result =
            apply_patch_hunks_to_content("file", "original\n", &hunks, &mut remaining, &cancel);
        assert!(result.is_err());
    }

    #[test]
    fn successive_insertions_preserve_order_and_charge_the_budget() {
        let hunks = ["first", "second"].map(|content| PatchHunk {
            anchors: Vec::new(),
            lines: vec![PatchHunkLine {
                kind: '+',
                content: content.into(),
            }],
        });
        let cancel = CancellationToken::new();
        let mut remaining = 13;
        let result =
            apply_patch_hunks_to_content("file", "a\r\nb", &hunks, &mut remaining, &cancel);
        assert_eq!(result.as_deref(), Ok("first\r\nsecond\r\na\r\nb"));
        assert_eq!(remaining, 0);
        assert!(apply_patch_hunks_to_content("file", "a\r\nb", &hunks, &mut 12, &cancel).is_err());
    }

    #[test]
    fn successive_hunks_check_uniqueness_with_a_linear_search_budget() -> Result<(), String> {
        let mut source = String::new();
        let mut hunks = Vec::new();
        for index in 0..100 {
            source.push_str(&format!("section {index}\nold\ngap\n"));
            hunks.push(PatchHunk {
                anchors: vec![format!("section {index}")],
                lines: vec![PatchHunkLine {
                    kind: '-',
                    content: "old".into(),
                }],
            });
        }
        let cancel = CancellationToken::new();
        let lines = split_text_lines(&source, &cancel)?;
        // Each pass can charge both the pattern and the source it scans.
        let mut budget = 4 * source.len();
        let ranges = locate_hunks("memo", &lines, &hunks, &mut budget, &cancel)?;
        assert_eq!(ranges.len(), hunks.len());
        assert_eq!(ranges[99], 298..299);
        Ok(())
    }

    #[test]
    fn context_search_keeps_its_byte_budget_on_repetitive_lines() {
        let repeated = "x".repeat(512);
        let lines = vec![(repeated.as_str(), "\n"); 1024];
        let mut needle = vec![repeated.as_str(); 256];
        needle.push("different");
        let mut remaining = MAX_CONTEXT_SEARCH;
        let result = find_line_sequence(
            &lines,
            &needle,
            0,
            &mut remaining,
            &CancellationToken::new(),
        );
        assert_eq!(result, Ok(None));
        assert_eq!(MAX_CONTEXT_SEARCH - remaining, (1024 + 256) * 513 + 10);
        let result = find_line_sequence(&lines, &needle, 0, &mut 1024, &CancellationToken::new());
        assert!(matches!(result, Err(error) if error.contains("search budget")));
    }
}
