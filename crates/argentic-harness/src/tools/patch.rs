//! Patch parser and hunk application adapted from Andrologic/Macro,
//! src-tauri/src/core/workspace_execution/mod.rs (a13d3bdb, AGPL-3.0-or-later).

use std::collections::HashMap;

use tokio_util::sync::CancellationToken;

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

#[derive(Debug, Clone)]
pub(crate) struct PatchHunk {
    pub(crate) lines: Vec<PatchHunkLine>,
}

#[derive(Debug, Clone)]
pub(crate) struct PatchHunkLine {
    pub(crate) kind: char,
    pub(crate) content: String,
}

pub(crate) fn parse_apply_patch(patch_text: &str) -> Result<Vec<ParsedPatchOperation>, String> {
    let lines: Vec<&str> = patch_text.lines().collect();
    if lines.first().copied() != Some("*** Begin Patch") {
        return Err(String::from(
            "Invalid apply_patch payload: missing '*** Begin Patch' header.",
        ));
    }
    if lines.last().copied() != Some("*** End Patch") {
        return Err(String::from(
            "Invalid apply_patch payload: missing '*** End Patch' footer.",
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
            let mut hunk_lines = Vec::new();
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
                    if !hunk_lines.is_empty() {
                        hunks.push(PatchHunk { lines: hunk_lines });
                        hunk_lines = Vec::new();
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
                hunk_lines.push(PatchHunkLine {
                    kind,
                    content: current[1..].to_string(),
                });
                index += 1;
            }
            if !hunk_lines.is_empty() {
                hunks.push(PatchHunk { lines: hunk_lines });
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
    if content.is_empty() {
        return Ok(vec![("", "")]);
    }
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

pub(crate) fn apply_patch_hunks_to_content(
    path: &str,
    current_content: &str,
    hunks: &[PatchHunk],
    remaining: &mut usize,
    cancel: &CancellationToken,
) -> Result<String, String> {
    let lines = split_text_lines(current_content, cancel)?;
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

    for hunk in hunks {
        let mut old_lines = Vec::new();
        for line in &hunk.lines {
            super::check_cancel(cancel).map_err(|error| error.to_string())?;
            if line.kind != '+' {
                old_lines.push(line.content.as_str());
            }
        }

        let replace_at =
            find_line_sequence(&lines, &old_lines, source_start, remaining, cancel)?
                .ok_or_else(|| format!("Patch hunk could not be applied cleanly to {}.", path))?;
        for &line in &lines[source_start..replace_at] {
            super::check_cancel(cancel).map_err(|error| error.to_string())?;
            push_line(line);
        }
        let replace_end = replace_at + old_lines.len();
        let mut old = lines[replace_at..replace_end].iter().copied();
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
        source_start = replace_end;
    }

    for &line in &lines[source_start..] {
        super::check_cancel(cancel).map_err(|error| error.to_string())?;
        push_line(line);
    }
    if current_content.ends_with('\n') {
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
    fn insertion_only_patch_respects_cancellation() {
        let hunks = [PatchHunk {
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
