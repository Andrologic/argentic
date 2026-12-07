use std::{borrow::Cow, io, ops::Range};

use super::{check_cancel, CancellationToken, MAX_FILE_BYTES};

pub(super) fn replace(
    text: &str,
    old: &str,
    new: &str,
    all: bool,
    cancel: &CancellationToken,
) -> io::Result<String> {
    let source = normalize_endings(text);
    let old = normalize_endings(old);
    let new = normalize_endings(new);
    let length = old.len();
    let exact = || {
        let mut crlf = text
            .match_indices("\r\n")
            .map(|(index, _)| index)
            .peekable();
        let mut removed = 0;
        source.match_indices(old.as_ref()).map(move |(index, _)| {
            let mut original_index = |index| {
                while crlf.peek().is_some_and(|&cr| cr < index + removed) {
                    crlf.next();
                    removed += 1;
                }
                index + removed
            };
            original_index(index)..original_index(index + length)
        })
    };

    let mut matches = exact();
    match matches.next() {
        None => {
            let range = whitespace_match(text, &old, cancel)?;
            replace_ranges(text, &new, [range], cancel)
        }
        Some(first) if all => {
            replace_ranges(text, &new, std::iter::once(first).chain(matches), cancel)
        }
        Some(first) => {
            if let Some(second) = matches.next() {
                let mut locations = Locations::default();
                for range in [first, second].into_iter().chain(matches) {
                    check_cancel(cancel)?;
                    locations.record(text, range.start);
                }
                return Err(
                    locations.ambiguous("exact", " Supply more context or enable replace_all.")
                );
            }
            replace_ranges(text, &new, [first], cancel)
        }
    }
}

fn normalize_endings(text: &str) -> Cow<'_, str> {
    if text.contains("\r\n") {
        Cow::Owned(text.replace("\r\n", "\n"))
    } else {
        Cow::Borrowed(text)
    }
}

fn whitespace_match(text: &str, old: &str, cancel: &CancellationToken) -> io::Result<Range<usize>> {
    let mut first = None;
    let mut locations = Locations::default();
    let mut start = 0;
    let mut remaining = 4 * MAX_FILE_BYTES;
    if !old.trim().is_empty() {
        for line in text.split_inclusive('\n') {
            check_cancel(cancel)?;
            let mut end = start;
            let mut expected = old.split_inclusive('\n').peekable();
            for actual in text[start..].split_inclusive('\n') {
                let Some(line) = expected.next() else {
                    break;
                };
                remaining = remaining.checked_sub(actual.len() + line.len()).ok_or_else(|| {
                    io::Error::other("Whitespace comparison reached its work limit. Read the file and use an exact snippet.")
                })?;
                if line_body(actual).trim_matches([' ', '\t'])
                    != line_body(line).trim_matches([' ', '\t'])
                    || (line.ends_with('\n') && !actual.ends_with('\n'))
                {
                    break;
                }
                end += actual.len();
                // Only count a range after the final expected line was compared.
                if expected.peek().is_none() {
                    if !line.ends_with('\n') {
                        end -= actual.len() - line_body(actual).len();
                    }
                    if first.is_none() {
                        first = Some(start..end);
                    }
                    locations.record(text, start);
                    break;
                }
            }
            start += line.len();
        }
    }
    if locations.count > 1 {
        return Err(locations.ambiguous("whitespace-tolerant", " Supply a unique exact snippet."));
    }
    first.ok_or_else(|| {
        io::Error::other("old_text matched 0 locations. Read the file and copy the exact text without line-number prefixes.")
    })
}

fn line_body(line: &str) -> &str {
    line.strip_suffix("\r\n")
        .or_else(|| line.strip_suffix('\n'))
        .unwrap_or(line)
}

#[derive(Default)]
struct Locations {
    count: usize,
    lines: Vec<usize>,
    scanned: usize,
    newlines: usize,
}

impl Locations {
    fn record(&mut self, text: &str, start: usize) {
        self.count += 1;
        if self.lines.len() < 12 {
            self.newlines += text.as_bytes()[self.scanned..start]
                .iter()
                .filter(|&&byte| byte == b'\n')
                .count();
            self.scanned = start;
            self.lines.push(self.newlines + 1);
        }
    }

    fn ambiguous(&self, kind: &str, guidance: &str) -> io::Error {
        let mut lines = self
            .lines
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        if self.count > self.lines.len() {
            lines.push_str(", …");
        }
        io::Error::other(format!(
            "old_text matched {} locations ({kind}) on lines {lines}.{guidance}",
            self.count
        ))
    }
}

fn replace_ranges(
    text: &str,
    replacement: &str,
    ranges: impl IntoIterator<Item = Range<usize>>,
    cancel: &CancellationToken,
) -> io::Result<String> {
    let mut updated = String::new();
    let mut start = 0;
    let default_ending = if text
        .split_inclusive('\n')
        .next()
        .is_some_and(|line| line.ends_with("\r\n"))
    {
        "\r\n"
    } else {
        "\n"
    };
    for range in ranges {
        check_cancel(cancel)?;
        append(&mut updated, &text[start..range.start])?;
        let mut endings = text[range.clone()]
            .split_inclusive('\n')
            .filter(|line| line.ends_with('\n'));
        let mut ending = default_ending;
        let mut parts = replacement.split('\n');
        if let Some(part) = parts.next() {
            append(&mut updated, part)?;
        }
        for part in parts {
            if let Some(line) = endings.next() {
                ending = if line.ends_with("\r\n") { "\r\n" } else { "\n" };
            }
            append(&mut updated, ending)?;
            append(&mut updated, part)?;
        }
        start = range.end;
    }
    append(&mut updated, &text[start..])?;
    Ok(updated)
}

fn append(text: &mut String, part: &str) -> io::Result<()> {
    if text.len() + part.len() > MAX_FILE_BYTES {
        return Err(io::Error::other("File exceeds the 8 MiB mutation budget"));
    }
    text.push_str(part);
    Ok(())
}
