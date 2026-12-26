// SPDX-License-Identifier: Apache-2.0
//! AgSDL's advisory release-range intersection. Only ordinary x.y.z
//! releases and space-separated comparisons can be proven statically.

const MAX: u64 = 999_999_999_999_999_999;

fn release(text: &str) -> Option<[u64; 3]> {
    let mut parts = text.split('.');
    let mut value = [0; 3];
    for part in &mut value {
        let digits = parts.next()?;
        if digits.len() > 18
            || (digits.len() > 1 && digits.starts_with('0'))
            || !digits.bytes().all(|c| c.is_ascii_digit())
        {
            return None;
        }
        *part = digits.parse().ok()?;
    }
    parts.next().is_none().then_some(value)
}

fn successor([a, b, c]: [u64; 3]) -> [u64; 3] {
    if c < MAX {
        [a, b, c + 1]
    } else if b < MAX {
        [a, b + 1, 0]
    } else {
        [a + 1, 0, 0]
    }
}

pub(super) fn warning(request: &str, coverage: &str) -> Option<String> {
    let mut lower = [0; 3];
    let mut upper = [MAX + 1, 0, 0];
    for expression in [request, coverage] {
        if expression == "*" {
            continue;
        }
        if expression.trim_matches(' ').is_empty() {
            return Some("empty version range".into());
        }
        for term in expression.split(' ').filter(|s| !s.is_empty()) {
            let Some((op, version)) = [">=", "<=", "=", ">", "<"]
                .into_iter()
                .find_map(|op| Some((op, release(term.strip_prefix(op)?)?)))
            else {
                return Some("cannot check this version range statically".into());
            };
            if matches!(op, ">" | ">=" | "=") {
                lower = lower.max(if op == ">" {
                    successor(version)
                } else {
                    version
                });
            }
            if matches!(op, "<" | "<=" | "=") {
                upper = upper.min(if op == "<" {
                    version
                } else {
                    successor(version)
                });
            }
        }
    }
    (lower >= upper).then(|| {
        format!(
            "no common release with module range {}",
            super::excerpt(coverage)
        )
    })
}
