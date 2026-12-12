use super::{
    locate_hunks, parse_apply_patch, CancellationToken, ParsedPatchOperation, MAX_CONTEXT_SEARCH,
};

#[test]
fn ordered_placements_agree_with_exhaustive_search() -> Result<(), String> {
    let cancel = CancellationToken::new();
    let patch = "*** Begin Patch\n*** Update File: memo\n@@ a\n-b\n-b\n@@\n-a\n*** End Patch";
    let operations = parse_apply_patch(patch)?;
    let [ParsedPatchOperation::Update { hunks, .. }] = operations.as_slice() else {
        return Err("expected one update".into());
    };
    // Enumerate all anchors and non-overlapping hunks independently of
    // the forward/reverse search. Include overlapping occurrences of b,b.
    for bits in 0..256 {
        let lines = std::array::from_fn::<_, 8, _>(|i| {
            (if bits & (1 << i) == 0 { "a" } else { "b" }, "\n")
        });
        let mut placements = Vec::new();
        for anchor in 0..lines.len() {
            for first in anchor + 1..lines.len() - 1 {
                for last in first + 2..lines.len() {
                    if lines[anchor].0 == "a"
                        && lines[first].0 == "b"
                        && lines[first + 1].0 == "b"
                        && lines[last].0 == "a"
                    {
                        placements.push(vec![first..first + 2, last..last + 1]);
                    }
                }
            }
        }
        let mut budget = MAX_CONTEXT_SEARCH;
        let result = locate_hunks("memo", &lines, hunks, &mut budget, &cancel);
        match placements.as_slice() {
            [] => assert!(
                result.is_err_and(|e| e.contains("no matching")),
                "{bits:08b}"
            ),
            [only] => assert_eq!(&result?, only, "{bits:08b}"),
            _ => assert!(result.is_err_and(|e| e.contains("ambiguous")), "{bits:08b}"),
        }
    }
    Ok(())
}

#[test]
fn patch_round_trips_payload_lines_and_renames() -> Result<(), String> {
    for newline in ["\n", "\r\n"] {
        for text in ["", "café 🍎", "*** End Patch", "@@ marker", "+ - ", " a "] {
            let payload = [
                "*** Begin Patch",
                "*** Add File: note.txt",
                &format!("+{text}"),
                "*** Update File: old.txt",
                "*** Move to: new.txt",
                "@@",
                &format!("-{text}"),
                &format!("+{text}"),
                "*** Delete File: extra.txt",
                "*** End Patch",
            ]
            .join(newline);
            let operations = parse_apply_patch(&payload)?;
            let [add, update, delete] = operations.as_slice() else {
                panic!("expected add, update and delete operations");
            };
            assert_eq!(add.path(), "note.txt");
            assert!(matches!(add, ParsedPatchOperation::Add { lines, .. } if lines == &[text]));
            assert_eq!(update.path(), "old.txt");
            let ParsedPatchOperation::Update { hunks, move_to, .. } = update else {
                panic!("expected update operation");
            };
            assert_eq!(move_to.as_deref(), Some("new.txt"));
            assert_eq!(hunks.len(), 1);
            assert_eq!(
                hunks[0]
                    .lines
                    .iter()
                    .map(|line| (line.kind, line.content.as_str()))
                    .collect::<Vec<_>>(),
                [('-', text), ('+', text)]
            );
            assert_eq!(delete.path(), "extra.txt");
            assert!(matches!(delete, ParsedPatchOperation::Delete { .. }));

            let without_footer = payload
                .strip_suffix("*** End Patch")
                .ok_or("test fixture must end with the footer")?;
            assert!(parse_apply_patch(without_footer).is_err());
        }
    }
    Ok(())
}
