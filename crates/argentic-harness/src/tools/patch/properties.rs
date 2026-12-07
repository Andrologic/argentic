use super::{parse_apply_patch, ParsedPatchOperation};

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
