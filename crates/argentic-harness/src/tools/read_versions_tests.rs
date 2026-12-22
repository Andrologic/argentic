#![allow(clippy::unwrap_used)]

use super::*;
use crate::policy::{Preset, Rule};
use std::fs;

fn registry(path: &Path, rules: &[Rule]) -> Registry {
    let root = path.canonicalize().unwrap();
    let policy = Policy::compile_rules(&root, None, Some(Preset::Workspace), None, rules).unwrap();
    Registry::new(&[root], policy, json!(true))
        .unwrap()
        .with_writes()
}

async fn invoke(
    registry: &Arc<Registry>,
    output: &ToolOutput,
    name: &str,
    args: Value,
) -> Result<Page, String> {
    registry
        .execute(
            ToolCall {
                id: name.into(),
                name: name.into(),
                arguments: args.to_string(),
            },
            CancellationToken::new(),
            &TaskTracker::new(),
            output,
            &crate::config::Settings::default(),
        )
        .await
}

#[tokio::test]
async fn redaction_and_an_out_of_range_offset_do_not_count_as_full_views() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    let registry = Arc::new(registry(dir.path(), &[]));
    let credential = "synthetic-provider-credential";
    let output = ToolOutput::for_work(Some(credential));
    fs::write(&file, credential).unwrap();
    let page = invoke(&registry, &output, "read", json!({"path":"notes"}))
        .await
        .unwrap();
    assert!(page.text.contains("[redacted]") && !page.text.contains(credential));
    let write = json!({"path":"notes","content":"new"});
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    fs::write(&file, "").unwrap();
    invoke(
        &registry,
        &output,
        "read",
        json!({"path":"notes","offset":3}),
    )
    .await
    .unwrap();
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    invoke(&registry, &output, "read", json!({"path":"notes"}))
        .await
        .unwrap();
    invoke(&registry, &output, "write", write).await.unwrap();
}

#[tokio::test]
async fn a_full_read_must_reach_the_model_before_the_first_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    fs::write(&file, "original").unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let output = ToolOutput::for_work(None);
    let read = json!({"path":"notes"});
    let write = json!({"path":"notes","content":"new"});
    output.begin_tool_batch(false);
    invoke(&registry, &output, "read", read.clone())
        .await
        .unwrap();
    let error = invoke(&registry, &output, "write", write.clone())
        .await
        .unwrap_err();
    assert!(error.contains("later turn"), "{error}");
    output.begin_tool_batch(false); // The first exchange was omitted before delivery.
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    assert_eq!(fs::read_to_string(&file).unwrap(), "original");
    invoke(&registry, &output, "read", read).await.unwrap();
    output.begin_tool_batch(true);
    invoke(&registry, &output, "write", write).await.unwrap();
    assert_eq!(fs::read_to_string(file).unwrap(), "new");
}

#[tokio::test]
async fn exhausted_reads_neither_create_a_first_view_nor_refresh_an_existing_one() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let mut output = ToolOutput::for_work(None);
    let known = dir.path().join("known");
    fs::write(&known, "original").unwrap();
    output.begin_tool_batch(false);
    invoke(&registry, &output, "read", json!({"path":"known"}))
        .await
        .unwrap();
    output.begin_tool_batch(true);
    output.budget_reads(Some(0), 2, 0);
    for path in ["known", "unseen"] {
        fs::write(dir.path().join(path), "external change").unwrap();
        let error = invoke(&registry, &output, "read", json!({"path":path}))
            .await
            .unwrap_err();
        assert!(error.contains("Read budget exhausted"), "{error}");
    }

    output.begin_tool_batch(true);
    let write = |path: &str| json!({"path":path, "content":"replacement"});
    let error = invoke(&registry, &output, "write", write("known"))
        .await
        .unwrap_err();
    assert!(error.contains("changed since the last read"), "{error}");
    assert_eq!(fs::read_to_string(known).unwrap(), "external change");
    // The existing contract permits a write when no revision was ever seen.
    invoke(&registry, &output, "write", write("unseen"))
        .await
        .unwrap();
    assert_eq!(
        fs::read_to_string(dir.path().join("unseen")).unwrap(),
        "replacement"
    );
}

#[tokio::test]
async fn parallel_and_overlapping_pages_cannot_hide_a_gap_or_a_new_revision() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    fs::write(&file, "α\r\nβ\r\nγ\r\nδ").unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let output = ToolOutput::for_work(None);
    let read = |offset, limit| json!({"path":"notes","offset":offset,"limit":limit});
    let write = json!({"path":"notes","content":"new"});
    output.begin_tool_batch(false);
    for (offset, limit) in [(4, 1), (1, 2), (2, 1)] {
        invoke(&registry, &output, "read", read(offset, limit))
            .await
            .unwrap();
    }
    output.begin_tool_batch(true);
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    // Completing a gap with a different revision must not unlock either file.
    fs::write(&file, "alpha\r\nβ\r\nγ\r\nδ").unwrap();
    invoke(&registry, &output, "read", read(3, 1))
        .await
        .unwrap();
    output.begin_tool_batch(true);
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    for (offset, limit) in [(4, 1), (1, 2)] {
        invoke(&registry, &output, "read", read(offset, limit))
            .await
            .unwrap();
    }
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    output.begin_tool_batch(true);
    invoke(&registry, &output, "write", write).await.unwrap();
    assert_eq!(fs::read_to_string(file).unwrap(), "new");
}

#[tokio::test]
async fn targeted_changes_preserve_unseen_lines_and_do_not_grant_an_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a"), "first\nunseen\n").unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let output = ToolOutput::for_work(None);
    invoke(&registry, &output, "read", json!({"path":"a","limit":1}))
        .await
        .unwrap();
    invoke(
        &registry,
        &output,
        "edit",
        json!({"path":"a","old_text":"first","new_text":"second"}),
    )
    .await
    .unwrap();
    assert!(invoke(
        &registry,
        &output,
        "write",
        json!({"path":"a","content":"lost"})
    )
    .await
    .is_err());
    let patch =
        "*** Begin Patch\n*** Update File: a\n*** Move to: b\n@@\n-second\n+third\n*** End Patch";
    invoke(
        &registry,
        &output,
        "apply_patch",
        json!({"patch_text":patch}),
    )
    .await
    .unwrap();
    let write = json!({"path":"b","content":"final"});
    let error = invoke(&registry, &output, "write", write.clone())
        .await
        .unwrap_err();
    assert!(error.contains("apply_patch"), "{error}");
    assert_eq!(
        fs::read_to_string(dir.path().join("b")).unwrap(),
        "third\nunseen\n"
    );
    invoke(&registry, &output, "read", json!({"path":"b"}))
        .await
        .unwrap();
    invoke(&registry, &output, "write", write).await.unwrap();
}

#[tokio::test]
async fn bounded_cursor_pages_cover_a_long_utf8_line_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let original = "🌱é漢".repeat(2200);
    fs::write(dir.path().join("notes"), &original).unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let mut output = ToolOutput::for_work(None);
    let mut read = json!({"path":"notes","line_numbers":false});
    let write = json!({"path":"notes","content":"final"});
    let mut seen = String::new();
    for index in 0..64 {
        output.begin_tool_batch(index != 0);
        output.budget_reads(Some(4096), 2, 0);
        let page = invoke(&registry, &output, "read", read.clone())
            .await
            .unwrap();
        assert!(page.text.len() <= 1024);
        let Some(cursor) = page.next_cursor else {
            seen.push_str(&page.text);
            break;
        };
        let (body, notice) = page.text.split_once("\n[Page truncated.").unwrap();
        assert!(
            notice.contains("19800 bytes") && notice.contains("grep") && notice.contains("include")
        );
        assert!(!body.is_empty());
        seen.push_str(body);
        read["cursor"] = cursor.into();
        assert!(invoke(&registry, &output, "write", write.clone())
            .await
            .is_err());
    }
    assert_eq!(seen, original);
    output.begin_tool_batch(true);
    invoke(&registry, &output, "write", write).await.unwrap();
}

#[tokio::test]
async fn two_revisions_in_one_read_batch_need_an_unambiguous_follow_up_read() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    let registry = Arc::new(registry(dir.path(), &[]));
    let output = ToolOutput::for_work(None);
    let read = json!({"path":"notes"});
    let write = json!({"path":"notes","content":"merged"});
    output.begin_tool_batch(false);
    fs::write(&file, "first").unwrap();
    invoke(&registry, &output, "read", read.clone())
        .await
        .unwrap();
    fs::write(&file, "second version").unwrap();
    invoke(&registry, &output, "read", read.clone())
        .await
        .unwrap();
    output.begin_tool_batch(true);
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    assert_eq!(fs::read_to_string(&file).unwrap(), "second version");
    invoke(&registry, &output, "read", read).await.unwrap();
    output.begin_tool_batch(true);
    invoke(&registry, &output, "write", write).await.unwrap();
    assert_eq!(fs::read_to_string(file).unwrap(), "merged");
}

#[tokio::test]
async fn overflowing_the_observation_cache_requires_a_reread_only_for_evicted_paths() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    fs::write(&file, "first").unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let output = ToolOutput::for_work(None);
    let read = json!({"path":"notes"});
    let write = json!({"path":"notes","content":"merged"});
    invoke(&registry, &output, "read", read.clone())
        .await
        .unwrap();
    fs::write(&file, "another version").unwrap();
    let root = dir.path().canonicalize().unwrap();
    let metadata = cap_std::fs::Metadata::from_file(&fs::File::open(&file).unwrap()).unwrap();
    for index in 0..1024 {
        output
            .read_versions
            .as_ref()
            .unwrap()
            .record(
                root.join(format!("another-{index}")),
                metadata.clone(),
                false,
                0..0,
                0,
            )
            .unwrap();
    }
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    assert_eq!(fs::read_to_string(&file).unwrap(), "another version");
    invoke(
        &registry,
        &output,
        "write",
        json!({"path":"new","content":"created"}),
    )
    .await
    .unwrap();
    invoke(&registry, &output, "read", read).await.unwrap();
    invoke(&registry, &output, "write", write).await.unwrap();
    assert_eq!(fs::read_to_string(&file).unwrap(), "merged");
}

#[tokio::test]
async fn write_rejects_an_external_replacement_until_a_successful_reread() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    fs::write(&file, "first\nline two\n").unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let output = ToolOutput::for_work(None);
    let read = json!({"path":"/workspace/./notes","limit":1});
    let write = json!({"path":"notes","content":"revised"});
    let page = invoke(&registry, &output, "read", read.clone())
        .await
        .unwrap();
    assert!(page.text.contains("first"));
    let replacement = dir.path().join("replacement");
    fs::write(&replacement, "third\nline two\n").unwrap();
    fs::rename(replacement, &file).unwrap();

    let stale = invoke(&registry, &output, "write", write.clone())
        .await
        .unwrap_err();
    assert!(stale.contains("read"), "{stale}");
    assert_eq!(fs::read_to_string(&file).unwrap(), "third\nline two\n");
    let mut continuation = read.clone();
    continuation["cursor"] = page.next_cursor.unwrap().into();
    assert!(invoke(&registry, &output, "read", continuation)
        .await
        .is_err());
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());

    let page = invoke(&registry, &output, "read", read.clone())
        .await
        .unwrap();
    assert!(page.text.contains("third"));
    let partial = invoke(&registry, &output, "write", write.clone())
        .await
        .unwrap_err();
    assert!(partial.contains("edit"), "{partial}");
    let mut continuation = read;
    continuation["cursor"] = page.next_cursor.unwrap().into();
    invoke(&registry, &output, "read", continuation)
        .await
        .unwrap();
    invoke(&registry, &output, "write", write).await.unwrap();
    assert_eq!(fs::read_to_string(&file).unwrap(), "revised");
    assert_eq!(
        output
            .publication_report_store()
            .unwrap()
            .summary()
            .failed_operations,
        0
    );
}

#[tokio::test]
async fn empty_offsets_and_continuations_cannot_refresh_an_unseen_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    fs::write(&file, "one\ntwo\nthree\n").unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let output = ToolOutput::for_work(None);
    let mut read = json!({"path":"notes","offset":2,"limit":1});
    let write = json!({"path":"notes","content":"new"});
    let page = invoke(&registry, &output, "read", read.clone())
        .await
        .unwrap();
    read["cursor"] = page.next_cursor.unwrap().into();
    let last = invoke(&registry, &output, "read", read.clone())
        .await
        .unwrap();
    assert!(last.text.contains("three"));
    fs::write(&file, "changed prefix\ntwo\nthree\n").unwrap();
    let stale = invoke(&registry, &output, "read", read).await.unwrap_err();
    assert!(stale.contains("without a cursor"), "{stale}");
    let empty = invoke(
        &registry,
        &output,
        "read",
        json!({"path":"notes","offset":99}),
    )
    .await
    .unwrap();
    assert!(empty.text.contains("past the end"));
    assert!(invoke(&registry, &output, "write", write).await.is_err());
    assert_eq!(
        fs::read_to_string(file).unwrap(),
        "changed prefix\ntwo\nthree\n"
    );
}

#[tokio::test]
async fn a_move_carries_the_source_version_and_tracks_the_vacated_path() {
    for changed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("a");
        let destination = dir.path().join("b");
        fs::write(&source, "first\n").unwrap();
        let registry = Arc::new(registry(dir.path(), &[]));
        let output = ToolOutput::for_work(None);
        invoke(&registry, &output, "read", json!({"path":"a"}))
            .await
            .unwrap();
        if changed {
            fs::write(&source, "first\nexternal\n").unwrap();
        }
        let patch = "*** Begin Patch\n*** Update File: a\n*** Move to: b\n@@\n-first\n+second\n*** End Patch";
        invoke(
            &registry,
            &output,
            "apply_patch",
            json!({"patch_text":patch}),
        )
        .await
        .unwrap();
        assert!(!source.exists());
        let write_b = json!({"path":"b","content":"final"});
        if changed {
            assert!(invoke(&registry, &output, "write", write_b.clone())
                .await
                .is_err());
            assert_eq!(
                fs::read_to_string(&destination).unwrap(),
                "second\nexternal\n"
            );
            invoke(&registry, &output, "read", json!({"path":"b"}))
                .await
                .unwrap();
        }
        invoke(&registry, &output, "write", write_b).await.unwrap();
        assert_eq!(fs::read_to_string(destination).unwrap(), "final");
        let write_a = json!({"path":"a","content":"new"});
        if changed {
            fs::write(&source, "another file").unwrap();
            assert!(invoke(&registry, &output, "write", write_a).await.is_err());
            assert_eq!(fs::read_to_string(source).unwrap(), "another file");
        } else {
            invoke(&registry, &output, "write", write_a).await.unwrap();
            assert_eq!(fs::read_to_string(source).unwrap(), "new");
        }
    }
}

#[tokio::test]
async fn other_works_and_delegates_cannot_refresh_a_parents_read() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    fs::write(&file, "first").unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let output = ToolOutput::for_work(None);
    let read = json!({"path":"notes"});
    let write = json!({"path":"notes","content":"new"});
    invoke(&registry, &output, "read", read.clone())
        .await
        .unwrap();
    fs::write(&file, "external change").unwrap();
    // Delegates share the output budget, but a child's read cannot refresh the parent.
    let child = Arc::new(registry.read_only_child().unwrap());
    invoke(&child, &output, "read", read).await.unwrap();
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    invoke(
        &registry,
        &ToolOutput::for_work(None),
        "write",
        write.clone(),
    )
    .await
    .unwrap();
    assert_eq!(fs::read_to_string(&file).unwrap(), "new");
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    invoke(&registry, &ToolOutput::default(), "write", write)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_denied_read_does_not_prevent_a_write_only_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    fs::write(&file, [0xff]).unwrap();
    let registry = Arc::new(registry(
        dir.path(),
        &[Rule {
            action: Action::Read,
            effect: Effect::Deny,
            pattern: Some("notes".into()),
        }],
    ));
    let output = ToolOutput::for_work(None);
    assert!(invoke(&registry, &output, "read", json!({"path":"notes"}))
        .await
        .is_err());
    let write = json!({"path":"notes","content":"new"});
    invoke(&registry, &output, "write", write.clone())
        .await
        .unwrap();
    fs::write(&file, "external change").unwrap();
    invoke(&registry, &output, "write", write).await.unwrap();
    assert_eq!(fs::read_to_string(file).unwrap(), "new");
}

#[tokio::test]
async fn native_mutations_keep_a_read_current_but_do_not_adopt_external_edits() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    fs::write(&file, "first").unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let output = ToolOutput::for_work(None);
    let write = json!({"path":"notes","content":"second"});
    let edit = json!({"path":"notes","old_text":"second","new_text":"third"});
    invoke(&registry, &output, "read", json!({"path":"notes"}))
        .await
        .unwrap();
    invoke(&registry, &output, "write", write.clone())
        .await
        .unwrap();
    invoke(&registry, &output, "write", write.clone())
        .await
        .unwrap();
    invoke(&registry, &output, "edit", edit.clone())
        .await
        .unwrap();
    invoke(&registry, &output, "write", write.clone())
        .await
        .unwrap();
    fs::write(&file, "second and external").unwrap();
    invoke(&registry, &output, "edit", edit).await.unwrap();
    assert!(invoke(&registry, &output, "write", write).await.is_err());
    assert_eq!(fs::read_to_string(file).unwrap(), "third and external");
}

#[tokio::test]
async fn a_change_just_after_publication_is_not_the_version_we_wrote() {
    struct Journal(PathBuf);

    #[async_trait::async_trait]
    impl PublicationJournal for Journal {
        async fn begin(&self, _: usize) -> Result<(), String> {
            Ok(())
        }

        fn after_change(&self, _: usize) {
            fs::write(&self.0, "external change").unwrap();
        }

        async fn settle(&self, _: Option<PublicationSummary>) -> Result<(), String> {
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    fs::write(&file, "first").unwrap();
    let registry = Arc::new(
        registry(dir.path(), &[]).with_publication_journal(Arc::new(Journal(file.clone()))),
    );
    let output = ToolOutput::for_work(None);
    let write = json!({"path":"notes","content":"second"});
    invoke(&registry, &output, "read", json!({"path":"notes"}))
        .await
        .unwrap();
    invoke(&registry, &output, "write", write.clone())
        .await
        .unwrap();
    let error = invoke(&registry, &output, "write", write)
        .await
        .unwrap_err();
    assert!(error.contains("changed since"), "{error}");
    assert_eq!(fs::read_to_string(file).unwrap(), "external change");
}

#[tokio::test]
async fn write_does_not_restore_an_external_deletion_but_patch_can_explicitly_recreate() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    fs::write(&file, "first").unwrap();
    let registry = Arc::new(registry(dir.path(), &[]));
    let output = ToolOutput::for_work(None);
    let write = json!({"path":"notes","content":"new"});
    invoke(&registry, &output, "read", json!({"path":"notes"}))
        .await
        .unwrap();
    fs::remove_file(&file).unwrap();
    let error = invoke(&registry, &output, "write", write.clone())
        .await
        .unwrap_err();
    assert!(error.contains("Add File"), "{error}");
    assert!(!file.exists());
    fs::write(&file, "externally recreated").unwrap();
    assert!(invoke(&registry, &output, "write", write.clone())
        .await
        .is_err());
    assert_eq!(fs::read_to_string(&file).unwrap(), "externally recreated");
    fs::remove_file(&file).unwrap();
    let add = "*** Begin Patch\n*** Add File: notes\n+restored\n*** End Patch";
    invoke(&registry, &output, "apply_patch", json!({"patch_text":add}))
        .await
        .unwrap();
    invoke(&registry, &output, "write", write).await.unwrap();
    assert_eq!(fs::read_to_string(file).unwrap(), "new");
}

#[tokio::test]
async fn versions_follow_the_resolved_file_across_overlapping_roots() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let nested = root.join("nested");
    fs::create_dir(&nested).unwrap();
    fs::write(root.join("notes"), "other").unwrap();
    let file = nested.join("notes");
    fs::write(&file, "first").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("notes", nested.join("alias")).unwrap();
    let policy = Policy::compile_rules(&root, None, Some(Preset::Workspace), None, &[]).unwrap();
    let registry = Arc::new(
        Registry::new(&[root, nested], policy, json!(true))
            .unwrap()
            .with_writes(),
    );
    let output = ToolOutput::for_work(None);
    let path = if cfg!(unix) { "alias" } else { "notes" };
    invoke(&registry, &output, "read", json!({"root":1,"path":path}))
        .await
        .unwrap();
    fs::write(&file, "external change").unwrap();
    invoke(
        &registry,
        &output,
        "write",
        json!({"path":"notes","content":"updated"}),
    )
    .await
    .unwrap();
    let write = json!({"path":"/workspace/nested/./notes","content":"new"});
    assert!(invoke(&registry, &output, "write", write).await.is_err());
    assert_eq!(fs::read_to_string(file).unwrap(), "external change");
}
