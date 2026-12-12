use std::{path::Path, sync::Arc};

use argentic_harness::{
    config::{Layer, Settings},
    policy::{Effect, PathGlob, Preset, ReadPolicy, ReadRule},
    providers::ToolCall,
    tools::{Page, Registry},
};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

fn registry(dir: &Path, rules: &[ReadRule]) -> Arc<Registry> {
    let workspace = dir.canonicalize().unwrap();
    let policy =
        ReadPolicy::compile(&workspace, None, Some(Preset::ReadOnly), None, rules).unwrap();
    Arc::new(Registry::new(&[workspace], policy, json!({"type":"object"})).unwrap())
}

async fn tool(registry: &Arc<Registry>, name: &str, arguments: Value) -> Result<Page, String> {
    registry
        .read_tool(
            ToolCall {
                id: "call".into(),
                name: name.into(),
                arguments: arguments.to_string(),
            },
            CancellationToken::new(),
        )
        .await
}

#[test]
fn glob_stars_respect_slash_and_other_characters_are_literal() {
    let single = PathGlob::compile("src/*.rs").unwrap();
    assert!(single.matches("src/main.rs"));
    assert!(!single.matches("src/sub/main.rs"));
    assert!(PathGlob::compile("src/**.rs")
        .unwrap()
        .matches("src/sub/main.rs"));
    assert!(PathGlob::compile("a[?]").unwrap().matches("a[?]"));
    assert!(!PathGlob::compile("*").unwrap().matches("a/b"));
    assert!(PathGlob::compile("**").unwrap().matches("a/b"));
}

#[test]
fn policy_takes_most_restrictive_rule_then_preset_and_zone() {
    let root = std::env::current_dir().unwrap();
    let rules = [
        ReadRule {
            pattern: Some("private/**".into()),
            effect: Effect::Allow,
        },
        ReadRule {
            pattern: Some("private/*.txt".into()),
            effect: Effect::Ask,
        },
        ReadRule {
            pattern: Some("private/blocked.txt".into()),
            effect: Effect::Deny,
        },
    ];
    let policy = ReadPolicy::compile(&root, None, Some(Preset::ReadOnly), None, &rules).unwrap();
    assert_eq!(
        policy.evaluate(&root.join("private/blocked.txt"), true),
        Effect::Deny
    );
    assert_eq!(
        policy.evaluate(&root.join("private/review.txt"), true),
        Effect::Ask
    );
    assert!(!policy.allows(&root.join("private/review.txt"), true));
    assert!(policy.allows(&root.join("private/pages/review.txt"), true));
    assert!(policy.allows(&root.join("other"), true));
    assert!(!policy.allows(&root.join("other"), false));
    let denied = ReadPolicy::compile(&root, None, None, Some(true), &[]).unwrap();
    assert!(!denied.allows(&root.join("other"), true));
    assert!(!denied.allows(&root.join("other"), false));
}

#[test]
fn settings_reject_unknown_fields_and_project_expansion() {
    let host = json!({"maxTurns":10.0});
    let user = json!({"maxParallelReads": 2});
    let settings = Settings::resolve(&host, &user, &json!({"maxTurns":3})).unwrap();
    assert_eq!(settings.get("maxTurns"), Some((3, Layer::Project)));
    assert_eq!(settings.get("maxParallelReads"), Some((2, Layer::User)));
    assert_eq!(
        settings.get("maxOutputTokens"),
        Some((16_384, Layer::Default))
    );
    assert!(Settings::resolve(&host, &user, &json!({"maxTurns":11})).is_err());
    assert!(Settings::resolve(&host, &user, &json!({"maxTurnz":3})).is_err());
    assert!(Settings::resolve(&host, &user, &json!({"cancelGraceMs":-1})).is_err());
    assert!(Settings::resolve(&host, &user, &json!({"maxTurns":0})).is_err());
}

#[tokio::test]
async fn relative_tool_paths_cannot_escape() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let outside = dir.path().join("secret.txt");
    std::fs::write(&outside, "secret").unwrap();
    let registry = registry(&workspace, &[]);
    for path in [
        "../secret.txt",
        "sub/../secret.txt",
        "C:/secret.txt",
        "/secret.txt",
    ] {
        assert!(
            tool(&registry, "read", json!({"path":path})).await.is_err(),
            "{path}"
        );
    }
    assert!(tool(&registry, "read", json!({"path":outside}))
        .await
        .is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn read_and_scan_refuse_symlink_and_hard_link_aliases() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let outside = dir.path().join("secret.txt");
    std::fs::write(&outside, "secret").unwrap();
    symlink(&outside, workspace.join("file-link")).unwrap();
    symlink(dir.path(), workspace.join("directory-link")).unwrap();
    std::fs::hard_link(&outside, workspace.join("hard-link")).unwrap();
    let registry = registry(&workspace, &[]);
    for path in ["file-link", "directory-link/secret.txt", "hard-link"] {
        assert!(
            tool(&registry, "read", json!({"path":path})).await.is_err(),
            "{path}"
        );
    }
    assert!(tool(&registry, "grep", json!({"pattern":"secret"}))
        .await
        .unwrap()
        .text
        .is_empty());
}

#[tokio::test]
async fn scan_does_not_expose_denied_names_or_content() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    std::fs::write(dir.path().join("sub/yes.txt"), "first\nneedle\n").unwrap();
    std::fs::write(dir.path().join("sub/no.txt"), "needle\n").unwrap();
    let registry = registry(
        dir.path(),
        &[ReadRule {
            pattern: Some("sub/no.txt".into()),
            effect: Effect::Deny,
        }],
    );
    assert_eq!(
        tool(&registry, "list", json!({"path":"sub"}))
            .await
            .unwrap()
            .text,
        "sub/yes.txt\n"
    );
    assert_eq!(
        tool(&registry, "glob", json!({"pattern":"**.txt"}))
            .await
            .unwrap()
            .text,
        "sub/yes.txt\n"
    );
    assert_eq!(
        tool(&registry, "grep", json!({"pattern":"needle"}))
            .await
            .unwrap()
            .text,
        "sub/yes.txt:2:needle\n"
    );
}

#[tokio::test]
async fn grep_compacts_large_results_and_resumes_with_a_larger_limit() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(".data"), "matching row\n".repeat(5000)).unwrap();
    let registry = registry(dir.path(), &[]);
    let mut args = json!({"pattern":"matching", "include_ignored":true});
    let first = tool(&registry, "grep", args.clone()).await.unwrap();
    let (body, notice) = first.text.split_once("[Page truncated.").unwrap();
    assert_eq!(body.lines().count(), 64);
    assert!(notice.contains("5000 result lines"));
    assert!(notice.contains("next_cursor as cursor"));
    let expected: String = (1..=5000)
        .map(|n| format!(".data:{n}:matching row\n"))
        .collect();
    assert_eq!(
        std::fs::read_to_string(first.overflow.unwrap().path()).unwrap(),
        expected
    );

    let mut collected = body.to_owned();
    let mut next = first.next_cursor;
    args["limit"] = json!(1000);
    while let Some(cursor) = next {
        args["cursor"] = json!(cursor);
        let page = tool(&registry, "grep", args.clone()).await.unwrap();
        assert!(page.overflow.is_none());
        if page.next_cursor.is_some() {
            let (body, _) = page.text.split_once("[Page truncated.").unwrap();
            assert_eq!(body.lines().count(), 1000);
            collected.push_str(body);
        } else {
            collected.push_str(&page.text);
        }
        assert!(expected.starts_with(&collected));
        next = page.next_cursor;
    }
    assert_eq!(collected, expected);
}

#[tokio::test]
async fn grep_keeps_long_context_lines_whole_across_compact_pages() {
    let dir = tempfile::tempdir().unwrap();
    let long = "é".repeat(900);
    let content = format!("{long}\nmatch\n{long}\n{long}\nmatch\n{long}\n");
    std::fs::write(dir.path().join("data"), content).unwrap();
    let registry = registry(dir.path(), &[]);
    let mut args = json!({"pattern":"match", "context":1});
    let first = tool(&registry, "grep", args.clone()).await.unwrap();
    let (body, _) = first.text.split_once("[Page truncated.").unwrap();
    assert_eq!(
        body,
        format!("data:1-{long}\ndata:2:match\ndata:3-{long}\n")
    );
    args["cursor"] = json!(first.next_cursor.unwrap());
    let second = tool(&registry, "grep", args).await.unwrap();
    assert_eq!(
        second.text,
        format!("data:4-{long}\ndata:5:match\ndata:6-{long}\n")
    );
    assert!(second.next_cursor.is_none());
}

#[tokio::test]
async fn output_caps_spill_and_paginate_with_utf8_progress() {
    let dir = tempfile::tempdir().unwrap();
    let content = format!("{}\n{}", "€".repeat(20_000), "x\n".repeat(3000));
    std::fs::write(dir.path().join("long.txt"), &content).unwrap();
    let registry = registry(dir.path(), &[]);
    let mut page = tool(
        &registry,
        "read",
        json!({"path":"long.txt","line_numbers":false}),
    )
    .await
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(page.overflow.take().unwrap().path()).unwrap(),
        content
    );
    let mut reassembled = String::new();
    loop {
        assert!(page.text.len() <= 50 * 1024);
        assert!(page.text.lines().count() <= 2000);
        let Some(cursor) = page.next_cursor else {
            reassembled.push_str(&page.text);
            break;
        };
        let (body, notice) = page.text.rsplit_once('\n').unwrap();
        assert!(notice.starts_with("[Page truncated."));
        reassembled.push_str(body);
        // File pages add a newline before the notice only when the page ends mid-line.
        if content[reassembled.len()..].starts_with('\n') {
            reassembled.push('\n');
        }
        assert!(tool(&registry, "list", json!({"cursor":cursor}))
            .await
            .is_err());
        page = tool(
            &registry,
            "read",
            json!({"path":"long.txt","line_numbers":false,"cursor":cursor}),
        )
        .await
        .unwrap();
    }
    assert_eq!(reassembled, content);
}

#[tokio::test]
async fn read_returns_line_ranges_and_binary_notices() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("text"), "first\r\n\r\nthird\r\nfourth").unwrap();
    std::fs::write(dir.path().join("pixel"), b"\x89PNG\r\n\x1a\n").unwrap();
    std::fs::write(dir.path().join("binary"), b"binary\0").unwrap();
    let registry = registry(dir.path(), &[]);
    let page = tool(
        &registry,
        "read",
        json!({"path":"text", "offset":2, "limit":2}),
    )
    .await
    .unwrap();
    assert!(page.text.starts_with("2\t\n3\tthird\n[Page truncated."));
    let cursor = page.next_cursor.unwrap();
    assert!(tool(
        &registry,
        "read",
        json!({"path":"text","offset":1,"cursor":cursor})
    )
    .await
    .is_err());
    let last = tool(
        &registry,
        "read",
        json!({"path":"text","offset":2,"cursor":cursor}),
    )
    .await
    .unwrap();
    assert_eq!(last.text, "4\tfourth");
    assert!(last.next_cursor.is_none());
    assert_eq!(
        tool(
            &registry,
            "read",
            json!({"path":"text","offset":3,"line_numbers":false})
        )
        .await
        .unwrap()
        .text,
        "third\nfourth"
    );
    assert!(tool(&registry, "read", json!({"path":"text","offset":9}))
        .await
        .unwrap()
        .text
        .contains("past the end"));
    assert!(tool(&registry, "read", json!({"path":"pixel"}))
        .await
        .unwrap()
        .text
        .contains("Image file"));
    assert!(tool(&registry, "read", json!({"path":"binary"}))
        .await
        .unwrap()
        .text
        .contains("Binary or non-UTF-8"));

    let mut large = std::fs::File::create(dir.path().join("large")).unwrap();
    use std::io::Write;
    let chunk = "large text sample\n".repeat(4096);
    for _ in 0..120 {
        large.write_all(chunk.as_bytes()).unwrap();
    }
    let page = tool(&registry, "read", json!({"path":"large","limit":1}))
        .await
        .unwrap();
    assert!(page.text.starts_with("1\tlarge text sample"));
    assert!(page.text.contains("8 MiB file limit"));
    assert!(page.next_cursor.is_some());
    let page = tool(&registry, "read", json!({"path":"large","offset":470_000}))
        .await
        .unwrap();
    assert_eq!(
        page.text.trim(),
        "[Read offset is past the 8 MiB file limit.]"
    );
    assert!(page.next_cursor.is_none());
}

#[tokio::test]
async fn search_ignore_precedence_and_policy_match_on_all_directory_tools() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for folder in [".git/info", ".github", ".next", "src", "target"] {
        std::fs::create_dir_all(root.join(folder)).unwrap();
    }
    for path in [
        "top.rs",
        ".dot.rs",
        ".env.example",
        ".next/hidden.rs",
        "target/build.rs",
        "ignored.rs",
        "excluded.rs",
        "subtree-only.rs",
        "src/local.rs",
        "src/keep.rs",
        "src/default.rs",
        "src/overridden.rs",
        "src/drop.tmp.rs",
        "src/denied.rs",
        "src/subtree-only.rs",
        ".git/info/secret.rs",
    ] {
        std::fs::write(root.join(path), "needle\n").unwrap();
    }
    for (name, rules) in [
        (".gitignore", "/ignored.rs\n*.rs.tmp\n"),
        (".ignore", "overridden.rs\n!.dot.rs\n"),
        (".git/info/exclude", "excluded.rs\nlocal.rs\n"),
        (
            "src/.gitignore",
            "/subtree-only.rs\n!overridden.rs\n!local.rs\n",
        ),
        ("src/.ignore", "*.tmp.rs\n"),
    ] {
        std::fs::write(root.join(name), rules).unwrap();
    }
    let deny = ReadRule {
        pattern: Some("src/denied.rs".into()),
        effect: Effect::Deny,
    };
    let registry = registry(root, std::slice::from_ref(&deny));
    let list = tool(&registry, "list", json!({})).await.unwrap();
    assert_eq!(
        list.text,
        ".dot.rs\n.env.example\n.github\n.gitignore\n.ignore\n.next\nsrc\nsubtree-only.rs\ntarget\ntop.rs\n"
    );
    let expected = [
        ".dot.rs",
        "src/default.rs",
        "src/keep.rs",
        "src/local.rs",
        "subtree-only.rs",
        "target/build.rs",
        "top.rs",
    ];
    let glob = tool(&registry, "glob", json!({"pattern":"**/*.rs"}))
        .await
        .unwrap();
    assert_eq!(glob.text.lines().collect::<Vec<_>>(), expected);
    let grep = tool(&registry, "grep", json!({"pattern":"needle"}))
        .await
        .unwrap();
    assert_eq!(
        grep.text
            .lines()
            .map(|line| line.split_once(':').unwrap().0)
            .collect::<Vec<_>>(),
        expected
    );
    let nested = tool(&registry, "glob", json!({"path":"src","pattern":"*.rs"}))
        .await
        .unwrap();
    assert_eq!(
        nested.text.lines().collect::<Vec<_>>(),
        [
            "src/default.rs",
            "src/keep.rs",
            "src/local.rs",
            "src/overridden.rs"
        ],
    );

    for (name, pattern) in [("list", ""), ("glob", "**"), ("grep", "needle")] {
        let args = if name == "list" {
            json!({"include_ignored":true})
        } else {
            json!({"include_ignored":true,"pattern":pattern})
        };
        let text = tool(&registry, name, args).await.unwrap().text;
        assert!(text.contains("ignored.rs"), "{text}");
        assert!(text.contains("excluded.rs"), "{text}");
        assert!(text.contains("target"), "{text}");
        assert!(!text.contains("denied.rs"));
        assert!(!text.contains(".git/info"));
    }
    assert!(tool(&registry, "read", json!({"path":".git/info/exclude"}))
        .await
        .is_err());
    let restricted = self::registry(
        root,
        &[
            deny,
            ReadRule {
                pattern: Some(".git/info/exclude".into()),
                effect: Effect::Deny,
            },
            ReadRule {
                pattern: Some(".gitignore".into()),
                effect: Effect::Deny,
            },
        ],
    );
    let text = tool(&restricted, "list", json!({})).await.unwrap().text;
    assert!(text.contains("excluded.rs") && text.contains("ignored.rs"));
    assert!(!text.contains(".gitignore"));
}

#[tokio::test]
async fn search_limits_git_rules_to_the_current_repository() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for path in ["outer/.git/info", "outer/inner/.git/info"] {
        std::fs::create_dir_all(root.join(path)).unwrap();
    }
    for (path, text) in [
        (".gitignore", "*.rs\n"),
        ("outside.rs", "text"),
        ("outer/.gitignore", "outer.rs\n"),
        ("outer/.git/info/exclude", "outer-exclude.rs\n"),
        ("outer/outer.rs", "text"),
        ("outer/outer-exclude.rs", "text"),
        ("outer/inner/.gitignore", "inner.rs\n"),
        ("outer/inner/.git/info/exclude", "inner-exclude.rs\n"),
        ("outer/inner/inner.rs", "text"),
        ("outer/inner/inner-exclude.rs", "text"),
        ("outer/inner/outer.rs", "text"),
        ("outer/inner/outer-exclude.rs", "text"),
    ] {
        std::fs::write(root.join(path), text).unwrap();
    }
    let registry = registry(root, &[]);
    let search = tool(&registry, "glob", json!({"pattern":"**/*.rs"}))
        .await
        .unwrap();
    assert_eq!(
        search.text,
        "outer/inner/outer-exclude.rs\nouter/inner/outer.rs\n"
    );
}

#[tokio::test]
async fn explicit_search_root_uses_its_own_ignore_scope() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for folder in [".git", "target/sub"] {
        std::fs::create_dir_all(root.join(folder)).unwrap();
    }
    for (path, text) in [
        (".gitignore", "target/**\n"),
        ("target/.gitignore", "local.rs\n"),
        ("target/sub/local.rs", "text"),
        ("target/sub/wanted.rs", "text"),
    ] {
        std::fs::write(root.join(path), text).unwrap();
    }
    let registry = registry(root, &[]);
    let all = tool(&registry, "glob", json!({"pattern":"**/*.rs"}))
        .await
        .unwrap();
    assert!(all.text.is_empty());
    let targeted = tool(
        &registry,
        "glob",
        json!({"path":"target","pattern":"**/*.rs"}),
    )
    .await
    .unwrap();
    assert_eq!(targeted.text, "target/sub/wanted.rs\n");
}

#[tokio::test]
async fn search_bounds_large_ignore_sets_and_matching_work() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let rule_file = |count| {
        (0..count)
            .map(|i| format!("never-matches-{i}\n"))
            .collect::<String>()
    };
    std::fs::write(root.join(".ignore"), rule_file(2500)).unwrap();
    let mut folder = root.to_path_buf();
    for _ in 0..5 {
        folder.push("subdirectory");
        std::fs::create_dir(&folder).unwrap();
        std::fs::write(folder.join(".ignore"), rule_file(256)).unwrap();
    }
    // Four active 256-rule matchers charge 1,028 units per entry.
    // Fast literal misses reach the work limit before the time backstop.
    for i in 0..8000 {
        std::fs::write(folder.join(format!("visible-{i}.txt")), "").unwrap();
    }
    let registry = registry(root, &[]);
    let page = tool(&registry, "glob", json!({"pattern":"**/*.rs"}))
        .await
        .unwrap();
    assert!(
        page.text
            .contains("Ignore rules not applied for \".ignore\"")
            && page
                .text
                .contains(&format!("\"{}/.ignore\"", ["subdirectory"; 5].join("/")))
            && page
                .text
                .contains("(2 files skipped). Results may include ignored files."),
        "{}",
        page.text
    );
    assert!(
        page.text
            .contains("ignore rule matching work budget reached"),
        "{}",
        page.text
    );
}

#[tokio::test]
async fn search_bounds_rules_compiled_across_sibling_directories() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let rules = (0..256).map(|i| format!("x{i}y\n")).collect::<String>();
    // 130 sibling rule files of 256 rules exceed the 32,768 compiled-rule cap.
    for package in 0..130 {
        let folder = root.join(format!("p{package:03}"));
        std::fs::create_dir(&folder).unwrap();
        std::fs::write(folder.join(".ignore"), &rules).unwrap();
        std::fs::write(folder.join("keep.rs"), "").unwrap();
    }
    let registry = registry(root, &[]);
    let page = tool(&registry, "glob", json!({"pattern":"**/*.rs"}))
        .await
        .unwrap();
    assert!(
        page.text
            .contains("(2 files skipped). Results may include ignored files."),
        "{}",
        page.text
    );
    assert!(page.text.contains("p129/keep.rs"), "{}", page.text);
}

#[tokio::test]
async fn glob_and_grep_accept_literal_bracket_paths_and_escapes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for folder in ["app/[id]", "app/i"] {
        std::fs::create_dir_all(root.join(folder)).unwrap();
        std::fs::write(root.join(folder).join("page.tsx"), "text\n").unwrap();
    }
    let registry = registry(root, &[]);
    std::fs::create_dir(root.join("src")).unwrap();
    for path in ["src/c7.rs", "src/é.ts", "src/c7.ts", "src/c{1,2}.rs"] {
        std::fs::write(root.join(path), "text\n").unwrap();
    }
    for (pattern, paths) in [
        (
            "app/[id]/*.tsx",
            &["app/[id]/page.tsx", "app/i/page.tsx"][..],
        ),
        (r"app/\[id\]/*.tsx", &["app/[id]/page.tsx"][..]),
    ] {
        let glob = tool(&registry, "glob", json!({"pattern":pattern}))
            .await
            .unwrap();
        let grep = tool(
            &registry,
            "grep",
            json!({"pattern":"text","include":pattern}),
        )
        .await
        .unwrap();
        assert_eq!(glob.text.lines().collect::<Vec<_>>(), paths);
        assert_eq!(
            grep.text.lines().collect::<Vec<_>>(),
            paths
                .iter()
                .map(|path| format!("{path}:1:text"))
                .collect::<Vec<_>>()
        );
    }
    for (pattern, expected) in [
        (
            "**/*.{ts,tsx}",
            "app/[id]/page.tsx\napp/i/page.tsx\nsrc/c7.ts\nsrc/é.ts\n",
        ),
        ("src/c[0-9].rs", "src/c7.rs\n"),
        (r"src/c\{1,2\}.rs", "src/c{1,2}.rs\n"),
        ("src/?.ts", "src/é.ts\n"),
        (
            "{src/c[0-9].rs,app/[id]/*.tsx}",
            "app/[id]/page.tsx\napp/i/page.tsx\nsrc/c7.rs\n",
        ),
    ] {
        let page = tool(&registry, "glob", json!({"pattern":pattern}))
            .await
            .unwrap();
        assert_eq!(page.text, expected, "{pattern}");
    }
    for pattern in ["**/*.{png,jpg}", "src/[0-9].ts", "src/?.png", r"src\*.ts"] {
        let page = tool(&registry, "glob", json!({"pattern":pattern}))
            .await
            .unwrap();
        assert!(
            page.text.contains("No glob matches"),
            "{pattern}: {}",
            page.text
        );
        assert!(page.text.contains("on Windows"));
    }
    for (name, args) in [
        ("glob", json!({"pattern":"src/{foo.ts"})),
        ("grep", json!({"pattern":"text","include":"src/{foo.ts"})),
    ] {
        let error = tool(&registry, name, args).await.unwrap_err();
        assert!(error.contains("unclosed `{` in pattern"), "{error}");
        assert!(error.contains("on Windows"), "{error}");
    }
}

#[tokio::test]
async fn search_filters_a_package_admitted_without_its_repository() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("packages/foo");
    std::fs::create_dir(dir.path().join(".git")).unwrap();
    std::fs::write(dir.path().join(".gitignore"), "*.ts\n").unwrap();
    for (path, text) in [
        (".gitignore", "generated.ts\n"),
        ("generated.ts", "needle"),
        ("src/.ignore", "local.ts\n"),
        ("src/local.ts", "needle"),
        ("src/index.ts", "needle"),
        ("node_modules/pkg/index.ts", "needle"),
        ("target/CACHEDIR.TAG", ""),
        ("target/debug/index.ts", "needle"),
        (".venv/pyvenv.cfg", ""),
        (".venv/pkg/index.ts", "needle"),
        ("src/__pycache__/index.ts", "needle"),
        ("dist/index.ts", "needle"),
    ] {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    for path in ["z-cache/__pycache__", "zz-cache/__pycache__"] {
        std::fs::create_dir_all(root.join(path)).unwrap();
    }
    let registry = registry(&root, &[]);
    for (name, pattern, expected) in [
        ("glob", "**/*.ts", "dist/index.ts\nsrc/index.ts\n"),
        (
            "grep",
            "needle",
            "dist/index.ts:1:needle\nsrc/index.ts:1:needle\n",
        ),
    ] {
        let page = tool(&registry, name, json!({"pattern":pattern}))
            .await
            .unwrap();
        assert!(page.text.starts_with(expected), "{}", page.text);
        assert!(page
            .text
            .contains("Skipped 6 dependency or cache directories"));
        for path in [
            ".venv",
            "node_modules",
            "src/__pycache__",
            "target",
            "z-cache/__pycache__",
        ] {
            assert!(page.text.contains(&format!("\"{path}\"")), "{}", page.text);
        }
        assert!(!page.text.contains("zz-cache/__pycache__"), "{}", page.text);
        assert!(page.text.contains("include_ignored"));
        let all = tool(
            &registry,
            name,
            json!({"pattern":pattern,"include_ignored":true}),
        )
        .await
        .unwrap();
        assert_eq!(all.text.lines().count(), 8, "{}", all.text);
    }
    let list = tool(&registry, "list", json!({"path":"node_modules/pkg"}))
        .await
        .unwrap();
    assert_eq!(list.text, "node_modules/pkg/index.ts\n");
    let glob = tool(
        &registry,
        "glob",
        json!({"path":"target","pattern":"**/*.ts"}),
    )
    .await
    .unwrap();
    assert_eq!(glob.text, "target/debug/index.ts\n");
    let restricted = self::registry(
        &root,
        &[ReadRule {
            pattern: Some("target/CACHEDIR.TAG".into()),
            effect: Effect::Deny,
        }],
    );
    let glob = tool(&restricted, "glob", json!({"pattern":"**/*.ts"}))
        .await
        .unwrap();
    assert!(glob.text.contains("target/debug/index.ts"));
}

#[tokio::test]
async fn glob_pages_through_a_monorepo_with_sibling_ignore_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir(root.join(".git")).unwrap();
    // Common rules from Node, Python, Rust and editor setups in a monorepo.
    let rules = "logs/ *.log npm-debug.log* yarn-debug.log* yarn-error.log* lerna-debug.log* \
        .pnpm-debug.log* pids/ *.pid *.seed *.pid.lock lib-cov/ coverage/ *.lcov .nyc_output/ \
        .grunt/ bower_components/ .lock-wscript build/Release/ node_modules/ jspm_packages/ \
        web_modules/ *.tsbuildinfo .npm/ .eslintcache .stylelintcache .rpt2_cache/ .rts2_cache_cjs/ \
        .rts2_cache_es/ .rts2_cache_umd/ .node_repl_history *.tgz .yarn-integrity .env .env.* \
        !.env.example .cache/ .parcel-cache/ .next/ out/ .nuxt/ dist/ .cache-loader/ \
        .vuepress/dist/ .temp/ .docusaurus/ .serverless/ .fusebox/ .dynamodb/ .tern-port \
        .vscode-test/ .yarn/cache/ .yarn/unplugged/ .yarn/build-state.yml .yarn/install-state.gz \
        .pnp.* .turbo/ .output/ .svelte-kit/ .vitepress/cache/ .vitepress/dist/ .astro/ \
        __pycache__/ *.py[cod] *$py.class *.so .Python develop-eggs/ downloads/ eggs/ .eggs/ \
        parts/ sdist/ var/ wheels/ share/python-wheels/ *.egg-info/ .installed.cfg *.egg \
        MANIFEST .pytest_cache/ .mypy_cache/ .ruff_cache/ .ipynb_checkpoints/ .venv/ venv/ \
        /target/ **/*.rs.bk *.pdb .idea/ .vscode/ *.swp *.swo .DS_Store Thumbs.db Desktop.ini";
    let rules = rules.split_whitespace().collect::<Vec<_>>().join("\n");
    std::fs::write(root.join(".gitignore"), &rules).unwrap();
    for package in 0..16 {
        let package = root.join(format!("packages/package-{package:02}"));
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(
            package.join(".gitignore"),
            format!("{rules}\nignored.tsx\n"),
        )
        .unwrap();
        std::fs::write(package.join("ignored.tsx"), "").unwrap();
        for feature in 0..10 {
            let folder = package.join(format!("src/components/feature-{feature}"));
            std::fs::create_dir_all(&folder).unwrap();
            for component in 0..110 {
                std::fs::write(folder.join(format!("Component{component:03}.test.tsx")), "")
                    .unwrap();
            }
        }
    }
    let registry = registry(root, &[]);
    let start = std::time::Instant::now();
    let first = tool(&registry, "glob", json!({"pattern":"**/*.tsx","limit":1}))
        .await
        .unwrap();
    let first_elapsed = start.elapsed();
    let start = std::time::Instant::now();
    let second = tool(
        &registry,
        "glob",
        json!({"pattern":"**/*.tsx","limit":1,"cursor":first.next_cursor.unwrap()}),
    )
    .await
    .unwrap();
    eprintln!(
        "Monorepo scan and next page: {first_elapsed:?}, {:?}",
        start.elapsed()
    );
    assert!(first.text.contains("feature-0/Component000.test.tsx\n"));
    assert!(second.text.contains("feature-0/Component001.test.tsx\n"));
    assert!(!second.text.contains("Search truncated"));
    let all = std::fs::read_to_string(first.overflow.unwrap().path()).unwrap();
    assert!(!all.contains("ignored.tsx"));
    assert!(!all.contains("Ignore rules not applied"));
    assert!(!all.contains("Search truncated"));
    assert_eq!(all.lines().count(), 17_600);
}

#[cfg(unix)]
#[tokio::test]
async fn ignore_file_links_cannot_change_search_results() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("workspace");
    std::fs::create_dir_all(workspace.join(".git/info")).unwrap();
    let rules = dir.path().join("rules");
    std::fs::write(&rules, "*.rs\n").unwrap();
    symlink(&rules, workspace.join(".ignore")).unwrap();
    std::fs::hard_link(&rules, workspace.join(".git/info/exclude")).unwrap();
    std::fs::write(workspace.join("code.rs"), "needle").unwrap();
    let registry = registry(&workspace, &[]);
    assert_eq!(
        tool(&registry, "glob", json!({"pattern":"*.rs"}))
            .await
            .unwrap()
            .text,
        "code.rs\n"
    );
}

#[test]
fn submission_rejects_duplicate_members_at_any_depth() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path(), &[]);
    assert!(registry
        .validate_submission(r#"{"results":{"a":{"x":1,"\u0078":2}}}"#)
        .is_err());
    assert!(registry
        .validate_submission(r#"{"results":{"a":[1.234,9223372036854775808,null,true]}}"#)
        .is_ok());
}

#[tokio::test]
async fn private_project_metadata_is_invisible_to_every_read_tool() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let private = [
        ".MaCrO",
        ".git",
        ".aws",
        ".codex",
        "auth.json",
        "credentials",
    ];
    std::fs::create_dir(root.join("nested")).unwrap();
    for name in private {
        let relative = format!("nested/{name}");
        std::fs::write(root.join(&relative), "shared marker").unwrap();
    }
    std::fs::create_dir_all(root.join(".GIT")).unwrap();
    std::fs::write(root.join(".GIT/secret"), "shared marker").unwrap();
    std::fs::write(root.join("nested/public.txt"), "shared marker").unwrap();
    let registry = registry(root, &[]);
    for name in private {
        let error = tool(&registry, "read", json!({"path":format!("nested/{name}")}))
            .await
            .unwrap_err();
        assert_eq!(error, "Read permission denied");
    }
    for (name, args) in [
        ("list", json!({"path":"nested"})),
        ("glob", json!({"pattern":"**"})),
        ("grep", json!({"pattern":"shared marker"})),
    ] {
        let output = tool(&registry, name, args).await.unwrap().text;
        assert!(output.contains("nested/public.txt"), "{output}");
        assert!(!output.contains("secret"), "{output}");
        for name in private {
            assert!(
                !output
                    .to_ascii_lowercase()
                    .contains(&name.to_ascii_lowercase()),
                "{output}"
            );
        }
    }
}
