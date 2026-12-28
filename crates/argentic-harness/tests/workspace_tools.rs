use argentic_harness::{
    policy::{subcommands, Action, Effect, Policy, Preset, Rule, Zone},
    providers::ToolCall,
    tools::{Approval, Authorizer, DispatchPolicy, Registry},
};
use serde_json::{json, Value};
use std::{fs, path::Path, sync::Arc};
use tokio_util::sync::CancellationToken;

fn registry(path: &Path, preset: Option<Preset>, rules: &[Rule]) -> Registry {
    let root = path.canonicalize().unwrap();
    let policy = Policy::compile_rules(&root, None, preset, None, rules).unwrap();
    Registry::new(&[root], policy, json!({"type":"object"}))
        .unwrap()
        .with_writes()
}

async fn call(registry: &Arc<Registry>, name: &str, args: Value) -> Result<String, String> {
    registry
        .read_tool(
            ToolCall {
                name: name.into(),
                id: "test".into(),
                arguments: args.to_string(),
            },
            CancellationToken::new(),
        )
        .await
        .map(|page| page.text)
}

#[tokio::test]
async fn tracked_direct_calls_require_a_complete_current_view_after_reading() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("notes");
    let key = "synthetic-direct-credential";
    let tools = Arc::new(
        registry(dir.path(), Some(Preset::Workspace), &[]).with_direct_read_tracking(Some(key)),
    );
    let read = json!({"path":"notes"});
    let write = json!({"path":"notes","content":"merged"});
    fs::write(&file, key).unwrap();
    let text = call(&tools, "read", read.clone()).await.unwrap();
    assert!(text.contains("[redacted]") && !text.contains(key));
    assert!(call(&tools, "write", write.clone()).await.is_err());
    fs::write(&file, "first\nsecond\n").unwrap();
    call(&tools, "read", json!({"path":"notes","limit":1}))
        .await
        .unwrap();
    assert!(call(&tools, "write", write.clone()).await.is_err());
    call(&tools, "read", read.clone()).await.unwrap();
    fs::write(&file, "outside update").unwrap();
    assert!(call(&tools, "write", write.clone()).await.is_err());
    assert_eq!(fs::read_to_string(&file).unwrap(), "outside update");
    call(&tools, "read", read).await.unwrap();
    call(&tools, "write", write).await.unwrap();
    assert_eq!(fs::read_to_string(file).unwrap(), "merged");
}

#[test]
fn file_tool_schemas_document_only_their_own_parameters() {
    let dir = tempfile::tempdir().unwrap();
    let registry = registry(dir.path(), Some(Preset::Workspace), &[]);
    let shared = ["path", "root"];
    let paging = ["cursor", "limit"];
    for (name, specific, paginated) in [
        ("read", &["offset", "line_numbers"][..], true),
        ("list", &["include_ignored"][..], true),
        ("glob", &["pattern", "include_ignored"][..], true),
        (
            "grep",
            &[
                "pattern",
                "include",
                "exclude",
                "ignore_case",
                "context",
                "include_ignored",
            ][..],
            true,
        ),
        ("write", &["content"][..], false),
        ("edit", &["old_text", "new_text", "replace_all"][..], false),
    ] {
        let (_, tool) = registry
            .definitions()
            .find(|(_, tool)| tool.name == name)
            .unwrap();
        let expected = shared
            .iter()
            .chain(if paginated { &paging[..] } else { &[] })
            .chain(specific);
        let properties = tool.parameters["properties"].as_object().unwrap();
        assert_eq!(properties.len(), expected.clone().count(), "{name}");
        for field in expected {
            let schema = &properties[*field];
            assert!(schema["type"].is_string(), "{name}.{field}");
            for keyword in ["maxLength", "minLength", "pattern"] {
                assert!(schema.get(keyword).is_none(), "{name}.{field}");
            }
        }
    }
    let file_schema_bytes: usize = registry
        .definitions()
        .map(|(_, tool)| tool)
        .filter(|tool| {
            matches!(
                tool.name.as_str(),
                "read" | "list" | "glob" | "grep" | "write" | "edit" | "apply_patch"
            )
        })
        .map(|tool| {
            64 + tool.name.len() + tool.description.len() + tool.parameters.to_string().len()
        })
        .sum();
    assert!(
        file_schema_bytes.div_ceil(4) <= 1024,
        "{file_schema_bytes} bytes"
    );
}

#[tokio::test]
async fn read_tools_reject_foreign_fields_and_explain_how_to_retry() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("a.rs"), "first\nfirst\n").unwrap();
    let tools = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]));
    for (name, args, expected) in [
        ("read", json!({"file_path":"a.rs"}), "Use path"),
        (
            "read",
            json!({"path":"a.rs","pattern":"first"}),
            "unsupported field",
        ),
        ("list", json!({"line_numbers":false}), "unsupported field"),
        (
            "glob",
            json!({"pattern":"*","context":0}),
            "unsupported field",
        ),
        (
            "grep",
            json!({"pattern":"first","glob":"*.rs"}),
            "Use include",
        ),
        ("grep", json!({"pattern":"first","offset":2}), "as cursor"),
        (
            "read",
            json!({"path":"a.rs","next_cursor":"x"}),
            "as cursor",
        ),
        ("list", json!({"limit":2001}), "2000"),
        ("list", json!({"limit":0}), "2000"),
        ("list", json!({"path":null}), "cannot be null"),
        ("read", json!({"path":"."}), "Use list"),
        (
            "grep",
            json!({"pattern":"first","path":"a.rs"}),
            "as include",
        ),
    ] {
        let error = call(&tools, name, args).await.unwrap_err();
        assert!(
            error.contains(expected) && !error.contains("expected one of"),
            "{name}: {error}"
        );
    }
    let text = call(
        &tools,
        "grep",
        json!({"pattern":"first","include":"*.rs","limit":1}),
    )
    .await
    .unwrap();
    assert!(
        text.contains("a.rs:1:first") && text.contains("next_cursor as cursor"),
        "{text}"
    );
}

#[tokio::test]
async fn advertised_patch_example_repairs_missing_boundaries_before_any_file_changes() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("a.txt");
    fs::write(&file, "old\n").unwrap();
    let tools = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]));
    let (_, tool) = tools
        .definitions()
        .find(|(_, t)| t.name == "apply_patch")
        .unwrap();
    let example = &tool.description[tool.description.find("*** Begin Patch").unwrap()..];
    let body = example
        .strip_prefix("*** Begin Patch\n")
        .unwrap()
        .strip_suffix("\n*** End Patch")
        .unwrap();
    for (incomplete, missing) in [
        (body.to_owned(), "header and '*** End Patch' footer"),
        (format!("{body}\n*** End Patch"), "header"),
        (format!("*** Begin Patch\n{body}"), "footer"),
        (format!("{example}\n*** Delete File: a.txt"), "footer"),
    ] {
        let error = call(&tools, "apply_patch", json!({"patch_text": incomplete}))
            .await
            .unwrap_err();
        assert!(
            error.contains(missing) && error.contains(example),
            "{error}"
        );
        assert_eq!(fs::read_to_string(&file).unwrap(), "old\n");
    }
    let padded = format!("\r\n{}\r\n\r\n", example.replace('\n', "\r\n"));
    call(&tools, "apply_patch", json!({"patch_text": padded}))
        .await
        .unwrap();
    assert_eq!(fs::read_to_string(file).unwrap(), "new\n");
}

#[tokio::test]
async fn editing_hints_allow_a_retry_without_guessing_an_alias() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("a");
    fs::write(&file, "old").unwrap();
    let tools = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]));
    let err = call(
        &tools,
        "edit",
        json!({"path":"a","oldString":"old","newString":"new"}),
    )
    .await
    .unwrap_err();
    assert!(err.contains("old_text") && err.contains("new_text"));
    let err = call(
        &tools,
        "apply_patch",
        json!({"input":"*** Begin Patch\n*** Delete File: a\n*** End Patch"}),
    )
    .await
    .unwrap_err();
    assert!(err.contains("patch_text"));
    assert_eq!(fs::read_to_string(&file).unwrap(), "old");
    call(
        &tools,
        "edit",
        json!({"path":"a","old_text":"old","new_text":"new"}),
    )
    .await
    .unwrap();
    assert_eq!(fs::read_to_string(file).unwrap(), "new");
}

#[test]
fn permissions_matrix() {
    let root = std::env::current_dir().unwrap();
    let zones = [
        Zone::Workspace,
        Zone::ReadDirectory,
        Zone::WriteDirectory,
        Zone::Outside,
    ];
    let cases = [
        (None, Action::Read, [false, false, false, false]),
        (None, Action::Write, [false, false, false, false]),
        (None, Action::Shell, [false; 4]),
        (None, Action::Network, [false; 4]),
        (
            Some(Preset::ReadOnly),
            Action::Read,
            [true, true, true, false],
        ),
        (Some(Preset::ReadOnly), Action::Write, [false; 4]),
        (Some(Preset::ReadOnly), Action::Shell, [false; 4]),
        (Some(Preset::ReadOnly), Action::Network, [false; 4]),
        (
            Some(Preset::Workspace),
            Action::Read,
            [true, true, true, false],
        ),
        (
            Some(Preset::Workspace),
            Action::Write,
            [true, false, true, false],
        ),
        (Some(Preset::Workspace), Action::Shell, [true; 4]),
        (Some(Preset::Workspace), Action::Network, [false; 4]),
        (Some(Preset::Full), Action::Read, [true; 4]),
        (Some(Preset::Full), Action::Write, [true, false, true, true]),
        (Some(Preset::Full), Action::Shell, [true; 4]),
        (Some(Preset::Full), Action::Network, [true; 4]),
    ];
    for (preset, action, defaults) in cases {
        for (zone, allowed) in zones.into_iter().zip(defaults) {
            let policy = Policy::compile_rules(&root, None, preset, None, &[]).unwrap();
            assert_eq!(
                policy.decide(action, "example", zone),
                if allowed { Effect::Allow } else { Effect::Deny },
                "{preset:?} {action:?} {zone:?}"
            );
            for effect in [Effect::Allow, Effect::Ask, Effect::Deny] {
                let rules = [Rule {
                    action,
                    pattern: None,
                    effect,
                }];
                let policy = Policy::compile_rules(&root, None, preset, None, &rules).unwrap();
                assert_eq!(policy.decide(action, "example", zone), effect);
            }
        }
    }
    for (preset, outside, result) in [
        (None, true, Effect::Deny),
        (Some(Preset::ReadOnly), true, Effect::Allow),
        (Some(Preset::Workspace), true, Effect::Allow),
        (Some(Preset::Full), false, Effect::Deny),
    ] {
        let policy = Policy::compile_rules(&root, None, preset, Some(outside), &[]).unwrap();
        assert_eq!(
            policy.decide(Action::Read, "example", Zone::Outside),
            result
        );
    }
}

#[tokio::test]
async fn workspace_overview_only_lists_admitted_top_level_names() {
    let workspace = tempfile::tempdir().unwrap();
    fs::create_dir(workspace.path().join("src")).unwrap();
    fs::write(workspace.path().join("src/nested.py"), "").unwrap();
    fs::write(workspace.path().join(".gitignore"), "ignored.txt\n").unwrap();
    for name in [
        "ignored.txt",
        "denied.txt",
        "ask.txt",
        "visible.txt",
        "revoked.txt",
    ] {
        fs::write(workspace.path().join(name), "").unwrap();
    }
    let registry = Arc::new(registry(
        workspace.path(),
        Some(Preset::Workspace),
        &[
            Rule {
                action: Action::Read,
                effect: Effect::Deny,
                pattern: Some("denied.txt".into()),
            },
            Rule {
                action: Action::Read,
                effect: Effect::Ask,
                pattern: Some("ask.txt".into()),
            },
        ],
    ));
    let live = Policy::compile_rules(
        &workspace.path().canonicalize().unwrap(),
        None,
        Some(Preset::Workspace),
        None,
        &[Rule {
            action: Action::Read,
            effect: Effect::Deny,
            pattern: Some("revoked.txt".into()),
        }],
    )
    .unwrap();
    assert_eq!(
        registry
            .workspace_names(
                DispatchPolicy::new(()).with_policy(live, false),
                &CancellationToken::new()
            )
            .await
            .unwrap()
            .unwrap(),
        [".gitignore", "src", "visible.txt"]
    );
}

#[tokio::test]
async fn secret_file_defaults_cover_direct_reads_search_and_workspace_names() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join(".KUBE")).unwrap();
    let secret = [
        ".ENV",
        ".env.local",
        ".envrc",
        "server.PEM",
        "private.key",
        "ID_RSA",
        "id_ed25519",
        "id_ecdsa",
        "id_dsa",
        "cert.p12",
        "cert.PFX",
        ".npmrc",
        ".pypirc",
        ".netrc",
        ".pgpass",
        ".git-credentials",
        ".vault-token",
        ".KUBE/CONFIG",
    ];
    let public = [".env.example", ".env.sample", "id_rsa.PUB", "ordinary.txt"];
    for path in secret.into_iter().chain(public) {
        fs::write(dir.path().join(path), "fixture marker").unwrap();
    }
    let root = dir.path().canonicalize().unwrap();
    let base = Policy::compile_rules(&root, None, Some(Preset::Workspace), None, &[]).unwrap();
    let explicit = Policy::compile_rules(
        &root,
        None,
        Some(Preset::Workspace),
        None,
        &[Rule {
            action: Action::Read,
            pattern: Some(".env.local".into()),
            effect: Effect::Allow,
        }],
    )
    .unwrap();
    let default =
        Arc::new(Registry::new(std::slice::from_ref(&root), base.clone(), json!(true)).unwrap());
    for name in secret {
        for spelling in [name.to_ascii_lowercase(), name.to_ascii_uppercase()] {
            for action in [Action::Read, Action::Write] {
                assert_eq!(
                    base.path_effect(action, &root.join(&spelling), Zone::Workspace),
                    Effect::Ask,
                    "{spelling}"
                );
            }
        }
        assert!(call(&default, "read", json!({"path": name}))
            .await
            .unwrap_err()
            .contains("denied"));
    }
    let names = default
        .workspace_names(DispatchPolicy::new(()), &CancellationToken::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        names,
        [
            ".KUBE",
            ".env.example",
            ".env.sample",
            "id_rsa.PUB",
            "ordinary.txt"
        ]
    );
    for (name, args) in [
        ("list", json!({"include_ignored":true})),
        ("glob", json!({"pattern":"**","include_ignored":true})),
        (
            "grep",
            json!({"pattern":"fixture marker","include_ignored":true}),
        ),
    ] {
        let response = call(&default, name, args).await.unwrap();
        let paths: Vec<_> = response
            .lines()
            .map(|line| line.split(':').next().unwrap())
            .filter(|line| line.trim_end_matches('/') != ".KUBE")
            .collect();
        assert_eq!(paths, public);
    }
    let kube = call(&default, "list", json!({"path":".KUBE"}))
        .await
        .unwrap();
    assert!(!kube.contains("CONFIG"), "{kube}");

    let dir = cap_std::fs::Dir::open_ambient_dir(&root, cap_std::ambient_authority()).unwrap();
    let registry = Arc::new(
        Registry::with_open_roots(vec![(root, dir)], vec![base.clone(), explicit], json!(true))
            .unwrap(),
    );
    let read = call(&registry, "read", json!({"path":".env.local"}))
        .await
        .unwrap();
    assert!(read.contains("fixture marker"));
    assert!(call(&registry, "read", json!({"path":".env"}))
        .await
        .is_err());
    let names = registry
        .workspace_names(
            DispatchPolicy::new(()).with_policy(base, false),
            &CancellationToken::new(),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(names.iter().any(|name| name == ".env.local"));
}

#[test]
fn sensitive_path_requires_a_specific_authored_grant() {
    let root = std::env::current_dir().unwrap();
    let absolute = format!("{}/**", root.display());
    for action in [Action::Read, Action::Write] {
        for (pattern, path, expected) in [
            (None, ".env", Effect::Ask),
            (Some("*"), ".env", Effect::Ask),
            (Some("**"), ".env", Effect::Ask),
            (Some("**/*"), "src/.env", Effect::Ask),
            (Some(absolute.as_str()), ".env", Effect::Ask),
            (Some("src/**"), "src/.env", Effect::Ask),
            (Some("*.*"), ".env", Effect::Ask),
            (Some(".*"), ".env", Effect::Ask),
            (Some(".env"), ".env", Effect::Allow),
            (Some(".env*"), ".env", Effect::Allow),
            (Some("**/.env"), "src/.env", Effect::Allow),
            (Some("**/*.pem"), "src/server.pem", Effect::Allow),
        ] {
            let policy = Policy::compile_rules(
                &root,
                None,
                Some(Preset::Workspace),
                None,
                &[Rule {
                    action,
                    pattern: pattern.map(str::to_owned),
                    effect: Effect::Allow,
                }],
            )
            .unwrap();
            assert_eq!(
                policy.path_effect(action, &root.join(path), Zone::Workspace),
                expected,
                "{pattern:?} {path}"
            );
        }
    }
}

#[tokio::test]
async fn sensitive_writes_require_approval_to_create_or_replace() {
    struct Reviewer;

    #[async_trait::async_trait]
    impl Authorizer for Reviewer {
        async fn approve(
            &self,
            _: &ToolCall,
            action: Approval<'_>,
            _: &CancellationToken,
        ) -> Result<bool, String> {
            assert!(matches!(action, Approval::Write(path) if path.ends_with(".env")));
            Ok(true)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let path = root.join(".env");
    let default = Arc::new(registry(root, Some(Preset::Workspace), &[]));
    let write = json!({"path":".env","content":"new"});
    assert!(call(&default, "write", write.clone())
        .await
        .unwrap_err()
        .contains("denied"));
    assert!(!path.exists());
    fs::write(&path, "original").unwrap();
    assert!(call(&default, "write", write.clone())
        .await
        .unwrap_err()
        .contains("denied"));
    assert_eq!(fs::read_to_string(&path).unwrap(), "original");

    let approved =
        Arc::new(registry(root, Some(Preset::Workspace), &[]).with_authorizer(Arc::new(Reviewer)));
    call(&approved, "write", write).await.unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "new");
}

#[cfg(unix)]
#[tokio::test]
async fn in_root_symlinks_recheck_targets_and_reject_escapes_and_hardlinks() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("workspace");
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(root.join("src/readme.txt"), "public marker").unwrap();
    fs::write(root.join("src/restricted.txt"), "hidden marker").unwrap();
    fs::write(root.join(".env"), "credential marker").unwrap();
    fs::write(dir.path().join("outside"), "outside marker").unwrap();
    fs::write(root.join("hard-target"), "hardlink marker").unwrap();
    fs::hard_link(root.join("hard-target"), root.join("hard-alias")).unwrap();
    for (target, link) in [
        ("src/readme.txt", "relative"),
        ("src", "dir-link"),
        ("src/restricted.txt", "restricted-link"),
        ("restricted-link", "restricted-chain"),
        (".env", "secret-link"),
        ("../outside", "escape"),
        ("../missing", "dangling-escape"),
        ("hard-target", "hard-link"),
        ("loop", "loop"),
    ] {
        symlink(target, root.join(link)).unwrap();
    }
    symlink(
        root.canonicalize().unwrap().join("src/readme.txt"),
        root.join("absolute"),
    )
    .unwrap();
    fs::write(root.join("src/alias-hidden.txt"), "alias marker").unwrap();
    let registry = Arc::new(registry(
        &root,
        Some(Preset::Workspace),
        &["src/restricted.txt", "dir-link/alias-hidden.txt"].map(|pattern| Rule {
            action: Action::Read,
            pattern: Some(pattern.into()),
            effect: Effect::Deny,
        }),
    ));
    let direct = call(&registry, "list", json!({"path":"src"}))
        .await
        .unwrap();
    assert!(direct.contains("alias-hidden.txt"));
    assert!(!direct.contains("restricted.txt"));
    let alias = call(&registry, "list", json!({"path":"dir-link"}))
        .await
        .unwrap();
    assert!(alias.contains("readme.txt"));
    assert!(!alias.contains("alias-hidden.txt"));
    assert!(!alias.contains("restricted.txt"));
    for name in ["relative", "absolute", "dir-link/readme.txt"] {
        let response = call(&registry, "read", json!({"path":name})).await.unwrap();
        assert!(response.contains("public marker"), "{name}");
    }
    for name in [
        "restricted-link",
        "restricted-chain",
        "dir-link/restricted.txt",
        "secret-link",
        "escape",
        "dangling-escape",
        "hard-link",
        "loop",
    ] {
        assert!(
            call(&registry, "read", json!({"path":name})).await.is_err(),
            "{name}"
        );
    }
    let result = call(
        &registry,
        "grep",
        json!({"path":"dir-link","pattern":"marker"}),
    )
    .await
    .unwrap();
    assert_eq!(result, "dir-link/readme.txt:1:public marker\n");
    let result = call(
        &registry,
        "glob",
        json!({"pattern":"*","include_ignored":true}),
    )
    .await
    .unwrap();
    assert!(result.lines().any(|line| line == "relative"));
    for denied in [
        "escape",
        "dangling-escape",
        "hard-link",
        "secret-link",
        "restricted-link",
        "restricted-chain",
    ] {
        assert!(!result.lines().any(|line| line == denied), "{result}");
    }
}

#[test]
fn bash_subcommands_use_syntax_and_original_text() {
    for (source, expected) in [
        (
            "echo one | cat && echo two; echo three",
            vec!["echo one", "cat", "echo two", "echo three"],
        ),
        (
            "(echo one; echo two) || false",
            vec!["echo one", "echo two", "false"],
        ),
        (
            "printf '%s;' 'echo two && true'; echo \"$HOME\"",
            vec!["printf '%s;' 'echo two && true'", "echo \"$HOME\""],
        ),
        (
            "cat <<'EOF'\na; b && pretend\nEOF\necho done",
            vec!["cat <<'EOF'", "echo done"],
        ),
        (
            "cat <<EOF >out\ndata\nEOF\necho done",
            vec!["cat <<EOF >out", "echo done"],
        ),
        (
            "cat <<EOF file\ndata\nEOF\necho done",
            vec!["cat <<EOF file", "echo done"],
        ),
        ("echo left | cat >out", vec!["echo left", "cat >out"]),
        (
            "echo left >out && echo right",
            vec!["echo left >out", "echo right"],
        ),
        (
            "cat <<EOF | head\n$(echo data)\nEOF\necho done",
            vec!["cat <<EOF", "head", "echo data", "echo done"],
        ),
        (
            "echo \"$(printf hi)\"",
            vec!["echo \"$(printf hi)\"", "printf hi"],
        ),
    ] {
        assert_eq!(subcommands(source).unwrap(), expected, "{source}");
    }
    for invalid in [
        "",
        "echo &&",
        "echo '",
        "(echo one",
        "cat <<EOF\nmissing end\n",
    ] {
        assert!(subcommands(invalid).is_err(), "{invalid}");
    }
    let dir = tempfile::tempdir().unwrap();
    let policy = Policy::compile_rules(
        dir.path(),
        None,
        Some(Preset::Workspace),
        None,
        &[
            Rule {
                action: Action::Shell,
                pattern: Some("git push *".into()),
                effect: Effect::Ask,
            },
            Rule {
                action: Action::Shell,
                pattern: Some("git push * --force".into()),
                effect: Effect::Deny,
            },
        ],
    )
    .unwrap();
    for (source, effect) in [
        ("git push", Effect::Ask),
        ("echo start && git push origin main", Effect::Ask),
        ("(git push origin --force)", Effect::Deny),
        (
            "env MODE=test timeout 60 git -C sub push origin --force",
            Effect::Deny,
        ),
        ("/usr/bin/git --no-pager push", Effect::Ask),
        ("git pushx", Effect::Allow),
        ("echo \"git push\"", Effect::Allow),
        ("echo &&", Effect::Deny),
    ] {
        assert_eq!(policy.shell_effect(source), effect, "{source}");
    }
}

#[tokio::test]
async fn patch_finds_footer_after_repeated_context() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]));
    let line = "x".repeat(150);
    let context = format!("{line}\n").repeat(10);
    let body = context.repeat(4_800);
    let path = dir.path().join("export.txt");
    fs::write(&path, format!("{body}{context}old footer\n")).unwrap();
    let patch = format!(
        "*** Begin Patch\n*** Update File: export.txt\n@@\n{}-old footer\n+new footer\n*** End Patch\n",
        format!(" {line}\n").repeat(10)
    );
    call(&registry, "apply_patch", json!({"patch_text":patch}))
        .await
        .unwrap();
    assert_eq!(
        fs::read_to_string(path).unwrap(),
        format!("{body}{context}new footer\n")
    );
}

#[tokio::test]
async fn opaque_shell_commands_use_the_strictest_shell_rule() {
    let dir = tempfile::tempdir().unwrap();
    let commands = [
        "eval 'printf hello'",
        "name=printf; $name hello",
        "$(printf printf) hello",
        "`printf printf` hello",
        "bash -c 'printf hello'",
        "sh -c 'printf hello'",
        "time printf hello",
        "coproc printf hello",
        "source helper",
        ". helper",
        "exec printf hello",
        "command printf hello",
        "builtin printf hello",
        "watch -n 1 printf hello",
        "sudo -n printf hello",
        "doas printf hello",
        "flock lockfile printf hello",
        "unbuffer printf hello",
        "script -c 'printf hello' /dev/null",
        "env --split-string 'printf hello'",
        "strace printf hello",
        "chroot /root printf hello",
        "unshare printf hello",
        "nsenter printf hello",
        "taskset 1 printf hello",
        "chrt 1 printf hello",
        "prlimit printf hello",
        "systemd-run printf hello",
        "parallel printf hello",
        "su -c 'printf hello'",
        "runuser -c 'printf hello'",
        "python -c 'print(1)'",
        "python3.12 -c 'print(1)'",
        "python3-dbg -c 'print(1)'",
        "zsh5 -c 'printf hello'",
        "dash.static -c 'printf hello'",
        "perl -e 'print 1'",
        "ruby -e 'puts 1'",
        "node -e 'console.log(1)'",
        "Rscript -e 'print(1)'",
        "julia --eval 'println(1)'",
        "printf puts | tclsh",
        "pwsh -Command 'Write-Output hello'",
        "osascript -e 'return 1'",
        "awk -f rules.awk",
        "awk 'BEGIN { system (command) }'",
        "awk 'BEGIN { command | getline }'",
        "awk 'BEGIN { getline }'",
        "gawk --source='BEGIN { getline }'",
        "sed -f rules.sed memo.txt",
        "sed -ne '1w output' memo.txt",
        "sed -e '1e true' memo.txt",
        "sed '/note/s/test/true/e' memo.txt",
        "sed --expression='s/test/true/e' memo.txt",
        "git -c alias.greet=status greet",
        "git -c core.fsmonitor=helper status",
        "git -c core.hooksPath=hooks status",
        "git -c diff.external=helper diff",
        "git -c filter.example.clean=helper status",
        "git config user.name example",
        "git config --unset alias.greet",
        "GIT_CONFIG_COUNT=1 git status",
        "env GIT_CONFIG_KEY_0=core.fsmonitor git status",
        "export GIT_EXTERNAL_DIFF; git diff",
        "export LD_PRELOAD=helper.so; printf hello",
        "PYTHONSTARTUP=helper.py python3",
        "tar --checkpoint-action=exec=true -cf output.tar memo.txt",
        "rsync -e transport from to",
        "vim -c quit memo.txt",
        "ed memo.txt",
        "expect script",
        "npx greeting",
        "npm exec greeting",
        "npm --prefix sub exec greeting",
        "mapfile -C callback -c 1 input",
        "readarray -C callback -c 1 input",
        "complete -C callback greeting",
        "compgen -C callback greeting",
        "unset 'items[${index}]'",
        "[[ -v 'items[${index}]' ]]",
        "test -v 'items[${index}]'",
        "printf -v 'items[${index}]' '%s' hello",
        "read 'items[${index}]'",
        "declare 'items[${index}]=1'",
        "let 'value += 1'",
        "value='items[${index}]'; echo $((value))",
        "xargs printf",
        "find . -exec printf hello {} +",
        "alias greet='printf hello'; greet",
        "greet() { printf hello; }; greet",
        "pri\\\nntf hello",
    ];
    for effect in [Effect::Ask, Effect::Deny] {
        let policy = Policy::compile_rules(
            dir.path(),
            None,
            Some(Preset::Workspace),
            None,
            &[Rule {
                action: Action::Shell,
                pattern: Some("printf review *".into()),
                effect,
            }],
        )
        .unwrap();
        for command in commands {
            assert_eq!(policy.shell_effect(command), effect, "{command}");
        }
        for command in [
            "printf hello",
            "sed -n 1,10p memo.txt",
            "sed -e 's/old/new/g' -e 'p' memo.txt",
            "sed -n '/west/p' memo.txt",
            "awk '{print $1}' memo.txt",
            "gawk --source='{print $1}' memo.txt",
            "perl -v",
            "env",
            "env MODE=test printf hello",
            "env -i -u MODE MODE=test printf hello",
            "/usr/bin/env -- printf hello",
            "timeout 60 cargo test",
            "nice -n 5 printf hello",
            "ionice -c 3 printf hello",
            "nohup printf hello",
            "stdbuf -oL printf hello",
            "setsid printf hello",
            "chronic printf hello",
            "python3 script.py",
            "python3 -m pytest -q",
            "node build.js",
            "make test",
            "npm test",
            "npm run exec",
            "tar --checkpoint-action=echo=hello -cf output.tar memo.txt",
            "git status",
            "git -C sub status",
            "git --no-pager diff",
            "git -c color.ui=never status",
            "git config --get user.email",
            "git config user.email",
        ] {
            assert_eq!(policy.shell_effect(command), Effect::Allow, "{command}");
        }
        for command in [
            "/bin/printf review hello",
            "MODE=test /bin/printf review hello",
            "env -i MODE=test timeout 60 /bin/printf review hello",
            "nice -n 5 printf review hello",
            "ionice -c 3 printf review hello",
            "nohup printf review hello",
            "stdbuf -oL printf review hello",
            "setsid printf review hello",
            "chronic printf review hello",
        ] {
            assert_eq!(policy.shell_effect(command), effect, "{command}");
        }
        let registry = Arc::new(
            Registry::new(&[dir.path().to_owned()], policy, json!({}))
                .unwrap()
                .with_shell(),
        );
        let error = call(&registry, "shell", json!({"command":commands[0]}))
            .await
            .unwrap_err();
        assert_eq!(error, "Shell permission denied");
    }
    let restricted = Policy::compile_rules(
        dir.path(),
        None,
        Some(Preset::ReadOnly),
        None,
        &[Rule {
            action: Action::Shell,
            pattern: Some("printf *".into()),
            effect: Effect::Allow,
        }],
    )
    .unwrap();
    assert_eq!(restricted.shell_effect("printf hello"), Effect::Allow);
    assert_eq!(restricted.shell_effect("env printf hello"), Effect::Deny);
}

#[test]
fn shell_policy_classifies_stdin_arithmetic_and_command_options() {
    let dir = tempfile::tempdir().unwrap();
    let opaque = [
        // These are classifier inputs. None of them run.
        "python3 <<'PY'\nprint(1)\nPY",
        "python3 - <<'PY'\nprint(1)\nPY",
        "python3 <<< 'print(1)'",
        "printf 'print(1)' | python3",
        "python3 --",
        "python3 -- -",
        "python3 -- /dev/stdin",
        "timeout 1 python3 -",
        "printf 'print 1' | perl",
        "printf 'console.log(1)' | node",
        "printf 'puts 1' | ruby -",
        "printf 'print(1)' | python3 -i script.py",
        "printf 'hello\\n' | python3 filter.py",
        "cat <<EOF | python3 filter.py\nhello\nEOF",
        "python3 filter.py <<< hello",
        "python3 filter.py 0<<< hello",
        "printf 'echo hello' | bash",
        "sh - <<'SH'\necho hello\nSH",
        "printf '{print $1}' | awk -f -",
        "sed --file=/dev/stdin memo.txt",
        "[[ $value -eq 0 ]]",
        "[[ value -ne 0 ]]",
        "[[ 0 -gt $value && $other -ge 1 ]]",
        "value=$(printf '%s' 4); [[ $value -eq 0 ]]",
        "echo ${!name}",
        "echo ${items[$index]}",
        "echo ${items[index]}",
        "echo ${value:offset}",
        "echo ${value:1:$length}",
        "declare -i count=0",
        "local -i count=0",
        "typeset -i count=0",
        "let 'n += 1'",
        "n=$((n+1))",
        "n=1; echo $((n+1))",
        "((n+1))",
        "echo $((10#${value}))",
        "for ((i=0;i<limit;i++)); do echo \"$i\"; done",
        "for ((i=0;i<3;i++)); do i=$value; done",
        "for ((i=0,j=0;i<3;i++)); do echo \"$i\"; done",
        "for ((SECONDS=0;SECONDS<3;SECONDS++)); do echo hello; done",
        "printf -v name '%s' hello",
        "read 'items[index]'",
        "git rebase -x 'printf hello' HEAD~1",
        "git rebase -ix 'printf hello' HEAD~1",
        "git --no-pager rebase --exec='printf hello' HEAD~1",
        "git bisect run ./check",
        "git -C sub submodule --quiet foreach 'printf hello'",
        "git filter-branch --index-filter 'printf hello'",
        "git fetch --upload-pack=helper origin",
        "git ls-remote --upload-pack helper origin",
        "git clone -u helper origin",
        "git clone -quhelper origin",
        "git push --receive-pack=helper origin",
        "git pull --upload-pack=helper origin",
        "git archive --remote=origin --exec=helper HEAD",
        "git grep -Ohelper term",
        "git grep -nOhelper term",
        "git grep --open-files-in-pager=helper term",
        "git -c protocol.ext.allow=always ls-remote origin",
        "git --config-env=protocol.ext.allow=MODE fetch origin",
        "git fetch -- 'ext::helper'",
        "git archive --remote='ext::helper' HEAD",
        "git difftool -x helper",
        "git mergetool --extcmd=helper",
        "git am patch.mbox",
        "GIT_PAGER=helper git log",
        "GIT_PAGER=$pager git log",
        "GIT_PAGER+=cat git log",
        "env GIT_PAGER=helper git log",
        "GIT_DIR=repo git log",
        "export PATH=\"./bin:$PATH\"",
        "export PATH=\"$PATH:./bin\"",
        "PATH[0]=./bin",
        "ld.so /bin/echo hello",
        "/lib64/ld-linux-x86-64.so.2 /bin/echo hello",
        "/lib/ld-musl-x86_64.so.1 /bin/echo hello",
        "setpriv --no-new-privs echo hello",
        "setarch x86_64 echo hello",
        "linux32 echo hello",
        "linux64 echo hello",
        "capsh -- -c 'echo hello'",
        "fakeroot echo hello",
        "proot echo hello",
        "ltrace echo hello",
        "valgrind echo hello",
        "gdb -ex 'print 1'",
        "gdb -batch",
        "gdb -x commands.gdb",
        "catchsegv echo hello",
        "sg developers -c 'echo hello'",
        "pkexec echo hello",
        "dbus-run-session -- echo hello",
        "xvfb-run echo hello",
        "tmux new-session 'echo hello'",
        "screen echo hello",
        "xterm -e echo hello",
        "ex -c quit memo.txt",
        "view -c quit memo.txt",
        "emacs --eval '(message \"hello\")'",
        "emacs -batch",
        "less +G memo.txt",
        "LESSOPEN=helper less memo.txt",
        "MANPAGER=helper man bash",
        "ssh -o 'ProxyCommand=helper' example.invalid",
        "ssh -oLocalCommand=helper example.invalid",
        "scp -S helper memo.txt example.invalid:",
        "sftp -S helper example.invalid",
        "tar -F helper -cf output.tar memo.txt",
        "tar cfI output.tar helper memo.txt",
        "tar --info-script=helper -cf output.tar memo.txt",
        "tar --new-volume-script=helper -cf output.tar memo.txt",
        "tar --rmt-command=helper -cf output.tar memo.txt",
        "tar --to-command=helper -xf input.tar",
        "tar --use-compress-program=helper -cf output.tar memo.txt",
        "tar -I helper -cf output.tar memo.txt",
        "zip -TT helper output.zip memo.txt",
        "zip --unzip-command=helper output.zip memo.txt",
        "sqlite3 test.db '.shell echo hello'",
        "sqlite3 -cmd '.system echo hello' test.db",
        "dc -e '!echo hello'",
        "psql -c '\\! echo hello'",
        "make --eval='NAME = hello' test",
        "make -E 'NAME = hello' test",
        "make SHELL=/bin/sh test",
        "make CC=compiler test",
        "pnpm exec helper",
        "pnpm dlx helper",
        "yarn --cwd sub exec helper",
        "yarn dlx helper",
        "bunx helper",
        "uv run helper",
        "uvx helper",
        "poetry run helper",
        "pipx run helper",
        "bundle exec helper",
        "rustup run stable helper",
        "nix-shell --run 'echo hello'",
        "nix run .",
        "mise exec -- helper",
        "mise x -- helper",
        "asdf exec helper",
        "gawk -E rules.awk",
        "R -e 'print(1)'",
        "ipython -c 'print(1)'",
        "groovy -e 'println 1'",
        "elixir -e 'IO.puts(1)'",
        "erl -eval 'io:write(1).'",
        "ghci -e 'print 1'",
        "racket -e '(display 1)'",
        "guile -c '(display 1)'",
        "sbcl --eval '(print 1)'",
    ];
    let allowed = [
        "sed -n '1,10p' memo.txt",
        "awk '{print $1}' memo.txt",
        "python3 script.py",
        "python3 -m pytest -q",
        "python3 -mrandom",
        "python3 -- --sample.py",
        "pytest -q",
        "node build.js",
        "make test",
        "git -C sub --no-pager status",
        "timeout 60 cargo test",
        "npm test",
        "jq . memo.json",
        "tar -czf output.tar memo.txt",
        "tar czf output.tar memo.txt",
        "find . -name '*.rs'",
        "for f in *.txt; do echo \"$f\"; done",
        "printf 'hello\\n' | sed -n '1p' | awk '{print $1}'",
        "python3 filter.py | head",
        "echo $((1+2))",
        "((1+2))",
        "for ((i=0;i<3;i++)); do echo \"$i\"; done",
        "[[ 1 -eq 1 ]] && test 2 -ge 1",
        "test 0 -lt \"$value\"",
        "[ $value -le 0 ]",
        "[ $? -eq 0 ] && echo ok",
        "[ $# -eq 0 ]",
        "if [ \"$?\" -ne 0 ]; then echo failed; fi",
        "[[ $? -eq 0 ]]",
        "ruby -v",
        "lua -v",
        "perl -V",
        "python3 -VV",
        "node --test",
        "[[ $value == name ]] && test -n \"$value\"",
        "echo ${value:-default}",
        "echo ${value:1:2} ${items[0]} ${items[@]}",
        "GIT_PAGER=cat git log",
        "GIT_PAGER= git log",
        "GIT_PAGER='' git log",
        "GIT_TERMINAL_PROMPT=0 git status",
        "env GIT_PAGER=cat GIT_TERMINAL_PROMPT=0 git log",
        "export GIT_PAGER=\"cat\" GIT_AUTHOR_NAME='Example User'; git status",
        "GIT_COMMITTER_EMAIL=example@example.invalid git status",
        "git push -u origin main",
        "git fetch origin",
        "git clone https://example.invalid/repo",
        "git bisect good",
        "git submodule status",
        "git grep -neTODO",
        "git apply --check patch.diff",
        "git rebase main",
        "ssh -o BatchMode=yes example.invalid",
        "zip -T output.zip",
        "sqlite3 test.db 'select 1'",
        "pnpm run test",
        "yarn test",
    ];

    for effect in [Effect::Ask, Effect::Deny] {
        let policy = Policy::compile_rules(
            dir.path(),
            None,
            Some(Preset::Workspace),
            None,
            &[Rule {
                action: Action::Shell,
                pattern: Some("printf review *".into()),
                effect,
            }],
        )
        .unwrap();
        for command in opaque {
            assert_eq!(policy.shell_effect(command), effect, "{command}");
        }
        for command in allowed {
            assert_eq!(policy.shell_effect(command), Effect::Allow, "{command}");
        }
    }
}

#[tokio::test]
async fn mutation_tools_apply_exact_edits_and_patches() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]));
    call(
        &registry,
        "write",
        json!({"path":"a","content":"old\nold\n"}),
    )
    .await
    .unwrap();
    assert!(call(
        &registry,
        "edit",
        json!({"path":"a","old_text":"old","new_text":"new"})
    )
    .await
    .is_err());
    call(
        &registry,
        "edit",
        json!({"path":"a","old_text":"old","new_text":"new","replace_all":true}),
    )
    .await
    .unwrap();
    fs::write(dir.path().join("delete"), "obsolete").unwrap();
    let patch = "*** Begin Patch\n*** Update File: a\n*** Move to: nested/moved/renamed\n@@\n-new\n+updated\n new\n*** Add File: nested/added\n+first\n+second\n*** Delete File: delete\n*** End Patch";
    call(&registry, "apply_patch", json!({"patch_text":patch}))
        .await
        .unwrap();
    assert!(!dir.path().join("a").exists());
    assert!(!dir.path().join("delete").exists());
    assert_eq!(
        fs::read_to_string(dir.path().join("nested/moved/renamed")).unwrap(),
        "updated\nnew\n"
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("nested/added")).unwrap(),
        "first\nsecond\n"
    );
    let invalid = "*** Begin Patch\n*** Add File: unpublished/side-effect\n+new file\n*** Update File: nested/moved/renamed\n@@\n-unmatched\n+change\n*** End Patch";
    assert!(
        call(&registry, "apply_patch", json!({"patch_text":invalid}))
            .await
            .is_err()
    );
    assert!(!dir.path().join("unpublished").exists());
}

#[tokio::test]
async fn patches_use_normalized_context_and_preserve_line_endings() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]));
    let path = dir.path().join("memo");
    fs::write(&path, "first\r\ncontext\nold\r\nlast").unwrap();
    let patch = "*** Begin Patch\n*** Update File: memo\n@@\n first\n context\n-old\n+new\n last\n*** End Patch";
    call(&registry, "apply_patch", json!({"patch_text":patch}))
        .await
        .unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "first\r\ncontext\nnew\r\nlast"
    );
    fs::write(&path, "").unwrap();
    let patch = "*** Begin Patch\n*** Update File: memo\n@@\n-\n+new\n*** End Patch";
    call(&registry, "apply_patch", json!({"patch_text":patch}))
        .await
        .unwrap();
    assert_eq!(fs::read_to_string(path).unwrap(), "new");
}

#[tokio::test]
async fn patch_places_changes_and_insertions_after_exact_anchors() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]));
    let path = dir.path().join("memo");
    fs::write(
        &path,
        "first\r\n  item\r\nold\r\nsecond\n  item\nkeep\r\nold\r\nlast",
    )
    .unwrap();
    let patch = "*** Begin Patch\n*** Update File: memo\n@@ second\n@@   item\n-old\n+new\n@@ last\n+append\n*** End Patch";
    call(&registry, "apply_patch", json!({"patch_text":patch}))
        .await
        .unwrap();
    assert_eq!(
        fs::read_to_string(path).unwrap(),
        "first\r\n  item\r\nold\r\nsecond\n  item\nkeep\r\nnew\r\nlast\r\nappend"
    );
}

#[tokio::test]
async fn patch_rejects_missing_or_ambiguous_context_before_publication() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]));
    let path = dir.path().join("memo");
    let text = "start\nold\nold\nold\nend\n";
    fs::write(&path, text).unwrap();
    for (hunk, number, diagnostic) in [
        (
            "@@ missing\n-end\n+new",
            1,
            "no matching anchor from line 1",
        ),
        ("@@ old\n+insert", 1, "ambiguous anchor on lines 2, 3"),
        ("@@\n-old\n-old\n+new", 1, "ambiguous context on lines 2, 3"),
        ("@@ start\n-old\n+new", 1, "ambiguous context on lines 2, 3"),
        ("@@ end\n-old\n+new", 1, "no matching context"),
        ("@@\n-start\n+new\n@@ new\n+insert", 2, "no matching anchor"),
        ("@@\n-start\n+new\n@@ end", 2, "anchor but no body"),
    ] {
        let patch = format!(
            "*** Begin Patch\n*** Add File: pending/other\n+pending\n*** Update File: memo\n{hunk}\n*** End Patch"
        );
        let error = call(&registry, "apply_patch", json!({"patch_text":patch}))
            .await
            .unwrap_err();
        assert!(
            error.contains(&format!("hunk {number} in memo")) && error.contains(diagnostic),
            "{error}"
        );
        assert!(!dir.path().join("pending").exists());
        assert_eq!(fs::read_to_string(&path).unwrap(), text);
    }
}

#[tokio::test]
async fn patch_places_successive_hunks_against_ordered_original_lines() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]));
    let path = dir.path().join("memo");
    fs::write(&path, "old\nold\nkeep\nold\n").unwrap();
    let patch = "*** Begin Patch\n*** Update File: memo\n@@\n-old\n+one\n@@\n+between\n@@\n-old\n+two\n@@ keep\n-old\n+three\n*** End Patch";
    call(&registry, "apply_patch", json!({"patch_text":patch}))
        .await
        .unwrap();
    assert_eq!(
        fs::read_to_string(path).unwrap(),
        "one\nbetween\ntwo\nkeep\nthree\n"
    );
}

#[tokio::test]
async fn refused_or_unreviewed_patch_has_no_effects() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(
        dir.path(),
        Some(Preset::Workspace),
        &[
            Rule {
                action: Action::Write,
                pattern: Some("review".into()),
                effect: Effect::Ask,
            },
            Rule {
                action: Action::Write,
                pattern: Some("hidden".into()),
                effect: Effect::Deny,
            },
        ],
    ));
    for path in ["review/child/memo", "hidden/child/memo", "../escape"] {
        let patch = format!("*** Begin Patch\n*** Add File: ordinary\n+first\n*** Add File: {path}\n+second\n*** End Patch");
        assert!(call(&registry, "apply_patch", json!({"patch_text":patch}))
            .await
            .is_err());
        assert!(!dir.path().join("ordinary").exists());
        assert!(!dir.path().join("hidden").exists());
        assert!(!dir.path().join("review").exists());
    }
    call(
        &registry,
        "write",
        json!({"path":"fresh/deep/memo","content":"new"}),
    )
    .await
    .unwrap();
    assert_eq!(
        fs::read_to_string(dir.path().join("fresh/deep/memo")).unwrap(),
        "new"
    );
    assert!(call(
        &registry,
        "write",
        json!({"path":"hidden/deep/memo","content":"denied"})
    )
    .await
    .is_err());
    assert!(!dir.path().join("hidden").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn writes_refuse_symlink_and_hardlink_aliases() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("work");
    fs::create_dir(&workspace).unwrap();
    let outside = dir.path().join("secret");
    fs::write(&outside, "safe").unwrap();
    symlink(&outside, workspace.join("link")).unwrap();
    symlink(dir.path(), workspace.join("dir")).unwrap();
    fs::hard_link(&outside, workspace.join("hard")).unwrap();
    let registry = Arc::new(registry(&workspace, Some(Preset::Workspace), &[]));
    for path in [
        "link",
        "dir/secret",
        "dir/unpublished/new",
        "hard",
        "../secret",
    ] {
        assert!(
            call(&registry, "write", json!({"path":path,"content":"unsafe"}))
                .await
                .is_err(),
            "{path}"
        );
        assert_eq!(fs::read_to_string(&outside).unwrap(), "safe");
    }
    assert!(!dir.path().join("unpublished").exists());
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
fn sandbox_present() -> bool {
    #[cfg(target_os = "linux")]
    if ["/usr/bin/bwrap", "/bin/bwrap", "/usr/local/bin/bwrap"]
        .into_iter()
        .all(|path| !Path::new(path).is_file())
    {
        assert_ne!(
            std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
            Ok("1"),
            "Bubblewrap is required for the Linux sandbox integration tests"
        );
        eprintln!("Skipping Linux sandbox integration because system Bubblewrap is absent");
        return false;
    }
    argentic_harness::tools::shell_preflight().unwrap();
    true
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
#[tokio::test]
async fn context_pressure_keeps_the_first_and_last_diagnostics_of_each_shell_stream() {
    use argentic_harness::{
        config::Settings,
        providers::{Chunk, Finish, Message, ScriptedProvider},
        r#loop::{Harness, Work},
    };
    if !sandbox_present() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let tools = Arc::new(registry(root.path(), Some(Preset::Workspace), &[]).with_shell());
    // Both streams contain text identical to the rendering delimiters.
    let command = r#"printf 'build-start\n%6144s\nstderr:\n%6144sbuild-end' x x
printf 'test-start\n%6144s\nstdout:\n%6144stest-end' x x >&2
exit 7"#;
    let provider = ScriptedProvider::new(vec![
        vec![
            Ok(Chunk::ToolCall(ToolCall {
                id: "build".into(),
                name: "shell".into(),
                arguments: json!({"command":command}).to_string(),
            })),
            Ok(Chunk::End {
                finish: Finish::ToolCalls,
                usage: None,
            }),
        ],
        vec![
            Ok(Chunk::Text("Build failed".into())),
            Ok(Chunk::End {
                finish: Finish::Stop,
                usage: None,
            }),
        ],
    ]);
    let work = Work {
        model: "script/test".parse().unwrap(),
        reasoning_effort: None,
        messages: vec![Message::User(
            "Run the build and check both streams.".into(),
        )],
        submission_required: false,
        max_corrections: 0,
    };
    let report = Harness::new(Arc::new(provider), tools, Settings::default())
        .with_context_window(Some(8192))
        .run(
            work,
            &(),
            tokio::sync::mpsc::channel(1).1,
            CancellationToken::new(),
        )
        .await;
    assert!(report.outcome.is_ok(), "{:?}", report.outcome);
    let Some(Message::Tool { content, .. }) = report.messages.get(2) else {
        panic!("lost the most recent shell result");
    };
    assert!(content.len() <= 4096);
    let page: Value = serde_json::from_str(content).unwrap();
    let text = page["text"].as_str().unwrap();
    assert!(text.starts_with("Exit status: 7\n"));
    assert!(text.contains("stdout:\nbuild-start\n"));
    assert!(text.contains("build-end\nstderr:\ntest-start\n"));
    assert!(text.ends_with("test-end"));
    println!(
        "coding context: all four stream endpoints in {} tool JSON bytes, 8192-token window",
        content.len()
    );
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
#[tokio::test]
async fn large_build_logs_keep_both_final_diagnostics_without_changing_check_capture() {
    if !sandbox_present() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(root.path(), Some(Preset::Workspace), &[]).with_shell());
    let command = "printf 'build-start%540000sbuild-end' x; printf 'test-start%540000stest-end' x >&2; exit 7";
    let page = registry
        .read_tool(
            ToolCall {
                name: "shell".into(),
                id: "build".into(),
                arguments: json!({"command":command}).to_string(),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(page.text.starts_with("Exit status: 7\n"));
    assert!(page.text.len() <= 50 * 1024 && page.next_cursor.is_none());
    let capture = fs::read_to_string(page.overflow.unwrap().path()).unwrap();
    for label in ["build-start", "build-end", "test-start", "test-end"] {
        assert!(page.text.contains(label), "missing {label} from preview");
        assert!(capture.contains(label), "missing {label} from artifact");
    }
    assert_eq!(
        capture
            .matches("[Shell output capture limit reached]")
            .count(),
        2
    );

    let check = registry
        .completion_check(
            "check".into(),
            command.into(),
            30000,
            false,
            CancellationToken::new(),
            &argentic_harness::config::Settings::default(),
        )
        .await
        .unwrap();
    assert!(check.truncated);
    assert!(check.stdout.starts_with("build-start") && !check.stdout.contains("build-end"));
    assert!(check.stderr.starts_with("test-start") && !check.stderr.contains("test-end"));
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
#[tokio::test]
async fn completion_check_retains_physical_end_on_staging_budget_error() {
    if !sandbox_present() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(root.path(), Some(Preset::Workspace), &[]).with_shell());
    let settings = argentic_harness::config::Settings::resolve(
        &json!({"shellStageMiB": 1}),
        &json!({}),
        &json!({}),
    )
    .unwrap();
    let error = registry
        .completion_check(
            "check".into(),
            "printf '%1100000s' x > marker".into(),
            30000,
            false,
            CancellationToken::new(),
            &settings,
        )
        .await
        .unwrap_err();
    assert!(error.detail.contains("byte budget exceeded"), "{error:?}");
    assert!(error.physical_end_confirmed, "{error:?}");
    assert!(!root.path().join("marker").exists());
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
#[tokio::test]
async fn shell_cleans_restrictive_staging_directories_after_failure() {
    if !sandbox_present() {
        return;
    }
    let workspace = tempfile::tempdir().unwrap();
    let staging = tempfile::tempdir().unwrap();
    let registry = Arc::new(
        registry(workspace.path(), Some(Preset::Workspace), &[])
            .with_shell()
            .with_shell_staging_directory(staging.path().canonicalize().unwrap()),
    );
    let result = call(&registry, "shell", json!({
        "command": "mkdir -p nested/private; touch nested/private/file; chmod 000 nested/private; exit 1"
    })).await;
    assert!(result.is_err());
    assert_eq!(fs::read_dir(staging.path()).unwrap().count(), 0);
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn linux_shell_lists_mount_parents_and_supports_posix_semaphores() {
    if !sandbox_present() {
        return;
    }
    let workspace = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(workspace.path(), Some(Preset::Workspace), &[]).with_shell());
    let output = call(
        &registry,
        "shell",
        json!({
            "command": r#"
            set -e
            ls /
            ls /run
            find / -maxdepth 1
            if command -v python3 >/dev/null; then
                python3 -c 'import multiprocessing as m; m.Lock(); print("semaphore ready")'
            else
                echo "python3 unavailable"
            fi
        "#
        }),
    )
    .await
    .unwrap();
    assert!(output.starts_with("Exit status: 0\n"), "{output}");
    assert!(output.contains("\n/workspace\n"), "{output}");
    let required = std::env::var("ARGENTIC_REQUIRE_LANDLOCK").as_deref() == Ok("1");
    if required {
        assert!(
            output.starts_with("Exit status: 0\nLandlock: applied\n"),
            "{output}"
        );
    }
    if Path::new("/usr/bin/python3").is_file() {
        assert!(output.contains("semaphore ready"), "{output}");
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn linux_shell_can_compile_c_and_import_python_stdlib() {
    if !sandbox_present() {
        return;
    }
    let workspace = tempfile::tempdir().unwrap();
    fs::write(
        workspace.path().join("main.c"),
        "#include <stdio.h>\nint main(void) { puts(\"C compiler ready\"); return 0; }\n",
    )
    .unwrap();
    let registry = Arc::new(registry(workspace.path(), Some(Preset::Workspace), &[]).with_shell());
    let output = call(&registry, "shell", json!({
        "command": "gcc -o /tmp/hello main.c && /tmp/hello && python3 -c 'import json; print(json.dumps(\"Python stdlib ready\"))'"
    })).await.unwrap();
    assert!(output.starts_with("Exit status: 0\n"), "{output}");
    assert!(output.contains("\nC compiler ready\n"), "{output}");
    assert!(output.contains("\n\"Python stdlib ready\"\n"), "{output}");
    assert!(!workspace.path().join("hello").exists());
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_isolates_host_files_network_and_denied_reads() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join("work");
    fs::create_dir(&workspace).unwrap();
    let outside = dir.path().join("outside");
    fs::write(&outside, "host data").unwrap();
    fs::write(workspace.join("hidden"), "private").unwrap();
    fs::write(workspace.join("visible"), "workspace data").unwrap();
    fs::create_dir(workspace.join(".git")).unwrap();
    fs::write(workspace.join(".git/config"), "private host metadata").unwrap();
    let registry = Arc::new(
        registry(
            &workspace,
            Some(Preset::Workspace),
            &[
                Rule {
                    action: Action::Read,
                    pattern: Some("hidden".into()),
                    effect: Effect::Deny,
                },
                Rule {
                    action: Action::Read,
                    pattern: Some("/usr/share/doc/**".into()),
                    effect: Effect::Deny,
                },
            ],
        )
        .with_shell(),
    );
    let command = format!(
        "test ! -e '{}' && test ! -e /usr/share/doc && test ! -e hidden && test ! -e .git && cat visible && \
         ! (printf no > '{}') && ! (printf no > visible) && \
         ! (printf no > /dev/tcp/127.0.0.1/9)",
        outside.display(),
        outside.display()
    );
    let output = call(&registry, "shell", json!({"command":command}))
        .await
        .unwrap();
    assert!(output.starts_with("Exit status: 0"), "{output}");
    assert!(output.contains("workspace data"));
    assert!(output.contains("Operation not permitted"), "{output}");
    let mutation_error = call(
        &registry,
        "write",
        json!({"path":".git/config","content":"changed"}),
    )
    .await
    .unwrap_err();
    assert_eq!(mutation_error, "Write permission denied");
    assert_eq!(
        fs::read_to_string(workspace.join(".git/config")).unwrap(),
        "private host metadata"
    );
    assert_eq!(fs::read_to_string(outside).unwrap(), "host data");
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_ignores_aliased_rule_files_and_decodes_rules_leniently() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(
        root.join(".gitignore"),
        b"# caf\xe9 build outputs\nbuild/\n",
    )
    .unwrap();
    std::os::unix::fs::symlink(".gitignore", root.join(".ignore")).unwrap();
    fs::create_dir_all(root.join("sub/.ignore")).unwrap();
    fs::write(root.join("shared-rules"), "*.tmp\n").unwrap();
    fs::hard_link(root.join("shared-rules"), root.join("sub/.gitignore")).unwrap();
    fs::create_dir(root.join("build")).unwrap();
    fs::write(root.join("build/out.o"), "object").unwrap();
    let registry = Arc::new(registry(root, Some(Preset::Workspace), &[]).with_shell());
    let output = call(
        &registry,
        "shell",
        json!({"command":"test ! -e build/out.o && printf ok > ran.txt"}),
    )
    .await
    .unwrap();
    assert!(output.starts_with("Exit status: 0"), "{output}");
    assert_eq!(fs::read_to_string(root.join("ran.txt")).unwrap(), "ok");
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_publishes_regular_files_and_times_out_with_background_processes() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]).with_shell());
    let output = call(
        &registry,
        "shell",
        json!({"command":"printf hello > shell.txt; cat shell.txt"}),
    )
    .await
    .unwrap();
    assert!(output.starts_with("Exit status: 0"), "{output}");
    assert_eq!(
        fs::read_to_string(dir.path().join("shell.txt")).unwrap(),
        "hello"
    );
    let start = std::time::Instant::now();
    let error = call(
        &registry,
        "shell",
        json!({"command":"(sleep 30; printf bad > late) & wait","timeout_ms":500}),
    )
    .await
    .unwrap_err();
    assert!(error.contains("timed out"), "{error}");
    assert!(start.elapsed() < std::time::Duration::from_secs(5));
    assert!(!dir.path().join("late").exists());
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
fn fixture_git(root: &Path, args: &[&str]) {
    let output = std::process::Command::new("/usr/bin/git")
        .current_dir(root)
        .env_clear()
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args([
            "-c",
            "user.name=Argentic",
            "-c",
            "user.email=fixture@example.invalid",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_builds_twice_and_publishes_only_workspace_changes() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let git = |args: &[&str]| fixture_git(root, args);
    fs::create_dir(root.join("src")).unwrap();
    fs::write(root.join("src/lib.rs"), "pub fn answer() -> u8 { 42 }\n").unwrap();
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"example\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    )
    .unwrap();
    fs::write(root.join(".gitignore"), "/build-cache/\n").unwrap();
    fs::write(root.join("src/.gitignore"), "*.bin\n!keep.bin\n").unwrap();
    fs::write(root.join("src/payload.bin"), "excluded").unwrap();
    fs::write(root.join("src/keep.bin"), "included").unwrap();
    fs::write(root.join(".gitattributes"), "*.txt text\n").unwrap();
    fs::write(root.join("line-endings.txt"), b"windows\r\n").unwrap();
    fs::write(
        root.join("Makefile"),
        concat!(
            ".PHONY: build test\n",
            "build: $(CARGO_TARGET_DIR)/compiled\n",
            "test: build\n",
            "\tgrep -q 42 src/lib.rs\n",
            "$(CARGO_TARGET_DIR)/compiled: src/lib.rs\n",
            "\tmkdir -p $(CARGO_TARGET_DIR)\n",
            "\ttruncate -s 96M $@\n",
            "\techo compiled\n"
        ),
    )
    .unwrap();
    git(&["init", "-q", "--object-format=sha1"]);
    git(&["add", "Cargo.toml", "Makefile", "src/lib.rs"]);
    git(&[
        "-c",
        "user.name=Argentic",
        "-c",
        "user.email=fixture@example.invalid",
        "commit",
        "-qm",
        "Initial fixture",
    ]);
    git(&["config", "http.extraHeader", "fixture-credential"]);
    fs::write(root.join("preserve"), "original").unwrap();
    fs::create_dir(root.join("target")).unwrap();
    fs::File::create(root.join("target/host-only"))
        .unwrap()
        .set_len(2 * 1024 * 1024 * 1024)
        .unwrap();
    fs::File::create(root.join("overlarge.dat"))
        .unwrap()
        .set_len(40 * 1024 * 1024)
        .unwrap();
    let registry = Arc::new(registry(root, Some(Preset::Workspace), &[]).with_shell());
    let build = r#"
        set -e
        if command -v cargo >/dev/null && command -v rustc >/dev/null; then
            export RUSTFLAGS='-C linker=gcc'
            cargo build --offline --verbose
            cargo test --offline --verbose
        else
            make build test
        fi
    "#;
    let first = call(
        &registry,
        "shell",
        json!({"command":format!(r#"
        set -e
        ls -a
        test ! -e target
        test ! -e overlarge.dat
        test ! -e src/payload.bin
        test -f src/keep.bin
        test "$(whoami)" = argentic
        if (echo no >/dev/tcp/127.0.0.1/9); then exit 1; fi
        {build}
        for cache in "$CARGO_HOME" "$npm_config_cache" "$PIP_CACHE_DIR"; do
            case "$cache" in "$ARGENTIC_SCRATCH"/*) ;; *) exit 1 ;; esac
            mkdir -p "$cache"
            touch "$cache/fixture-marker"
        done
        mkdir -p generated/child build-cache empty
        truncate -s 96M build-cache/ignored.dat
        mkfifo build-cache/ignored-fifo
        printf published > generated/child/file
        rm preserve
        ln -s /etc/passwd preserve
        mkfifo generated/fifo
    "#)}),
    )
    .await
    .unwrap();
    assert!(first.starts_with("Exit status: 0"), "{first}");
    assert!(
        first.contains("Compiling example") || first.contains("echo compiled"),
        "{first}"
    );
    assert!(first.contains("\"overlarge.dat\": file exceeds"), "{first}");
    assert!(
        first.contains("\"preserve\": symlink or special file"),
        "{first}"
    );
    assert!(
        first.contains("\"generated/fifo\": symlink or special file"),
        "{first}"
    );
    assert!(first.contains("Publication status: partial"), "{first}");
    assert!(
        first.contains("\"build-cache\": excluded from publication"),
        "{first}"
    );
    assert!(!first.contains("ignored-fifo"), "{first}");
    assert_eq!(
        fs::read_to_string(root.join("generated/child/file")).unwrap(),
        "published"
    );
    assert_eq!(
        fs::read_to_string(root.join("preserve")).unwrap(),
        "original"
    );
    assert!(root.join("empty").is_dir());
    assert!(!root.join("build-cache").exists());
    assert!(!root.join("generated/fifo").exists());
    assert!(root.join("target/host-only").is_file());
    assert!(root.join("overlarge.dat").is_file());

    let second = call(
        &registry,
        "shell",
        json!({"command":format!(r#"
        set -e
        {build}
        for cache in "$CARGO_HOME" "$npm_config_cache" "$PIP_CACHE_DIR"; do
            test -f "$cache/fixture-marker"
        done
        git log -1 --format=%s
        git diff --exit-code
        git diff --cached --exit-code
        test "$(git status --short -- generated/child/file)" = '?? generated/child/file'
        test -z "$(git config --get http.extraHeader)"
        printf 'pub fn answer() -> u8 {{ 43 }}\n' > src/lib.rs
        git diff -- src/lib.rs
        git diff --stat
        git add src/lib.rs
        git commit -qm 'Shell-only commit'
        git log -1 --format=%s
    "#)}),
    )
    .await
    .unwrap();
    assert!(second.starts_with("Exit status: 0"), "{second}");
    assert!(
        second.contains("Fresh example") || second.contains("Nothing to be done for 'build'"),
        "{second}"
    );
    assert!(second.contains("Argentic workspace baseline"), "{second}");
    assert!(second.contains("Shell-only commit"), "{second}");
    assert!(second.contains("1 file changed"), "{second}");
    assert!(second.contains("+pub fn answer() -> u8 { 43 }"), "{second}");
    assert_eq!(
        fs::read_to_string(root.join("src/lib.rs")).unwrap(),
        "pub fn answer() -> u8 { 43 }\n"
    );
    assert!(fs::read_to_string(root.join(".git/config"))
        .unwrap()
        .contains("fixture-credential"));

    for denied in [".git", ".git/objects/**"] {
        let restricted = Arc::new(
            self::registry(
                root,
                Some(Preset::Workspace),
                &[Rule {
                    action: Action::Read,
                    pattern: Some(denied.into()),
                    effect: Effect::Deny,
                }],
            )
            .with_shell(),
        );
        let output = call(
            &restricted,
            "shell",
            json!({"command":"test ! -e .git && test -z \"$ARGENTIC_SCRATCH\""}),
        )
        .await
        .unwrap();
        assert!(output.starts_with("Exit status: 0"), "{output}");
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_git_preserves_partial_index_and_identifies_edits_from_this_work() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fixture_git(root, &["init", "-q", "--object-format=sha1"]);
    fs::write(root.join("partial"), "first\n").unwrap();
    fs::write(root.join("gone"), "removed\n").unwrap();
    fs::write(root.join(".env"), "private history").unwrap();
    fs::write(root.join("excluded"), "ignored history").unwrap();
    fixture_git(root, &["add", "-A"]);
    fixture_git(root, &["commit", "-qm", "Unavailable host message"]);
    fixture_git(root, &["pack-refs", "--all"]);
    fs::write(root.join("partial"), "second\n").unwrap();
    fs::write(root.join("new"), "staged\n").unwrap();
    fixture_git(root, &["add", "partial", "new"]);
    fixture_git(root, &["update-index", "--chmod=+x", "new"]);
    fs::write(root.join("partial"), "user\n").unwrap();
    fs::write(root.join(".gitignore"), "excluded\n").unwrap();
    for path in ["gone", ".env", "excluded"] {
        fs::remove_file(root.join(path)).unwrap();
    }
    // Even the host's read-only plumbing must not run a checkout-configured command.
    fixture_git(root, &["config", "core.fsmonitor", "touch must-not-exist"]);
    let index = fs::read(root.join(".git/index")).unwrap();
    let registry = Arc::new(registry(root, Some(Preset::Workspace), &[]).with_shell());
    let inspect = r#"
        set -eu
        test "$(git show HEAD:partial)" = first
        test "$(git show :partial)" = second
        test "$(git show :new)" = staged
        test "$(git show HEAD:gone)" = removed
        test "$(git ls-tree -r --name-only HEAD)" = "$(printf 'gone\npartial')"
        test "$(git ls-files)" = "$(printf 'gone\nnew\npartial')"
        test "$(git status --short -- partial)" = 'MM partial'
        test "$(git status --short -- gone)" = ' D gone'
        test "$(git status --short -- .gitignore)" = '?? .gitignore'
        test "$(git config --get core.fsmonitor || true)" = ''
        git diff --cached -- new
        git diff HEAD -- partial
    "#;
    let first = call(&registry, "shell", json!({"command":inspect}))
        .await
        .unwrap();
    assert!(
        first.starts_with("Exit status: 0") && first.contains("filtered checkout"),
        "{first}"
    );
    assert!(
        first.contains("new file mode 100755") && first.contains("+user"),
        "{first}"
    );
    assert!(!first.contains("Previously published"), "{first}");
    call(
        &registry,
        "edit",
        json!({"path":"partial","old_text":"user","new_text":"agent"}),
    )
    .await
    .unwrap();
    let edit = call(
        &registry,
        "shell",
        json!({"command":format!("{inspect}\ngit add -A && git commit -qm local")}),
    )
    .await
    .unwrap();
    assert!(
        edit.starts_with("Exit status: 0") && edit.contains("+agent"),
        "{edit}"
    );
    assert!(
        edit.contains("\"partial\" (already differed from current index)"),
        "{edit}"
    );
    let again = call(&registry, "shell", json!({"command":inspect}))
        .await
        .unwrap();
    assert!(
        again.starts_with("Exit status: 0") && again.contains("+agent"),
        "{again}"
    );
    fn version(text: &str) -> &str {
        text.split_once("(view ")
            .unwrap()
            .1
            .split_once(')')
            .unwrap()
            .0
    }
    assert_ne!(version(&first), version(&edit));
    assert_eq!(version(&edit), version(&again));
    assert_eq!(fs::read(root.join(".git/index")).unwrap(), index);
    assert!(!root.join("must-not-exist").exists());
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_git_rechecks_admission_and_content_in_the_same_work() {
    use argentic_harness::{config::Settings, tools::WorkResources};

    if !sandbox_present() {
        return;
    }
    async fn inspect(registry: &Arc<Registry>, command: &str) {
        let page = call(registry, "shell", json!({"command": command}))
            .await
            .unwrap();
        assert!(
            page.starts_with("Exit status: 0") && page.contains("filtered checkout"),
            "{page}"
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fixture_git(root, &["init", "-q", "--object-format=sha1"]);
    let path = root.join("item");
    fs::write(&path, "old").unwrap();
    fs::write(root.join("local"), "ignored later").unwrap();
    fs::write(root.join("restricted"), "denied later").unwrap();
    fixture_git(root, &["add", "-A"]);
    fixture_git(root, &["commit", "-qm", "Fixture"]);
    let index = fs::read(root.join(".git/index")).unwrap();
    let mtime = path.metadata().unwrap().modified().unwrap();
    let resources = Arc::new(WorkResources::new(&Settings::default()));
    let view = |rules: &[Rule]| {
        Arc::new(
            registry(root, Some(Preset::Workspace), rules)
                .with_shell()
                .with_work_resources(resources.clone()),
        )
    };
    let full = view(&[]);
    let list = r#"test "$(git ls-files)" = "$(printf 'item\nlocal\nrestricted')""#;
    inspect(&full, list).await;

    fs::write(&path, "ext").unwrap();
    fs::File::open(&path).unwrap().set_modified(mtime).unwrap();
    fs::write(root.join(".ignore"), "local\n").unwrap();
    let limited = view(&[Rule {
        action: Action::Read,
        pattern: Some("restricted".into()),
        effect: Effect::Deny,
    }]);
    inspect(
        &limited,
        r#"
        set -eu
        test ! -e local
        test ! -e restricted
        test "$(git ls-tree -r --name-only HEAD)" = item
        test "$(git ls-files)" = item
        test "$(git cat-file --batch-all-objects --batch-check='%(objecttype)' | grep -c '^blob$')" = 1
        test "$(git show :item)" = old
        test "$(cat item)" = ext
        if (printf blocked > item) 2>/dev/null; then exit 1; fi
    "#,
    )
    .await;
    assert_eq!(fs::read(&path).unwrap(), b"ext");
    fs::remove_file(root.join(".ignore")).unwrap();
    inspect(
        &full,
        &format!(r#"{list} && test "$(git show :item)" = old && test "$(cat item)" = ext && printf new > item"#),
    )
    .await;
    assert_eq!(fs::read(path).unwrap(), b"new");
    assert_eq!(fs::read(root.join(".git/index")).unwrap(), index);
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_git_falls_back_when_checkout_layers_are_unavailable_or_screened() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fixture_git(root, &["init", "-q"]);
    let key = "test-provider-key-in-an-old-blob-123456";
    fs::write(root.join("example"), key).unwrap();
    fixture_git(root, &["add", "example"]);
    fixture_git(root, &["commit", "-qm", "fixture"]);
    fs::write(root.join("example"), "public\n").unwrap();
    let registry = Arc::new(
        registry(root, Some(Preset::Workspace), &[])
            .with_shell()
            .with_repository_credentials(&[key]),
    );
    for broken_index in [false, true] {
        if broken_index {
            fs::write(root.join(".git/index"), "corrupt").unwrap();
        }
        let view = call(&registry, "shell", json!({"command":r#"
            set -e
            test "$(git show HEAD:example)" = public
            test "$(git show :example)" = public
            test "$(git cat-file --batch-all-objects --batch-check='%(objecttype)' | sort | tr '\n' ' ')" = 'blob commit tree '
        "#})).await.unwrap();
        assert!(view.starts_with("Exit status: 0"), "{view}");
        assert!(
            view.contains("checkout HEAD and index unavailable"),
            "{view}"
        );
        assert!(!view.contains(key));
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_git_baseline_uses_only_visible_files_from_a_large_checkout() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fixture_git(root, &["init", "-q", "--object-format=sha256"]);
    fs::write(root.join("visible"), "before\n").unwrap();
    fs::write(root.join("credentials"), "fixture-current").unwrap();
    fs::create_dir(root.join(".aws")).unwrap();
    fs::write(root.join(".aws/credentials"), "fixture-historical").unwrap();
    fs::File::create(root.join("archive"))
        .unwrap()
        .set_len(68 * 1024 * 1024)
        .unwrap();
    fixture_git(root, &["add", "-A"]);
    fixture_git(root, &["commit", "-qm", "Fixture history"]);
    fixture_git(root, &["rm", "-q", ".aws/credentials", "archive"]);
    fixture_git(root, &["commit", "-qm", "Current fixture"]);
    fixture_git(root, &["-c", "core.compression=0", "repack", "-ad"]);
    let pack = fs::read_dir(root.join(".git/objects/pack"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "pack"))
        .unwrap();
    assert!(pack.metadata().unwrap().len() > 64 * 1024 * 1024);

    let loose_files = tempfile::tempdir().unwrap();
    let paths = loose_files.path().join("paths");
    let mut list = String::new();
    for index in 0..768 {
        use std::fmt::Write as _;
        let path = loose_files.path().join(format!("blob-{index}"));
        fs::write(&path, format!("loose file {index}")).unwrap();
        writeln!(list, "{}", path.display()).unwrap();
    }
    fs::write(&paths, list).unwrap();
    let result = std::process::Command::new("/usr/bin/git")
        .current_dir(root)
        .env_clear()
        .args(["hash-object", "-w", "--stdin-paths"])
        .stdin(fs::File::open(&paths).unwrap())
        .stdout(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(result.success());

    let registry = Arc::new(registry(root, Some(Preset::Workspace), &[]).with_shell());
    let first = call(
        &registry,
        "shell",
        json!({"command": r#"
            set -e
            ls
            test ! -e credentials
            test "$(git ls-tree -r --name-only HEAD)" = visible
            test "$(git log --format=%s)" = 'Argentic workspace baseline'
            test "$(git cat-file --batch-all-objects --batch-check='%(objecttype)' | sort | tr '\n' ' ')" = 'blob commit tree '
            test -z "$(git status --short)"
            printf 'after\n' > visible
            git diff -- visible
            git diff --stat
        "#}),
    )
    .await
    .unwrap();
    assert!(first.starts_with("Exit status: 0"), "{first}");
    assert!(
        first.contains("+after") && first.contains("1 file changed"),
        "{first}"
    );

    // Publishing a worktree edit must not absorb the change into HEAD or the index.
    let second = call(
        &registry,
        "shell",
        json!({"command": r#"
            set -e
            test "$(git show HEAD:visible)" = before
            test "$(git show :visible)" = before
            test "$(cat visible)" = after
            test "$(git cat-file --batch-all-objects --batch-check='%(objecttype)' | sort | tr '\n' ' ')" = 'blob commit tree '
            test "$(git status --short)" = ' M visible'
            git diff -- visible
        "#}),
    )
    .await
    .unwrap();
    assert!(second.starts_with("Exit status: 0"), "{second}");
    assert!(
        second.contains("+after") && second.contains("-before"),
        "{second}"
    );
    // A real index update is reflected on the next call. Once committed, the
    // old contents must also disappear from the synthetic object store.
    fixture_git(root, &["add", "visible"]);
    let staged = call(
        &registry,
        "shell",
        json!({"command": r#"
        set -e
        test "$(git show HEAD:visible)" = before
        test "$(git show :visible)" = after
        test "$(git status --short)" = 'M  visible'
        git diff --cached -- visible
    "#}),
    )
    .await
    .unwrap();
    assert!(
        staged.starts_with("Exit status: 0") && staged.contains("+after"),
        "{staged}"
    );
    fixture_git(root, &["commit", "-qm", "Second fixture"]);
    let committed = call(&registry, "shell", json!({"command": r#"
        set -e
        test "$(git show HEAD:visible)" = after
        test "$(git cat-file --batch-all-objects --batch-check='%(objecttype)' | sort | tr '\n' ' ')" = 'blob commit tree '
        test -z "$(git status --short)"
    "#})).await.unwrap();
    assert!(committed.starts_with("Exit status: 0"), "{committed}");
    assert_eq!(
        fs::read_to_string(root.join("credentials")).unwrap(),
        "fixture-current"
    );

    let restricted = Arc::new(
        self::registry(
            root,
            Some(Preset::Workspace),
            &[Rule {
                action: Action::Read,
                pattern: Some("visible".into()),
                effect: Effect::Deny,
            }],
        )
        .with_shell(),
    );
    let filtered = call(
        &restricted,
        "shell",
        json!({"command": r#"
            set -e
            test ! -e visible
            git rev-parse --verify HEAD
            test -z "$(git ls-tree -r --name-only HEAD)"
            test -z "$(git status --short)"
        "#}),
    )
    .await
    .unwrap();
    assert!(filtered.starts_with("Exit status: 0"), "{filtered}");

    let linked_parent = tempfile::tempdir().unwrap();
    let linked = linked_parent.path().join("worktree");
    fixture_git(
        root,
        &["worktree", "add", "--detach", linked.to_str().unwrap()],
    );
    assert!(linked.join(".git").is_file());
    fs::write(linked.join("visible"), "worktree\n").unwrap();
    let linked_registry =
        Arc::new(self::registry(&linked, Some(Preset::Workspace), &[]).with_shell());
    let linked_output = call(
        &linked_registry,
        "shell",
        json!({"command": r#"
            set -e
            test "$(git show HEAD:visible)" = worktree
            test -z "$(git status --short)"
        "#}),
    )
    .await
    .unwrap();
    assert!(
        linked_output.starts_with("Exit status: 0"),
        "{linked_output}"
    );
    assert!(
        linked_output.contains("checkout HEAD and index unavailable"),
        "{linked_output}"
    );
    let policy = Policy::compile_rules(&linked, None, Some(Preset::Workspace), None, &[])
        .unwrap()
        .with_directories(vec![(root.to_owned(), Zone::ReadDirectory)]);
    let authorized = Arc::new(
        Registry::new(&[linked.clone(), root.to_owned()], policy, json!(true))
            .unwrap()
            .with_shell(),
    );
    let linked_diff = call(
        &authorized,
        "shell",
        json!({"command": "git diff -- visible"}),
    )
    .await
    .unwrap();
    assert!(
        linked_diff.contains("-after") && linked_diff.contains("+worktree"),
        "{linked_diff}"
    );
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_skips_sensitive_creates_and_overwrites_but_publishes_other_edits() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join(".env.example"), "template").unwrap();
    let shell = Arc::new(registry(root, Some(Preset::Workspace), &[]).with_shell());
    for existing in [false, true] {
        if existing {
            fs::write(root.join(".env"), "keep original").unwrap();
        }
        let output = call(
            &shell,
            "shell",
            json!({"command":"set -e; test ! -e .env; cp .env.example .env; cp .env.example .env.local; echo keep > other.txt"}),
        )
        .await
        .unwrap();
        for path in [".env", ".env.local"] {
            assert!(
                output.contains(&format!("{path:?}: requires approval")),
                "{output}"
            );
        }
        assert!(output.contains("Publication status: partial"), "{output}");
        assert_eq!(
            fs::read_to_string(root.join("other.txt")).unwrap(),
            "keep\n"
        );
        fs::remove_file(root.join("other.txt")).unwrap();
        assert!(!root.join(".env.local").exists());
        if existing {
            assert_eq!(
                fs::read_to_string(root.join(".env")).unwrap(),
                "keep original"
            );
        } else {
            assert!(!root.join(".env").exists());
        }
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_keeps_allowed_edits_and_reports_unpublished_paths() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(
        root.join(".gitignore"),
        ".env\n*.log\noutput/\nblocked/ignored\n",
    )
    .unwrap();
    fs::write(root.join(".env"), "VALUE=1\n").unwrap();
    fs::write(root.join("output"), "keep the file").unwrap();
    fs::write(root.join("original"), "keep the hard link").unwrap();
    fs::hard_link(root.join("original"), root.join("alias")).unwrap();
    std::os::unix::fs::symlink("original", root.join("link")).unwrap();
    fs::File::create(root.join("oversized"))
        .unwrap()
        .set_len(40 * 1024 * 1024)
        .unwrap();
    fs::create_dir_all(root.join("remove/child")).unwrap();
    fs::write(root.join("remove/child/file"), "remove me").unwrap();
    fs::create_dir(root.join("blocked")).unwrap();
    fs::write(root.join("blocked/ignored"), "keep me").unwrap();
    fs::write(root.join("blocked/visible"), "remove me").unwrap();
    let rules = [Action::Read, Action::Write].map(|action| Rule {
        action,
        pattern: Some(".env".into()),
        effect: Effect::Allow,
    });
    let registry = Arc::new(registry(root, Some(Preset::Workspace), &rules).with_shell());
    let output = call(
        &registry,
        "shell",
        json!({"command": r#"
            set -e
            test "$(cat .env)" = 'VALUE=1'
            printf 'OTHER=2\n' >> .env
            test ! -e oversized && test ! -e alias && test ! -e link
            printf not-published > oversized
            printf not-published > alias
            mkdir -p link/child node_modules .venv
            touch link/child/local node_modules/local .venv/local test.log
            rm -r remove blocked
            rm output
            mkdir output
            printf yes > published
        "#}),
    )
    .await
    .unwrap();
    assert!(
        output
            .starts_with("Exit status: 0\nPublication status: partial (6 applied, 8 discarded)\n"),
        "{output}"
    );
    for path in [
        "oversized",
        "alias",
        "link",
        "node_modules",
        ".venv",
        "test.log",
        "output",
        "blocked",
    ] {
        assert!(output.contains(&format!("{path:?}:")), "{output}");
    }
    assert!(output.contains("removed 2 empty directories"), "{output}");
    assert_eq!(
        fs::read_to_string(root.join(".env")).unwrap(),
        "VALUE=1\nOTHER=2\n"
    );
    assert_eq!(fs::read_to_string(root.join("published")).unwrap(), "yes");
    assert_eq!(
        fs::read_to_string(root.join("alias")).unwrap(),
        "keep the hard link"
    );
    assert_eq!(
        fs::read_link(root.join("link")).unwrap(),
        Path::new("original")
    );
    assert_eq!(
        fs::metadata(root.join("oversized")).unwrap().len(),
        40 * 1024 * 1024
    );
    assert_eq!(
        fs::read_to_string(root.join("output")).unwrap(),
        "keep the file"
    );
    assert_eq!(
        fs::read_to_string(root.join("blocked/ignored")).unwrap(),
        "keep me"
    );
    for path in [
        "remove",
        "node_modules",
        ".venv",
        "test.log",
        "blocked/visible",
    ] {
        assert!(!root.join(path).exists(), "{path}");
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_stops_on_staging_budget_during_execution() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]).with_shell());
    let output = call(
        &registry,
        "shell",
        json!({"command": "test \"$(ulimit -n)\" -le 256 && test \"$(ulimit -u)\" -le 4096"}),
    )
    .await
    .unwrap();
    assert!(output.starts_with("Exit status: 0"), "{output}");
    for (command, expected) in [
        (
            "for i in {1..37}; do truncate -s 14M part-$i; done; sleep 15",
            "byte budget",
        ),
        ("touch item-{1..50001}; sleep 15", "entry or depth budget"),
    ] {
        let error = call(
            &registry,
            "shell",
            json!({"command":command,"timeout_ms":10000}),
        )
        .await
        .unwrap_err();
        assert!(error.contains(expected), "{error}");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_refuses_private_publication_before_applying_other_changes() {
    if !sandbox_present() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("auth.json"), "private").unwrap();
    let registry = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]).with_shell());
    let error = call(
        &registry,
        "shell",
        json!({"command": "test ! -e auth.json && printf new > auth.json && printf new > visible"}),
    )
    .await
    .unwrap_err();
    assert!(error.starts_with("Shell workspace publication:"), "{error}");
    assert_eq!(
        fs::read_to_string(dir.path().join("auth.json")).unwrap(),
        "private"
    );
    assert!(!dir.path().join("visible").exists());
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[tokio::test]
async fn shell_validates_additional_roots_before_publishing_workspace_edits() {
    if !sandbox_present() {
        return;
    }
    let workspace = tempfile::tempdir().unwrap();
    let extra = tempfile::tempdir().unwrap();
    let workspace = workspace.path().canonicalize().unwrap();
    let extra = extra.path().canonicalize().unwrap();
    fs::write(workspace.join("visible"), "original").unwrap();
    fs::write(extra.join("auth.json"), "private").unwrap();
    let policy = Policy::compile_rules(&workspace, None, Some(Preset::Workspace), None, &[])
        .unwrap()
        .with_directories(vec![(extra.clone(), Zone::WriteDirectory)]);
    let registry = Arc::new(
        Registry::new(
            &[workspace.clone(), extra.clone()],
            policy,
            json!({"type":"object"}),
        )
        .unwrap()
        .with_writes()
        .with_shell(),
    );
    let error = call(
        &registry,
        "shell",
        json!({"command":"printf changed > visible && printf changed > /directories/1/auth.json"}),
    )
    .await
    .unwrap_err();
    assert!(error.starts_with("Shell workspace publication:"), "{error}");
    assert_eq!(
        fs::read_to_string(workspace.join("visible")).unwrap(),
        "original"
    );
    assert_eq!(
        fs::read_to_string(extra.join("auth.json")).unwrap(),
        "private"
    );
}

#[tokio::test]
async fn shell_asks_and_denials_are_checked_before_launch() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(
        registry(
            dir.path(),
            Some(Preset::Workspace),
            &[
                Rule {
                    action: Action::Shell,
                    pattern: Some("echo review *".into()),
                    effect: Effect::Ask,
                },
                Rule {
                    action: Action::Shell,
                    pattern: Some("printf blocked >out".into()),
                    effect: Effect::Deny,
                },
            ],
        )
        .with_shell(),
    );
    for command in ["true && echo review", "true | printf blocked >out"] {
        let error = call(&registry, "shell", json!({"command":command}))
            .await
            .unwrap_err();
        assert_eq!(error, "Shell permission denied");
    }
    assert!(!dir.path().join("out").exists());
}

#[test]
fn network_globs_match_hosts_and_ip_aliases_by_most_restrictive_effect() {
    let path = std::env::current_dir().unwrap();
    let rules = [
        network_rule("*.Example.COM.", Effect::Allow),
        network_rule("review.example.com", Effect::Ask),
        network_rule("hidden.example.com", Effect::Deny),
        network_rule("0:0:0:*:ffff:7f00:0001", Effect::Deny),
    ];
    let policy = Policy::compile_rules(&path, None, Some(Preset::Workspace), None, &rules).unwrap();
    for (host, effect) in [
        ("nested.sub.example.com", Effect::Allow),
        ("WWW.Example.Com.", Effect::Allow),
        ("review.example.com", Effect::Ask),
        ("hidden.example.com", Effect::Deny),
        ("example.com", Effect::Deny),
        ("example.com.invalid", Effect::Deny),
        ("127.0.0.1", Effect::Deny),
        ("::ffff:127.0.0.1", Effect::Deny),
    ] {
        assert_eq!(
            policy.decide(Action::Network, host, Zone::Workspace),
            effect,
            "{host}"
        );
    }
    let full = Policy::compile_rules(&path, None, Some(Preset::Full), None, &rules).unwrap();
    assert_eq!(
        full.decide(Action::Network, "127.0.0.1", Zone::Workspace),
        Effect::Deny
    );
    assert_eq!(
        full.decide(Action::Network, "other.example", Zone::Outside),
        Effect::Allow
    );
}

fn network_rule(pattern: &str, effect: Effect) -> Rule {
    Rule {
        action: Action::Network,
        pattern: Some(pattern.into()),
        effect,
    }
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
mod shell_proxy_tests {
    use super::*;
    use argentic_harness::tools::ShellNetwork;
    use axum::{routing::get, Router};
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn server() -> (u16, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let routes = Router::new()
            .route(
                "/",
                get(|headers: axum::http::HeaderMap| async move {
                    assert!(!headers.contains_key("proxy-authorization"));
                    format!("reached {}", headers["host"].to_str().unwrap())
                }),
            )
            .route(
                "/redirect",
                get(|| async {
                    axum::response::Redirect::temporary("http://blocked.invalid/never")
                }),
            );
        (
            port,
            tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() }),
        )
    }

    async fn shell_text(registry: &Arc<Registry>, command: String) -> String {
        call(
            registry,
            "shell",
            json!({"command":command,"timeout_ms":15_000}),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn shell_proxy_allows_http_and_blocks_opaque_connect_and_direct_network() {
        if !sandbox_present() {
            return;
        }
        let (port, server) = server().await;
        let dir = tempfile::tempdir().unwrap();
        let registry = Arc::new(
            registry(
                dir.path(),
                Some(Preset::Workspace),
                &[network_rule("127.0.0.1", Effect::Allow)],
            )
            .with_shell()
            .with_shell_network(ShellNetwork::Intercept),
        );
        let output = shell_text(
            &registry,
            format!(
                "curl -sSf --max-time 5 http://127.0.0.1:{port}/ && \\
             ! curl -sSf --max-time 5 --proxytunnel http://127.0.0.1:{port}/ && \\
             ! (printf x > /dev/tcp/127.0.0.1/{port})"
            ),
        )
        .await;
        assert!(output.starts_with("Exit status: 0\n"), "{output}");
        assert_eq!(
            output.matches(&format!("reached 127.0.0.1:{port}")).count(),
            1,
            "{output}"
        );
        server.abort();
    }

    #[tokio::test]
    async fn shell_proxy_refuses_denied_hosts_redirects_and_implicit_private_addresses() {
        if !sandbox_present() {
            return;
        }
        let (port, server) = server().await;
        let dir = tempfile::tempdir().unwrap();
        let allowed = Arc::new(
            registry(
                dir.path(),
                Some(Preset::Workspace),
                &[
                    network_rule("127.0.0.1", Effect::Allow),
                    network_rule("blocked.invalid", Effect::Deny),
                ],
            )
            .with_shell()
            .with_shell_network(ShellNetwork::Intercept),
        );
        for url in [
            "http://blocked.invalid/".into(),
            format!("http://127.0.0.1:{port}/redirect"),
        ] {
            let output = shell_text(
                &allowed,
                format!("curl -sS --max-time 5 -L --fail-with-body {url}"),
            )
            .await;
            assert!(output.starts_with("Exit status: 22\n"), "{output}");
            assert!(
                output.contains("Argentic network policy denied this destination"),
                "{output}"
            );
        }
        let implicit = Arc::new(
            registry(dir.path(), Some(Preset::Full), &[])
                .with_shell()
                .with_shell_network(ShellNetwork::Intercept),
        );
        let output = shell_text(
            &implicit,
            format!("curl -sS --max-time 5 --fail-with-body http://127.0.0.1:{port}/"),
        )
        .await;
        assert!(output.starts_with("Exit status: 22\n"), "{output}");
        assert!(
            output.contains("Argentic network policy denied this destination"),
            "{output}"
        );
        server.abort();
    }

    #[derive(Default)]
    struct Reviewer(AtomicUsize);

    #[async_trait::async_trait]
    impl argentic_harness::tools::Authorizer for Reviewer {
        async fn approve(
            &self,
            call: &ToolCall,
            action: argentic_harness::tools::Approval<'_>,
            _: &CancellationToken,
        ) -> Result<bool, String> {
            assert_eq!(call.name, "shell");
            assert!(matches!(
                action,
                argentic_harness::tools::Approval::Network("127.0.0.1")
            ));
            Ok(self.0.fetch_add(1, Ordering::Relaxed) == 0)
        }
    }

    #[tokio::test]
    async fn shell_proxy_remembers_refusal_for_the_invocation_and_requires_a_reviewer() {
        if !sandbox_present() {
            return;
        }
        let (port, server) = server().await;
        let dir = tempfile::tempdir().unwrap();
        let rules = [network_rule("127.0.0.1", Effect::Ask)];
        let reviewer = Arc::new(Reviewer::default());
        let reviewed = Arc::new(
            registry(dir.path(), Some(Preset::Workspace), &rules)
                .with_shell()
                .with_shell_network(ShellNetwork::Intercept)
                .with_authorizer(reviewer.clone()),
        );
        let command = format!("curl -sS --max-time 5 --fail-with-body http://127.0.0.1:{port}/");
        let output = shell_text(&reviewed, command.clone()).await;
        assert!(output.contains("reached"), "{output}");
        let output = shell_text(&reviewed, format!("{command}; {command}")).await;
        assert!(output.starts_with("Exit status: 22\n"), "{output}");
        assert_eq!(
            output.matches("Argentic network policy denied").count(),
            2,
            "{output}"
        );
        assert_eq!(reviewer.0.load(Ordering::Relaxed), 2);

        let unreviewed = Arc::new(
            registry(dir.path(), Some(Preset::Workspace), &rules)
                .with_shell()
                .with_shell_network(ShellNetwork::Intercept),
        );
        let output = shell_text(&unreviewed, command).await;
        assert!(output.starts_with("Exit status: 22\n"), "{output}");
        server.abort();
    }

    struct SlowReviewer;

    #[async_trait::async_trait]
    impl argentic_harness::tools::Authorizer for SlowReviewer {
        async fn approve(
            &self,
            _: &ToolCall,
            _: argentic_harness::tools::Approval<'_>,
            _: &CancellationToken,
        ) -> Result<bool, String> {
            tokio::time::sleep(std::time::Duration::from_millis(1700)).await;
            Ok(true)
        }
    }

    #[tokio::test]
    async fn shell_deadline_excludes_network_approval_wait() {
        if !sandbox_present() {
            return;
        }
        let (port, server) = server().await;
        let dir = tempfile::tempdir().unwrap();
        let registry = Arc::new(
            registry(
                dir.path(),
                Some(Preset::Workspace),
                &[network_rule("127.0.0.1", Effect::Ask)],
            )
            .with_shell()
            .with_shell_network(ShellNetwork::Intercept)
            .with_authorizer(Arc::new(SlowReviewer)),
        );
        let output = call(
            &registry,
            "shell",
            json!({
                "command": format!("curl -sSf --max-time 10 http://127.0.0.1:{port}/"),
                "timeout_ms": 1500,
            }),
        )
        .await
        .unwrap();
        assert!(
            output.starts_with("Exit status: 0\n") && output.contains("reached"),
            "{output}"
        );
        server.abort();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_network_preflight_runs_the_relay() {
        if !sandbox_present() {
            return;
        }
        argentic_harness::tools::shell_network_preflight(true).unwrap();
    }

    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    #[tokio::test]
    async fn seatbelt_publishes_workspace_writes_and_refuses_other_writes() {
        assert!(sandbox_present());
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        let extra = dir.path().join("extra");
        fs::create_dir(&extra).unwrap();
        fs::write(extra.join("memo"), "extra root").unwrap();
        let outside = dir.path().canonicalize().unwrap().join("private");
        let workspace = workspace.canonicalize().unwrap();
        let extra = extra.canonicalize().unwrap();
        let policy = Policy::compile_rules(&workspace, None, Some(Preset::Workspace), None, &[])
            .unwrap()
            .with_directories(vec![(extra.clone(), Zone::ReadDirectory)]);
        let roots = [&workspace, &extra]
            .into_iter()
            .map(|path| {
                let directory =
                    cap_std::fs::Dir::open_ambient_dir(path, cap_std::ambient_authority()).unwrap();
                (path.clone(), directory)
            })
            .collect();
        let registry = Arc::new(
            Registry::with_open_roots(roots, vec![policy], json!({"type":"object"}))
                .unwrap()
                .with_writes()
                .with_shell(),
        );
        let output = shell_text(
            &registry,
            format!(
                r#"printf staged > workspace.txt && ! (printf leak > '{}') && \
                 cat "$ARGENTIC_DIRECTORY_1/memo" && ! (printf leak > "$ARGENTIC_DIRECTORY_1/write")"#,
                outside.display()
            ),
        ).await;
        assert!(output.starts_with("Exit status: 0\n"), "{output}");
        assert_eq!(
            fs::read_to_string(workspace.join("workspace.txt")).unwrap(),
            "staged"
        );
        assert!(output.contains("extra root"), "{output}");
        assert!(!extra.join("write").exists());
        assert!(!outside.exists());
    }

    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    #[tokio::test]
    async fn seatbelt_joins_background_jobs_in_other_process_groups() {
        let dir = tempfile::tempdir().unwrap();
        let registry = Arc::new(registry(dir.path(), Some(Preset::Workspace), &[]).with_shell());
        let output = shell_text(
            &registry,
            "set -m; (sleep 10; printf late > late) & printf '%s\\n' \"$!\"".into(),
        )
        .await;
        assert!(output.starts_with("Exit status: 0\n"), "{output}");
        let pid = output.lines().nth(2).unwrap().parse::<i32>().unwrap();
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "{output}");
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
        assert!(!dir.path().join("late").exists());
    }
}

#[test]
fn network_patterns_and_requests_use_the_same_idna_mapping() {
    let rules = [
        network_rule("*.BÜCHER。Example.", Effect::Deny),
        network_rule("straße.example", Effect::Ask),
    ];
    let work = tempfile::tempdir().unwrap();
    let policy =
        Policy::compile_rules(work.path(), None, Some(Preset::Full), None, &rules).unwrap();
    for host in ["api.xn--bcher-kva.example", "API.bücher.example."] {
        assert_eq!(
            policy.decide(Action::Network, host, Zone::Workspace),
            Effect::Deny
        );
    }
    assert_eq!(
        policy.decide(Action::Network, "xn--strae-oqa.example", Zone::Workspace),
        Effect::Ask
    );
    for pattern in [
        "example.com:443",
        "*.example.com:443",
        "[::1]:443",
        "x..test",
        "büch*.test",
    ] {
        let rules = [network_rule(pattern, Effect::Deny)];
        assert!(
            Policy::compile_rules(work.path(), None, None, None, &rules).is_err(),
            "{pattern}"
        );
    }
}

#[tokio::test]
async fn blanket_shell_refuses_a_host_rule_before_launching_the_command() {
    let work = tempfile::tempdir().unwrap();
    let shell = Arc::new(
        registry(
            work.path(),
            Some(Preset::Full),
            &[network_rule("blocked.example", Effect::Deny)],
        )
        .with_shell(),
    );
    let error = call(&shell, "shell", json!({"command":":"}))
        .await
        .unwrap_err();
    assert!(
        error.contains("shellNetwork") && error.contains("intercept"),
        "{error}"
    );
}

#[tokio::test]
async fn grep_skips_binary_files_and_filters_sorted_context() {
    use std::io::Write;
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    for i in 0..9 {
        let mut file = fs::File::create(root.join(format!("binary-{i}.rs"))).unwrap();
        file.write_all(&[0xff]).unwrap();
        file.set_len(8 * 1024 * 1024).unwrap();
    }
    fs::create_dir(root.join("src")).unwrap();
    for (path, content) in [
        ("hidden.txt", "NEEDLE\n"),
        ("src/skip.rs", "NEEDLE\n"),
        ("src/z.rs", "z before\nNEEDLE\nz after\n"),
        (
            "src/a.rs",
            "before\nNEEDLE\nshared\nneedle\nafter\nunused\n",
        ),
    ] {
        fs::write(root.join(path), content).unwrap();
    }
    let registry = Arc::new(registry(root, Some(Preset::ReadOnly), &[]));
    let args = json!({"pattern":"needle","include":"*.rs","exclude":"src/skip.rs","ignore_case":true,"context":1});
    let text = call(&registry, "grep", args.clone()).await.unwrap();
    assert_eq!(
        text,
        concat!(
            "src/a.rs:1-before\nsrc/a.rs:2:NEEDLE\nsrc/a.rs:3-shared\n",
            "src/a.rs:4:needle\nsrc/a.rs:5-after\n",
            "src/z.rs:1-z before\nsrc/z.rs:2:NEEDLE\nsrc/z.rs:3-z after\n",
        )
    );
    let mut page_args = args;
    page_args["limit"] = json!(2);
    let page = registry
        .read_tool(
            ToolCall {
                name: "grep".into(),
                id: "page".into(),
                arguments: page_args.to_string(),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(page.text.contains("src/a.rs:2:NEEDLE"));
    page_args["cursor"] = json!(page.next_cursor.unwrap());
    page_args["context"] = json!(0);
    assert!(call(&registry, "grep", page_args.clone()).await.is_err());
    page_args["context"] = json!(1);
    fs::write(root.join("src/z.rs"), "needle\n").unwrap();
    let error = call(&registry, "grep", page_args).await.unwrap_err();
    assert!(
        error.contains("Results changed since the previous page"),
        "{error}"
    );
    assert!(
        error.contains("Restart the query without a cursor"),
        "{error}"
    );
}

#[tokio::test]
async fn grep_reports_partial_results_at_byte_and_result_limits() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for i in 0..9 {
        fs::write(
            root.join(format!("text-{i}")),
            format!("needle\n{}", "x".repeat(8 * 1024 * 1024 - 7)),
        )
        .unwrap();
    }
    let registry = Arc::new(registry(root, Some(Preset::ReadOnly), &[]));
    let text = call(&registry, "grep", json!({"pattern":"^needle$"}))
        .await
        .unwrap();
    assert_eq!(text.matches(":1:needle").count(), 8);
    assert!(
        text.contains("64 MiB scan limit") && text.contains("Narrow path"),
        "{text}"
    );

    fs::create_dir(root.join("matches")).unwrap();
    fs::write(root.join("matches/all"), "needle\n".repeat(22_000)).unwrap();
    let text = call(
        &registry,
        "grep",
        json!({"path":"matches","pattern":"needle","limit":2}),
    )
    .await
    .unwrap();
    assert!(text.starts_with("matches/all:1:needle\nmatches/all:2:needle\n"));
    assert!(text.contains("search result limit"), "{text}");
}

#[tokio::test]
async fn list_and_glob_paginate_the_bounded_results_after_the_entry_limit() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    for i in (0..20_001).rev() {
        fs::File::create(root.join(format!("{i:05}.rs"))).unwrap();
    }
    let registry = Arc::new(registry(root, Some(Preset::ReadOnly), &[]));
    for name in ["list", "glob"] {
        let mut args = if name == "glob" {
            json!({"limit":2,"pattern":"*.rs"})
        } else {
            json!({"limit":2})
        };
        let page = |args: &Value| {
            registry.read_tool(
                ToolCall {
                    name: name.into(),
                    id: "page".into(),
                    arguments: args.to_string(),
                },
                CancellationToken::new(),
            )
        };
        let first = page(&args).await.unwrap();
        args["cursor"] = json!(first.next_cursor.unwrap());
        let second = page(&args).await.unwrap();
        let paths: Vec<_> = first
            .text
            .lines()
            .take(2)
            .chain(second.text.lines().take(2))
            .collect();
        assert_eq!(paths.len(), 4);
        assert!(paths.windows(2).all(|pair| pair[0] < pair[1]), "{paths:?}");
        for text in [first.text, second.text] {
            assert!(
                text.contains("20,000-entry scan limit") && text.contains("at least 1"),
                "{text}"
            );
        }
    }
}

#[tokio::test]
async fn edit_reports_ambiguity_and_preserves_line_endings() {
    let fixture = tempfile::tempdir().unwrap();
    let path = fixture.path().join("source");
    let registry = Arc::new(registry(fixture.path(), Some(Preset::Workspace), &[]));
    let ambiguous = "  old\r\nseparator\n\told\r\n";
    fs::write(&path, ambiguous).unwrap();
    for (old, all, kind) in [
        ("old", false, "exact"),
        (" old ", true, "whitespace-tolerant"),
    ] {
        let error = call(
            &registry,
            "edit",
            json!({"path":"source","old_text":old,"new_text":"new","replace_all":all}),
        )
        .await
        .unwrap_err();
        assert!(
            error.contains(kind) && error.contains("lines 1, 3"),
            "{error}"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), ambiguous);
    }
    fs::write(&path, "start\n  old  \r\n  next\r\nstop\r\n").unwrap();
    call(
        &registry,
        "edit",
        json!({"path":"source","old_text":"old\nnext","new_text":"  updated\n  next"}),
    )
    .await
    .unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "start\n  updated\r\n  next\r\nstop\r\n"
    );
    call(
        &registry,
        "edit",
        json!({"path":"source","old_text":"updated\n  next","new_text":"done\n  last"}),
    )
    .await
    .unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "start\n  done\r\n  last\r\nstop\r\n"
    );
}

#[tokio::test]
async fn edit_keeps_crlf_around_whitespace_and_exact_ranges() {
    let fixture = tempfile::tempdir().unwrap();
    let path = fixture.path().join("source");
    let registry = Arc::new(registry(fixture.path(), Some(Preset::Workspace), &[]));
    fs::write(&path, "start\r\n\told  \r\n  next\r\nstop\r\n").unwrap();
    call(
        &registry,
        "edit",
        json!({"path":"source","old_text":"old\nnext\n","new_text":"  updated\n  next\n"}),
    )
    .await
    .unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "start\r\n  updated\r\n  next\r\nstop\r\n"
    );
    call(
        &registry,
        "edit",
        json!({"path":"source","old_text":"\r\n  updated\r\n  next\r\n","new_text":"\n  done\n"}),
    )
    .await
    .unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "start\r\n  done\r\nstop\r\n"
    );
}

#[tokio::test]
async fn edit_replaces_one_numeric_value_between_utf8_mixed_line_endings() {
    let fixture = tempfile::tempdir().unwrap();
    let path = fixture.path().join("source");
    let registry = Arc::new(registry(fixture.path(), Some(Preset::Workspace), &[]));

    for (source, expected) in [
        (
            "début\r\nvaleur=123\nfin\r\n",
            "début\r\nvaleur=456\nfin\r\n",
        ),
        ("début\r\nvaleur=123\nfin", "début\r\nvaleur=456\nfin"),
    ] {
        fs::write(&path, source.as_bytes()).unwrap();
        call(
            &registry,
            "edit",
            json!({"path":"source","old_text":"123","new_text":"456"}),
        )
        .await
        .unwrap();
        assert_eq!(fs::read(&path).unwrap(), expected.as_bytes());
    }
}
