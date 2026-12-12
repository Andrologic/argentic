#![allow(clippy::unwrap_used)]

use super::*;
use crate::{
    config::Settings,
    policy::{Action, Effect, Policy, Preset, Rule},
    tools::shell::Mount,
};
use serde_json::json;
use std::{fs, os::unix::fs::symlink, path::PathBuf, process::Command};

fn sandbox_available() -> bool {
    if let Err(error) = preflight(false) {
        assert_ne!(
            std::env::var("ARGENTIC_REQUIRE_BWRAP").as_deref(),
            Ok("1"),
            "{error}"
        );
        eprintln!("Skipping sandbox compatibility probe: {error}");
        return false;
    }
    true
}

fn settings(mounts: &[&Path], paths: &[&Path]) -> Settings {
    Settings::resolve(
        &json!({"shellToolchainMounts": mounts, "shellToolchainPath": paths}),
        &json!({}),
        &json!({}),
    )
    .unwrap()
}

fn run_with(root: &Path, settings: &Settings, command: &str) -> String {
    let limits = settings.shell();
    limits
        .toolchains
        .check(
            std::iter::empty(),
            std::iter::once(root),
            Path::new("/tmp"),
            &CancellationToken::new(),
        )
        .unwrap();
    let output = run(
        command,
        &Filesystem {
            check_ended: None,
            mounts: &[Mount {
                path: root,
                write: true,
                excludes: None,
                git_objects: None,
            }],
            scratch: None,
            limits: &limits,
            resources: None,
        },
        None,
        15_000,
        &CancellationToken::new(),
        || (),
    )
    .unwrap();
    let output = output.tool_text();
    assert!(output.starts_with("Exit status: 0\n"), "{output}");
    output
}

#[test]
fn timeout_and_cc() {
    if !sandbox_available() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let output = run_with(
        root.path(),
        &Settings::default(),
        r#"
        timeout 1 sleep 3
        test "$?" = 124 || exit 1
        echo after-timeout
        printf '#include <stdio.h>\nint main(void) { puts("compiled-with-cc"); }\n' > main.c
        cc -o main main.c && ./main
    "#,
    );
    assert!(
        output.contains("\nstdout:\nafter-timeout\ncompiled-with-cc\n"),
        "{output}"
    );
}

#[test]
fn kills_detached_child_on_normal_exit() {
    if !sandbox_available() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    run_with(
        root.path(),
        &Settings::default(),
        r#"
        setsid bash -c 'trap "" TERM; kill -TERM "$$"; exec 9>lock; flock -x 9 && touch ready; exec sleep 120' &
        for ((i = 0; i < 200; i++)); do
            if test -f ready; then exit 0; fi
            sleep 0.02
        done
        exit 1
    "#,
    );
    let witness = fs::File::open(root.path().join("lock")).unwrap();
    assert!(
        witness.try_lock_shared().is_ok(),
        "detached child still holds the lock"
    );
}

#[test]
fn python_start_new_session() {
    if !sandbox_available() {
        return;
    }
    if !Path::new("/usr/bin/python3").is_file() {
        eprintln!("Skipping Python start_new_session probe: system python3 is absent");
        return;
    }
    run_with(
        tempfile::tempdir().unwrap().path(),
        &Settings::default(),
        r#"
        python3 -c 'import subprocess, sys; subprocess.run([sys.executable, "-c", "import os; assert os.getsid(0) == os.getpid()"], start_new_session=True, check=True)'
    "#,
    );
}

#[test]
fn offline_socket_pairs_have_no_external_endpoint() {
    if !sandbox_available() {
        return;
    }
    if !Path::new("/usr/bin/python3").is_file() {
        eprintln!("Skipping offline socket probe: system python3 is absent");
        return;
    }
    run_with(
        tempfile::tempdir().unwrap().path(),
        &Settings::default(),
        r#"
        python3 - <<'PY'
import errno, socket
for create in (lambda: socket.socket(socket.AF_INET),
               lambda: socket.socket(socket.AF_UNIX),
               lambda: socket.socketpair(type=socket.SOCK_DGRAM)):
    try:
        create()
    except OSError as error:
        assert error.errno == errno.EPERM, error
    else:
        raise AssertionError('offline socket creation was allowed')
for kind in (socket.SOCK_STREAM, socket.SOCK_SEQPACKET):
    left, right = socket.socketpair(type=kind)
    assert left.getsockname() == right.getpeername() == ''
    left.sendall(b'works')
    assert right.recv(5) == b'works'
    left.close()
    right.close()
PY
    "#,
    );
}

fn program_path(program: &str, args: &[&str]) -> Option<PathBuf> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    Path::new(std::str::from_utf8(&output.stdout).ok()?.trim())
        .canonicalize()
        .ok()
}

fn node_binary() -> Option<PathBuf> {
    program_path("node", &["-p", "process.execPath"])
}

fn node_installation() -> Option<PathBuf> {
    let binary = node_binary()?;
    let root = binary.parent()?.parent()?;
    // Distro packages already use the system runtime mounts. A Node
    // distribution from nvm or nodejs.org keeps npm and Node in one prefix.
    // Shared prefixes such as /usr/local also hold unrelated software, so
    // they are not dedicated toolchain mounts.
    (root != Path::new("/usr")
        && root != Path::new("/usr/local")
        && root.join("bin/node").is_file())
    .then(|| root.to_owned())
}

#[test]
fn node_detached_spawn() {
    if !sandbox_available() {
        return;
    }
    let settings = if let Some(node) = node_installation() {
        settings(&[&node], &[&node.join("bin")])
    } else if Path::new("/usr/bin/node").is_file() {
        Settings::default()
    } else if let Some(binary) = node_binary() {
        // A single-file mount is enough for the detached spawn probe.
        settings(&[&binary], &[binary.parent().unwrap()])
    } else {
        eprintln!("Skipping Node detached spawn probe: Node is absent");
        return;
    };
    run_with(
        tempfile::tempdir().unwrap().path(),
        &settings,
        r#"
        node -e 'const {spawn} = require("node:child_process");
            const child = spawn("bash", ["-c", "read -ra stat < /proc/$$/stat; [[ ${stat[5]} == $$ ]]"], {detached:true});
            child.on("exit", code => process.exit(code === 0 ? 0 : 1));'
    "#,
    );
}

#[test]
fn distro_node_and_npm_run_offline() {
    if !Path::new("/usr/bin/node").is_file()
        || !Path::new("/usr/bin/npm").is_file()
        || !Path::new("/usr/share/nodejs/npm/bin/npm-cli.js").is_file()
    {
        eprintln!("Skipping system npm probe: distro Node and npm packages are absent");
        return;
    }
    if !sandbox_available() {
        return;
    }
    let workspace = tempfile::tempdir().unwrap();
    fs::write(
        workspace.path().join("package.json"),
        r#"{"name":"probe","private":true,"scripts":{"test":"node test.js"}}"#,
    )
    .unwrap();
    fs::write(
        workspace.path().join("test.js"),
        "require('assert').strictEqual(2 + 2, 4); console.log('system npm ready')",
    )
    .unwrap();
    let output = run_with(
        workspace.path(),
        &Settings::default(),
        "test ! -e /usr/share/doc && npm test --offline",
    );
    assert!(output.contains("system npm ready"), "{output}");
}

#[test]
fn distro_node_respects_runtime_read_restrictions() {
    use crate::tools::shell::{shell_read_conflict, ShellReadConflict};
    let workspace = tempfile::tempdir().unwrap();
    for effect in [Effect::Deny, Effect::Ask] {
        let policy = Policy::compile_rules(
            workspace.path(),
            None,
            Some(Preset::Full),
            None,
            &[Rule {
                action: Action::Read,
                pattern: Some("/usr/share/nodejs/npm/**".into()),
                effect,
            }],
        )
        .unwrap();
        assert_eq!(
            shell_read_conflict(&policy, false),
            Some(ShellReadConflict::Rule {
                index: 0,
                mount: "/usr/share/nodejs",
            })
        );
    }
}

#[test]
fn configured_rustup_and_npm() {
    if !sandbox_available() {
        return;
    }
    let workspace = tempfile::tempdir().unwrap();
    if let Some(root) = program_path("rustc", &["--print", "sysroot"])
        .filter(|root| root.join("bin/cargo").is_file())
    {
        let output = run_with(
            workspace.path(),
            &settings(&[&root], &[&root.join("bin")]),
            r#"
            cargo --version && mkdir src &&
            printf '[package]\nname="probe"\nversion="0.1.0"\nedition="2021"\n' > Cargo.toml &&
            printf '#[test] fn probe() { assert_eq!(2 + 2, 4); }\n' > src/lib.rs &&
            cargo test --offline
        "#,
        );
        assert!(output.contains("1 passed"), "{output}");
    } else {
        eprintln!("Skipping configured Rust probe: rustup toolchain with cargo is absent");
    }
    if let Some(root) = node_installation().filter(|root| root.join("bin/npm").is_file()) {
        run_with(
            workspace.path(),
            &settings(&[&root], &[&root.join("bin")]),
            "npm --version",
        );
    } else {
        eprintln!("Skipping configured npm probe: standalone Node installation with npm is absent");
    }
}

#[test]
fn toolchain_configuration_refuses_untrusted_paths() {
    let empty = json!({});
    let host = json!({"shellToolchainMounts": []});
    assert!(Settings::resolve(&empty, &host, &empty).is_err());
    assert!(Settings::resolve(&empty, &empty, &host).is_err());
    let fixture = tempfile::tempdir_in("/var/tmp").unwrap();
    let root = fixture.path();
    let tools = root.join("tools");
    fs::create_dir(&tools).unwrap();
    for path in [
        PathBuf::from("relative"),
        root.join(".ssh"),
        root.join(".config/gcloud"),
        root.join(".env"),
    ] {
        let error =
            Settings::resolve(&json!({"shellToolchainMounts":[path]}), &empty, &empty).unwrap_err();
        assert!(
            error.contains("expected an absolute path") || error.contains("credential location"),
            "{error}"
        );
    }
    symlink(&tools, root.join("alias")).unwrap();
    assert!(Settings::resolve(
        &json!({"shellToolchainMounts":[root.join("alias")]}),
        &empty,
        &empty
    )
    .is_err());
    assert!(Settings::resolve(&json!({"shellToolchainPath":[tools]}), &empty, &empty).is_err());
    let limits = settings(&[&tools], &[&tools]).shell();
    let check = |policy: Option<&Policy>| {
        limits.toolchains.check(
            policy.into_iter(),
            std::iter::empty(),
            Path::new("/tmp"),
            &CancellationToken::new(),
        )
    };
    for effect in [Effect::Deny, Effect::Ask] {
        let policy = Policy::compile_rules(
            root,
            None,
            Some(Preset::Full),
            None,
            &[Rule {
                action: Action::Read,
                pattern: Some("tools/private".into()),
                effect,
            }],
        )
        .unwrap();
        assert!(check(Some(&policy))
            .unwrap_err()
            .to_string()
            .contains("read-deny or read-ask"));
    }
    fs::write(tools.join(".env.local"), "fixture").unwrap();
    assert!(check(None)
        .unwrap_err()
        .to_string()
        .contains("credential location"));
    fs::remove_file(tools.join(".env.local")).unwrap();
    fs::write(root.join("outside"), "fixture").unwrap();
    symlink("../outside", tools.join("escape")).unwrap();
    assert!(check(None)
        .unwrap_err()
        .to_string()
        .contains("symlink leaves"));
}

#[test]
fn configured_mount_is_read_only() {
    if !sandbox_available() {
        return;
    }
    let root = tempfile::tempdir_in("/var/tmp").unwrap();
    let bin = root.path();
    let probe = bin.join("toolchain-probe");
    fs::write(bin.join("unmounted"), "not selected").unwrap();
    fs::write(
        &probe,
        "#!/bin/bash\ncat \"$0\" >/dev/null && echo read-only-toolchain\n",
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&probe, fs::Permissions::from_mode(0o755)).unwrap();
    let output = run_with(
        tempfile::tempdir().unwrap().path(),
        &settings(&[&probe], &[bin]),
        "p=$(command -v toolchain-probe) && toolchain-probe && test ! -e \"${p%/*}/unmounted\" && ! (echo changed > \"$p\")",
    );
    assert!(output.contains("read-only-toolchain"), "{output}");
    assert!(fs::read_to_string(probe)
        .unwrap()
        .starts_with("#!/bin/bash"));
}

#[tokio::test]
async fn mcp_stdio_checks_live_toolchain_read_restrictions() {
    use crate::tools::{linux_mcp, Registry};
    use std::{collections::BTreeMap, sync::Arc};

    let workspace = tempfile::tempdir_in("/var/tmp").unwrap();
    let tools = tempfile::tempdir_in("/var/tmp").unwrap();
    let policy = |rules| {
        Policy::compile_rules(workspace.path(), None, Some(Preset::Workspace), None, rules).unwrap()
    };
    let registry =
        Arc::new(Registry::new(&[workspace.path().to_owned()], policy(&[]), json!(false)).unwrap());
    let denied = policy(&[Rule {
        action: Action::Read,
        pattern: Some(tools.path().join("private").to_str().unwrap().to_owned()),
        effect: Effect::Ask,
    }]);
    let result = registry
        .start_linux_mcp(
            linux_mcp::Command {
                program: "/bin/true".into(),
                arguments: vec![],
                environment: BTreeMap::new(),
                assets: None,
            },
            settings(&[tools.path()], &[]),
            linux_mcp::PolicyLease {
                policies: vec![denied],
                guard: Box::new(()),
            },
            Arc::new(|| Box::pin(async { panic!("the MCP process should not start") })),
            CancellationToken::new(),
            || -> io::Result<()> { panic!("the MCP process should not start") },
        )
        .await;
    assert!(
        matches!(result, Err(error) if error.contains("overlaps a read-deny or read-ask rule"))
    );
}
