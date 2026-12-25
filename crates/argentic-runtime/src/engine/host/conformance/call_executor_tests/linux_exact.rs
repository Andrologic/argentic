use super::*;
use crate::{
    engine::calls::executor::{linux_command, qualify_restart, NativeCallTransport030},
    host::{
        HostContext, HostPolicyLease, PolicyFuture, PolicySource, ProjectPolicyLease,
        ProjectToolPolicy,
    },
    permissions::{Preset, RequestedPermissions},
};

const SCRIPT: &str = r#"test "$(cat input)" = approved || exit 1
if echo changed > input; then exit 2; fi
if touch unexpected; then exit 3; fi
printf verified"#;
const READ: RequestedPermissions = RequestedPermissions::Preset(Preset::ReadOnly);

struct Policy {
    host: Vec<String>,
    project: Arc<tokio::sync::RwLock<Vec<String>>>,
}
impl PolicySource for Policy {
    fn lock_ceiling(&self) -> PolicyFuture<'_, HostPolicyLease> {
        Box::pin(async move {
            Ok(HostPolicyLease::new(READ, "read-only".into(), ())
                .with_read_only_commands(self.host.clone()))
        })
    }

    fn lock_project<'a>(&'a self, id: &'a str) -> PolicyFuture<'a, ProjectPolicyLease> {
        Box::pin(async move {
            assert_eq!(id, "project");
            let guard = self.project.clone().read_owned().await;
            let commands = guard.clone();
            Ok(
                ProjectPolicyLease::new(ProjectToolPolicy { read_only: true }, READ, guard)
                    .with_read_only_commands(commands),
            )
        })
    }
}

async fn fixture(mixed: bool) -> (Fixture, StartCapture030, Arc<Policy>) {
    let mut doc = document(json!({"type":"call","command":SCRIPT}));
    if mixed {
        doc["mcpServers"] = json!({"local":{"command":["/bin/sh","-c","true"]}});
        doc["flow"]["steps"]["check"]["next"] = json!("tool");
        doc["flow"]["steps"]["tool"] =
            json!({"type":"call","mcp":{"server":"local","tool":"test"}});
    }
    let mut f = Fixture::new(
        &json!({"document":doc,"entry":{},"timeline":[],
        "linuxReadOnlyCommands":[SCRIPT]})
        .to_string(),
    )
    .await;
    let policy = Arc::new(Policy {
        host: vec![SCRIPT.into()],
        project: Arc::new(tokio::sync::RwLock::new(vec![SCRIPT.into()])),
    });
    f.config = HostContext::new(f.config.root().into(), policy.clone());
    std::fs::write(f._temp.path().join("workspace/input"), "approved").unwrap();
    let raw: String = sqlx::query_scalar("SELECT capture_json FROM engine_start030_requests")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    (f, serde_json::from_str(&raw).unwrap(), policy)
}

#[tokio::test]
async fn exact_command_requires_capture_and_both_live_lists() {
    let (f, capture, policy) = fixture(false).await;
    let leases = policy.lock_ceiling_and_project("project").await.unwrap();
    crate::api::qualify_linux_command_start(&capture, &leases.0, &leases.1).unwrap();
    qualify_restart(&f.config, &capture, &leases).unwrap();
    assert!(matches!(
        leases.0.permissions(),
        RequestedPermissions::Preset(Preset::ReadOnly)
    ));
    let custom = HostPolicyLease::new(
        serde_json::from_value(json!({"preset":"read-only","rules":[{"action":"read","effect":"deny","match":"private"}]})).unwrap(),
        "restricted".into(), (),
    ).with_read_only_commands(vec![SCRIPT.into()]);
    assert_eq!(
        crate::api::qualify_linux_command_start(&capture, &custom, &leases.1)
            .unwrap_err()
            .code,
        "PERMISSION"
    );
    for commands in [
        None,
        Some(Vec::<String>::new()),
        Some(vec!["*".into()]),
        Some(vec![format!("{SCRIPT} ")]),
    ] {
        let mut invalid = capture.clone();
        let mut private: Value = serde_json::from_str(&invalid.private_capture_json).unwrap();
        private
            .as_object_mut()
            .unwrap()
            .remove("linuxReadOnlyCommands");
        if let Some(list) = &commands {
            private["linuxReadOnlyCommands"] = json!(list);
        }
        invalid.private_capture_json = private.to_string();
        assert_eq!(
            qualify_restart(&f.config, &invalid, &leases)
                .unwrap_err()
                .code,
            "PERMISSION"
        );
        let mut host = HostPolicyLease::new(READ, "test".into(), ());
        if let Some(list) = commands {
            host = host.with_read_only_commands(list);
        }
        assert_eq!(
            crate::api::qualify_linux_command_start(&capture, &host, &leases.1)
                .unwrap_err()
                .code,
            "PERMISSION"
        );
    }
    drop(leases);
    policy.project.write().await.clear();
    assert_eq!(
        linux_command::check_start(&f.config, &capture)
            .await
            .unwrap_err()
            .code,
        "PERMISSION"
    );
    let leases = policy.lock_ceiling_and_project("project").await.unwrap();
    assert_eq!(
        qualify_restart(&f.config, &capture, &leases)
            .unwrap_err()
            .code,
        "PERMISSION"
    );
}

#[tokio::test]
#[ignore = "Requires Bubblewrap and Landlock"]
async fn exact_command_is_read_only_and_revocable_at_dispatch() {
    for revoke in [false, true] {
        let (f, capture, policy) = fixture(false).await;
        linux_command::check_start(&f.config, &capture)
            .await
            .unwrap();
        if revoke {
            policy.project.write().await.clear();
        }
        let transport = Arc::new(NativeCallTransport030 {
            config: f.config.clone(),
            humans: None,
        });
        let _tasks = start_calls(&f, f.config.clone(), transport);
        let view = finish(&f).await;
        let result = &view.state.activations[0].result;
        if revoke {
            assert!(
                matches!(result, Some(WorkResultRecord030::Failed {error}) if error.code == "CALL_FAILED"),
                "{result:?}"
            );
        } else {
            assert_eq!(
                view.state.verdict.as_deref(),
                Some("succeeded"),
                "{result:?}"
            );
            assert!(serde_json::to_string(result).unwrap().contains("verified"));
        }
        let root = f._temp.path().join("workspace");
        assert_eq!(
            std::fs::read_to_string(root.join("input")).unwrap(),
            "approved"
        );
        assert!(!root.join("unexpected").exists());
    }
}

#[tokio::test]
async fn exact_command_cannot_authorize_mcp_on_recovery() {
    let (f, capture, policy) = fixture(true).await;
    let leases = policy.lock_ceiling_and_project("project").await.unwrap();
    crate::api::qualify_linux_command_start(&capture, &leases.0, &leases.1).unwrap();
    assert_eq!(
        qualify_restart(&f.config, &capture, &leases)
            .unwrap_err()
            .code,
        "PERMISSION"
    );
}
