use super::*;
use CliHarness030::{ClaudeCode, OpenCode};

fn adapter(kind: CliHarness030, config: Value) -> Result<CliAdapter030> {
    CliAdapter030::new(kind, serde_json::from_value(config).unwrap())
}

#[test]
fn profiles_bind_endpoint_credentials_and_model_names() {
    for (kind, config) in [
        (ClaudeCode, json!({"models":["sonnet"]})),
        (ClaudeCode, json!({"models":["--help"],"apiKeyEnv":"KEY"})),
        (
            ClaudeCode,
            json!({"models":["sonnet"],"apiKeyEnv":"KEY","executable":"./claude"}),
        ),
        (
            ClaudeCode,
            json!({"models":["sonnet"],"apiKeyEnv":"KEY","modelEfforts":{"sonnet":["unknown"]}}),
        ),
        (
            OpenCode,
            json!({"models":["a/one","b/two"],"apiKeyEnv":"KEY"}),
        ),
        (OpenCode, json!({"models":["a/one#variant"]})),
        (OpenCode, json!({"models":["a/one"],"defaultModel":"b/two"})),
        (
            OpenCode,
            json!({"models":["a/one"],"baseUrl":"http://example.test/v1"}),
        ),
        (
            OpenCode,
            json!({"models":["a/one"],"baseUrl":"https://user:pass@example.test/v1"}),
        ),
    ] {
        assert_eq!(adapter(kind, config).err().unwrap().code, "HARNESS_CONFIG");
    }
    assert!(
        serde_json::from_value::<CliConfig030>(json!({"models":["a/b"],"apiKey":"raw"})).is_err()
    );
    assert!(adapter(
        OpenCode,
        json!({"models":["local/model"],"baseUrl":"http://127.0.0.1:8000/v1"})
    )
    .is_ok());
}

#[test]
fn only_configured_models_efforts_and_bounded_agent_settings_are_admitted() {
    let profile = adapter(
        OpenCode,
        json!({"models":["go/first","go/second"],"defaultModel":"go/first",
        "modelEfforts":{"go/first":["medium","high"]},"maxTurns":8}),
    )
    .unwrap();
    let mut definition =
        json!({"permissions":"read-only","model":{"effort":"high"},"harnessSettings":{"steps":7}});
    let qualify = |definition: &Value| profile.qualify_agent(definition, "/agents/test");
    qualify(&definition).unwrap();
    definition["model"]["name"] = json!("go/second");
    assert_eq!(
        qualify(&definition).unwrap_err().pointer,
        "/agents/test/model/effort"
    );
    definition["model"] = json!({"name":"go/unknown"});
    assert_eq!(
        qualify(&definition).unwrap_err().pointer,
        "/agents/test/model/name"
    );
    definition.as_object_mut().unwrap().remove("model");
    for settings in [
        json!({"steps":0}),
        json!({"steps":9}),
        json!({"steps":2,"extra":false}),
    ] {
        definition["harnessSettings"] = settings;
        assert_eq!(qualify(&definition).unwrap_err().code, "HARNESS_SETTINGS");
    }
    definition["harnessSettings"] = json!({});
    definition["planFirst"] = json!("ask");
    assert_eq!(qualify(&definition).unwrap_err().code, "HARNESS_CAPABILITY");
}

#[tokio::test]
async fn the_operator_binary_must_be_outside_the_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let executable = dir.path().join("opencode");
    std::fs::write(&executable, b"not a program").unwrap();
    let profile = adapter(
        OpenCode,
        json!({"models":["local/one"],"executable":executable}),
    )
    .unwrap();
    assert_eq!(
        profile
            .binary(&dir.path().canonicalize().unwrap())
            .await
            .err()
            .unwrap()
            .code,
        "HARNESS_CONFIG"
    );
}

#[test]
fn the_cli_prefix_fits_even_when_equipment_uses_full_length_mcp_aliases() {
    let first = format!("mcp__tools__{}1", "x".repeat(51));
    let second = format!("mcp__tools__{}2", "x".repeat(51));
    let short = bridge::wire_name(&first);
    assert!(short.len() + "mcp__argentic__".len() <= 64);
    assert_ne!(short, bridge::wire_name(&second));
    assert_eq!(bridge::wire_name("read"), "read");
}
