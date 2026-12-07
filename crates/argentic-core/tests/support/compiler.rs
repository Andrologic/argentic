use argentic_core::calculation::{self, Failure};
use serde_json::json;
use sha2::{Digest, Sha256};

pub fn compile(authored: &str) -> Result<String, Failure> {
    let source = json!({
        "owner":{"projectId":"project","planId":"test","branch":"main"},
        "revision":"1",
        "sourceSha256":format!("{:x}", Sha256::digest(authored.as_bytes())),
    });
    calculation::compile(
        authored,
        &source.to_string(),
        r#"{"format":"macro-agsdl-registry/030","version":"test","modules":[],"harnesses":[],
        "agents":[],"hostCapabilities":[{"name":"approval","support":"native","evidenceJson":"{\"fixture\":true}"}],
        "startEntry":{"messageJson":"{}"}}"#,
        |number| Ok(number.to_owned()),
    )
}
