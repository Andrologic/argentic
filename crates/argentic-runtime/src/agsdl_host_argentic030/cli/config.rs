use super::{CliAdapter030, CliHarness030, Result};
use crate::{
    engine::harness_config::{executable_in_path, probe_version},
    persistence::{dto::EngineFailure, failure},
};
use argentic_harness::providers::validate_credential_endpoint;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::{Path, PathBuf},
};

/// Operator-owned settings. No command line, credential or configuration from an AgSDL document.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CliConfig030 {
    pub executable: Option<PathBuf>,
    pub models: Vec<String>,
    pub default_model: Option<String>,
    #[serde(default)]
    pub model_efforts: BTreeMap<String, Vec<String>>,
    pub api_key_env: Option<String>,
    pub base_url: Option<String>,
    pub max_turns: Option<u32>,
}

fn invalid(field: &str, message: &str) -> EngineFailure {
    failure("HARNESS_CONFIG", field, message)
}

fn unavailable() -> EngineFailure {
    failure(
        "HARNESS_NOT_INSTALLED",
        "executable",
        "The configured agent executable is unavailable",
    )
}

pub(super) fn changed() -> EngineFailure {
    failure(
        "HARNESS_REFUSED",
        "harness",
        "The captured CLI installation or configuration changed",
    )
}

fn safe_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && !value.starts_with('-')
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-:[]".contains(&c))
}

impl CliConfig030 {
    pub(super) fn validate(&self, kind: CliHarness030) -> Result<()> {
        if self.executable.as_ref().is_some_and(|p| !p.is_absolute()) {
            return Err(invalid(
                "executable",
                "Use an absolute executable path or omit it to search PATH",
            ));
        }
        if self.models.is_empty()
            || self.models.iter().collect::<BTreeSet<_>>().len() != self.models.len()
            || self
                .default_model
                .as_ref()
                .is_some_and(|model| !self.models.contains(model))
        {
            return Err(invalid(
                "models",
                "List unique model names and select a default from that list",
            ));
        }
        let mut providers = BTreeSet::new();
        for model in &self.models {
            let valid = match kind {
                CliHarness030::ClaudeCode => safe_id(model),
                CliHarness030::OpenCode => model.split_once('/').is_some_and(|(provider, id)| {
                    providers.insert(provider);
                    safe_id(provider) && id.split('/').all(safe_id)
                }),
            };
            if !valid {
                return Err(invalid(
                    "models",
                    "Expected a Claude model or an OpenCode provider/model without a variant",
                ));
            }
        }
        if providers.len() > 1 && (self.api_key_env.is_some() || self.base_url.is_some()) {
            return Err(invalid(
                "models",
                "A configured endpoint or credential must belong to a single OpenCode provider",
            ));
        }
        for (model, efforts) in &self.model_efforts {
            if !self.models.contains(model)
                || efforts.iter().collect::<BTreeSet<_>>().len() != efforts.len()
                || efforts.iter().any(|effort| {
                    !safe_id(effort)
                        || kind == CliHarness030::ClaudeCode
                            && !matches!(
                                effort.as_str(),
                                "low" | "medium" | "high" | "xhigh" | "max"
                            )
                })
            {
                return Err(invalid(
                    "modelEfforts",
                    "List unique supported effort levels for configured models only",
                ));
            }
        }
        if let Some(raw) = &self.base_url {
            let url =
                url::Url::parse(raw).map_err(|_| invalid("baseUrl", "Invalid model endpoint"))?;
            if !url.username().is_empty()
                || url.password().is_some()
                || url.host().is_none()
                || url.query().is_some()
                || url.fragment().is_some()
                || raw.contains(['{', '}'])
                || validate_credential_endpoint(&url).is_err()
            {
                return Err(invalid(
                    "baseUrl",
                    "Expected HTTPS or loopback HTTP without credentials, query or fragment",
                ));
            }
        }
        if self.api_key_env.as_ref().is_some_and(|key| {
            key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        }) || kind == CliHarness030::ClaudeCode && self.api_key_env.is_none()
        {
            return Err(invalid(
                "apiKeyEnv",
                "Specify the host environment variable containing the CLI provider key",
            ));
        }
        if self.max_turns == Some(0) {
            return Err(invalid("maxTurns", "Expected a positive turn limit"));
        }
        Ok(())
    }

    pub(super) fn credential(&self) -> Result<Option<String>> {
        self.api_key_env
            .as_ref()
            .map(|name| {
                std::env::var(name)
                    .ok()
                    .filter(|key| !key.trim().is_empty() && !key.contains(['\r', '\n']))
                    .ok_or_else(|| {
                        failure(
                            "HARNESS_CREDENTIAL_REQUIRED",
                            "apiKeyEnv",
                            "The configured provider key is unavailable",
                        )
                    })
            })
            .transpose()
    }

    pub(super) fn default_model(&self) -> Option<&str> {
        self.default_model
            .as_deref()
            .or_else(|| (self.models.len() == 1).then(|| self.models[0].as_str()))
    }

    pub(super) fn catalogue(&self) -> Vec<Value> {
        self.models
            .iter()
            .map(|name| {
                let efforts = self
                    .model_efforts
                    .get(name)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                json!({"name":name, "efforts":efforts, "defaultEffort":null})
            })
            .collect()
    }
}

pub(super) struct Binary {
    pub path: PathBuf,
    pub digest: String,
}

impl CliAdapter030 {
    pub(super) fn executable(&self) -> Result<PathBuf> {
        let path = if let Some(explicit) = &self.config.executable {
            explicit.clone()
        } else {
            let (binary, _) =
                argentic_core::harness_version_probe(self.kind.name()).ok_or_else(unavailable)?;
            let search = std::env::var_os("PATH").ok_or_else(unavailable)?;
            executable_in_path(binary, &search)
                .ok()
                .flatten()
                .ok_or_else(unavailable)?
        };
        path.canonicalize()
            .ok()
            .filter(|path| path.is_file())
            .ok_or_else(unavailable)
    }

    pub(super) async fn binary(&self, workspace: &Path) -> Result<Binary> {
        let path = self.executable()?;
        if path.starts_with(workspace) {
            return Err(invalid(
                "executable",
                "Install the agent outside the workflow workspace",
            ));
        }
        tokio::task::spawn_blocking(move || {
            let mut file = std::fs::File::open(&path).map_err(|_| unavailable())?;
            let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
            let mut block = [0; 65536];
            loop {
                let read = file.read(&mut block).map_err(|_| unavailable())?;
                if read == 0 {
                    break;
                }
                hash.update(&block[..read]);
            }
            use base64::Engine as _;
            Ok(Binary {
                path,
                digest: base64::engine::general_purpose::STANDARD.encode(hash.finish()),
            })
        })
        .await
        .map_err(|_| unavailable())?
    }

    pub(super) fn config_digest(&self) -> Result<String> {
        Ok(format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&(self.kind.name(), &self.config))?)
        ))
    }

    fn check_version(&self, version: &str) -> Result<()> {
        let range = self.kind.versions();
        let supported =
            semver::VersionReq::parse(&range.replace(' ', ", ")).expect("CLI version requirement");
        if !semver::Version::parse(version).is_ok_and(|v| supported.matches(&v)) {
            return Err(failure(
                "HARNESS_VERSION",
                "harness",
                &format!("{} requires {range}", self.kind.name()),
            ));
        }
        Ok(())
    }

    pub(crate) async fn check_wait_installation(
        &self,
        workspace: &Path,
        frozen: &Value,
    ) -> Result<()> {
        let version = frozen["harnessVersion"].as_str().ok_or_else(changed)?;
        self.check_version(version)?;
        let evidence = self.evidence(frozen, version)?;
        if evidence["binaryDigest"] != self.binary(workspace).await?.digest {
            return Err(changed());
        }
        Ok(())
    }

    pub(super) async fn identify(&self, workspace: &Path) -> Result<(String, Value)> {
        if !cfg!(any(target_os = "linux", target_os = "macos")) {
            return Err(failure(
                "HARNESS_PLATFORM",
                "harness",
                "CLI agent execution requires Linux or macOS",
            ));
        }
        let binary = self.binary(workspace).await?;
        let version = probe_version(self.kind.name(), &binary.path)
            .await
            .ok_or_else(|| {
                failure(
                    "HARNESS_VERSION_UNVERIFIED",
                    "harness",
                    "Cannot verify the CLI version",
                )
            })?;
        self.check_version(&version)?;
        self.config.credential()?;
        let evidence = json!({"adapterId":self.kind.adapter_id(),"version":version,
            "configDigest":self.config_digest()?, "binaryDigest":binary.digest});
        Ok((version, evidence))
    }
}
