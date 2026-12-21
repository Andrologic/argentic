use std::{collections::BTreeMap, path::PathBuf, sync::LazyLock};

use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layer {
    Default,
    Host,
    User,
    Project,
}

#[derive(Clone, Debug)]
pub struct Settings {
    limits: BTreeMap<&'static str, (u32, Layer)>,
    pub(crate) hosted_profile: bool,
    pub(crate) compaction: Compaction,
    pub(crate) force_submission_on_correction: bool,
    pub(crate) recover_textual_tool_calls: bool,
    shell_excludes: Vec<String>,
    cgroup_root: Option<PathBuf>,
    staging_volumes: Option<PathBuf>,
    require_cgroup: bool,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    shell_toolchains: crate::tools::LinuxToolchains,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Compaction {
    pub enabled: bool,
    pub threshold: f64,
    pub keep_recent_turns: usize,
}

impl Default for Compaction {
    fn default() -> Self {
        Self {
            enabled: true,
            threshold: 0.8,
            keep_recent_turns: 4,
        }
    }
}

pub const DEFAULT_RUN_PROVIDER_REQUESTS: u32 = 512;

const HOSTED_LIMITS: &[(&str, u32)] = &[
    ("maxTurns", 32),
    ("maxOutputTokens", 4_096),
    ("maxTotalTokens", 4_000_000),
    ("maxProviderRequests", 48),
];

const DEFAULTS: &[(&str, u32)] = &[
    ("maxTurns", 96),
    ("maxOutputTokens", 16_384),
    ("maxTotalTokens", 8_000_000),
    ("maxProviderRequests", 128),
    ("cancelGraceMs", 250),
    ("maxParallelReads", 4),
    ("maxTurnMs", 600_000),
    ("maxTurnBytes", 16 * 1024 * 1024),
    ("shellGit", 1),
    ("shellStageEntries", 50_000),
    ("shellStageMiB", 512),
    ("shellStageFileMiB", 32),
    ("shellScratchMiB", 2048),
    ("shellFileMiB", 512),
    ("shellTmpMiB", 64),
    ("shellWorkMemoryMiB", 2048),
    ("shellWorkPids", 512),
    ("shellWorkCpuPercent", 200),
    ("shellWorkStageMiB", 16_384),
];

pub(crate) const SHELL_EXCLUDES: &[&str] = &[
    "target/",
    "node_modules/",
    ".venv/",
    "__pycache__/",
    ".cache/",
    ".pytest_cache/",
    ".mypy_cache/",
    ".ruff_cache/",
];

#[derive(Clone, Debug)]
#[cfg_attr(
    not(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    )),
    allow(dead_code, reason = "Only supported shell sandboxes read these limits")
)]
pub(crate) struct ShellSettings {
    #[cfg(target_os = "linux")]
    pub git: bool,
    pub stage_entries: usize,
    pub stage_bytes: u64,
    pub stage_file_bytes: u64,
    pub scratch_bytes: u64,
    pub file_bytes: u64,
    pub tmp_bytes: u64,
    pub excludes: Vec<String>,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub toolchains: crate::tools::LinuxToolchains,
}

static SCHEMA: LazyLock<Result<jsonschema::Validator, String>> = LazyLock::new(|| {
    let module: Value = serde_json::from_str(crate::MODULE_JSON).map_err(|e| e.to_string())?;
    jsonschema::validator_for(&module["settings"]).map_err(|e| e.to_string())
});

impl Default for Settings {
    fn default() -> Self {
        Self {
            limits: DEFAULTS
                .iter()
                .map(|&(key, value)| (key, (value, Layer::Default)))
                .collect(),
            hosted_profile: false,
            compaction: Compaction::default(),
            force_submission_on_correction: true,
            recover_textual_tool_calls: false,
            shell_excludes: SHELL_EXCLUDES
                .iter()
                .map(|pattern| (*pattern).into())
                .collect(),
            cgroup_root: None,
            staging_volumes: None,
            require_cgroup: false,
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            shell_toolchains: Default::default(),
        }
    }
}

impl Settings {
    /// Apply host, user and project settings in order. Project values can
    /// only lower the inherited limits. Absent fields retain their source.
    pub fn resolve(host: &Value, user: &Value, project: &Value) -> Result<Self, String> {
        let mut settings = Self::default();
        if user
            .get("budgetProfile")
            .or_else(|| host.get("budgetProfile"))
            .and_then(Value::as_str)
            == Some("hosted")
        {
            settings.hosted_profile = true;
            for &(key, limit) in HOSTED_LIMITS {
                settings.limits.insert(key, (limit, Layer::Default));
            }
        }
        for (layer, data) in [
            (Layer::Host, host),
            (Layer::User, user),
            (Layer::Project, project),
        ] {
            if layer == Layer::Project {
                for key in ["budgetProfile", "recoverTextualToolCalls"] {
                    if data.get(key).is_some() {
                        return Err(format!("Project: {key} must be set by the host or user"));
                    }
                }
            }
            let schema = SCHEMA.as_ref().map_err(Clone::clone)?;
            schema
                .validate(data)
                .map_err(|e| format!("{layer:?}: {e}"))?;
            if let Some(enabled) = data["recoverTextualToolCalls"].as_bool() {
                settings.recover_textual_tool_calls = enabled;
            }
            if layer != Layer::Host
                && (data.get("shellCgroupRoot").is_some()
                    || data.get("shellStagingVolumes").is_some()
                    || data.get("shellRequireCgroup").is_some())
            {
                return Err(format!(
                    "{layer:?}: cgroup delegation and policy are host settings"
                ));
            }
            for (key, slot) in [
                ("shellCgroupRoot", &mut settings.cgroup_root),
                ("shellStagingVolumes", &mut settings.staging_volumes),
            ] {
                if let Some(path) = data[key].as_str() {
                    let path = PathBuf::from(path);
                    if !path.is_absolute() {
                        return Err(format!("Host: {key} must be an absolute path"));
                    }
                    *slot = Some(path);
                }
            }
            if let Some(required) = data["shellRequireCgroup"].as_bool() {
                settings.require_cgroup = required;
            }
            if let Some(force) = data["forceSubmissionOnCorrection"].as_bool() {
                settings.force_submission_on_correction = force;
            }
            if let Some(compaction) = data.get("compaction") {
                if let Some(enabled) = compaction["enabled"].as_bool() {
                    settings.compaction.enabled = enabled;
                }
                if let Some(threshold) = compaction.get("threshold") {
                    settings.compaction.threshold = threshold
                        .as_f64()
                        .filter(|&value| value > 0.0 && value < 1.0)
                        .ok_or_else(|| {
                            format!("{layer:?}: compaction threshold must be between 0 and 1")
                        })?;
                }
                if let Some(turns) = compaction.get("keepRecentTurns") {
                    settings.compaction.keep_recent_turns = turns
                        .as_f64()
                        .filter(|value| (1.0..=f64::from(u32::MAX)).contains(value))
                        .ok_or_else(|| format!("{layer:?}: keepRecentTurns must be a positive unsigned 32-bit integer"))?
                        as usize;
                }
            }
            if let Some(excludes) = data["shellExcludes"].as_array() {
                settings
                    .shell_excludes
                    .extend(excludes.iter().filter_map(Value::as_str).map(str::to_owned));
                crate::tools::ignore::shell_exclusions(&settings.shell_excludes)
                    .map_err(|error| format!("{layer:?}: {error}"))?;
            }
            if data.get("shellToolchainMounts").is_some()
                || data.get("shellToolchainPath").is_some()
            {
                if layer != Layer::Host {
                    return Err(format!(
                        "{layer:?}: shell toolchains require host configuration"
                    ));
                }
                #[cfg(all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                ))]
                {
                    settings.shell_toolchains = crate::tools::LinuxToolchains::resolve(data)
                        .map_err(|error| format!("{layer:?}: {error}"))?;
                }
                #[cfg(not(all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                )))]
                return Err("Shell toolchain settings require Linux x86-64 or ARM64".into());
            }
            for &(key, default) in DEFAULTS {
                if let Some(value) = data.get(key) {
                    let value = if key == "shellGit" {
                        u32::from(value == true)
                    } else {
                        // Integer-valued decimals are permitted by AgSDL.
                        value
                            .as_f64()
                            .filter(|number| (0.0..=f64::from(u32::MAX)).contains(number))
                            .ok_or_else(|| {
                                format!("{layer:?}: {key} must fit in an unsigned 32-bit integer")
                            })? as u32
                    };
                    let inherited = settings.get(key).map_or(default, |(value, _)| value);
                    if value == 0 && !matches!(key, "cancelGraceMs" | "shellGit") {
                        return Err(format!("{layer:?}: {key} must be positive"));
                    }
                    if key == "shellWorkCpuPercent" && value > 10_000 {
                        return Err(format!("{layer:?}: {key} must be at most 10000"));
                    }
                    if (layer == Layer::Project
                        || (layer == Layer::User && key.starts_with("shell")))
                        && value > inherited
                    {
                        return Err(format!("{layer:?}: {key} exceeds the inherited limit"));
                    }
                    settings.limits.insert(key, (value, layer));
                }
            }
        }
        Ok(settings)
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(crate) fn cgroup_root(&self) -> Option<&std::path::Path> {
        self.cgroup_root.as_deref()
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(crate) fn staging_volumes(&self) -> Option<&std::path::Path> {
        self.staging_volumes.as_deref()
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(crate) fn require_cgroup(&self) -> bool {
        self.require_cgroup
    }

    pub(crate) fn shell(&self) -> ShellSettings {
        let mib = |key| u64::from(self.limit(key)) * 1024 * 1024;
        ShellSettings {
            #[cfg(target_os = "linux")]
            git: self.limit("shellGit") != 0,
            stage_entries: self.limit("shellStageEntries") as usize,
            stage_bytes: mib("shellStageMiB"),
            stage_file_bytes: mib("shellStageFileMiB"),
            scratch_bytes: mib("shellScratchMiB"),
            file_bytes: mib("shellFileMiB"),
            tmp_bytes: mib("shellTmpMiB"),
            excludes: self.shell_excludes.clone(),
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            toolchains: self.shell_toolchains.clone(),
        }
    }

    pub fn get(&self, key: &str) -> Option<(u32, Layer)> {
        self.limits.get(key).copied()
    }

    pub(crate) fn requires_reported_usage(&self) -> bool {
        self.limits["maxTotalTokens"].1 != Layer::Default
    }

    /// Keep a host-enforced cleanup deadline above the harness grace period.
    pub fn cap_cancel_grace(&mut self, max_ms: u32) {
        let (grace, _) = self.limits["cancelGraceMs"];
        if grace > max_ms {
            self.limits.insert("cancelGraceMs", (max_ms, Layer::Host));
        }
    }

    pub(crate) fn limit(&self, key: &'static str) -> u32 {
        self.limits[key].0
    }
}
