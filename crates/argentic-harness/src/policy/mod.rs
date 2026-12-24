//! AgSDL decisions. Filesystem admission is enforced independently.

mod network;
mod shell;
#[doc(hidden)]
pub use network::{matches_ipv6_spelling, normalize_network_host, normalize_network_pattern};
pub(crate) use shell::parse as parse_shell;
pub use shell::subcommands;

use regex::Regex;
use serde::Deserialize;
use std::path::{Component, Path, PathBuf};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Effect {
    Allow,
    Ask,
    Deny,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Preset {
    ReadOnly,
    Workspace,
    Full,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ReadRule {
    #[serde(rename = "match")]
    pub pattern: Option<String>,
    pub effect: Effect,
}

/// Only '*' and '**' are special. All other characters are literal.
#[derive(Clone, Debug)]
pub struct PathGlob {
    regex: Regex,
    prefix: String,
    pattern: String,
}

impl PathGlob {
    pub fn compile(pattern: &str) -> Result<Self, regex::Error> {
        Self::prefixed("", pattern, false)
    }

    fn prefixed(prefix: &str, pattern: &str, fold_case: bool) -> Result<Self, regex::Error> {
        let mut expression = String::from(if fold_case { "(?si)\\A" } else { "(?s)\\A" });
        expression.push_str(&regex::escape(prefix));
        let mut chars = pattern.chars().peekable();
        while let Some(character) = chars.next() {
            if character == '*' {
                expression.push_str(if chars.next_if_eq(&'*').is_some() {
                    ".*"
                } else {
                    "[^/]*"
                });
            } else {
                expression.push_str(&regex::escape(&character.to_string()));
            }
        }
        expression.push_str("\\z");
        Ok(Self {
            regex: Regex::new(&expression)?,
            prefix: prefix.into(),
            pattern: pattern.into(),
        })
    }

    pub fn matches(&self, path: &str) -> bool {
        self.regex.is_match(path)
    }

    // A tree overlaps when a matching path can begin with its directory
    // prefix. Track the number of prefix bytes consumed by each glob token.
    fn may_match_prefix(&self, path: &str) -> bool {
        if self.prefix.starts_with(path) {
            return true;
        }
        let Some(path) = path.strip_prefix(&self.prefix) else {
            return false;
        };
        let mut reachable = vec![false; path.len() + 1];
        reachable[0] = true;
        let mut pattern = self.pattern.bytes().peekable();
        while let Some(byte) = pattern.next() {
            if byte == b'*' {
                let cross_slash = pattern.next_if_eq(&b'*').is_some();
                for (index, byte) in path.bytes().enumerate() {
                    reachable[index + 1] |= reachable[index] && (cross_slash || byte != b'/');
                }
            } else {
                for (index, path_byte) in path.bytes().enumerate().rev() {
                    reachable[index + 1] = reachable[index] && byte == path_byte;
                }
                reachable[0] = false;
            }
            if reachable[path.len()] {
                return true;
            }
        }
        false
    }
}

#[derive(Clone, Debug)]
pub struct Policy {
    pub(crate) person_required: bool,
    rules: Vec<(Action, Option<Matcher>, Effect)>,
    preset: Option<Preset>,
    outside_read: Option<bool>,
    directories: Vec<(PathBuf, Zone)>,
}

pub type ReadPolicy = Policy;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Read,
    Write,
    Shell,
    Network,
    Mcp,
    Delegate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Zone {
    Workspace,
    ReadDirectory,
    WriteDirectory,
    Outside,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Rule {
    pub action: Action,
    #[serde(rename = "match")]
    pub pattern: Option<String>,
    pub effect: Effect,
}

#[derive(Clone, Debug)]
enum Matcher {
    Path(PathGlob),
    Text(Regex),
    Network { glob: Regex, pattern: String },
}

impl Matcher {
    fn matches(&self, subject: &str) -> bool {
        match self {
            Self::Path(glob) => glob.matches(subject),
            Self::Text(glob) => glob.is_match(subject),
            Self::Network { glob, pattern } => {
                use std::net::IpAddr;
                match subject.parse::<IpAddr>().map(|ip| ip.to_canonical()) {
                    Ok(IpAddr::V4(ip)) => {
                        glob.is_match(&ip.to_string())
                            || matches_ipv6_spelling(pattern, ip.to_ipv6_mapped())
                    }
                    Ok(IpAddr::V6(ip)) => matches_ipv6_spelling(pattern, ip),
                    Err(_) => glob.is_match(subject),
                }
            }
        }
    }
}

impl Policy {
    /// Compatibility constructor for standalone read-only registries.
    pub fn compile(
        workspace: &Path,
        home: Option<&Path>,
        preset: Option<Preset>,
        outside_read: Option<bool>,
        rules: &[ReadRule],
    ) -> Result<Self, String> {
        let rules = rules
            .iter()
            .map(|rule| Rule {
                action: Action::Read,
                pattern: rule.pattern.clone(),
                effect: rule.effect,
            })
            .collect::<Vec<_>>();
        Self::compile_rules(workspace, home, preset, outside_read, &rules)
    }

    pub fn compile_rules(
        workspace: &Path,
        home: Option<&Path>,
        preset: Option<Preset>,
        outside_read: Option<bool>,
        rules: &[Rule],
    ) -> Result<Self, String> {
        if !workspace.is_absolute() || home.is_some_and(|path| !path.is_absolute()) {
            return Err("Permission bases must be absolute".into());
        }
        let rules = rules
            .iter()
            .map(|rule| {
                let pattern = rule
                    .pattern
                    .as_deref()
                    .filter(|pattern| {
                        matches!(rule.action, Action::Read | Action::Write | Action::Network)
                            || pattern.is_empty()
                            || !pattern.bytes().all(|byte| byte == b'*')
                    })
                    .map(|pattern| match rule.action {
                        Action::Read | Action::Write => {
                            compile_rule(workspace, home, pattern, rule.effect).map(Matcher::Path)
                        }
                        Action::Network => {
                            let pattern = normalize_network_pattern(pattern)?;
                            let glob = text_glob(Action::Network, &pattern)
                                .map_err(|error| error.to_string())?;
                            Ok(Matcher::Network { glob, pattern })
                        }
                        action => text_glob(action, pattern)
                            .map(Matcher::Text)
                            .map_err(|error| error.to_string()),
                    })
                    .transpose()?;
                Ok::<_, String>((rule.action, pattern, rule.effect))
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            rules,
            preset,
            outside_read,
            person_required: false,
            directories: Vec::new(),
        })
    }

    /// Keep a human review requirement when a policy is refreshed during dispatch.
    pub fn with_person_required(mut self, required: bool) -> Self {
        self.person_required = required;
        self
    }

    pub fn with_directories(mut self, directories: Vec<(PathBuf, Zone)>) -> Self {
        self.directories = directories;
        self
    }

    pub fn decide(&self, action: Action, subject: &str, zone: Zone) -> Effect {
        let normalized;
        let subject = if action == Action::Network {
            let Some(host) = normalize_network_host(subject) else {
                return Effect::Deny;
            };
            normalized = host;
            &normalized
        } else {
            subject
        };
        self.rule_effect(action, subject)
            .unwrap_or_else(|| self.default_effect(action, zone))
    }

    fn rule_effect(&self, action: Action, subject: &str) -> Option<Effect> {
        self.matching_rules(action, subject)
            .map(|(_, effect)| effect)
            .max()
    }

    fn matching_rules<'a>(
        &'a self,
        action: Action,
        subject: &'a str,
    ) -> impl Iterator<Item = (Option<&'a Matcher>, Effect)> {
        self.rules
            .iter()
            .filter(move |(kind, pattern, _)| {
                *kind == action
                    && pattern
                        .as_ref()
                        .is_none_or(|pattern| pattern.matches(subject))
            })
            .map(|(_, matcher, effect)| (matcher.as_ref(), *effect))
    }

    pub(crate) fn path_zone(&self, path: &Path, zone: Zone) -> Zone {
        if self
            .directories
            .iter()
            .any(|(directory, kind)| *kind == Zone::ReadDirectory && path.starts_with(directory))
        {
            Zone::ReadDirectory
        } else if zone == Zone::Outside
            && self
                .directories
                .iter()
                .any(|(directory, _)| path.starts_with(directory))
        {
            Zone::WriteDirectory
        } else {
            zone
        }
    }

    pub fn path_effect(&self, action: Action, path: &Path, zone: Zone) -> Effect {
        Self::file_effect(std::iter::once(self), action, path, zone)
    }

    /// Intersect the authored policies before applying the sensitive-file default.
    pub fn file_effect<'a>(
        policies: impl IntoIterator<Item = &'a Self>,
        action: Action,
        path: &Path,
        zone: Zone,
    ) -> Effect {
        let Some(subject) = slash_path(path) else {
            return Effect::Deny;
        };
        let mut effect = None;
        let mut specific = false;
        for policy in policies {
            let mut rule = None;
            for (matcher, decision) in policy.matching_rules(action, &subject) {
                rule = rule.max(Some(decision));
                specific |= matches!(matcher, Some(Matcher::Path(glob))
                    if names_specific_files(&glob.pattern));
            }
            let decision =
                rule.unwrap_or_else(|| policy.default_effect(action, policy.path_zone(path, zone)));
            effect = effect.max(Some(decision));
        }
        let effect = effect.unwrap_or(Effect::Deny);
        if effect == Effect::Allow
            && !specific
            && matches!(action, Action::Read | Action::Write)
            && sensitive_file(&subject)
        {
            Effect::Ask
        } else {
            effect
        }
    }

    pub fn shell_effect(&self, source: &str) -> Effect {
        parse_shell(source).map_or(Effect::Deny, |parsed| self.parsed_shell_effect(&parsed))
    }

    pub fn may_run_shell(&self, authorizer: bool) -> bool {
        let permits = |effect| effect == Effect::Allow || effect == Effect::Ask && authorizer;
        let mut allowed = permits(self.default_effect(Action::Shell, Zone::Workspace));
        for (_, matcher, effect) in self
            .rules
            .iter()
            .filter(|(action, _, _)| *action == Action::Shell)
        {
            if matcher.is_none() && !permits(*effect) {
                return false;
            }
            allowed |= permits(*effect);
        }
        allowed
    }

    pub(crate) fn explicitly_denies_outside_reads(&self) -> bool {
        self.outside_read == Some(false)
    }

    pub(crate) fn restricted_read_rule(&self, path: &str, tree: bool) -> Option<usize> {
        self.restricted_file_rule(Action::Read, path, tree)
    }

    fn restricted_file_rule(&self, kind: Action, path: &str, tree: bool) -> Option<usize> {
        self.rules.iter().position(|(action, matcher, effect)| {
            *action == kind
                && *effect != Effect::Allow
                && matcher.as_ref().is_none_or(|matcher| match matcher {
                    Matcher::Path(glob) => {
                        glob.matches(path)
                            || tree
                                && glob
                                    .may_match_prefix(&format!("{}/", path.trim_end_matches('/')))
                    }
                    _ => unreachable!("file rules use path globs"),
                })
        })
    }

    pub(crate) fn parsed_shell_effect(&self, parsed: &shell::ParsedShell<'_>) -> Effect {
        let commands = parsed
            .commands
            .iter()
            .map(|command| self.decide(Action::Shell, command, Zone::Workspace));
        let restrictions = self.rules.iter().filter_map(|(action, matcher, effect)| {
            (*action == Action::Shell
                && *effect != Effect::Allow
                && (parsed.opaque
                    || matcher.as_ref().is_some_and(|matcher| {
                        parsed
                            .restriction_subjects
                            .iter()
                            .any(|command| matcher.matches(command))
                    })))
            .then_some(*effect)
        });
        commands.chain(restrictions).max().unwrap_or(Effect::Deny)
    }

    /// A whole mount needs a grant that covers every file under it.
    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(crate) fn blanket_allows_mount(&self, action: Action, root: &Path, zone: Zone) -> bool {
        if action == Action::Write
            && self.directories.iter().any(|(path, mode)| {
                *mode == Zone::ReadDirectory && (path.starts_with(root) || root.starts_with(path))
            })
        {
            return false;
        }
        let zone = self.path_zone(root, zone);
        slash_path(root)
            .is_some_and(|path| self.restricted_file_rule(action, &path, true).is_none())
            && self.blanket_allow(action, zone)
    }

    pub fn first_network_pattern(&self) -> Option<usize> {
        self.rules
            .iter()
            .position(|(action, matcher, _)| *action == Action::Network && matcher.is_some())
    }

    pub(crate) fn blanket_network(&self) -> bool {
        self.first_network_pattern().is_none()
            && self.decide(Action::Network, "localhost", Zone::Workspace) == Effect::Allow
    }

    pub(crate) fn may_use_network(&self) -> bool {
        let permits = |effect| effect != Effect::Deny;
        let mut allowed = permits(self.default_effect(Action::Network, Zone::Workspace));
        for (_, matcher, effect) in self.rules.iter().filter(|rule| rule.0 == Action::Network) {
            let global = match matcher {
                None => true,
                Some(Matcher::Network { pattern, .. }) => pattern.bytes().all(|b| b == b'*'),
                _ => false,
            };
            if global && !permits(*effect) {
                return false;
            }
            allowed |= permits(*effect);
        }
        allowed
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(crate) fn network_address_rules(&self, ip: std::net::IpAddr) -> (Option<Effect>, bool) {
        let address = ip.to_canonical().to_string();
        let mut restriction = None;
        let mut exact_grant = false;
        for (_, matcher, effect) in &self.rules {
            let Some(matcher @ Matcher::Network { pattern, .. }) = matcher else {
                continue;
            };
            if matcher.matches(&address) {
                if *effect != Effect::Allow {
                    restriction = restriction.max(Some(*effect));
                }
                exact_grant |= *effect != Effect::Deny && !pattern.contains('*');
            }
        }
        (restriction, exact_grant)
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    fn blanket_allow(&self, action: Action, zone: Zone) -> bool {
        self.default_effect(action, zone) == Effect::Allow
            || self.rules.iter().any(|(kind, matcher, effect)| {
                *kind == action && matcher.is_none() && *effect == Effect::Allow
            })
    }

    fn default_effect(&self, action: Action, zone: Zone) -> Effect {
        let allowed = match (action, self.preset) {
            (Action::Read, Some(preset)) => {
                zone != Zone::Outside || self.outside_read.unwrap_or(matches!(preset, Preset::Full))
            }
            (Action::Write, Some(Preset::Workspace)) => {
                matches!(zone, Zone::Workspace | Zone::WriteDirectory)
            }
            (Action::Write, Some(Preset::Full)) => zone != Zone::ReadDirectory,
            (Action::Shell | Action::Delegate, Some(Preset::Workspace | Preset::Full))
            | (Action::Network, Some(Preset::Full)) => true,
            _ => false,
        };
        if allowed {
            Effect::Allow
        } else {
            Effect::Deny
        }
    }

    pub fn evaluate(&self, absolute_path: &Path, in_zone: bool) -> Effect {
        let zone = if in_zone {
            Zone::Workspace
        } else {
            Zone::Outside
        };
        self.path_effect(Action::Read, absolute_path, zone)
    }

    pub fn allows(&self, absolute_path: &Path, in_zone: bool) -> bool {
        self.evaluate(absolute_path, in_zone) == Effect::Allow
    }
}

fn sensitive_file(path: &str) -> bool {
    let mut parts = path.rsplit('/');
    let name = parts.next().unwrap_or_default().to_ascii_lowercase();
    (name.starts_with(".env") && !matches!(name.as_str(), ".env.example" | ".env.sample"))
        || [".pem", ".key", ".p12", ".pfx"]
            .iter()
            .any(|suffix| name.ends_with(suffix))
        || (!name.ends_with(".pub")
            && ["id_rsa", "id_ed25519", "id_ecdsa", "id_dsa"]
                .iter()
                .any(|prefix| name.starts_with(prefix)))
        || matches!(
            name.as_str(),
            ".npmrc" | ".pypirc" | ".netrc" | ".pgpass" | ".git-credentials" | ".vault-token"
        )
        || (name == "config"
            && parts
                .next()
                .is_some_and(|part| part.eq_ignore_ascii_case(".kube")))
}

fn text_glob(action: Action, pattern: &str) -> Result<Regex, regex::Error> {
    let mut expression = String::from(if action == Action::Network {
        "(?si)\\A"
    } else {
        "(?s)\\A"
    });
    let arguments = (action == Action::Shell)
        .then(|| pattern.strip_suffix(" *"))
        .flatten();
    for piece in arguments.unwrap_or(pattern).split_inclusive('*') {
        if let Some(literal) = piece.strip_suffix('*') {
            expression.push_str(&regex::escape(literal));
            expression.push_str(".*");
        } else {
            expression.push_str(&regex::escape(piece));
        }
    }
    if arguments.is_some() {
        expression.push_str("(?: .*)?");
    }
    expression.push_str("\\z");
    Regex::new(&expression)
}

fn compile_rule(
    workspace: &Path,
    home: Option<&Path>,
    pattern: &str,
    effect: Effect,
) -> Result<PathGlob, String> {
    let (base, pattern) = if let Some(relative) = pattern.strip_prefix("~/") {
        (
            home.ok_or("A home-relative rule requires a home directory")?,
            Path::new(relative),
        )
    } else {
        (workspace, Path::new(pattern))
    };
    let mut literal = base.to_path_buf();
    let mut wildcard = PathBuf::new();
    let resolved;
    let pattern = if pattern.has_root() {
        resolved = base.join(pattern);
        literal.clear();
        &resolved
    } else {
        pattern
    };
    for part in pattern.components() {
        match part {
            Component::CurDir => {}
            Component::ParentDir => {
                if wildcard.to_string_lossy().contains('*') || (!wildcard.pop() && !literal.pop()) {
                    return Err("Ambiguous parent component in permission rule".into());
                }
            }
            part => wildcard.push(part),
        }
    }
    let mut literal = slash_path(&literal).ok_or("Permission path must be UTF-8")?;
    let wildcard = slash_path(&wildcard).ok_or("Permission path must be UTF-8")?;
    if !literal.is_empty() && !wildcard.is_empty() && !literal.ends_with('/') {
        literal.push('/');
    }
    // On Windows, match restrictive rules across case aliases. Allow rules
    // still require the exact name in case-sensitive directories.
    PathGlob::prefixed(
        &literal,
        &wildcard,
        cfg!(windows) && effect != Effect::Allow,
    )
    .map_err(|e| e.to_string())
}

pub(crate) fn slash_path(path: &Path) -> Option<String> {
    path.to_str().map(|path| {
        if cfg!(windows) {
            let path = path.replace('\\', "/");
            if let Some(unc) = path.strip_prefix("//?/UNC/") {
                format!("//{unc}")
            } else {
                path.strip_prefix("//?/")
                    .map_or_else(|| path.clone(), str::to_owned)
            }
        } else {
            path.to_owned()
        }
    })
}

/// A wildcard pattern names specific files when its last segment says more
/// than "any name": `.env`, `.env*` or `*.pem` do, `**`, `**/*`, `*.*` and
/// `.*` do not. An empty pattern is an exact path.
fn names_specific_files(pattern: &str) -> bool {
    let last = pattern.rsplit('/').next().unwrap_or_default();
    pattern.is_empty() || !last.bytes().all(|byte| matches!(byte, b'*' | b'?' | b'.'))
}
