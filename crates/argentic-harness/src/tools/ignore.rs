use cap_fs_ext::MetadataExt;
use std::{
    io::{self, Read},
    path::Path,
    time::{Duration, Instant},
};

use ::ignore::{
    gitignore::{Gitignore, GitignoreBuilder, Glob},
    Match,
};

use super::{
    check_cancel, confined, Action, CancellationToken, Effect, Policy, Registry, Root, SkippedPaths,
};

const MAX_RULE_FILE_BYTES: usize = 64 * 1024;
const MAX_RULE_BYTES: usize = 16 * 1024 * 1024;
const MAX_RULE_FILES: usize = 4_096;
const MAX_RULE_LENGTH: usize = 1024;
const MAX_RULES_PER_FILE: usize = 256;
const MAX_ACTIVE_RULES: u64 = 1024;
// Compiling rules costs time outside the matching budget, so bound the rules
// compiled during one scan. A large monorepo compiles a few thousand.
const MAX_COMPILED_RULES: u64 = 32_768;
const MAX_SHELL_RULE_FILE_BYTES: usize = 1024 * 1024;
// A single maximum-size file can contain this many one-byte rules.
const MAX_SHELL_COMPILED_RULES: u64 = MAX_SHELL_RULE_FILE_BYTES as u64 / 2;
// At 20,000 entries this allows 400 units per entry, over twice the
// cost of checking a 90-rule root matcher and a 90-rule package matcher.
const MAX_MATCH_WORK: u64 = 8_000_000;
const MAX_MATCH_TIME: Duration = Duration::from_secs(5);

pub(super) fn rule_count(matcher: &Gitignore) -> u64 {
    matcher.num_ignores() + matcher.num_whitelists()
}

pub(super) enum MatchLimit {
    Work,
    Time,
}

impl MatchLimit {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Work => "ignore rule matching work budget",
            Self::Time => "5-second ignore rule matching backstop",
        }
    }
}

pub(super) struct DirectoryRules {
    ignore: Option<Gitignore>,
    git: Option<Gitignore>,
    exclude: Option<Gitignore>,
    repository: bool,
    active_rules: u64,
    active_ignore_rules: u64,
}

impl DirectoryRules {
    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub fn affects_descendants(&self) -> bool {
        self.repository || self.ignore.is_some() || self.git.is_some()
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub fn match_cost(&self) -> u64 {
        // Each nonempty matcher costs its rule count plus one.
        self.active_rules * 2
    }
}

pub(super) struct IgnoreFiles<'a> {
    access: Option<(&'a Registry, &'a [Policy])>,
    root: &'a Root,
    cancel: &'a CancellationToken,
    bytes: usize,
    files: usize,
    compiled: u64,
    shell_file_bytes: Option<usize>,
    pub skipped: SkippedPaths,
}

fn live_allows_read(registry: &Registry, live: &[Policy], path: &Path) -> bool {
    let zone = registry.base_zone(path);
    live.iter()
        .all(|policy| policy.path_effect(Action::Read, path, zone) == Effect::Allow)
}

impl<'a> IgnoreFiles<'a> {
    pub fn new(
        registry: &'a Registry,
        root: &'a Root,
        live: &'a [Policy],
        cancel: &'a CancellationToken,
    ) -> Self {
        Self::with_access(root, cancel, Some((registry, live)))
    }

    #[cfg(all(
        test,
        any(
            all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ),
            all(target_os = "macos", target_arch = "aarch64")
        )
    ))]
    pub fn test_fixture(root: &'a Root, cancel: &'a CancellationToken) -> Self {
        Self::with_access(root, cancel, None)
    }

    fn with_access(
        root: &'a Root,
        cancel: &'a CancellationToken,
        access: Option<(&'a Registry, &'a [Policy])>,
    ) -> Self {
        Self {
            access,
            root,
            cancel,
            bytes: 0,
            files: 0,
            compiled: 0,
            shell_file_bytes: None,
            skipped: SkippedPaths::default(),
        }
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub fn use_shell_limits(&mut self, stage_file_bytes: u64) {
        self.shell_file_bytes =
            Some(stage_file_bytes.min(MAX_SHELL_RULE_FILE_BYTES as u64) as usize);
    }

    fn is_repository(&self, directory: &Path) -> bool {
        let git_dir = directory.join(".git");
        self.metadata_allowed(&git_dir)
            && self
                .root
                .directory
                .symlink_metadata(&git_dir)
                .is_ok_and(|meta| meta.is_dir() || meta.is_file())
    }

    pub fn load(
        &mut self,
        directory: &Path,
        parent: Option<&DirectoryRules>,
    ) -> io::Result<DirectoryRules> {
        let repository = self.is_repository(directory);
        let mut active_ignore_rules = parent.map_or(0, |rules| rules.active_ignore_rules);
        let mut active_rules = if repository {
            // A nested repository still inherits .ignore, but not Git rules.
            active_ignore_rules
        } else {
            parent.map_or(0, |rules| rules.active_rules)
        };
        let git_dir = directory.join(".git");
        let exclude = if repository
            && self.metadata_allowed(&git_dir.join("info"))
            && self.metadata_allowed(&git_dir.join("info/exclude"))
        {
            // This fixed Git control file is only used as filter input. The
            // walk and the direct file tools continue to deny all .git paths.
            self.matcher(directory, &git_dir.join("info/exclude"), &mut active_rules)?
        } else {
            None
        };
        let ignore = self.local(directory, ".ignore", &mut active_rules)?;
        active_ignore_rules += ignore.as_ref().map_or(0, rule_count);
        let git = self.local(directory, ".gitignore", &mut active_rules)?;
        Ok(DirectoryRules {
            ignore,
            git,
            exclude,
            repository,
            active_rules,
            active_ignore_rules,
        })
    }

    pub fn generated_directory(&self, path: &Path, name: &str) -> bool {
        matches!(name, "node_modules" | "__pycache__")
            || (name == ".venv" && self.has_marker(path, "pyvenv.cfg"))
            || self.has_marker(path, "CACHEDIR.TAG")
    }

    fn has_marker(&self, directory: &Path, name: &str) -> bool {
        let path = directory.join(name);
        self.can_read(&path)
            && confined::file(&self.root.directory, &path).is_ok_and(|handle| {
                confined::location(&handle)
                    .and_then(|location| self.root.verify_location(&path, location))
                    .is_ok()
            })
    }

    pub fn can_read(&self, path: &Path) -> bool {
        let absolute = self.root.path.join(path);
        self.access.is_none_or(|(registry, live)| {
            registry.path_effect(self.root, Action::Read, &absolute) == Effect::Allow
                && live_allows_read(registry, live, &absolute)
        })
    }

    fn local(
        &mut self,
        directory: &Path,
        name: &str,
        active_rules: &mut u64,
    ) -> io::Result<Option<Gitignore>> {
        let file = directory.join(name);
        if !self.can_read(&file) {
            return Ok(None);
        }
        self.matcher(directory, &file, active_rules)
    }

    fn metadata_allowed(&self, file: &Path) -> bool {
        let absolute = self.root.path.join(file);
        self.access.is_none_or(|(registry, live)| {
            registry.captured_path_effect(Action::Read, &absolute) == Effect::Allow
                && live_allows_read(registry, live, &absolute)
        })
    }

    fn matcher(
        &mut self,
        directory: &Path,
        file: &Path,
        active_rules: &mut u64,
    ) -> io::Result<Option<Gitignore>> {
        check_cancel(self.cancel)?;
        let shell = self.shell_file_bytes.is_some();
        // Like Git and the direct tools, only a single-link regular file is a
        // rule file. Symlinks, hard links and directories are not rule input.
        match self.root.directory.symlink_metadata(file) {
            Ok(metadata) if !metadata.is_file() || metadata.nlink() != 1 => return Ok(None),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                return Ok(None)
            }
            _ => {}
        }
        let handle = match confined::file(&self.root.directory, file) {
            Ok(handle) => handle,
            Err(error) => {
                if shell
                    && !matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                    )
                {
                    self.skipped.record(file);
                }
                return Ok(None);
            }
        };
        let expected = self.root.path.join(file);
        if confined::location(&handle)? != expected {
            return Err(super::denied());
        }
        // Bound scan-wide compilation by both the number of files and the
        // bytes of input. The rule count below only limits the active chain.
        if self.files == MAX_RULE_FILES {
            self.skipped.record(file);
            return Ok(None);
        }
        self.files += 1;
        let limit = self
            .shell_file_bytes
            .unwrap_or(MAX_RULE_FILE_BYTES)
            .min(MAX_RULE_BYTES - self.bytes);
        let before = handle.metadata()?;
        let mut bytes = Vec::new();
        // Charge every byte read, including malformed rule files.
        let mut input =
            handle.take((limit + usize::from(self.bytes + limit < MAX_RULE_BYTES)) as u64);
        input.read_to_end(&mut bytes)?;
        if confined::location(input.get_ref())? != expected {
            return Err(super::denied());
        }
        let after = input.get_ref().metadata()?;
        if after.nlink() != 1
            || after.len() != before.len()
            || after.modified()? != before.modified()?
        {
            return Err(io::Error::other("Ignore file changed while reading"));
        }
        #[cfg(unix)]
        {
            use cap_fs_ext::OsMetadataExt;
            if after.ctime() != before.ctime() || after.ctime_nsec() != before.ctime_nsec() {
                return Err(io::Error::other("Ignore file changed while reading"));
            }
        }
        self.bytes += bytes.len();
        if bytes.len() > limit || after.len() > bytes.len() as u64 {
            self.skipped.record(file);
            return Ok(None);
        }
        // Decode invalid UTF-8 leniently, as the direct tools do: a Latin-1
        // comment must not disable the shell.
        let text = String::from_utf8_lossy(&bytes);
        let lines = || {
            text.trim_start_matches('\u{feff}')
                .lines()
                .filter(|line| !line.starts_with('#') && !line.trim_end().is_empty())
        };
        let count = lines().count();
        let compile_limit = if shell {
            MAX_SHELL_COMPILED_RULES
        } else {
            MAX_COMPILED_RULES
        };
        if count as u64 > compile_limit.saturating_sub(self.compiled)
            || (!shell
                && (count > MAX_RULES_PER_FILE
                    || count as u64 > MAX_ACTIVE_RULES - *active_rules
                    || lines().any(|line| line.len() > MAX_RULE_LENGTH)))
        {
            self.skipped.record(file);
            return Ok(None);
        }
        if shell {
            self.compiled += count as u64;
        }
        let mut builder = GitignoreBuilder::new(directory);
        for line in lines() {
            check_cancel(self.cancel)?;
            // Direct searches keep valid rules in a partially malformed file.
            if builder.add_line(None, line).is_err() && shell {
                self.skipped.record(file);
                return Ok(None);
            }
        }
        match builder.build() {
            Ok(matcher) if matcher.is_empty() => Ok(None),
            Ok(matcher) => {
                *active_rules += rule_count(&matcher);
                if !shell {
                    self.compiled += rule_count(&matcher);
                }
                Ok(Some(matcher))
            }
            Err(_) => {
                self.skipped.record(file);
                Ok(None)
            }
        }
    }
}

pub(super) struct MatchBudget {
    match_work: u64,
    work_limit: Option<u64>,
    match_time: Duration,
}

impl Default for MatchBudget {
    fn default() -> Self {
        Self {
            match_work: 0,
            work_limit: Some(MAX_MATCH_WORK),
            match_time: Duration::ZERO,
        }
    }
}

impl MatchBudget {
    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub fn without_work_limit() -> Self {
        Self {
            work_limit: None,
            ..Self::default()
        }
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub fn set_work_limit(&mut self, limit: u64) {
        if let Some(work_limit) = &mut self.work_limit {
            *work_limit = limit;
        }
    }

    pub fn matched<'m>(
        &mut self,
        rule: Option<&'m Gitignore>,
        path: &Path,
        is_dir: bool,
    ) -> Result<Match<&'m Glob>, MatchLimit> {
        let Some(rule) = rule.filter(|rule| !rule.is_empty()) else {
            return Ok(Match::None);
        };
        if let Some(limit) = self.work_limit {
            let work = self.match_work + rule_count(rule) + 1;
            if work > limit {
                return Err(MatchLimit::Work);
            }
            self.match_work = work;
        }
        if self.match_time >= MAX_MATCH_TIME {
            return Err(MatchLimit::Time);
        }
        // Keep a backstop for expensive patterns. Time only the matcher call.
        let start = Instant::now();
        let result = rule.matched(path, is_dir);
        let elapsed = start.elapsed();
        #[cfg(test)]
        let elapsed = TEST_MATCH_TIME.get().unwrap_or(elapsed);
        self.match_time += elapsed;
        if self.work_limit.is_none() && self.match_time > MAX_MATCH_TIME {
            return Err(MatchLimit::Time);
        }
        Ok(result)
    }

    pub fn ignored<'r>(
        &mut self,
        closest_first: impl Iterator<Item = &'r DirectoryRules> + Clone,
        path: &Path,
        is_dir: bool,
        hidden: bool,
    ) -> Result<bool, MatchLimit> {
        // Closest rules win within each source. .ignore precedes Git rules.
        for rule in closest_first.clone() {
            let result = self.matched(rule.ignore.as_ref(), path, is_dir)?;
            if !result.is_none() {
                return Ok(result.is_ignore());
            }
        }
        for rule in closest_first {
            let result = self.matched(rule.git.as_ref(), path, is_dir)?;
            if !result.is_none() {
                return Ok(result.is_ignore());
            }
            if rule.repository {
                let result = self.matched(rule.exclude.as_ref(), path, is_dir)?;
                if !result.is_none() {
                    return Ok(result.is_ignore());
                }
                break;
            }
        }
        Ok(hidden)
    }
}

/// Shell exclusions are explicit and additive. Reject over-limit settings
/// rather than silently dropping a configured exclusion.
pub(crate) fn shell_exclusions(patterns: &[String]) -> Result<Gitignore, String> {
    if patterns.len() as u64 > MAX_ACTIVE_RULES {
        return Err(format!(
            "shellExcludes supports up to {MAX_ACTIVE_RULES} patterns including defaults"
        ));
    }
    let mut builder = GitignoreBuilder::new("");
    for pattern in patterns {
        if pattern.trim_end().is_empty()
            || pattern.len() > MAX_RULE_LENGTH
            || pattern.starts_with(['!', '#'])
            || pattern.contains(['\n', '\r'])
        {
            return Err(format!(
                "shellExcludes requires exclusion patterns up to {MAX_RULE_LENGTH} bytes"
            ));
        }
        builder
            .add_line(None, pattern)
            .map_err(|error| format!("shellExcludes: {error}"))?;
    }
    builder
        .build()
        .map_err(|error| format!("shellExcludes: {error}"))
}

#[cfg(test)]
std::thread_local! {
    pub(super) static TEST_MATCH_TIME: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
}
