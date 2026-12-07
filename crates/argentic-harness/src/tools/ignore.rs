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
    check_cancel, confined, Action, CancellationToken, DispatchPolicy, Effect, Registry, Root,
};

const MAX_RULE_FILE_BYTES: usize = 64 * 1024;
const MAX_RULE_BYTES: usize = 1024 * 1024;
const MAX_RULE_LENGTH: usize = 1024;
const MAX_RULES_PER_FILE: usize = 256;
const MAX_RULES_PER_SCAN: usize = 1024;
const MAX_MATCH_TIME: Duration = Duration::from_millis(500);

pub(super) struct DirectoryRules {
    ignore: Option<Gitignore>,
    git: Option<Gitignore>,
    exclude: Option<Gitignore>,
    repository: bool,
}

pub(super) struct IgnoreFiles<'a> {
    registry: &'a Registry,
    root: &'a Root,
    policy: &'a DispatchPolicy,
    cancel: &'a CancellationToken,
    bytes: usize,
    rules: usize,
    match_time: Duration,
    pub skipped: usize,
}

impl<'a> IgnoreFiles<'a> {
    pub fn new(
        registry: &'a Registry,
        root: &'a Root,
        policy: &'a DispatchPolicy,
        cancel: &'a CancellationToken,
    ) -> Self {
        Self {
            registry,
            root,
            policy,
            cancel,
            bytes: 0,
            rules: 0,
            match_time: Duration::ZERO,
            skipped: 0,
        }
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

    pub fn load(&mut self, directory: &Path) -> io::Result<DirectoryRules> {
        let repository = self.is_repository(directory);
        let git_dir = directory.join(".git");
        let exclude = if repository
            && self.metadata_allowed(&git_dir.join("info"))
            && self.metadata_allowed(&git_dir.join("info/exclude"))
        {
            // This fixed Git control file is only used as filter input. The
            // walk and the direct file tools continue to deny all .git paths.
            self.matcher(directory, &git_dir.join("info/exclude"))?
        } else {
            None
        };
        Ok(DirectoryRules {
            ignore: self.local(directory, ".ignore")?,
            git: self.local(directory, ".gitignore")?,
            exclude,
            repository,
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

    fn can_read(&self, path: &Path) -> bool {
        self.registry.live_path_effect(
            self.policy,
            self.root,
            Action::Read,
            &self.root.path.join(path),
        ) == Effect::Allow
    }

    fn local(&mut self, directory: &Path, name: &str) -> io::Result<Option<Gitignore>> {
        let file = directory.join(name);
        if !self.can_read(&file) {
            return Ok(None);
        }
        self.matcher(directory, &file)
    }

    fn metadata_allowed(&self, file: &Path) -> bool {
        let absolute = self.root.path.join(file);
        self.registry.captured_path_effect(Action::Read, &absolute) == Effect::Allow
            && self.policy.policy.as_ref().is_none_or(|policy| {
                policy.path_effect(Action::Read, &absolute, self.registry.base_zone(&absolute))
                    == Effect::Allow
            })
    }

    fn matcher(&mut self, directory: &Path, file: &Path) -> io::Result<Option<Gitignore>> {
        check_cancel(self.cancel)?;
        let Ok(handle) = confined::file(&self.root.directory, file) else {
            return Ok(None);
        };
        let expected = self.root.path.join(file);
        if confined::location(&handle)? != expected {
            return Err(super::denied());
        }
        let limit = MAX_RULE_FILE_BYTES.min(MAX_RULE_BYTES - self.bytes);
        let mut bytes = Vec::new();
        // Charge every byte read, including malformed rule files.
        let mut input =
            handle.take((limit + usize::from(self.bytes + limit < MAX_RULE_BYTES)) as u64);
        input.read_to_end(&mut bytes)?;
        if confined::location(input.get_ref())? != expected {
            return Err(super::denied());
        }
        self.bytes += bytes.len();
        if bytes.len() > limit || input.get_ref().metadata()?.len() > bytes.len() as u64 {
            self.skipped += 1;
            return Ok(None);
        }
        let text = String::from_utf8_lossy(&bytes);
        let lines = || {
            text.trim_start_matches('\u{feff}')
                .lines()
                .filter(|line| !line.starts_with('#') && !line.trim_end().is_empty())
        };
        let count = lines().count();
        if count > MAX_RULES_PER_FILE
            || count > MAX_RULES_PER_SCAN - self.rules
            || lines().any(|line| line.len() > MAX_RULE_LENGTH)
        {
            self.skipped += 1;
            return Ok(None);
        }
        self.rules += count;
        let mut builder = GitignoreBuilder::new(self.root.path.join(directory));
        for line in lines() {
            check_cancel(self.cancel)?;
            // Like ripgrep, keep the valid rules in a partially malformed file.
            let _ = builder.add_line(None, line);
        }
        match builder.build() {
            Ok(matcher) if matcher.is_empty() => Ok(None),
            Ok(matcher) => Ok(Some(matcher)),
            Err(_) => {
                self.skipped += 1;
                Ok(None)
            }
        }
    }

    fn matched<'m>(
        &mut self,
        rule: Option<&'m Gitignore>,
        path: &Path,
        is_dir: bool,
    ) -> Option<Match<&'m Glob>> {
        let Some(rule) = rule else {
            return Some(Match::None);
        };
        if self.match_time >= MAX_MATCH_TIME {
            return None;
        }
        // Charge time in the compiled matcher, excluding directory and file I/O.
        let start = Instant::now();
        let result = rule.matched(path, is_dir);
        self.match_time += start.elapsed();
        Some(result)
    }

    /// None means the scan cannot evaluate another rule within its work budget.
    pub fn ignored(
        &mut self,
        rules: &[DirectoryRules],
        path: &Path,
        is_dir: bool,
        hidden: bool,
    ) -> Option<bool> {
        // Closest rules win within each source. .ignore precedes Git rules.
        for rule in rules.iter().rev() {
            let result = self.matched(rule.ignore.as_ref(), path, is_dir)?;
            if !result.is_none() {
                return Some(result.is_ignore());
            }
        }
        for rule in rules.iter().rev() {
            let result = self.matched(rule.git.as_ref(), path, is_dir)?;
            if !result.is_none() {
                return Some(result.is_ignore());
            }
            if rule.repository {
                let result = self.matched(rule.exclude.as_ref(), path, is_dir)?;
                if !result.is_none() {
                    return Some(result.is_ignore());
                }
                break;
            }
        }
        Some(hidden)
    }
}
