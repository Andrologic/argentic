use std::{
    io::{self, Read},
    path::Path,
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
const MAX_MATCH_WORK: usize = 64 * 1024 * 1024;

struct RuleMatcher {
    matcher: Gitignore,
    pattern_bytes: usize,
}

pub(super) struct DirectoryRules {
    ignore: Option<RuleMatcher>,
    git: Option<RuleMatcher>,
    exclude: Option<RuleMatcher>,
    repository: bool,
    pub in_repository: bool,
}

pub(super) struct IgnoreFiles<'a> {
    registry: &'a Registry,
    root: &'a Root,
    policy: &'a DispatchPolicy,
    cancel: &'a CancellationToken,
    bytes: usize,
    rules: usize,
    match_work: usize,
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
            match_work: MAX_MATCH_WORK,
            skipped: 0,
        }
    }

    pub fn is_repository(&self, directory: &Path) -> bool {
        let git_dir = directory.join(".git");
        self.metadata_allowed(&git_dir)
            && self
                .root
                .directory
                .symlink_metadata(&git_dir)
                .is_ok_and(|meta| meta.is_dir() || meta.is_file())
    }

    pub fn load(&mut self, directory: &Path, in_repository: bool) -> io::Result<DirectoryRules> {
        let repository = self.is_repository(directory);
        let in_repository = in_repository || repository;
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
            git: if in_repository {
                self.local(directory, ".gitignore")?
            } else {
                None
            },
            exclude,
            repository,
            in_repository,
        })
    }

    fn local(&mut self, directory: &Path, name: &str) -> io::Result<Option<RuleMatcher>> {
        let file = directory.join(name);
        if self.registry.live_path_effect(
            self.policy,
            self.root,
            Action::Read,
            &self.root.path.join(&file),
        ) != Effect::Allow
        {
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

    fn matcher(&mut self, directory: &Path, file: &Path) -> io::Result<Option<RuleMatcher>> {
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
        let mut pattern_bytes = 0;
        for line in lines() {
            check_cancel(self.cancel)?;
            // Like ripgrep, keep the valid rules in a partially malformed file.
            if builder.add_line(None, line).is_ok() {
                pattern_bytes += line.len() + 8;
            }
        }
        match builder.build() {
            Ok(matcher) if matcher.is_empty() => Ok(None),
            Ok(matcher) => Ok(Some(RuleMatcher {
                matcher,
                pattern_bytes,
            })),
            Err(_) => {
                self.skipped += 1;
                Ok(None)
            }
        }
    }

    fn matched<'m>(
        &mut self,
        rule: Option<&'m RuleMatcher>,
        path: &Path,
        is_dir: bool,
    ) -> Option<Match<&'m Glob>> {
        let Some(rule) = rule else {
            return Some(Match::None);
        };
        // Bound regex-set work by charging both pattern and candidate size.
        let relative = path.strip_prefix(rule.matcher.path()).unwrap_or(path);
        let work = rule
            .pattern_bytes
            .saturating_mul(relative.as_os_str().len() + 1);
        self.match_work = self.match_work.checked_sub(work)?;
        Some(rule.matcher.matched(path, is_dir))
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
