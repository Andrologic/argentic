use std::{
    io::{self, Read},
    path::Path,
};

use ::ignore::{
    gitignore::{Gitignore, GitignoreBuilder},
    Match,
};

use super::{
    check_cancel, confined, Action, CancellationToken, DispatchPolicy, Effect, Registry, Root,
};

const MAX_RULE_FILE_BYTES: usize = 64 * 1024;
const MAX_RULE_BYTES: usize = 1024 * 1024;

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
            skipped: 0,
        }
    }

    pub fn load(&mut self, directory: &Path) -> io::Result<DirectoryRules> {
        let git_dir = directory.join(".git");
        let repository = self.metadata_allowed(&git_dir)
            && self
                .root
                .directory
                .symlink_metadata(&git_dir)
                .is_ok_and(|meta| meta.is_dir() || meta.is_file());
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

    fn local(&mut self, directory: &Path, name: &str) -> io::Result<Option<Gitignore>> {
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
        let mut builder = GitignoreBuilder::new(self.root.path.join(directory));
        for line in text.trim_start_matches('\u{feff}').lines() {
            check_cancel(self.cancel)?;
            // Like ripgrep, keep the valid rules in a partially malformed file.
            let _ = builder.add_line(None, line);
        }
        Ok(builder.build().ok().filter(|matcher| !matcher.is_empty()))
    }
}

pub(super) fn ignored<'a>(
    rules: impl DoubleEndedIterator<Item = &'a DirectoryRules> + Clone,
    path: &Path,
    name: &str,
    is_dir: bool,
) -> bool {
    // ripgrep gives .ignore higher priority at every depth, followed by
    // .gitignore and then info/exclude. Closest rules win within each source.
    let mut exclude = Match::None;
    for rule in rules.clone().rev() {
        if let Some(result) = rule
            .ignore
            .as_ref()
            .map(|matcher| matcher.matched(path, is_dir))
        {
            if !result.is_none() {
                return result.is_ignore();
            }
        }
    }
    for rule in rules.rev() {
        if let Some(result) = rule
            .git
            .as_ref()
            .map(|matcher| matcher.matched(path, is_dir))
        {
            if !result.is_none() {
                return result.is_ignore();
            }
        }
        if rule.repository {
            exclude = rule
                .exclude
                .as_ref()
                .map_or(Match::None, |matcher| matcher.matched(path, is_dir));
            break;
        }
    }
    if !exclude.is_none() {
        return exclude.is_ignore();
    }
    name.starts_with('.')
        || (is_dir && matches!(name, "target" | "node_modules" | "dist" | "build"))
}
