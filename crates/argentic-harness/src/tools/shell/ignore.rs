use super::super::ignore::{
    rule_count, shell_exclusions, DirectoryRules, IgnoreFiles, MatchBudget, MatchLimit,
};
use ::ignore::gitignore::Gitignore;
use std::{
    cell::Cell,
    collections::HashMap,
    io,
    path::{Path, PathBuf},
};

const MAX_SHELL_MATCH_WORK: u64 = 128_000_000;

/// Keep only rules that affect descendants. Publication and budget sampling
/// reuse these host rules, even if a command edits the staged ignore files.
pub(super) struct Excludes {
    configured: Gitignore,
    workspace: HashMap<PathBuf, DirectoryRules>,
    entries: u64,
    max_chain_cost: u64,
    pub(super) sampling_limit: Cell<Option<&'static str>>,
}

impl Excludes {
    pub(super) fn new(patterns: &[String], entries: usize) -> io::Result<Self> {
        Ok(Self {
            configured: shell_exclusions(patterns).map_err(io::Error::other)?,
            workspace: HashMap::new(),
            entries: entries as u64,
            max_chain_cost: 0,
            sampling_limit: Cell::new(None),
        })
    }

    pub(super) fn matches(
        &self,
        budget: &mut MatchBudget,
        path: &Path,
        is_dir: bool,
    ) -> Result<bool, MatchLimit> {
        Ok(self.exclusion(budget, path, is_dir)?.is_some())
    }

    pub(super) fn exclusion(
        &self,
        budget: &mut MatchBudget,
        path: &Path,
        is_dir: bool,
    ) -> Result<Option<&'static str>, MatchLimit> {
        let cost = self.max_chain_cost + rule_count(&self.configured) + 1;
        // Excluded paths also consume matching work. Leave room for them
        // without allowing a large rule chain to raise the hard ceiling.
        budget.set_work_limit(
            self.entries
                .saturating_mul(2 * cost)
                .min(MAX_SHELL_MATCH_WORK),
        );
        if let ::ignore::Match::Ignore(rule) =
            budget.matched(Some(&self.configured), path, is_dir)?
        {
            return Ok(Some(
                if crate::config::SHELL_EXCLUDES.contains(&rule.original()) {
                    "default shell exclusion"
                } else {
                    "shellExcludes"
                },
            ));
        }
        // Common local configuration is part of the readable workspace even
        // when Git ignores it. Explicit shell exclusions still take precedence.
        if !is_dir
            && path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name == ".env" || name.starts_with(".env."))
        {
            return Ok(None);
        }
        budget.ignore_source(self.ancestors(path), path, is_dir, false)
    }

    pub(super) fn load(&mut self, source: &mut IgnoreFiles<'_>, path: &Path) -> io::Result<()> {
        let rules = source.load(path, self.ancestors(path).next())?;
        self.max_chain_cost = self.max_chain_cost.max(rules.match_cost());
        if rules.affects_descendants() {
            self.workspace.insert(path.to_owned(), rules);
        }
        Ok(())
    }

    fn ancestors<'a>(&'a self, path: &'a Path) -> impl Iterator<Item = &'a DirectoryRules> + Clone {
        path.ancestors()
            .skip(1)
            .filter_map(|path| self.workspace.get(path))
    }
}
