use super::super::ignore::{shell_exclusions, DirectoryRules, IgnoreFiles, MatchBudget};
use ::ignore::gitignore::Gitignore;
use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
};

/// Keep only rules that affect descendants. Publication and budget sampling
/// reuse these host rules, even if a command edits the staged ignore files.
pub(super) struct Excludes {
    configured: Gitignore,
    workspace: HashMap<PathBuf, DirectoryRules>,
}

impl Excludes {
    pub(super) fn new(patterns: &[String]) -> io::Result<Self> {
        Ok(Self {
            configured: shell_exclusions(patterns).map_err(io::Error::other)?,
            workspace: HashMap::new(),
        })
    }

    pub(super) fn matches(
        &self,
        budget: &mut MatchBudget,
        path: &Path,
        is_dir: bool,
    ) -> io::Result<bool> {
        let error = |limit: super::super::ignore::MatchLimit| {
            io::Error::other(format!("Shell workspace {} reached", limit.reason()))
        };
        if budget
            .matched(Some(&self.configured), path, is_dir)
            .map_err(error)?
            .is_ignore()
        {
            return Ok(true);
        }
        // Common local configuration is part of the readable workspace even
        // when Git ignores it. Explicit shell exclusions still take precedence.
        if !is_dir
            && path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name == ".env" || name.starts_with(".env."))
        {
            return Ok(false);
        }
        budget
            .ignored(self.ancestors(path), path, is_dir, false)
            .map_err(error)
    }

    pub(super) fn load(&mut self, source: &mut IgnoreFiles<'_>, path: &Path) -> io::Result<()> {
        let rules = source.load(path, self.ancestors(path).next())?;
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
