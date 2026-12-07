use super::super::{confined, Root};
use cap_fs_ext::MetadataExt;
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use std::{
    collections::HashMap,
    io::{self, Read},
    path::{Path, PathBuf},
};

const MAX_RULE_BYTES: u64 = 1024 * 1024;

pub(super) struct Excludes {
    configured: Gitignore,
    workspace: HashMap<PathBuf, Gitignore>,
}

impl Excludes {
    pub(super) fn new(patterns: &[String]) -> io::Result<Self> {
        let mut builder = GitignoreBuilder::new("");
        for pattern in patterns {
            builder.add_line(None, pattern).map_err(io::Error::other)?;
        }
        Ok(Self {
            configured: builder.build().map_err(io::Error::other)?,
            workspace: HashMap::new(),
        })
    }

    pub(super) fn matches(&self, path: &Path, is_dir: bool) -> bool {
        if self.configured.matched(path, is_dir).is_ignore() {
            return true;
        }
        // Common local configuration is part of the readable workspace even
        // when Git ignores it. Explicit shell exclusions still take precedence.
        if !is_dir
            && path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name == ".env" || name.starts_with(".env."))
        {
            return false;
        }
        for parent in path.ancestors().skip(1) {
            if let Some(rules) = self.workspace.get(parent) {
                let found = rules.matched(path, is_dir);
                if !found.is_none() {
                    return found.is_ignore();
                }
            }
        }
        false
    }

    pub(super) fn load(
        &mut self,
        root: &Root,
        directory: &cap_std::fs::Dir,
        relative: &Path,
        limit: u64,
    ) -> io::Result<Option<&'static str>> {
        let name = Path::new(".gitignore");
        match directory.symlink_metadata(name) {
            Ok(metadata) if metadata.is_file() && metadata.nlink() == 1 => {}
            Ok(_) => return Ok(None),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        }
        let path = relative.join(name);
        let mut file = confined::file(directory, name)?;
        let metadata = file.metadata()?;
        root.verify_location(&path, confined::location(&file)?)?;
        let limit = limit.min(MAX_RULE_BYTES);
        if metadata.len() > limit {
            return Ok(Some("ignore rules exceed the parsing limit"));
        }
        let mut content = Vec::new();
        (&mut file).take(limit + 1).read_to_end(&mut content)?;
        super::workspace::verify_file(root, &path, &file, &metadata)?;
        if content.len() as u64 != metadata.len() {
            return Err(io::Error::other(
                "Shell ignore rules changed during staging",
            ));
        }
        let Ok(content) = std::str::from_utf8(&content) else {
            return Ok(Some("ignore rules are not UTF-8"));
        };
        let mut builder = GitignoreBuilder::new(relative);
        let mut invalid = false;
        for line in content.trim_start_matches('\u{feff}').lines() {
            invalid |= builder.add_line(None, line).is_err();
        }
        let rules = builder.build().map_err(io::Error::other)?;
        if !rules.is_empty() {
            self.workspace.insert(relative.to_owned(), rules);
        }
        Ok(invalid.then_some("invalid ignore rules were skipped"))
    }
}
