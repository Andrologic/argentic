use super::{
    check_cancel, confined, denied, file_text, model_path,
    patch::{
        apply_patch_hunks_to_content, join_text_lines, parse_apply_patch, ParsedPatchOperation,
        MAX_CONTEXT_SEARCH,
    },
    private_project_path, PublicationJournal, PublicationSummary, Root, MAX_FILE_BYTES,
};
use crate::policy::Action;
use cap_fs_ext::{FollowSymlinks, MetadataExt, OpenOptionsFollowExt};
use cap_std::fs::{Dir, Metadata, OpenOptions};
#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
use ring::digest::{digest, Digest, SHA256};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, LazyLock, Mutex, Weak,
    },
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

mod read_versions;
pub(super) use read_versions::ReadVersions;
use read_versions::{ReadUpdate, Version};

pub(super) enum Mutation {
    Write {
        path: PathBuf,
        content: String,
    },
    Edit {
        path: PathBuf,
        old: String,
        new: String,
        all: bool,
    },
    Patch(Vec<ParsedPatchOperation>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteArgs {
    #[serde(default)]
    root: usize,
    path: String,
    content: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EditArgs {
    #[serde(default)]
    root: usize,
    path: String,
    old_text: String,
    new_text: String,
    #[serde(default)]
    replace_all: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchArgs {
    #[serde(default)]
    root: usize,
    patch_text: String,
}

fn file_path(raw: &str) -> Result<PathBuf, String> {
    let path = model_path(raw).map_err(|error| error.to_string())?;
    if path.as_os_str().is_empty() {
        return Err("A file path is required".into());
    }
    Ok(path)
}

impl Mutation {
    pub(super) fn parse(name: &str, args: &str) -> Result<(usize, Self), String> {
        let parse_error = |error: serde_json::Error| error.to_string();
        if args.len() > MAX_FILE_BYTES {
            return Err("Mutation exceeds the 8 MiB input budget".into());
        }
        Ok(match name {
            "write" => {
                let args: WriteArgs = serde_json::from_str(args).map_err(parse_error)?;
                (
                    args.root,
                    Self::Write {
                        path: file_path(&args.path)?,
                        content: args.content,
                    },
                )
            }
            "edit" => {
                let args: EditArgs = serde_json::from_str(args).map_err(|_| {
                    "Use edit with path, old_text and new_text for one replacement. Omit line numbers. For separate changes use apply_patch with patch_text."
                })?;
                if args.old_text.is_empty() {
                    return Err("old_text must be nonempty".into());
                }
                (
                    args.root,
                    Self::Edit {
                        path: file_path(&args.path)?,
                        old: args.old_text,
                        new: args.new_text,
                        all: args.replace_all,
                    },
                )
            }
            "apply_patch" => {
                let args: PatchArgs = serde_json::from_str(args).map_err(|_| {
                    format!(
                        "Use apply_patch with a patch_text string like this:\n{}",
                        super::patch::EXAMPLE
                    )
                })?;
                let ops = parse_apply_patch(&args.patch_text)?;
                if ops.len() > 128 {
                    return Err("A patch may touch at most 128 source files".into());
                }
                (args.root, Self::Patch(ops))
            }
            _ => return Err("Unknown mutation tool".into()),
        })
    }

    pub(super) fn requests(
        &self,
        root: &Root,
        cancel: &CancellationToken,
        denied_path: impl Fn(&Path, Action) -> bool,
    ) -> Result<MutationRequests, String> {
        let mut actions = Vec::new();
        let mut paths = BTreeSet::new();
        let mut create = Vec::new();
        let mut add = |path: PathBuf, read: bool, may_create: bool| {
            if !paths.insert(path.clone()) {
                return Err("A patch must touch each path at most once".to_owned());
            }
            if read {
                actions.push((path.clone(), Action::Read));
            }
            if may_create {
                create.push(path.clone());
            }
            actions.push((path, Action::Write));
            Ok(())
        };
        match self {
            Self::Write { path, .. } => add(path.clone(), false, true)?,
            Self::Edit { path, .. } => add(path.clone(), true, false)?,
            Self::Patch(operations) => {
                for operation in operations {
                    add(
                        file_path(operation.path())?,
                        matches!(operation, ParsedPatchOperation::Update { .. }),
                        matches!(operation, ParsedPatchOperation::Add { .. }),
                    )?;
                    if let ParsedPatchOperation::Update {
                        move_to: Some(path),
                        ..
                    } = operation
                    {
                        add(file_path(path)?, false, true)?;
                    }
                }
            }
        }
        for (path, action) in &actions {
            if denied_path(path, *action) {
                return Err(format!("{action:?} permission denied"));
            }
        }
        let mut directories = Directories::default();
        for path in create {
            check_cancel(cancel).map_err(|error| error.to_string())?;
            directories
                .plan_parents(root, &path, cancel)
                .map_err(|error| error.to_string())?;
        }
        if directories.0.keys().any(|path| paths.contains(path)) {
            return Err("A patch cannot use the same path as a file and directory".into());
        }
        let actions = directories
            .0
            .keys()
            .cloned()
            .map(|path| (path, Action::Write))
            .chain(actions)
            .collect();
        Ok(MutationRequests {
            directories,
            actions,
        })
    }

    pub(super) fn run(
        self,
        (index, registry): (usize, &super::Registry),
        directories: Directories,
        cancel: &CancellationToken,
        output: &super::ToolOutput,
        policy: &super::DispatchPolicy,
        on_failure: impl FnOnce(FailedPublication) -> String,
    ) -> Result<String, String> {
        let root = &registry.roots[index];
        let changes = self
            .plan(root, directories, cancel, output.read_versions.as_ref())
            .map_err(|e| e.to_string())?;
        registry.check_guidance(
            changes.iter().map(|change| (index, change)),
            policy,
            output,
            cancel,
            false,
        )?;
        let applied = publish(
            changes.iter().map(|change| (index, root, change)),
            cancel,
            output,
            registry.publication_journal.as_deref(),
            on_failure,
        )?;
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        if let Some(resources) = &output.work_resources {
            super::shell::git::published(resources, changes.iter().map(|change| (index, change)));
        }
        let kind = if changes.iter().any(|change| change.directory) {
            "workspace"
        } else {
            "file"
        };
        Ok(format!("Applied {applied} {kind} change(s)."))
    }

    fn plan(
        self,
        root: &Root,
        directories: Directories,
        cancel: &CancellationToken,
        read_versions: Option<&Arc<ReadVersions>>,
    ) -> io::Result<Vec<Change>> {
        check_cancel(cancel)?;
        let mut changes = Vec::new();
        let overwrite = matches!(self, Self::Write { .. });
        let mut add = |mut change: Change, source: Option<&Target>| -> io::Result<()> {
            if let Some(versions) = read_versions {
                versions.track(root, &mut change, overwrite, source)?;
            }
            changes.push(change);
            Ok(())
        };
        match self {
            Self::Write { path, content } => {
                add(directories.target(root, path)?.change(Some(content)), None)?;
            }
            Self::Edit {
                path,
                old,
                new,
                all,
            } => {
                let mut target = Target::open(root, path)?;
                let text = target.read(root, cancel)?;
                let updated = super::edit::replace(&text, &old, &new, all, cancel)?;
                add(target.change(Some(updated)), None)?;
            }
            Self::Patch(ops) => {
                let mut total = 0usize;
                let mut remaining = MAX_CONTEXT_SEARCH;
                for op in ops {
                    check_cancel(cancel)?;
                    let relative = file_path(op.path()).map_err(io::Error::other)?;
                    let mut target = if matches!(op, ParsedPatchOperation::Add { .. }) {
                        directories.target(root, relative)?
                    } else {
                        Target::open(root, relative)?
                    };
                    match op {
                        ParsedPatchOperation::Add { lines, .. } => {
                            target.require_absent()?;
                            add(
                                target.change(Some(join_text_lines(&lines, !lines.is_empty()))),
                                None,
                            )?;
                        }
                        ParsedPatchOperation::Delete { .. } => {
                            target.require_existing()?;
                            add(target.change(None), None)?;
                        }
                        ParsedPatchOperation::Update {
                            path,
                            hunks,
                            move_to,
                        } => {
                            let text = target.read(root, cancel)?;
                            let updated = apply_patch_hunks_to_content(
                                &path,
                                &text,
                                &hunks,
                                &mut remaining,
                                cancel,
                            )
                            .map_err(io::Error::other)?;
                            total = total.saturating_add(updated.len());
                            check_size(total)?;
                            if let Some(destination) = move_to {
                                let destination = directories.target(
                                    root,
                                    file_path(&destination).map_err(io::Error::other)?,
                                )?;
                                destination.require_absent()?;
                                let mut change = destination.change(Some(updated));
                                change.mode = target.before.as_ref().map(Metadata::permissions);
                                add(change, Some(&target))?;
                                add(target.change(None), None)?;
                            } else {
                                add(target.change(Some(updated)), None)?;
                            }
                        }
                    }
                }
            }
        }
        for content in changes.iter().filter_map(|change| change.content.as_ref()) {
            check_size(content.len())?;
        }
        Ok(directories.changes().chain(changes).collect())
    }
}

pub(super) struct MutationRequests {
    pub directories: Directories,
    pub actions: Vec<(PathBuf, Action)>,
}

/// A missing directory is a publication operation of its own. Children bind
/// to the verified inode created by that operation when the batch is applied.
#[derive(Default)]
pub(super) struct Directories(BTreeMap<PathBuf, Target>);

impl Directories {
    fn plan_parents(
        &mut self,
        root: &Root,
        file: &Path,
        cancel: &CancellationToken,
    ) -> io::Result<()> {
        let path = file.parent().ok_or_else(denied)?;
        let mut parent = root.directory.try_clone()?;
        let mut relative = PathBuf::new();
        let mut missing = false;
        for name in path {
            check_cancel(cancel)?;
            if !missing {
                root.verify_location(&relative, confined::location(&parent)?)?;
            }
            relative.push(name);
            if self.0.contains_key(&relative) {
                missing = true;
                continue;
            }
            if !missing {
                match parent.symlink_metadata(name) {
                    Ok(metadata) if metadata.is_dir() => {
                        parent = confined::directory(&parent, Path::new(name))?;
                        continue;
                    }
                    Ok(_) => return Err(denied()),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => missing = true,
                    Err(error) => return Err(error),
                }
            }
            self.add(root, &relative)?;
        }
        if !missing {
            root.verify_location(&relative, confined::location(&parent)?)?;
        }
        Ok(())
    }

    pub(super) fn target(&self, root: &Root, path: PathBuf) -> io::Result<Target> {
        if self.0.contains_key(path.parent().ok_or_else(denied)?) {
            Target::under_new_directory(root, path)
        } else {
            Target::open(root, path)
        }
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(super) fn destination_is_occupied(&self, root: &Root, path: &Path) -> io::Result<bool> {
        let parent_path = path.parent().ok_or_else(denied)?;
        if self.0.contains_key(parent_path) {
            return Ok(false);
        }
        let parent = confined::directory(&root.directory, parent_path)?;
        root.verify_location(parent_path, confined::location(&parent)?)?;
        let name = path.file_name().ok_or_else(denied)?;
        match parent.symlink_metadata(name) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(super) fn add(&mut self, root: &Root, path: &Path) -> io::Result<()> {
        let target = self.target(root, path.to_owned())?;
        target.require_absent()?;
        self.0.insert(path.to_owned(), target);
        Ok(())
    }

    pub(super) fn changes(self) -> impl Iterator<Item = Change> {
        self.0.into_values().map(|target| Change {
            directory: true,
            ..target.bytes(None)
        })
    }
}

type FileLock = AsyncMutex<()>;
static LOCKS: LazyLock<Mutex<HashMap<PathBuf, Weak<FileLock>>>> = LazyLock::new(Mutex::default);

pub(super) async fn lock_paths(
    paths: BTreeSet<PathBuf>,
    cancel: &CancellationToken,
) -> Result<Vec<OwnedMutexGuard<()>>, String> {
    let locks = {
        let mut map = LOCKS.lock().map_err(|_| "Mutation queue is unavailable")?;
        map.retain(|_, lock| lock.strong_count() > 0);
        paths
            .into_iter()
            .map(|path| {
                let lock = map.entry(path).or_default();
                lock.upgrade().unwrap_or_else(|| {
                    let fresh = Arc::new(FileLock::new(()));
                    *lock = Arc::downgrade(&fresh);
                    fresh
                })
            })
            .collect::<Vec<_>>()
    };
    let mut guards = Vec::with_capacity(locks.len());
    for lock in locks {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("Mutation cancelled".into()),
            guard = lock.lock_owned() => guards.push(guard),
        }
    }
    Ok(guards)
}

pub(super) struct Target {
    relative: PathBuf,
    parent: Option<Metadata>,
    before: Option<Metadata>,
    remove_directory: bool,
    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    digest: Option<Digest>,
}

impl Target {
    pub(super) fn open(root: &Root, relative: PathBuf) -> io::Result<Self> {
        if private_project_path(&root.path, &root.path.join(&relative)) {
            return Err(denied());
        }
        let parent_path = relative.parent().ok_or_else(denied)?;
        let parent = confined::directory(&root.directory, parent_path)?;
        root.verify_location(parent_path, confined::location(&parent)?)?;
        let name = Path::new(relative.file_name().ok_or_else(denied)?);
        let before = metadata(&parent, name)?;
        Ok(Self {
            relative,
            parent: Some(parent.dir_metadata()?),
            before,
            remove_directory: false,
            #[cfg(any(
                all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                ),
                all(target_os = "macos", target_arch = "aarch64")
            ))]
            digest: None,
        })
    }

    fn under_new_directory(root: &Root, relative: PathBuf) -> io::Result<Self> {
        if private_project_path(&root.path, &root.path.join(&relative)) {
            return Err(denied());
        }
        Ok(Self {
            relative,
            parent: None,
            before: None,
            remove_directory: false,
            #[cfg(any(
                all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                ),
                all(target_os = "macos", target_arch = "aarch64")
            ))]
            digest: None,
        })
    }

    fn name(&self) -> io::Result<&Path> {
        self.relative.file_name().map(Path::new).ok_or_else(denied)
    }

    pub(super) fn require_absent(&self) -> io::Result<()> {
        if self.before.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "Patch destination exists",
            ));
        }
        Ok(())
    }

    fn require_existing(&self) -> io::Result<()> {
        if self.before.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "Patch source is absent",
            ));
        }
        Ok(())
    }

    fn read(&mut self, root: &Root, cancel: &CancellationToken) -> io::Result<String> {
        self.revalidate(root)?;
        let mut file = confined::file(&root.directory, &self.relative)?;
        root.verify_location(&self.relative, confined::location(&file)?)?;
        let before = self.before.as_ref().ok_or_else(denied)?;
        if !same_file(before, &file.metadata()?)? {
            return Err(io::Error::other("Mutation target changed concurrently"));
        }
        let text = file_text(&mut file, cancel)?;
        root.verify_location(&self.relative, confined::location(&file)?)?;
        if !same_file(before, &file.metadata()?)? {
            return Err(io::Error::other("Mutation target changed concurrently"));
        }
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        {
            self.digest = Some(digest(&SHA256, text.as_bytes()));
        }
        Ok(text)
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(super) fn from_snapshot(
        relative: PathBuf,
        parent: Metadata,
        before: Metadata,
        digest: Digest,
    ) -> Self {
        Self {
            relative,
            parent: Some(parent),
            before: Some(before),
            remove_directory: false,
            digest: Some(digest),
        }
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(super) fn directory_from_snapshot(
        relative: PathBuf,
        parent: Metadata,
        before: Metadata,
    ) -> Self {
        Self {
            relative,
            parent: Some(parent),
            before: Some(before),
            remove_directory: true,
            digest: None,
        }
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(super) fn remove_directory(self) -> Change {
        Change {
            directory: true,
            ..self.bytes(None)
        }
    }

    fn parent_path(&self) -> io::Result<&Path> {
        self.relative.parent().ok_or_else(denied)
    }

    fn change(self, content: Option<String>) -> Change {
        self.bytes(content.map(String::into_bytes))
    }

    pub(super) fn bytes(self, content: Option<Vec<u8>>) -> Change {
        let mode = self.before.as_ref().map(Metadata::permissions);
        Change {
            target: self,
            content,
            mode,
            directory: false,
            read_update: None,
            #[cfg(any(
                all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                ),
                all(target_os = "macos", target_arch = "aarch64")
            ))]
            link: None,
        }
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(super) fn symlink(self, target: PathBuf) -> Change {
        Change {
            link: Some(target),
            ..self.bytes(None)
        }
    }

    pub(super) fn revalidate(&self, root: &Root) -> io::Result<Dir> {
        let parent_path = self.parent_path()?;
        let current_parent = confined::directory(&root.directory, parent_path)?;
        root.verify_location(parent_path, confined::location(&current_parent)?)?;
        self.check_parent(&current_parent, self.parent.as_ref().ok_or_else(denied)?)?;
        Ok(current_parent)
    }

    fn check_parent(&self, current_parent: &Dir, expected_parent: &Metadata) -> io::Result<()> {
        let name = self.name()?;
        let unchanged = if self.remove_directory {
            let current = current_parent.symlink_metadata(name)?;
            confined::check_spelling(current_parent, name)?;
            current.is_dir()
                && self
                    .before
                    .as_ref()
                    .is_some_and(|before| same_inode(before, &current))
        } else {
            let current = metadata(current_parent, name)?;
            match (&self.before, &current) {
                (None, None) => true,
                (Some(before), Some(current)) => same_file(before, current)?,
                _ => false,
            }
        };
        if !same_inode(expected_parent, &current_parent.dir_metadata()?) || !unchanged {
            return Err(io::Error::other("Mutation target changed concurrently"));
        }
        #[cfg(any(
            all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ),
            all(target_os = "macos", target_arch = "aarch64")
        ))]
        if let (Some(expected), Some(before)) = (&self.digest, &self.before) {
            use std::io::Read;

            let mut file = confined::file(current_parent, self.name()?)?;
            let changed = || io::Error::other("Mutation target changed concurrently");
            if !same_file(before, &file.metadata()?)? {
                return Err(changed());
            }
            let mut content = Vec::with_capacity(before.len() as usize);
            (&mut file)
                .take(before.len() + 1)
                .read_to_end(&mut content)?;
            if digest(&SHA256, &content).as_ref() != expected.as_ref()
                || !same_file(before, &file.metadata()?)?
            {
                return Err(changed());
            }
        }
        Ok(())
    }
}

fn same_inode(a: &Metadata, b: &Metadata) -> bool {
    a.dev() == b.dev() && a.ino() == b.ino()
}

pub(super) fn same_file(a: &Metadata, b: &Metadata) -> io::Result<bool> {
    #[cfg(unix)]
    {
        use cap_fs_ext::OsMetadataExt;

        if a.ctime() != b.ctime() || a.ctime_nsec() != b.ctime_nsec() {
            return Ok(false);
        }
    }
    same_data_version(a, b)
}

fn same_data_version(a: &Metadata, b: &Metadata) -> io::Result<bool> {
    Ok(same_inode(a, b) && a.len() == b.len() && a.modified()? == b.modified()?)
}

fn metadata(parent: &Dir, name: &Path) -> io::Result<Option<Metadata>> {
    match parent.symlink_metadata(name) {
        Ok(meta) if meta.is_file() && meta.nlink() == 1 => {
            confined::check_spelling(parent, name)?;
            Ok(Some(meta))
        }
        Ok(_) => Err(denied()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) struct Change {
    target: Target,
    content: Option<Vec<u8>>,
    read_update: Option<ReadUpdate>,
    pub(super) mode: Option<cap_std::fs::Permissions>,
    directory: bool,
    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    link: Option<PathBuf>,
}

pub(super) struct FailedPublication {
    pub detail: String,
    pub applied: usize,
    pub planned: usize,
    pub durability_uncertain: bool,
}

impl FailedPublication {
    pub(super) fn summary(&self) -> PublicationSummary {
        PublicationSummary {
            failed_operations: 1,
            applied_changes: i64::try_from(self.applied).unwrap_or(i64::MAX),
            planned_changes: i64::try_from(self.planned).unwrap_or(i64::MAX),
        }
    }
}

pub(super) fn publish<'a>(
    changes: impl ExactSizeIterator<Item = (usize, &'a Root, &'a Change)>,
    cancel: &CancellationToken,
    output: &super::ToolOutput,
    journal: Option<&dyn PublicationJournal>,
    on_failure: impl FnOnce(FailedPublication) -> String,
) -> Result<usize, String> {
    if changes.len() == 0 {
        return Ok(0);
    }
    if let Some(journal) = journal {
        check_cancel(cancel).map_err(|error| error.to_string())?;
        tokio::runtime::Handle::current().block_on(journal.begin(changes.len()))?;
    }
    let result = publish_changes(changes, cancel, journal);
    // An error settling the journal cannot undo already visible effects.
    output.note_publication(match &result {
        Ok(applied) => *applied,
        Err(failure) => failure.applied,
    });
    let failure = result.as_ref().err().map(FailedPublication::summary);
    let durability_uncertain = result
        .as_ref()
        .is_err_and(|error| error.durability_uncertain);
    let result = result.map_err(on_failure);
    if let Some(journal) = journal.filter(|_| !durability_uncertain) {
        tokio::runtime::Handle::current().block_on(journal.settle(failure))?;
    }
    result
}

pub(super) fn publish_changes<'a>(
    changes: impl ExactSizeIterator<Item = (usize, &'a Root, &'a Change)>,
    cancel: &CancellationToken,
    journal: Option<&dyn PublicationJournal>,
) -> Result<usize, FailedPublication> {
    let total = changes.len();
    let mut applied = Vec::new();
    let mut created = BTreeMap::<(usize, &Path), Metadata>::new();
    for (index, root, change) in changes {
        let path = (index, &change.target.relative);
        let parent = change
            .target
            .relative
            .parent()
            .and_then(|path| created.get(&(index, path)));
        let result = change.apply(root, cancel, parent);
        if let Err(error) = result {
            let (stage, reason, durability_uncertain) = match error {
                PublicationError::BeforeCommit(reason) => ("publication failed", reason, false),
                PublicationError::AfterCommit { reason, stage } => {
                    applied.push(path);
                    (stage, reason, false)
                }
                PublicationError::DirectorySync {
                    reason,
                    applied: visible,
                } => {
                    if visible {
                        applied.push(path);
                    }
                    (
                        "directory synchronization failed; publication durability is unconfirmed",
                        reason,
                        true,
                    )
                }
            };
            let applied_paths: Vec<_> = applied
                .iter()
                .map(|(index, path)| (*index, path.to_string_lossy()))
                .collect();
            return Err(FailedPublication {
                detail: format!(
                    "Applied {} of {total} {} changes. {stage} at root {} path {:?}: {reason}. Applied paths (root index, relative path): {}",
                    applied.len(), if change.directory || !created.is_empty() { "workspace" } else { "file" }, path.0, path.1.to_string_lossy(), serde_json::json!(applied_paths)
                ),
                applied: applied.len(),
                planned: total,
                durability_uncertain,
            });
        }
        if let Ok(Some(metadata)) = result {
            created.insert((index, path.1), metadata);
        }
        applied.push(path);
        if let Some(journal) = journal {
            journal.after_change(applied.len());
        }
    }
    Ok(total)
}

enum PublicationError {
    BeforeCommit(io::Error),
    AfterCommit {
        reason: io::Error,
        stage: &'static str,
    },
    DirectorySync {
        reason: io::Error,
        applied: bool,
    },
}

impl From<io::Error> for PublicationError {
    fn from(error: io::Error) -> Self {
        Self::BeforeCommit(error)
    }
}

fn check_size(len: usize) -> io::Result<()> {
    if len > MAX_FILE_BYTES {
        return Err(io::Error::other("Mutation exceeds the 8 MiB output budget"));
    }
    Ok(())
}

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

fn prepare_directory_sync(parent: &Dir) -> io::Result<impl FnOnce() -> io::Result<()>> {
    #[cfg(unix)]
    {
        // A capability directory may be backed by O_PATH. Open a syncable
        // handle relative to that same parent before making any change.
        let directory = parent.open(".")?;
        Ok(move || {
            #[cfg(test)]
            if FAIL_DIRECTORY_SYNC.with(|failure| failure.replace(false)) {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            directory.sync_all()
        })
    }
    #[cfg(not(unix))]
    {
        let _ = parent;
        Ok(|| Ok(()))
    }
}

#[cfg(all(test, unix))]
thread_local! {
    static FAIL_DIRECTORY_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Change {
    pub(super) fn path(&self) -> &Path {
        &self.target.relative
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(super) fn original_file(&self) -> Option<(bool, Option<Digest>)> {
        (!self.directory && self.link.is_none())
            .then_some((self.target.before.is_some(), self.target.digest))
    }

    fn apply(
        &self,
        root: &Root,
        cancel: &CancellationToken,
        created_parent: Option<&Metadata>,
    ) -> Result<Option<Metadata>, PublicationError> {
        let target = &self.target;
        let name = target.name()?;
        let parent_path = target.parent_path()?;
        check_cancel(cancel)?;
        let parent = confined::directory(&root.directory, parent_path)?;
        root.verify_location(parent_path, confined::location(&parent)?)?;
        let expected_parent = target
            .parent
            .as_ref()
            .or(created_parent)
            .ok_or_else(denied)?;
        target.check_parent(&parent, expected_parent)?;
        let sync_parent = prepare_directory_sync(&parent)?;
        if self.directory {
            check_cancel(cancel)?;
            root.verify_location(parent_path, confined::location(&parent)?)?;
            let result = if target.remove_directory {
                // Refuse to remove any children not explicitly published as file deletions.
                parent.remove_dir(name)
            } else {
                parent.create_dir(name)
            };
            sync_parent().map_err(|reason| PublicationError::DirectorySync {
                reason,
                applied: result.is_ok(),
            })?;
            result?;
            if target.remove_directory {
                return Ok(None);
            }
            return (|| {
                let child = confined::directory(&parent, name)?;
                root.verify_location(&target.relative, confined::location(&child)?)?;
                child.dir_metadata().map(Some)
            })()
            .map_err(|reason| PublicationError::AfterCommit {
                reason,
                stage: "directory verification failed after creation",
            });
        }
        #[cfg(any(
            all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ),
            all(target_os = "macos", target_arch = "aarch64")
        ))]
        if let Some(link) = &self.link {
            let (resolved, is_dir) =
                confined::resolve_links(root, link, None, |path| path == link)?;
            if &resolved != link {
                return Err(denied().into());
            }
            let actual = if is_dir {
                confined::location(&confined::directory(&root.directory, link)?)?
            } else {
                confined::location(&confined::file(&root.directory, link)?)?
            };
            root.verify_location(link, actual)?;
            root.verify_location(parent_path, confined::location(&parent)?)?;
            check_cancel(cancel)?;
            parent.symlink_contents(confined::relative_link(&target.relative, link), name)?;
            return sync_parent().map(|()| None).map_err(|reason| {
                PublicationError::DirectorySync {
                    reason,
                    applied: true,
                }
            });
        }
        let Some(content) = &self.content else {
            root.verify_location(parent_path, confined::location(&parent)?)?;
            // Revalidation can hash the target; honour a Stop that arrived meanwhile.
            check_cancel(cancel)?;
            parent.remove_file(name)?;
            if let Some(update) = &self.read_update {
                update
                    .versions
                    .update(root.absolute(&target.relative), Version::Absent);
            }
            return sync_parent().map(|()| None).map_err(|reason| {
                PublicationError::DirectorySync {
                    reason,
                    applied: true,
                }
            });
        };
        let mut options = OpenOptions::new();
        options
            .write(true)
            .create_new(true)
            .follow(FollowSymlinks::No);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let (temp, mut file) = loop {
            let seq = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
            let temp = format!(".argentic-write-{}-{seq}", std::process::id());
            root.verify_location(parent_path, confined::location(&parent)?)?;
            match parent.open_with(&temp, &options) {
                Ok(file) => break (temp, file),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => check_cancel(cancel)?,
                Err(error) => return Err(error.into()),
            }
        };
        let result: io::Result<_> = (|| {
            let temp_path = parent_path.join(&temp);
            root.verify_location(&temp_path, confined::location(&file)?)?;
            file.write_all(content)?;
            if let Some(mode) = &self.mode {
                let mode = mode.clone();
                #[cfg(unix)]
                let mode = {
                    use cap_std::fs::PermissionsExt;
                    cap_std::fs::Permissions::from_mode(mode.mode() & 0o777)
                };
                file.set_permissions(mode)?;
            }
            file.sync_all()?;
            let prepared = if self
                .read_update
                .as_ref()
                .is_some_and(|update| !update.stale())
            {
                #[cfg(windows)]
                {
                    use cap_fs_ext::Reopen;
                    use cap_std::fs::OpenOptionsExt;
                    use windows_sys::Win32::Storage::FileSystem::FILE_READ_ATTRIBUTES;

                    // Closing the writer can finalize mtime. Retain only a metadata
                    // handle to the same temporary file before sampling its version.
                    file = file.reopen(OpenOptions::new().access_mode(FILE_READ_ATTRIBUTES))?;
                }
                Some(file.metadata()?)
            } else {
                None
            };
            target.check_parent(&parent, expected_parent)?;
            check_cancel(cancel)?;
            root.verify_location(&temp_path, confined::location(&file)?)?;
            root.verify_location(parent_path, confined::location(&parent)?)?;
            if target.before.is_none() {
                parent.hard_link(&temp, &parent, name)?;
            } else {
                parent.rename(&temp, &parent, name)?;
            }
            Ok(prepared.map(|before| (before, file)))
        })();
        let cleanup = parent.remove_file(&temp);
        if let (Some(update), Ok(published)) = (&self.read_update, &result) {
            // Both rename and removing the temporary hard link can change ctime.
            // Only trust the published handle, never reopen a possibly replaced path.
            let version = published
                .as_ref()
                .and_then(|(before, file)| {
                    file.metadata()
                        .ok()
                        .filter(|after| same_data_version(before, after).unwrap_or(false))
                })
                .map_or(Version::Stale, |metadata| update.published(metadata));
            update
                .versions
                .update(root.absolute(&target.relative), version);
        }
        sync_parent().map_err(|reason| PublicationError::DirectorySync {
            reason,
            applied: result.is_ok(),
        })?;
        result?;
        if cleanup
            .as_ref()
            .is_err_and(|error| error.kind() != io::ErrorKind::NotFound)
        {
            cleanup.map_err(|reason| PublicationError::AfterCommit {
                reason,
                stage: "temporary file cleanup failed after publication",
            })?;
        }
        Ok(None)
    }
}

#[cfg(all(test, unix))]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use cap_std::ambient_authority;

    #[tokio::test]
    async fn directory_sync_failure_keeps_publication_intent_open() {
        #[derive(Default)]
        struct Journal {
            begun: std::sync::atomic::AtomicBool,
            settled: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl PublicationJournal for Journal {
            async fn begin(&self, planned_changes: usize) -> Result<(), String> {
                assert_eq!(planned_changes, 2);
                self.begun.store(true, Ordering::Relaxed);
                Ok(())
            }

            async fn settle(&self, _: Option<PublicationSummary>) -> Result<(), String> {
                self.settled.store(true, Ordering::Relaxed);
                Ok(())
            }
        }

        tokio::task::spawn_blocking(|| {
            for (original, replacement) in [
                (None, Some("new")),
                (Some("old"), Some("new")),
                (Some("old"), None),
            ] {
                let tmp = tempfile::tempdir().unwrap();
                let path = tmp.path().canonicalize().unwrap();
                let root = Root {
                    directory: Dir::open_ambient_dir(&path, ambient_authority()).unwrap(),
                    path,
                };
                let target = root.path.join("target.txt");
                if let Some(original) = original {
                    std::fs::write(&target, original).unwrap();
                }
                let changes = [
                    Target::open(&root, "target.txt".into())
                        .unwrap()
                        .change(replacement.map(str::to_owned)),
                    Target::open(&root, "later.txt".into())
                        .unwrap()
                        .change(Some("later".into())),
                ];
                let journal = Journal::default();
                let mut output = super::super::ToolOutput::for_work(None);
                assert!(!output.observe_publication(true));
                FAIL_DIRECTORY_SYNC.set(true);
                let error = publish(
                    changes.iter().map(|change| (0, &root, change)),
                    &CancellationToken::new(),
                    &output,
                    Some(&journal),
                    |failure| failure.detail,
                )
                .unwrap_err();
                assert!(error.contains("Applied 1 of 2 file changes"));
                assert!(output.observe_publication(false));
                assert!(!output.observe_publication(false));
                assert!(error.contains("publication durability is unconfirmed"));
                assert!(journal.begun.load(Ordering::Relaxed));
                assert!(!journal.settled.load(Ordering::Relaxed));
                assert_eq!(
                    std::fs::read_to_string(&target).ok().as_deref(),
                    replacement
                );
                assert!(!root.path.join("later.txt").exists());
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn interrupted_publication_reports_committed_paths_and_preserves_external_changes() {
        for stop in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let path = tmp.path().canonicalize().unwrap();
            let root = Root {
                directory: Dir::open_ambient_dir(&path, ambient_authority()).unwrap(),
                path,
            };
            std::fs::write(root.path.join("second.txt"), "original").unwrap();
            let changes = ["first.txt", "second.txt", "third.txt"].map(|path| {
                Target::open(&root, path.into())
                    .unwrap()
                    .change(Some("published".into()))
            });
            let cancel = CancellationToken::new();
            let pending = changes.iter().enumerate().map(|(index, change)| {
                if index == 1 {
                    if stop {
                        cancel.cancel();
                    } else {
                        std::fs::write(root.path.join("second.txt"), "external edit").unwrap();
                    }
                }
                (3, &root, change)
            });
            let output = super::super::ToolOutput::for_work(None);
            let error = publish_changes(pending, &cancel, None)
                .map_err(|error| output.publication_error("patch", error))
                .unwrap_err();
            assert!(error.contains("Applied 1 of 3 file changes"));
            assert!(error.contains("root 3 path \"second.txt\""));
            assert!(error.ends_with(r#"[[3,"first.txt"]]"#));
            let reports = output
                .publication_report_store()
                .unwrap()
                .snapshot()
                .reports;
            assert_eq!(reports[0].call_id, "patch");
            assert_eq!(reports[0].detail, error);
            assert!(error.contains(if stop {
                "Tool cancelled"
            } else {
                "changed concurrently"
            }));
            assert_eq!(
                std::fs::read_to_string(root.path.join("first.txt")).unwrap(),
                "published"
            );
            assert_eq!(
                std::fs::read_to_string(root.path.join("second.txt")).unwrap(),
                if stop { "original" } else { "external edit" }
            );
            assert!(!root.path.join("third.txt").exists());
        }
    }

    #[test]
    fn refuses_publication_when_a_parent_is_renamed_away() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().canonicalize().unwrap().join("workspace");
        std::fs::create_dir_all(path.join("parent")).unwrap();
        std::fs::write(path.join("parent/file"), "old").unwrap();
        let root = Root {
            directory: Dir::open_ambient_dir(&path, ambient_authority()).unwrap(),
            path,
        };
        let target = Target::open(&root, "parent/file".into()).unwrap();
        let moved = tmp.path().join("moved");
        std::fs::rename(root.path.join("parent"), &moved).unwrap();
        std::fs::create_dir(root.path.join("parent")).unwrap();
        let change = target.change(Some("new".into()));
        assert!(change
            .apply(&root, &CancellationToken::new(), None)
            .is_err());
        assert_eq!(std::fs::read_to_string(moved.join("file")).unwrap(), "old");
        assert!(!root.path.join("parent/file").exists());
    }
}
