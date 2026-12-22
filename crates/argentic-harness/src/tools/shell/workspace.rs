//! Give Bash fresh inodes. Inode aliases on a live read-write bind mount can
//! mutate or disclose files outside the authorized workspace.
use super::super::{
    check_cancel, confined, denied,
    ignore::{IgnoreFiles, MatchBudget},
    mutation::{Change, Directories, Target},
    private_project_path, relative_path, Root, MAX_DEPTH,
};
use super::ignore::Excludes;
use crate::{
    config::ShellSettings,
    policy::{Action, Effect},
};
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt, OsMetadataExt};
use cap_std::{
    ambient_authority,
    fs::{Dir, File, Metadata, OpenOptions, OpenOptionsExt, PermissionsExt as _},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, Read, Write},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use std::{
    ffi::{CString, OsStr},
    os::{fd::AsRawFd, unix::ffi::OsStrExt},
};

#[cfg(target_os = "linux")]
use std::os::fd::FromRawFd;

use ring::digest::{digest, Digest, SHA256};

type CopyJob = (PathBuf, File, Metadata, Metadata);
type Original = BTreeMap<PathBuf, StagedFile>;

pub(super) struct StagedFile {
    target: Target,
    pub hash: Digest,
    pub mode: u32,
    pub len: u64,
}

#[derive(Default)]
pub(super) struct Notices {
    pub(super) excluded_reads: BTreeMap<PathBuf, &'static str>,
    items: Vec<String>,
    ignore: Option<String>,
    staging_cutoff: Option<&'static str>,
    unlisted: usize,
    discarded: usize,
    removed_directories: usize,
    discarded_examples: BTreeMap<PathBuf, &'static str>,
}

impl Notices {
    fn add(&mut self, path: &Path, reason: &str) {
        if self.items.len() < 128 {
            self.items.push(format!("{path:?}: {reason}"));
        } else {
            self.unlisted += 1;
        }
    }

    fn discard(&mut self, path: &Path, reason: &'static str) {
        self.discarded += 1;
        self.discarded_examples.insert(path.to_owned(), reason);
        if self.discarded_examples.len() > 8 {
            self.discarded_examples.pop_last();
        }
    }

    pub(super) fn discarded(&self) -> usize {
        self.discarded
    }

    pub(super) fn write_to(&self, text: &mut String, root: usize) {
        use std::fmt::Write as _;
        if self.discarded != 0 {
            let _ = writeln!(
                text,
                "Shell workspace root {root}, {} discarded change path(s)",
                self.discarded
            );
            for (path, reason) in &self.discarded_examples {
                let _ = writeln!(text, "  {path:?}: {reason}");
            }
        }
        if self.removed_directories != 0 {
            let _ = writeln!(
                text,
                "Shell workspace root {root}, removed {} empty directories",
                self.removed_directories
            );
        }
        if let Some(ignore) = &self.ignore {
            let _ = writeln!(text, "Shell workspace root {root}, {ignore}");
        }
        if let Some(reason) = self.staging_cutoff {
            let _ = writeln!(
                text,
                "Shell workspace root {root}, staging stopped at {reason}. Remaining paths were omitted."
            );
        }
        for item in &self.items {
            let _ = writeln!(text, "Shell workspace root {root}, skipped {item}");
        }
        if self.unlisted != 0 {
            let _ = writeln!(
                text,
                "Shell workspace root {root}, {} further omissions",
                self.unlisted
            );
        }
    }
}

pub(super) struct Snapshot {
    staging: tempfile::TempDir,
    original: Original,
    links: BTreeMap<PathBuf, PathBuf>,
    directories: BTreeMap<PathBuf, Target>,
    incomplete_directories: BTreeSet<PathBuf>,
    pub(super) excludes: Excludes,
    pub(super) notices: Notices,
}

pub(super) struct Admission<'a> {
    pub staging_parent: Option<&'a Path>,
    pub recent_reads: &'a [&'a Path],
    pub writable: bool,
    pub hash_for_git: bool,
    pub limits: &'a ShellSettings,
    pub cancel: &'a CancellationToken,
}

impl Snapshot {
    pub(super) fn new(
        root: &Root,
        admission: Admission<'_>,
        mut ignore_files: IgnoreFiles<'_>,
    ) -> io::Result<Self> {
        let Admission {
            staging_parent,
            recent_reads,
            writable,
            hash_for_git,
            limits,
            cancel,
        } = admission;
        let staging_parent = match staging_parent {
            Some(parent) => parent.to_owned(),
            None => std::env::temp_dir(),
        }
        .canonicalize()?;
        if staging_parent.starts_with(&root.path) {
            return Err(io::Error::other(
                "Shell staging directory must be outside every admitted root",
            ));
        }
        let staging = tempfile::tempdir_in(staging_parent)?;
        let mut excludes = Excludes::new(&limits.excludes, limits.stage_entries)?;
        ignore_files.use_shell_limits(limits.stage_file_bytes);
        let mut notices = Notices::default();
        let mut directories = BTreeMap::new();
        let mut links = BTreeMap::new();
        let mut incomplete_directories = BTreeSet::new();
        let (original, cutoff) = std::thread::scope(|scope| {
            let workers = std::thread::available_parallelism()
                .map_or(1, usize::from)
                .min(4);
            let (send, jobs) = std::sync::mpsc::sync_channel::<CopyJob>(64);
            let jobs = std::sync::Arc::new(std::sync::Mutex::new(jobs));
            let tasks: Vec<_> = (0..workers)
                .map(|_| {
                    let jobs = jobs.clone();
                    let staging = staging.path();
                    scope.spawn(move || -> io::Result<Original> {
                        let mut original = BTreeMap::new();
                        let mut copy = FileCopy::default();
                        loop {
                            let job = jobs
                                .lock()
                                .map_err(|_| {
                                    io::Error::other("Shell staging queue is unavailable")
                                })?
                                .recv();
                            let Ok((path, mut file, opened, parent)) = job else {
                                return Ok(original);
                            };
                            check_cancel(cancel)?;
                            let mode = opened.permissions().mode() & 0o777;
                            let hash = copy.stage(
                                &mut file,
                                &opened,
                                &staging.join(&path),
                                mode,
                                writable || hash_for_git,
                            )?;
                            verify_file(root, &path, &file, &opened)?;
                            if let Some(hash) = hash {
                                let len = opened.len();
                                let target =
                                    Target::from_snapshot(path.clone(), parent, opened, hash);
                                original.insert(
                                    path,
                                    StagedFile {
                                        target,
                                        hash,
                                        mode,
                                        len,
                                    },
                                );
                            }
                        }
                    })
                })
                .collect();
            drop(jobs);
            let scanned = Walk {
                root,
                cancel,
                limits,
                ignore_files: Some(&mut ignore_files),
                absolute_alias: None,
            }
            .run(&mut excludes, |path, entry| match entry {
                Entry::Directory(parent, opened) => {
                    if writable {
                        directories.insert(
                            path.to_owned(),
                            Target::directory_from_snapshot(
                                path.to_owned(),
                                parent.clone(),
                                opened,
                            ),
                        );
                    }
                    fs::create_dir(staging.path().join(path))
                }
                Entry::File(file, opened, parent) => send
                    .send((path.to_owned(), file, opened, parent.clone()))
                    .map_err(|_| io::Error::other("Shell workspace copy workers stopped")),
                Entry::Link(target) => {
                    links.insert(path.to_owned(), target);
                    Ok(())
                }
                Entry::Excluded(reason, is_dir) => {
                    // A directory exclusion prunes the walk. Retain only
                    // previously requested names under that path.
                    for &read in recent_reads {
                        if read == path || (is_dir && read.starts_with(path)) {
                            notices.excluded_reads.insert(read.to_owned(), reason);
                        }
                    }
                    mark_incomplete(path, &mut incomplete_directories);
                    Ok(())
                }
                Entry::Hidden => {
                    mark_incomplete(path, &mut incomplete_directories);
                    Ok(())
                }
                Entry::Skipped(reason) => {
                    mark_incomplete(path, &mut incomplete_directories);
                    notices.add(path, reason);
                    Ok(())
                }
            });
            drop(send);
            let mut original = BTreeMap::new();
            for task in tasks {
                original.append(
                    &mut task
                        .join()
                        .map_err(|_| io::Error::other("Shell workspace copy worker failed"))??,
                );
            }
            Ok::<_, io::Error>((original, scanned?))
        })?;
        if ignore_files.skipped.count != 0 {
            let detail = format!(
                "incomplete ignore rules for {} ({} rule file(s) skipped)",
                ignore_files.skipped.examples(),
                ignore_files.skipped.count,
            );
            if writable {
                return Err(io::Error::other(format!(
                    "Shell workspace staging: {detail}. Command was not run."
                )));
            }
            notices.ignore = Some(detail);
        }
        if let Some(reason) = cutoff {
            if writable {
                return Err(io::Error::other(format!(
                    "Shell workspace staging stopped at {reason} after staging {} file(s). Command was not run.",
                    original.len()
                )));
            }
            notices.staging_cutoff = Some(reason);
        }
        // A readable target can still be absent from the staged view due to
        // exclusions or staging limits. Materialize links after the file copies.
        let mut staged_links = BTreeMap::new();
        for (path, target) in links {
            check_cancel(cancel)?;
            if !staging.path().join(&target).exists() {
                mark_incomplete(&path, &mut incomplete_directories);
                continue;
            }
            std::os::unix::fs::symlink(
                confined::relative_link(&path, &target),
                staging.path().join(&path),
            )?;
            staged_links.insert(path, target);
        }
        Ok(Self {
            staging,
            original,
            links: staged_links,
            directories,
            incomplete_directories,
            excludes,
            notices,
        })
    }

    pub(super) fn path(&self) -> &Path {
        self.staging.path()
    }

    #[cfg(target_os = "linux")]
    pub(super) fn files(&self) -> &BTreeMap<PathBuf, StagedFile> {
        &self.original
    }

    pub(super) fn close(self) -> io::Result<()> {
        remove_temp_dir(self.staging)
    }

    pub(super) fn changes(
        &mut self,
        root: &Root,
        limits: &ShellSettings,
        cancel: &CancellationToken,
        absolute_alias: Option<&Path>,
        effect: impl Fn(&Path, Action) -> Effect,
    ) -> io::Result<Vec<Change>> {
        let write_effect =
            |path: &Path| effect(path, Action::Read).max(effect(path, Action::Write));
        let path = self.staging.path().canonicalize()?;
        let staging = Root {
            directory: Dir::open_ambient_dir(&path, ambient_authority())?,
            path,
        };
        let mut changes = Vec::new();
        let mut new_links = BTreeMap::new();
        let mut directories = Directories::default();
        let mut skipped = BTreeSet::new();
        let mut present_directories = BTreeSet::new();
        let mut content = Vec::new();
        Walk {
            root: &staging,
            cancel,
            limits,
            ignore_files: None,
            absolute_alias,
        }
        .run(&mut self.excludes, |path, entry| {
            if path.to_str().is_some() && private_project_path(&root.path, &root.absolute(path)) {
                return Err(denied());
            }
            if path
                .ancestors()
                .skip(1)
                .any(|parent| skipped.contains(parent))
            {
                return Ok(());
            }
            if let Some(old) = self.links.remove(path) {
                if !matches!(&entry, Entry::Link(target) if target == &old) {
                    skipped.insert(path.to_owned());
                    self.notices
                        .discard(path, "changes to an existing symlink are unsupported");
                }
                return Ok(());
            }
            let (mut file, opened) = match entry {
                Entry::Directory(..) => {
                    let reason = if self.original.contains_key(path) {
                        Some("replacing a file with a directory is unsupported")
                    } else if self.directories.contains_key(path) {
                        present_directories.insert(path.to_owned());
                        None
                    } else {
                        if !publishable(path, write_effect(path), &mut skipped, &mut self.notices)?
                        {
                            return Ok(());
                        }
                        if directories.destination_is_occupied(root, path)? {
                            Some("destination already exists outside the staged view")
                        } else {
                            directories.add(root, path)?;
                            None
                        }
                    };
                    if let Some(reason) = reason {
                        skipped.insert(path.to_owned());
                        self.notices.discard(path, reason);
                    }
                    return Ok(());
                }
                Entry::Excluded(..) => {
                    skipped.insert(path.to_owned());
                    self.notices.discard(path, "excluded from publication");
                    return Ok(());
                }
                Entry::Skipped(reason) => {
                    skipped.insert(path.to_owned());
                    self.notices.discard(path, reason);
                    return Ok(());
                }
                Entry::Hidden => return Ok(()),
                Entry::Link(target) => {
                    if self.original.contains_key(path) || self.directories.contains_key(path) {
                        skipped.insert(path.to_owned());
                        self.notices.discard(
                            path,
                            "replacing an existing entry with a symlink is unsupported",
                        );
                    } else {
                        new_links.insert(path.to_owned(), target);
                    }
                    return Ok(());
                }
                Entry::File(file, opened, _) => (file, opened),
            };
            if self.directories.contains_key(path) {
                skipped.insert(path.to_owned());
                self.notices
                    .discard(path, "replacing a directory with a file is unsupported");
                return Ok(());
            }
            let mode = opened.permissions().mode() & 0o777;
            read_content(&mut file, opened.len(), &mut content)?;
            verify_file(&staging, path, &file, &opened)?;
            let original = self.original.remove(path);
            if original.as_ref().is_some_and(|old| {
                old.mode == mode
                    && old.len == opened.len()
                    && old.hash.as_ref() == digest(&SHA256, &content).as_ref()
            }) {
                return Ok(());
            }
            if !publishable(path, write_effect(path), &mut skipped, &mut self.notices)? {
                return Ok(());
            }
            let target = match original {
                Some(old) => {
                    old.target.revalidate(root)?;
                    old.target
                }
                None => {
                    if directories.destination_is_occupied(root, path)? {
                        skipped.insert(path.to_owned());
                        self.notices
                            .discard(path, "destination already exists outside the staged view");
                        return Ok(());
                    }
                    let target = directories.target(root, path.to_owned())?;
                    target.require_absent()?;
                    target
                }
            };
            let mut change = target.bytes(Some(std::mem::take(&mut content)));
            change.mode = Some(cap_std::fs::Permissions::from_std(
                fs::Permissions::from_mode(mode),
            ));
            changes.push(change);
            Ok(())
        })?;
        for (path, old) in std::mem::take(&mut self.original) {
            if path.ancestors().any(|parent| skipped.contains(parent)) {
                continue;
            }
            if !publishable(&path, write_effect(&path), &mut skipped, &mut self.notices)? {
                continue;
            }
            old.target.revalidate(root)?;
            changes.push(old.target.bytes(None));
        }
        for path in std::mem::take(&mut self.links).into_keys() {
            skipped.insert(path.clone());
            self.notices
                .discard(&path, "removing an existing symlink is unsupported");
        }
        let mut links = Vec::new();
        for (path, target) in new_links {
            let access = write_effect(&path).max(effect(&target, Action::Read));
            if access == Effect::Deny {
                skipped.insert(path.clone());
                self.notices
                    .discard(&path, "symlink path or target is restricted");
                continue;
            }
            if !publishable(&path, access, &mut skipped, &mut self.notices)? {
                continue;
            }
            if target.ancestors().any(|parent| skipped.contains(parent))
                || directories.destination_is_occupied(root, &path)?
            {
                skipped.insert(path.clone());
                self.notices.discard(
                    &path,
                    "symlink destination is occupied or its target was skipped",
                );
                continue;
            }
            let destination = directories.target(root, path)?;
            destination.require_absent()?;
            links.push(destination.symlink(target));
        }
        for path in &skipped {
            mark_incomplete(path, &mut self.incomplete_directories);
        }
        // Reverse path order visits children before their parents.
        for (path, target) in std::mem::take(&mut self.directories).into_iter().rev() {
            if present_directories.contains(&path) || skipped.contains(&path) {
                continue;
            }
            if self.incomplete_directories.contains(&path)
                || path
                    .ancestors()
                    .skip(1)
                    .any(|parent| skipped.contains(parent))
            {
                mark_incomplete(&path, &mut self.incomplete_directories);
                self.notices
                    .discard(&path, "directory may still contain unstaged entries");
                continue;
            }
            if !publishable(&path, write_effect(&path), &mut skipped, &mut self.notices)? {
                mark_incomplete(&path, &mut self.incomplete_directories);
                continue;
            }
            target.revalidate(root)?;
            changes.push(target.remove_directory());
            self.notices.removed_directories += 1;
        }
        Ok(directories.changes().chain(changes).chain(links).collect())
    }
}

fn publishable(
    path: &Path,
    effect: Effect,
    skipped: &mut BTreeSet<PathBuf>,
    notices: &mut Notices,
) -> io::Result<bool> {
    match effect {
        Effect::Allow => Ok(true),
        Effect::Ask => {
            skipped.insert(path.to_owned());
            notices.discard(path, "requires approval under the file policy");
            Ok(false)
        }
        Effect::Deny => Err(denied()),
    }
}

fn mark_incomplete(path: &Path, incomplete: &mut BTreeSet<PathBuf>) {
    incomplete.extend(
        path.ancestors()
            .skip(1)
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(Path::to_owned),
    );
}

/// The shell has joined. Repair only directories inside this staging tree,
/// then remove and verify it through its parent handle.
pub(super) fn remove_temp_dir(staging: tempfile::TempDir) -> io::Result<()> {
    let path = staging.keep();
    let parent = Dir::open_ambient_dir(path.parent().ok_or_else(changed)?, ambient_authority())?;
    let name = path.file_name().ok_or_else(changed)?;
    let root = removable_directory(&parent, name)?;
    let mut stack = vec![(root.entries()?, root)];
    while let Some((entries, dir)) = stack.last_mut() {
        let Some(entry) = entries.next() else {
            stack.pop();
            continue;
        };
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            let child = removable_directory(dir, &entry.file_name())?;
            stack.push((child.entries()?, child));
        }
    }
    parent.remove_dir_all(name)?;
    match parent.symlink_metadata(name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
        Ok(_) => Err(io::Error::other(
            "Temporary directory still exists after removal",
        )),
    }
}

pub(super) fn memory_filesystem(path: &Path) -> io::Result<bool> {
    let path = CString::new(path.as_os_str().as_bytes())?;
    let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: path is NUL-terminated and statfs initializes stat on success.
    if unsafe { libc::statfs(path.as_ptr(), stat.as_mut_ptr()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    let stat = unsafe { stat.assume_init() };
    #[cfg(target_os = "linux")]
    {
        const RAMFS_MAGIC: libc::c_long = 0x8584_58f6;
        Ok(matches!(stat.f_type, libc::TMPFS_MAGIC | RAMFS_MAGIC))
    }
    #[cfg(target_os = "macos")]
    {
        // SAFETY: statfs returns a NUL-terminated filesystem type name.
        let kind = unsafe { std::ffi::CStr::from_ptr(stat.f_fstypename.as_ptr()) };
        Ok(matches!(kind.to_bytes(), b"tmpfs" | b"ramfs"))
    }
}

fn removable_directory(parent: &Dir, name: &OsStr) -> io::Result<Dir> {
    let metadata = parent.symlink_metadata(name)?;
    if !metadata.is_dir() {
        return Err(changed());
    }
    if metadata.permissions().mode() & 0o700 != 0o700 {
        let name = CString::new(name.as_bytes())?;
        restore_directory_access(parent, &name)?;
    }
    parent.open_dir_nofollow(name)
}

#[cfg(target_os = "linux")]
fn restore_directory_access(parent: &Dir, name: &std::ffi::CStr) -> io::Result<()> {
    // O_PATH opens even a mode-000 directory. The kernel's procfs entry
    // identifies that inode for chmod without resolving the staging name again.
    // SAFETY: name is NUL-terminated and parent remains open.
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_PATH | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a fresh descriptor.
    let dir = unsafe { fs::File::from_raw_fd(fd) };
    fs::set_permissions(
        format!("/proc/self/fd/{}", dir.as_raw_fd()),
        fs::Permissions::from_mode(0o700),
    )
}

#[cfg(target_os = "macos")]
fn restore_directory_access(parent: &Dir, name: &std::ffi::CStr) -> io::Result<()> {
    // SAFETY: name is a single NUL-terminated component, and parent remains open.
    let result = unsafe {
        libc::fchmodat(
            parent.as_raw_fd(),
            name.as_ptr(),
            0o700,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[derive(Default)]
struct FileCopy {
    content: Vec<u8>,
    #[cfg(target_os = "linux")]
    unsupported_devices: std::collections::HashSet<u64>,
}

impl FileCopy {
    fn stage(
        &mut self,
        source: &mut File,
        metadata: &Metadata,
        destination: &Path,
        mode: u32,
        hash_content: bool,
    ) -> io::Result<Option<Digest>> {
        let mut dest = fs::OpenOptions::new()
            .read(hash_content)
            .write(true)
            .create_new(true)
            .open(destination)?;
        #[cfg(target_os = "linux")]
        if !self.unsupported_devices.contains(&metadata.dev()) {
            // Clone only the data into a fresh inode. Source ACLs and xattrs
            // remain on the original, and a write can never mutate its blocks.
            if unsafe { libc::ioctl(dest.as_raw_fd(), libc::FICLONE, source.as_raw_fd()) } == 0 {
                if dest.metadata()?.len() != metadata.len() {
                    return Err(changed());
                }
                let hash = if hash_content {
                    read_content(&mut dest, metadata.len(), &mut self.content)?;
                    Some(digest(&SHA256, &self.content))
                } else {
                    None
                };
                dest.set_permissions(fs::Permissions::from_mode(mode))?;
                dest.set_modified(metadata.modified()?.into_std())?;
                return Ok(hash);
            }
            let error = io::Error::last_os_error();
            if !matches!(
                error.raw_os_error(),
                Some(libc::EXDEV | libc::EOPNOTSUPP | libc::ENOTTY | libc::EINVAL | libc::ENOSYS)
            ) {
                return Err(error);
            }
            self.unsupported_devices.insert(metadata.dev());
        }
        let hash = if hash_content {
            read_content(source, metadata.len(), &mut self.content)?;
            dest.write_all(&self.content)?;
            Some(digest(&SHA256, &self.content))
        } else {
            // std can use in-kernel file copies on Linux. Bound the copy even
            // if another process grows the source after the initial stat.
            let source = source.try_clone()?.into_std();
            if io::copy(&mut source.take(metadata.len() + 1), &mut dest)? != metadata.len() {
                return Err(changed());
            }
            None
        };
        dest.set_permissions(fs::Permissions::from_mode(mode))?;
        dest.set_modified(metadata.modified()?.into_std())?;
        Ok(hash)
    }
}

fn read_content(file: &mut impl Read, len: u64, content: &mut Vec<u8>) -> io::Result<()> {
    content.clear();
    content.reserve(len as usize);
    file.take(len + 1).read_to_end(content)?;
    if content.len() as u64 != len {
        return Err(changed());
    }
    Ok(())
}

fn changed() -> io::Error {
    io::Error::other("Shell workspace changed during snapshot")
}

pub(super) fn verify_file(
    root: &Root,
    path: &Path,
    file: &File,
    opened: &Metadata,
) -> io::Result<()> {
    root.verify_location(path, confined::location(file)?)?;
    let current = file.metadata()?;
    if current.nlink() != 1
        || current.len() != opened.len()
        || current.modified()? != opened.modified()?
        || current.ctime() != opened.ctime()
        || current.ctime_nsec() != opened.ctime_nsec()
    {
        return Err(changed());
    }
    Ok(())
}

#[derive(Default)]
struct Usage {
    entries: usize,
    bytes: u64,
}

impl Usage {
    fn entry(&mut self, limit: usize, depth: usize, context: &str) -> io::Result<()> {
        self.entries += 1;
        if self.entries > limit || depth > MAX_DEPTH {
            return Err(io::Error::other(format!(
                "Shell workspace entry or depth budget exceeded{context} ({} entries, limit {limit}, depth {depth}, limit {MAX_DEPTH})",
                self.entries
            )));
        }
        Ok(())
    }

    fn bytes(&mut self, size: u64, limit: u64, context: &str) -> io::Result<()> {
        self.bytes = self.bytes.saturating_add(size);
        if self.bytes > limit {
            return Err(io::Error::other(format!(
                "Shell workspace byte budget exceeded{context} ({} bytes, limit {limit})",
                self.bytes
            )));
        }
        Ok(())
    }
}

#[derive(Default)]
struct BudgetUsage {
    paths: [Usage; 3],
    matches: MatchBudget,
}

const UNCLASSIFIED: usize = 3;

/// Sample linked entries through directory handles without following symlinks.
/// Generated exclusions have their own budget, independent of publishable data.
pub(super) struct Budget<'a> {
    root: Dir,
    excludes: Option<&'a Excludes>,
    entries: usize,
    workspace_bytes: u64,
    scratch_bytes: u64,
    seed_objects: Option<(usize, u64)>,
}

impl<'a> Budget<'a> {
    pub(super) fn open(
        path: &Path,
        excludes: Option<&'a Excludes>,
        limits: &ShellSettings,
        bytes: u64,
    ) -> io::Result<Self> {
        Ok(Self {
            root: Dir::open_ambient_dir(path, ambient_authority())?,
            excludes,
            entries: limits.stage_entries,
            workspace_bytes: bytes,
            scratch_bytes: limits.scratch_bytes,
            seed_objects: None,
        })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn with_seed_objects(mut self, entries: usize, bytes: u64) -> Self {
        self.seed_objects = Some((entries, bytes));
        self
    }

    pub(super) fn check(
        &self,
        cancel: &CancellationToken,
        deadline: &impl Fn() -> Instant,
    ) -> io::Result<()> {
        let mut usage = BudgetUsage::default();
        if let Some((entries, bytes)) = self.seed_objects {
            usage.paths[0].entries = entries;
            usage.paths[0].bytes(bytes, self.workspace_bytes, " in the synthetic Git seed")?;
        }
        self.scan(
            &self.root,
            &mut PathBuf::new(),
            (0, 0),
            &mut usage,
            cancel,
            deadline,
        )
    }

    fn scan(
        &self,
        dir: &Dir,
        path: &mut PathBuf,
        location: (usize, usize),
        usage: &mut BudgetUsage,
        cancel: &CancellationToken,
        deadline: &impl Fn() -> Instant,
    ) -> io::Result<()> {
        let (depth, inherited) = location;
        for entry in dir.entries()? {
            check_cancel(cancel)?;
            if Instant::now() >= deadline() {
                return Err(io::Error::other("Shell command timed out"));
            }
            let name = entry?.file_name();
            let meta = match dir.symlink_metadata(&name) {
                Ok(meta) => meta,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            path.push(&name);
            let index = if inherited != 0 {
                inherited
            } else if let Some(rules) = self.excludes {
                if cfg!(target_os = "linux") && path.starts_with(".git") {
                    2
                } else {
                    match rules.matches(&mut usage.matches, path, meta.is_dir()) {
                        Ok(excluded) => usize::from(excluded),
                        Err(limit) => {
                            rules.sampling_limit.set(Some(limit.reason()));
                            UNCLASSIFIED
                        }
                    }
                }
            } else {
                0
            };
            let allocated = cap_std::fs::MetadataExt::blocks(&meta).saturating_mul(512);
            let logical = if meta.is_file() { meta.len() } else { 0 };
            // An unclassified path must fit both budgets. This preserves
            // their bounds without stopping merely because matching stopped.
            let buckets = if index == UNCLASSIFIED {
                0..2
            } else {
                index..index + 1
            };
            for bucket in buckets {
                let (entries, limit, context) = match bucket {
                    1 => (self.entries, self.scratch_bytes, " in excluded shell paths"),
                    #[cfg(target_os = "linux")]
                    2 => (
                        self.entries.saturating_add(1024),
                        self.workspace_bytes.min(super::git::MAX_BYTES),
                        " in shell Git metadata",
                    ),
                    _ => (self.entries, self.workspace_bytes, " during execution"),
                };
                usage.paths[bucket].entry(entries, depth, context)?;
                usage.paths[bucket].bytes(allocated.max(logical), limit, context)?;
            }
            if meta.is_dir() && !(self.seed_objects.is_some() && path == Path::new("objects")) {
                match dir.open_dir_nofollow(&name) {
                    Ok(child) => {
                        self.scan(&child, path, (depth + 1, index), usage, cancel, deadline)?
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            path.pop();
        }
        Ok(())
    }
}

enum Entry<'a> {
    Directory(&'a Metadata, Metadata),
    File(File, Metadata, &'a Metadata),
    Link(PathBuf),
    Skipped(&'static str),
    Excluded(&'static str, bool),
    Hidden,
}

struct Walk<'a, 'rules> {
    root: &'a Root,
    cancel: &'a CancellationToken,
    limits: &'a ShellSettings,
    ignore_files: Option<&'a mut IgnoreFiles<'rules>>,
    absolute_alias: Option<&'a Path>,
}

impl Walk<'_, '_> {
    fn oversized_file(&self, path: &Path, len: u64) -> io::Result<Entry<'_>> {
        let limit = self.limits.stage_file_bytes;
        if self.ignore_files.is_none() {
            return Err(io::Error::other(format!(
                "{path:?} exceeds the shell staging per-file limit ({len} bytes, limit {limit})"
            )));
        }
        Ok(Entry::Skipped(
            "file exceeds the shell staging per-file limit",
        ))
    }

    fn run(
        mut self,
        excludes: &mut Excludes,
        mut visit: impl FnMut(&Path, Entry<'_>) -> io::Result<()>,
    ) -> io::Result<Option<&'static str>> {
        let root = self.root;
        let mut usage = Usage::default();
        let directory = root.directory.try_clone()?;
        let metadata = directory.dir_metadata()?;
        let mut match_budget = if self.ignore_files.is_some() {
            MatchBudget::default()
        } else {
            // Publication collects the complete batch before changing the host.
            // The final storage sample bounds paths. Keep the time backstop.
            MatchBudget::without_work_limit()
        };
        if let Some(source) = &mut self.ignore_files {
            excludes.load(source, Path::new(""))?;
            if source.skipped.count != 0 {
                return Ok(Some("incomplete ignore rules"));
            }
        }
        let mut stack = vec![(PathBuf::new(), directory.entries()?, directory, metadata)];
        while !stack.is_empty() {
            let depth = stack.len() - 1;
            let Some((parent, iter, directory, parent_metadata)) = stack.last_mut() else {
                break;
            };
            check_cancel(self.cancel)?;
            root.verify_location(parent, confined::location(directory)?)?;
            let Some(entry) = iter.next() else {
                stack.pop();
                continue;
            };
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str().and_then(|name| relative_path(name).ok()) else {
                let path = parent.join(name);
                if self.ignore_files.is_some() {
                    visit(&path, Entry::Hidden)?;
                } else {
                    visit(&path, Entry::Skipped("unsupported filename"))?;
                }
                continue;
            };
            let path = parent.join(&name);
            if path.starts_with(".git") {
                continue;
            }
            if self.ignore_files.as_ref().is_some_and(|source| {
                private_project_path(&root.path, &root.path.join(&path)) || !source.can_read(&path)
            }) {
                visit(&path, Entry::Hidden)?;
                continue;
            }
            let kind = entry.file_type()?;
            match excludes.exclusion(&mut match_budget, &path, kind.is_dir()) {
                Ok(None) => {}
                Ok(Some(reason)) => {
                    visit(&path, Entry::Excluded(reason, kind.is_dir()))?;
                    continue;
                }
                Err(limit) => {
                    let reason = limit.reason();
                    if self.ignore_files.is_some() {
                        return Ok(Some(reason));
                    }
                    return Err(io::Error::other(format!(
                        "{reason} after checking {} included entries",
                        usage.entries
                    )));
                }
            }
            usage.entry(self.limits.stage_entries, depth, "")?;
            if kind.is_dir() {
                let child = confined::directory(directory, Path::new(&name))?;
                root.verify_location(&path, confined::location(&child)?)?;
                let metadata = child.dir_metadata()?;
                visit(&path, Entry::Directory(parent_metadata, metadata.clone()))?;
                if let Some(source) = &mut self.ignore_files {
                    excludes.load(source, &path)?;
                    if source.skipped.count != 0 {
                        return Ok(Some("incomplete ignore rules"));
                    }
                }
                stack.push((path, child.entries()?, child, metadata));
            } else if kind.is_file() {
                let meta = directory.symlink_metadata(&name)?;
                if !meta.is_file() || meta.nlink() != 1 {
                    visit(&path, Entry::Skipped("multiply linked or replaced file"))?;
                    continue;
                }
                if meta.len() > self.limits.stage_file_bytes {
                    visit(&path, self.oversized_file(&path, meta.len())?)?;
                    continue;
                }
                let mut options = OpenOptions::new();
                options
                    .read(true)
                    .follow(FollowSymlinks::No)
                    .custom_flags(libc::O_NONBLOCK);
                let file = directory.open_with(&name, &options)?;
                root.verify_location(&path, confined::location(&file)?)?;
                let opened = file.metadata()?;
                if !opened.is_file()
                    || opened.nlink() != 1
                    || opened.dev() != meta.dev()
                    || opened.ino() != meta.ino()
                {
                    return Err(denied());
                }
                if opened.len() > self.limits.stage_file_bytes {
                    visit(&path, self.oversized_file(&path, opened.len())?)?;
                    continue;
                }
                usage.bytes(opened.len(), self.limits.stage_bytes, "")?;
                visit(&path, Entry::File(file, opened, parent_metadata))?;
            } else if kind.is_symlink() {
                let mut restricted = false;
                let resolved =
                    confined::resolve_links(root, &path, self.absolute_alias, |target| {
                        let allowed = !private_project_path(&root.path, &root.absolute(target))
                            && self
                                .ignore_files
                                .as_ref()
                                .is_none_or(|source| source.can_read(target));
                        restricted |= !allowed;
                        allowed
                    });
                match resolved {
                    Ok((target, _)) => visit(&path, Entry::Link(target))?,
                    Err(_) if restricted => visit(&path, Entry::Hidden)?,
                    Err(_) => visit(&path, Entry::Skipped("symlink or special file"))?,
                }
            } else {
                visit(&path, Entry::Skipped("symlink or special file"))?;
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::{config::Settings, tools::mutation::publish_changes};

    #[cfg(target_os = "linux")]
    #[test]
    fn shell_snapshot_walk_bounds_open_sibling_directories() {
        const CHILD: &str = "ARGENTIC_TEST_SNAPSHOT_FD_LIMIT";
        if std::env::var_os(CHILD).is_none() {
            use std::os::unix::process::CommandExt;
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "tools::shell::workspace::tests::shell_snapshot_walk_bounds_open_sibling_directories",
                ])
                .env(CHILD, "1");
            // Limit only the child test process. Other tests can open files concurrently.
            unsafe {
                command.pre_exec(|| {
                    let limit = libc::rlimit {
                        rlim_cur: 64,
                        rlim_max: 64,
                    };
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &limit) == -1 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
            return;
        }

        let fixture = tempfile::tempdir().unwrap();
        let path = fixture.path().canonicalize().unwrap();
        for i in 0..128 {
            fs::create_dir(path.join(format!("child-{i}"))).unwrap();
        }
        let root = Root {
            directory: Dir::open_ambient_dir(&path, ambient_authority()).unwrap(),
            path,
        };
        let mut visited = 0;
        let limits = Settings::default().shell();
        Walk {
            root: &root,
            cancel: &CancellationToken::new(),
            limits: &limits,
            ignore_files: None,
            absolute_alias: None,
        }
        .run(
            &mut Excludes::new(&[], limits.stage_entries).unwrap(),
            |_, _| {
                visited += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(visited, 128);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn shell_staging_detects_tmpfs() -> io::Result<()> {
        if Path::new("/dev/shm").is_dir() {
            assert!(memory_filesystem(Path::new("/dev/shm"))?);
        }
        Ok(())
    }

    #[test]
    fn cleanup_leaves_a_symlink_target_untouched() -> io::Result<()> {
        let staging = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        let private = staging.path().join("private");
        fs::create_dir(&private)?;
        let path = staging.path().to_owned();
        std::os::unix::fs::symlink(outside.path(), private.join("link"))?;
        fs::set_permissions(private, fs::Permissions::from_mode(0o000))?;
        remove_temp_dir(staging)?;
        assert!(!path.exists());
        assert!(outside.path().is_dir());
        Ok(())
    }

    #[test]
    fn snapshot_keeps_authorized_links_and_filters_secret_targets() -> io::Result<()> {
        use crate::policy::{Effect, Policy, Preset, Rule};
        use crate::tools::Registry;
        use std::os::unix::fs::symlink;

        let fixture = tempfile::tempdir()?;
        let path = fixture.path().canonicalize()?.join("workspace");
        fs::create_dir_all(path.join("src"))?;
        fs::write(path.join("src/file"), "public")?;
        fs::write(path.join(".env"), "hidden")?;
        fs::write(path.join(".env.local"), "allowed by author")?;
        fs::write(path.join(".env.example"), "example")?;
        fs::write(path.join("fixture.key"), "hidden")?;
        fs::write(fixture.path().join("outside"), "outside")?;
        fs::write(path.join("hard"), "hardlinked")?;
        fs::hard_link(path.join("hard"), path.join("hard-alias"))?;
        for (target, link) in [
            ("../src/file", "src/nested-link"),
            ("src", "dir-link"),
            (".env", "secret-link"),
            ("hard", "hard-link"),
            ("../outside", "escape"),
            ("../missing", "dangling-escape"),
        ] {
            symlink(target, path.join(link))?;
        }
        symlink(path.join("src/file"), path.join("absolute"))?;
        let policy = Policy::compile_rules(
            &path,
            None,
            Some(Preset::Workspace),
            None,
            &[Rule {
                action: Action::Read,
                pattern: Some(".env.local".into()),
                effect: Effect::Allow,
            }],
        )
        .unwrap();
        let registry =
            Registry::new(std::slice::from_ref(&path), policy, serde_json::json!(true)).unwrap();
        let root = &registry.roots[0];
        let cancel = CancellationToken::new();
        let limits = Settings::default().shell();
        let mut snapshot = Snapshot::new(
            root,
            Admission {
                staging_parent: None,
                recent_reads: &[],
                writable: true,
                hash_for_git: false,
                limits: &limits,
                cancel: &cancel,
            },
            IgnoreFiles::new(&registry, root, &[], &cancel),
        )?;

        let stage = snapshot.path();
        for link in ["src/nested-link", "absolute", "dir-link"] {
            assert!(
                fs::symlink_metadata(stage.join(link))?.is_symlink(),
                "{link}"
            );
        }
        assert_eq!(fs::read_to_string(stage.join("dir-link/file"))?, "public");
        assert_eq!(fs::read_to_string(stage.join("absolute"))?, "public");
        assert_eq!(
            fs::read_to_string(stage.join(".env.local"))?,
            "allowed by author"
        );
        assert_eq!(fs::read_to_string(stage.join(".env.example"))?, "example");
        for name in [
            ".env",
            "fixture.key",
            "secret-link",
            "hard",
            "hard-link",
            "escape",
            "dangling-escape",
        ] {
            assert!(stage.join(name).symlink_metadata().is_err(), "{name}");
        }

        fs::write(stage.join("new"), "new file")?;
        symlink("/workspace/new", stage.join("new-link"))?;
        symlink("/workspace/src", stage.join("new-directory-link"))?;
        symlink("../missing", stage.join("new-escape"))?;
        symlink("src/file", stage.join("denied-link"))?;
        symlink(".env.local", stage.join("new-secret-link"))?;
        // Simulate live read revocation after staging.
        let changes = snapshot.changes(
            root,
            &limits,
            &cancel,
            Some(Path::new("/workspace")),
            |file, action| {
                if matches!(file.to_str(), Some("denied-link" | ".env.local")) {
                    Effect::Deny
                } else {
                    registry.path_effect(root, action, &root.absolute(file))
                }
            },
        )?;
        publish_changes(
            changes.iter().map(|change| (0, root, change)),
            &cancel,
            None,
        )
        .map_err(|error| io::Error::other(error.detail))?;
        assert_eq!(fs::read_link(path.join("new-link"))?, Path::new("new"));
        assert_eq!(fs::read_to_string(path.join("new-link"))?, "new file");
        assert_eq!(
            fs::read_to_string(path.join("new-directory-link/file"))?,
            "public"
        );
        assert_eq!(fs::read_link(path.join("absolute"))?, path.join("src/file"));
        for name in ["new-escape", "denied-link", "new-secret-link"] {
            assert!(path.join(name).symlink_metadata().is_err(), "{name}");
        }
        Ok(())
    }

    #[test]
    fn shell_ignore_work_cap_refuses_writable_snapshots() {
        let fixture = tempfile::tempdir().unwrap();
        let path = fixture.path().canonicalize().unwrap();
        let root = Root {
            directory: Dir::open_ambient_dir(&path, ambient_authority()).unwrap(),
            path,
        };
        let mut rules = "unused\n".repeat(32_768);
        rules.push_str("*.pem\n");
        fs::write(root.path.join(".gitignore"), rules).unwrap();
        fs::write(root.path.join("private.pem"), "private").unwrap();
        for i in 0..4_200 {
            fs::write(root.path.join(format!("file-{i}")), "").unwrap();
        }
        let cancel = CancellationToken::new();
        let limits = Settings::default().shell();
        let snapshot = |writable| {
            Snapshot::new(
                &root,
                Admission {
                    staging_parent: None,
                    recent_reads: &[],
                    writable,
                    hash_for_git: false,
                    limits: &limits,
                    cancel: &cancel,
                },
                IgnoreFiles::test_fixture(&root, &cancel),
            )
        };
        let error = snapshot(true).err().unwrap().to_string();
        assert!(
            error.contains("ignore rule matching work budget"),
            "{error}"
        );
        assert!(error.contains("Command was not run"), "{error}");

        let snapshot = snapshot(false).unwrap();
        assert_eq!(
            snapshot.notices.staging_cutoff,
            Some("ignore rule matching work budget")
        );
        assert!(!snapshot.path().join("private.pem").exists());
        assert!(fs::read_dir(snapshot.path()).unwrap().count() < 4_200);
    }

    #[test]
    fn publication_rejects_the_batch_at_the_matching_time_limit() {
        use crate::tools::ignore::TEST_MATCH_TIME;
        use std::time::Duration;

        let fixture = tempfile::tempdir().unwrap();
        let path = fixture.path().canonicalize().unwrap();
        let root = Root {
            directory: Dir::open_ambient_dir(&path, ambient_authority()).unwrap(),
            path,
        };
        let limits = Settings::default().shell();
        let cancel = CancellationToken::new();
        let mut snapshot = Snapshot::new(
            &root,
            Admission {
                staging_parent: None,
                recent_reads: &[],
                writable: true,
                hash_for_git: false,
                limits: &limits,
                cancel: &cancel,
            },
            IgnoreFiles::test_fixture(&root, &cancel),
        )
        .unwrap();
        for i in 0..3 {
            fs::write(snapshot.path().join(format!("new-{i}")), "").unwrap();
        }
        let previous = TEST_MATCH_TIME.replace(Some(Duration::from_secs(2)));
        let result = snapshot.changes(&root, &limits, &cancel, None, |_, _| Effect::Allow);
        TEST_MATCH_TIME.set(previous);
        let error = result.err().unwrap().to_string();
        assert!(error.contains("5-second ignore rule matching backstop"));
        assert!(
            error.contains("after checking 2 included entries"),
            "{error}"
        );
        assert_eq!(fs::read_dir(&root.path).unwrap().count(), 0);
    }

    #[test]
    fn publication_rejects_a_host_edit_with_restored_mtime() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap();
        let file = path.join("file");
        fs::write(&file, "old").unwrap();
        let mtime = fs::metadata(&file).unwrap().modified().unwrap();
        let root = Root {
            directory: Dir::open_ambient_dir(&path, ambient_authority()).unwrap(),
            path,
        };
        let cancel = CancellationToken::new();
        let limits = Settings::default().shell();
        let mut snapshot = Snapshot::new(
            &root,
            Admission {
                staging_parent: None,
                recent_reads: &[],
                writable: true,
                hash_for_git: false,
                limits: &limits,
                cancel: &cancel,
            },
            IgnoreFiles::test_fixture(&root, &cancel),
        )
        .unwrap();
        fs::write(snapshot.path().join("file"), "new").unwrap();
        let changes = snapshot
            .changes(&root, &limits, &cancel, None, |_, _| Effect::Allow)
            .unwrap();
        assert_eq!(changes.len(), 1);

        fs::write(&file, "ext").unwrap();
        fs::File::open(&file).unwrap().set_modified(mtime).unwrap();
        assert_eq!(fs::metadata(&file).unwrap().modified().unwrap(), mtime);
        assert!(publish_changes(std::iter::once((0, &root, &changes[0])), &cancel, None).is_err());
        assert_eq!(fs::read_to_string(&file).unwrap(), "ext");

        // Exercise the digest check independently of filesystem timestamp granularity.
        let target = Target::from_snapshot(
            "file".into(),
            root.directory.dir_metadata().unwrap(),
            root.directory.symlink_metadata("file").unwrap(),
            digest(&SHA256, b"old"),
        );
        assert!(publish_changes(
            std::iter::once((0, &root, &target.bytes(None))),
            &cancel,
            None
        )
        .is_err());
        assert_eq!(fs::read_to_string(&file).unwrap(), "ext");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn git_seed_tracks_only_current_snapshot_files() {
        let fixture = tempfile::tempdir().unwrap();
        let storage = tempfile::tempdir().unwrap();
        let path = fixture.path().canonicalize().unwrap();
        let root = Root {
            directory: Dir::open_ambient_dir(&path, ambient_authority()).unwrap(),
            path,
        };
        fs::write(root.path.join("same"), "retained").unwrap();
        fs::write(root.path.join("alias"), "retained").unwrap();
        fs::write(root.path.join("switch"), "old").unwrap();
        let limits = Settings::default().shell();
        let cancel = CancellationToken::new();
        let snapshot = |hash_for_git| {
            Snapshot::new(
                &root,
                Admission {
                    staging_parent: Some(storage.path()),
                    recent_reads: &[],
                    writable: false,
                    hash_for_git,
                    limits: &limits,
                    cancel: &cancel,
                },
                IgnoreFiles::test_fixture(&root, &cancel),
            )
            .unwrap()
        };
        let without_git = snapshot(false);
        assert!(without_git.files().is_empty());
        assert_eq!(
            fs::read_to_string(without_git.path().join("switch")).unwrap(),
            "old"
        );

        let object_files = |objects: &Path| -> BTreeSet<PathBuf> {
            fs::read_dir(objects)
                .unwrap()
                .flat_map(|bucket| {
                    let bucket = bucket.unwrap();
                    let mut files = fs::read_dir(bucket.path()).unwrap().peekable();
                    if bucket.file_name().len() == 2 {
                        assert!(files.peek().is_some(), "empty fanout: {:?}", bucket.path());
                    }
                    files
                })
                .map(|object| {
                    object
                        .unwrap()
                        .path()
                        .strip_prefix(objects)
                        .unwrap()
                        .to_owned()
                })
                .collect()
        };
        let mut baselines = super::super::git::Baselines::default();
        let first = baselines
            .prepare(
                0,
                &snapshot(true),
                &limits,
                &cancel,
                &crate::tools::WorkResources::new(&Settings::default()),
                None,
            )
            .unwrap();
        let old_objects = object_files(&first.objects);
        assert_eq!(old_objects.len(), 4);
        fs::remove_file(root.path.join("alias")).unwrap();
        fs::remove_file(root.path.join("switch")).unwrap();
        fs::create_dir(root.path.join("switch")).unwrap();
        let script = root.path.join("switch/script");
        fs::write(&script, "new").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        let next = snapshot(true);
        let updated = baselines
            .prepare(
                0,
                &next,
                &limits,
                &cancel,
                &crate::tools::WorkResources::new(&Settings::default()),
                None,
            )
            .unwrap();
        assert_eq!(
            updated.objects, first.objects,
            "retain the existing seed directory"
        );
        let objects = object_files(&updated.objects);
        assert_eq!(objects.len(), 5);
        assert_eq!(objects.intersection(&old_objects).count(), 1);
        let index = std::process::Command::new("/usr/bin/git")
            .current_dir(next.path())
            .args(["ls-files", "--stage"])
            .output()
            .unwrap();
        assert!(index.status.success());
        let index = String::from_utf8(index.stdout).unwrap();
        assert_eq!(index.lines().count(), 2);
        assert!(index
            .lines()
            .any(|entry| entry.starts_with("100755 ") && entry.ends_with("\tswitch/script")));

        fs::remove_dir_all(root.path.join("switch")).unwrap();
        fs::remove_file(root.path.join("same")).unwrap();
        let last = snapshot(true);
        let updated = baselines
            .prepare(
                0,
                &last,
                &limits,
                &cancel,
                &crate::tools::WorkResources::new(&Settings::default()),
                None,
            )
            .unwrap();
        assert_eq!(updated.objects, first.objects);
        assert_eq!(object_files(&updated.objects).len(), 2);
    }

    #[test]
    #[ignore = "explicit performance measurement"]
    fn shell_staging() {
        let fixture = tempfile::tempdir().unwrap();
        let count = std::env::var("ARGENTIC_BENCH_FILES").map_or(20_000, |n| n.parse().unwrap());
        let size = std::env::var("ARGENTIC_BENCH_FILE_SIZE").map_or(10_000, |n| n.parse().unwrap());
        let content = vec![b'x'; size];
        for i in 0..count {
            fs::write(fixture.path().join(format!("file-{i}")), &content).unwrap();
        }
        let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        for source in [fixture.path(), repository.as_path()] {
            let path = source.canonicalize().unwrap();
            let root = Root {
                directory: Dir::open_ambient_dir(&path, ambient_authority()).unwrap(),
                path,
            };
            let limits = Settings::default().shell();
            let cancel = CancellationToken::new();
            #[cfg(target_os = "linux")]
            let mut baselines = super::super::git::Baselines::default();
            let mut samples = Vec::new();
            for run in 0..4 {
                let start = Instant::now();
                let snapshot = Snapshot::new(
                    &root,
                    Admission {
                        staging_parent: None,
                        recent_reads: &[],
                        writable: true,
                        hash_for_git: cfg!(target_os = "linux"),
                        limits: &limits,
                        cancel: &cancel,
                    },
                    IgnoreFiles::test_fixture(&root, &cancel),
                )
                .unwrap();
                let staged = start.elapsed();
                #[cfg(target_os = "linux")]
                std::hint::black_box(
                    baselines
                        .prepare(
                            0,
                            &snapshot,
                            &limits,
                            &cancel,
                            &crate::tools::WorkResources::new(&Settings::default()),
                            None,
                        )
                        .unwrap(),
                );
                let total = start.elapsed();
                if run == 0 {
                    println!(
                        "shell staging {}: {staged:?} staging, {total:?} including cold Git",
                        root.path.display()
                    );
                } else {
                    samples.push(total);
                }
                std::hint::black_box(&snapshot);
            }
            samples.sort_unstable();
            let median = samples[1];
            println!(
                "shell staging {}: {median:?} median including warm Git",
                root.path.display()
            );
            // Hosted CI runners only report timings; controlled runners enforce them.
            if std::env::var_os("ARGENTIC_PERF_REPORT_ONLY").is_none() {
                assert!(median.as_secs() < 8, "shell staging exceeded 8 seconds");
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "explicit performance measurement"]
    fn shell_staging_git_delta() {
        let fixture = tempfile::tempdir().unwrap();
        let storage = tempfile::tempdir().unwrap();
        let count = std::env::var("ARGENTIC_BENCH_FILES").map_or(20_000, |n| n.parse().unwrap());
        for unique in [false, true] {
            for i in 0..count {
                let content = if unique {
                    format!("file {i}\n")
                } else {
                    "same file\n".into()
                };
                fs::write(fixture.path().join(format!("file-{i}")), content).unwrap();
            }
            let path = fixture.path().canonicalize().unwrap();
            let root = Root {
                directory: Dir::open_ambient_dir(&path, ambient_authority()).unwrap(),
                path,
            };
            let limits = Settings::default().shell();
            let cancel = CancellationToken::new();
            let mut baselines = super::super::git::Baselines::default();
            let mut samples = Vec::new();
            for run in 0..5 {
                if run > 1 {
                    fs::write(root.path.join("file-0"), format!("change {run}")).unwrap();
                }
                let start = Instant::now();
                let snapshot = Snapshot::new(
                    &root,
                    Admission {
                        staging_parent: Some(storage.path()),
                        recent_reads: &[],
                        writable: false,
                        hash_for_git: true,
                        limits: &limits,
                        cancel: &cancel,
                    },
                    IgnoreFiles::test_fixture(&root, &cancel),
                )
                .unwrap();
                let staged = start.elapsed();
                std::hint::black_box(
                    baselines
                        .prepare(
                            0,
                            &snapshot,
                            &limits,
                            &cancel,
                            &crate::tools::WorkResources::new(&Settings::default()),
                            None,
                        )
                        .unwrap(),
                );
                samples.push(start.elapsed() - staged);
            }
            samples[2..].sort_unstable();
            let kind = if unique { "unique" } else { "shared" };
            println!(
                "shell staging Git {count} files ({kind} blobs): {:?} cold, {:?} unchanged, {:?} median one changed file",
                samples[0], samples[1], samples[3]
            );
        }
    }
}
