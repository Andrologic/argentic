//! Build a disposable Git repository. The shell can only see projected versions
//! of admitted files, never the source repository, its refs, hooks or config.
mod checkout;

use super::{super::check_cancel, workspace::Snapshot};
use crate::{
    config::ShellSettings,
    tools::{mutation::Change, ResourceError, WorkResources},
};
use ring::digest::{Context, Digest, SHA256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs,
    io::{self, Read, Seek, Write},
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

const GIT: &str = "/usr/bin/git";
pub(super) const MAX_BYTES: u64 = 512 * 1024 * 1024;
const MAX_INDEX_BYTES: usize = 32 * 1024 * 1024;
const SETUP_TIMEOUT: Duration = Duration::from_secs(15);
type Fingerprint = [u8; 32];
type Files = BTreeMap<PathBuf, (Fingerprint, bool)>;
type Sources = HashMap<Fingerprint, (PathBuf, u64)>;

struct Layers {
    head: Files,
    index: Files,
    sources: Sources,
    // Keep privately extracted blobs alive only until hash-object finishes.
    checkout: Option<tempfile::TempDir>,
}

impl Layers {
    // Identify the three visible file sets, never refs or unfiltered hashes.
    fn version(&self, snapshot: &Snapshot) -> String {
        let mut hash = Context::new(&SHA256);
        let mut entry = |layer: u8, path: &Path, digest: &[u8], executable: bool| {
            hash.update(&[layer, u8::from(executable)]);
            hash.update(path.as_os_str().as_bytes());
            hash.update(&[0]);
            hash.update(digest);
        };
        for (layer, files) in [(0, &self.head), (1, &self.index)] {
            for (path, (digest, executable)) in files {
                entry(layer, path, digest, *executable);
            }
        }
        for (path, file) in snapshot.files() {
            entry(2, path, file.hash.as_ref(), file.mode & 0o100 != 0);
        }
        hex(&hash.finish().as_ref()[..6])
    }

    fn snapshot(snapshot: &Snapshot) -> Self {
        let mut sources = Sources::new();
        let head: Files = snapshot
            .files()
            .iter()
            .map(|(path, file)| {
                let mut hash = [0; 32];
                hash.copy_from_slice(file.hash.as_ref());
                sources
                    .entry(hash)
                    .or_insert_with(|| (path.clone(), file.len));
                (path.clone(), (hash, file.mode & 0o100 != 0))
            })
            .collect();
        Self {
            index: head.clone(),
            head,
            sources,
            checkout: None,
        }
    }

    fn check_budget(&self, limit: u64) -> io::Result<()> {
        let size = |files: &Files| {
            files
                .keys()
                .map(|path| path.as_os_str().len() + 144)
                .sum::<usize>()
        };
        let index = size(&self.head).max(size(&self.index));
        // Even a tiny loose object occupies filesystem blocks.
        let blobs = self
            .sources
            .values()
            .map(|(_, len)| len + 4096)
            .sum::<u64>();
        if index > MAX_INDEX_BYTES || blobs.saturating_add(index as u64) > limit {
            return Err(over_budget());
        }
        Ok(())
    }
}

pub(super) fn is_checkout(root: &cap_std::fs::Dir) -> bool {
    use cap_fs_ext::DirExt;

    let dot_git = Path::new(".git");
    root.symlink_metadata(dot_git).is_ok_and(|metadata| {
        // A linked worktree has a pointer file. Only inspect the entry type.
        metadata.is_file()
            || metadata.is_dir()
                && root.open_dir_nofollow(dot_git).is_ok_and(|directory| {
                    directory
                        .symlink_metadata("HEAD")
                        .is_ok_and(|head| head.is_file())
                })
    })
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(result, "{byte:02x}");
    }
    result
}

#[derive(Default)]
pub(in crate::tools) struct Baselines {
    seeds: BTreeMap<usize, Baseline>,
    checkout_ids: checkout::BlobIds,
    // Only the first successful publication at each path matters. Keep no bytes.
    prior: BTreeMap<(usize, PathBuf), (bool, Option<Digest>)>,
}

pub(in crate::tools) fn published<'a>(
    resources: &WorkResources,
    changes: impl Iterator<Item = (usize, &'a Change)>,
) {
    let Ok(mut baselines) = resources.shell_git_baselines.lock() else {
        return;
    };
    for (number, change) in changes {
        if baselines.prior.len() >= 1024 {
            break;
        }
        if let Some(before) = change.original_file() {
            baselines
                .prior
                .entry((number, change.path().to_owned()))
                .or_insert(before);
        }
    }
}

struct Baseline {
    dir: tempfile::TempDir,
    files: Files,
    index: Files,
    blobs: HashMap<Fingerprint, (String, u64)>,
    structural_objects: BTreeSet<String>,
    head: String,
    budget: (usize, u64),
}

pub(super) struct Prepared {
    pub objects: PathBuf,
    pub notice: String,
}

pub(super) struct Access<'a> {
    pub registry: &'a super::Registry,
    pub admission: &'a super::DispatchPolicy,
    pub output: &'a crate::tools::ToolOutput,
}

impl Baselines {
    pub(super) fn remove(&mut self, root: usize) {
        self.seeds.remove(&root);
    }

    fn notice(&self, root: usize, layers: &Layers, snapshot: &Snapshot) -> String {
        let version = layers.version(snapshot);
        if layers.checkout.is_none() {
            return format!("Git root {root}: checkout HEAD and index unavailable. Synthetic snapshot {version} of this call only. Do not infer prior changes from it.");
        }
        let mut notice = format!("Git root {root}: filtered checkout HEAD and index for allowed regular files (view {version}). History and IDs synthetic. Index writes stay local to this call.");
        let mut samples = Vec::new();
        for ((number, path), (existed, prior)) in &self.prior {
            if *number != root
                || (!snapshot.files().contains_key(path)
                    && !layers.index.contains_key(path)
                    && !layers.head.contains_key(path))
            {
                continue;
            }
            let note = match (existed, prior, layers.index.get(path)) {
                (true, Some(hash), Some((index, _))) if hash.as_ref() != index => {
                    " (already differed from current index)"
                }
                (true, _, None) => " (previously present, absent from current index)",
                (false, _, _) => " (created)",
                _ => "",
            };
            if samples.len() == 6 || path.as_os_str().len() > 160 {
                samples.push("…".to_string());
                break;
            }
            samples.push(format!("{path:?}{note}"));
        }
        if !samples.is_empty() {
            notice.push_str("\nPreviously published by this work (sample): ");
            notice.push_str(&samples.join(", "));
        }
        notice
    }

    pub(super) fn prepare(
        &mut self,
        root: usize,
        snapshot: &Snapshot,
        limits: &ShellSettings,
        cancel: &CancellationToken,
        resources: &WorkResources,
        access: Option<Access<'_>>,
    ) -> io::Result<Prepared> {
        let path = snapshot.path();
        let local = path.join(".git");
        let result = (|| {
            let byte_limit = MAX_BYTES.min(limits.stage_bytes);
            let budget = (limits.stage_entries, byte_limit);
            let parent = path
                .parent()
                .ok_or_else(|| io::Error::other("Missing staging parent"))?;
            let deadline = Instant::now() + SETUP_TIMEOUT;
            let view = access
                .as_ref()
                .ok_or_else(super::super::denied)
                .and_then(|access| {
                    checkout::project(
                        access,
                        root,
                        snapshot,
                        limits,
                        &mut self.checkout_ids,
                        &Git {
                            dir: parent,
                            stage: path,
                            cancel,
                            resources,
                            deadline,
                        },
                    )
                });
            check_cancel(cancel)?;
            let layers = match view {
                Ok(layers) => layers,
                Err(error) if error.get_ref().is_some_and(|e| e.is::<ResourceError>()) => {
                    return Err(error)
                }
                Err(_) => Layers::snapshot(snapshot),
            };
            layers.check_budget(byte_limit)?;
            let notice = self.notice(root, &layers, snapshot);
            let changed = self.seeds.get(&root).is_none_or(|old| {
                old.budget != budget || old.files != layers.head || old.index != layers.index
            });
            if changed {
                if let std::collections::btree_map::Entry::Vacant(slot) = self.seeds.entry(root) {
                    slot.insert(Baseline {
                        dir: tempfile::tempdir_in(parent)?,
                        files: BTreeMap::new(),
                        index: BTreeMap::new(),
                        blobs: HashMap::new(),
                        structural_objects: BTreeSet::new(),
                        head: String::new(),
                        budget,
                    });
                }
                let baseline = self.seeds.get_mut(&root).ok_or_else(over_budget)?;
                baseline.update(path, layers, limits, cancel, resources, deadline)?;
            }
            let baseline = self.seeds.get(&root).ok_or_else(over_budget)?;
            baseline.install(&local, root)?;
            Ok(Prepared {
                objects: baseline.dir.path().join("objects"),
                notice,
            })
        })();
        if result.is_err() {
            self.remove(root);
            match fs::remove_dir_all(&local) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        result
    }
}

impl Baseline {
    fn update(
        &mut self,
        stage: &Path,
        layers: Layers,
        limits: &ShellSettings,
        cancel: &CancellationToken,
        resources: &WorkResources,
        deadline: Instant,
    ) -> io::Result<()> {
        let Layers {
            head: files,
            index,
            sources: unique,
            checkout,
        } = layers;
        let git = Git {
            dir: self.dir.path(),
            stage,
            cancel,
            resources,
            deadline,
        };
        if self.head.is_empty() {
            git.run(
                &["init", "--quiet", "--template=", "--object-format=sha256"],
                &[],
            )?;
        }
        let mut paths_to_hash = Vec::new();
        let mut input = Vec::new();
        let mut blobs = HashMap::with_capacity(unique.len());
        // The previous shell process is gone before a new call acquires the
        // root gates. Remove obsolete blobs before exposing the seed again.
        for (hash, (oid, bytes)) in std::mem::take(&mut self.blobs) {
            check_cancel(cancel)?;
            if unique.contains_key(&hash) {
                blobs.insert(hash, (oid, bytes));
            } else {
                fs::remove_file(git.object_path(&oid))?;
            }
        }
        for (hash, (path, _)) in unique {
            check_cancel(cancel)?;
            if !blobs.contains_key(&hash) {
                paths_to_hash.push(hash);
                quote_path(&mut input, &path);
            }
        }
        if !paths_to_hash.is_empty() {
            let output = git.run(
                &["hash-object", "-w", "--no-filters", "--stdin-paths"],
                &input,
            )?;
            let oids = output
                .lines()
                .map(parse_oid)
                .collect::<io::Result<Vec<_>>>()?;
            if oids.len() != paths_to_hash.len() {
                return Err(io::Error::other("Incomplete baseline blob list"));
            }
            for (hash, oid) in paths_to_hash.into_iter().zip(oids) {
                check_cancel(cancel)?;
                let bytes = storage_bytes(&fs::metadata(git.object_path(&oid))?);
                blobs.insert(hash, (oid, bytes));
            }
        }
        drop(checkout);
        git.update_index(&self.index, &files, &blobs)?;
        let tree = parse_oid(git.run(&["write-tree"], &[])?.trim())?;
        let head = parse_oid(
            git.run(
                &["commit-tree", &tree, "-m", "Argentic workspace baseline"],
                &[],
            )?
            .trim(),
        )?;
        // Commit just HEAD, then install the separately prepared index. Local
        // git add/commit never change either input to the next call.
        git.update_index(&files, &index, &blobs)?;
        let mut structural_objects = BTreeSet::from([tree.clone(), head.clone()]);
        for oid in git
            .run(&["ls-tree", "-r", "-d", "--object-only", &tree], &[])?
            .lines()
        {
            structural_objects.insert(parse_oid(oid)?);
        }
        for oid in self.structural_objects.difference(&structural_objects) {
            check_cancel(cancel)?;
            fs::remove_file(git.object_path(oid))?;
        }

        // Only the harness changes seed inodes. Charge retained loose blobs
        // by their previously measured sizes and check the remaining paths.
        let mut entries = blobs.len() + structural_objects.len();
        let mut bytes = blobs.values().map(|(_, bytes)| bytes).sum::<u64>();
        for oid in &structural_objects {
            check_cancel(cancel)?;
            bytes += storage_bytes(&fs::metadata(git.object_path(oid))?);
        }
        for entry in fs::read_dir(git.dir.join("objects"))? {
            check_cancel(cancel)?;
            let entry = entry?;
            if entry.file_name().len() == 2 {
                match fs::remove_dir(entry.path()) {
                    Ok(()) => continue,
                    Err(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty => {}
                    Err(error) => return Err(error),
                }
            }
            entries += 1;
            bytes += storage_bytes(&entry.metadata()?);
        }
        let mut seed_limits = limits.clone();
        seed_limits.stage_entries = seed_limits.stage_entries.saturating_add(1024);
        let byte_limit = MAX_BYTES.min(limits.stage_bytes);
        super::workspace::Budget::open(git.dir, None, &seed_limits, byte_limit)?
            .with_seed_objects(entries, bytes)
            .check(cancel, &|| git.deadline)?;
        self.files = files;
        self.index = index;
        self.blobs = blobs;
        self.structural_objects = structural_objects;
        self.head = head;
        self.budget = (limits.stage_entries, byte_limit);
        Ok(())
    }

    fn install(&self, local: &Path, root: usize) -> io::Result<()> {
        fs::create_dir_all(local.join("objects/info"))?;
        fs::create_dir_all(local.join("refs/heads"))?;
        fs::create_dir(local.join("info"))?;
        // Synthetic blobs contain exact staged bytes, including line endings.
        // Match that format when Git reads the working tree for diff or add.
        fs::write(
            local.join("info/attributes"),
            "* -text -crlf -ident !eol !filter !working-tree-encoding\n",
        )?;
        fs::write(local.join("HEAD"), "ref: refs/heads/baseline\n")?;
        fs::write(
            local.join("refs/heads/baseline"),
            format!("{}\n", self.head),
        )?;
        fs::write(
            local.join("objects/info/alternates"),
            format!("/run/argentic-git/{root}\n"),
        )?;
        fs::write(
            local.join("config"),
            concat!(
                "[core]\n\trepositoryformatversion = 1\n",
                "[extensions]\n\tobjectFormat = sha256\n",
                "[user]\n\tname = Argentic\n\temail = shell@argentic.invalid\n",
                "[gc]\n\tauto = 0\n",
            ),
        )?;
        let index = self.dir.path().join("index");
        if index.is_file() {
            fs::copy(index, local.join("index"))?;
        }
        Ok(())
    }
}

const ZERO_OID: &str = "0000000000000000000000000000000000000000000000000000000000000000";

fn write_index_entry(input: &mut Vec<u8>, path: &Path, mode: &str, oid: &str) -> io::Result<()> {
    write!(input, "{mode} {oid}\t")?;
    input.extend_from_slice(path.as_os_str().as_bytes());
    input.push(0);
    Ok(())
}

fn storage_bytes(metadata: &fs::Metadata) -> u64 {
    let logical = if metadata.is_file() {
        metadata.len()
    } else {
        0
    };
    logical.max(metadata.blocks().saturating_mul(512))
}

fn over_budget() -> io::Error {
    io::Error::other("synthetic Git baseline exceeds its storage budget")
}

fn quote_path(input: &mut Vec<u8>, path: &Path) {
    input.push(b'"');
    for &byte in path.as_os_str().as_bytes() {
        match byte {
            b'\n' => input.extend_from_slice(b"\\n"),
            b'\\' | b'"' => input.extend_from_slice(&[b'\\', byte]),
            _ => input.push(byte),
        }
    }
    input.extend_from_slice(b"\"\n");
}

fn parse_oid(oid: &str) -> io::Result<String> {
    if oid.len() == 64 && oid.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        Ok(oid.to_owned())
    } else {
        Err(io::Error::other("Invalid synthetic Git object ID"))
    }
}

struct Git<'a> {
    dir: &'a Path,
    stage: &'a Path,
    cancel: &'a CancellationToken,
    resources: &'a WorkResources,
    deadline: Instant,
}

impl Git<'_> {
    fn update_index(
        &self,
        before: &Files,
        after: &Files,
        blobs: &HashMap<Fingerprint, (String, u64)>,
    ) -> io::Result<()> {
        let mut input = Vec::new();
        // Remove first to handle both directions of a file/directory transition.
        for path in before.keys().filter(|path| !after.contains_key(*path)) {
            write_index_entry(&mut input, path, "0", ZERO_OID)?;
        }
        for (path, entry) in after {
            if before.get(path) != Some(entry) {
                let (hash, executable) = entry;
                let mode = if *executable { "100755" } else { "100644" };
                write_index_entry(&mut input, path, mode, &blobs[hash].0)?;
            }
        }
        if !input.is_empty() {
            self.run(&["update-index", "-z", "--index-info"], &input)?;
        }
        Ok(())
    }

    fn object_path(&self, oid: &str) -> PathBuf {
        self.dir.join("objects").join(&oid[..2]).join(&oid[2..])
    }

    fn run(&self, args: &[&str], input: &[u8]) -> io::Result<String> {
        let mut command = Command::new(GIT);
        command
            .current_dir(self.stage)
            .env_clear()
            .env("HOME", "/dev/null")
            .env("XDG_CONFIG_HOME", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_DIR", self.dir)
            .env("GIT_WORK_TREE", self.stage)
            .env("GIT_AUTHOR_NAME", "Argentic")
            .env("GIT_AUTHOR_EMAIL", "shell@argentic.invalid")
            .env("GIT_COMMITTER_NAME", "Argentic")
            .env("GIT_COMMITTER_EMAIL", "shell@argentic.invalid")
            .env("GIT_AUTHOR_DATE", "2000-01-01T00:00:00Z")
            .env("GIT_COMMITTER_DATE", "2000-01-01T00:00:00Z")
            .args(["-c", "core.looseCompression=1"])
            .args(args);
        String::from_utf8(self.run_bytes(command, args[0], input, MAX_INDEX_BYTES)?)
            .map_err(io::Error::other)
    }

    fn run_bytes(
        &self,
        mut command: Command,
        operation: &str,
        input: &[u8],
        limit: usize,
    ) -> io::Result<Vec<u8>> {
        check_cancel(self.cancel)?;
        let mut stdin = tempfile::tempfile_in(self.dir)?;
        let mut stdout = tempfile::tempfile_in(self.dir)?;
        stdin.write_all(input)?;
        stdin.rewind()?;
        command
            .stdin(stdin)
            .stdout(Stdio::from(stdout.try_clone()?))
            .stderr(Stdio::null());
        let (mut git, leaf) = match self.resources.group.get() {
            Some(group) => {
                let leaf = group.leaf(self.resources)?;
                (group.spawn(&leaf, &mut command)?, Some(leaf))
            }
            None => (command.spawn()?, None),
        };
        let status = loop {
            let result = check_cancel(self.cancel).and_then(|()| {
                if Instant::now() >= self.deadline {
                    Err(io::Error::other("synthetic Git baseline setup timed out"))
                } else {
                    git.try_wait()
                }
            });
            match result {
                Ok(Some(status)) => break status,
                Ok(None) => thread::sleep(Duration::from_millis(2)),
                Err(error) => {
                    let _ = git.kill();
                    let _ = git.wait();
                    return Err(error);
                }
            }
        };
        if let Some(mut leaf) = leaf {
            leaf.check(self.resources)?;
        }
        if !status.success() {
            return Err(io::Error::other(format!(
                "Git {operation} failed ({status})"
            )));
        }
        let mut output = Vec::new();
        stdout.rewind()?;
        stdout.take(limit as u64 + 1).read_to_end(&mut output)?;
        if output.len() > limit {
            return Err(over_budget());
        }
        Ok(output)
    }
}
