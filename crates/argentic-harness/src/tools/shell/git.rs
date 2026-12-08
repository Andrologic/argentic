//! A Git baseline can only contain files admitted to this call's snapshot.
use super::{super::check_cancel, workspace::Snapshot};
use crate::{config::ShellSettings, tools::WorkResources};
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

#[derive(Default)]
pub(in crate::tools) struct Baselines(BTreeMap<usize, Baseline>);

struct Baseline {
    dir: tempfile::TempDir,
    files: BTreeMap<PathBuf, (Fingerprint, bool)>,
    blobs: HashMap<Fingerprint, (String, u64)>,
    structural_objects: BTreeSet<String>,
    head: String,
    budget: (usize, u64),
}

impl Baselines {
    pub(super) fn remove(&mut self, root: usize) {
        self.0.remove(&root);
    }

    pub(super) fn prepare(
        &mut self,
        root: usize,
        snapshot: &Snapshot,
        limits: &ShellSettings,
        cancel: &CancellationToken,
        resources: &WorkResources,
    ) -> io::Result<PathBuf> {
        let path = snapshot.path();
        let local = path.join(".git");
        let result = (|| {
            let staged = snapshot.files();
            let byte_limit = MAX_BYTES.min(limits.stage_bytes);
            let budget = (limits.stage_entries, byte_limit);
            let changed = self.0.get(&root).is_none_or(|old| {
                old.budget != budget
                    || old.files.len() != staged.len()
                    || old.files.iter().zip(staged).any(
                        |((path, (hash, executable)), (new, file))| {
                            path != new
                                || hash != file.hash.as_ref()
                                || *executable != (file.mode & 0o100 != 0)
                        },
                    )
            });
            if changed {
                let index_bytes: usize =
                    staged.keys().map(|path| path.as_os_str().len() + 144).sum();
                if index_bytes > MAX_INDEX_BYTES || index_bytes as u64 > byte_limit {
                    return Err(over_budget());
                }
                let mut unique = HashMap::new();
                let files: BTreeMap<_, _> = staged
                    .iter()
                    .map(|(path, file)| {
                        let mut hash = [0; 32];
                        hash.copy_from_slice(file.hash.as_ref());
                        unique.entry(hash).or_insert((path, file.len));
                        (path.clone(), (hash, file.mode & 0o100 != 0))
                    })
                    .collect();
                // Each loose object consumes filesystem blocks even if its
                // compressed content is tiny.
                let blob_bytes = unique.values().map(|(_, len)| len + 4096).sum::<u64>();
                if blob_bytes.saturating_add(index_bytes as u64) > byte_limit {
                    return Err(over_budget());
                }
                if let Some(baseline) = self.0.get_mut(&root) {
                    baseline.update(path, files, unique, limits, cancel, resources, false)?;
                } else {
                    let parent = path
                        .parent()
                        .ok_or_else(|| io::Error::other("Missing staging parent"))?;
                    let mut baseline = Baseline {
                        dir: tempfile::tempdir_in(parent)?,
                        files: BTreeMap::new(),
                        blobs: HashMap::new(),
                        structural_objects: BTreeSet::new(),
                        head: String::new(),
                        budget,
                    };
                    baseline.update(path, files, unique, limits, cancel, resources, true)?;
                    self.0.insert(root, baseline);
                }
            }
            let baseline = self.0.get(&root).ok_or_else(over_budget)?;
            baseline.install(&local, root)?;
            Ok(baseline.dir.path().join("objects"))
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
    #[allow(clippy::too_many_arguments)]
    fn update(
        &mut self,
        stage: &Path,
        files: BTreeMap<PathBuf, (Fingerprint, bool)>,
        unique: HashMap<Fingerprint, (&PathBuf, u64)>,
        limits: &ShellSettings,
        cancel: &CancellationToken,
        resources: &WorkResources,
        initial: bool,
    ) -> io::Result<()> {
        let git = Git {
            dir: self.dir.path(),
            stage,
            cancel,
            resources,
            deadline: Instant::now() + SETUP_TIMEOUT,
        };
        if initial {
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
                quote_path(&mut input, path);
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
        input.clear();
        // Remove paths first, including file-to-directory transitions, then
        // add new paths and changes to content or executable mode.
        let mut added = Vec::new();
        let mut before = self.files.iter().peekable();
        for (path, entry) in &files {
            while let Some((old_path, _)) = before.next_if(|(old_path, _)| *old_path < path) {
                write_index_entry(&mut input, old_path, "0", ZERO_OID)?;
            }
            if before
                .next_if(|(old_path, _)| *old_path == path)
                .map(|(_, old)| old)
                != Some(entry)
            {
                let (hash, executable) = entry;
                let mode = if *executable { "100755" } else { "100644" };
                write_index_entry(&mut added, path, mode, &blobs[hash].0)?;
            }
        }
        for (old_path, _) in before {
            write_index_entry(&mut input, old_path, "0", ZERO_OID)?;
        }
        input.extend(added);
        if !input.is_empty() {
            git.run(&["update-index", "-z", "--index-info"], &input)?;
        }
        let tree = parse_oid(git.run(&["write-tree"], &[])?.trim())?;
        let head = parse_oid(
            git.run(
                &["commit-tree", &tree, "-m", "Argentic workspace baseline"],
                &[],
            )?
            .trim(),
        )?;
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
    fn object_path(&self, oid: &str) -> PathBuf {
        self.dir.join("objects").join(&oid[..2]).join(&oid[2..])
    }

    fn run(&self, args: &[&str], input: &[u8]) -> io::Result<String> {
        check_cancel(self.cancel)?;
        let mut stdin = tempfile::tempfile_in(self.dir)?;
        let mut stdout = tempfile::tempfile_in(self.dir)?;
        stdin.write_all(input)?;
        stdin.rewind()?;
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
            .args(args)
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
        let resource = leaf.map(|mut leaf| leaf.check(self.resources)).transpose();
        if !status.success() {
            resource?;
            return Err(io::Error::other(format!(
                "Git {} failed ({status})",
                args[0]
            )));
        }
        let mut output = String::new();
        stdout.rewind()?;
        stdout
            .take(MAX_INDEX_BYTES as u64)
            .read_to_string(&mut output)?;
        Ok(output)
    }
}
