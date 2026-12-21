//! Only fixed Git plumbing commands see the checkout's read-only object store.
//! They run in a separate, offline mount namespace with a fresh Git directory.
//! Only regular files in the filtered view can contribute to the shell seed.
use super::{Access, Fingerprint, Git, Layers, Sources, GIT, MAX_INDEX_BYTES};
use crate::{
    config::ShellSettings,
    policy::{Action, Effect},
    tools::{
        check_cancel, confined, denied,
        ignore::MatchBudget,
        relative_path,
        shell::{linux, workspace::Snapshot},
        Root, MAX_DEPTH,
    },
};
use cap_std::fs::Dir;
use ring::digest::{self, Context, SHA1_FOR_LEGACY_USE_ONLY, SHA256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs,
    io::{self, Read},
    os::{fd::AsRawFd, unix::process::CommandExt},
    path::{Path, PathBuf},
    process::Command,
};

const MAX_EXTRA_BYTES: usize = 16 * 1024 * 1024;
const MAX_EXTRA_BLOBS: usize = 1024;
const MAX_CACHED_IDS: usize = 16_384;

// One bound across all roots of this work. The digest width distinguishes the
// two checkout formats (SHA-1 and SHA-256). No paths or access decisions.
pub(super) type BlobIds = HashMap<(Fingerprint, usize), String>;

fn control(dir: &Dir, name: &Path, max: usize) -> io::Result<Vec<u8>> {
    let expected = confined::location(dir)?.join(name);
    let mut file = confined::file(dir, name)?;
    if confined::location(&file)? != expected {
        return Err(denied());
    }
    let mut bytes = Vec::new();
    (&mut file).take(max as u64 + 1).read_to_end(&mut bytes)?;
    if confined::location(&file)? != expected {
        return Err(denied());
    }
    if bytes.len() > max {
        return Err(super::over_budget());
    }
    Ok(bytes)
}

fn line(dir: &Dir, name: &str) -> io::Result<String> {
    let bytes = control(dir, Path::new(name), 4096)?;
    let value = std::str::from_utf8(&bytes)
        .map_err(|_| denied())?
        .trim_end_matches('\n');
    if value.contains(['\0', '\n', '\r']) {
        return Err(denied());
    }
    Ok(value.to_owned())
}

struct Checkout {
    common: Dir,
    admin: Dir,
}

impl Checkout {
    fn open(access: &Access<'_>, root: &Root) -> io::Result<Self> {
        if access.admission.read_approval_required {
            return Err(denied());
        }
        let dot = Path::new(".git");
        if root.directory.symlink_metadata(dot)?.is_dir() {
            let common = confined::directory(&root.directory, dot)?;
            if confined::location(&common)? != root.path.join(dot) {
                return Err(denied());
            }
            return Ok(Self {
                admin: common.try_clone()?,
                common,
            });
        }
        // A pointer cannot grant access to another directory. A linked checkout
        // is usable only if the main checkout is also an admitted root.
        let pointer = line(&root.directory, ".git")?;
        let location = Path::new(pointer.strip_prefix("gitdir: ").ok_or_else(denied)?);
        let registry = access.registry;
        for owner in &registry.roots {
            let git = owner.path.join(dot);
            let Ok(name) = location.strip_prefix(git.join("worktrees")) else {
                continue;
            };
            if name.components().count() != 1
                || name.file_name().is_none()
                || !registry
                    .policy
                    .iter()
                    .chain(access.admission.policy.iter())
                    .all(|policy| {
                        policy.blanket_allows_mount(Action::Read, &git, registry.base_zone(&git))
                    })
            {
                return Err(denied());
            }
            let common = confined::directory(&owner.directory, dot)?;
            let admin = confined::directory(&common, &Path::new("worktrees").join(name))?;
            if confined::location(&common)? != git
                || confined::location(&admin)? != location
                || line(&admin, "commondir")? != "../.."
                || Path::new(&line(&admin, "gitdir")?) != root.path.join(dot)
            {
                return Err(denied());
            }
            return Ok(Self { common, admin });
        }
        Err(denied())
    }

    fn head(&self) -> io::Result<String> {
        let head = line(&self.admin, "HEAD")?;
        let oid = if let Some(name) = head.strip_prefix("ref: ") {
            let path = relative_path(name)?;
            if !name.starts_with("refs/heads/") || path.to_str() != Some(name) {
                return Err(denied());
            }
            match line(&self.common, name) {
                Ok(value) => value,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    let bytes = control(&self.common, Path::new("packed-refs"), MAX_EXTRA_BYTES)?;
                    bytes
                        .split(|&c| c == b'\n')
                        .find_map(|s| {
                            let (oid, reference) = std::str::from_utf8(s).ok()?.split_once(' ')?;
                            (reference == name).then(|| oid.to_owned())
                        })
                        .ok_or_else(denied)?
                }
                Err(error) => return Err(error),
            }
        } else {
            head
        };
        if !matches!(oid.len(), 40 | 64) || !oid.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err(denied());
        }
        Ok(oid)
    }
}

/// No project config, alternates outside the namespace, hooks, filters,
/// checkout files or command fragments enter the plumbing process.
struct Reader<'a> {
    git: &'a Git<'a>,
    dir: tempfile::TempDir,
    objects: Dir,
    hash: &'static digest::Algorithm,
    limit: usize,
    entries_limit: usize,
}

impl Reader<'_> {
    fn run(&self, args: &[&str], input: &[u8]) -> io::Result<Vec<u8>> {
        let mut filter = tempfile::tempfile_in(self.git.dir)?;
        linux::seccomp::write_filter(&mut filter, false)?;
        let filter_fd = filter.as_raw_fd();
        let objects_fd = self.objects.as_raw_fd();
        let mut cmd = Command::new(linux::binary().map_err(io::Error::other)?);
        cmd.env_clear().current_dir("/").args([
            "--unshare-all",
            "--unshare-user",
            "--disable-userns",
            "--as-pid-1",
            "--new-session",
            "--die-with-parent",
            "--cap-drop",
            "ALL",
            "--clearenv",
            "--dev",
            "/dev",
        ]);
        for path in [
            GIT,
            "/usr/lib",
            "/usr/lib64",
            "/lib",
            "/lib64",
            "/etc/ld.so.cache",
        ] {
            cmd.args(["--ro-bind-try", path, path]);
        }
        cmd.arg("--ro-bind")
            .arg(self.dir.path())
            .arg("/repo")
            .arg("--ro-bind-fd")
            .arg(objects_fd.to_string())
            .arg("/repo/objects")
            .arg("--seccomp")
            .arg(filter_fd.to_string())
            .args([
                "--chdir",
                "/repo",
                "--remount-ro",
                "/",
                "--setenv",
                "GIT_CONFIG_NOSYSTEM",
                "1",
                "--setenv",
                "GIT_CONFIG_GLOBAL",
                "/dev/null",
                "--",
                GIT,
                "--no-optional-locks",
                "--no-replace-objects",
                "--git-dir=/repo",
            ])
            .args(args);
        let limit = self.limit as libc::rlim_t + 1;
        // Only these setup descriptors cross exec. Bound stdout on disk even
        // for a corrupt pack that declares a very large inflated object.
        unsafe {
            cmd.pre_exec(move || {
                linux::launcher::inheritable(objects_fd)?;
                linux::launcher::inheritable(filter_fd)?;
                let mut limits = libc::rlimit {
                    rlim_cur: 0,
                    rlim_max: 0,
                };
                if libc::getrlimit(libc::RLIMIT_FSIZE, &mut limits) != 0 {
                    return Err(io::Error::last_os_error());
                }
                limits.rlim_max = limits.rlim_max.min(limit);
                limits.rlim_cur = limits.rlim_cur.min(limits.rlim_max);
                if libc::setrlimit(libc::RLIMIT_FSIZE, &limits) != 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        self.git.run_bytes(cmd, args[0], input, self.limit)
    }

    fn oid(&self, data: &[u8]) -> String {
        let mut hash = Context::new(self.hash);
        hash.update(format!("blob {}\0", data.len()).as_bytes());
        hash.update(data);
        super::hex(hash.finish().as_ref())
    }

    fn staged_oid(&self, ids: &mut BlobIds, key: Fingerprint, path: &Path) -> io::Result<String> {
        let format = self.hash.output_len();
        if let Some(oid) = ids.get(&(key, format)) {
            return Ok(oid.clone());
        }
        let bytes = fs::read(self.git.stage.join(path))?;
        let oid = self.oid(&bytes);
        if ids.len() < MAX_CACHED_IDS {
            // Only associate digests computed from the same bytes.
            if fingerprint(digest::digest(&SHA256, &bytes)) != key {
                return Err(denied());
            }
            ids.insert((key, format), oid.clone());
        }
        Ok(oid)
    }

    // Decode raw, NUL-delimited paths, never Git's quoted display strings.
    fn entries(&self, tree: bool) -> io::Result<BTreeMap<PathBuf, Entry>> {
        let args = if tree {
            &["ls-tree", "-rz", "HEAD^{commit}"][..]
        } else {
            &["ls-files", "-z", "--stage", "-t"]
        };
        let bytes = self.run(args, &[])?;
        let mut entries = BTreeMap::new();
        for raw in bytes.split(|&byte| byte == 0).filter(|s| !s.is_empty()) {
            check_cancel(self.git.cancel)?;
            if entries.len() >= self.entries_limit {
                return Err(super::over_budget());
            }
            let Some(sep) = raw.iter().position(|&b| b == b'\t') else {
                return Err(denied());
            };
            let header = std::str::from_utf8(&raw[..sep]).map_err(|_| denied())?;
            let fields: Vec<_> = header.split(' ').collect();
            let (mode, oid) = match (tree, fields.as_slice()) {
                (true, [mode, "blob" | "commit", oid]) => (*mode, *oid),
                (false, ["H", mode, oid, "0"]) => (*mode, *oid),
                // Unmerged entries and sparse checkouts need a richer index.
                _ => return Err(denied()),
            };
            if oid.len() != self.hash.output_len() * 2
                || !oid.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(denied());
            }
            let Ok(name) = std::str::from_utf8(&raw[sep + 1..]) else {
                continue;
            };
            let Ok(path) = relative_path(name) else {
                continue;
            };
            if name != path.to_string_lossy()
                || path.components().count() > MAX_DEPTH
                || path.as_os_str().is_empty()
            {
                continue;
            }
            if entries
                .insert(
                    path,
                    Entry {
                        oid: oid.to_owned(),
                        mode: mode.to_owned(),
                    },
                )
                .is_some()
            {
                return Err(denied());
            }
        }
        Ok(entries)
    }

    fn extract(
        &self,
        access: &Access<'_>,
        needed: BTreeSet<&str>,
        file_limit: u64,
        sources: &mut Sources,
        hashes: &mut HashMap<String, Fingerprint>,
    ) -> io::Result<()> {
        if needed.is_empty() {
            return Ok(());
        }
        if needed.len() > MAX_EXTRA_BLOBS {
            return Err(super::over_budget());
        }
        let mut request = String::new();
        for oid in &needed {
            request.push_str(oid);
            request.push('\n');
        }
        let data = self.run(&["cat-file", "--batch"], request.as_bytes())?;
        if data.len() > MAX_EXTRA_BYTES {
            return Err(super::over_budget());
        }
        let mut bytes = data.as_slice();
        for oid in needed {
            check_cancel(self.git.cancel)?;
            let end = bytes.iter().position(|&b| b == b'\n').ok_or_else(denied)?;
            let header = std::str::from_utf8(&bytes[..end]).map_err(|_| denied())?;
            let len = header
                .strip_prefix(&format!("{oid} blob "))
                .and_then(|n| n.parse::<usize>().ok())
                .ok_or_else(denied)?;
            if len as u64 > file_limit {
                return Err(super::over_budget());
            }
            let (blob, rest) = bytes[end + 1..].split_at_checked(len).ok_or_else(denied)?;
            bytes = rest.strip_prefix(b"\n").ok_or_else(denied)?;
            if self.oid(blob) != oid
                || access
                    .registry
                    .screened(access.output, &String::from_utf8_lossy(blob))
            {
                return Err(denied());
            }
            let hash = fingerprint(digest::digest(&SHA256, blob));
            let path = self.dir.path().join(oid);
            fs::write(&path, blob)?;
            sources.insert(hash, (path, len as u64));
            hashes.insert(oid.to_owned(), hash);
        }
        if !bytes.is_empty() {
            return Err(denied());
        }
        Ok(())
    }
}

struct Entry {
    oid: String,
    mode: String,
}

fn fingerprint(hash: digest::Digest) -> Fingerprint {
    let mut bytes = [0; 32];
    bytes.copy_from_slice(hash.as_ref());
    bytes
}

// A file absent from the staged copy might be a denied, ignored, oversize
// or special file. Only a genuine deletion under a visible parent qualifies.
fn deleted(
    access: &Access<'_>,
    root: &Root,
    snapshot: &Snapshot,
    path: &Path,
    budget: &mut MatchBudget,
) -> io::Result<bool> {
    let parent = path.parent().ok_or_else(denied)?;
    for item in path.ancestors() {
        if access.registry.live_path_effect(
            access.admission,
            root,
            Action::Read,
            &root.absolute(item),
        ) != Effect::Allow
        {
            return Ok(false);
        }
        if !item.as_os_str().is_empty()
            && snapshot
                .excludes
                .matches(budget, item, item != path)
                .map_err(|_| super::over_budget())?
        {
            return Ok(false);
        }
    }
    let Ok(parent_dir) = confined::directory(&root.directory, parent) else {
        return Ok(false);
    };
    root.verify_location(parent, confined::location(&parent_dir)?)?;
    Ok(parent_dir
        .symlink_metadata(path.file_name().ok_or_else(denied)?)
        .is_err_and(|e| e.kind() == io::ErrorKind::NotFound))
}

pub(super) fn project(
    access: &Access<'_>,
    number: usize,
    snapshot: &Snapshot,
    limits: &ShellSettings,
    ids: &mut BlobIds,
    git: &Git<'_>,
) -> io::Result<Layers> {
    let root = &access.registry.roots[number];
    let checkout = Checkout::open(access, root)?;
    let commit = checkout.head()?;
    let limit = MAX_INDEX_BYTES.min(limits.stage_bytes as usize / 4);
    let index = control(&checkout.admin, Path::new("index"), limit)?;
    let objects = confined::directory(&checkout.common, Path::new("objects"))?;
    if confined::location(&objects)? != confined::location(&checkout.common)?.join("objects") {
        return Err(denied());
    }
    let reader = Reader {
        git,
        dir: tempfile::tempdir_in(git.dir)?,
        objects,
        hash: if commit.len() == 40 {
            &SHA1_FOR_LEGACY_USE_ONLY
        } else {
            &SHA256
        },
        limit,
        entries_limit: limits.stage_entries,
    };
    let dir = reader.dir.path();
    fs::create_dir(dir.join("objects"))?;
    fs::create_dir(dir.join("refs"))?;
    fs::write(dir.join("HEAD"), format!("{commit}\n"))?;
    fs::write(dir.join("index"), &index)?;
    if commit.len() == 64 {
        fs::write(
            dir.join("config"),
            "[core]\nrepositoryFormatVersion = 1\n[extensions]\nobjectFormat = sha256\n",
        )?;
    }

    let mut head = reader.entries(true)?;
    let mut staged = reader.entries(false)?;
    let mut budget = MatchBudget::default();
    let mut sources = Sources::new();
    let mut hashes = HashMap::new();
    let mut authorized = HashSet::new();
    for path in head.keys().chain(staged.keys()).collect::<BTreeSet<_>>() {
        check_cancel(git.cancel)?;
        if authorized.len() >= limits.stage_entries {
            return Err(super::over_budget());
        }
        let versions = [head.get(path), staged.get(path)];
        if versions
            .iter()
            .flatten()
            .any(|e| !matches!(e.mode.as_str(), "100644" | "100755"))
            || access
                .registry
                .screened(access.output, &path.to_string_lossy())
        {
            continue;
        }
        if let Some(file) = snapshot.files().get(path) {
            let key = fingerprint(file.hash);
            let oid = reader.staged_oid(ids, key, path)?;
            if versions.iter().flatten().any(|e| e.oid == oid) {
                sources
                    .entry(key)
                    .or_insert_with(|| (path.clone(), file.len));
                hashes.insert(oid, key);
            }
        } else if !deleted(access, root, snapshot, path, &mut budget)? {
            continue;
        }
        authorized.insert(path.clone());
    }
    head.retain(|p, _| authorized.contains(p));
    staged.retain(|p, _| authorized.contains(p));
    let needed = head
        .values()
        .chain(staged.values())
        .map(|e| e.oid.as_str())
        .filter(|oid| !hashes.contains_key(*oid))
        .collect();
    reader.extract(
        access,
        needed,
        limits.stage_file_bytes,
        &mut sources,
        &mut hashes,
    )?;
    if checkout.head()? != commit || control(&checkout.admin, Path::new("index"), limit)? != index {
        return Err(io::Error::other("Checkout changed during Git preparation"));
    }
    let convert = |entries: BTreeMap<PathBuf, Entry>| {
        entries
            .into_iter()
            .map(|(path, e)| (path, (hashes[&e.oid], e.mode == "100755")))
            .collect()
    };
    Ok(Layers {
        head: convert(head),
        index: convert(staged),
        sources,
        checkout: Some(reader.dir),
    })
}

#[test]
fn staged_ids_distinguish_formats_and_fall_back_when_full() -> io::Result<()> {
    use crate::{config::Settings, tools::WorkResources};

    let stage = tempfile::tempdir()?;
    let path = Path::new("item");
    let key = fingerprint(digest::digest(&SHA256, b"one"));
    let git = Git {
        dir: stage.path(),
        stage: stage.path(),
        cancel: &Default::default(),
        resources: &WorkResources::new(&Settings::default()),
        deadline: std::time::Instant::now(),
    };
    let mut reader = Reader {
        git: &git,
        dir: tempfile::tempdir()?,
        objects: Dir::open_ambient_dir(stage.path(), cap_std::ambient_authority())?,
        hash: &SHA1_FOR_LEGACY_USE_ONLY,
        limit: 0,
        entries_limit: 0,
    };
    let mut ids = BlobIds::new();
    fs::write(stage.path().join(path), b"one")?;
    for hash in [&SHA1_FOR_LEGACY_USE_ONLY, &SHA256] {
        reader.hash = hash;
        assert_eq!(reader.staged_oid(&mut ids, key, path)?, reader.oid(b"one"));
    }
    // A hit needs no file I/O. A miss cannot populate a mismatched key.
    let other = fingerprint(digest::digest(&SHA256, b"two"));
    assert_eq!(
        reader.staged_oid(&mut ids, key, Path::new("unused"))?,
        reader.oid(b"one")
    );
    assert!(reader.staged_oid(&mut ids, other, path).is_err());
    assert_eq!(ids.len(), 2);

    fs::write(stage.path().join(path), b"two")?;
    for i in 0..MAX_CACHED_IDS - 2 {
        let hash = fingerprint(digest::digest(&SHA256, &i.to_le_bytes()));
        ids.insert((hash, SHA256.output_len()), String::new());
    }
    assert_eq!(
        reader.staged_oid(&mut ids, other, path)?,
        reader.oid(b"two")
    );
    assert_eq!(ids.len(), MAX_CACHED_IDS);
    Ok(())
}
