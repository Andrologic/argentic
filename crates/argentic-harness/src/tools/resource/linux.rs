use super::{Reporter, ResourceError, ResourceEvent, WorkResources};
use std::{
    fs::{self, File},
    io::{self, Write},
    os::{
        fd::AsRawFd,
        unix::{fs::MetadataExt, process::CommandExt},
    },
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

pub(super) struct Volume {
    path: PathBuf,
    mount: File,
    pub(super) bytes: u64,
}

impl Volume {
    pub(super) fn lease(root: &Path, ceiling: u64) -> io::Result<Self> {
        let parent_device = fs::metadata(root)?.dev();
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let path = entry.path();
            let mount = File::open(&path)?;
            if mount.metadata()?.dev() == parent_device {
                continue;
            }
            if unsafe { libc::flock(mount.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
                continue;
            }
            let stat = storage(&mount)?;
            let bytes = stat.f_blocks.saturating_mul(stat.f_frsize);
            if bytes == 0 || bytes > ceiling {
                continue;
            }
            // Stale data after a crashed host or failed cleanup requires an
            // operator to confirm the previous work has stopped.
            if fs::read_dir(&path)?.next().is_none() {
                return Ok(Self { path, mount, bytes });
            }
        }
        Err(io::Error::other(
            "No empty, exclusive staging mount fits the work limit",
        ))
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn exhausted(&self) -> io::Result<bool> {
        let stat = storage(&self.mount)?;
        Ok(stat.f_bavail == 0 || (stat.f_files != 0 && stat.f_favail == 0))
    }
}

fn storage(file: &File) -> io::Result<libc::statvfs> {
    let mut stat = std::mem::MaybeUninit::uninit();
    if unsafe { libc::fstatvfs(file.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { stat.assume_init() })
}

fn check_root(root: &Path) -> io::Result<()> {
    let root_fd = File::open(root)?;
    let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
    if unsafe { libc::fstatfs(root_fd.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { stat.assume_init() }.f_type as libc::c_long != libc::CGROUP2_SUPER_MAGIC {
        return Err(io::Error::other("shellCgroupRoot is outside cgroup v2"));
    }
    Ok(())
}

pub(super) fn reap_leftovers(root: &Path) -> io::Result<()> {
    // Admission handles missing or invalid delegation according to strict mode.
    if check_root(root).is_err() {
        return Ok(());
    }
    let mut outcome = Ok(());
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if entry
            .file_name()
            .as_encoded_bytes()
            .starts_with(b"argentic-")
            && entry.file_type()?.is_dir()
        {
            let path = entry.path();
            let cleanup = kill(&path).and_then(|()| remove_tree(&path));
            outcome = outcome.and(cleanup.map_err(|error| {
                io::Error::other(format!("Could not reap {}: {error}", path.display()))
            }));
        }
    }
    outcome
}

fn kill(path: &Path) -> io::Result<()> {
    fs::write(path.join("cgroup.kill"), "1")
}

fn remove_tree(path: &Path) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(1);
    let events = path.join("cgroup.events");
    while counter(&events, "populated")? != 0 {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Cgroup is still populated",
            ));
        }
        thread::sleep(Duration::from_millis(5));
    }
    remove_empty_tree(path)
}

fn remove_empty_tree(path: &Path) -> io::Result<()> {
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            remove_empty_tree(&entry.path())?;
        }
    }
    fs::remove_dir(path)
}

pub(in crate::tools) struct Group {
    path: PathBuf,
    retired: Mutex<bool>,
}

impl Group {
    pub(super) fn create(root: Option<&Path>, resources: &WorkResources) -> io::Result<Self> {
        let root =
            root.ok_or_else(|| io::Error::other("No delegated shellCgroupRoot configured"))?;
        check_root(root)?;
        let path = tempfile::Builder::new()
            .prefix("argentic-")
            .tempdir_in(root)?
            .keep();
        let group = Self {
            path,
            retired: Mutex::default(),
        };
        let limits = resources.limits;
        let result = (|| {
            let path = &group.path;
            for (file, value) in [
                ("memory.max", limits.memory_bytes.to_string()),
                ("pids.max", limits.pids.to_string()),
                (
                    "cpu.max",
                    format!("{} 100000", u64::from(limits.cpu_percent) * 1000),
                ),
            ] {
                fs::write(path.join(file), value)?;
            }
            match File::options()
                .write(true)
                .open(path.join("memory.swap.max"))
            {
                Ok(mut swap) => swap.write_all(b"0")?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            kill(path)?;
            fs::write(path.join("cgroup.subtree_control"), "+cpu +memory +pids")?;
            // Validate migration permission in the common ancestor before
            // any Bubblewrap setup or model-controlled code can start.
            let leaf = group.leaf(resources)?;
            if !group
                .spawn(&leaf, &mut Command::new("/bin/true"))?
                .wait()?
                .success()
            {
                return Err(io::Error::other(
                    "Cgroup placement probe did not exit successfully",
                ));
            }
            Ok(())
        })();
        if result.is_err() && group.remove().is_err() {
            // Kernels without cgroup.kill still allow an empty group to be removed.
            let _ = fs::remove_dir(&group.path);
        }
        result.map(|()| group)
    }

    pub(in crate::tools) fn leaf(&self, resources: &WorkResources) -> io::Result<Leaf> {
        let path = tempfile::Builder::new()
            .prefix("process-")
            .tempdir_in(&self.path)?
            .keep();
        let leaf = Leaf {
            path,
            report: resources.report.clone(),
            events: Events::default(),
        };
        // Kernels that count only the cgroup whose limit was hit can record
        // exhaustion here when this leaf alone reaches the work ceiling.
        // The parent still enforces the same ceiling across all leaves.
        fs::write(
            leaf.path.join("pids.max"),
            resources.limits.pids.to_string(),
        )?;
        Ok(leaf)
    }

    pub(in crate::tools) fn spawn(&self, leaf: &Leaf, command: &mut Command) -> io::Result<Child> {
        let retired = self
            .retired
            .lock()
            .map_err(|_| io::Error::other("Cgroup ownership lock is unavailable"))?;
        if *retired {
            return Err(io::Error::other(ResourceError::WorkResourceUnavailable));
        }
        let placement = File::options()
            .write(true)
            .open(leaf.path.join("cgroup.procs"))?;
        // A pre-opened, close-on-exec fd and a single async-signal-safe write.
        // Moving before exec charges descendants from their first fork.
        unsafe {
            command.pre_exec(move || {
                if libc::write(placement.as_raw_fd(), b"0".as_ptr().cast(), 1) != 1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        command.spawn()
    }

    pub(super) fn kill(&self) -> io::Result<()> {
        let mut retired = self
            .retired
            .lock()
            .map_err(|_| io::Error::other("Cgroup ownership lock is unavailable"))?;
        *retired = true;
        kill(&self.path)
    }

    pub(super) fn remove(&self) -> io::Result<()> {
        self.kill()?;
        remove_tree(&self.path)
    }
}

fn counter(path: &Path, key: &str) -> io::Result<u64> {
    parse_counter(&fs::read_to_string(path)?, key)
        .ok_or_else(|| io::Error::other("Missing cgroup event counter"))
}

fn parse_counter(contents: &str, key: &str) -> Option<u64> {
    contents.lines().find_map(|line| {
        let (name, count) = line.split_once(' ')?;
        (name == key).then(|| count.parse().ok()).flatten()
    })
}

#[derive(Default)]
struct Events {
    oom: u64,
    pids: u64,
}

pub(in crate::tools) struct Leaf {
    path: PathBuf,
    report: Arc<Reporter>,
    events: Events,
}

impl Leaf {
    pub(in crate::tools) fn check(&mut self, resources: &WorkResources) -> io::Result<()> {
        let pids = fs::read_to_string(self.path.join("pids.events"))?;
        let latest = Events {
            oom: counter(&self.path.join("memory.events.local"), "oom_kill")?,
            // Older kernels count local fork denials in max. On kernels
            // where max tracks the limiting cgroup, prefer forkfail if
            // exposed. Never use a parent delta to blame this leaf.
            pids: parse_counter(&pids, "forkfail")
                .or_else(|| parse_counter(&pids, "max"))
                .ok_or_else(|| io::Error::other("Missing cgroup PID event counter"))?,
        };
        let previous = std::mem::replace(&mut self.events, latest);
        let mut error = None;
        for (limit, count) in [
            (
                ResourceError::WorkPidLimit,
                self.events.pids.saturating_sub(previous.pids),
            ),
            (
                ResourceError::WorkMemoryLimit,
                self.events.oom.saturating_sub(previous.oom),
            ),
        ] {
            if count > 0 {
                error = Some(resources.limit(limit, count));
            }
        }
        error.map_or(Ok(()), Err)
    }
}

impl Drop for Leaf {
    fn drop(&mut self) {
        if let Err(error) = kill(&self.path).and_then(|()| remove_tree(&self.path)) {
            (self.report)(ResourceEvent::CleanupFailed {
                reason: error.to_string(),
            });
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(in crate::tools) mod tests {
    use super::*;
    use crate::config::Settings;
    use serde_json::json;

    pub(in crate::tools) fn fixture(
        report: impl Fn(ResourceEvent) + Send + Sync + 'static,
    ) -> Option<Arc<WorkResources>> {
        let root = std::env::var("ARGENTIC_TEST_CGROUP_ROOT").ok();
        let host = root.as_ref().map_or_else(|| json!({}), |root| {
            json!({"shellCgroupRoot": root, "shellWorkPids": 24, "shellWorkMemoryMiB": 48, "shellWorkCpuPercent": 25})
        });
        let settings = Settings::resolve(&host, &json!({}), &json!({})).unwrap();
        let resources = Arc::new(WorkResources::with_reporter(&settings, report));
        resources.admit().unwrap();
        if resources.group.get().is_none() {
            assert_ne!(std::env::var("ARGENTIC_REQUIRE_CGROUP").as_deref(), Ok("1"),
                "ARGENTIC_TEST_CGROUP_ROOT must name a delegated subtree with cpu, memory and pids enabled");
            eprintln!("Skipping cgroup fixture: delegated cgroup v2 is unavailable");
            return None;
        }
        Some(resources)
    }

    pub(in crate::tools) fn processes(resources: &WorkResources) -> usize {
        let group = resources.group.get().unwrap();
        fs::read_dir(&group.path)
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| entry.file_type().unwrap().is_dir())
            .map(|entry| {
                fs::read_to_string(entry.path().join("cgroup.procs"))
                    .unwrap()
                    .lines()
                    .count()
            })
            .sum()
    }

    #[test]
    fn work_cgroup_caps_forks_and_observes_pid_denials() {
        let Some(resources) = fixture(|_| {}) else {
            return;
        };
        let group = resources.group.get().unwrap();
        let mut leaf = group.leaf(&resources).unwrap();
        let status = group
            .spawn(
                &leaf,
                Command::new("/usr/bin/python3").args([
                    "-c",
                    r#"
import errno, os
children = []
read, write = os.pipe()
try:
    for _ in range(48):
        try:
            pid = os.fork()
        except OSError as error:
            assert error.errno == errno.EAGAIN
            break
        if pid == 0:
            os.close(write)
            os.read(read, 1)
            os._exit(0)
        children.append(pid)
    assert 0 < len(children) < 24
finally:
    os.close(write)
    for pid in children:
        os.waitpid(pid, 0)
"#,
                ]),
            )
            .unwrap()
            .wait()
            .unwrap();
        assert!(status.success(), "{status}");
        assert_eq!(
            leaf.check(&resources).unwrap_err().to_string(),
            ResourceError::WorkPidLimit.to_string()
        );
    }

    #[test]
    fn work_cgroup_kills_memory_hog_and_reports_oom() {
        let (send, receive) = std::sync::mpsc::channel();
        let Some(resources) = fixture(move |event| {
            let _ = send.send(event);
        }) else {
            return;
        };
        let group = resources.group.get().unwrap();
        let mut leaf = group.leaf(&resources).unwrap();
        let status = group
            .spawn(&leaf, Command::new("/usr/bin/python3").args([
                "-c",
                "pages = bytearray(96 * 1024 * 1024); pages[::4096] = b'x' * (len(pages) // 4096)",
            ]))
            .unwrap()
            .wait()
            .unwrap();
        use std::os::unix::process::ExitStatusExt as _;
        assert_eq!(status.signal(), Some(libc::SIGKILL), "{status}");
        assert_eq!(
            leaf.check(&resources).unwrap_err().to_string(),
            ResourceError::WorkMemoryLimit.to_string()
        );
        assert!(receive.try_iter().any(|event| matches!(
            event,
            ResourceEvent::Limit {
                error: ResourceError::WorkMemoryLimit,
                count: 1..
            }
        )));
    }

    #[test]
    fn work_cgroup_throttles_cpu_bound_child() {
        let Some(resources) = fixture(|_| {}) else {
            return;
        };
        let group = resources.group.get().unwrap();
        let leaf = group.leaf(&resources).unwrap();
        let stat = group.path.join("cpu.stat");
        let before = counter(&stat, "nr_throttled").unwrap();
        let status = group.spawn(&leaf, Command::new("/usr/bin/python3").args(["-c",
            "import time\ndeadline = time.monotonic() + 0.6\nwhile time.monotonic() < deadline: pass"
        ])).unwrap().wait().unwrap();
        assert!(status.success(), "{status}");
        assert!(counter(&stat, "nr_throttled").unwrap() > before);
    }

    #[test]
    fn work_cgroup_startup_reaps_leftover_descendants() {
        let Some(resources) = fixture(|_| {}) else {
            return;
        };
        let isolated_root = &resources.group.get().unwrap().path;
        let settings = Settings::resolve(
            &json!({"shellCgroupRoot": isolated_root}),
            &json!({}),
            &json!({}),
        )
        .unwrap();
        let leftover = WorkResources::with_reporter(&settings, |_| {});
        let group = Group::create(Some(isolated_root), &leftover).unwrap();
        let leaf = group.leaf(&leftover).unwrap();
        let mut child = group
            .spawn(&leaf, Command::new("/bin/sleep").arg("120"))
            .unwrap();
        let path = group.path.clone();
        let survivor = isolated_root.join("unrelated");
        fs::create_dir(&survivor).unwrap();
        // Reap while the cgroups and their processes are still live.
        assert!(child.try_wait().unwrap().is_none());
        let cleanup = WorkResources::reap_leftovers(&settings);
        if cleanup.is_err() {
            let _ = child.kill();
        }
        let status = child.wait().unwrap();
        cleanup.unwrap();
        use std::os::unix::process::ExitStatusExt as _;
        assert_eq!(status.signal(), Some(libc::SIGKILL), "{status}");
        assert!(!path.exists());
        assert!(survivor.is_dir());
    }

    #[test]
    fn work_cgroup_strict_refuses_unavailable_limits() {
        let directory = tempfile::tempdir().unwrap();
        let settings = Settings::resolve(
            &json!({"shellRequireCgroup": true, "shellCgroupRoot": directory.path()}),
            &json!({}),
            &json!({}),
        )
        .unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let resources = WorkResources::with_reporter(&settings, move |event| {
            let _ = send.send(event);
        });
        assert_eq!(
            resources.admit().unwrap_err().to_string(),
            ResourceError::WorkResourceUnavailable.to_string()
        );
        assert!(matches!(
            receive.recv_timeout(Duration::from_secs(1)).unwrap(),
            ResourceEvent::Refused { .. }
        ));
        assert!(resources.group.get().is_none());
    }

    #[test]
    fn work_cgroup_dedicated_staging_volume_enforces_a_hard_ceiling() {
        let Ok(pool) = std::env::var("ARGENTIC_TEST_STAGING_VOLUMES") else {
            return;
        };
        let root = std::env::var("ARGENTIC_TEST_CGROUP_ROOT").unwrap();
        let settings = Settings::resolve(
            &json!({
                "shellCgroupRoot": root,
                "shellStagingVolumes": pool,
                "shellRequireCgroup": true,
                "shellWorkStageMiB": 32,
            }),
            &json!({}),
            &json!({}),
        )
        .unwrap();
        let resources = WorkResources::with_reporter(&settings, |_| {});
        let path = resources.staging_path().unwrap().unwrap();
        let slot = tempfile::tempdir_in(path).unwrap();
        let other = WorkResources::with_reporter(&settings, |_| {});
        assert!(
            other.staging_path().is_err(),
            "Two works leased the same mount"
        );
        let mut file = File::create(slot.path().join("fill")).unwrap();
        let error = io::copy(
            &mut io::Read::take(io::repeat(b'x'), 33 * 1024 * 1024),
            &mut file,
        )
        .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::ENOSPC));
        assert!(resources.check_staging().is_err());
        drop(file);
        drop(slot);
        drop(resources);
        assert!(WorkResources::with_reporter(&settings, |_| {})
            .staging_path()
            .unwrap()
            .is_some());
    }
}
