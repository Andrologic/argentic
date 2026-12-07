use super::{ResourceError, ResourceLimits, WorkResources};
use std::{
    fs::{self, File},
    io,
    os::{
        fd::AsRawFd,
        unix::{fs::MetadataExt, process::CommandExt},
    },
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::Mutex,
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

pub(in crate::tools) struct Group {
    path: PathBuf,
    retired: Mutex<bool>,
}

impl Group {
    pub(super) fn create(root: Option<&Path>, limits: ResourceLimits) -> io::Result<Self> {
        let root =
            root.ok_or_else(|| io::Error::other("No delegated shellCgroupRoot configured"))?;
        let root_fd = File::open(root)?;
        let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
        if unsafe { libc::fstatfs(root_fd.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { stat.assume_init() }.f_type as libc::c_long != libc::CGROUP2_SUPER_MAGIC {
            return Err(io::Error::other("shellCgroupRoot is outside cgroup v2"));
        }
        let directory = tempfile::Builder::new()
            .prefix("argentic-")
            .tempdir_in(root)?;
        let result = (|| {
            let path = directory.path();
            for (file, value) in [
                ("memory.max", limits.memory_bytes.to_string()),
                ("memory.swap.max", "0".into()),
                ("pids.max", limits.pids.to_string()),
                (
                    "cpu.max",
                    format!("{} 100000", u64::from(limits.cpu_percent) * 1000),
                ),
            ] {
                fs::write(path.join(file), value)?;
            }
            fs::write(path.join("cgroup.kill"), "1")?;
            let group = Self {
                path: path.into(),
                retired: Mutex::default(),
            };
            // Validates migration permission in the common ancestor before
            // any Bubblewrap setup or model-controlled code can start.
            if !group
                .spawn(&mut Command::new("/bin/true"))?
                .wait()?
                .success()
            {
                return Err(io::Error::other(
                    "Cgroup placement probe did not exit successfully",
                ));
            }
            Ok(group)
        })();
        let path = directory.keep();
        if result.is_err() {
            let _ = fs::remove_dir(path);
        }
        result
    }

    pub(in crate::tools) fn spawn(&self, command: &mut Command) -> io::Result<Child> {
        let retired = self
            .retired
            .lock()
            .map_err(|_| io::Error::other("Cgroup ownership lock is unavailable"))?;
        if *retired {
            return Err(io::Error::other(ResourceError::WorkResourceUnavailable));
        }
        let placement = File::options()
            .write(true)
            .open(self.path.join("cgroup.procs"))?;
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
        fs::write(self.path.join("cgroup.kill"), "1")
    }

    pub(super) fn remove(&self) -> io::Result<()> {
        self.kill()?;
        fs::remove_dir(&self.path)
    }

    pub(in crate::tools) fn events(&self) -> io::Result<Events> {
        Ok(Events {
            oom: counter(&self.path.join("memory.events"), "oom_kill")?,
            pids: counter(&self.path.join("pids.events"), "max")?,
        })
    }
}

fn counter(path: &Path, key: &str) -> io::Result<u64> {
    fs::read_to_string(path)?
        .lines()
        .filter_map(|line| line.split_once(' '))
        .find_map(|(name, count)| (name == key).then(|| count.parse().ok()).flatten())
        .ok_or_else(|| io::Error::other("Missing cgroup event counter"))
}

#[derive(Clone, Copy)]
pub(in crate::tools) struct Events {
    oom: u64,
    pids: u64,
}

impl Events {
    pub(in crate::tools) fn check(self, resources: &WorkResources) -> io::Result<()> {
        let Some(group) = resources.group.get() else {
            return Ok(());
        };
        let latest = group.events()?;
        let mut error = None;
        for (limit, count) in [
            (
                ResourceError::WorkPidLimit,
                latest.pids.saturating_sub(self.pids),
            ),
            (
                ResourceError::WorkMemoryLimit,
                latest.oom.saturating_sub(self.oom),
            ),
        ] {
            if count > 0 {
                error = Some(resources.limit(limit, count));
            }
        }
        error.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(in crate::tools) mod tests {
    use super::*;
    use crate::{config::Settings, tools::ResourceEvent};
    use serde_json::json;
    use std::{sync::Arc, time::Duration};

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
        fs::read_to_string(group.path.join("cgroup.procs"))
            .unwrap()
            .lines()
            .count()
    }

    #[test]
    fn work_cgroup_caps_forks_and_observes_pid_denials() {
        let Some(resources) = fixture(|_| {}) else {
            return;
        };
        let group = resources.group.get().unwrap();
        let before = group.events().unwrap();
        let status = group
            .spawn(Command::new("/usr/bin/python3").args([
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
            ]))
            .unwrap()
            .wait()
            .unwrap();
        assert!(status.success(), "{status}");
        assert_eq!(
            before.check(&resources).unwrap_err().to_string(),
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
        let before = group.events().unwrap();
        let status = group
            .spawn(Command::new("/usr/bin/python3").args([
                "-c",
                "pages = bytearray(96 * 1024 * 1024); pages[::4096] = b'x' * (len(pages) // 4096)",
            ]))
            .unwrap()
            .wait()
            .unwrap();
        use std::os::unix::process::ExitStatusExt as _;
        assert_eq!(status.signal(), Some(libc::SIGKILL), "{status}");
        assert_eq!(
            before.check(&resources).unwrap_err().to_string(),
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
        let stat = group.path.join("cpu.stat");
        let before = counter(&stat, "nr_throttled").unwrap();
        let status = group.spawn(Command::new("/usr/bin/python3").args(["-c",
            "import time\ndeadline = time.monotonic() + 0.6\nwhile time.monotonic() < deadline: pass"
        ])).unwrap().wait().unwrap();
        assert!(status.success(), "{status}");
        assert!(counter(&stat, "nr_throttled").unwrap() > before);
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
