//! Work-scoped accounting shared by the shell and local MCP.
use crate::config::Settings;
use serde::Serialize;
use std::{
    fmt, io,
    sync::{atomic::AtomicU64, Arc, OnceLock},
};

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
use std::sync::atomic::Ordering;

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[path = "resource/linux.rs"]
pub(super) mod linux;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResourceError {
    WorkResourceUnavailable,
    WorkMemoryLimit,
    WorkPidLimit,
    WorkStagingLimit,
}

impl ResourceError {
    pub fn code(self) -> &'static str {
        match self {
            Self::WorkResourceUnavailable => "WORK_RESOURCE_UNAVAILABLE",
            Self::WorkMemoryLimit => "WORK_MEMORY_LIMIT",
            Self::WorkPidLimit => "WORK_PID_LIMIT",
            Self::WorkStagingLimit => "WORK_STAGING_LIMIT",
        }
    }

    pub fn from_message(message: &str) -> Option<Self> {
        [
            Self::WorkResourceUnavailable,
            Self::WorkMemoryLimit,
            Self::WorkPidLimit,
            Self::WorkStagingLimit,
        ]
        .into_iter()
        .find(|error| {
            message
                .split_once(':')
                .is_some_and(|(code, _)| code == error.code())
        })
    }
}

impl fmt::Display for ResourceError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let detail = match self {
            Self::WorkResourceUnavailable => {
                "Per-work Linux resource limits could not be established"
            }
            Self::WorkMemoryLimit => {
                "The work exceeded its memory limit and the kernel killed a process"
            }
            Self::WorkPidLimit => {
                "The kernel refused process or thread creation at the work's PID limit"
            }
            Self::WorkStagingLimit => "The work exceeded its staging storage budget",
        };
        write!(out, "{}: {detail}", self.code())
    }
}

impl std::error::Error for ResourceError {}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceLimits {
    pub memory_bytes: u64,
    pub pids: u32,
    pub cpu_percent: u32,
    pub staging_bytes: u64,
}

#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum ResourceEvent {
    Applied {
        limits: ResourceLimits,
        cgroup: bool,
        hard_staging: bool,
    },
    Degraded {
        reason: String,
        staging_bytes: u64,
    },
    Refused {
        reason: String,
    },
    Limit {
        error: ResourceError,
        count: u64,
    },
    CleanupFailed {
        reason: String,
    },
}

type Reporter = dyn Fn(ResourceEvent) + Send + Sync;

#[cfg_attr(
    not(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    )),
    allow(
        dead_code,
        reason = "Only supported shell sandboxes use resource enforcement"
    )
)]
pub struct WorkResources {
    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(super) shell_scratch: std::sync::Mutex<Option<super::shell::Scratch>>,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(super) shell_git_baselines: std::sync::Mutex<super::shell::git::Baselines>,
    settings: Settings,
    retained_staging: [OnceLock<u64>; 2],
    limits: ResourceLimits,
    setup: OnceLock<io::Result<()>>,
    reserved: AtomicU64,
    report: Arc<Reporter>,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(super) group: OnceLock<linux::Group>,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    volume: OnceLock<linux::Volume>,
}

impl WorkResources {
    /// Reap abandoned groups before starting work. The configured root must
    /// be dedicated to this host, with no other Argentic host running there.
    pub fn reap_leftovers(_settings: &Settings) -> io::Result<()> {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        if let Some(root) = _settings.cgroup_root() {
            linux::reap_leftovers(root)?;
        }
        Ok(())
    }

    /// Return the ceilings installed for this work and which are enforced
    /// by the kernel. Ancestor limits may further restrict execution.
    pub fn limits_in_effect(&self) -> Option<ResourceEvent> {
        self.setup.get()?.as_ref().ok()?;
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        let (cgroup, hard_staging, staging_bytes) = (
            self.group.get().is_some(),
            self.volume.get().is_some(),
            self.staging_bytes(),
        );
        #[cfg(not(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        )))]
        let (cgroup, hard_staging, staging_bytes) = (false, false, self.limits.staging_bytes);
        Some(ResourceEvent::Applied {
            limits: ResourceLimits {
                staging_bytes,
                ..self.limits
            },
            cgroup,
            hard_staging,
        })
    }

    pub fn new(settings: &Settings) -> Self {
        Self::with_reporter(settings, |event| {
            use std::io::Write as _;
            let _ = writeln!(io::stderr(), "Argentic work resources: {event:?}");
        })
    }

    /// The reporter runs on the resource owner and must return promptly.
    pub fn with_reporter(
        settings: &Settings,
        report: impl Fn(ResourceEvent) + Send + Sync + 'static,
    ) -> Self {
        Self {
            #[cfg(any(
                all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                ),
                all(target_os = "macos", target_arch = "aarch64")
            ))]
            shell_scratch: std::sync::Mutex::default(),
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            shell_git_baselines: std::sync::Mutex::default(),
            settings: settings.clone(),
            retained_staging: Default::default(),
            limits: ResourceLimits {
                memory_bytes: u64::from(settings.limit("shellWorkMemoryMiB")) * 1024 * 1024,
                pids: settings.limit("shellWorkPids"),
                cpu_percent: settings.limit("shellWorkCpuPercent"),
                staging_bytes: u64::from(settings.limit("shellWorkStageMiB")) * 1024 * 1024,
            },
            setup: OnceLock::new(),
            reserved: AtomicU64::new(0),
            report: Arc::new(report),
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            group: OnceLock::new(),
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "aarch64", target_arch = "x86_64")
            ))]
            volume: OnceLock::new(),
        }
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    /// Establish isolation before starting a local process. Strict policy
    /// returns an error on platforms without the required controls.
    pub fn admit(&self) -> io::Result<()> {
        self.setup
            .get_or_init(|| {
                #[cfg(all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                ))]
                let result = linux::Group::create(self.settings.cgroup_root(), self).map(|group| {
                    let _ = self.group.set(group);
                });
                #[cfg(not(all(
                    target_os = "linux",
                    any(target_arch = "aarch64", target_arch = "x86_64")
                )))]
                let result = Err::<(), _>(io::Error::other(
                    "Linux cgroup v2 is unavailable on this platform",
                ));
                let cgroup = match result {
                    Ok(()) => true,
                    Err(error) if self.settings.require_cgroup() => {
                        (self.report)(ResourceEvent::Refused {
                            reason: error.to_string(),
                        });
                        return Err(io::Error::other(ResourceError::WorkResourceUnavailable));
                    }
                    Err(error) => {
                        (self.report)(ResourceEvent::Degraded {
                            reason: error.to_string(),
                            staging_bytes: self.limits.staging_bytes,
                        });
                        false
                    }
                };
                let hard_staging = self.admit_staging()?;
                if cgroup || hard_staging {
                    (self.report)(ResourceEvent::Applied {
                        limits: ResourceLimits {
                            staging_bytes: self.staging_bytes(),
                            ..self.limits
                        },
                        cgroup,
                        hard_staging,
                    });
                }
                Ok(())
            })
            .as_ref()
            .map(|_| ())
            .map_err(|_| io::Error::other(ResourceError::WorkResourceUnavailable))
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    fn admit_staging(&self) -> io::Result<bool> {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        if let Some(root) = self.settings.staging_volumes() {
            let volume =
                linux::Volume::lease(root, self.limits.staging_bytes).map_err(|error| {
                    (self.report)(ResourceEvent::Refused {
                        reason: error.to_string(),
                    });
                    io::Error::other(ResourceError::WorkResourceUnavailable)
                })?;
            let _ = self.volume.set(volume);
            return Ok(true);
        }
        let reason =
            "No dedicated shellStagingVolumes configured. Staging writes use sampled byte limits.";
        if self.settings.require_cgroup() {
            (self.report)(ResourceEvent::Refused {
                reason: reason.into(),
            });
            return Err(io::Error::other(ResourceError::WorkResourceUnavailable));
        }
        (self.report)(ResourceEvent::Degraded {
            reason: reason.into(),
            staging_bytes: self.limits.staging_bytes,
        });
        Ok(false)
    }

    /// Admit the work and return the exclusive staging mount, when configured.
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub fn staging_path(&self) -> io::Result<Option<&std::path::Path>> {
        self.admit()?;
        Ok(self.volume.get().map(linux::Volume::path))
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    fn staging_bytes(&self) -> u64 {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        if let Some(volume) = self.volume.get() {
            return volume.bytes;
        }
        self.limits.staging_bytes
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    pub(super) fn check_staging(&self) -> io::Result<()> {
        if let Some(volume) = self.volume.get() {
            if volume.exhausted()? {
                return Err(self.limit(ResourceError::WorkStagingLimit, 1));
            }
        }
        Ok(())
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(super) fn staging_error(&self, error: io::Error) -> io::Error {
        if matches!(error.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT)) {
            self.limit(ResourceError::WorkStagingLimit, 1)
        } else {
            error
        }
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(super) fn reserve(self: &Arc<Self>, bytes: u64) -> io::Result<Staging> {
        self.charge(bytes)?;
        Ok(Staging {
            owner: self.clone(),
            bytes,
        })
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(super) fn retain_shell_storage(&self, scratch: bool, bytes: u64) -> io::Result<()> {
        // Calls share the registry's root gates, so only one shell can
        // change its retained scratch and synthetic Git baselines at a time.
        let reservation = &self.retained_staging[usize::from(scratch)];
        if reservation.get().is_none() {
            self.charge(bytes)?;
            if reservation.set(bytes).is_err() {
                self.reserved.fetch_sub(bytes, Ordering::AcqRel);
            }
        }
        Ok(())
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    fn charge(&self, bytes: u64) -> io::Result<()> {
        let ceiling = self.staging_bytes();
        self.reserved
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(bytes).filter(|total| *total <= ceiling)
            })
            .map(|_| ())
            .map_err(|_| self.limit(ResourceError::WorkStagingLimit, 1))
    }

    #[cfg(any(
        all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ),
        all(target_os = "macos", target_arch = "aarch64")
    ))]
    pub(super) fn limit(&self, error: ResourceError, count: u64) -> io::Error {
        (self.report)(ResourceEvent::Limit { error, count });
        io::Error::other(error)
    }

    /// Signal the whole work if it has a cgroup, including setsid descendants.
    pub fn kill(&self) {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        if let Some(group) = self.group.get() {
            if let Err(error) = group.kill() {
                (self.report)(ResourceEvent::CleanupFailed {
                    reason: error.to_string(),
                });
            }
        }
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
impl Drop for WorkResources {
    fn drop(&mut self) {
        if let Some(group) = self.group.get() {
            if let Err(error) = group.remove() {
                (self.report)(ResourceEvent::CleanupFailed {
                    reason: error.to_string(),
                });
            }
        }
    }
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
pub(super) struct Staging {
    owner: Arc<WorkResources>,
    bytes: u64,
}

#[cfg(any(
    all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ),
    all(target_os = "macos", target_arch = "aarch64")
))]
impl Drop for Staging {
    fn drop(&mut self) {
        self.owner.reserved.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}
