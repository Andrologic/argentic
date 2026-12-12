//! A read establishes an optimistic version for a later full-file write.
//! Retain metadata and paths within a work, never contents or open handles.

use super::{same_file, Change, Metadata, Root, Target};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    hash::BuildHasher,
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

const MAX_RECENT: usize = 1024;
// More distinct paths than 128 calls on each of the 96 default local turns.
const MAX_EVICTED: usize = 16_384;

#[derive(Default)]
pub(in crate::tools) struct ReadVersions(Mutex<State>);

#[derive(Default)]
struct State {
    recent: VecDeque<(PathBuf, Version)>,
    evicted: HashSet<u64>,
    // Calls in one model response were authored before any results were seen.
    // The pending map is bounded by the call limit for a single response.
    pending: Option<BTreeMap<PathBuf, Version>>,
}

pub(super) enum Version {
    File(Metadata),
    Absent,
    Stale,
}

impl Version {
    fn matches(&self, before: Option<&Metadata>) -> io::Result<bool> {
        match (self, before) {
            (Self::File(version), Some(before)) => same_file(version, before),
            (Self::Absent, None) => Ok(true),
            _ => Ok(false),
        }
    }
}

impl State {
    fn current(&self, path: &Path, before: Option<&Metadata>) -> io::Result<Option<bool>> {
        let pending = self.pending.as_ref().and_then(|files| files.get(path));
        if let Some(version) = pending {
            if !version.matches(before)? {
                return Ok(Some(false));
            }
        }
        if let Some((_, version)) = self.recent.iter().find(|(file, _)| file == path) {
            return version.matches(before).map(Some);
        }
        // Never turn eviction into permission to overwrite. A hash collision
        // or a saturated set can only ask for another read.
        if self.evicted.len() == MAX_EVICTED
            || self.evicted.contains(&self.evicted.hasher().hash_one(path))
        {
            return Ok(Some(false));
        }
        Ok(pending.map(|_| true))
    }

    fn remember(&mut self, path: PathBuf, version: Version) {
        self.recent.retain(|(file, _)| file != &path);
        if self.recent.len() == MAX_RECENT {
            if let Some((old, _)) = self.recent.pop_front() {
                if self.evicted.len() < MAX_EVICTED {
                    self.evicted.insert(self.evicted.hasher().hash_one(old));
                }
            }
        }
        self.recent.push_back((path, version));
    }
}

pub(super) struct ReadUpdate {
    pub(super) versions: Arc<ReadVersions>,
    pub(super) stale: bool,
}

impl ReadVersions {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(in crate::tools) fn begin_batch(&self, previous_reads_visible: bool) {
        let mut state = self.lock();
        for (path, version) in state.pending.replace(BTreeMap::new()).unwrap_or_default() {
            if previous_reads_visible {
                state.remember(path, version);
            } else if !state.recent.iter().any(|(file, _)| file == &path) {
                // Preserve the last visible version. A first read omitted
                // before delivery must not enable an unguarded overwrite.
                state.remember(path, Version::Stale);
            }
        }
    }

    pub(in crate::tools) fn record(
        &self,
        path: PathBuf,
        version: Metadata,
        continuation: bool,
    ) -> io::Result<()> {
        let mut state = self.lock();
        // A cursor covers the requested suffix. Earlier lines may have changed.
        if continuation && state.current(&path, Some(&version))? == Some(false) {
            return Err(io::Error::other(
                "File changed since the previous page. Restart the read without a cursor.",
            ));
        }
        if let Some(pending) = &mut state.pending {
            // Parallel reads of two revisions cannot establish a single view.
            // Their completion order must not decide which one wins.
            if let Some(previous) = pending.get(&path) {
                if !previous.matches(Some(&version))? {
                    pending.insert(path, Version::Stale);
                }
            } else {
                pending.insert(path, Version::File(version));
            }
        } else {
            state.remember(path, Version::File(version));
        }
        Ok(())
    }

    pub(super) fn update(&self, path: PathBuf, version: Version) {
        let mut state = self.lock();
        if let Some(pending) = &mut state.pending {
            pending.remove(&path);
        }
        state.remember(path, version);
    }

    pub(super) fn track(
        self: &Arc<Self>,
        root: &Root,
        change: &mut Change,
        overwrite: bool,
        moved_from: Option<&Target>,
    ) -> io::Result<()> {
        let state = self.lock();
        let current = |target: &Target| {
            state.current(&root.absolute(&target.relative), target.before.as_ref())
        };
        let destination = current(&change.target)?;
        let source = moved_from.map(current).transpose()?.flatten();
        if source.is_none() && destination.is_none() {
            return Ok(());
        }
        if overwrite && destination == Some(false) {
            return Err(io::Error::other(if change.target.before.is_none() {
                "File removed since the last read. To recreate it intentionally, use apply_patch with Add File."
            } else {
                "File changed since the last read. Use read again and merge the changes before retrying write."
            }));
        }
        // Edits can preserve unseen changes, even when moving the file. Carry
        // the conflict to the published path until the model reads it.
        change.read_update = Some(ReadUpdate {
            versions: self.clone(),
            stale: source == Some(false)
                || (destination == Some(false) && change.target.before.is_some()),
        });
        Ok(())
    }
}
