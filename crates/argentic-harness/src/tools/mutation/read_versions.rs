//! A read establishes an optimistic version for a later full-file write.
//! Retain metadata, paths and displayed byte ranges, never contents or handles.

use super::{same_file, Change, Metadata, Root, Target};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    hash::BuildHasher,
    io,
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

const MAX_RECENT: usize = 1024;
// More distinct paths than 128 calls on each of the 96 default local turns.
const MAX_EVICTED: usize = 16_384;
// Sequential pages need a single range. Dropping disjoint fragments can
// require a reread but must never fill a gap the model hasn't seen.
const MAX_FRAGMENTS: usize = 128;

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
    File(Box<Metadata>, View),
    Absent,
    Stale,
}

#[derive(Clone)]
pub(super) enum View {
    Complete,
    Partial(Vec<Range<usize>>),
}

impl View {
    fn include(&mut self, mut shown: Range<usize>, total: usize) {
        let Self::Partial(spans) = self else { return };
        // Keep disjoint ranges sorted. Overlap, repetition and out-of-order
        // completion of parallel reads must not double-count bytes.
        let first = spans.partition_point(|span| span.end < shown.start);
        let last = spans.partition_point(|span| span.start <= shown.end);
        if first < last {
            shown.start = shown.start.min(spans[first].start);
            shown.end = shown.end.max(spans[last - 1].end);
        }
        if shown == (0..total) {
            *self = Self::Complete;
        } else if !shown.is_empty() {
            spans.splice(first..last, [shown]);
            spans.truncate(MAX_FRAGMENTS);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Protection {
    Complete,
    Partial,
    Stale,
}

impl Version {
    fn matches(&self, before: Option<&Metadata>) -> io::Result<bool> {
        match (self, before) {
            (Self::File(version, _), Some(before)) => same_file(version, before),
            (Self::Absent, None) => Ok(true),
            _ => Ok(false),
        }
    }
}

impl State {
    fn current(&self, path: &Path, before: Option<&Metadata>) -> io::Result<Option<Protection>> {
        let pending = self.pending.as_ref().and_then(|files| files.get(path));
        if let Some(version) = pending {
            if !version.matches(before)? {
                return Ok(Some(Protection::Stale));
            }
        }
        if let Some((_, version)) = self.recent.iter().find(|(file, _)| file == path) {
            return Ok(Some(if !version.matches(before)? {
                Protection::Stale
            } else if matches!(version, Version::File(_, View::Partial(_))) {
                Protection::Partial
            } else {
                Protection::Complete
            }));
        }
        // Never turn eviction into permission to overwrite. A hash collision
        // or a saturated set can only ask for another read.
        if self.evicted.len() == MAX_EVICTED
            || self.evicted.contains(&self.evicted.hasher().hash_one(path))
        {
            return Ok(Some(Protection::Stale));
        }
        // A first read in this response hasn't reached the model yet.
        Ok(pending.map(|_| Protection::Partial))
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
    protection: Protection,
}

impl ReadUpdate {
    pub(super) fn stale(&self) -> bool {
        self.protection == Protection::Stale
    }

    pub(super) fn published(&self, metadata: Metadata) -> Version {
        // A targeted edit can preserve unseen text, but old offsets are no
        // longer valid in the edited file.
        match self.protection {
            Protection::Stale => Version::Stale,
            Protection::Partial => Version::File(Box::new(metadata), View::Partial(Vec::new())),
            Protection::Complete => Version::File(Box::new(metadata), View::Complete),
        }
    }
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
        shown: Range<usize>,
        total: usize,
    ) -> io::Result<()> {
        let mut state = self.lock();
        // A cursor covers the requested suffix. Earlier lines may have changed.
        if continuation && state.current(&path, Some(&version))? == Some(Protection::Stale) {
            return Err(io::Error::other(
                "File changed since the previous page. Restart the read without a cursor.",
            ));
        }
        if let Some(previous) = state
            .pending
            .as_mut()
            .and_then(|files| files.get_mut(&path))
        {
            // Parallel reads of two revisions cannot establish a single view.
            // Their completion order must not decide which one wins.
            if !previous.matches(Some(&version))? {
                *previous = Version::Stale;
            } else if let Version::File(_, view) = previous {
                view.include(shown, total);
            }
            return Ok(());
        }
        let mut view = match state.recent.iter().find(|(file, _)| file == &path) {
            Some((_, Version::File(previous, view))) if same_file(previous, &version)? => {
                view.clone()
            }
            _ => View::Partial(Vec::new()),
        };
        view.include(shown, total);
        let new = Version::File(Box::new(version), view);
        if let Some(pending) = &mut state.pending {
            pending.insert(path, new);
        } else {
            state.remember(path, new);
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
        if overwrite && destination == Some(Protection::Partial) {
            return Err(io::Error::other(
                "Only part of this file has been shown. Use edit or apply_patch for a targeted change, or finish reading the file before retrying write in a later turn.",
            ));
        }
        if overwrite && destination == Some(Protection::Stale) {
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
            protection: source
                .max(destination.filter(|_| change.target.before.is_some()))
                .unwrap_or(Protection::Complete),
        });
        Ok(())
    }
}
