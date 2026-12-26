//! One FIFO turn per run. A turn consumes all required resources atomically
//! or leaves the Start untouched for a subsequent inspection.

use super::{AgentCapacity, AgentCapacityCount, AgentLimits, Candidate, Resources, Run, Scope};
use crate::persistence::{failure, Result};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::time::Instant;

struct Turn {
    run: Arc<Run>,
    requests: Vec<Candidate>,
    prefix_len: usize,
    grant: Option<Candidate>,
    rank: u64,
    // These are the requests we already skipped in durable order. A grant
    // rotates this run, but preserves the ages of all preceding requests.
    skipped: Vec<Skipped>,
    sibling_handoff: bool,
}

struct Skipped {
    effect: String,
    rank: u64,
    contended: BTreeSet<Scope>,
}

#[derive(Default)]
pub(super) struct Queue {
    limits: Arc<AgentLimits>,
    frozen: bool,
    usage: AgentCapacity,
    cooldowns: BTreeMap<String, Instant>,
    turns: Vec<Turn>,
    last: Weak<Run>,
    next_rank: u64,
}

impl Queue {
    pub(super) fn configure(&mut self, limits: AgentLimits) -> Result<()> {
        if self.frozen {
            return Err(failure(
                "CORRELATION",
                "agents",
                "Agent limits must be set once before the first supervisor attaches",
            ));
        }
        self.usage = (&limits).into();
        self.limits = Arc::new(limits);
        self.frozen = true;
        Ok(())
    }

    pub(super) fn freeze(&mut self) -> Arc<AgentLimits> {
        self.frozen = true;
        self.limits.clone()
    }

    pub(super) fn snapshot(&self) -> AgentCapacity {
        let mut report = self.usage.clone();
        let now = Instant::now();
        for (group, until) in &self.cooldowns {
            let nanos = until.saturating_duration_since(now).as_nanos();
            // A deadline is always within the configured u32 milliseconds.
            let ms = nanos.div_ceil(1_000_000) as u32;
            report
                .groups
                .get_mut(group)
                .expect("configured group")
                .cooldown_remaining_ms = NonZeroU32::new(ms);
        }
        for turn in &self.turns {
            for request in &turn.requests {
                if turn
                    .grant
                    .as_ref()
                    .is_none_or(|g| g.effect != request.effect)
                {
                    report.adjust(&turn.run, &request.resources, |c| {
                        c.waiting = c.waiting.saturating_add(1)
                    });
                }
            }
        }
        report
    }

    pub(super) fn provider_retry(&mut self, resources: &Resources) {
        let now = Instant::now();
        let mut entered = BTreeSet::new();
        for group in resources.groups() {
            if let Some(ms) = self.limits.groups[group].retry_cooldown_ms {
                let until = now + Duration::from_millis(ms.get().into());
                if self
                    .cooldowns
                    .insert(group.clone(), until)
                    .is_none_or(|old| old <= now)
                {
                    entered.insert(group);
                }
            }
        }
        // Extending a deadline only moves it later. The previous timer
        // will recheck it without waking every waiter on each retry.
        if entered.is_empty() {
            return;
        }
        // A waiter may have been blocked on capacity alone and therefore
        // have no timer armed. An existing grant is never revoked.
        for turn in &self.turns {
            if turn.grant.is_none()
                && turn.requests[..turn.prefix_len]
                    .iter()
                    .any(|r| r.resources.groups().any(|name| entered.contains(name)))
            {
                turn.run.wake.notify_one();
            }
        }
        // A delayed job no longer protects free places in unrelated pools.
        self.allocate(None);
    }

    pub(super) fn remaining(&self, run: &Arc<Run>) -> Option<Duration> {
        if self.cooldowns.is_empty() {
            return None;
        }
        let turn = &self.turns[self.position(run)?];
        if turn.grant.is_some() {
            return None;
        }
        // Each candidate must wait for all its groups. Reinspect at the
        // earliest such opportunity. A deadline reached between inspection
        // and arming the timer must still cause a wake.
        turn.requests[..turn.prefix_len]
            .iter()
            .filter_map(|r| {
                r.resources
                    .groups()
                    .filter_map(|name| self.cooldowns.get(name))
                    .max()
            })
            .min()
            .map(|until| until.saturating_duration_since(Instant::now()))
    }

    fn position(&self, run: &Arc<Run>) -> Option<usize> {
        self.turns.iter().position(|t| Arc::ptr_eq(&t.run, run))
    }

    fn new_rank(&mut self) -> u64 {
        self.next_rank += 1;
        self.next_rank
    }

    pub(super) fn offer(
        &mut self,
        run: &Arc<Run>,
        requests: Vec<Candidate>,
        prefix_len: usize,
    ) -> Option<String> {
        if requests.is_empty() {
            self.withdraw(run);
            return None;
        }
        let index = match self.position(run) {
            Some(i) => {
                let turn = &mut self.turns[i];
                if let Some(grant) = turn.grant.take() {
                    if requests[..prefix_len]
                        .iter()
                        .any(|r| r.effect == grant.effect)
                    {
                        turn.grant = Some(grant);
                    } else {
                        self.usage.release(run, &grant.resources);
                    }
                }
                // Reconcile by effect identity. A withdrawn or no-longer
                // eligible Start cannot transfer its priority to a new one.
                let mut old = std::mem::take(&mut turn.skipped).into_iter();
                turn.skipped = requests
                    .iter()
                    .map_while(|r| old.find(|s| s.effect == r.effect))
                    .collect();
                turn.requests = requests;
                turn.prefix_len = prefix_len;
                turn.sibling_handoff = turn.grant.is_some() && !turn.skipped.is_empty();
                i
            }
            None => {
                let rank = self.new_rank();
                self.turns.push(Turn {
                    run: run.clone(),
                    requests,
                    prefix_len,
                    grant: None,
                    rank,
                    sibling_handoff: false,
                    skipped: Vec::new(),
                });
                self.turns.len() - 1
            }
        };
        self.allocate(Some(index));
        self.turns[index].grant.as_ref().map(|g| g.effect.clone())
    }

    pub(super) fn take(&mut self, run: &Arc<Run>, effect: &str) -> Result<Candidate> {
        let missing = || {
            failure(
                "CORRELATION",
                "agents",
                "Agent Start has no matching reservation",
            )
        };
        let index = self.position(run).ok_or_else(missing)?;
        if self.turns[index]
            .grant
            .as_ref()
            .is_none_or(|g| g.effect != effect)
        {
            return Err(missing());
        }
        let mut turn = self.turns.swap_remove(index);
        let grant = turn.grant.take().ok_or_else(missing)?;
        turn.rank = self.new_rank();
        turn.requests.retain(|r| r.effect != effect);
        if !turn.requests.is_empty() {
            // Revalidate the local budget and durable outbox before allowing
            // this run another turn. Retain the remainder for reporting.
            turn.prefix_len = 0;
            self.turns.push(turn);
        }
        Ok(grant)
    }

    pub(super) fn withdraw(&mut self, run: &Arc<Run>) {
        if let Some(i) = self.position(run) {
            let turn = self.turns.swap_remove(i);
            if let Some(grant) = turn.grant {
                self.retire(run, &grant.resources, false);
            } else if !turn.skipped.is_empty() {
                self.allocate(None);
            }
        }
    }

    pub(super) fn retire(&mut self, run: &Run, resources: &Resources, uncertain: bool) {
        if uncertain {
            self.usage
                .adjust(run, resources, |count| count.uncertain += 1);
        } else {
            self.usage.release(run, resources);
        }
        self.allocate(None);
    }

    fn allocate(&mut self, caller: Option<usize>) {
        if !self.cooldowns.is_empty() {
            let now = Instant::now();
            self.cooldowns.retain(|_, until| *until > now);
        }
        if self.usage.global.full() {
            return;
        }
        // A run has a single grant, but an independent sibling may have
        // overtaken one or more requests. Consider each contiguous range at
        // its original position. Only the new turn rotates behind newcomers.
        let mut order = Vec::with_capacity(self.turns.len());
        let last = self.last.upgrade();
        for (index, turn) in self.turns.iter().enumerate() {
            let end = if turn.sibling_handoff {
                // Keep priority across grant, take, and reinspection, without
                // authorizing a second Start against a stale local budget.
                turn.skipped.len()
            } else if turn.grant.is_some() {
                continue;
            } else {
                turn.prefix_len
            };
            let mut start = 0;
            while start < end {
                let rank = turn.skipped.get(start).map_or(turn.rank, |s| s.rank);
                let next = if rank == turn.rank {
                    end
                } else {
                    turn.skipped.partition_point(|s| s.rank <= rank).min(end)
                };
                let recent = rank == turn.rank
                    && !turn.sibling_handoff
                    && last.as_ref().is_some_and(|r| Arc::ptr_eq(r, &turn.run));
                order.push(((recent, rank), index, start..next, turn.sibling_handoff));
                start = next;
            }
        }
        order.sort_unstable_by_key(|(rank, ..)| *rank);
        let mut priority = BTreeSet::new();
        for (_, index, range, hold) in order {
            if self.usage.global.full() {
                break;
            }
            let turn = &mut self.turns[index];
            if turn.grant.is_some() && !hold {
                continue;
            }
            for i in range {
                let request = &turn.requests[i];
                let delayed = !self.cooldowns.is_empty()
                    && request
                        .resources
                        .groups()
                        .any(|name| self.cooldowns.contains_key(name));
                if !hold && !delayed && self.usage.available(&request.resources, &priority) {
                    self.usage
                        .adjust(&turn.run, &request.resources, |c| c.active += 1);
                    turn.skipped.truncate(i);
                    turn.sibling_handoff = i > 0;
                    turn.grant = Some(request.clone());
                    self.last = Arc::downgrade(&turn.run);
                    if Some(index) != caller {
                        // Stored permit covers the gap between inspection and select.
                        turn.run.wake.notify_one();
                    }
                    break;
                }
                if turn.skipped.len() == i {
                    turn.skipped.push(Skipped {
                        effect: request.effect.clone(),
                        rank: turn.rank,
                        contended: BTreeSet::new(),
                    });
                }
                if delayed {
                    continue;
                }
                turn.skipped[i].protect_contended_slot(
                    &request.resources,
                    &self.usage,
                    &self.limits,
                    &mut priority,
                    hold,
                );
            }
        }
    }
}

impl Skipped {
    /// A job requiring two overlapping pools can otherwise starve when
    /// releases alternate. Once it has actually waited for a pool, protect
    /// its last free slot while a different pool is still full. No protection
    /// is needed in a superset (including the global limit): releasing its
    /// narrower blocker will free both in the same operation.
    fn protect_contended_slot(
        &mut self,
        resources: &Resources,
        usage: &AgentCapacity,
        limits: &AgentLimits,
        priority: &mut BTreeSet<Scope>,
        hold: bool,
    ) {
        let scopes = &resources.scopes;
        if scopes.len() < 2 && !hold {
            return;
        }
        let full: Vec<_> = scopes.iter().filter(|s| usage.count(s).full()).collect();
        if full.is_empty() {
            if hold {
                priority.extend(scopes.iter().cloned());
            }
            return;
        }
        if full.iter().any(|scope| {
            let count = usage.count(scope);
            count.uncertain == count.active
        }) {
            return;
        }
        for previous in &self.contended {
            if full.iter().all(|blocker| !previous.covers(blocker, limits)) {
                priority.insert(previous.clone());
            }
        }
        self.contended.extend(full.into_iter().cloned());
    }
}

impl Scope {
    // Both scopes here match the same captured harness and model.
    fn covers(&self, other: &Self, limits: &AgentLimits) -> bool {
        match (self, other) {
            (Self::Harness(_), Self::Harness(_)) => true,
            (Self::Harness(_), Self::Group(group)) => limits.groups[group].harnesses.len() == 1,
            (Self::Group(group), Self::Harness(_)) => limits.groups[group].models.is_empty(),
            (Self::Group(left), Self::Group(right)) => {
                let (left, right) = (&limits.groups[left], &limits.groups[right]);
                right.harnesses.is_subset(&left.harnesses)
                    && (left.models.is_empty()
                        || !right.models.is_empty() && right.models.is_subset(&left.models))
            }
        }
    }
}

impl AgentCapacityCount {
    fn full(&self) -> bool {
        self.limit.is_some_and(|cap| self.active >= cap.get())
    }
}

impl AgentCapacity {
    fn count(&self, scope: &Scope) -> AgentCapacityCount {
        match scope {
            Scope::Harness(name) => self.harnesses.get(name).copied().unwrap_or_default(),
            Scope::Group(name) => self.groups[name],
        }
    }

    fn available(&self, resources: &Resources, priority: &BTreeSet<Scope>) -> bool {
        resources.scopes.iter().all(|scope| {
            let count = self.count(scope);
            count.limit.is_none_or(|cap| {
                count.active < cap.get()
                    && (count.active + 1 < cap.get() || !priority.contains(scope))
            })
        })
    }

    fn adjust(
        &mut self,
        run: &Run,
        resources: &Resources,
        update: impl Fn(&mut AgentCapacityCount),
    ) {
        update(&mut self.global);
        for scope in &resources.scopes {
            match scope {
                Scope::Harness(harness) => {
                    update(self.harnesses.entry(harness.clone()).or_default())
                }
                Scope::Group(group) => {
                    update(self.groups.get_mut(group).expect("configured group"))
                }
            }
        }
        let running = self.runs.entry(run.system.clone()).or_default();
        running.limit = run.work_limit;
        update(running);
    }

    fn release(&mut self, run: &Run, resources: &Resources) {
        self.adjust(run, resources, |count| count.active -= 1);
        if self.runs[&run.system].active == 0 {
            self.runs.remove(&run.system);
        }
        let count = &self.harnesses[&resources.harness];
        if count.active == 0 && count.limit.is_none() {
            self.harnesses.remove(&resources.harness);
        }
    }
}
