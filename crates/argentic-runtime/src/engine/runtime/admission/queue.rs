//! One FIFO turn per run. A turn consumes all required resources atomically
//! or leaves the Start untouched for a subsequent inspection.

use super::{AgentCapacity, AgentCapacityCount, AgentLimits, Candidate, Resources, Run, Scope};
use crate::persistence::{failure, Result};
use std::{
    collections::BTreeSet,
    sync::{Arc, Weak},
};

struct Turn {
    run: Arc<Run>,
    requests: Vec<Candidate>,
    available: usize,
    grant: Option<Candidate>,
    contended: BTreeSet<Scope>,
}

#[derive(Default)]
pub(super) struct Queue {
    limits: Arc<AgentLimits>,
    frozen: bool,
    usage: AgentCapacity,
    turns: Vec<Turn>,
    last: Weak<Run>,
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

    fn position(&self, run: &Arc<Run>) -> Option<usize> {
        self.turns.iter().position(|t| Arc::ptr_eq(&t.run, run))
    }

    pub(super) fn offer(
        &mut self,
        run: &Arc<Run>,
        requests: Vec<Candidate>,
        available: usize,
    ) -> Option<String> {
        if requests.is_empty() {
            self.withdraw(run);
            return None;
        }
        let index = match self.position(run) {
            Some(i) => {
                let turn = &mut self.turns[i];
                if let Some(grant) = turn.grant.take() {
                    if requests[..available]
                        .iter()
                        .any(|r| r.effect == grant.effect)
                    {
                        turn.grant = Some(grant);
                    } else {
                        self.usage.release(run, &grant.resources);
                    }
                }
                if turn.requests[0].effect != requests[0].effect {
                    turn.contended.clear();
                }
                turn.requests = requests;
                turn.available = available;
                i
            }
            None => {
                self.turns.push(Turn {
                    run: run.clone(),
                    requests,
                    available,
                    grant: None,
                    contended: BTreeSet::new(),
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
        let mut turn = self.turns.remove(index);
        let grant = turn.grant.take().ok_or_else(missing)?;
        if turn.requests[0].effect == effect {
            turn.contended.clear();
        }
        turn.requests.retain(|r| r.effect != effect);
        if !turn.requests.is_empty() {
            // Revalidate the local budget and durable outbox before allowing
            // this run another turn. Retain the remainder for reporting.
            turn.available = 0;
            self.turns.push(turn);
        }
        Ok(grant)
    }

    pub(super) fn withdraw(&mut self, run: &Arc<Run>) {
        if let Some(i) = self.position(run) {
            let turn = self.turns.remove(i);
            if let Some(grant) = turn.grant {
                self.retire(run, &grant.resources, false);
            } else if !turn.contended.is_empty() {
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
        // Give other runs first refusal even when the previous winner
        // re-queued before a new contender arrived. No task waits here.
        let mut priority = BTreeSet::new();
        let last = self.last.upgrade().and_then(|run| self.position(&run));
        for index in (0..self.turns.len())
            .filter(|i| Some(*i) != last)
            .chain(last)
        {
            if self.usage.global.full() {
                break;
            }
            let turn = &mut self.turns[index];
            if turn.grant.is_some() || turn.available == 0 {
                continue;
            }
            turn.protect_contended_slot(&self.usage, &self.limits, &mut priority);
            let Some(request) = turn.requests[..turn.available]
                .iter()
                .find(|r| self.usage.available(&r.resources, &priority))
            else {
                continue;
            };
            self.usage
                .adjust(&turn.run, &request.resources, |c| c.active += 1);
            turn.grant = Some(request.clone());
            self.last = Arc::downgrade(&turn.run);
            if Some(index) != caller {
                // Stored permit covers the gap between inspection and select.
                turn.run.wake.notify_one();
            }
        }
    }
}

impl Turn {
    /// A job requiring two overlapping pools can otherwise starve when
    /// releases alternate. Once the head has actually waited for a pool,
    /// protect its last free slot while a different pool is still full.
    /// No slot needs protection in a superset (including the global limit):
    /// releasing its narrower blocker will free both in the same operation.
    fn protect_contended_slot(
        &mut self,
        usage: &AgentCapacity,
        limits: &AgentLimits,
        priority: &mut BTreeSet<Scope>,
    ) {
        let scopes = &self.requests[0].resources.scopes;
        if scopes.len() < 2 {
            return;
        }
        let full: Vec<_> = scopes.iter().filter(|s| usage.count(s).full()).collect();
        if full.is_empty()
            || full.iter().any(|scope| {
                let count = usage.count(scope);
                count.uncertain == count.active
            })
        {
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
