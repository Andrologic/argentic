//! Codex emits cumulative thread counters, sometimes more than once for the
//! same provider response. Keep only the last watermark of a local instance.
use crate::engine::usage::{Counts, ReportedUsage};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

type Instance = (String, String);

#[derive(Default, Clone)]
pub(super) struct Ledger(Arc<Mutex<BTreeMap<Instance, InstanceUsage>>>);

impl Ledger {
    fn update<T>(&self, key: &Instance, f: impl FnOnce(&mut InstanceUsage) -> T) -> T {
        let mut instances = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(instances.entry(key.clone()).or_default())
    }

    pub(super) fn turn(&self, key: &Instance) {
        self.update(key, |state| {
            state.end_turn();
            state.awaiting = true;
        });
    }

    pub(super) fn observe(&self, key: &Instance, thread: &str, turn: &str, params: &Value) {
        if params["threadId"] == thread && params["turnId"] == turn {
            self.update(key, |state| state.observe(&params["tokenUsage"]));
        }
    }

    pub(super) fn finish(&self, key: &Instance) -> ReportedUsage {
        self.update(key, |state| {
            state.end_turn();
            std::mem::take(&mut state.usage)
        })
    }
}

#[derive(Default)]
struct InstanceUsage {
    previous: Option<Counts>,
    awaiting: bool,
    lost_baseline: bool,
    usage: ReportedUsage,
}

impl InstanceUsage {
    fn end_turn(&mut self) {
        if self.awaiting {
            // Do not charge a later activation for an unreported turn.
            self.lost_baseline = true;
            self.usage.partial = true;
            self.awaiting = false;
        }
    }

    fn observe(&mut self, value: &Value) {
        let Some(total) = counts(&value["total"]) else {
            self.usage.partial = true;
            return;
        };
        if self.previous == Some(total) {
            return;
        }
        let advance = match self.previous {
            Some(previous) => delta(total, previous),
            None => Some(total),
        };
        let Some(advance) = advance else {
            // A stale event cannot reset a high watermark, even after a gap.
            self.usage.partial = true;
            return;
        };
        let attributable = if self.lost_baseline {
            // Only the last provider call is attributable after a gap.
            // Do not charge amounts already included in a previous work.
            self.usage.partial = true;
            counts(&value["last"]).filter(|last| delta(advance, *last).is_some())
        } else {
            Some(advance)
        };
        self.previous = Some(total);
        self.awaiting = false;
        self.lost_baseline = false;
        self.usage.record(attributable, None);
    }
}

fn counts(raw: &Value) -> Option<Counts> {
    let counts = Counts {
        input: raw["inputTokens"].as_u64()?,
        output: raw["outputTokens"].as_u64()?,
        read: Some(raw["cachedInputTokens"].as_u64()?),
        write: match raw.get("cacheWriteInputTokens") {
            Some(value) => Some(value.as_u64()?),
            None => None,
        },
        reasoning: Some(raw["reasoningOutputTokens"].as_u64()?),
    }
    .checked()?;
    // At context saturation Codex can synthesize only totalTokens. Its
    // zero-valued breakdown is not evidence of an observed free response.
    if counts.input == 0 && counts.output == 0 && raw["totalTokens"].as_u64().unwrap_or(0) > 0 {
        return None;
    }
    Some(counts)
}

fn delta(total: Counts, previous: Counts) -> Option<Counts> {
    Counts {
        input: total.input.checked_sub(previous.input)?,
        output: total.output.checked_sub(previous.output)?,
        read: Some(total.read?.checked_sub(previous.read?)?),
        write: match (total.write, previous.write) {
            (Some(now), Some(then)) => Some(now.checked_sub(then)?),
            _ => None,
        },
        reasoning: Some(total.reasoning?.checked_sub(previous.reasoning?)?),
    }
    .checked()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    fn usage(input: u64, output: u64, last: u64) -> Value {
        let counts = |i, o| {
            json!({"inputTokens":i,"outputTokens":o,
            "cachedInputTokens":0,"reasoningOutputTokens":0})
        };
        json!({"threadId":"thread","turnId":"turn","tokenUsage":{
            "total":counts(input,output), "last":counts(last,1)
        }})
    }

    #[test]
    fn cumulative_counts_are_owned_once_per_local_activation() {
        let mut synthetic = usage(0, 0, 0);
        synthetic["tokenUsage"]["total"]["totalTokens"] = json!(10000);
        assert!(counts(&synthetic["tokenUsage"]["total"]).is_none());
        let ledger = Ledger::default();
        let key = ("system".into(), "instance".into());
        let next = |input, output, last| {
            ledger.observe(&key, "thread", "turn", &usage(input, output, last))
        };
        ledger.turn(&key);
        ledger.observe(&key, "thread", "other", &usage(100, 50, 3));
        ledger.observe(&key, "other", "turn", &usage(100, 50, 3));
        next(10, 4, 10);
        next(10, 4, 10);
        next(16, 6, 6);
        let first = ledger.finish(&key).entry(Duration::ZERO, false);
        assert_eq!(first["usage"]["inputTokens"], 16);
        assert_eq!(first["usage"]["outputTokens"], 6);
        assert_eq!(first["usage"]["samples"], 2);
        assert!(first["usage"]["costNanoUsd"].is_null());
        ledger.turn(&key);
        next(22, 9, 6);
        let second = ledger.finish(&key).entry(Duration::ZERO, false);
        assert_eq!(second["usage"]["inputTokens"], 6);
        assert_eq!(second["usage"]["outputTokens"], 3);
        assert_eq!(second["usage"]["partial"], false);
        ledger.turn(&key);
        assert!(ledger.finish(&key).entry(Duration::ZERO, false)["usage"]["inputTokens"].is_null());
        ledger.turn(&key);
        next(42, 16, 4);
        next(42, 16, 4);
        next(32, 12, 3);
        next(42, 16, 4);
        let after_gap = ledger.finish(&key).entry(Duration::ZERO, false);
        assert_eq!(after_gap["usage"]["inputTokens"], 4);
        assert_eq!(after_gap["usage"]["outputTokens"], 1);
        assert_eq!(after_gap["usage"]["partial"], true);
        ledger.turn(&key);
        ledger.finish(&key);
        ledger.turn(&key);
        next(35, 14, 3); // regressed total
        next(42, 16, 4); // old watermark
        next(47, 18, 8); // last overlaps an earlier activation
        next(53, 20, 6);
        let bounded = ledger.finish(&key).entry(Duration::ZERO, false);
        assert_eq!(bounded["usage"]["inputTokens"], 6);
        assert_eq!(bounded["usage"]["outputTokens"], 2);
        assert_eq!(bounded["usage"]["partial"], true);
    }
}
