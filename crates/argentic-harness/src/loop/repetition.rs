use std::hash::{DefaultHasher, Hash, Hasher};

use serde_json::Value;

use super::{Failure, Message, ToolCall};

const WARN_AT: u32 = 3;
const WARN_EXCHANGE_AT: u32 = 2;
const STOP_AT: u32 = 5;
pub(super) const PROMPT: &str = "Recent tool attempts have made no progress. Use the results you already have. If a tool failed, correct its arguments or try a different approach. Report the blocker if you cannot proceed.";
pub(super) const SUBMISSION_PROMPT: &str = "Recent tool attempts have made no progress. Use the results you already have. If a tool failed, correct its arguments or try a different approach. Submit the required result when ready, including any blocker.";

#[derive(Default)]
pub(super) struct Repetition {
    calls: Streak,
    exchanges: Streak,
    errors: Streak,
    reads: ReadCycle,
}

#[derive(Default)]
struct Streak {
    last: Option<u64>,
    count: u32,
}

impl Streak {
    fn record(&mut self, fingerprint: Option<u64>) -> u32 {
        self.count = match fingerprint {
            None => 0,
            value if value == self.last => self.count + 1,
            _ => 1,
        };
        self.last = fingerprint;
        self.count
    }
}

#[derive(Default)]
struct ReadCycle {
    // Newest first. Keep only the call and full exchange fingerprints.
    recent: [Option<(u64, u64)>; 4],
    period: Streak,
    since_warning: Option<u32>,
}

impl ReadCycle {
    fn record(&mut self, calls: u64, exchange: u64, mut warn: bool) -> Result<bool, Failure> {
        // Match only the nearest occurrence of these calls. A changing result
        // must break the cycle even when it happens to match an older lap.
        let current = Some((calls, exchange));
        let period = self
            .recent
            .iter()
            .position(|prior| prior.is_some_and(|(key, _)| key == calls))
            .filter(|&index| index > 0 && self.recent[index] == current)
            .map(|index| index as u32 + 1);
        self.recent.rotate_right(1);
        self.recent[0] = current;
        let matches = self.period.record(period.map(u64::from));
        self.since_warning = self.since_warning.map(|age| age.saturating_add(1));
        if let Some(period) = period {
            // The first lap establishes the pattern. Every further turn adds
            // one match. An error streak may have warned within this sequence.
            let turns = period + matches;
            if turns >= STOP_AT * period {
                return Err(Failure::ToolLoop);
            }
            warn |= turns == WARN_AT * period;
            if self.since_warning.is_some_and(|age| age < turns) {
                warn = false;
            }
        }
        if warn {
            self.since_warning = Some(0);
        }
        Ok(warn)
    }
}

impl Repetition {
    pub(super) fn observe(
        &mut self,
        calls: &[ToolCall],
        results: &[Message],
    ) -> Result<bool, Failure> {
        let mut batch = DefaultHasher::new();
        for call in calls {
            call.name.hash(&mut batch);
            match serde_json::from_str::<Value>(&call.arguments) {
                Ok(mut arguments) => {
                    arguments.sort_all_objects();
                    arguments.hash(&mut batch);
                }
                Err(_) => call.arguments.hash(&mut batch),
            }
        }
        let call_key = batch.finish();
        let call_streak = self.calls.record(Some(call_key));
        for (call, result) in calls.iter().zip(results) {
            if let Message::Tool { content, .. } = result {
                // A new handle for the same shell preview is not progress.
                if call.name == "shell" && content.contains("\"output_id\"") {
                    if let Ok(Value::Object(mut page)) = serde_json::from_str(content) {
                        page.remove("output_id");
                        Value::Object(page).hash(&mut batch);
                        continue;
                    }
                }
                content.hash(&mut batch);
            }
        }
        let exchange_key = batch.finish();
        let exchange_streak = self.exchanges.record(Some(exchange_key));

        let mut failures = DefaultHasher::new();
        let all_failed = results.len() == calls.len()
            && calls.iter().zip(results).all(|(call, message)| {
                let Message::Tool { content, .. } = message else {
                    return false;
                };
                let Ok(result) = serde_json::from_str::<Value>(content) else {
                    return false;
                };
                if let Some(error) = result.get("error") {
                    error.hash(&mut failures);
                    return true;
                }
                if call.name == "shell" {
                    if let Some(text) = result["text"].as_str() {
                        if text
                            .lines()
                            .next()
                            .and_then(|line| line.strip_prefix("Exit status: "))
                            .is_some_and(|status| status != "0")
                        {
                            text.hash(&mut failures);
                            return true;
                        }
                    }
                }
                false
            });
        let errors = self.errors.record(all_failed.then(|| failures.finish()));
        if exchange_streak >= STOP_AT {
            return Err(Failure::ToolLoop);
        }
        let warn = exchange_streak == WARN_EXCHANGE_AT
            || (call_streak == WARN_AT && exchange_streak < WARN_EXCHANGE_AT)
            || (errors == WARN_AT && exchange_streak < WARN_EXCHANGE_AT);
        // An identical acknowledgement from a mutation or an external tool
        // can still mean the work advanced. Only cycle through native reads.
        if calls.iter().all(|call| {
            matches!(
                call.name.as_str(),
                "read" | "list" | "glob" | "grep" | crate::tools::SKILL | super::shell_output::TOOL
            )
        }) {
            self.reads.record(call_key, exchange_key, warn)
        } else {
            self.reads = ReadCycle::default();
            Ok(warn)
        }
    }
}
