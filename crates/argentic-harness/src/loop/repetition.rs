use std::hash::{DefaultHasher, Hash, Hasher};

use serde_json::Value;

use super::{Failure, Message, SUBMIT_RESULT};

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

impl Repetition {
    pub(super) fn observe(
        &mut self,
        response: &Message,
        results: &[Message],
    ) -> Result<bool, Failure> {
        let Message::Assistant { calls, .. } = response else {
            unreachable!("tool results follow an assistant message");
        };
        // The submission controller has its own correction budget and can
        // accept a later submission even if the arguments have not changed.
        if calls.iter().any(|call| call.name == SUBMIT_RESULT) {
            *self = Self::default();
            return Ok(false);
        }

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
        let call_streak = self.calls.record(Some(batch.finish()));
        for result in results {
            if let Message::Tool { content, .. } = result {
                content.hash(&mut batch);
            }
        }
        let exchange_streak = self.exchanges.record(Some(batch.finish()));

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
            Err(Failure::ToolLoop)
        } else {
            Ok(exchange_streak == WARN_EXCHANGE_AT
                || (call_streak == WARN_AT && exchange_streak < WARN_EXCHANGE_AT)
                || (errors == WARN_AT && exchange_streak < WARN_EXCHANGE_AT))
        }
    }
}
