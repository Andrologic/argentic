//! A turn can still send measurements and requests while Codex interrupts it.
use super::{missing, steer::SteerContext030, usage::Ledger};
use crate::{
    agsdl_host_codex::protocol::{required, Client},
    agsdl_host_diagnostics030::turn_error,
    engine::runtime::admission::RetrySignal,
    persistence::Result,
};
use serde_json::{json, Value};
use std::collections::BTreeSet;

pub(super) struct TurnSignals<'a> {
    usage: &'a Ledger,
    key: &'a (String, String),
    pub(super) thread: &'a str,
    pub(super) turn: &'a str,
    retry: RetrySignal,
    pub(super) failure: Option<&'static str>,
}

impl<'a> TurnSignals<'a> {
    pub(super) fn new(
        usage: &'a Ledger,
        key: &'a (String, String),
        thread: &'a str,
        turn: &'a str,
        context: Option<&SteerContext030>,
    ) -> Self {
        Self {
            usage,
            key,
            thread,
            turn,
            retry: context.map(|c| c.retry.clone()).unwrap_or_default(),
            failure: None,
        }
    }

    pub(super) fn observe(&mut self, event: &Value) -> Result<bool> {
        if event.get("id").is_some() {
            return Ok(false);
        }
        let params = &event["params"];
        match event["method"].as_str() {
            Some("thread/tokenUsage/updated") => {
                self.usage.observe(self.key, self.thread, self.turn, params);
            }
            Some("error") => {
                if params["threadId"] != self.thread || params["turnId"] != self.turn {
                    return Err(missing("errorOwner"));
                }
                if params["willRetry"] == true && params["error"].is_object() {
                    self.retry.report();
                }
                // A retry is not terminal. Keep only the fixed diagnostic category.
                self.failure = Some(turn_error(&params["error"]));
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    pub(super) fn register_skill<'e>(
        &self,
        event: &'e Value,
        requests: &mut BTreeSet<String>,
    ) -> Result<&'e Value> {
        let params = &event["params"];
        if required(params, "threadId")? != self.thread || required(params, "turnId")? != self.turn
        {
            return Err(missing("skillOwner"));
        }
        if !requests.insert(format!("tool:{}", event["id"]))
            || !requests.insert(format!("call:{}", required(params, "callId")?))
        {
            return Err(missing("duplicateSkillCall"));
        }
        Ok(params)
    }

    /// Return true only on the matching terminal notification. An interrupt
    /// RPC reply does not close the turn. Never load a skill or grant an action.
    pub(super) async fn interrupted(
        &mut self,
        client: &mut Client,
        event: &Value,
        requests: &mut BTreeSet<String>,
    ) -> Result<bool> {
        if self.observe(event)? {
            return Ok(false);
        }
        let params = &event["params"];
        if event.get("id").is_none()
            && event["method"] == "turn/completed"
            && params["threadId"] == self.thread
            && params["turn"]["id"] == self.turn
            && matches!(
                params["turn"]["status"].as_str(),
                Some("completed" | "interrupted" | "failed")
            )
        {
            client.check_auth_current().await?;
            return Ok(true);
        }
        if event.get("id").is_some() && event.get("method").is_some() {
            let reply = match event["method"].as_str() {
                Some("item/tool/call") => {
                    self.register_skill(event, requests)?;
                    json!({"success": false, "contentItems": [{
                        "type": "inputText", "text": "The turn was interrupted. No skill was loaded."
                    }]})
                }
                Some(
                    "item/commandExecution/requestApproval" | "item/fileChange/requestApproval",
                ) => {
                    json!({"decision":"decline"})
                }
                Some("item/permissions/requestApproval") => json!({"permissions":{}}),
                _ => return Err(missing("approvalMethod")),
            };
            client.answer_request030(event["id"].clone(), reply).await?;
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skill_calls_must_match_the_active_turn_and_both_ids_must_be_fresh() {
        let ledger = Ledger::default();
        let key = ("system".into(), "worker".into());
        let signals = TurnSignals::new(&ledger, &key, "thread", "turn", None);
        let mut requests = BTreeSet::new();
        let call = |id, thread, turn, call| {
            json!({"id":id,"method":"item/tool/call","params":{
                "threadId":thread,"turnId":turn,"callId":call,"tool":"agsdl_load_skill"
            }})
        };
        for event in [
            call(1, "other", "turn", "one"),
            call(1, "thread", "other", "one"),
        ] {
            let err = signals.register_skill(&event, &mut requests).unwrap_err();
            assert_eq!(err.pointer, "skillOwner");
        }
        signals
            .register_skill(&call(1, "thread", "turn", "one"), &mut requests)
            .unwrap();
        for event in [
            call(1, "thread", "turn", "two"),
            call(2, "thread", "turn", "one"),
        ] {
            let err = signals.register_skill(&event, &mut requests).unwrap_err();
            assert_eq!(err.pointer, "duplicateSkillCall");
        }
    }
}
