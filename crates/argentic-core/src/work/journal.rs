use super::*;
use crate::argentic_core::{
    contract,
    exact::BigInteger,
    native::{a, JsonDecoder},
    resource::{encoded_len, work_envelope_bytes},
};
/// `envelope_bytes` is the work envelope every transition input carries
/// (`work_envelope_bytes`).
#[allow(
    clippy::too_many_arguments,
    reason = "A transition binds its journal, event, owner and the work's fixed inputs"
)]
pub(crate) fn evaluate_journal(
    state_json: &Value,
    expected_revision: &Value,
    event_json: &Value,
    owner: &Value,
    contract: &Value,
    options: &Value,
    envelope_bytes: usize,
    decoder: &impl JsonDecoder,
) -> Result<Value> {
    let revision = native_string(expected_revision);
    let revision = revision.utf8().unwrap_or_default();
    let digits = revision.as_str();
    let canonical = digits == "0"
        || !digits.starts_with('0')
            && !digits.is_empty()
            && digits.bytes().all(|b| b.is_ascii_digit());
    if !canonical {
        return plain("Invalid work journal revision.");
    }
    let state = parse(decoder, state_json)?;
    let Some(fields) = state.object() else {
        return plain("Invalid work journal.");
    };
    let events = state.get("events").array();
    if !state.get("format").eq_str("macro-agsdl-work-journal/1")
        || events.is_none()
        || fields
            .iter()
            .any(|(k, _)| !k.eq_str("format") && !k.eq_str("events"))
        || BigInteger::from_canonical_unsigned(digits)
            != Some(BigInteger::from_usize(events.map_or(0, |a| a.len())))
    {
        return plain("Work journal and native revision differ.");
    }
    let mut entries = vec![];
    let mut controller = Controller::new(owner, contract, options)?;
    controller.envelope_bytes = envelope_bytes;
    // What the journal so far takes in a work-broker completion, where it is
    // a JSON string. The controller bounds an accepted result by it.
    controller.journal_bytes =
        encoded_len(r#"{"format":"macro-agsdl-work-journal/1","events":[]}"#, 1);
    for raw in events.unwrap() {
        let Some(fields) = raw.object() else {
            return plain("Invalid work journal entry.");
        };
        if raw.get("eventJson").text().is_none()
            || raw.get("receiptJson").text().is_none()
            || fields
                .iter()
                .any(|(k, _)| !k.eq_str("eventJson") && !k.eq_str("receiptJson"))
        {
            return plain("Invalid work journal entry.");
        }
        let event = parse(decoder, raw.get("eventJson"))?;
        // Replay is strict: every receipt must be the one this engine gives.
        // A journal that accepted a result past a bound added since (for
        // example `MAX_WORK_OUTPUT_DEPTH`) no longer verifies.
        let receipt = controller.dispatch(&event)?;
        if !raw.get("receiptJson").eq_str(&receipt.stringify()) {
            return plain("Work journal receipt cannot be reproduced.");
        }
        let entry = o([
            ("eventJson", raw.get("eventJson").clone()),
            ("receiptJson", raw.get("receiptJson").clone()),
        ]);
        // Each entry also adds a comma; its own delimiters cover it.
        controller.journal_bytes += encoded_len(&entry.stringify(), 1);
        entries.push(entry);
    }
    let event = parse(decoder, event_json)?;
    let receipt = controller.dispatch(&event)?.stringify();
    entries.push(o([
        ("eventJson", event_json.clone()),
        ("receiptJson", s(receipt.clone())),
    ]));
    let journal = o([
        ("format", s("macro-agsdl-work-journal/1")),
        ("events", a(entries)),
    ]);
    Ok(o([
        ("stateJson", s(journal.stringify())),
        ("receiptJson", s(receipt)),
    ]))
}

/// The context is explicit native data, never an application-generated type.
/// This evaluator checks correlation only; the caller supplies native authority.
pub(crate) fn evaluate_host(input: &Value, decoder: &impl JsonDecoder) -> Result<Value> {
    let context = input.get("context");
    access(context, "context.work")?;
    access(context.get("work"), "context.work.agentInstanceId")?;
    if !context.get("work").get("agentInstanceId").truthy() {
        return plain("Work context has no attributed agent instance.");
    }
    access(context.get("owner"), "context.owner.systemStartId")?;
    if !context.get("work").get("agentInstanceId").truthy()
        || !same(
            context.get("owner").get("systemStartId"),
            context.get("work").get("systemStartId"),
        )
    {
        return plain("Work context has no attributed agent instance.");
    }
    let owner = o([
        (
            "systemStartId",
            context.get("owner").get("systemStartId").clone(),
        ),
        (
            "activationId",
            context.get("work").get("activationId").clone(),
        ),
        (
            "agentInstanceId",
            context.get("work").get("agentInstanceId").clone(),
        ),
        ("ownerEpoch", context.get("owner").get("ownerEpoch").clone()),
    ]);
    let event = parse(decoder, input.get("eventJson"))?;
    if event.object().is_none() || !event.has("owner") || !event.has("eventId") {
        return plain("Invalid work event envelope.");
    }
    let event_owner = event.get("owner");
    if !same(event.get("eventId"), input.get("eventId"))
        || event_owner.object().is_none()
        || owner.object().unwrap().iter().any(|(k, v)| {
            !same(v, event_owner.get_text(k)) || matches!(event_owner.get_text(k), Value::Undefined)
        })
    {
        return plain("Work event attribution differs from the native job.");
    }
    let contract = contract::copy(&parse(decoder, input.get("contractJson"))?)?;
    let options = parse(decoder, input.get("optionsJson"))?;
    let envelope = work_envelope_bytes(
        &context.stringify(),
        &text(input.get("contractJson"))?.lossy(),
        &text(input.get("optionsJson"))?.lossy(),
    );
    evaluate_journal(
        input.get("stateJson"),
        input.get("expectedRevision"),
        input.get("eventJson"),
        &owner,
        &contract,
        &options,
        envelope,
        decoder,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::argentic_core::{native_json::Decoder, resource::MAX_WORK_OUTPUT_DEPTH};

    #[test]
    fn replays_a_stored_work_event_with_literal_private_keys() {
        use serde_json::json;

        let owner = json!({
            "systemStartId":"test","activationId":"work",
            "agentInstanceId":"instance","ownerEpoch":"epoch"
        });
        // The extra fields are retained in the journal and ignored by the
        // visible-text transition. The receipt is the pre-upgrade encoding.
        let first = json!({
            "owner":owner,"eventId":"first",
            "event":{"kind":"visibleText","messageId":"msg","textParts":["Working"],
                "$serde_json::private::RawValue":[{"$serde_json::private::RawValue":null}]}
        });
        let input = json!({
            "context":{"owner":{"systemStartId":"test","ownerEpoch":"epoch"},
                       "work":{"systemStartId":"test","activationId":"work","agentInstanceId":"instance"}},
            "contractJson":r#"{"version":"macro-agsdl-agent-work/030","agentJson":"{}","choices":null,"instructionsByChoice":{},"defaultInstructions":"none","maxCorrections":"2","completionCheck":null,"timeoutMs":null,"answerTimeoutMs":null,"planFirst":null}"#,
            "optionsJson":r#"{"checkTimeoutMs":"1000","maxCheckOutputBytes":4096,"enforcedPlanLock":false}"#,
            "stateJson":r#"{"format":"macro-agsdl-work-journal/1","events":[]}"#,
            "expectedRevision":"0","eventId":"first","eventJson":first.to_string()
        });
        let work = |envelope: &serde_json::Value| {
            serde_json::from_str::<serde_json::Value>(
                &crate::calculation::work(&envelope.to_string(), |raw| Ok(raw.to_owned())).unwrap(),
            )
            .unwrap()
        };
        // Build the historical receipt without the two ignored members, then
        // restore the literal event bytes that the old engine could persist.
        let mut baseline = input.clone();
        let mut baseline_event = first.clone();
        baseline_event["event"]
            .as_object_mut()
            .unwrap()
            .remove("$serde_json::private::RawValue");
        baseline["eventJson"] = json!(baseline_event.to_string());
        let baseline = work(&baseline);
        let mut replay = input;
        replay["stateJson"] = json!(json!({
            "format":"macro-agsdl-work-journal/1",
            "events":[{"eventJson":first.to_string(),"receiptJson":baseline["receiptJson"]}]
        })
        .to_string());
        replay["expectedRevision"] = json!("1");
        replay["eventId"] = json!("second");
        replay["eventJson"] = json!(json!({
            "owner":owner,"eventId":"second",
            "event":{"kind":"visibleText","messageId":"msg2","textParts":["Done"]}
        })
        .to_string());
        let replayed = work(&replay);
        let state: serde_json::Value =
            serde_json::from_str(replayed["stateJson"].as_str().unwrap()).unwrap();
        assert_eq!(state["events"].as_array().unwrap().len(), 2);
        assert_eq!(state["events"][0]["eventJson"], first.to_string());
    }

    #[test]
    fn journal_refuses_a_deep_result_accepted_before_the_depth_bound() {
        let decoder = Decoder(|raw| Ok(raw.to_owned()));
        let parse = |raw: &str| decoder.parse(&Text::from(raw)).unwrap();
        let owner = parse(
            r#"{"systemStartId":"test","activationId":"work","agentInstanceId":"instance","ownerEpoch":"epoch"}"#,
        );
        let contract = parse(
            r#"{"version":"macro-agsdl-agent-work/030","agentJson":"{\"results\":{\"data\":{\"required\":true,\"mediaType\":\"application/json\"}}}","choices":null,"instructionsByChoice":{},"defaultInstructions":"none","maxCorrections":"2","completionCheck":null,"timeoutMs":null,"answerTimeoutMs":null,"planFirst":null}"#,
        );
        let options = parse(
            r#"{"checkTimeoutMs":"1000","maxCheckOutputBytes":4096,"enforcedPlanLock":false}"#,
        );
        // Deeper than the bound, but deliverable through a single message.
        let depth = MAX_WORK_OUTPUT_DEPTH;
        let deep = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        let submit = |id: &str, value: &str| {
            o([
                ("owner", owner.clone()),
                ("eventId", s(id)),
                (
                    "event",
                    o([
                        ("kind", s("submit")),
                        ("callId", s(id)),
                        (
                            "argumentsJson",
                            s(format!(r#"{{"results":{{"data":{value}}}}}"#)),
                        ),
                    ]),
                ),
            ])
        };
        let journal = |receipt: &Value| {
            o([
                ("format", s("macro-agsdl-work-journal/1")),
                (
                    "events",
                    a([o([
                        ("eventJson", s(submit("first", &deep).stringify())),
                        ("receiptJson", s(receipt.stringify())),
                    ])]),
                ),
            ])
        };
        let next = |journal: &Value| {
            evaluate_journal(
                &s(journal.stringify()),
                &s("1"),
                &s(submit("second", "0").stringify()),
                &owner,
                &contract,
                &options,
                0,
                &decoder,
            )
        };
        // This engine corrects the submission, and replays that journal.
        let mut current = Controller::new(&owner, &contract, &options).unwrap();
        let corrected = current.dispatch(&submit("first", &deep)).unwrap();
        assert!(
            corrected.get("decision").get("kind").eq_str("correction"),
            "{}",
            corrected.stringify()
        );
        let replayed = next(&journal(&corrected)).unwrap();
        let receipt = replayed.get("receiptJson").text().unwrap().lossy();
        assert!(receipt.contains(r#""kind":"accepted""#), "{receipt}");
        // An engine before the bound accepted the same submission. Nothing in
        // the journal proves which engine wrote that receipt, so replay
        // refuses it instead of trusting an acceptance past the bound.
        let mut shallow = Controller::new(&owner, &contract, &options).unwrap();
        let accepted = shallow.dispatch(&submit("first", "0")).unwrap();
        assert!(
            accepted.get("decision").get("kind").eq_str("accepted"),
            "{}",
            accepted.stringify()
        );
        let accepted = parse(
            &accepted
                .stringify()
                .replace(r#"\"data\":0}"#, &format!(r#"\"data\":{deep}}}"#)),
        );
        assert!(accepted
            .get("decision")
            .get("output")
            .get("resultsJson")
            .text()
            .unwrap()
            .lossy()
            .contains(&deep));
        assert!(next(&journal(&accepted)).is_err());
    }

    #[test]
    fn a_result_too_large_for_the_work_transport_is_corrected_by_the_model() {
        use crate::argentic_core::resource::{encoded_len, MAX_WORK_TRANSITION_BYTES};
        let decoder = Decoder(|raw| Ok(raw.to_owned()));
        let parse = |raw: &str| decoder.parse(&Text::from(raw)).unwrap();
        let owner = parse(
            r#"{"systemStartId":"test","activationId":"work","agentInstanceId":"instance","ownerEpoch":"epoch"}"#,
        );
        let contract = parse(
            r#"{"version":"macro-agsdl-agent-work/030","agentJson":"{\"results\":{\"data\":{\"required\":true,\"mediaType\":\"application/json\"}}}","choices":null,"instructionsByChoice":{},"defaultInstructions":"none","maxCorrections":"2","completionCheck":null,"timeoutMs":null,"answerTimeoutMs":null,"planFirst":null}"#,
        );
        let options = parse(
            r#"{"checkTimeoutMs":"1000","maxCheckOutputBytes":4096,"enforcedPlanLock":false}"#,
        );
        let event = |id: &str, event: Value| {
            o([
                ("owner", owner.clone()),
                ("eventId", s(id)),
                ("event", event),
            ])
        };
        let submit = |id: &str, bytes: usize| {
            event(
                id,
                o([
                    ("kind", s("submit")),
                    ("callId", s(id)),
                    (
                        "argumentsJson",
                        s(format!(
                            r#"{{"results":{{"data":"{}"}}}}"#,
                            "x".repeat(bytes)
                        )),
                    ),
                ]),
            )
        };
        let ended = event(
            "ended",
            o([
                ("kind", s("physicalEnded")),
                ("providerEnded", Value::Bool(true)),
                ("effectsEnded", Value::Bool(true)),
            ]),
        );
        // One transition, and the size of the completion the runtime's work
        // broker would carry (`stateJson` and `receiptJson` as JSON strings).
        let transition = |state: &str, revision: usize, event: &Value| {
            let next = evaluate_journal(
                &s(state),
                &s(revision.to_string()),
                &s(event.stringify()),
                &owner,
                &contract,
                &options,
                0,
                &decoder,
            )
            .unwrap();
            let state = next.get("stateJson").text().unwrap().lossy();
            let receipt = next.get("receiptJson").text().unwrap().lossy();
            let bytes = encoded_len(&state, 1) + encoded_len(&receipt, 1);
            (state, parse(&receipt).get("decision").clone(), bytes)
        };
        let empty = r#"{"format":"macro-agsdl-work-journal/1","events":[]}"#;
        let size_correction = |decision: &Value| {
            decision.get("kind").eq_str("correction")
                && decision
                    .get("diagnostics")
                    .array()
                    .is_some_and(|d| d.len() == 1 && d[0].get("rule").eq_str("SIZE"))
        };
        // A result accepted immediately is journaled in its event, in the
        // accepted and finished receipts, and returned once more. About 3 MB
        // used to give a completion beyond the transport, which the work
        // broker refused before commit, interrupting the run.
        let (_, decision, _) = transition(empty, 0, &submit("large", 3_000_000));
        assert!(
            size_correction(&decision),
            "{}",
            decision.get("kind").stringify()
        );
        // A result that fits is accepted, and its largest transition, the
        // physical end, stays within the transport.
        let (state, decision, _) = transition(empty, 0, &submit("fits", 1_500_000));
        assert!(decision.get("kind").eq_str("accepted"));
        let (_, decision, bytes) = transition(&state, 1, &ended);
        assert!(decision.get("kind").eq_str("finished"));
        assert!(bytes < MAX_WORK_TRANSITION_BYTES, "{bytes}");
        // Corrected submissions stay in the journal, so they reduce what a
        // later submission may add.
        let (state, decision, _) = transition(empty, 0, &submit("first", 3_000_000));
        assert!(size_correction(&decision));
        let (state, decision, _) = transition(&state, 1, &submit("second", 1_500_000));
        assert!(
            size_correction(&decision),
            "{}",
            decision.get("kind").stringify()
        );
        let (state, decision, _) = transition(&state, 2, &submit("third", 300_000));
        assert!(decision.get("kind").eq_str("accepted"));
        let (_, decision, bytes) = transition(&state, 3, &ended);
        assert!(decision.get("kind").eq_str("finished"));
        assert!(bytes < MAX_WORK_TRANSITION_BYTES, "{bytes}");
    }

    /// The work transitions one host submits, with the host's journal guard:
    /// an event that cannot enter the journal is replaced by a stop with
    /// `OUTPUT_LIMIT` (see `work_event_fits`).
    struct Work {
        owner: Value,
        contract: Value,
        options: Value,
        state: String,
        revision: usize,
        /// Largest transition input and result, as the work broker measures
        /// them (`stateJson` with `eventJson`, `stateJson` with `receiptJson`).
        largest: usize,
        /// Whether the host guard applies (`work_event_fits`).
        guard: bool,
        /// The context, contract and options every transition input carries
        /// (`work_envelope_bytes`).
        envelope: usize,
    }
    impl Work {
        fn new() -> Self {
            Self::with_description(0)
        }
        /// A work whose agent has a description of `bytes` bytes, which the
        /// submission contract carries to every transition.
        fn with_description(bytes: usize) -> Self {
            use crate::argentic_core::resource::encoded_len;
            let decoder = Decoder(|raw| Ok(raw.to_owned()));
            let parse = |raw: &str| decoder.parse(&Text::from(raw)).unwrap();
            let agent = format!(
                r#"{{"description":"{}","results":{{"data":{{"required":true,"mediaType":"application/json"}}}}}}"#,
                "d".repeat(bytes)
            );
            let contract = o([
                ("version", s("macro-agsdl-agent-work/030")),
                ("agentJson", s(agent)),
                ("choices", Value::Null),
                ("instructionsByChoice", o([])),
                ("defaultInstructions", s("none")),
                ("maxCorrections", s("2")),
                ("completionCheck", Value::Null),
                ("timeoutMs", Value::Null),
                ("answerTimeoutMs", Value::Null),
                ("planFirst", Value::Null),
            ]);
            let options =
                r#"{"checkTimeoutMs":"1000","maxCheckOutputBytes":4096,"enforcedPlanLock":false}"#;
            let context = r#"{"owner":{"systemStartId":"test","ownerEpoch":"epoch"},"work":{"systemStartId":"test","flowInvocationId":"flow","activationId":"work","step":["task"],"agentInstanceId":"instance"},"permissionsJson":"{}","scopeJson":"{}","registryVersion":"registry"}"#;
            Self {
                owner: parse(
                    r#"{"systemStartId":"test","activationId":"work","agentInstanceId":"instance","ownerEpoch":"epoch"}"#,
                ),
                envelope: context.len()
                    + encoded_len(&contract.stringify(), 1)
                    + encoded_len(options, 1),
                contract,
                options: parse(options),
                state: r#"{"format":"macro-agsdl-work-journal/1","events":[]}"#.into(),
                revision: 0,
                largest: 0,
                guard: true,
            }
        }
        /// Submit `event` as the host does and return the decision.
        fn emit(&mut self, id: &str, event: Value) -> Value {
            use crate::argentic_core::resource::{encoded_len, work_event_fits};
            let decoder = Decoder(|raw| Ok(raw.to_owned()));
            let envelope = |event: Value| {
                o([
                    ("owner", self.owner.clone()),
                    ("eventId", s(id)),
                    ("event", event),
                ])
                .stringify()
            };
            let mut event_json = envelope(event);
            if self.guard && !work_event_fits(&self.state, &event_json, self.envelope) {
                event_json = envelope(o([("kind", s("stop")), ("reason", s("OUTPUT_LIMIT"))]));
            }
            let input = encoded_len(&self.state, 1) + encoded_len(&event_json, 1) + self.envelope;
            let next = evaluate_journal(
                &s(self.state.clone()),
                &s(self.revision.to_string()),
                &s(event_json),
                &self.owner,
                &self.contract,
                &self.options,
                self.envelope,
                &decoder,
            )
            .unwrap();
            self.state = next.get("stateJson").text().unwrap().lossy();
            self.revision += 1;
            let receipt = next.get("receiptJson").text().unwrap().lossy();
            let result = encoded_len(&self.state, 1) + encoded_len(&receipt, 1);
            self.largest = self.largest.max(input).max(result);
            decoder
                .parse(&Text::from(receipt.as_str()))
                .unwrap()
                .get("decision")
                .clone()
        }
        fn submit(&mut self, id: &str, bytes: usize) -> Value {
            self.emit(
                id,
                o([
                    ("kind", s("submit")),
                    ("callId", s(id)),
                    (
                        "argumentsJson",
                        s(format!(
                            r#"{{"results":{{"data":"{}"}}}}"#,
                            "x".repeat(bytes)
                        )),
                    ),
                ]),
            )
        }
        fn text(&mut self, id: &str, bytes: usize) -> Value {
            self.emit(
                id,
                o([
                    ("kind", s("visibleText")),
                    ("messageId", s(id)),
                    ("textParts", a([s("y".repeat(bytes))])),
                ]),
            )
        }
        fn end(&mut self) -> Value {
            self.emit(
                "ended",
                o([
                    ("kind", s("physicalEnded")),
                    ("providerEnded", Value::Bool(true)),
                    ("effectsEnded", Value::Bool(true)),
                ]),
            )
        }
    }

    fn rule(decision: &Value) -> String {
        decision
            .get("diagnostics")
            .array()
            .and_then(|d| d.first().map(|d| d.get("rule").stringify()))
            .unwrap_or_default()
    }

    #[test]
    fn corrected_submissions_that_fill_the_journal_fail_the_work() {
        use crate::argentic_core::resource::MAX_WORK_TRANSITION_BYTES;
        // Two submissions too large to accept, each corrected with SIZE when
        // it is the only one in the journal, then a small one. The second
        // used to be journaled too, and the third transition exceeded the
        // work transport: the broker refused it and the run was interrupted.
        let mut work = Work::new();
        let first = work.submit("first", 4_000_000);
        assert_eq!(rule(&first), r#""SIZE""#, "{}", first.stringify());
        let second = work.submit("second", 3_980_000);
        assert!(
            second.get("kind").eq_str("stopping"),
            "{}",
            second.stringify()
        );
        assert!(second.get("code").eq_str("OUTPUT_LIMIT"));
        let third = work.submit("third", 100_000);
        assert!(
            third.get("kind").eq_str("stopping"),
            "{}",
            third.stringify()
        );
        let end = work.end();
        assert!(end.get("kind").eq_str("finished"), "{}", end.stringify());
        assert!(end.get("outcome").eq_str("failure"));
        assert!(end.get("code").eq_str("OUTPUT_LIMIT"));
        assert!(work.largest < MAX_WORK_TRANSITION_BYTES, "{}", work.largest);

        // The controller decides the same when the host gives it the second
        // submission anyway, and replay reproduces that decision.
        let mut work = Work::new();
        work.guard = false;
        assert_eq!(rule(&work.submit("first", 4_000_000)), r#""SIZE""#);
        let second = work.submit("second", 3_980_000);
        assert!(
            second.get("code").eq_str("OUTPUT_LIMIT"),
            "{}",
            second.stringify()
        );
        assert!(work.end().get("code").eq_str("OUTPUT_LIMIT"));

        // A single SIZE correction still lets the model submit a smaller result.
        let mut work = Work::new();
        assert_eq!(rule(&work.submit("first", 3_000_000)), r#""SIZE""#);
        assert!(work
            .submit("second", 100_000)
            .get("kind")
            .eq_str("accepted"));
        assert!(work.end().get("outcome").eq_str("success"));
        assert!(work.largest < MAX_WORK_TRANSITION_BYTES, "{}", work.largest);
    }

    #[test]
    fn visible_text_that_would_overflow_the_final_output_fails_the_work() {
        use crate::argentic_core::resource::MAX_WORK_TRANSITION_BYTES;
        // An accepted result near the bound, then visible text the final
        // output copies: the physical end used to exceed the work transport.
        let mut work = Work::new();
        let accepted = work.submit("result", 1_740_000);
        assert!(
            accepted.get("kind").eq_str("accepted"),
            "{}",
            rule(&accepted)
        );
        let text = work.text("late", 400_000);
        assert!(text.get("kind").eq_str("stopping"), "{}", text.stringify());
        assert!(text.get("code").eq_str("OUTPUT_LIMIT"));
        let end = work.end();
        assert!(end.get("outcome").eq_str("failure"), "{}", end.stringify());
        assert!(end.get("code").eq_str("OUTPUT_LIMIT"));
        assert!(work.largest < MAX_WORK_TRANSITION_BYTES, "{}", work.largest);

        // Smaller text after the same result is still delivered.
        let mut work = Work::new();
        assert!(work
            .submit("result", 1_740_000)
            .get("kind")
            .eq_str("accepted"));
        assert!(work.text("late", 1_000).get("kind").eq_str("waiting"));
        let end = work.end();
        assert!(end.get("outcome").eq_str("success"), "{}", end.stringify());
        assert!(work.largest < MAX_WORK_TRANSITION_BYTES, "{}", work.largest);
    }

    #[test]
    fn the_output_limit_stop_fits_beside_a_large_submission_contract() {
        use crate::argentic_core::resource::MAX_WORK_TRANSITION_BYTES;
        // Every transition input carries the submission contract, here with
        // a 1,250,000-byte agent description. Two visible texts of quotes,
        // which the journal nests once more than the event, fill it to about
        // 6.9 MB, then a third does not fit: the stop that replaces it, and
        // the physical end, must still fit with the contract. They used to
        // exceed the transport, so the work broker refused them and the work
        // could not fail with OUTPUT_LIMIT.
        let mut work = Work::with_description(1_250_000);
        let mut stopped = false;
        for (id, text) in [
            ("a", "\"".repeat(430_000)),
            ("b", "\"".repeat(430_000)),
            ("c", "y".repeat(200_000)),
        ] {
            let decision = work.emit(
                id,
                o([
                    ("kind", s("visibleText")),
                    ("messageId", s(id)),
                    ("textParts", a([s(text)])),
                ]),
            );
            stopped |= decision.get("kind").eq_str("stopping");
            assert!(
                work.largest <= MAX_WORK_TRANSITION_BYTES,
                "{id}: {}",
                work.largest
            );
        }
        assert!(stopped);
        let end = work.end();
        assert!(end.get("kind").eq_str("finished"), "{}", end.stringify());
        assert!(
            end.get("code").eq_str("OUTPUT_LIMIT"),
            "{}",
            end.stringify()
        );
        assert!(
            work.largest <= MAX_WORK_TRANSITION_BYTES,
            "{}",
            work.largest
        );

        // At the largest envelope a host admits, the first event's stop and
        // the physical end still fit.
        use crate::argentic_core::resource::MAX_WORK_ENVELOPE_BYTES;
        let base = Work::new().envelope;
        let mut work = Work::with_description(MAX_WORK_ENVELOPE_BYTES - base);
        assert_eq!(work.envelope, MAX_WORK_ENVELOPE_BYTES);
        let text = work.text("first", 100_000);
        assert!(
            text.get("code").eq_str("OUTPUT_LIMIT"),
            "{}",
            text.stringify()
        );
        let end = work.end();
        assert!(end.get("kind").eq_str("finished"), "{}", end.stringify());
        assert!(
            end.get("code").eq_str("OUTPUT_LIMIT"),
            "{}",
            end.stringify()
        );
        assert!(
            work.largest <= MAX_WORK_TRANSITION_BYTES,
            "{}",
            work.largest
        );
    }
}
