use super::*;
use crate::argentic_core::{
    contract,
    exact::BigInteger,
    native::{a, JsonDecoder},
    resource::encoded_len,
};
pub(crate) fn evaluate_journal(
    state_json: &Value,
    expected_revision: &Value,
    event_json: &Value,
    owner: &Value,
    contract: &Value,
    options: &Value,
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
    evaluate_journal(
        input.get("stateJson"),
        input.get("expectedRevision"),
        input.get("eventJson"),
        &owner,
        &contract,
        &options,
        decoder,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::argentic_core::{native_json::Decoder, resource::MAX_WORK_OUTPUT_DEPTH};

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
}
