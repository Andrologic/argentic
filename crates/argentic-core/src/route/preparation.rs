//! Preparation of the reducer-selected route. Captured facts are inputs, never
//! permission to read content, execute calls, or commit a route.
use crate::argentic_core::{
    calls_data::{self as c, Error, Result},
    exact::{self, Value as E},
    messages::{
        self,
        captured::{CapturedOccurrences, CapturedReceipts},
        CapturedContent,
    },
    native::{self, a, o, s, Value},
    resource::{
        json_depth, message_depth_excess, ByteCount, MAX_ROUTE_RESULT_BYTES, MAX_SOURCE_JSON_DEPTH,
    },
    route::{
        self, Expansion, ItemContext, RouteSource, RouteTarget, Scope, ScopeStep, TargetBatch,
    },
};
use std::collections::{HashMap, HashSet};
/// Encoded length of a native value, counted without building the text.
fn json_len(v: &Value) -> usize {
    let mut count = ByteCount::default();
    v.stringify_to(&mut count).expect("counting never fails");
    count.0
}
fn depth_limit<T>(what: &str) -> Result<T> {
    c::fail(
        "INPUT_LIMIT",
        "",
        &format!(
            "{what} nests {MAX_SOURCE_JSON_DEPTH} or more levels; route JSON must stay below that depth."
        ),
    )
}
/// Attribute a prepared result that exceeds a transport limit to its target
/// so the target's error handling applies.
fn result_limit(ordinal: usize, fanout: bool, message: String) -> Result<Value> {
    Ok(o([
        ("kind", s("failed")),
        ("targetOrdinal", number(ordinal)),
        (
            "error",
            o([
                (
                    "code",
                    s(if fanout {
                        "FANOUT_LIMIT"
                    } else {
                        "OUTPUT_LIMIT"
                    }),
                ),
                ("message", s(message)),
                ("details", a([])),
            ]),
        ),
    ]))
}
fn result_size_limit(ordinal: usize, fanout: bool) -> Result<Value> {
    result_limit(
        ordinal,
        fanout,
        format!("Prepared route result exceeds the limit of {MAX_ROUTE_RESULT_BYTES} bytes."),
    )
}
fn get<'a>(v: &'a E, k: &str) -> Option<&'a E> {
    v.as_object().and_then(|o| o.get(k))
}
fn field<'a>(v: &'a E, k: &str) -> Result<&'a E> {
    get(v, k).ok_or_else(|| {
        crate::argentic_core::error::Failure::new("INVALID_RECORD", "", "Expected an object.")
            .into()
    })
}
fn list(v: Option<&E>) -> Result<&[E]> {
    Ok(exact::list(v, "")?)
}
fn txt(v: Option<&E>) -> Result<&str> {
    Ok(exact::text(v, "")?)
}
fn eq_native(e: Option<&E>, v: &Value) -> bool {
    e.is_some_and(|e| exact::decode(&v.stringify()).is_ok_and(|v| exact::equal(e, &v)))
}
fn correlation<T>(p: &str, message: &str) -> Result<T> {
    c::fail("CORRELATION", p, message)
}

/// A delayed route may attest a producer from an earlier step. Follow only the
/// selected producer route, ordinary waits and outward composition exits. No
/// intervening work can grant the authority of the original producer.
fn reaches_wait(
    plan: &E,
    destination: &E,
    producer: &E,
    output_json: &Value,
    error: bool,
) -> Result<bool> {
    if get(field(plan, "versions")?, "contract").and_then(E::as_str) != Some(crate::AGSDL_070) {
        return Ok(false);
    }
    let output = c::decode(output_json)?;
    let key = if error {
        None
    } else {
        match txt(get(producer, "type"))? {
            "agent" | "approval" => get(&output, "choice").and_then(E::as_str),
            "call" | "join" => get(&output, "outcome").and_then(E::as_str),
            _ => return Ok(false),
        }
    };
    let address = field(producer, "address")?;
    let destination = field(destination, "address")?;
    let mut waits = HashSet::new();
    for step in list(get(plan, "steps"))? {
        if get(step, "type").and_then(E::as_str) == Some("wait") {
            waits.insert(exact::encode(field(step, "address")?));
        }
    }
    let mut routes = HashMap::new();
    let mut todo = Vec::new();
    for route in list(get(plan, "routes"))? {
        let step = field(route, "source")?;
        let kind = txt(get(route, "kind"))?;
        let choice = get(route, "key").and_then(E::as_str);
        if kind == "normal"
            && routes
                .insert((exact::encode(step), choice), route)
                .is_some()
        {
            return correlation("", "Ambiguous wait continuation.");
        }
        if kind == (if error { "error" } else { "normal" })
            && exact::equal(step, address)
            && (choice.is_none() || choice == key)
        {
            todo.push(route);
        }
    }
    if todo.len() != 1 {
        return Ok(false);
    }
    let mut visited = HashSet::new();
    while let Some(route) = todo.pop() {
        for target in list(get(route, "targets"))? {
            let continuation = match txt(get(target, "kind"))? {
                "step" => {
                    let step = field(target, "address")?;
                    if exact::equal(step, destination) {
                        return Ok(true);
                    }
                    let step = exact::encode(step);
                    if !waits.contains(&step) {
                        continue;
                    }
                    (step, None)
                }
                "output" => (
                    exact::encode(field(target, "scope")?),
                    Some(txt(get(target, "name"))?),
                ),
                _ => return Ok(false),
            };
            if let Some(next) = routes.get(&continuation) {
                if visited.insert(continuation) {
                    todo.push(*next);
                }
            }
        }
    }
    Ok(false)
}

fn remap(e: Error, codes: &[&str]) -> Error {
    match e {
        Error::Failure(mut e) if codes.contains(&e.code) => {
            e.code = "CORRELATION";
            Error::Failure(e)
        }
        e => e,
    }
}
pub(crate) fn prepare_flow_route(
    input: &Value,
    content: &mut CapturedOccurrences,
    decoder: &impl native::JsonDecoder,
) -> Result<Value> {
    prepare(input, content, decoder).map_err(|e| {
        remap(
            e,
            &[
                "PARSE",
                "INVALID_RECORD",
                "REFERENCE",
                "DUPLICATE",
                "ROUTES",
                "MESSAGE_PATH",
            ],
        )
    })
}
fn prepare(
    input: &Value,
    content: &mut CapturedOccurrences,
    decoder: &impl native::JsonDecoder,
) -> Result<Value> {
    let reference = input.get("reference").get("route");
    let producer = input.get("producer");
    let source = input.get("source");
    let receipt = input.get("nativeReceiptId");
    if !receipt.truthy()
        || !producer.get("activationId").truthy()
        || !native::equal(source.get("terminalId"), producer.get("activationId"))
        || !native::equal(source.get("outputJson"), producer.get("outputJson"))
        || !native::equal(source.get("producerStep"), producer.get("step"))
    {
        return correlation("", "Producer and attested source disagree.");
    }
    let plan = c::decode(input.get("planJson"))?;
    let run_input = get(&plan, "runInputJson")
        .and_then(E::as_str)
        .map(exact::decode)
        .transpose()?;
    exact::record(Some(&plan), "")?;
    if get(&plan, "format").and_then(E::as_str) != Some("macro-agsdl-compiled-plan/2") {
        return correlation("", "Expected a captured 0.3 plan.");
    }
    let steps = list(get(&plan, "steps"))?;
    for step in steps {
        exact::record(Some(step), "")?;
    }
    let source_step = steps
        .iter()
        .find(|step| eq_native(get(step, "address"), reference.get("source")));
    let producer_step = steps
        .iter()
        .find(|step| eq_native(get(step, "address"), producer.get("step")));
    let (Some(source_step), Some(producer_step)) = (source_step, producer_step) else {
        return correlation("", "The captured producer is not a declared step.");
    };
    if !eq_native(get(producer_step, "type"), producer.get("kind"))
        || !producer.get("step").truthy()
    {
        return correlation("", "The captured producer is not a declared step.");
    }
    let direct = native::equal(reference.get("source"), producer.get("step"));
    let compose = get(source_step, "type").and_then(E::as_str) == Some("compose")
        && match (
            producer.get("step").array(),
            reference.get("source").array(),
        ) {
            (Some(p), Some(r)) => {
                p.len() > r.len() && r.iter().zip(p).all(|(a, b)| native::equal(a, b))
            }
            _ => false,
        };
    let delay = get(source_step, "type").and_then(E::as_str) == Some("wait")
        && reference.get("kind").eq_str("normal");
    if if delay {
        !reaches_wait(
            &plan,
            source_step,
            producer_step,
            producer.get("outputJson"),
            source.get("kind").eq_str("error"),
        )?
    } else {
        !direct && !compose
    } {
        return correlation("", "The producer is outside the selected route.");
    }
    if if reference.get("kind").eq_str("error") {
        !source.get("kind").eq_str("error")
    } else {
        !native::equal(source.get("kind"), producer.get("kind"))
            && !((compose || delay) && source.get("kind").eq_str("error"))
    } {
        return correlation("", "Producer kind contradicts the selected route.");
    }
    if source.get("kind").eq_str("agent")
        && (get(producer_step, "agent").and_then(E::as_str).is_none()
            || !eq_native(get(producer_step, "agent"), source.get("producerAgent")))
    {
        return correlation("", "The agent does not match the captured producer.");
    }
    if source.get("kind").eq_str("approval") {
        let output = c::decode(producer.get("outputJson"))?;
        exact::record(Some(&output), "")?;
        if matches!(producer.get("messageJson"), Value::Null) {
            return correlation("", "Approval output differs from its received message.");
        }
        let message = c::decode(producer.get("messageJson"))?;
        if !get(&output, "message").is_some_and(|value| exact::equal(value, &message)) {
            return correlation("", "Approval output differs from its received message.");
        }
    }
    let routes = list(get(&plan, "routes"))?;
    for r in routes {
        exact::record(Some(r), "")?;
    }
    let routes = routes
        .iter()
        .filter(|r| {
            eq_native(get(r, "source"), reference.get("source"))
                && eq_native(get(r, "kind"), reference.get("kind"))
                && eq_native(get(r, "key"), reference.get("key"))
        })
        .collect::<Vec<_>>();
    if routes.len() != 1 {
        return correlation(
            "",
            "Selected route is missing or ambiguous in the captured plan.",
        );
    }
    if direct
        && reference.get("kind").eq_str("normal")
        && !matches!(reference.get("key"), Value::Null)
    {
        let output = c::decode(producer.get("outputJson"))?;
        exact::record(Some(&output), "")?;
        let kind = producer.get("kind");
        let field = if kind.eq_str("agent") || kind.eq_str("approval") {
            Some("choice")
        } else if kind.eq_str("call") || kind.eq_str("join") {
            Some("outcome")
        } else {
            None
        };
        if field.is_some_and(|field| !eq_native(get(&output, field), reference.get("key"))) {
            return correlation(
                "",
                "The selected route key contradicts the accepted output.",
            );
        }
    }
    let route = routes[0];
    let scope_address = list(get(source_step, "scope"))?
        .iter()
        .map(|v| txt(Some(v)).map(str::to_owned))
        .collect::<Result<Vec<_>>>()?;
    let scopes = list(get(&plan, "scopes"))?;
    for scope in scopes {
        exact::record(Some(scope), "")?;
    }
    let address = route::array(&scope_address);
    let matching = scopes
        .iter()
        .filter(|scope| get(scope, "address").is_some_and(|v| exact::equal(v, &address)))
        .collect::<Vec<_>>();
    if matching.len() != 1 {
        return correlation("", "Captured route scope is missing or ambiguous.");
    }
    let scope = Scope {
        prefix: scope_address.clone(),
        outputs: Some(
            list(get(matching[0], "outputs"))?
                .iter()
                .map(|v| txt(Some(v)).map(str::to_owned))
                .collect::<Result<_>>()?,
        ),
        steps: steps
            .iter()
            .filter(|step| get(step, "scope").is_some_and(|v| exact::equal(v, &address)))
            .map(|step| {
                Ok(ScopeStep {
                    address: list(get(step, "address"))?
                        .iter()
                        .map(|v| txt(Some(v)).map(str::to_owned))
                        .collect::<Result<_>>()?,
                    declaration_json: txt(get(step, "declarationJson"))?.into(),
                })
            })
            .collect::<Result<_>>()?,
        output_routes: None,
    };
    let targets = route::normalize_route(txt(get(route, "declarationJson"))?, &scope)?;
    let captured = list(get(route, "targets"))?;
    for target in captured {
        exact::record(Some(target), "")?;
    }
    let expected = E::Array(
        targets
            .iter()
            .map(|target| match target {
                RouteTarget::Output { name } => route::object([
                    ("kind", route::string("output")),
                    ("scope", route::array(&scope_address)),
                    ("name", route::string(name)),
                ]),
                RouteTarget::Step {
                    address,
                    message_json,
                    each_path_json,
                    concurrency_json,
                    max_json,
                    ..
                } => route::object([
                    ("kind", route::string("step")),
                    ("address", route::array(address)),
                    (
                        "messageJson",
                        message_json
                            .as_deref()
                            .map(route::string)
                            .unwrap_or(E::Null),
                    ),
                    (
                        "eachPathJson",
                        each_path_json
                            .as_deref()
                            .map(route::string)
                            .unwrap_or(E::Null),
                    ),
                    (
                        "concurrencyJson",
                        concurrency_json
                            .as_deref()
                            .map(route::string)
                            .unwrap_or(E::Null),
                    ),
                    (
                        "maxJson",
                        max_json.as_deref().map(route::string).unwrap_or(E::Null),
                    ),
                ]),
            })
            .collect(),
    );
    if !exact::equal(
        &E::Array(captured.iter().map(exact::values::clone).collect()),
        &expected,
    ) || targets
        .iter()
        .any(|t| matches!(t, RouteTarget::Output { .. }))
    {
        return correlation(
            "",
            "Captured targets contradict the selected route or contain an unresolved output.",
        );
    }
    let document_json = txt(get(&plan, "documentJson"))?;
    let document = exact::decode(document_json)?;
    let document_object = exact::record(Some(&document), "")?;
    let typed_source = RouteSource::from_native(source)?;
    // Every fan-out item and selected message value comes from this output.
    if json_depth(&typed_source.output_json) >= MAX_SOURCE_JSON_DEPTH {
        return depth_limit("Route source output");
    }
    if source.get("kind").eq_str("agent") {
        let agents = exact::record(get(&document, "agents"), "")?;
        let name = c::text(source.get("producerAgent"))?
            .utf8()
            .unwrap_or_default();
        let Some(agent) = agents.get(&name) else {
            return c::exception("TypeError", "Cannot encode an absent agent.");
        };
        for (i, target) in targets.iter().enumerate() {
            if let RouteTarget::Step {
                declaration_json, ..
            } = target
            {
                if route::instructions_expectation(
                    &exact::encode(agent),
                    declaration_json,
                    std::slice::from_ref(&scope),
                    Some(0),
                )? != "none"
                    && messages::instruction_authority(&typed_source, r#"["instructions"]"#)?
                        .is_none()
                {
                    return correlation(
                        &format!("/targets/{i}"),
                        "The selected mission has no attested instruction provenance.",
                    );
                }
            }
        }
    }
    let batches = match route::preflight_expansion(&targets, &typed_source)? {
        Expansion::Failed {
            target_index,
            error_json,
            ..
        } => {
            let error = exact::decode(&error_json)?;
            let error = field(&error, "error")?;
            return Ok(o([
                ("kind", s("failed")),
                ("targetOrdinal", number(target_index)),
                (
                    "error",
                    o([
                        ("code", s(txt(get(error, "code"))?)),
                        ("message", s(txt(get(error, "message"))?)),
                        ("details", a([])),
                    ]),
                ),
            ]));
        }
        Expansion::Ready { batches } => batches,
    };
    let mut prepared = vec![];
    let mut provenance = vec![];
    // The source output is decoded once, on first delivery, for all items.
    let mut output: Option<E> = None;
    // Exact encoded size of the result, charged as each part is prepared.
    // Every occurrence repeats the source and producer, so a large fan-out
    // grows the result by their size for each item.
    let source_bytes = json_len(source);
    let producer_bytes = json_len(producer);
    let mut total = r#"{"kind":"ready","batches":[],"provenance":[]}"#.len();
    for (ordinal, batch) in batches.iter().enumerate() {
        let fanout = matches!(batch, TargetBatch::Fanout { .. });
        let encoded_target =
            decoder.parse(&native::Text::from(exact::encode(&captured[ordinal])))?;
        total += usize::from(ordinal > 0)
            + json_len(&o([
                ("targetOrdinal", number(ordinal)),
                ("target", encoded_target.clone()),
                ("items", a([])),
            ]));
        if total > MAX_ROUTE_RESULT_BYTES {
            return result_size_limit(ordinal, fanout);
        }
        let target = match batch {
            TargetBatch::Fixed { target } | TargetBatch::Fanout { target, .. } => target,
        };
        let RouteTarget::Step {
            address, step_json, ..
        } = target
        else {
            return correlation(
                "",
                "Reducer must resolve composition outputs before preparation.",
            );
        };
        let values = match batch {
            TargetBatch::Fixed { .. } => vec![E::Null],
            TargetBatch::Fanout { list_json, .. } => list(Some(&exact::decode(list_json)?))?
                .iter()
                .map(exact::values::clone)
                .collect(),
        };
        let mut items = vec![];
        for (index, value) in values.iter().enumerate() {
            let occurrence = o([
                ("nativeReceiptId", receipt.clone()),
                ("targetOrdinal", number(ordinal)),
                ("itemIndex", s(index.to_string())),
            ]);
            let item = match batch {
                TargetBatch::Fixed { .. } => ItemContext::Absent,
                TargetBatch::Fanout {
                    mission,
                    instruction_authority,
                    ..
                } => {
                    let value_json = exact::encode(value);
                    if json_depth(&value_json) >= MAX_SOURCE_JSON_DEPTH {
                        return depth_limit("Fan-out item");
                    }
                    ItemContext::Element {
                        index: index.to_string(),
                        value_json,
                        mission: *mission,
                        instruction_authority: instruction_authority.clone(),
                    }
                }
            };
            let resolved = (|| {
                let mut recipient = steps.iter().find(|step| {
                    get(step, "address").is_some_and(|v| exact::equal(v, &route::array(address)))
                });
                let mut visited = HashSet::new();
                while recipient
                    .is_some_and(|step| get(step, "type").and_then(E::as_str) == Some("compose"))
                {
                    let r = recipient.unwrap();
                    let addr = field(r, "address")?;
                    if !visited.insert(exact::encode(addr)) {
                        return correlation("", "Composition entry cycle.");
                    }
                    let body = scopes
                        .iter()
                        .find(|scope| get(scope, "address").is_some_and(|v| exact::equal(v, addr)));
                    recipient = body.and_then(|body| {
                        steps
                            .iter()
                            .find(|step| match (get(step, "address"), get(body, "entry")) {
                                (Some(a), Some(b)) => exact::equal(a, b),
                                _ => false,
                            })
                    });
                }
                let Some(recipient) = recipient else {
                    return correlation("", "Composition message recipient is absent.");
                };
                let recipient_type = txt(get(recipient, "type"))?;
                let target_step = exact::decode(step_json)?;
                let receives = matches!(
                    txt(get(&target_step, "type"))?,
                    "agent" | "approval" | "compose"
                );
                if !receives {
                    return Ok(None);
                }
                let mut resolver: Option<&mut CapturedReceipts> =
                    content.select(ordinal, &index.to_string());
                let mut context = CapturedContent {
                    run_input: run_input.as_ref(),
                    defer_prompt_uris: matches!(input.get("deferPromptUris"), Value::Bool(true))
                        && recipient_type == "agent",
                    resolve_source: resolver
                        .as_deref_mut()
                        .map(|r| r as &mut dyn messages::CapturedSource),
                };
                if output.is_none() {
                    output = Some(exact::decode(&typed_source.output_json)?);
                }
                let resolved = messages::resolve_route_message_decoded(
                    document_object,
                    output.as_ref().expect("decoded source output"),
                    target,
                    &typed_source,
                    &item,
                    &mut context,
                );
                if let Some(e) = resolver.and_then(CapturedReceipts::take_exception) {
                    return Err(e);
                }
                Ok(Some((resolved?, recipient_type == "approval")))
            })();
            let resolved = match resolved {
                Ok(v) => v,
                Err(e) => {
                    if matches!(&e, Error::Failure(e) if ["MESSAGE_PATH", "INVALID_RECORD", "REFERENCE", "PARSE", "ROUTES"].contains(&e.code))
                    {
                        return Err(remap(
                            e,
                            &[
                                "MESSAGE_PATH",
                                "INVALID_RECORD",
                                "REFERENCE",
                                "PARSE",
                                "ROUTES",
                            ],
                        ));
                    }
                    if let Error::Failure(e) = e {
                        return Ok(o([
                            ("kind", s("failed")),
                            ("targetOrdinal", number(ordinal)),
                            (
                                "error",
                                o([
                                    ("code", s(e.code)),
                                    ("message", s(e.message)),
                                    (
                                        "details",
                                        if e.pointer.units().is_empty() {
                                            a([])
                                        } else {
                                            a([o([("path", s(e.pointer))])])
                                        },
                                    ),
                                ]),
                            ),
                        ]));
                    }
                    return Err(e);
                }
            };
            if let Some((resolved, approval)) = &resolved {
                if let Some(what) = message_depth_excess(&resolved.message_json, *approval) {
                    return result_limit(
                        ordinal,
                        fanout,
                        format!("{what} nests {MAX_SOURCE_JSON_DEPTH} or more levels."),
                    );
                }
            }
            let prompt = if let Some((resolved, _)) = &resolved {
                decoder.parse(&native::Text::from(resolved.prompt_provenance.to_json()))?
            } else {
                o([("kind", s("none"))])
            };
            let item_value = o([
                (
                    "messageJson",
                    resolved
                        .map(|(r, _)| s(r.message_json))
                        .unwrap_or(Value::Null),
                ),
                (
                    "itemJson",
                    if matches!(item, ItemContext::Element { .. }) {
                        c::encoded(value)
                    } else {
                        Value::Null
                    },
                ),
                ("occurrence", occurrence.clone()),
            ]);
            let proof = o([("occurrence", occurrence), ("prompt", prompt)]);
            total += usize::from(!items.is_empty())
                + json_len(&item_value)
                + usize::from(!provenance.is_empty())
                + json_len(&proof)
                + r#","source":"#.len()
                + source_bytes
                + r#","producer":"#.len()
                + producer_bytes;
            if total > MAX_ROUTE_RESULT_BYTES {
                return result_size_limit(ordinal, fanout);
            }
            items.push(item_value);
            let mut proof = proof;
            proof.set("source", source.clone());
            proof.set("producer", producer.clone());
            provenance.push(proof);
        }
        prepared.push(o([
            ("targetOrdinal", number(ordinal)),
            ("target", encoded_target),
            ("items", a(items)),
        ]));
    }
    let result = o([
        ("kind", s("ready")),
        ("batches", a(prepared)),
        ("provenance", a(provenance)),
    ]);
    debug_assert_eq!(json_len(&result), total, "route result accounting");
    Ok(result)
}
fn number(n: usize) -> Value {
    Value::Number(native::Number::Finite(n.to_string()))
}
