//! Pure port of Macro's routes030.ts. Scheduling and accepted provenance are
//! supplied by the caller; this module creates no execution authority.
pub(crate) mod data;
pub(crate) mod preparation;
use super::{
    error::{fail, Failure},
    exact::{
        self,
        values::{clone, decimal},
        Value,
    },
    messages,
};
use crate::argentic_core::{calls_data as c, native};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

type Result<T> = std::result::Result<T, Failure>;
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InstructionAuthority {
    pub(crate) path_json: String,
    pub(crate) producer_agent: String,
    pub(crate) terminal_id: String,
    #[serde(skip)]
    snapshot_json: String,
}
impl InstructionAuthority {
    fn from_native(value: &native::Value) -> c::Result<Self> {
        let snapshot_json = value.stringify();
        let mut authority: Self =
            serde_json::from_str(&snapshot_json).map_err(|_| invalid_capture())?;
        // A forwarded authority includes its extension fields in captured order.
        authority.snapshot_json = snapshot_json;
        Ok(authority)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ResultMetadata {
    pub(crate) path_json: String,
    pub(crate) media_type: String,
}
impl ResultMetadata {
    pub(crate) fn declared(path_json: String, media_type: String) -> Self {
        Self {
            path_json,
            media_type,
        }
    }
}

fn invalid_capture() -> c::Error {
    c::Error::Exception {
        name: native::Text::from("TypeError"),
        message: native::Text::from("Invalid captured data."),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PromptProvenance {
    None,
    Host,
    Author {
        pointer: String,
    },
    Agent {
        authority: InstructionAuthority,
    },
    /// The approval default forwards its complete previously captured object.
    Captured {
        snapshot_json: String,
        none: bool,
    },
}
impl PromptProvenance {
    pub(crate) fn is_none(&self) -> bool {
        matches!(self, Self::None | Self::Captured { none: true, .. })
    }

    fn from_native(value: &native::Value) -> c::Result<Self> {
        #[derive(Deserialize)]
        struct Kind {
            kind: String,
        }
        let snapshot_json = value.stringify();
        let kind: Kind = serde_json::from_str(&snapshot_json).map_err(|_| invalid_capture())?;
        Ok(Self::Captured {
            snapshot_json,
            none: kind.kind == "none",
        })
    }

    pub(crate) fn to_json(&self) -> String {
        match self {
            Self::None => r#"{"kind":"none"}"#.into(),
            Self::Host => r#"{"kind":"host"}"#.into(),
            Self::Author { pointer } => {
                format!(
                    r#"{{"kind":"author","pointer":{}}}"#,
                    serde_json::to_string(pointer).expect("JSON string")
                )
            }
            Self::Agent { authority } => {
                format!(
                    r#"{{"kind":"agent","authority":{}}}"#,
                    authority.snapshot_json
                )
            }
            Self::Captured { snapshot_json, .. } => snapshot_json.clone(),
        }
    }
}
#[derive(Clone, Debug, Default)]
pub(crate) struct Provenance {
    pub(crate) instructions: Vec<InstructionAuthority>,
    pub(crate) results: Option<Vec<ResultMetadata>>,
    pub(crate) prompt: Option<PromptProvenance>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum SourceKind {
    Entry,
    Agent,
    Call,
    Approval,
    Join,
    Error,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RouteSource {
    pub(crate) terminal_id: String,
    pub(crate) producer_step: Option<Vec<String>>,
    pub(crate) producer_agent: Option<String>,
    pub(crate) kind: SourceKind,
    pub(crate) output_json: String,
    #[serde(skip)]
    pub(crate) provenance: Provenance,
}
impl RouteSource {
    pub(crate) fn from_native(value: &native::Value) -> c::Result<Self> {
        let mut source: Self = c::dto(value)?;
        let provenance = value.get("provenance");
        let instructions = provenance
            .get("instructions")
            .array()
            .ok_or_else(invalid_capture)?
            .iter()
            .map(InstructionAuthority::from_native)
            .collect::<c::Result<_>>()?;
        let results = match provenance.get("results") {
            native::Value::Null | native::Value::Undefined => None,
            results => Some(c::dto(results)?),
        };
        let prompt = match provenance.get("prompt") {
            native::Value::Null | native::Value::Undefined => None,
            prompt => Some(PromptProvenance::from_native(prompt)?),
        };
        source.provenance = Provenance {
            instructions,
            results,
            prompt,
        };
        Ok(source)
    }
}

#[derive(Clone, Debug)]
pub(crate) enum ItemContext {
    Absent,
    Element {
        index: String,
        value_json: String,
        mission: bool,
        instruction_authority: Option<InstructionAuthority>,
    },
}
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScopeStep {
    pub(crate) address: Vec<String>,
    pub(crate) declaration_json: String,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Continuation {
    pub(crate) route_json: String,
    pub(crate) scope: usize,
}
/// An arena preserves shared scope identity, including cycles, without imposing
/// ownership-tree semantics on TS Scope030.outputRoutes.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Scope {
    #[serde(default)]
    pub(crate) prefix: Vec<String>,
    pub(crate) steps: Vec<ScopeStep>,
    pub(crate) outputs: Option<Vec<String>>,
    pub(crate) output_routes: Option<Vec<(String, Continuation)>>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub(crate) enum RouteTarget {
    Step {
        address: Vec<String>,
        step_json: String,
        declaration_json: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        message_json: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        each_path_json: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        concurrency_json: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max_json: Option<String>,
    },
    Output {
        name: String,
    },
}
#[derive(Clone, Debug)]
pub(crate) enum TargetBatch {
    Fixed {
        target: RouteTarget,
    },
    Fanout {
        target: RouteTarget,
        list_json: String,
        mission: bool,
        instruction_authority: Option<InstructionAuthority>,
    },
}
#[derive(Clone, Debug)]
pub(crate) enum Expansion {
    Ready {
        batches: Vec<TargetBatch>,
    },
    Failed {
        target_index: usize,
        error_json: String,
    },
}

pub(super) fn object<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(exact::Object::from_entries(
        fields.into_iter().map(|(k, v)| (k.to_owned(), v)),
    ))
}
pub(super) fn string(value: &str) -> Value {
    Value::String(value.to_owned())
}
pub(super) fn array(strings: &[String]) -> Value {
    Value::Array(strings.iter().map(|s| string(s)).collect())
}
fn positive_integer(value: &Value) -> Result<()> {
    let Some(number) = value.as_number() else {
        return fail("ROUTES", "", "Expected a positive integer.");
    };
    let d = decimal(number);
    if !d.sign().is_empty() || d.digits == "0" || d.exponent.is_negative() {
        return fail("ROUTES", "", "Expected a positive integer.");
    }
    Ok(())
}
fn path(value: &Value) -> Result<()> {
    for part in exact::list(Some(value), "")? {
        if part.as_str().is_some() {
            continue;
        }
        let Some(number) = part.as_number() else {
            return fail("MESSAGE_PATH", "", "Invalid selection segment.");
        };
        let d = decimal(number);
        if !d.sign().is_empty() || d.exponent.is_negative() {
            return fail("MESSAGE_PATH", "", "Invalid selection index.");
        }
    }
    Ok(())
}
pub(crate) enum NormalizedTarget<'a, T> {
    Output {
        name: &'a str,
    },
    Step {
        address: Vec<String>,
        raw: &'a Value,
        definition: T,
        receives: bool,
        message: Option<&'a Value>,
        each: Option<&'a Value>,
        concurrency: Option<&'a Value>,
        max: Option<&'a Value>,
    },
}

pub(crate) fn receives_messages(kind: &str) -> bool {
    ["agent", "approval", "compose"].contains(&kind)
}

pub(crate) fn normalize_route(route_json: &str, scope: &Scope) -> Result<Vec<RouteTarget>> {
    let route = exact::decode(route_json)?;
    let targets = normalize_targets(&route, &scope.prefix, scope.outputs.as_deref(), |address| {
        let Some(definition) = scope.steps.iter().find(|s| s.address == address) else {
            return fail("REFERENCE", "", "Unknown step in route scope.");
        };
        let step_value = exact::decode(&definition.declaration_json)?;
        let step = exact::record(Some(&step_value), "")?;
        Ok((
            definition,
            receives_messages(exact::text(step.get("type"), "")?),
        ))
    })?;
    Ok(targets
        .into_iter()
        .map(|target| match target {
            NormalizedTarget::Output { name } => RouteTarget::Output {
                name: name.to_owned(),
            },
            NormalizedTarget::Step {
                address,
                raw,
                definition,
                message,
                each,
                concurrency,
                max,
                ..
            } => RouteTarget::Step {
                address,
                step_json: definition.declaration_json.clone(),
                declaration_json: exact::encode(raw),
                message_json: message.map(exact::encode),
                each_path_json: each.map(exact::encode),
                concurrency_json: concurrency.map(exact::encode),
                max_json: max.map(exact::encode),
            },
        })
        .collect())
}

pub(crate) fn normalize_targets<'a, T>(
    route: &'a Value,
    prefix: &[String],
    outputs: Option<&[String]>,
    definition: impl Fn(&[String]) -> Result<(T, bool)>,
) -> Result<Vec<NormalizedTarget<'a, T>>> {
    let mut seen = HashSet::new();
    let raws: Vec<&Value> = match route {
        Value::Array(v) => v.iter().collect(),
        _ => vec![route],
    };
    let mut targets = Vec::new();
    for raw in raws {
        let target = match raw {
            Value::String(_) => None,
            raw => Some(exact::record(Some(raw), "")?),
        };
        if let Some(target) = target.filter(|target| target.contains_key("output")) {
            if target.iter().any(|(k, _)| k != "output") {
                return fail(
                    "ROUTES",
                    "",
                    "Composition output cannot carry a message or fan-out.",
                );
            }
            let name = exact::text(target.get("output"), "")?;
            if !outputs.is_some_and(|outputs| outputs.iter().any(|s| s == name)) {
                return fail("ROUTES", "", "Output is outside this composition body.");
            }
            if !seen.insert(("output", name)) {
                return fail("DUPLICATE", "", "Repeated route target.");
            }
            targets.push(NormalizedTarget::Output { name });
            continue;
        }
        if target.is_some_and(|target| {
            target
                .iter()
                .any(|(k, _)| !["step", "message", "each", "concurrency", "max"].contains(&k))
        }) {
            return fail("ROUTES", "", "Invalid route target fields.");
        }
        let field = |key| target.and_then(|target| target.get(key));
        let name = exact::text(
            if target.is_some() {
                field("step")
            } else {
                Some(raw)
            },
            "",
        )?;
        let mut address = prefix.to_vec();
        address.push(name.to_owned());
        if !seen.insert(("step", name)) {
            return fail("DUPLICATE", "", "Repeated route target.");
        }
        let (definition, receives) = definition(&address)?;
        let message = field("message");
        let each = field("each");
        let concurrency = field("concurrency");
        let max = field("max");
        if (message.is_some() || each.is_some()) && !receives {
            return fail("ROUTES", "", "This step receives no message or item.");
        }
        if (concurrency.is_some() || max.is_some()) && each.is_none() {
            return fail("ROUTES", "", "Fan-out limits require each.");
        }
        if let Some(each) = each {
            path(each)?;
            if exact::list(Some(each), "")?.first().and_then(Value::as_str) == Some("item") {
                return fail("MESSAGE_PATH", "", "each reads the source, not an item.");
            }
        }
        for value in [concurrency, max].into_iter().flatten() {
            positive_integer(value)?;
        }
        targets.push(NormalizedTarget::Step {
            address,
            raw,
            definition,
            receives,
            message,
            each,
            concurrency,
            max,
        });
    }
    Ok(targets)
}
fn exceeds(count: usize, maximum: &str) -> Result<bool> {
    let value = exact::decode(maximum)?;
    positive_integer(&value)?;
    // Comparing exact nonnegative integers never expands an unbounded exponent.
    Ok(super::integers::compare_integers030(&count.to_string(), maximum)?.is_gt())
}
pub(crate) fn preflight_expansion(
    targets: &[RouteTarget],
    source: &RouteSource,
    output: &messages::RouteOutput,
) -> Result<Expansion> {
    let mut batches = Vec::new();
    for (target_index, target) in targets.iter().enumerate() {
        let RouteTarget::Step {
            each_path_json: Some(each),
            max_json,
            ..
        } = target
        else {
            batches.push(TargetBatch::Fixed {
                target: target.clone(),
            });
            continue;
        };
        let batch = (|| {
            let selected = messages::select_value(
                &output.selected,
                each,
                &ItemContext::Absent,
                source.provenance.results.as_deref().unwrap_or(&[]),
            )?;
            let messages::SelectedValue::Inline { value_json, .. } = selected else {
                return fail("OPERAND", "", "Fan-out requires a list, not a media file.");
            };
            let value = exact::decode(&value_json)?;
            let Some(values) = value.as_array() else {
                return fail("OPERAND", "", "Fan-out requires a list.");
            };
            if let Some(max) = max_json {
                if exceeds(values.len(), max)? {
                    return fail("FANOUT_LIMIT", "", "Fan-out exceeds max.");
                }
            }
            let mission = exact::equal(&exact::decode(each)?, &object_path(&["instructions"]));
            let authority = if mission {
                messages::instruction_authority(source, each)?
            } else {
                None
            };
            if mission && (authority.is_none() || values.iter().any(|v| v.as_str().is_none())) {
                return fail(
                    "OPERAND",
                    "",
                    "Fan-out missions require accepted instructing-agent instructions.",
                );
            }
            Ok(TargetBatch::Fanout {
                target: target.clone(),
                list_json: value_json,
                mission,
                instruction_authority: authority,
            })
        })();
        match batch {
            Ok(batch) => batches.push(batch),
            Err(error) if ["OPERAND", "FANOUT_LIMIT"].contains(&error.code) => {
                return Ok(Expansion::Failed {
                    target_index,
                    error_json: exact::encode(&object([(
                        "error",
                        object([
                            ("code", string(error.code)),
                            ("message", string(&error.message)),
                            ("details", Value::Array(vec![])),
                        ]),
                    )])),
                })
            }
            Err(error) => return Err(error),
        }
    }
    Ok(Expansion::Ready { batches })
}
pub(super) fn object_path(parts: &[&str]) -> Value {
    Value::Array(parts.iter().map(|s| string(s)).collect())
}
pub(crate) fn instructions_expectation(
    agent_json: &str,
    route_json: &str,
    scopes: &[Scope],
    scope: Option<usize>,
) -> Result<&'static str> {
    let Some(root) = scope else {
        return fail(
            "ROUTES",
            "",
            "A captured route scope is required to classify destinations.",
        );
    };
    let agent = exact::decode(agent_json)?;
    let instructs = matches!(
        exact::record(Some(&agent), "")?.get("instructs"),
        Some(Value::Bool(true))
    );
    enum Task {
        Visit(String, usize),
        Target(RouteTarget, usize),
        Leave(usize),
    }
    let mut tasks = vec![Task::Visit(route_json.to_owned(), root)];
    let mut active = HashSet::new();
    let mut targets = Vec::new();
    while let Some(task) = tasks.pop() {
        match task {
            Task::Leave(index) => {
                active.remove(&index);
            }
            Task::Visit(json, index) => {
                if !active.insert(index) {
                    return fail(
                        "ROUTES",
                        "",
                        "Composition output continuations contain a cycle.",
                    );
                }
                let current = scopes.get(index).ok_or_else(|| {
                    Failure::new(
                        "ROUTES",
                        "",
                        "A captured route scope is required to classify destinations.",
                    )
                })?;
                let normalized = normalize_route(&json, current)?;
                tasks.push(Task::Leave(index));
                tasks.extend(
                    normalized
                        .into_iter()
                        .rev()
                        .map(|target| Task::Target(target, index)),
                );
            }
            Task::Target(RouteTarget::Output { name }, index) => {
                let continuation = scopes[index]
                    .output_routes
                    .as_ref()
                    .and_then(|routes| routes.iter().find(|(key, _)| key == &name))
                    .map(|(_, value)| value)
                    .ok_or_else(|| {
                        Failure::new(
                            "ROUTES",
                            "",
                            "Composition output requires its captured outer route and scope.",
                        )
                    })?;
                tasks.push(Task::Visit(
                    continuation.route_json.clone(),
                    continuation.scope,
                ));
            }
            Task::Target(
                RouteTarget::Step {
                    step_json,
                    declaration_json,
                    ..
                },
                _,
            ) => {
                let step = exact::decode(&step_json)?;
                if receives_messages(exact::text(
                    exact::record(Some(&step), "")?.get("type"),
                    "",
                )?) {
                    let decl = exact::decode(&declaration_json)?;
                    targets.push(if let Some(name) = decl.as_str() {
                        object([("step", string(name))])
                    } else {
                        exact::record(Some(&decl), "")?;
                        clone(&decl)
                    });
                }
            }
        }
    }
    instruction_kind(
        instructs,
        targets.iter().map(|target| {
            let target = target.as_object().expect("normalized target object");
            (target.get("message"), target.get("each"))
        }),
    )
}

pub(crate) fn instruction_kind<'a>(
    instructs: bool,
    targets: impl IntoIterator<Item = (Option<&'a Value>, Option<&'a Value>)>,
) -> Result<&'static str> {
    if !instructs {
        return Ok("none");
    }
    let mut expects = false;
    let mut fanout = false;
    let mut single = false;
    for (message, each) in targets {
        let each_instructions =
            each.is_some_and(|v| exact::equal(v, &object_path(&["instructions"])));
        fanout |= each_instructions;
        if each_instructions {
            expects = true;
        }
        let Some(message) = message else {
            expects = true;
            single |= !each_instructions;
            continue;
        };
        let message = exact::record(Some(message), "")?;
        // NumberToken also satisfies the TS object test, then record rejects it.
        if let Some(prompt @ (Value::Object(_) | Value::Number(_))) = message.get("prompt") {
            let selected = exact::record(Some(prompt), "")?;
            if selected
                .get("from")
                .is_some_and(|v| exact::equal(v, &object_path(&["instructions"])))
            {
                expects = true;
                single = true;
            }
            if selected
                .get("from")
                .is_some_and(|v| exact::equal(v, &object_path(&["item"])))
                && each_instructions
            {
                expects = true;
            }
        }
    }
    if fanout && single {
        return fail(
            "MESSAGE_PATH",
            "",
            "A list of missions cannot also be one prompt.",
        );
    }
    Ok(if !expects {
        "none"
    } else if fanout {
        "list"
    } else {
        "string"
    })
}

#[cfg(test)]
mod capture_tests {
    use super::*;
    use crate::argentic_core::{native::JsonDecoder, native_json::Decoder};

    #[test]
    fn route_captures_forward_literal_private_keys_in_order() {
        let authority = r#"{"$serde_json::private::RawValue":{"nested":true},"pathJson":"[]","producerAgent":"agent","terminalId":"terminal"}"#;
        let prompt =
            r#"{"kind":"host","extension":[{"$serde_json::private::RawValue":"literal"}]}"#;
        let metadata = r#"{"pathJson":"[]","mediaType":"application/json","extension":{"$serde_json::private::RawValue":1}}"#;
        let raw = format!(
            r#"{{"terminalId":"terminal","producerAgent":"agent","kind":"agent","outputJson":"{{}}","provenance":{{"instructions":[{authority}],"prompt":{prompt},"results":[{metadata}]}}}}"#
        );
        let native = Decoder(|number| Ok(number.to_owned()))
            .parse(&native::Text::from(raw))
            .unwrap();
        let source = RouteSource::from_native(&native).unwrap();
        assert_eq!(source.provenance.prompt.unwrap().to_json(), prompt);
        assert_eq!(
            PromptProvenance::Agent {
                authority: source.provenance.instructions[0].clone()
            }
            .to_json(),
            format!(r#"{{"kind":"agent","authority":{authority}}}"#)
        );
        assert_eq!(
            source.provenance.results.unwrap()[0].media_type,
            "application/json"
        );
    }
}
