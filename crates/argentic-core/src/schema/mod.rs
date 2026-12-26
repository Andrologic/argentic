// SPDX-License-Identifier: Apache-2.0
//! JSON Schema subset checker. Rust translation of
//! `src/vendor/agsdl/v0.3/schemacheck.mjs` (port of AgSDL v0.3.0
//! tooling/agsdl/schemacheck.py, upstream commit
//! bd9f8a5b16923476fd20ac2650bd1729ee151917). Provenance and license:
//! `src/vendor/agsdl/NOTICE.md`, `src/vendor/agsdl/v0.3/LICENSE`.
//!
//! The JS checker suspends a generator at each child check. Here each frame is
//! an explicit state machine on a heap stack, so problems are produced in the
//! same order without native recursion. The pinned schemas are embedded with
//! `include_str!` from their vendored files, bytes unchanged.
pub(crate) mod pattern;

use super::exact::{
    quote,
    scan::{parse_shared, pointer},
    stringify,
    values::{compare_numbers, equal_v030_with_budget, json_type_matches, Num},
    Object, Value,
};
use crate::{
    calculation::Failure,
    resource::{
        excerpt, quoted_bytes, value_excerpt, DIAGNOSTIC_LIMIT_MESSAGE, MAX_DIAGNOSTICS,
        MAX_DIAGNOSTIC_BYTES,
    },
    SourceBudget,
};
use regex::Regex;
use std::{
    cmp::Ordering,
    collections::HashMap,
    rc::Rc,
    sync::{Mutex, OnceLock},
};

/// `[pointer, message]`.
pub(crate) type Problem = (String, String);

/// An exception the JS checker throws (`Error`, `TypeError`, `SyntaxError`):
/// an unsupported or unresolved `$ref`, a malformed keyword value or a refused
/// pattern. None is reachable from the pinned schemas.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SchemaError {
    pub(crate) message: String,
    pub(crate) limit_pointer: Option<String>,
}

impl From<Failure> for SchemaError {
    fn from(value: Failure) -> Self {
        Self {
            message: value.message,
            limit_pointer: Some(value.pointer),
        }
    }
}

fn refuse<T>(message: impl Into<String>) -> Result<T, SchemaError> {
    Err(SchemaError {
        message: message.into(),
        limit_pointer: None,
    })
}

pub(crate) const DOCUMENT_SCHEMA_JSON: &str =
    include_str!("../../assets/schema/agsdl-030.schema.json");
pub(crate) const DOCUMENT_040_SCHEMA_JSON: &str =
    include_str!("../../assets/schema/agsdl.schema.json");
pub(crate) const MODULE_SCHEMA_JSON: &str =
    include_str!("../../assets/schema/harness-module-030.schema.json");

#[derive(Default)]
struct Problems {
    items: Vec<Problem>,
    bytes: usize,
}

impl Problems {
    fn add(
        &mut self,
        at: &str,
        budget: &SourceBudget,
        make: &mut dyn FnMut() -> Problem,
    ) -> Result<(), SchemaError> {
        if self.items.len() >= MAX_DIAGNOSTICS
            || self.bytes + quoted_bytes(at) + 64 > MAX_DIAGNOSTIC_BYTES
        {
            return Err(SchemaError {
                limit_pointer: Some(at.into()),
                message: DIAGNOSTIC_LIMIT_MESSAGE.into(),
            });
        }
        let problem = make();
        self.bytes += quoted_bytes(&problem.0) + quoted_bytes(&problem.1) + 64;
        if self.bytes > MAX_DIAGNOSTIC_BYTES {
            return Err(SchemaError {
                limit_pointer: Some(problem.0),
                message: DIAGNOSTIC_LIMIT_MESSAGE.into(),
            });
        }
        budget.bytes(problem.0.len() + problem.1.len() + 96, &problem.0)?;
        self.items.push(problem);
        Ok(())
    }
}

/// JS truthiness of a JSON value. A `NumberToken` is an object, so truthy.
pub(crate) fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::String(text) => !text.is_empty(),
        Value::Number(_) | Value::Array(_) | Value::Object(_) => true,
    }
}

/// `pointer(parts)` for one property name.
fn child_path(path: &str, key: &str) -> String {
    pointer(path, key)
}

/// `best(results)`: deepest location, then fewest problems, first wins.
fn best(results: Vec<Vec<Problem>>) -> Vec<Problem> {
    let mut chosen = Vec::new();
    let mut depth: isize = -1;
    for errors in results {
        let mut d: isize = -1;
        for (at, _) in &errors {
            d = d.max(at.split('/').count() as isize);
        }
        if d > depth || (d == depth && errors.len() < chosen.len()) {
            chosen = errors;
            depth = d;
        }
    }
    chosen
}

#[derive(Clone)]
enum Subject<'v> {
    Borrowed(&'v Value),
    /// A property name checked against `propertyNames`.
    Key(Rc<Value>),
}

impl<'v> Subject<'v> {
    fn borrowed(&self) -> Option<&'v Value> {
        match self {
            Subject::Borrowed(value) => Some(*value),
            Subject::Key(_) => None,
        }
    }

    fn get(&self) -> &Value {
        match self {
            Subject::Borrowed(value) => value,
            Subject::Key(value) => value,
        }
    }
}

enum Stage {
    Start,
    AfterRef,
    Items(usize),
    Required,
    Entry(usize),
    AfterNames(usize, usize),
    Property(usize),
    Not,
    AfterNot(usize),
    Combinator {
        keyword: usize,
        option: usize,
        results: Vec<usize>,
    },
}

struct Frame<'v, 's> {
    subject: Subject<'v>,
    schema: &'s Value,
    path: String,
    sink: usize,
    stage: Stage,
    /// Object members, collected when the object stages start.
    entries: Vec<(&'v str, &'v Value)>,
}

const COMBINATORS: [&str; 2] = ["anyOf", "oneOf"];

pub(crate) struct SchemaChecker {
    root: Value,
    patterns: Mutex<HashMap<String, Regex>>,
}

impl SchemaChecker {
    pub(crate) fn new(root: Value) -> Self {
        Self {
            root,
            patterns: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn root(&self) -> &Value {
        &self.root
    }

    /// `check(value)`: every problem, in the JS traversal order.
    #[cfg(test)]
    pub(crate) fn check(&self, value: &Value) -> Result<Vec<Problem>, SchemaError> {
        self.check_with_budget(value, &SourceBudget::default())
    }

    pub(crate) fn check_with_budget(
        &self,
        value: &Value,
        budget: &SourceBudget,
    ) -> Result<Vec<Problem>, SchemaError> {
        let mut sinks = vec![Problems::default()];
        let mut stack = vec![Frame {
            subject: Subject::Borrowed(value),
            schema: &self.root,
            path: String::new(),
            sink: 0,
            stage: Stage::Start,
            entries: Vec::new(),
        }];
        while let Some(mut frame) = stack.pop() {
            if let Some(child) = self.advance(&mut frame, &mut sinks, budget)? {
                stack.push(frame);
                stack.push(child);
            }
        }
        Ok(sinks.swap_remove(0).items)
    }

    fn resolve(&self, reference: &Value) -> Result<&Value, SchemaError> {
        let Value::String(reference) = reference else {
            return refuse("$ref must be a string");
        };
        if reference == "#" {
            return Ok(&self.root);
        }
        let Some(rest) = reference.strip_prefix("#/") else {
            return refuse(format!("Unsupported reference {reference}"));
        };
        let mut node = &self.root;
        for encoded in rest.split('/') {
            let part = encoded.replace("~1", "/").replace("~0", "~");
            let next = match node {
                Value::Object(object) => object.get(&part),
                Value::Array(items) => part
                    .parse::<usize>()
                    .ok()
                    .filter(|index| index.to_string() == part)
                    .and_then(|index| items.get(index)),
                _ => None,
            };
            node = match next {
                Some(next) => next,
                None => return refuse(format!("Unresolved reference {reference}")),
            };
        }
        Ok(node)
    }

    fn matches(
        &self,
        source: &str,
        text: &str,
        at: &str,
        budget: &SourceBudget,
    ) -> Result<bool, SchemaError> {
        let mut cache = self
            .patterns
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !cache.contains_key(source) {
            // Pinned and code-defined patterns compile once. The counted
            // repetitions in the URI pattern dominate cold-start allocation.
            budget.work(512 + source.len() * 8, at)?;
            budget.bytes(64 * 1024 + source.len() * 1024, at)?;
            let compiled = pattern::compile(source).map_err(|message| SchemaError {
                message: format!("Invalid regular expression /{source}/u: {message}"),
                limit_pointer: None,
            })?;
            cache.insert(source.to_owned(), compiled);
        }
        Ok(cache[source].is_match(text))
    }

    /// One resumption of the JS generator `_check`. Returns a child frame to
    /// run before this one resumes, or `None` when the frame is finished.
    fn advance<'v, 's>(
        &'s self,
        frame: &mut Frame<'v, 's>,
        sinks: &mut Vec<Problems>,
        budget: &SourceBudget,
    ) -> Result<Option<Frame<'v, 's>>, SchemaError> {
        let subject = frame.subject.clone();
        let value = subject.get();
        budget.bytes(frame.path.len() * 2, &frame.path)?;
        let at = frame.path.clone();
        let sink = frame.sink;
        let record = |items: &mut Problems,
                      make: &mut dyn FnMut() -> Problem|
         -> Result<(), SchemaError> { items.add(&at, budget, make) };
        let schema: &'s Object = match frame.schema {
            Value::Bool(true) => return Ok(None),
            Value::Bool(false) => {
                record(&mut sinks[sink], &mut || {
                    (at.clone(), "no value is allowed here".to_owned())
                })?;
                return Ok(None);
            }
            Value::Object(object) => object,
            // `Object.hasOwn` throws only on null; other primitives own none
            // of the keywords, so the JS frame finishes without a problem.
            Value::Null => return refuse("Cannot convert undefined or null to object"),
            _ => empty_object(),
        };
        let child = |subject: Subject<'v>, schema: &'s Value, path: String, sink: usize| {
            Some(Frame {
                subject,
                schema,
                path,
                sink,
                stage: Stage::Start,
                entries: Vec::new(),
            })
        };
        loop {
            budget.work(1, &at)?;
            match &mut frame.stage {
                Stage::Start => {
                    frame.stage = Stage::AfterRef;
                    if let Some(reference) = schema.get("$ref") {
                        let target = self.resolve(reference)?;
                        return Ok(child(subject.clone(), target, at, sink));
                    }
                }
                Stage::AfterRef => {
                    if let Some(kind) = schema.get("type") {
                        if let Some(token) = value.as_number() {
                            budget.work(token.raw().len().div_ceil(8), &at)?;
                        }
                        let names: Vec<&Value> = match kind {
                            Value::Array(items) => items.iter().collect(),
                            other => vec![other],
                        };
                        let mut texts = Vec::with_capacity(names.len());
                        for name in &names {
                            match name {
                                Value::String(text) => texts.push(text.as_str()),
                                _ => return refuse("type names must be strings"),
                            }
                        }
                        if !texts.iter().any(|name| json_type_matches(value, name)) {
                            record(&mut sinks[sink], &mut || {
                                (at.clone(), format!("expected {}", texts.join(" or ")))
                            })?;
                            return Ok(None);
                        }
                    }
                    if let Some(constant) = schema.get("const") {
                        if !equal_v030_with_budget(value, constant, budget, &at)? {
                            record(&mut sinks[sink], &mut || {
                                (at.clone(), format!("expected {}", stringify(constant)))
                            })?;
                        }
                    }
                    if let Some(options) = schema.get("enum") {
                        let Value::Array(options) = options else {
                            return refuse("enum must be an array");
                        };
                        let mut matched = false;
                        for option in options {
                            if equal_v030_with_budget(value, option, budget, &at)? {
                                matched = true;
                                break;
                            }
                        }
                        if !matched {
                            let shown: Vec<String> = options.iter().map(stringify).collect();
                            record(&mut sinks[sink], &mut || {
                                (at.clone(), format!("expected one of {}", shown.join(", ")))
                            })?;
                        }
                    }
                    if let Value::String(text) = value {
                        if schema.contains_key("minLength") || schema.contains_key("pattern") {
                            budget.work(text.len().div_ceil(8), &at)?;
                        }
                        if let Some(minimum) = schema.get("minLength") {
                            let length = Num::Host(text.chars().count());
                            if compare_numbers(length, number(minimum)?) == Ordering::Less {
                                record(&mut sinks[sink], &mut || {
                                    (at.clone(), "the string is too short".to_owned())
                                })?;
                            }
                        }
                        if let Some(source) = schema.get("pattern") {
                            let Value::String(source) = source else {
                                return refuse("pattern must be a string");
                            };
                            if !self.matches(source, text, &at, budget)? {
                                let shown = if source.encode_utf16().count() <= 80 {
                                    source.as_str()
                                } else {
                                    "the expected syntax"
                                };
                                record(&mut sinks[sink], &mut || {
                                    (
                                        at.clone(),
                                        format!("{} does not match {shown}", quote(excerpt(text))),
                                    )
                                })?;
                            }
                        }
                    }
                    if let (Value::Number(token), Some(minimum)) = (value, schema.get("minimum")) {
                        budget.work(token.raw().len().div_ceil(8), &at)?;
                        if compare_numbers(Num::Token(token), number(minimum)?) == Ordering::Less {
                            record(&mut sinks[sink], &mut || {
                                (
                                    at.clone(),
                                    format!("expected at least {}", stringify(minimum)),
                                )
                            })?;
                        }
                    }
                    if let (Value::Number(token), Some(maximum)) = (value, schema.get("maximum")) {
                        budget.work(token.raw().len().div_ceil(8), &at)?;
                        if compare_numbers(Num::Token(token), number(maximum)?) == Ordering::Greater
                        {
                            record(&mut sinks[sink], &mut || {
                                (
                                    at.clone(),
                                    format!("expected at most {}", stringify(maximum)),
                                )
                            })?;
                        }
                    }
                    if let Value::Array(items) = value {
                        if let Some(minimum) = schema.get("minItems") {
                            if compare_numbers(Num::Host(items.len()), number(minimum)?)
                                == Ordering::Less
                            {
                                record(&mut sinks[sink], &mut || {
                                    (
                                        at.clone(),
                                        format!("expected at least {} items", stringify(minimum)),
                                    )
                                })?;
                            }
                        }
                        if let Some(maximum) = schema.get("maxItems") {
                            if compare_numbers(Num::Host(items.len()), number(maximum)?)
                                == Ordering::Greater
                            {
                                record(&mut sinks[sink], &mut || {
                                    (
                                        at.clone(),
                                        format!("expected at most {} items", stringify(maximum)),
                                    )
                                })?;
                            }
                        }
                        if schema.get("uniqueItems").is_some_and(truthy) {
                            for i in 0..items.len() {
                                for j in 0..i {
                                    if equal_v030_with_budget(&items[i], &items[j], budget, &at)? {
                                        record(&mut sinks[sink], &mut || {
                                            (format!("{at}/{i}"), "duplicate item".to_owned())
                                        })?;
                                        break;
                                    }
                                }
                            }
                        }
                        frame.stage = Stage::Items(0);
                    } else {
                        frame.stage = Stage::Required;
                    }
                }
                Stage::Items(index) => {
                    let Some(Value::Array(items)) = subject.borrowed() else {
                        return refuse("internal: array stage without an array");
                    };
                    let prefix: &[Value] = match schema.get("prefixItems") {
                        Some(found) if truthy(found) => match found {
                            Value::Array(prefix) => prefix,
                            _ => return refuse("prefixItems must be an array"),
                        },
                        _ => &[],
                    };
                    if prefix.is_empty() && !schema.contains_key("items") {
                        *index = items.len();
                    }
                    while *index < items.len() {
                        let i = *index;
                        *index += 1;
                        let path = format!("{at}/{i}");
                        if i < prefix.len() {
                            return Ok(child(Subject::Borrowed(&items[i]), &prefix[i], path, sink));
                        }
                        if let Some(each) = schema.get("items") {
                            return Ok(child(Subject::Borrowed(&items[i]), each, path, sink));
                        }
                    }
                    frame.stage = Stage::Required;
                }
                Stage::Required => {
                    let Some(Value::Object(object)) = subject.borrowed() else {
                        frame.stage = Stage::Not;
                        continue;
                    };
                    budget.work(object.len(), &at)?;
                    budget.bytes(object.len() * 24, &at)?;
                    frame.entries = object.iter().collect();
                    if let Some(required) = schema.get("required") {
                        if truthy(required) {
                            let Value::Array(required) = required else {
                                return refuse("required must be an array");
                            };
                            for name in required {
                                let present = matches!(name, Value::String(name) if object.contains_key(name));
                                if !present {
                                    record(&mut sinks[sink], &mut || {
                                        (at.clone(), format!("missing field {}", stringify(name)))
                                    })?;
                                }
                            }
                        }
                    }
                    frame.stage = Stage::Entry(0);
                }
                Stage::Entry(index) => {
                    let i = *index;
                    let Some(&(key, _)) = frame.entries.get(i) else {
                        frame.stage = Stage::Not;
                        continue;
                    };
                    budget.bytes(at.len() + key.len() * 3 + 1, &at)?;
                    if let Some(names) = schema.get("propertyNames") {
                        budget.bytes(64, &at)?;
                        let probe = sinks.len();
                        sinks.push(Problems::default());
                        frame.stage = Stage::AfterNames(i, probe);
                        let name = Subject::Key(Rc::new(Value::String(key.to_owned())));
                        return Ok(child(name, names, child_path(&at, key), probe));
                    }
                    frame.stage = Stage::Property(i);
                }
                Stage::AfterNames(i, probe) => {
                    let (i, probe) = (*i, *probe);
                    let (key, _) = frame.entries[i];
                    let has_problem = !std::mem::take(&mut sinks[probe]).items.is_empty();
                    if has_problem {
                        record(&mut sinks[sink], &mut || {
                            (
                                child_path(&at, key),
                                format!("invalid name {}", quote(excerpt(key))),
                            )
                        })?;
                        frame.stage = Stage::Entry(i + 1);
                    } else {
                        frame.stage = Stage::Property(i);
                    }
                }
                Stage::Property(i) => {
                    let i = *i;
                    let (key, item) = frame.entries[i];
                    frame.stage = Stage::Entry(i + 1);
                    budget.bytes(at.len() + key.len() * 2 + 1, &at)?;
                    let path = child_path(&at, key);
                    let properties = match schema.get("properties") {
                        Some(found) if truthy(found) => match found {
                            Value::Object(properties) => Some(properties),
                            _ => return refuse("properties must be an object"),
                        },
                        _ => None,
                    };
                    if let Some(declared) = properties.and_then(|properties| properties.get(key)) {
                        return Ok(child(Subject::Borrowed(item), declared, path, sink));
                    }
                    match schema.get("additionalProperties") {
                        Some(Value::Bool(false)) => {
                            record(&mut sinks[sink], &mut || {
                                (
                                    path.clone(),
                                    format!("unknown field {}", quote(excerpt(key))),
                                )
                            })?;
                        }
                        Some(Value::Bool(true)) | None => {}
                        Some(additional) => {
                            return Ok(child(Subject::Borrowed(item), additional, path, sink));
                        }
                    }
                }
                Stage::Not => {
                    if let Some(negated) = schema.get("not") {
                        budget.bytes(64, &at)?;
                        let probe = sinks.len();
                        sinks.push(Problems::default());
                        frame.stage = Stage::AfterNot(probe);
                        return Ok(child(subject.clone(), negated, at, probe));
                    }
                    frame.stage = Stage::Combinator {
                        keyword: 0,
                        option: 0,
                        results: Vec::new(),
                    };
                }
                Stage::AfterNot(probe) => {
                    if std::mem::take(&mut sinks[*probe]).items.is_empty() {
                        record(&mut sinks[sink], &mut || {
                            (
                                at.clone(),
                                "this combination of fields is not allowed".to_owned(),
                            )
                        })?;
                    }
                    frame.stage = Stage::Combinator {
                        keyword: 0,
                        option: 0,
                        results: Vec::new(),
                    };
                }
                Stage::Combinator {
                    keyword,
                    option,
                    results,
                } => {
                    let Some(name) = COMBINATORS.get(*keyword) else {
                        return Ok(None);
                    };
                    let Some(options) = schema.get(name) else {
                        *keyword += 1;
                        continue;
                    };
                    let Value::Array(options) = options else {
                        return refuse(format!("{name} must be an array"));
                    };
                    if *option < options.len() {
                        budget.bytes(64, &at)?;
                        let probe = sinks.len();
                        sinks.push(Problems::default());
                        results.push(probe);
                        let target = &options[*option];
                        *option += 1;
                        return Ok(child(subject.clone(), target, at, probe));
                    }
                    let mut outcomes: Vec<Vec<Problem>> = results
                        .iter()
                        .map(|&probe| std::mem::take(&mut sinks[probe]).items)
                        .collect();
                    let passing = outcomes.iter().filter(|result| result.is_empty()).count();
                    if passing == 0 {
                        // Missing fields on a wait belong to that declaration.
                        // A shorter step shape can otherwise win by depth.
                        let wait = if *name == "oneOf"
                            && value
                                .as_object()
                                .and_then(|decl| decl.get("type"))
                                .and_then(Value::as_str)
                                == Some("wait")
                        {
                            options.iter().position(|option| {
                                option
                                    .as_object()
                                    .and_then(|option| option.get("$ref"))
                                    .and_then(Value::as_str)
                                    == Some("#/$defs/waitStep")
                            })
                        } else {
                            None
                        };
                        let problems = match wait {
                            Some(index) => outcomes.swap_remove(index),
                            None => best(outcomes),
                        };
                        for (at, message) in problems {
                            let mut problem = Some((at, message));
                            record(&mut sinks[sink], &mut || {
                                problem.take().expect("selected problem")
                            })?;
                        }
                    } else if *keyword == 1 && passing > 1 {
                        record(&mut sinks[sink], &mut || {
                            (
                                at.clone(),
                                "the value matches several alternatives".to_owned(),
                            )
                        })?;
                    }
                    *keyword += 1;
                    *option = 0;
                    results.clear();
                }
            }
        }
    }
}

fn empty_object() -> &'static Object {
    static EMPTY: OnceLock<Object> = OnceLock::new();
    EMPTY.get_or_init(Object::default)
}

/// Numeric keyword operand; JS `decimal` throws a `TypeError` otherwise.
fn number(value: &Value) -> Result<Num<'_>, SchemaError> {
    match value {
        Value::Number(token) => Ok(Num::Token(token)),
        _ => refuse("Expected a finite JSON number"),
    }
}

fn parse_pinned(name: &str, text: &str) -> Result<Value, SchemaError> {
    // The TS code imports these files with `JSON.parse`, which builds ordinary
    // JS objects: the shared scanner keeps the same member order.
    parse_shared(text.as_bytes())
        .map(|parsed| parsed.tree)
        .map_err(|error| SchemaError {
            message: format!("pinned {name} is not exact JSON: {}", error.message()),
            limit_pointer: None,
        })
}

fn pinned(
    cell: &'static OnceLock<Result<SchemaChecker, SchemaError>>,
    build: impl FnOnce() -> Result<Value, SchemaError>,
) -> Result<&'static SchemaChecker, SchemaError> {
    cell.get_or_init(|| build().map(SchemaChecker::new))
        .as_ref()
        .map_err(Clone::clone)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Profile {
    Argentic,
    Portable,
}

pub(crate) fn check_edition_shape(
    value: &Value,
    module: bool,
    budget: &SourceBudget,
    profile: Profile,
) -> Result<Vec<Problem>, SchemaError> {
    let contract = value.as_object().and_then(|object| object.get("contract"));
    let schema = edition_schema(contract.and_then(Value::as_str), module, profile)?;
    let mut problems = schema.check_with_budget(value, budget)?;
    // The fallback schema knows only its own marker. Keep its diagnostic
    // order and paths, but list the editions the reader can actually select.
    if let (Some(requested), Some((_, message))) = (
        contract,
        problems.iter_mut().find(|(at, _)| at == "/contract"),
    ) {
        let (kind, supported) = if module {
            ("harness module", &[crate::AGSDL_030, crate::AGSDL_040][..])
        } else {
            ("document", crate::SUPPORTED_CONTRACTS)
        };
        *message = format!(
            "Unsupported AgSDL {kind} contract {}. Expected one of \"{}\".",
            value_excerpt(requested),
            supported.join("\", \"")
        );
        budget.bytes(message.len(), "/contract")?;
    }
    Ok(problems)
}

fn edition_schema(
    contract: Option<&str>,
    module: bool,
    profile: Profile,
) -> Result<&'static SchemaChecker, SchemaError> {
    if !module && contract == Some(crate::AGSDL_070) {
        static CELL: OnceLock<Result<SchemaChecker, SchemaError>> = OnceLock::new();
        return pinned(&CELL, || {
            parse_pinned("agsdl-070.schema.json", DOCUMENT_070_SCHEMA_JSON)
        });
    }
    if !module && contract == Some(crate::AGSDL_050) {
        if profile == Profile::Portable {
            static PORTABLE: OnceLock<Result<SchemaChecker, SchemaError>> = OnceLock::new();
            return pinned(&PORTABLE, || portable_input_schema(crate::AGSDL_050));
        }
        static CELL: OnceLock<Result<SchemaChecker, SchemaError>> = OnceLock::new();
        return pinned(&CELL, || {
            parse_pinned("agsdl-050.schema.json", RUN_INPUT_SCHEMA_JSON)
        });
    }
    if !module && contract == Some(crate::RUN_INPUT_PROTOTYPE) {
        static CELL: OnceLock<Result<SchemaChecker, SchemaError>> = OnceLock::new();
        return pinned(&CELL, || portable_input_schema(crate::RUN_INPUT_PROTOTYPE));
    }
    let current = contract == Some(crate::AGSDL_040);
    match (current, module) {
        (false, false) => document_schema(),
        (false, true) => module_schema(),
        (true, false) => {
            static CELL: OnceLock<Result<SchemaChecker, SchemaError>> = OnceLock::new();
            pinned(&CELL, || {
                parse_pinned("agsdl-040.schema.json", DOCUMENT_040_SCHEMA_JSON)
            })
        }
        (true, true) => {
            static CELL: OnceLock<Result<SchemaChecker, SchemaError>> = OnceLock::new();
            pinned(&CELL, || {
                parse_pinned(
                    "harness-module-040.schema.json",
                    include_str!("../../assets/schema/harness-module.schema.json"),
                )
            })
        }
    }
}

pub(crate) const RUN_INPUT_SCHEMA_JSON: &str =
    include_str!("../../assets/schema/agsdl-050.schema.json");
pub(crate) const DOCUMENT_070_SCHEMA_JSON: &str =
    include_str!("../../assets/schema/agsdl-070.schema.json");

// The historical Argentic 0.5 schema differs from the published constraints
// by one private MCP field. The prototype uses the same published fields.
fn portable_input_schema(contract: &str) -> Result<Value, SchemaError> {
    let mut schema: serde_json::Value =
        serde_json::from_str(RUN_INPUT_SCHEMA_JSON).expect("pinned AgSDL 0.5 schema");
    schema["properties"]["contract"]["const"] = serde_json::json!(contract);
    schema["$defs"]["callStep"]["properties"]["mcp"]["properties"]
        .as_object_mut()
        .expect("pinned MCP call properties")
        .remove("requestSecret");
    parse_pinned("portable run-input schema", &schema.to_string())
}

/// The document schema root, `agsdl.schema.json`.
pub(crate) fn document_schema() -> Result<&'static SchemaChecker, SchemaError> {
    static CELL: OnceLock<Result<SchemaChecker, SchemaError>> = OnceLock::new();
    pinned(&CELL, || {
        parse_pinned("agsdl.schema.json", DOCUMENT_SCHEMA_JSON)
    })
}

/// The harness module schema root, `harness-module.schema.json`.
pub(crate) fn module_schema() -> Result<&'static SchemaChecker, SchemaError> {
    static CELL: OnceLock<Result<SchemaChecker, SchemaError>> = OnceLock::new();
    pinned(&CELL, || {
        parse_pinned("harness-module.schema.json", MODULE_SCHEMA_JSON)
    })
}

/// `{ <members>, $defs: documentSchema.$defs }`, the form of the roots that
/// Macro's code builds over the document definitions (`check_module` and the
/// host message shape of `hostCompilation.ts`). `members` is the JSON text of
/// the leading members, without braces.
pub(crate) fn root_with_document_defs(members: &str) -> Result<Value, SchemaError> {
    let document = document_schema()?;
    let defs = match document.root() {
        Value::Object(root) => root.get("$defs"),
        _ => None,
    };
    let Some(defs) = defs else {
        return refuse("document schema has no $defs");
    };
    let text = format!("{{{members},\"$defs\":{}}}", stringify(defs));
    parse_shared(text.as_bytes())
        .map(|parsed| parsed.tree)
        .map_err(|error| SchemaError {
            message: format!("root members are not exact JSON: {}", error.message()),
            limit_pointer: None,
        })
}

/// `new SchemaChecker({ $ref: '#/$defs/valueSchema', $defs: documentSchema.$defs })`.
pub(crate) fn value_schema_shape() -> Result<&'static SchemaChecker, SchemaError> {
    static CELL: OnceLock<Result<SchemaChecker, SchemaError>> = OnceLock::new();
    pinned(&CELL, || {
        root_with_document_defs(r##""$ref":"#/$defs/valueSchema""##)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree(text: &str) -> Value {
        super::super::exact::scan::parse_v030(text.as_bytes())
            .unwrap()
            .tree
    }

    fn patterns(value: &Value, out: &mut Vec<String>) {
        let mut pending = vec![value];
        while let Some(node) = pending.pop() {
            match node {
                Value::Object(object) => {
                    for (key, item) in object.iter() {
                        if let (true, Value::String(source)) = (key == "pattern", item) {
                            out.push(source.clone());
                        }
                        pending.push(item);
                    }
                }
                Value::Array(items) => pending.extend(items),
                _ => {}
            }
        }
    }

    #[test]
    fn pinned_patterns_compile_within_the_explicit_limit() {
        let mut found = Vec::new();
        patterns(document_schema().unwrap().root(), &mut found);
        patterns(module_schema().unwrap().root(), &mut found);
        found.sort();
        found.dedup();
        assert_eq!(found.len(), 5, "distinct pinned patterns: {found:?}");
        let uri = found.iter().find(|source| source.len() > 1000).unwrap();
        let translated = pattern::translate(uri).unwrap();
        let needed = (0..=8)
            .map(|shift| (1usize << 20) << shift)
            .find(|&limit| {
                regex::RegexBuilder::new(&translated)
                    .size_limit(limit)
                    .build()
                    .is_ok()
            })
            .expect("URI pattern compiles within 256 MiB");
        eprintln!("ARGENTIC_URI_PATTERN_SIZE_NEEDED {needed}");
        assert!(needed <= pattern::PATTERN_SIZE_LIMIT);
        for source in &found {
            pattern::compile(source).unwrap_or_else(|error| panic!("{source}: {error}"));
        }
    }

    #[test]
    fn traversal_order_follows_the_generator() {
        let checker = SchemaChecker::new(tree(r#"{"type":"object","additionalProperties":false}"#));
        let found = checker
            .check(&tree(r#"{"other":0,"2":1,"1":0,"nested":{}}"#))
            .unwrap();
        let paths: Vec<_> = found.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(paths, ["/other", "/2", "/1", "/nested"]);
        let document = document_schema().unwrap();
        let problems = document
            .check(&tree(
                r#"{"contract":"agsdl-0.3.0","id":"x\n","agents":{}}"#,
            ))
            .unwrap();
        assert_eq!(
            problems,
            vec![(
                "/id".to_owned(),
                "\"x\\n\" does not match ^[A-Za-z][A-Za-z0-9_-]{0,63}$".to_owned()
            )]
        );
    }

    #[test]
    fn checker_refusals_are_errors_not_problems() {
        let checker = SchemaChecker::new(tree(r##"{"$ref":"#/missing"}"##));
        assert_eq!(
            checker.check(&Value::Null).unwrap_err().message,
            "Unresolved reference #/missing"
        );
        let checker = SchemaChecker::new(tree(r#"{"$ref":"http://x"}"#));
        assert!(checker.check(&Value::Null).is_err());
    }
}
