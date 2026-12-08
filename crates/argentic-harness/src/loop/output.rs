use std::collections::HashSet;

use serde_json::{Map, Value};

use crate::providers::{Message, ToolCall, ToolDefinition};

pub(super) struct InlineThink {
    enabled: bool,
    at_start: bool,
    depth: usize,
    pending: String,
    unclosed_inline: String,
}

impl InlineThink {
    pub(super) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            at_start: true,
            depth: 0,
            pending: String::new(),
            unclosed_inline: String::new(),
        }
    }

    pub(super) fn push(&mut self, part: &str) -> String {
        if !self.enabled {
            return part.to_owned();
        }
        let mut input = std::mem::take(&mut self.pending);
        input.push_str(part);
        let mut rest = input.as_str();
        let mut visible = String::new();
        const OPEN: &str = "<think>";
        const CLOSE: &str = "</think>";
        while let Some(index) = rest.find('<') {
            let (before, tag) = rest.split_at(index);
            self.append(before, &mut visible);
            if matches_tag(tag, OPEN) {
                if !self.at_start {
                    self.unclosed_inline.push_str(&tag[..OPEN.len()]);
                }
                self.depth += 1;
                rest = &tag[OPEN.len()..];
            } else if self.depth > 0 && matches_tag(tag, CLOSE) {
                self.depth -= 1;
                if self.depth == 0 {
                    self.unclosed_inline.clear();
                } else if !self.at_start {
                    self.unclosed_inline.push_str(&tag[..CLOSE.len()]);
                }
                rest = &tag[CLOSE.len()..];
            } else if is_tag_prefix(tag, OPEN) || (self.depth > 0 && is_tag_prefix(tag, CLOSE)) {
                self.pending.push_str(tag);
                return visible;
            } else {
                self.append("<", &mut visible);
                rest = &tag[1..];
            }
        }
        self.append(rest, &mut visible);
        visible
    }

    fn append(&mut self, text: &str, visible: &mut String) {
        if self.depth == 0 {
            self.at_start = self.at_start && text.trim().is_empty();
            visible.push_str(text);
        } else if !self.at_start {
            self.unclosed_inline.push_str(text);
        }
    }

    pub(super) fn finish(mut self) -> String {
        if self.depth > 0 && self.at_start {
            return String::new();
        }
        self.unclosed_inline.push_str(&self.pending);
        self.unclosed_inline
    }
}

fn matches_tag(text: &str, tag: &str) -> bool {
    text.as_bytes()
        .get(..tag.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(tag.as_bytes()))
}

fn is_tag_prefix(text: &str, tag: &str) -> bool {
    tag.as_bytes()
        .get(..text.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(text.as_bytes()))
}

pub(super) fn strip_replay(replay: &mut crate::providers::Replay) {
    let mut think = InlineThink::new(true);
    let mut parts = replay.visible_text_parts_mut().peekable();
    while let Some(part) = parts.next() {
        let mut visible = think.push(part);
        if parts.peek().is_none() {
            visible.push_str(&think.finish());
            *part = visible;
            break;
        }
        *part = visible;
    }
}

pub(super) struct TextualCalls<'a> {
    pub prose: &'a str,
    calls: Vec<(&'a str, &'a ToolDefinition, Value)>,
}

impl TextualCalls<'_> {
    pub(super) fn recover(
        self,
        nonce: u64,
        turn: u32,
        credential: Option<&str>,
        history: &[Message],
    ) -> Option<Vec<ToolCall>> {
        if self.quoted_in(history) {
            return None;
        }
        let mut ids = HashSet::new();
        for message in history {
            match message {
                Message::Assistant { calls, .. } => {
                    ids.extend(calls.iter().map(|call| call.id.as_str()))
                }
                Message::Tool { call_id, .. } => {
                    ids.insert(call_id.as_str());
                }
                _ => {}
            }
        }
        self.calls
            .into_iter()
            .enumerate()
            .map(|(index, (_, tool, arguments))| {
                let arguments_json = arguments.to_string();
                if credential.is_some_and(|key| {
                    tool.name.contains(key)
                        || crate::providers::contains_credential(&arguments_json, key)
                }) || !jsonschema::validator_for(&tool.parameters)
                    .ok()?
                    .is_valid(&arguments)
                {
                    return None;
                }
                let base = format!("agt_text_{nonce}_{turn}_{index}");
                let mut id = base.clone();
                let mut collision = 0;
                while ids.contains(id.as_str()) {
                    collision += 1;
                    id = format!("{base}_{collision}");
                }
                Some(ToolCall {
                    id,
                    name: tool.name.clone(),
                    arguments: arguments_json,
                })
            })
            .collect()
    }

    fn quoted_in(&self, history: &[Message]) -> bool {
        let blocks: Vec<_> = self
            .calls
            .iter()
            .map(|(raw, _, _)| (*raw, without_whitespace(raw)))
            .collect();
        let contains = |source: &str| {
            if blocks.iter().any(|(raw, _)| source.contains(*raw)) {
                return true;
            }
            let source = without_whitespace(source);
            blocks
                .iter()
                .any(|(_, normalized)| source.contains(normalized))
        };
        history.iter().rev().any(|message| match message {
            Message::System(text) | Message::User(text) => contains(text),
            Message::Tool { content, .. } => {
                contains(content)
                    || crate::json::value(content)
                        .is_ok_and(|value| json_text_contains(&value, &contains))
            }
            Message::Assistant { .. } => false,
        })
    }
}

fn without_whitespace(text: &str) -> String {
    text.chars().filter(|ch| !ch.is_whitespace()).collect()
}

fn json_text_contains(value: &Value, contains: &impl Fn(&str) -> bool) -> bool {
    match value {
        Value::String(text) => contains(text),
        Value::Array(values) => values
            .iter()
            .any(|value| json_text_contains(value, contains)),
        Value::Object(values) => values
            .values()
            .any(|value| json_text_contains(value, contains)),
        _ => false,
    }
}

pub(super) fn textual_calls<'a>(
    text: &'a str,
    definitions: &'a [ToolDefinition],
) -> Option<TextualCalls<'a>> {
    let mut rest = text.trim_end();
    let mut prose = rest;
    let mut calls = Vec::new();
    while !rest.is_empty() {
        let block = if let Some(body) = rest.strip_suffix("</tool_call>") {
            let (prose, inner) = body.rsplit_once("<tool_call>")?;
            Some((prose, inner.trim()))
        } else if rest.ends_with("</function>") {
            let start = rest.rfind("<function=")?;
            Some(rest.split_at(start))
        } else {
            None
        };
        if let Some((before, call)) = block {
            let (tool, arguments) = parse_call(call, definitions)?;
            calls.push((call, tool, arguments));
            if calls.len() > 128 {
                return None;
            }
            prose = before;
            rest = before.trim_end();
        } else {
            if calls.is_empty() && rest.ends_with('}') {
                let start = trailing_object_start(rest)?;
                if start != 0 && !rest[..start].ends_with(char::is_whitespace) {
                    return None;
                }
                let call = &rest[start..];
                let (tool, arguments) = parse_call(call, definitions)?;
                prose = &rest[..start];
                calls.push((call, tool, arguments));
            }
            break;
        }
    }
    calls.reverse();
    (!calls.is_empty()).then_some(TextualCalls { prose, calls })
}

// Match the trailing object's braces once, ignoring braces within JSON
// strings. Large tool arguments can contain many braces of their own.
fn trailing_object_start(text: &str) -> Option<usize> {
    let mut depth = 0;
    let mut quoted = false;
    let bytes = text.as_bytes();
    for (index, &byte) in bytes.iter().enumerate().rev() {
        if byte == b'"' {
            let escapes = bytes[..index]
                .iter()
                .rev()
                .take_while(|&&byte| byte == b'\\')
                .count();
            if escapes.is_multiple_of(2) {
                quoted = !quoted;
            }
        } else if !quoted {
            if byte == b'}' {
                depth += 1;
            } else if byte == b'{' {
                depth -= 1;
                if depth == 0 {
                    return Some(index);
                }
            }
        }
    }
    None
}

fn parse_call<'a>(
    text: &str,
    definitions: &'a [ToolDefinition],
) -> Option<(&'a ToolDefinition, Value)> {
    let find = |name| definitions.iter().find(|tool| tool.name == name);
    if let Some(function) = text.strip_prefix("<function=") {
        let (name, body) = function.split_once('>')?;
        let tool = find(name)?;
        let mut parameters = body.strip_suffix("</function>")?.trim();
        let mut args = Map::new();
        while !parameters.is_empty() {
            let (name, body) = parameters.strip_prefix("<parameter=")?.split_once('>')?;
            let (value, tail) = body.split_once("</parameter>")?;
            let schema = &tool.parameters["properties"][name];
            let value = if schema["type"] == "string" {
                Value::String(value.to_owned())
            } else {
                crate::json::value(value.trim()).unwrap_or_else(|_| Value::String(value.to_owned()))
            };
            if name.is_empty() || args.insert(name.to_owned(), value).is_some() {
                return None;
            }
            parameters = tail.trim_start();
        }
        return Some((tool, Value::Object(args)));
    }
    let value = crate::json::value(text).ok()?;
    let call = value.get("function").unwrap_or(&value).as_object()?;
    let tool = find(call.get("name")?.as_str()?)?;
    let mut fields = call.iter().filter(|(key, _)| key.as_str() != "name");
    let (key, args) = fields.next()?;
    if fields.next().is_some() {
        return None;
    }
    let arguments = match key.as_str() {
        "arguments" if args.as_str().is_some_and(|args| args.trim().is_empty()) => {
            Value::Object(Map::new())
        }
        "arguments" if args.is_string() => crate::json::value(args.as_str()?).ok()?,
        "arguments" | "input" => args.clone(),
        "parameters"
            if args["$schema"].is_null()
                && args["type"] != "object"
                && !args["properties"].is_object() =>
        {
            args.clone()
        }
        _ => return None,
    };
    arguments.is_object().then_some((tool, arguments))
}
