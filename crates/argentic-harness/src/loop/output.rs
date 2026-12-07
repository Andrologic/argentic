use serde_json::{Map, Value};

use crate::providers::{ToolCall, ToolDefinition};

pub(super) struct InlineThink {
    enabled: bool,
    hidden: bool,
    pending: String,
}

impl InlineThink {
    pub(super) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            hidden: false,
            pending: String::new(),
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
        loop {
            let tag = if self.hidden { "</think>" } else { "<think>" };
            if let Some((before, after)) = rest.split_once(tag) {
                if !self.hidden {
                    visible.push_str(before);
                }
                self.hidden = !self.hidden;
                rest = after;
                continue;
            }
            // Keep only a potential tag prefix across chunks.
            if let Some(last) = rest
                .rfind('<')
                .filter(|&last| tag.starts_with(&rest[last..]))
            {
                self.pending.push_str(&rest[last..]);
                rest = &rest[..last];
            }
            if !self.hidden {
                visible.push_str(rest);
            }
            return visible;
        }
    }

    pub(super) fn finish(self) -> String {
        if self.hidden {
            String::new()
        } else {
            self.pending
        }
    }
}

pub(super) fn strip_replay(replay: &mut crate::providers::Replay) {
    let mut think = InlineThink::new(true);
    let mut parts = replay.visible_text_parts_mut().peekable();
    while let Some(part) = parts.next() {
        if let Some(text) = part.as_str() {
            let mut visible = think.push(text);
            if parts.peek().is_none() {
                visible.push_str(&think.finish());
                *part = Value::String(visible);
                break;
            }
            *part = Value::String(visible);
        }
    }
}

pub(super) struct TextualCalls<'a> {
    pub prose: &'a str,
    calls: Vec<(&'a ToolDefinition, Value)>,
}

impl TextualCalls<'_> {
    pub(super) fn recover(self, turn: u32, credential: Option<&str>) -> Option<Vec<ToolCall>> {
        self.calls
            .into_iter()
            .enumerate()
            .map(|(index, (tool, arguments))| {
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
                Some(ToolCall {
                    id: format!("agt_text_{turn}_{index}"),
                    name: tool.name.clone(),
                    arguments: arguments_json,
                })
            })
            .collect()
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
            calls.push(parse_call(call, definitions)?);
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
                let call = parse_call(&rest[start..], definitions)?;
                prose = &rest[..start];
                calls.push(call);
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
