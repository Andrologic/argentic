//! Codex 0.3 structured output and context transport.
use super::missing;
use crate::{
    agsdl_host_codex::protocol::required,
    persistence::{failure, validate_json, Result as HostResult},
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FinalEnvelope030 {
    pub text: String,
    pub submission_json: String,
}

pub(super) fn output_schema030() -> Value {
    json!({"type":"object","properties":{"text":{"type":"string","description":"Your user-visible report of the work performed."},"submissionJson":{"type":"string","description":"Serialized AgSDL result tool arguments: results maps declared result names to produced values; choice selects the current route when required; instructions supplies the next mission only when authorized. Follow the result requirements in developer instructions."}},"required":["text","submissionJson"],"additionalProperties":false})
}

/// Expose the result tool's public arguments, not the host's controller state.
pub(super) fn result_instructions030(contract_json: &str) -> HostResult<String> {
    let contract: Value = argentic_core::durable_json::value(contract_json)?;
    let agent: Value =
        argentic_core::durable_json::value(required(&contract, "agentJson")?.as_str())?;
    let requirements = json!({
        "results": agent.get("results").cloned().unwrap_or_else(|| json!({})),
        "choices": contract["choices"],
        "mayInstruct": agent["instructs"] == true,
        "instructionsByChoice": contract["instructionsByChoice"],
        "defaultInstructions": contract["defaultInstructions"],
    });
    Ok(format!(
        "Return the outputSchema envelope with text describing the work you actually performed, \
         and submissionJson containing serialized AgSDL result tool arguments. \
         The inner object has only results, choice and instructions. \
         results maps declared names to produced values, respecting required, mediaType and schema. \
         Use {{\"results\":{{}}}} when no named results or route choice are required. \
         When choices is a list, include choice with exactly one listed value; otherwise omit choice. \
         For example, if approve is an allowed choice and there are no required named results, use \
         {{\"results\":{{}},\"choice\":\"approve\"}}. \
         Include instructions only if mayInstruct is true; the selected route requires a string or list \
         according to instructionsByChoice, falling back to defaultInstructions. \
         These requirements describe what to produce, not an object to copy: {requirements}. \
         The host validates your submission before accepting it. If rejected, correct it on this same thread."
    ))
}

pub(super) fn parse_envelope030(text: &str) -> HostResult<FinalEnvelope030> {
    validate_json(text)?;
    let envelope: FinalEnvelope030 = serde_json::from_str(text)?;
    Ok(envelope)
}

/// Stable generated keys avoid collisions and meet the app-server name rules.
/// Keep each resource separate and mark it as untrusted context.
pub(super) fn additional_context030(resources: &BTreeMap<String, String>) -> Value {
    let mut context = serde_json::Map::new();
    for (index, (name, value)) in resources.iter().enumerate() {
        let key = format!("resource_{index}");
        context.insert(
            key.clone(),
            json!({"kind":"untrusted","name":key,"value":format!("{name}: {value}")}),
        );
    }
    Value::Object(context)
}

pub(super) fn skill_tool030() -> Value {
    json!({"type":"function","name":"agsdl_load_skill","description":"Load a skill selected for the current AgSDL work. Unselected skills are unavailable. Skills grant no permissions.","inputSchema":{"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false},"deferLoading":false})
}

/// Native tool replies use only the recipient's captured bytes. There is no
/// path argument, filesystem read, or grant derived from the model's request.
pub(super) fn skill_reply030(
    params: &Value,
    thread: &str,
    turn: &str,
    skills: &[crate::content::SkillDescriptor],
    cancel: &CancellationToken,
) -> HostResult<Value> {
    if required(params, "threadId")? != thread || required(params, "turnId")? != turn {
        return Err(missing("skillOwner"));
    }
    if cancel.is_cancelled() {
        return Err(failure(
            "STOP_PENDING",
            "skills",
            "Skill loading was cancelled",
        ));
    }
    let args = &params["arguments"];
    let selected = (params["tool"] == "agsdl_load_skill"
        && params["namespace"].is_null()
        && args.as_object().is_some_and(|args| args.len() == 1))
    .then(|| {
        args["name"]
            .as_str()
            .and_then(|name| skills.iter().find(|skill| skill.key == name))
    })
    .flatten();
    let Some(skill) = selected else {
        return Ok(
            json!({"success":false,"contentItems":[{"type":"inputText","text":"SKILL_NOT_SELECTED: only a skill selected for the current work can be loaded by name."}]}),
        );
    };
    let crate::content::ContentPayload::Text { text } = &skill.source.payload else {
        return Err(missing("skillText"));
    };
    Ok(json!({"success":true,"contentItems":[{"type":"inputText","text":text}]}))
}

fn inline_source(source: &Value, document: &Value) -> HostResult<String> {
    let resolved = if let Some(name) = source.get("ref").and_then(Value::as_str) {
        document["content"]
            .get(name)
            .ok_or_else(|| missing("content"))?
    } else {
        source
    };
    let value = resolved.get("value").ok_or_else(|| missing("content"))?;
    Ok(value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string()))
}
pub(super) fn prompt_text(value: &Value, document: &Value) -> HostResult<String> {
    if let Some(text) = value.as_str() {
        return Ok(text.to_owned());
    }
    value
        .as_array()
        .ok_or_else(|| missing("prompt"))?
        .iter()
        .map(|source| inline_source(source, document))
        .collect::<HostResult<Vec<_>>>()
        .map(|p| p.join("\n\n"))
}
pub(super) fn mission_text030(
    message: &Value,
    declaration: &Value,
    input: &Value,
    document: &Value,
) -> HostResult<String> {
    let prompt = message
        .get("prompt")
        .or_else(|| declaration.get("prompt"))
        .or_else(|| message.is_null().then(|| input.get("prompt")).flatten());
    match prompt {
        Some(prompt) => prompt_text(prompt, document),
        None => Ok(
            "Complete the work using the provided context and return the required result.".into(),
        ),
    }
}
pub(super) fn append_resources(
    target: &mut BTreeMap<String, String>,
    resources: &Value,
    document: &Value,
    prefix: &str,
) -> HostResult<()> {
    if resources.is_null() {
        return Ok(());
    }
    for (name, source) in resources.as_object().ok_or_else(|| missing("resources"))? {
        target.insert(format!("{prefix}:{name}"), inline_source(source, document)?);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_preserves_submission_number_tokens_and_rejects_invalid_input() {
        let envelope = parse_envelope030(r#"{"text":"done","submissionJson":"{\"results\":{\"n\":9007199254740993,\"x\":1e999},\"choice\":\"approve\"}"}"#).unwrap();
        assert_eq!(
            envelope.submission_json,
            r#"{"results":{"n":9007199254740993,"x":1e999},"choice":"approve"}"#
        );
        // The controller decides whether an inner submission is valid and can
        // request a correction. The adapter must not preempt that decision.
        assert_eq!(
            parse_envelope030(r#"{"text":"x","submissionJson":"invalid"}"#)
                .unwrap()
                .submission_json,
            "invalid"
        );
        assert!(parse_envelope030(r#"{"text":"x","submissionJson":"{}","extra":true}"#).is_err());
    }

    #[test]
    fn resources_are_separate_untrusted_entries_with_valid_names() {
        let resources = BTreeMap::from([
            ("unsafe-name".into(), "one".into()),
            ("other".into(), "two".into()),
        ]);
        let context = additional_context030(&resources);
        assert_eq!(context.as_object().unwrap().len(), 2);
        for (key, entry) in context.as_object().unwrap() {
            assert!(key.len() <= 64 && key.bytes().next().unwrap().is_ascii_lowercase());
            assert!(key
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'));
            assert_eq!(entry["kind"], "untrusted");
            assert_eq!(entry["name"], *key);
        }
        assert_eq!(
            output_schema030()["required"],
            json!(["text", "submissionJson"])
        );
    }
}
