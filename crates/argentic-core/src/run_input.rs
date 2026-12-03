//! Admission and selection of the experimental run input.
use crate::{
    calculation::Failure,
    exact::{self, Object, Value},
    valueschema, SourceBudget,
};

fn invalid(pointer: &str, message: impl Into<String>) -> Failure {
    Failure {
        code: "INPUT_INVALID".into(),
        pointer: pointer.into(),
        message: message.into(),
    }
}

pub(crate) fn accept(
    document: &Object,
    message_json: Option<&str>,
    budget: &SourceBudget,
) -> Result<Option<String>, Failure> {
    if document.get("contract").and_then(Value::as_str) != Some(crate::RUN_INPUT_PROTOTYPE) {
        return Ok(None);
    }
    let schema = document
        .get("flow")
        .and_then(Value::as_object)
        .and_then(|flow| flow.get("input"));
    let message = message_json
        .map(|raw| {
            budget.json_input(raw.as_bytes(), "/entry")?;
            exact::decode(raw).map_err(|error| invalid("/entry", error.message))
        })
        .transpose()?;
    let input = message
        .as_ref()
        .and_then(Value::as_object)
        .and_then(|message| message.get("resources"))
        .and_then(Value::as_object)
        .and_then(|resources| resources.get("input"));
    let Some(schema) = schema else {
        return if input.is_some() {
            Err(invalid("", "flow declares no input"))
        } else {
            Ok(None)
        };
    };
    let value = input
        .and_then(Value::as_object)
        .and_then(|resource| resource.get("value"))
        .ok_or_else(|| invalid("", "flow input is required as an inline entry resource"))?;
    validate(value, schema, budget).map(Some)
}

fn validate(value: &Value, schema: &Value, budget: &SourceBudget) -> Result<String, Failure> {
    let diagnostics =
        valueschema::validate_with_budget(value, schema, &[], budget).map_err(|error| {
            error
                .limit
                .unwrap_or_else(|| invalid("", "invalid input schema"))
        })?;
    if let Some((pointer, message)) = diagnostics.into_iter().next() {
        return Err(invalid(&pointer, message));
    }
    Ok(exact::encode(value))
}

/// Validate and encode a JSON launch value against a checked value schema.
pub fn validate_run_input(
    schema_json: &str,
    value_json: &str,
    budget: &SourceBudget,
) -> Result<String, Failure> {
    budget.json_input(schema_json.as_bytes(), "/inputSchema")?;
    budget.json_input(value_json.as_bytes(), "/entry")?;
    let schema =
        exact::decode(schema_json).map_err(|error| invalid("/inputSchema", error.message))?;
    let value = exact::decode(value_json).map_err(|error| invalid("", error.message))?;
    validate(&value, &schema, budget)
}

/// Revalidate the retained value against the exact captured source before admission.
pub fn accept_run_input(
    document_json: &str,
    message_json: Option<&str>,
    budget: &SourceBudget,
) -> Result<Option<String>, Failure> {
    budget.json_input(document_json.as_bytes(), "/source")?;
    let document =
        exact::decode(document_json).map_err(|error| invalid("/source", error.message))?;
    let document = document
        .as_object()
        .ok_or_else(|| invalid("/source", "expected a document"))?;
    accept(document, message_json, budget)
}
