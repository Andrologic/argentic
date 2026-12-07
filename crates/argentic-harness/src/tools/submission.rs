use serde_json::Value;

pub(super) fn validate(
    validator: &jsonschema::Validator,
    arguments: &str,
) -> Result<Value, String> {
    let value = crate::json::value(arguments).map_err(|e| e.to_string())?;
    let object = value
        .as_object()
        .ok_or("Result tool arguments must be an object")?;
    for key in object.keys() {
        if !matches!(key.as_str(), "results" | "choice" | "instructions") {
            return Err(format!("Unknown result tool argument: {key}"));
        }
    }
    if object
        .get("results")
        .is_some_and(|results| !results.is_object())
    {
        return Err("/results: must be an object".into());
    }
    validator
        .validate(&value)
        .map_err(|e| format!("{}: {e}", e.instance_path()))?;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submissions_allow_literal_private_keys_at_each_result_depth() -> Result<(), String> {
        let validator = jsonschema::validator_for(&Value::Bool(true)).map_err(|e| e.to_string())?;
        let raw = r#" {"results":{"$serde_json::private::RawValue":[{"inner":{"$serde_json::private::RawValue":9007199254740993}}]}} "#;
        let value = validate(&validator, raw)?;
        assert_eq!(
            value["results"]["$serde_json::private::RawValue"][0]["inner"]
                ["$serde_json::private::RawValue"],
            9007199254740993u64
        );
        let duplicate = r#"{"results":{"a":[{"$serde_json::private::RawValue":1,"$serde_json::private::RawValue":2}]}}"#;
        let Err(error) = validate(&validator, duplicate) else {
            panic!("duplicate literal member was accepted");
        };
        assert!(
            error.contains("Duplicate result tool object member"),
            "{error}"
        );
        Ok(())
    }
}
