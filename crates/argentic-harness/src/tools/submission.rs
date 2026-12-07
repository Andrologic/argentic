use serde::de::{self, IgnoredAny};
use serde::Deserialize;
use serde_json::{Map, Value};

pub(super) fn validate(
    validator: &jsonschema::Validator,
    arguments: &str,
) -> Result<Value, String> {
    // Check the whole document before slicing it at member and item boundaries.
    serde_json::from_str::<IgnoredAny>(arguments).map_err(|e| e.to_string())?;
    let value =
        exact_value(arguments.trim_matches(JSON_WHITESPACE), 0).map_err(|e| e.to_string())?;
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

const JSON_WHITESPACE: [char; 4] = [' ', '\n', '\r', '\t'];

fn take<'a, T: Deserialize<'a>>(remaining: &mut &'a str) -> serde_json::Result<T> {
    let mut stream = serde_json::Deserializer::from_str(remaining).into_iter::<T>();
    let value = stream
        .next()
        .transpose()?
        .ok_or_else(|| <serde_json::Error as de::Error>::custom("Missing result tool value"))?;
    *remaining = remaining[stream.byte_offset()..].trim_start_matches(JSON_WHITESPACE);
    Ok(value)
}

fn take_fragment<'a>(remaining: &mut &'a str) -> serde_json::Result<&'a str> {
    let start = remaining.trim_start_matches(JSON_WHITESPACE);
    take::<IgnoredAny>(remaining)?;
    Ok(start[..start.len() - remaining.len()].trim_end_matches(JSON_WHITESPACE))
}

fn exact_value(raw: &str, depth: usize) -> serde_json::Result<Value> {
    if depth >= 128 {
        return Err(de::Error::custom(
            "Result tool arguments exceed the nesting limit",
        ));
    }
    // The full input and hence the delimiters have already been validated.
    match raw.as_bytes()[0] {
        b'{' => {
            let mut object = Map::new();
            let mut remaining = raw[1..raw.len() - 1].trim_matches(JSON_WHITESPACE);
            while !remaining.is_empty() {
                let key = take::<String>(&mut remaining)?;
                if object.contains_key(&key) {
                    return Err(de::Error::custom(format!(
                        "Duplicate result tool object member: {key}"
                    )));
                }
                remaining = &remaining[1..]; // Skip the colon.
                object.insert(key, exact_value(take_fragment(&mut remaining)?, depth + 1)?);
                remaining = remaining.strip_prefix(',').unwrap_or(remaining);
            }
            Ok(Value::Object(object))
        }
        b'[' => {
            let mut array = Vec::new();
            let mut remaining = raw[1..raw.len() - 1].trim_matches(JSON_WHITESPACE);
            while !remaining.is_empty() {
                array.push(exact_value(take_fragment(&mut remaining)?, depth + 1)?);
                remaining = remaining.strip_prefix(',').unwrap_or(remaining);
            }
            Ok(Value::Array(array))
        }
        _ => serde_json::from_str(raw),
    }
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
