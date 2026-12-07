use serde::de::{self, IgnoredAny};
use serde::Deserialize;
use serde_json::{Map, Value};

/// Materialize provider and tool JSON while treating every object key literally.
pub(crate) fn value(raw: &str) -> serde_json::Result<Value> {
    serde_json::from_str::<IgnoredAny>(raw)?;
    exact_value(raw.trim_matches(JSON_WHITESPACE), 0)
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
