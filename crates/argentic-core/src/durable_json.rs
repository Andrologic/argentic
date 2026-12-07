//! Exact structural equality for durable receipts. Retain the first authored text.
use serde::{
    de::{self, IgnoredAny},
    Deserialize, Serialize,
};
use serde_json::Value;
use std::collections::BTreeMap;

fn whitespace(c: char) -> bool {
    matches!(c, ' ' | '\n' | '\t' | '\r')
}

pub(crate) fn fragment(text: &str) -> serde_json::Result<&str> {
    // Validate as JSON without letting serde's private RawValue token change
    // the meaning of an ordinary object member.
    serde_json::from_str::<IgnoredAny>(text)?;
    Ok(text.trim_matches(whitespace))
}

fn read<'a, T: Deserialize<'a>>(remaining: &mut &'a str) -> serde_json::Result<T> {
    let mut stream = serde_json::Deserializer::from_str(remaining).into_iter::<T>();
    let value = stream
        .next()
        .transpose()?
        .ok_or_else(|| <serde_json::Error as de::Error>::custom("Missing JSON value"))?;
    *remaining = remaining[stream.byte_offset()..].trim_start_matches(whitespace);
    Ok(value)
}

fn read_fragment<'a>(remaining: &mut &'a str) -> serde_json::Result<&'a str> {
    let start = remaining.trim_start_matches(whitespace);
    read::<IgnoredAny>(remaining)?;
    Ok(start[..start.len() - remaining.len()].trim_end_matches(whitespace))
}

// Serde reports byte columns. Rebase errors from a borrowed slice only when
// reporting a failure, so traversing valid JSON does not scan its prefixes.
fn locate(root: &str, slice: &str, error: serde_json::Error) -> serde_json::Error {
    let prefix = &root[..slice.as_ptr() as usize - root.as_ptr() as usize];
    if prefix.is_empty() && error.line() != 0 {
        return error;
    }
    let line = error.line().max(1) + prefix.bytes().filter(|b| *b == b'\n').count();
    let column = if error.line() <= 1 {
        error.column().max(1) + prefix.rsplit('\n').next().unwrap_or("").len()
    } else {
        error.column()
    };
    let message = error.to_string();
    let suffix = format!(" at line {} column {}", error.line(), error.column());
    let detail = message.strip_suffix(&suffix).unwrap_or(&message);
    de::Error::custom(format_args!("{detail} at line {line} column {column}"))
}

// These helpers receive complete, syntax-checked JSON objects and arrays.
pub(crate) fn for_each_member<'a, K: Deserialize<'a>>(
    text: &'a str,
    mut visit: impl FnMut(K, &'a str) -> serde_json::Result<()>,
) -> serde_json::Result<()> {
    let mut remaining = text[1..text.len() - 1].trim_matches(whitespace);
    while !remaining.is_empty() {
        let current = remaining;
        let key = read::<K>(&mut remaining).map_err(|error| locate(text, current, error))?;
        remaining = &remaining[1..]; // Skip the colon.
        visit(key, read_fragment(&mut remaining)?)?;
        remaining = remaining.strip_prefix(',').unwrap_or(remaining);
    }
    Ok(())
}

fn fields(text: &str) -> serde_json::Result<BTreeMap<String, JsonFragment<'_>>> {
    let mut fields = BTreeMap::new();
    for_each_member(text, |key, raw| {
        if fields.insert(key, JsonFragment(raw)).is_some() {
            return Err(locate(text, raw, de::Error::custom("Duplicate JSON key")));
        }
        Ok(())
    })?;
    Ok(fields)
}

pub(crate) fn items(text: &str) -> serde_json::Result<Vec<&str>> {
    let mut remaining = text[1..text.len() - 1].trim_matches(whitespace);
    let mut items = Vec::new();
    while !remaining.is_empty() {
        items.push(read_fragment(&mut remaining)?);
        remaining = remaining.strip_prefix(',').unwrap_or(remaining);
    }
    Ok(items)
}
#[derive(PartialEq, Eq)]
enum Exact {
    Null,
    Bool(bool),
    String(String),
    Number(String),
    Array(Vec<Exact>),
    Object(BTreeMap<String, Exact>),
}
const MAX_JSON_DEPTH: usize = 128;
fn parse(text: &str) -> serde_json::Result<Exact> {
    parse_at_depth(text, fragment(text)?, 0)
}
fn parse_at_depth(root: &str, text: &str, depth: usize) -> serde_json::Result<Exact> {
    let locate_here = |error| locate(root, text, error);
    if depth >= MAX_JSON_DEPTH {
        return Err(locate_here(de::Error::custom(
            "JSON nesting limit exceeded",
        )));
    }
    Ok(match text.as_bytes()[0] {
        b'{' => Exact::Object(
            fields(text)
                .map_err(locate_here)?
                .into_iter()
                .map(|(key, value)| Ok((key, parse_at_depth(root, value.get(), depth + 1)?)))
                .collect::<serde_json::Result<_>>()?,
        ),
        b'[' => Exact::Array(
            items(text)?
                .into_iter()
                .map(|value| parse_at_depth(root, value, depth + 1))
                .collect::<serde_json::Result<_>>()?,
        ),
        b'"' => Exact::String(serde_json::from_str(text).map_err(locate_here)?),
        b'n' => Exact::Null,
        b't' => Exact::Bool(true),
        b'f' => Exact::Bool(false),
        _ => Exact::Number(number(text)),
    })
}
// Canonical coefficient/exponent, never floating point and never expansion by the exponent.
fn number(text: &str) -> String {
    let (negative, text) = text.strip_prefix('-').map_or((false, text), |t| (true, t));
    let (coefficient, exponent) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
    let fractional = coefficient
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    let digits = coefficient.replace('.', "");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return "0".into();
    }
    let significant = digits.trim_end_matches('0');
    let shift = (digits.len() - significant.len()) as i128 - fractional as i128;
    let exponent = signed_add(exponent, shift);
    format!(
        "{}{}e{}",
        if negative { "-" } else { "" },
        significant,
        exponent
    )
}
fn magnitude(value: &str) -> &str {
    let value = value.trim_start_matches('0');
    if value.is_empty() {
        "0"
    } else {
        value
    }
}
fn add(a: &str, b: &str) -> String {
    let mut result = Vec::new();
    let mut carry = 0;
    let mut a = a.bytes().rev();
    let mut b = b.bytes().rev();
    loop {
        let x = a.next();
        let y = b.next();
        if x.is_none() && y.is_none() && carry == 0 {
            break;
        }
        let sum = x.map_or(0, |v| v - b'0') + y.map_or(0, |v| v - b'0') + carry;
        result.push(b'0' + sum % 10);
        carry = sum / 10;
    }
    result.reverse();
    String::from_utf8(result).expect("decimal")
}
fn subtract(a: &str, b: &str) -> String {
    let mut result = Vec::new();
    let mut borrow: i16 = 0;
    let mut b = b.bytes().rev();
    for x in a.bytes().rev() {
        let mut digit = (x - b'0') as i16 - b.next().map_or(0, |v| (v - b'0') as i16) - borrow;
        borrow = i16::from(digit < 0);
        if digit < 0 {
            digit += 10;
        }
        result.push(b'0' + digit as u8);
    }
    result.reverse();
    magnitude(&String::from_utf8(result).expect("decimal")).to_owned()
}
fn signed_add(exponent: &str, shift: i128) -> String {
    let negative = exponent.starts_with('-');
    let a = magnitude(exponent.trim_start_matches(['-', '+']));
    let shift_text = shift.to_string();
    let b = magnitude(shift_text.trim_start_matches('-'));
    let (negative, result) = if negative == (shift < 0) {
        (negative, add(a, b))
    } else {
        match a.len().cmp(&b.len()).then_with(|| a.cmp(b)) {
            std::cmp::Ordering::Less => (shift < 0, subtract(b, a)),
            _ => (negative, subtract(a, b)),
        }
    };
    format!(
        "{}{}",
        if negative && result != "0" { "-" } else { "" },
        result
    )
}
/// Decode metadata without treating user object keys as serde_json internal tokens.
/// Use [at_path] when retaining data for exact comparisons.
pub fn value(text: &str) -> serde_json::Result<Value> {
    fn at_depth(root: &str, text: &str, depth: usize) -> serde_json::Result<Value> {
        let locate_here = |error| locate(root, text, error);
        if depth >= MAX_JSON_DEPTH {
            return Err(locate_here(de::Error::custom(
                "JSON nesting limit exceeded",
            )));
        }
        match text.as_bytes()[0] {
            b'{' => Ok(Value::Object(
                fields(text)
                    .map_err(locate_here)?
                    .into_iter()
                    .map(|(key, raw)| Ok((key, at_depth(root, raw.get(), depth + 1)?)))
                    .collect::<serde_json::Result<_>>()?,
            )),
            b'[' => Ok(Value::Array(
                items(text)?
                    .into_iter()
                    .map(|raw| at_depth(root, raw, depth + 1))
                    .collect::<serde_json::Result<_>>()?,
            )),
            // Match the integer representation used by serde_json 1.0.151.
            _ if text == "-0" => Ok(Value::from(0)),
            _ => serde_json::from_str(text).map_err(locate_here),
        }
    }
    at_depth(text, fragment(text)?, 0)
}
/// A syntax-checked slice of the original JSON, with surrounding whitespace removed.
#[derive(Clone, Copy, Debug)]
pub struct JsonFragment<'a>(&'a str);
impl<'a> JsonFragment<'a> {
    /// Returns the original JSON bytes, including number tokens and member names.
    pub fn get(&self) -> &'a str {
        self.0
    }
}

/// Read immediate object members without decoding their values.
pub fn object(text: &str) -> serde_json::Result<BTreeMap<String, JsonFragment<'_>>> {
    let raw = fragment(text)?;
    if !raw.starts_with('{') {
        return Err(locate(
            text,
            raw,
            de::Error::custom("Expected a JSON object"),
        ));
    }
    fields(raw).map_err(|error| locate(text, raw, error))
}

/// Read immediate array elements without decoding their values.
pub fn array(text: &str) -> serde_json::Result<Vec<&str>> {
    let raw = fragment(text)?;
    if !raw.starts_with('[') {
        return Err(locate(
            text,
            raw,
            de::Error::custom("Expected a JSON array"),
        ));
    }
    items(raw)
}

/// Select object members while preserving their original JSON bytes.
pub fn at_path<'a>(text: &'a str, path: &[&str]) -> serde_json::Result<Option<JsonFragment<'a>>> {
    let mut raw = fragment(text)?;
    for key in path {
        if !raw.starts_with('{') {
            return Ok(None);
        }
        let Some(value) = fields(raw)
            .map_err(|error| locate(text, raw, error))?
            .remove(*key)
        else {
            return Ok(None);
        };
        raw = value.get();
    }
    Ok(Some(JsonFragment(raw)))
}
pub fn validate(text: &str) -> serde_json::Result<()> {
    parse(text).map(|_| ())
}
pub fn equal(a: &str, b: &str) -> serde_json::Result<bool> {
    Ok(parse(a)? == parse(b)?)
}
pub fn equal_optional(a: Option<&str>, b: Option<&str>) -> serde_json::Result<bool> {
    match (a, b) {
        (Some(a), Some(b)) => equal(a, b),
        (None, None) => Ok(true),
        _ => Ok(false),
    }
}
// DTO contracts identify embedded exact values with their Json suffix. Identity and
// ordinary text fields remain byte-for-byte comparisons, including authoredSource.
pub fn record_equal<T: Serialize>(a: &T, b: &T) -> serde_json::Result<bool> {
    fn compare(a: &Value, b: &Value) -> serde_json::Result<bool> {
        match (a, b) {
            (Value::Object(a), Value::Object(b)) => {
                if a.len() != b.len() {
                    return Ok(false);
                }
                for (key, a) in a {
                    let Some(b) = b.get(key) else {
                        return Ok(false);
                    };
                    let matches = if key.ends_with("Json") {
                        match (a, b) {
                            (Value::String(a), Value::String(b)) => equal(a, b)?,
                            _ => compare(a, b)?,
                        }
                    } else {
                        compare(a, b)?
                    };
                    if !matches {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (Value::Array(a), Value::Array(b)) => {
                if a.len() != b.len() {
                    return Ok(false);
                }
                for (a, b) in a.iter().zip(b) {
                    if !compare(a, b)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => Ok(a == b),
        }
    }
    compare(&serde_json::to_value(a)?, &serde_json::to_value(b)?)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nested_errors_report_coordinates_in_the_original_document() {
        let duplicate = "{\n  \"outer\": {\n    \"a\": 1, \"a\": 2\n  }\n}";
        for error in [
            validate(duplicate).unwrap_err(),
            value(duplicate).unwrap_err(),
            at_path(duplicate, &["outer", "a"]).unwrap_err(),
        ] {
            assert_eq!((error.line(), error.column()), (3, 18));
        }
        let invalid = " \n{\"outer\": {\n  \"a\": \"\\ud800\"\n}}";
        let expected = serde_json::from_str::<Value>(invalid).unwrap_err();
        let error = value(invalid).unwrap_err();
        assert_eq!(
            (error.line(), error.column()),
            (expected.line(), expected.column())
        );
    }

    #[test]
    fn materialized_integer_negative_zero_matches_existing_source_bytes() {
        let raw = r#"{"values":[-0,-0.0,1e9999]}"#;
        let expected = r#"{"values":[0,-0.0,1e+9999]}"#;
        assert_eq!(value(raw).unwrap().to_string(), expected);
        assert_eq!(
            crate::parse_source_json(raw.as_bytes(), &crate::SourceBudget::default())
                .unwrap()
                .to_string(),
            expected
        );
        assert_eq!(at_path("-0", &[]).unwrap().unwrap().get(), "-0");
    }

    #[test]
    fn deep_input_is_rejected_before_native_stack_exhaustion() {
        let nested = format!(
            "{}0{}",
            "[".repeat(MAX_JSON_DEPTH + 1),
            "]".repeat(MAX_JSON_DEPTH + 1)
        );
        assert!(validate(&nested).is_err());
        assert!(equal(&nested, &nested).is_err());
        assert!(value(&nested).is_err());
        let bounded = format!("{}0{}", "[".repeat(32), "]".repeat(32));
        assert!(equal(&bounded, &bounded).unwrap());
    }
    #[test]
    fn member_selection_preserves_public_private_token_keys_and_exact_numbers() {
        let source = r#"{"flow":{"steps":{"a":{"type":"prepare","message":{"resources":{"value":{"value":{"$serde_json::private::Number":"1"}}}}}}},"bindings":{"b":{"schema":{"$serde_json::private::RawValue":"[true]"}}},"data":1e9999}"#;
        for (path, expected) in [
            (
                vec![
                    "flow",
                    "steps",
                    "a",
                    "message",
                    "resources",
                    "value",
                    "value",
                ],
                r#"{"$serde_json::private::Number":"1"}"#,
            ),
            (
                vec!["bindings", "b", "schema"],
                r#"{"$serde_json::private::RawValue":"[true]"}"#,
            ),
            (vec!["data"], "1e9999"),
        ] {
            assert_eq!(at_path(source, &path).unwrap().unwrap().get(), expected);
        }
        assert!(at_path(source, &["missing"]).unwrap().is_none());
        assert!(at_path(source, &["data", "missing"]).unwrap().is_none());
        assert!(at_path(r#"{"a":1,"a":2}"#, &["a"]).is_err());
        for raw in [
            r#"{"$serde_json::private::Number":"not a number"}"#,
            r#"{"$serde_json::private::RawValue":"not JSON"}"#,
        ] {
            assert!(value(raw).unwrap().is_object());
            assert!(equal(raw, &serde_json::to_string(&value(raw).unwrap()).unwrap()).unwrap());
        }
    }
    #[test]
    fn equality_is_mathematical_and_lossless() {
        for (a, b) in [
            ("1", "1e0"),
            ("-0.00", "0"),
            ("100e-2", "1"),
            (r#"{"a":1,"b":[true,null]}"#, r#"{"b":[true,null],"a":1.0}"#),
            (
                "10e9999999999999999999999999999",
                "1e10000000000000000000000000000",
            ),
        ] {
            assert!(equal(a, b).unwrap(), "{a} != {b}");
        }
        for (a, b) in [
            ("true", "1"),
            ("9007199254740992", "9007199254740993"),
            ("1e9999", "2e9999"),
            ("[1,2]", "[2,1]"),
        ] {
            assert!(!equal(a, b).unwrap());
        }
        assert!(validate(r#"{"x":1,"x":2}"#).is_err());
        assert!(validate("1e9999").is_ok());
    }
}

/// Materialize a bounded positive native counter without passing through floating point.
pub fn positive_integer(token: &str) -> Option<String> {
    let Exact::Number(canonical) = parse(token).ok()? else {
        return None;
    };
    let (digits, exponent) = canonical.split_once('e')?;
    if digits.starts_with('-') {
        return None;
    }
    let exponent: usize = exponent.parse().ok()?;
    if digits.len().checked_add(exponent)? > 4096 {
        return None;
    }
    Some(format!("{}{}", digits, "0".repeat(exponent)))
}

#[cfg(test)]
mod counter_tests {
    #[test]
    fn positive_counter_is_exact_and_bounded() {
        for (token, expected) in [
            ("1e20", "100000000000000000000"),
            ("9007199254740993", "9007199254740993"),
            ("1.20e2", "120"),
        ] {
            assert_eq!(super::positive_integer(token).as_deref(), Some(expected));
        }
        for token in [
            "0",
            "-1",
            "0.1",
            "1e999999999999999999999",
            "1e4096",
            "\"3\"",
        ] {
            assert!(super::positive_integer(token).is_none());
        }
    }
}

/// Compare decoded structure and string values while retaining each number's
/// original token. Both inputs are first checked for duplicate keys and depth.
pub fn document_tokens_equal(a: &str, b: &str) -> serde_json::Result<bool> {
    fn compare(a: &str, b: &str) -> serde_json::Result<bool> {
        match (a.as_bytes()[0], b.as_bytes()[0]) {
            (b'{', b'{') => {
                let a = fields(a)?;
                let b = fields(b)?;
                if a.len() != b.len() {
                    return Ok(false);
                }
                for (key, value) in &a {
                    let Some(other) = b.get(key) else {
                        return Ok(false);
                    };
                    if !compare(value.get(), other.get())? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (b'[', b'[') => {
                let a = items(a)?;
                let b = items(b)?;
                if a.len() != b.len() {
                    return Ok(false);
                }
                for (left, right) in a.iter().zip(&b) {
                    if !compare(left, right)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (b'"', b'"') => {
                Ok(serde_json::from_str::<String>(a)? == serde_json::from_str::<String>(b)?)
            }
            _ => Ok(a == b),
        }
    }
    validate(a)?;
    validate(b)?;
    compare(a.trim_matches(whitespace), b.trim_matches(whitespace))
}
