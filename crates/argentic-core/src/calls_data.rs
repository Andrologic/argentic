//! Pure call data. Native admission, transports and physical receipts remain with
//! the host. Ordinary UTF-16 metadata is separate from authored exact JSON.
use super::{
    error::Failure,
    exact::{
        self,
        values::{clone, decimal},
        Object, Value as E,
    },
    messages,
    native::{self, o, s, Text, Value},
    resource::{json_depth, quoted_bytes, MAX_CALL_OUTPUT_BYTES, MAX_WORK_OUTPUT_DEPTH},
};
#[derive(Clone, Debug)]
pub(crate) enum Error {
    Failure(native::Error),
    Exception { name: Text, message: Text },
}
pub(crate) type Result<T> = std::result::Result<T, Error>;
impl From<Failure> for Error {
    fn from(e: Failure) -> Self {
        Self::Failure(e.into())
    }
}
impl From<native::Error> for Error {
    fn from(e: native::Error) -> Self {
        Self::Failure(e)
    }
}
impl From<native::SyntaxError> for Error {
    fn from(e: native::SyntaxError) -> Self {
        Self::Exception {
            name: Text::from("SyntaxError"),
            message: e.message,
        }
    }
}
pub(crate) fn exception<T>(name: &str, message: &str) -> Result<T> {
    Err(Error::Exception {
        name: Text::from(name),
        message: Text::from(message),
    })
}
pub(crate) fn fail<T>(code: &'static str, p: &str, message: &str) -> Result<T> {
    Err(Failure::new(code, p, message).into())
}
pub(crate) fn text(v: &Value) -> Result<&Text> {
    v.text().ok_or_else(|| Error::Exception {
        name: Text::from("TypeError"),
        message: Text::from("Expected text."),
    })
}
pub(crate) fn decode(v: &Value) -> Result<E> {
    let raw = match v {
        Value::String(t) => t.utf8(),
        Value::Undefined => Some(String::new()),
        _ => Some(v.stringify()),
    };
    Ok(exact::decode(&raw.ok_or_else(|| {
        Failure::new("PARSE", "", "Invalid or unsupported exact JSON.")
    })?)?)
}
pub(crate) fn dto<T: serde::de::DeserializeOwned>(v: &Value) -> Result<T> {
    serde_json::from_str(&v.stringify()).map_err(|_| Error::Exception {
        name: Text::from("TypeError"),
        message: Text::from("Invalid captured data."),
    })
}
pub(crate) fn encoded(v: &E) -> Value {
    s(exact::encode(v))
}
pub(crate) fn prepare_call(step_json: &Value, source: &Value, input: &Value) -> Result<Value> {
    let step = decode(step_json)?;
    let step = exact::record(Some(&step), "")?;
    let has = |k| step.contains_key(k);
    if step.get("type").and_then(E::as_str) != Some("call") || has("command") == has("mcp") {
        return fail("SHAPE", "", "A call has exactly one command or MCP tool.");
    }
    if has("command") {
        if has("arguments") || has("answerTimeoutMs") {
            return fail("SHAPE", "", "MCP-only fields on command.");
        }
        let command = exact::text(step.get("command"), "")?;
        if has("parse")
            && !matches!(
                step.get("parse").and_then(E::as_str),
                Some("lines" | "json")
            )
        {
            return fail("SHAPE", "/parse", "Unknown command parser.");
        }
        let mut result = o([("kind", s("command")), ("command", s(command))]);
        if let Some(parse) = step.get("parse") {
            result.set("parse", s(exact::text(Some(parse), "")?));
        }
        return Ok(result);
    }
    if has("parse") {
        return fail("SHAPE", "/parse", "parse applies only to commands.");
    }
    let mcp = exact::record(step.get("mcp"), "")?;
    if mcp.iter().any(|(name, value)| match name {
        "server" | "tool" => false,
        "requestSecret" => !matches!(value, E::Bool(_)),
        _ => true,
    }) {
        return fail("SHAPE", "/mcp", "Invalid MCP target.");
    }
    let output = decode(source.get("outputJson"))?;
    let run_input = (!input.is_nullish()).then(|| decode(input)).transpose()?;
    let empty = E::Object(Object::default());
    let arguments = step
        .get("arguments")
        .filter(|v| !matches!(v, E::Null))
        .unwrap_or(&empty);
    let mut args = Object::default();
    for (name, raw) in exact::record(Some(arguments), "")?.iter() {
        let operand = exact::record(Some(raw), "")?;
        let mut fields = operand.iter();
        let value = match (fields.next(), fields.next(), run_input.as_ref()) {
            (Some(("value", value)), None, _) => clone(value),
            (Some(("path", path)), None, _) => messages::read_path(&output, path)?,
            (Some(("input", path)), None, Some(value)) => messages::read_path(value, path)?,
            (_, _, None) => {
                return fail("OPERAND", "", "An operand contains exactly value or path.")
            }
            _ => {
                return fail(
                    "OPERAND",
                    "",
                    "An operand contains exactly value, path, or input.",
                )
            }
        };
        args.set(name.to_owned(), value);
    }
    Ok(o([
        ("kind", s("mcp")),
        ("server", s(exact::text(mcp.get("server"), "")?)),
        ("tool", s(exact::text(mcp.get("tool"), "")?)),
        ("argumentsJson", encoded(&E::Object(args))),
    ]))
}
pub(crate) fn command_output(prepared: &Value, receipt: &Value) -> Result<Value> {
    if !receipt.get("complete").truthy() {
        return fail(
            "OUTPUT_INVALID",
            "",
            "Cannot normalize an incomplete command receipt.",
        );
    }
    let exit = decode(receipt.get("exitCodeJson"))?;
    let Some(number) = exit.as_number() else {
        return fail("OUTPUT_INVALID", "", "Expected an integer exit status.");
    };
    let decimal = decimal(number);
    if decimal.exponent.is_negative() {
        return fail("OUTPUT_INVALID", "", "Expected an integer exit status.");
    }
    let mut data = format!(
        "{{\"exitCode\":{},\"output\":{}",
        exact::encode(&exit),
        receipt.get("output").stringify()
    );
    if prepared.get("parse").eq_str("lines") {
        let parts: Vec<_> = text(receipt.get("stdout"))?
            .units()
            .split(|u| *u == 10)
            .collect();
        let values = parts.iter().enumerate().filter_map(|(i, line)| {
            let line = if i + 1 < parts.len() && line.last() == Some(&13) {
                &line[..line.len() - 1]
            } else {
                line
            };
            (!line.is_empty()).then(|| s(Text::from_units(line.to_vec())))
        });
        data.push_str(&format!(",\"value\":{}", native::a(values).stringify()));
    } else if prepared.get("parse").eq_str("json") {
        let value = decode(receipt.get("stdout")).map_err(|_| {
            Error::from(Failure::new(
                "OUTPUT_INVALID",
                "",
                "Command stdout is not one exact JSON value.",
            ))
        })?;
        data.push_str(&format!(",\"value\":{}", exact::encode(&value)));
    }
    data.push('}');
    accepted_output(format!(
        "{{\"outcome\":\"{}\",\"data\":{data}}}",
        if decimal.digits == "0" {
            "passed"
        } else {
            "failed"
        }
    ))
}
/// Refuse a normalized call output that later route steps could not carry,
/// so the call fails with `OUTPUT_INVALID` and its route error handling
/// applies, instead of the delivery failing as an engine error.
fn accepted_output(output: String) -> Result<Value> {
    if json_depth(&output) > MAX_WORK_OUTPUT_DEPTH {
        return fail(
            "OUTPUT_INVALID",
            "",
            &format!("Call output nests more than {MAX_WORK_OUTPUT_DEPTH} levels."),
        );
    }
    if quoted_bytes(&output) > MAX_CALL_OUTPUT_BYTES {
        return fail(
            "OUTPUT_INVALID",
            "",
            &format!("Call output exceeds {MAX_CALL_OUTPUT_BYTES} bytes."),
        );
    }
    Ok(s(output))
}
pub(crate) fn mcp_output(receipt: &Value) -> Result<Value> {
    let data = if receipt.has("structuredContentJson") {
        exact::encode(&decode(receipt.get("structuredContentJson"))?)
    } else {
        receipt.get("text").stringify()
    };
    accepted_output(format!(
        "{{\"outcome\":\"{}\",\"data\":{data}}}",
        if receipt.get("isError").truthy() {
            "failed"
        } else {
            "passed"
        }
    ))
}
pub(crate) fn evaluate_call_data(input: &Value) -> Result<Value> {
    let result = (|| {
        if input.get("operation").eq_str("prepare") {
            Ok(o([
                ("kind", s("prepared")),
                (
                    "prepared",
                    prepare_call(
                        input.get("stepJson"),
                        input.get("source"),
                        input.get("runInputJson"),
                    )?,
                ),
            ]))
        } else {
            let output = if input.get("prepared").get("kind").eq_str("command") {
                command_output(input.get("prepared"), input.get("receipt"))?
            } else {
                mcp_output(input.get("receipt"))?
            };
            Ok(o([("kind", s("completed")), ("outputJson", output)]))
        }
    })();
    match result {
        Err(Error::Failure(e)) => Ok(s(
            o([("kind", s("failed")), ("code", s(e.code))]).stringify()
        )),
        Ok(v) => Ok(s(v.stringify())),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::argentic_core::{durable_json, native::JsonDecoder, native_json::Decoder};

    fn parse(raw: &str) -> Value {
        Decoder(|raw| Ok(raw.to_owned()))
            .parse(&Text::from(raw))
            .unwrap()
    }

    fn nested(depth: usize) -> String {
        format!("{}0{}", "[".repeat(depth), "]".repeat(depth))
    }

    /// Normalize a successful command receipt; `Ok` holds the output.
    fn command(parse_as: Option<&str>, stdout: &str) -> std::result::Result<String, String> {
        let mut prepared = serde_json::json!({"kind": "command", "command": "x"});
        if let Some(p) = parse_as {
            prepared["parse"] = p.into();
        }
        let receipt = serde_json::json!({"stdout": stdout, "stderr": "", "output": stdout,
            "exitCodeJson": "0", "complete": true});
        match command_output(&parse(&prepared.to_string()), &parse(&receipt.to_string())) {
            Ok(output) => Ok(output.text().unwrap().lossy()),
            Err(Error::Failure(e)) => Err(e.code.to_owned()),
            Err(_) => panic!("unexpected exception"),
        }
    }

    #[test]
    fn command_json_too_deep_to_deliver_is_invalid_output() {
        // The output nests stdout two levels deeper (`data/value`).
        let deepest = MAX_WORK_OUTPUT_DEPTH - 2;
        let output = command(Some("json"), &nested(deepest)).unwrap();
        assert_eq!(json_depth(&output), MAX_WORK_OUTPUT_DEPTH);
        durable_json::validate(&output).unwrap();
        // 126 and 127 are valid stdout whose output used to be refused only by
        // the runtime, as an engine error that interrupted the run.
        for depth in [deepest + 1, 126, 127, 128, 200, 100_000] {
            assert_eq!(
                command(Some("json"), &nested(depth)).err().as_deref(),
                Some("OUTPUT_INVALID"),
                "{depth}"
            );
        }
        // Unparsed stdout is a string at any depth.
        assert!(command(None, &nested(200)).is_ok());
    }

    #[test]
    fn mcp_structured_content_too_deep_to_deliver_is_invalid_output() {
        let mcp = |depth: usize| {
            let receipt = serde_json::json!({"isError": false, "text": "",
                "structuredContentJson": nested(depth)});
            mcp_output(&parse(&receipt.to_string())).map_err(|e| match e {
                Error::Failure(e) => e.code,
                Error::Exception { .. } => panic!("unexpected exception"),
            })
        };
        assert!(mcp(MAX_WORK_OUTPUT_DEPTH - 1).is_ok());
        for depth in [MAX_WORK_OUTPUT_DEPTH, 127] {
            assert_eq!(mcp(depth).err(), Some("OUTPUT_INVALID"));
        }
    }

    #[test]
    fn call_output_too_large_to_route_is_invalid_output() {
        // `{"outcome":"passed","data":{"exitCode":0,"output":"…"}}` quoted.
        let envelope = quoted_bytes(r#"{"outcome":"passed","data":{"exitCode":0,"output":""}}"#);
        let fits = "x".repeat(MAX_CALL_OUTPUT_BYTES - envelope);
        let output = command(None, &fits).unwrap();
        assert_eq!(quoted_bytes(&output), MAX_CALL_OUTPUT_BYTES);
        let larger = format!("{fits}x");
        assert_eq!(
            command(None, &larger).err().as_deref(),
            Some("OUTPUT_INVALID")
        );
        // Parsing repeats stdout in the output, so half of it is enough.
        let lines = "x\n".repeat(MAX_CALL_OUTPUT_BYTES / 4);
        assert_eq!(
            command(Some("lines"), &lines).err().as_deref(),
            Some("OUTPUT_INVALID")
        );
    }
}
