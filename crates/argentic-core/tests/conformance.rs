use argentic_core::{
    validate_document_json, AGSDL_030, AGSDL_040, AGSDL_050, AGSDL_070, RUN_INPUT_PROTOTYPE,
    SUPPORTED_CONTRACTS,
};
use serde_json::{json, Value};
use std::{collections::BTreeSet, fs, path::Path};

const EXAMPLE: &[u8] = include_bytes!("fixtures/conformance/modules/example/module.json");
const LIMITED: &[u8] = include_bytes!("fixtures/conformance/modules/limited/module.json");

#[test]
fn published_agsdl_030_cases_have_the_expected_diagnostic_codes() {
    let expected: Value =
        serde_json::from_str(include_str!("fixtures/conformance/expected.json")).unwrap();
    let expected = expected.as_object().unwrap();
    let cases = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/conformance/cases");
    let actual_cases: BTreeSet<_> = cases
        .read_dir()
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(expected.len(), 144);
    assert_eq!(
        actual_cases,
        expected.keys().map(|name| format!("{name}.json")).collect()
    );

    for (name, expected) in expected {
        let bytes = fs::read(cases.join(format!("{name}.json"))).unwrap();
        let report = validate_document_json(&bytes, Some(&[EXAMPLE, LIMITED])).unwrap();
        let report: Value = serde_json::from_str(&report).unwrap();
        assert_eq!(report["contract"], "agsdl-0.3.0", "{name}");
        check_diagnostics(name, &report, expected);
    }
}

fn check_diagnostics(name: &str, report: &Value, expected: &Value) {
    assert_eq!(
        report["valid"],
        expected["errors"].as_array().unwrap().is_empty(),
        "{name}"
    );
    for (severity, field) in [("error", "errors"), ("warning", "warnings")] {
        let actual: BTreeSet<_> = report["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|diagnostic| diagnostic["severity"] == severity)
            .map(|diagnostic| diagnostic["code"].as_str().unwrap())
            .collect();
        let wanted = expected[field]
            .as_array()
            .unwrap()
            .iter()
            .map(|code| code.as_str().unwrap())
            .collect();
        assert_eq!(actual, wanted, "{name} {field}");
    }
}

#[test]
fn published_agsdl_050_and_070_cases_match_the_pinned_reader() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let example = include_bytes!("fixtures/conformance-040/modules/example/module.json");
    let limited = include_bytes!("fixtures/conformance-040/modules/limited/module.json");
    let mut failures = Vec::new();
    for (directory, count) in [("conformance-050", 44), ("conformance-070", 43)] {
        let dir = fixtures.join(directory);
        let expected: Value =
            serde_json::from_slice(&fs::read(dir.join("expected.json")).unwrap()).unwrap();
        let cases = dir.join("cases");
        let expected = expected.as_object().unwrap();
        assert_eq!(expected.len(), count);
        assert_eq!(cases.read_dir().unwrap().count(), count);
        for (name, expected) in expected {
            let bytes = fs::read(cases.join(format!("{name}.json"))).unwrap();
            let report: Value = match argentic_core::validate_portable_document_json(
                &bytes,
                Some(&[example, limited]),
            ) {
                Ok(report) => serde_json::from_str(&report).unwrap(),
                Err(error) => {
                    failures.push(format!("{directory}/{name}: {error:?}"));
                    continue;
                }
            };
            for (severity, field) in [("error", "errors"), ("warning", "warnings")] {
                let codes: BTreeSet<_> = report["diagnostics"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|d| d["severity"] == severity)
                    .map(|d| d["code"].as_str().unwrap())
                    .collect();
                if json!(codes) != expected[field] {
                    failures.push(format!(
                        "{directory}/{name}: expected {field} {}, got {codes:?}",
                        expected[field]
                    ));
                }
            }
            assert_eq!(
                report["valid"],
                report["diagnostics"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|d| d["severity"] != "error"),
                "{name}"
            );
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn composition_diagnostics_identify_the_use_that_owns_the_route() {
    let document = include_bytes!("fixtures/conformance-050/cases/composition-input.json");
    let report: Value =
        serde_json::from_str(&validate_document_json(document, None).unwrap()).unwrap();
    assert_eq!(
        report["diagnostics"][0]["step"],
        json!(["lookup", "lookup"])
    );

    // The selection was authored outside the body which supplies its value.
    let document = include_bytes!("fixtures/conformance-040/cases/compose-output-fanout.json");
    let module = include_bytes!("fixtures/conformance-040/modules/example/module.json");
    let report: Value =
        serde_json::from_str(&validate_document_json(document, Some(&[module])).unwrap()).unwrap();
    let diagnostic = &report["diagnostics"][0];
    assert_eq!(diagnostic["code"], "MESSAGE_PATH");
    assert_eq!(
        diagnostic["path"],
        "/flow/steps/plan/next/listed/message/resources/file/from"
    );
    assert!(diagnostic.get("step").is_none());
}

#[test]
fn handled_error_is_a_normal_join_input_after_a_wait() {
    let mut document = json!({
        "contract":AGSDL_070, "id":"handled", "agents":{},
        "mcpServers":{"m":{"url":"https://example.org/mcp"}},
        "flow":{"entry":"s","steps":{
            "s":{"type":"call","command":"start","next":["b","c"]},
            "b":{"type":"call","command":"b","next":[],"onError":"later"},
            "later":{"type":"wait","durationMs":1,"next":"merge"},
            "c":{"type":"call","command":"c","next":"merge"},
            "merge":{"type":"join","next":"q"},
            "q":{"type":"call","mcp":{"server":"m","tool":"test"},"arguments":{
                "code":{"path":["branches","b","error","code"]}
            }}
        }}
    });
    let validate = |doc: &Value| {
        serde_json::from_str::<Value>(
            &validate_document_json(doc.to_string().as_bytes(), None).unwrap(),
        )
        .unwrap()
    };
    let report = validate(&document);
    assert_eq!(report["valid"], true, "{report}");
    assert_eq!(report["joins"]["merge"]["branches"], json!(["b", "c"]));
    document["flow"]["steps"]["b"]["next"] = json!("later");
    let report = validate(&document);
    check_diagnostics(
        "mixed error",
        &report,
        &json!({"errors":["MESSAGE_PATH"],"warnings":[]}),
    );
}

#[test]
fn wait_diagnostics_report_the_authored_field() {
    for (field, source) in [
        (
            "durationMs",
            include_str!("fixtures/conformance-070/cases/missing-durationMs.json"),
        ),
        (
            "next",
            include_str!("fixtures/conformance-070/cases/missing-next.json"),
        ),
    ] {
        let report: Value =
            serde_json::from_str(&validate_document_json(source.as_bytes(), None).unwrap())
                .unwrap();
        assert_eq!(report["diagnostics"][0]["path"], "/flow/steps/delay");
        assert!(
            report["diagnostics"][0]["message"]
                .as_str()
                .unwrap()
                .contains(field),
            "{report}"
        );
    }
}

#[test]
fn private_mcp_requests_remain_limited_to_argentic_050() {
    for source in [
        include_str!("fixtures/conformance-050/cases/extension-true.json"),
        include_str!("fixtures/conformance-050/cases/extension-false.json"),
    ] {
        let report: Value =
            serde_json::from_str(&validate_document_json(source.as_bytes(), None).unwrap())
                .unwrap();
        assert_eq!(report["valid"], true, "{report}");
        let modern = source.replace(AGSDL_050, AGSDL_070);
        let report: Value =
            serde_json::from_str(&validate_document_json(modern.as_bytes(), None).unwrap())
                .unwrap();
        check_diagnostics(
            "private extension",
            &report,
            &json!({"errors":["SHAPE"],"warnings":[]}),
        );
    }
}

#[test]
fn agsdl_040_comments_and_join_selections() {
    const MODULE: &[u8] = include_bytes!("fixtures/conformance-040/modules/example/module.json");
    for (name, document, errors) in [
        (
            "approval-comments-path",
            &include_bytes!("fixtures/conformance-040/cases/approval-comments-path.json")[..],
            vec!["MESSAGE_PATH"],
        ),
        (
            "fanout-join-text-not-list",
            &include_bytes!("fixtures/conformance-040/cases/fanout-join-text-not-list.json")[..],
            vec!["MESSAGE_PATH"],
        ),
        (
            "fanout-join-approval-comments",
            &include_bytes!("fixtures/conformance-040/cases/fanout-join-approval-comments.json")[..],
            vec![],
        ),
    ] {
        let report: Value =
            serde_json::from_str(&validate_document_json(document, Some(&[MODULE])).unwrap())
                .unwrap();
        assert_eq!(report["contract"], argentic_core::AGSDL_040);
        check_diagnostics(name, &report, &json!({"errors":errors,"warnings":[]}));
        if !errors.is_empty() {
            let legacy = std::str::from_utf8(document)
                .unwrap()
                .replace(argentic_core::AGSDL_040, "agsdl-0.3.0");
            let report: Value = serde_json::from_str(
                &validate_document_json(legacy.as_bytes(), Some(&[EXAMPLE])).unwrap(),
            )
            .unwrap();
            check_diagnostics(name, &report, &json!({"errors":[],"warnings":[]}));
        }
    }
}

#[test]
fn agsdl_040_full_static_corpus() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/conformance-040");
    let expected: Value =
        serde_json::from_slice(&fs::read(dir.join("expected.json")).unwrap()).unwrap();
    let expected = expected.as_object().unwrap();
    assert_eq!(expected.len(), 147);
    let actual_cases: BTreeSet<_> = dir
        .join("cases")
        .read_dir()
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(
        actual_cases,
        expected.keys().map(|name| format!("{name}.json")).collect()
    );
    let example = fs::read(dir.join("modules/example/module.json")).unwrap();
    let limited = fs::read(dir.join("modules/limited/module.json")).unwrap();
    for (name, expected) in expected {
        let bytes = fs::read(dir.join("cases").join(format!("{name}.json"))).unwrap();
        let report: Value = serde_json::from_str(
            &validate_document_json(&bytes, Some(&[&example, &limited])).unwrap(),
        )
        .unwrap();
        // The 0.4.0 reference validator accepts a single edition. Argentic
        // dispatches this valid legacy fixture to its 0.3.0 validator.
        if name == "shape-wrong-contract" {
            assert_eq!(expected["errors"], json!(["SHAPE"]));
            assert_eq!(report["contract"], "agsdl-0.3.0");
            check_diagnostics(name, &report, &json!({"errors":[],"warnings":[]}));
        } else {
            check_diagnostics(name, &report, expected);
        }
    }
}

#[test]
fn report_includes_inferred_joins_and_diagnostic_paths() {
    let source = include_bytes!("fixtures/conformance/cases/parallel-join.json");
    let report = validate_document_json(source, Some(&[EXAMPLE])).unwrap();
    let report: Value = serde_json::from_str(&report).unwrap();
    assert_eq!(
        report["joins"]["merge"],
        json!({"origin":"analyze", "branches":["security","performance"]})
    );

    let report = validate_document_json(source, Some(&[])).unwrap();
    let report: Value = serde_json::from_str(&report).unwrap();
    let diagnostics = report["diagnostics"].as_array().unwrap();
    assert!(diagnostics.iter().any(|diagnostic| {
        diagnostic["code"] == "HARNESS_UNVERIFIED"
            && diagnostic["path"] == "/agents/reviewer/harness"
    }));

    let report = validate_document_json(b"\xff", None).unwrap();
    let report: Value = serde_json::from_str(&report).unwrap();
    assert_eq!(report["diagnostics"][0]["code"], "PARSE");
    assert_eq!(report["diagnostics"][0]["path"], "");
}

#[test]
fn unknown_document_contract_names_the_request_and_every_supported_edition() {
    let validate = |contract: &str| {
        let source = json!({"contract":contract, "id":"test", "agents":{}}).to_string();
        let report = validate_document_json(source.as_bytes(), None).unwrap();
        serde_json::from_str::<Value>(&report).unwrap()
    };
    let report = validate("agsdl-1.0.0");
    // The report identifies the validator, even for an unknown document edition.
    assert_eq!(report["contract"], AGSDL_030);
    check_diagnostics(
        "unknown contract",
        &report,
        &json!({"errors":["SHAPE"],"warnings":[]}),
    );
    let diagnostic = &report["diagnostics"][0];
    assert_eq!(diagnostic["path"], "/contract");
    let message = diagnostic["message"].as_str().unwrap();
    assert!(message.contains("agsdl-1.0.0"), "{report}");
    for &edition in SUPPORTED_CONTRACTS {
        assert!(message.contains(edition), "{report}");
        let accepted = validate(edition);
        assert_eq!(accepted["contract"], edition);
        assert_eq!(accepted["valid"], true, "{accepted}");
    }

    let report = validate(&format!("unknown\n\"{}", "é".repeat(4096)));
    let message = report["diagnostics"][0]["message"].as_str().unwrap();
    assert!(message.contains(r#"unknown\n\""#), "{message}");
    assert!(
        message.len() < 512 && message.contains(RUN_INPUT_PROTOTYPE),
        "{message}"
    );
}

#[test]
fn unsupported_module_contract_lists_only_module_editions() {
    let source = br#"{"contract":"agsdl-0.5.0","id":"test","agents":{}}"#;
    for edition in ["agsdl-1.0.0", AGSDL_050, AGSDL_070, RUN_INPUT_PROTOTYPE] {
        let module = std::str::from_utf8(EXAMPLE)
            .unwrap()
            .replace(AGSDL_030, edition);
        let error = validate_document_json(source, Some(&[module.as_bytes()])).unwrap_err();
        assert_eq!(error.code, "HARNESS_MODULE");
        assert_eq!(error.pointer, "/modules");
        assert!(error.message.starts_with("/contract:"), "{error:?}");
        assert!(error.message.contains(edition), "{error:?}");
        assert!(
            error.message.contains(AGSDL_030) && error.message.contains(AGSDL_040),
            "{error:?}"
        );
        for document_only in [AGSDL_050, AGSDL_070, RUN_INPUT_PROTOTYPE] {
            assert_eq!(
                error.message.matches(document_only).count(),
                usize::from(edition == document_only),
                "{error:?}"
            );
        }
    }
}
