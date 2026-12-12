//! Published AgSDL 0.5.0 launch and data selection, without external effects.
use crate::{
    calls_data::prepare_call,
    exact,
    messages::{resolve_route_message_in_document, CapturedContent},
    native::{o, s},
    route::{normalize_route, ItemContext, RouteSource, Scope, ScopeStep, SourceKind},
    SourceBudget,
};
use serde_json::{json, Value};

const DOCUMENT: &str = include_str!("../tests/fixtures/conformance-050/examples/venue-input.json");
const CASE: &str = include_str!("../tests/fixtures/conformance-050/conformance/venue-input.json");

#[test]
fn published_venue_input_rejects_an_invalid_city_at_admission() {
    let case: Value = serde_json::from_str(CASE).unwrap();
    let rejected = &case["rejected"];
    let message = json!({"resources":{"input":{
        "value": rejected["input"], "mediaType":"application/json"
    }}});
    let error = crate::accept_run_input(
        DOCUMENT,
        Some(&message.to_string()),
        &SourceBudget::default(),
    )
    .unwrap_err();
    assert_eq!(error.code, rejected["code"]);
    assert_eq!(error.pointer, rejected["path"]);
}

#[test]
fn published_venue_input_distinguishes_requested_and_chosen_cities() {
    let case: Value = serde_json::from_str(CASE).unwrap();
    let accepted = &case["accepted"];
    let document: Value = serde_json::from_str(DOCUMENT).unwrap();
    let report: Value =
        serde_json::from_str(&crate::validate_document_json(DOCUMENT.as_bytes(), None).unwrap())
            .unwrap();
    assert_eq!(report["valid"], true, "{report}");
    assert_eq!(report["contract"], crate::AGSDL_050);
    let entry = json!({"resources":{"input":accepted["entryResource"]}});
    let input =
        crate::accept_run_input(DOCUMENT, Some(&entry.to_string()), &SourceBudget::default())
            .unwrap()
            .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&input).unwrap(),
        accepted["input"]
    );
    let steps = &document["flow"]["steps"];
    let arguments = |step: &str, output: &Value| {
        let prepared = prepare_call(
            &s(steps[step].to_string()),
            &o([("outputJson", s(output.to_string()))]),
            &s(input.as_str()),
        )
        .unwrap();
        let raw = prepared
            .get("argumentsJson")
            .text()
            .unwrap()
            .utf8()
            .unwrap();
        serde_json::from_str::<Value>(&raw).unwrap()
    };
    assert_eq!(arguments("lookup", &entry), accepted["lookupArguments"]);

    let route = &steps["lookup"]["next"]["passed"];
    let scope = Scope {
        prefix: vec![],
        steps: vec![ScopeStep {
            address: vec!["compare".into()],
            declaration_json: steps["compare"].to_string(),
        }],
        outputs: None,
        output_routes: None,
    };
    let targets = normalize_route(&route.to_string(), &scope).unwrap();
    let [target] = targets.as_slice() else {
        panic!("expected exactly one reviewer")
    };
    let source = RouteSource {
        terminal_id: "lookup".into(),
        producer_step: Some(vec!["lookup".into()]),
        producer_agent: None,
        kind: SourceKind::Call,
        output_json: json!({"data":[]}).to_string(),
        provenance: Default::default(),
    };
    let message = resolve_route_message_in_document(
        exact::decode(DOCUMENT).unwrap().as_object().unwrap(),
        target,
        &source,
        &ItemContext::Absent,
        &mut CapturedContent {
            run_input: Some(&exact::decode(&input).unwrap()),
            ..Default::default()
        },
    )
    .unwrap();
    let message: Value = serde_json::from_str(&message.message_json).unwrap();
    assert_eq!(
        message["resources"]["requestedCity"],
        accepted["requestedCityResource"]
    );
    assert_eq!(
        arguments("record", &accepted["compareOutput"]),
        accepted["recordArguments"]
    );
}
