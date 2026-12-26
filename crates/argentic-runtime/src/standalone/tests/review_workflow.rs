//! Execute the published three-version workflow through the real supervisor,
//! native admissions and two CLI processes, with no external model.
use super::*;
use crate::persistence::flow030::FlowEffectKind030;

const EXAMPLE: &str = include_str!("../../../examples/fixtures/revue-en-trois-versions.json");

fn architecture_review(work: &crate::harness::AgentWork030, version: usize) -> Value {
    assert_eq!(work.attempt.agent(), "architecture");
    let FlowEffectKind030::Start {
        message_json: Some(raw),
        ..
    } = &work.effect.kind
    else {
        panic!("Missing draft");
    };
    let message: Value = serde_json::from_str(raw).unwrap();
    assert_eq!(message["resources"].as_object().unwrap().len(), 1);
    assert_eq!(
        message["resources"]["proposition"]["value"],
        format!("DRAFT-{version}")
    );
    json!({"results":{"rapport":{
        "avis":"a_revoir","motif":format!("REVIEW-CODEX-{version}"),
        "corrections":["Check resumption"]
    }}})
}

async fn review_host(f: &Fixture) -> Host {
    let mut registry = crate::harness::HarnessRegistry030::default();
    registry
        .register(Arc::new(RoutingAdapter {
            id: "codex",
            adapter_id: api::CODEX_ADAPTER,
            module: api::codex_module().into_string(),
            runs: Default::default(),
            submit: architecture_review,
        }))
        .unwrap();
    let config = |kind| {
        let mut profile = peer(f, kind);
        std::fs::write(
            profile
                .executable
                .as_ref()
                .unwrap()
                .with_extension("review"),
            b"",
        )
        .unwrap();
        profile.max_turns = Some(5);
        profile
    };
    f.open()
        .await
        .unwrap()
        .with_harnesses(registry)
        .with_cli(ClaudeCode, config(ClaudeCode))
        .unwrap()
        .with_cli(OpenCode, config(OpenCode))
        .unwrap()
}

fn check_dossier(raw: &str, version: usize) {
    let visible: Value = serde_json::from_str(raw).unwrap();
    let options = if version == 3 {
        json!(["accepter", "clore"])
    } else {
        json!(["accepter", "clore", "reviser"])
    };
    assert_eq!(visible["content"]["choices"], options);
    let dossier: Value =
        serde_json::from_str(visible["content"]["messageJson"].as_str().unwrap()).unwrap();
    let resources = &dossier["resources"];
    assert_eq!(
        resources["proposition"]["value"],
        format!("DRAFT-{version}")
    );
    for (name, harness, opinion) in [
        ("architecture", "CODEX", "a_revoir"),
        ("tests", "OPENCODE", "favorable"),
    ] {
        let report = &resources[name]["value"];
        assert_eq!(report["motif"], format!("REVIEW-{harness}-{version}"));
        assert_eq!(report["avis"], opinion);
    }
}

async fn exercise(choices: &[&str]) {
    let f = Fixture::new(EXAMPLE);
    let host = review_host(&f).await;
    let allowed = BTreeSet::from(["claude-code".into(), "codex".into(), "opencode".into()]);
    let run = host
        .start_with_harnesses("review".into(), entry(), &allowed)
        .await
        .unwrap();
    let scope = persistence::public030::HumanScope030 {
        system_start_id: run.receipt.identity.system_start_id.clone(),
        source: run.capture.source.clone(),
    };
    let mut decisions = Vec::new();
    for (index, choice) in choices.iter().enumerate() {
        let version = index + 1;
        let request = tokio::select! {
            req=pending_ask(&host,&scope)=>req,
            state=finish(&host,&run)=>panic!("Review ended before version {version}: {state}"),
        };
        check_dossier(request.flow_json.as_deref().unwrap(), version);
        decisions.push((request.id.clone(), *choice));
        let input = HumanSubmission {
            answer_id: Some(format!("decision-{version}")),
            scope: scope.clone(),
            request_id: request.id,
            expected_revision: request.revision,
            answer: api::HumanAnswer030::Approval {
                choice: choice.to_string(),
                comment: format!("COMMENT-{version}"),
            },
        };
        let receipt = host.submit_person(input.clone()).await.unwrap();
        assert_eq!(host.submit_person(input).await.unwrap(), receipt);
    }
    let state = finish(&host, &run).await;
    assert_eq!(state["verdict"], "succeeded", "{state}");
    for agent in ["auteur", "architecture", "verification"] {
        let ids = state["activations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|a| a["agent"] == agent)
            .map(|a| a["instanceId"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), choices.len());
        let distinct = if agent == "auteur" { 1 } else { choices.len() };
        assert_eq!(
            ids.into_iter().collect::<BTreeSet<_>>().len(),
            distinct,
            "{agent}"
        );
    }
    close(&host).await;

    // Both final choices complete the flow. Only the durable approval
    // proves whether the human actually accepted the proposal.
    let reopened = f.open().await.unwrap();
    let requests = reopened.humans(scope.clone(), None).await.unwrap().requests;
    assert_eq!(requests.len(), choices.len());
    for (id, choice) in decisions {
        let request = requests.iter().find(|r| r.id == id).unwrap();
        assert_ne!(request.status, "open");
        let item: Value = serde_json::from_str(request.flow_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            item["state"]["resolution"]["answer"]["answer"]["choice"],
            choice
        );
    }
    let query = api::RuntimeProjectionQuery030 {
        system_start_id: scope.system_start_id,
        source: scope.source,
        snapshot_id: None,
    };
    let verified = reopened.verify(&query).await.unwrap();
    assert_eq!(verified.status, ReplayStatus::Consistent, "{verified:?}");
    assert_eq!(verified.verdict.as_deref(), Some("succeeded"));
    let usage = reopened.usage(&query).await.unwrap();
    assert_eq!(usage.totals.activations, (3 * choices.len()).to_string());
    assert_eq!(usage.totals.missing, choices.len().to_string()); // synthetic Codex
    close(&reopened).await;
}

#[tokio::test]
async fn review_example_preserves_all_six_human_decision_paths() {
    for final_choice in ["accepter", "clore"] {
        exercise(&[final_choice]).await;
        exercise(&["reviser", final_choice]).await;
        exercise(&["reviser", "reviser", final_choice]).await;
    }
}
