use super::*;

fn source(composed: bool) -> tempfile::TempDir {
    let temp = fixture(json!({}));
    let mut doc = json!({
        "contract":"agsdl-0.7.0", "id":"entry-content", "agents":{},
        "content":{
            "mission":{"value":"Review the guide."},
            "catalog":{"value":{"city":"Toulon","ref":"literal"},"mediaType":"application/json"},
            "attachment":{"uri":"workspace/unread.txt","mediaType":"text/plain"}
        },
        "flow":{"entry":"first","steps":{
            "first":{"type":"approval","next":{"yes":"second"}},
            "second":{"type":"approval","next":{"yes":{
                "step":"last","message":{"resources":{"result":{"from":["message","resources","guide","city"]}}}
            }}},
            "last":{"type":"approval","next":{"yes":[]}}
        }}
    });
    if composed {
        doc["compositions"] = json!({"check":{
            "entry":"review","outputs":["done"],"steps":{
                "review":{"type":"approval","next":{"yes":"delay"}},
                "delay":{"type":"wait","durationMs":1,"next":{"output":"done"}}
            }
        }});
        doc["flow"]["steps"]["first"] =
            json!({"type":"compose","composition":"check","next":{"done":"second"}});
    }
    std::fs::write(temp.path().join("source.json"), doc.to_string()).unwrap();
    temp
}

fn message(request: &Value) -> Value {
    serde_json::from_str(request["content"]["message"].as_str().unwrap()).unwrap()
}

#[tokio::test]
async fn default_prompt_uri_remains_a_native_check_and_supplied_content_takes_precedence() {
    let mut server = mock_chat::Server::start().await;
    let temp = agent_fixture(&server, 4);
    let root = temp.path();
    let mut doc = mock_chat::document();
    doc["contract"] = json!("agsdl-0.7.0");
    doc["content"] = json!({
        "default":{"uri":"workspace/mission.txt","mediaType":"text/plain"},
        "mission":{"value":"Replacement mission."},
        "catalog":{"value":"Guide details."}
    });
    doc["flow"]["steps"]["read"]["prompt"] = json!([{"ref":"default"}]);
    std::fs::write(root.join("source.json"), doc.to_string()).unwrap();
    std::fs::write(root.join("workspace/mission.txt"), "Fallback mission.").unwrap();
    let mut host = Process::open(root, POLICY, false).await;
    for (id, message) in [
        ("fallback", json!({})),
        (
            "supplied",
            json!({"prompt":[{"ref":"mission"}], "resources":{"guide":{"ref":"catalog"}}}),
        ),
    ] {
        let entry = json!({"deliveryId":id,"messageJson":message.to_string()});
        let report = host.result(json!({"op":"preflight","entry":entry})).await;
        assert_eq!(report["entryValidation"]["shapeValid"], true);
        assert_eq!(report["entryValidation"]["valid"], false);
        assert!(!server.has_pending_request());
        let start = host
            .result(json!({"op":"start","requestId":id,"entry":entry}))
            .await;
        let identity = &start["receipt"]["identity"];
        let scope = json!({"systemStartId":identity["systemStartId"], "source":start["source"]});
        let request = server.next().await;
        let delivered = request.body["messages"].to_string();
        assert_eq!(
            delivered.contains("Fallback mission."),
            id == "fallback",
            "{delivered}"
        );
        for marker in ["Replacement mission.", "Guide details."] {
            assert_eq!(delivered.contains(marker), id == "supplied", "{delivered}");
        }
        submit(request, "accepted");
        assert_eq!(verdict(&mut host, &scope, identity).await, "succeeded");
    }
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn start_refuses_ill_shaped_sources_and_dangling_entry_references_before_admission() {
    let temp = source(false);
    let mut host = Process::open(temp.path(), POLICY, false).await;
    for raw in [
        json!({"resources":{"guide":{"ref":"absent"}}}),
        json!({"prompt":[{"ref":"absent"}]}),
        json!({"resources":{"guide":{"ref":"catalog","value":"override"}}}),
        json!({"resources":{"guide":{"from":["message"]}}}),
    ] {
        let entry = json!({"deliveryId":"entry","messageJson":raw.to_string()});
        for request in [
            json!({"op":"preflight","entry":entry}),
            json!({"op":"start","requestId":"review","entry":entry}),
        ] {
            let reply = host.send(request).await;
            assert_eq!(reply["error"]["code"], "INPUT_INVALID", "{reply}");
            assert_eq!(reply["error"]["pointer"], "/entry/messageJson");
        }
    }
    assert_eq!(host.result(json!({"op":"runs"})).await, json!([]));
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn preflight_and_start_bound_resolved_content_at_the_composed_approval() {
    let temp = source(true);
    let path = temp.path().join("source.json");
    let mut doc: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    // The short reference expands to 127 levels under resources/guide/value.
    // The approval would add a 128th level around the resolved message.
    let mut value = json!("private content");
    for _ in 0..124 {
        value = Value::Array(vec![value]);
    }
    doc["content"]["catalog"]["value"] = value;
    std::fs::write(path, doc.to_string()).unwrap();
    let mut host = Process::open(temp.path(), POLICY, true).await;
    let raw = json!({"resources":{"guide":{"ref":"catalog"}}}).to_string();
    let entry = json!({"deliveryId":"entry","messageJson":raw});
    for request in [
        json!({"op":"preflight","entry":entry}),
        json!({"op":"start","requestId":"review","entry":entry}),
    ] {
        let reply = host.send(request).await;
        assert_eq!(reply["error"]["code"], "INPUT_LIMIT", "{reply}");
        assert_eq!(reply["error"]["pointer"], "/entry/messageJson");
        assert!(!reply.to_string().contains("private content"));
    }
    assert_eq!(host.result(json!({"op":"runs"})).await, json!([]));
    host.result(json!({"op":"quit","approved":[]})).await;
    assert!(host.child.wait().await.unwrap().success());
}

#[tokio::test]
async fn initial_approval_resolves_content_and_preserves_delivery_provenance_after_reopen() {
    for composed in [false, true] {
        let temp = source(composed);
        let root = temp.path();
        let mut host = Process::open(root, POLICY, true).await;
        let raw = json!({"prompt":[{"ref":"mission"}],"resources":{
            "guide":{"ref":"catalog"},
            "doc":{"ref":"attachment"},
            "literal":{"value":{"ref":"absent"}}
        }})
        .to_string();
        let entry = json!({"deliveryId":"entry","messageJson":raw});
        let report = host.result(json!({"op":"preflight","entry":entry})).await;
        assert_eq!(report["entryValidation"]["messageJson"], raw);
        assert_eq!(report["entryValidation"]["shapeValid"], true);
        assert_eq!(report["entryValidation"]["valid"], false);
        let start = json!({"op":"start","requestId":"review","entry":entry});
        let started = host.result(start.clone()).await;
        let identity = &started["receipt"]["identity"];
        let scope = json!({"systemStartId":identity["systemStartId"],"source":started["source"]});
        let first = host.approval(&scope, None).await;
        let approved = message(&first);
        assert_eq!(
            approved,
            json!({"prompt":[{"value":"Review the guide."}],"resources":{
                "guide":{"value":{"city":"Toulon","ref":"literal"},"mediaType":"application/json"},
                "doc":{"uri":"workspace/unread.txt","mediaType":"text/plain"},
                "literal":{"value":{"ref":"absent"}}
            }})
        );
        host.child.kill().await.unwrap();

        let mut host = Process::open(root, POLICY, true).await;
        assert_eq!(host.result(start.clone()).await, started);
        let mut changed = start.clone();
        changed["entry"]["messageJson"] = json!(approved.to_string());
        assert_eq!(host.send(changed).await["error"]["code"], "CORRELATION");
        let retained = host.approval(&scope, None).await;
        assert_eq!(retained["id"], first["id"]);
        assert_eq!(message(&retained), approved);
        host.result(answer(&scope, &retained, "first")).await;
        let second = host.approval(&scope, Some(&first["id"])).await;
        let inherited = message(&second);
        assert_eq!(inherited["resources"], approved["resources"]);
        assert_eq!(inherited["prompt"], approved["prompt"]);
        assert_eq!(inherited["comments"][0]["comment"], "Approved");
        host.result(answer(&scope, &second, "second")).await;
        let last = host.approval(&scope, Some(&second["id"])).await;
        assert_eq!(message(&last)["resources"]["result"]["value"], "Toulon");
        host.result(answer(&scope, &last, "last")).await;
        assert_eq!(verdict(&mut host, &scope, identity).await, "succeeded");
        host.result(json!({"op":"quit","approved":[]})).await;
        assert!(host.child.wait().await.unwrap().success());
        let proof = verify_path030(
            &root.join("data/engine.sqlite"),
            identity["systemStartId"].as_str().unwrap(),
            identity["flowInvocationId"].as_str().unwrap(),
        )
        .await;
        assert!(proof.ok, "{proof:?}");
    }
}
