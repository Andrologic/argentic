use super::*;

#[tokio::test]
async fn reconnect_by_message_key_without_repeating_the_send_or_disclosing_the_body() {
    let mut provider = mock_chat::Server::start().await;
    let temp = graphless(&provider);
    let root = temp.path();
    let mut host = listen(root).await;
    let mut peer = attach(root).await;
    let client = async |args: &[&str]| operator_client(root, args, "", true).await;
    client(&["start", "demo", "--no-entry"]).await;
    let runs = peer.result(json!({"op":"runs"})).await;
    let id = &runs[0]["receipt"]["identity"];
    let scope = json!({"systemStartId":id["systemStartId"],"source":runs[0]["source"],
        "snapshotId":id["snapshotId"]});
    let lookup = |key: &str| json!({"op":"lookupDelivery","query":scope,"deliveryId":key});
    let key = "révision-1";
    let check = ["delivery", "demo", "--operation-id", key];
    assert!(client(&check).await.contains("Aucun reçu"));
    let file = root.join("message.json");
    let body = "{\"prompt\":\"private original\"}\r\n";
    std::fs::write(&file, body).unwrap();
    let deliver = |mode: &'static str, key: &'static str| {
        [
            "deliver",
            "demo",
            "--operation-id",
            key,
            "--agent",
            "worker",
            "--mode",
            mode,
            "--instance",
            "alpha",
            "--message-file",
            file.to_str().unwrap(),
        ]
    };
    let post = deliver("queue", key);
    let (a, b) = tokio::join!(client(&post), client(&post));
    assert_eq!(a, b);
    assert!(!a.contains("private"));
    let mut active = provider.next().await;
    let first = peer.result(lookup(key)).await;
    let original = &first["delivery"];
    assert_eq!(original["admitted"], true);
    assert_eq!(original["instance"], "alpha");
    assert!(a.contains(original["eventId"].as_str().unwrap()));
    assert_eq!(original["acceptedRevision"], first["revision"]);
    assert_eq!(original["statuses"], json!(["sent", "delivered"]));
    assert!(!first.to_string().contains("private"));
    assert!(peer.result(lookup("re\u{301}vision-1")).await["delivery"].is_null());

    // Whitespace alone changes the exact submitted message.
    std::fs::write(&file, body.trim()).unwrap();
    operator_client(root, &post, "", false).await;
    assert_eq!(peer.result(lookup(key)).await, first);
    std::fs::write(&file, r#"{"prompt":"private guidance"}"#).unwrap();
    let guidance = client(&deliver("steer", "hint")).await;
    for limit in 1..=10 {
        if active.body["messages"]
            .to_string()
            .contains("private guidance")
        {
            break;
        }
        active.tool("list", json!({"limit":limit}));
        active = provider.next().await;
    }
    let messages = active.body["messages"].to_string();
    assert_eq!(messages.matches("private guidance").count(), 1);
    submit(active, "private result");
    assert_eq!(verdict(&mut peer, &scope, id).await, "succeeded");
    let last = peer.result(lookup("hint")).await;
    let signal = &last["delivery"];
    assert!(guidance.contains(signal["eventId"].as_str().unwrap()));
    assert_eq!(signal["admitted"], false);
    assert_ne!(signal["activationId"], original["activationId"]);
    assert_eq!(signal["targetActivationId"], original["activationId"]);
    assert_eq!(signal["steeredInto"], original["activationId"]);
    assert_eq!(signal["statuses"], json!(["sent", "delivered", "consumed"]));
    let completed = peer.result(lookup(key)).await;
    assert_eq!(
        completed["delivery"]["acceptedRevision"],
        original["acceptedRevision"]
    );
    assert_ne!(completed["revision"], first["revision"]);
    peer.result(json!({"op":"shutdown","approved":[]})).await;
    for restart in [false, true] {
        if restart {
            host = listen(root).await;
            peer = attach(root).await;
        }
        assert_eq!(peer.result(lookup("hint")).await, last);
        assert_eq!(peer.result(lookup(key)).await, completed);
        let report = client(&["delivery", "demo", "--operation-id", "hint"]).await;
        assert!(report.contains("Guidage reçu par le travail"), "{report}");
        assert!(report.contains(original["activationId"].as_str().unwrap()));
        for read in [
            report,
            client(&check).await,
            last.to_string(),
            completed.to_string(),
        ] {
            assert!(!read.contains("private"), "{read}");
        }
        assert!(!provider.has_pending_request());
        peer.result(json!({"op":"quit","approved":[]})).await;
        clean_exit(&mut host).await;
    }
}
