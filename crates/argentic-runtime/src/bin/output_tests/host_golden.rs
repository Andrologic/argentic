use super::{execute, reopen_host, serve, write_wire_line, Host, Reply};
use regex::Regex;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, DuplexStream},
    sync::{mpsc, oneshot},
};

pub(super) struct Session {
    input: DuplexStream,
    output: mpsc::UnboundedReceiver<String>,
    lines: Vec<String>,
}

impl Session {
    /// Return the client side, the host's input and its output writer.
    pub(super) fn new() -> (Self, DuplexStream, impl FnMut(Reply) -> bool + Send) {
        let (read, input) = tokio::io::duplex(8192);
        let (send, output) = mpsc::unbounded_channel();
        let session = Self {
            input,
            output,
            lines: Vec::new(),
        };
        (session, read, record(send))
    }

    pub(super) async fn read(&mut self, keep: bool) -> Value {
        let line = self.output.recv().await.expect("host closed stdout");
        let value = serde_json::from_str(&line).unwrap();
        if keep {
            self.lines.push(line);
        }
        value
    }

    pub(super) async fn send(&mut self, command: Value) -> Value {
        self.send_line(&command.to_string(), true).await
    }

    async fn send_line(&mut self, line: &str, keep: bool) -> Value {
        self.input.write_all(line.as_bytes()).await.unwrap();
        self.input.write_all(b"\n").await.unwrap();
        self.read(keep).await
    }
}

fn record(send: mpsc::UnboundedSender<String>) -> impl FnMut(Reply) -> bool + Send {
    move |value| {
        let mut line = Vec::new();
        write_wire_line(&mut line, &value).unwrap();
        send.send(String::from_utf8(line).unwrap()).is_ok()
    }
}

async fn open(dir: &Path, edition: &str) -> Host {
    let input = if matches!(edition, "0.5.0" | "0.7.0") {
        r#""input":{"type":"object","properties":{"n":{"type":"number"}},"required":["n"]},"#
    } else {
        ""
    };
    let template = r#"{"contract":"agsdl-EDITION","id":"stdio-golden","agents":{},"flow":{INPUT"entry":"wait","steps":{"wait":{"type":"approval","title":"Continue?","timeoutMs":86400000,"next":{"yes":[],"no":[]}}}}}"#;
    std::fs::create_dir(dir.join("workspace")).unwrap();
    std::fs::write(
        dir.join("source.json"),
        template.replace("EDITION", edition).replace("INPUT", input),
    )
    .unwrap();
    std::fs::write(
        dir.join("policy.json"),
        br#"{"owner":{"projectId":"project","planId":"golden","branch":"standalone"},"sourceRevision":"1","permissions":"workspace","readOnly":false}"#,
    )
    .unwrap();
    reopen_host(dir).await
}

async fn commands(session: &mut Session, edition: &str) {
    session.read(true).await;
    let message = if matches!(edition, "0.5.0" | "0.7.0") {
        r#"{"resources":{"input":{"mediaType":"application/json","value":{"n":9007199254740993123456789.0012300e+99}}}}"#
    } else {
        "{}"
    };
    let entry = json!({"deliveryId":"entry-1","messageJson":message});
    session.send(json!({"op":"preflight","entry":entry})).await;
    let started = session
        .send(json!({"op":"start","requestId":"start-1","entry":entry}))
        .await;
    let id = started["result"]["receipt"]["identity"]["systemStartId"]
        .as_str()
        .unwrap_or_else(|| panic!("Start failed: {started}"));
    let scope = json!({"systemStartId":id,"source":started["result"]["source"]});
    session.send(json!({"op":"runs"})).await;
    let inventory = session.send(json!({"op":"runs","page":{}})).await;
    if edition == "0.7.0" {
        let found = session
            .send(json!({"op":"lookupRun","requestId":"start-1"}))
            .await;
        assert_eq!(found, inventory);
        let absent = session
            .send(json!({"op":"lookupRun","requestId":"start"}))
            .await;
        assert_eq!(absent["result"], json!({"runs":[],"nextPage":null}));
        let active = session.send(json!({"op":"activeRuns"})).await;
        assert_eq!(active["result"]["systemStartIds"], json!([id]));
    }
    session.send_line(r#"{"op":"bogus"}"#, true).await;

    // Start can reply before the first approval opens. The first page with an
    // open request is stable until we answer it. Omit the readiness polls.
    let humans = json!({"op":"humans","scope":scope}).to_string();
    let human = loop {
        let page = session.send_line(&humans, false).await;
        let requests = page["result"]["requests"]
            .as_array()
            .unwrap_or_else(|| panic!("Humans failed: {page}"));
        if let Some(human) = requests.first() {
            assert_eq!(human["status"], "open");
            break human.clone();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    session.send_line(&humans, true).await;
    let inspect = json!({"op":"inspect","query":scope});
    let projection = session.send(inspect.clone()).await;
    let snapshot = &projection["result"]["scope"];
    session
        .send(
            json!({"op":"deliver","input":{"scope":snapshot,"deliveryId":"d1",
            "agentName":"absent","instance":null,"delivery":"queue","messageJson":"{}"}}),
        )
        .await;
    session
        .send(
            json!({"op":"controlRun","input":{"scope":snapshot,"requestId":"pause-1",
            "action":{"kind":"pauseRun"}}}),
        )
        .await;
    if edition != "0.3.0" {
        session
            .send(
                json!({"op":"controlRun","input":{"scope":snapshot,"requestId":"resume-1",
                "action":{"kind":"resumeRun"}}}),
            )
            .await;
    }
    let answer = json!({"op":"answer","input":{"scope":scope,"requestId":human["id"],
        "expectedRevision":human["revision"],"answerId":"approval-1",
        "answer":{"kind":"approval","choice":"yes","comment":""}}});
    let receipt = session.send(answer.clone()).await;
    assert!(receipt["result"]["receipt"].is_string(), "{receipt}");
    let inspect = inspect.to_string();
    loop {
        let page = session.send_line(&inspect, false).await;
        assert!(page["result"].is_object(), "Inspect failed: {page}");
        if !page["result"]["verdict"].is_null() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(session.send(answer.clone()).await, receipt);
    let mut conflicting_answer = answer;
    conflicting_answer["input"]["answer"]["choice"] = json!("no");
    let conflict = session.send(conflicting_answer).await;
    assert_eq!(conflict["error"]["code"], "CONFLICT");
    assert_eq!(conflict["error"]["pointer"], "answerId");
    session
        .send(json!({"op":"stop","systemStartId":id,"requestId":"stop-1"}))
        .await;
    session.send(json!({"op":"shutdown","approved":[]})).await;
    if edition == "0.7.0" {
        let report = session.send(json!({"op":"verify","query":scope})).await;
        assert_eq!(report["result"]["status"], "consistent", "{report}");
        session.send(json!({"op":"capacity"})).await;
        let active = session.send(json!({"op":"activeRuns"})).await;
        assert_eq!(active["result"]["systemStartIds"], json!([]));
        session.send(json!({"op":"usage","query":scope})).await;
    }
    session.send(json!({"op":"quit","approved":[]})).await;
}

fn normalize(lines: &[String]) -> Vec<String> {
    // Replace IDs and digests consistently, including inside embedded JSON
    // strings. Leave all other bytes (including exact input numbers) in place.
    let ids = Regex::new(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}|[0-9a-f]{64}").unwrap();
    let clock = Regex::new(r#"((?:openedAtMs|observedAtMs)\\*":\\*")\d+"#).unwrap();
    let mut aliases = BTreeMap::new();
    lines
        .iter()
        .map(|line| {
            let line = ids.replace_all(line, |matches: &regex::Captures<'_>| {
                let counter = aliases.len() + 1;
                let id = &matches[0];
                let kind = if id.len() == 36 { "uuid" } else { "sha256" };
                aliases
                    .entry(id.to_owned())
                    .or_insert_with(|| format!("<{kind}:{counter}>"))
                    .clone()
            });
            clock.replace_all(&line, "${1}<ms>").into_owned()
        })
        .collect()
}

async fn transcript(edition: &str) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let host = open(dir.path(), edition).await;
    let allowed = BTreeSet::new();
    let (mut session, read, write) = Session::new();
    let serving = serve(
        &host,
        tokio::io::BufReader::new(read),
        write,
        std::future::pending(),
        |command| execute(&host, command, &allowed),
    );
    tokio::join!(serving, commands(&mut session, edition))
        .0
        .unwrap();
    assert!(session.output.recv().await.is_none());

    let dir = tempfile::tempdir().unwrap();
    let host = open(dir.path(), edition).await;
    let (interrupt, interrupted) = oneshot::channel();
    let mut interrupt = Some(interrupt);
    let mut lines = session.lines;
    let (send, mut output) = mpsc::unbounded_channel();
    let command = concat!(r#"{"op":"start","requestId":"interrupted-start"}"#, "\n");
    serve(
        &host,
        tokio::io::BufReader::new(command.as_bytes()),
        record(send),
        async { interrupted.await.map_err(io::Error::other) },
        |_| {
            // Signal only after serve has decoded and begun the command.
            interrupt.take().unwrap().send(()).unwrap();
            std::future::pending()
        },
    )
    .await
    .unwrap();
    while let Some(line) = output.recv().await {
        lines.push(line);
    }
    normalize(&lines)
}

#[tokio::test]
async fn stdio_matches_transcript() {
    let fixtures = [
        (
            "0.3.0",
            "host-stdio-030.jsonl",
            include_str!("../../../tests/fixtures/host-stdio-030.jsonl"),
        ),
        (
            "0.4.0",
            "host-stdio-040.jsonl",
            include_str!("../../../tests/fixtures/host-stdio-040.jsonl"),
        ),
        (
            "0.5.0",
            "host-stdio-050.jsonl",
            include_str!("../../../tests/fixtures/host-stdio-050.jsonl"),
        ),
        (
            "0.7.0",
            "host-stdio-070.jsonl",
            include_str!("../../../tests/fixtures/host-stdio-070.jsonl"),
        ),
    ];
    for (edition, file, expected) in fixtures {
        let actual = tokio::time::timeout(Duration::from_secs(30), transcript(edition))
            .await
            .unwrap_or_else(|_| panic!("AgSDL {edition} session stalled"));
        if let Some(dir) = std::env::var_os("ARGENTIC_CAPTURE_HOST_GOLDENS") {
            std::fs::write(PathBuf::from(dir).join(file), actual.concat()).unwrap();
            continue;
        }
        let expected = expected.split_inclusive('\n').collect::<Vec<_>>();
        assert_eq!(actual.len(), expected.len(), "AgSDL {edition} line count");
        for (index, (actual, expected)) in actual.iter().zip(expected).enumerate() {
            assert_eq!(actual, expected, "AgSDL {edition} line {}", index + 1);
        }
    }
}
