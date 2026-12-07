//! Explicit JSON-lines operator for the standalone host. See ../HOST.md.
use argentic_runtime::{
    api::*,
    persistence::{self, dto::*, public030::*},
    standalone::Host,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::BTreeSet, future::Future, io, path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt},
    sync::{mpsc, oneshot},
};

#[derive(Deserialize)]
#[serde(
    tag = "op",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Command {
    Preflight {
        entry: Option<EngineEntry>,
    },
    Start {
        request_id: String,
        entry: Option<EngineEntry>,
    },
    Runs {
        page: Option<RunPageQuery>,
    },
    Inspect {
        query: RuntimeProjectionQuery030,
        continuation: Option<RuntimeProjectionContinuation030>,
    },
    Humans {
        scope: HumanScope030,
        continuation: Option<HumanContinuation030>,
    },
    Answer {
        input: HumanSubmission,
    },
    ControlRun {
        input: OperatorRequest,
    },
    Deliver {
        input: DeliveryRequest030,
    },
    Stop {
        system_start_id: String,
        request_id: String,
    },
    Shutdown {
        approved: Vec<String>,
    },
    Quit {
        approved: Vec<String>,
    },
}
impl Command {
    fn interrupted(&self) -> Value {
        let (op, system_start_id, request_id, delivery_id) = match self {
            Self::Preflight { .. } => ("preflight", None, None, None),
            Self::Start { request_id, .. } => ("start", None, Some(request_id), None),
            Self::Runs { .. } => ("runs", None, None, None),
            Self::Inspect { query, .. } => ("inspect", Some(&query.system_start_id), None, None),
            Self::Humans { scope, .. } => ("humans", Some(&scope.system_start_id), None, None),
            Self::Answer { input } => (
                "answer",
                Some(&input.scope.system_start_id),
                Some(&input.request_id),
                None,
            ),
            Self::ControlRun { input } => (
                "controlRun",
                Some(&input.scope.system_start_id),
                Some(&input.request_id),
                None,
            ),
            Self::Deliver { input } => (
                "deliver",
                Some(&input.scope.system_start_id),
                None,
                Some(&input.delivery_id),
            ),
            Self::Stop {
                system_start_id,
                request_id,
            } => ("stop", Some(system_start_id), Some(request_id), None),
            Self::Shutdown { .. } => ("shutdown", None, None, None),
            Self::Quit { .. } => ("quit", None, None, None),
        };
        let mut interrupted = json!({"op":op,"outcome":"uncertain"});
        for (field, value) in [
            ("systemStartId", system_start_id),
            ("requestId", request_id),
            ("deliveryId", delivery_id),
        ] {
            if let Some(value) = value {
                interrupted[field] = json!(value);
            }
        }
        json!({"interrupted":interrupted})
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RunPageQuery {
    after_request_id: Option<String>,
}

async fn retire(host: &Host, approved: &[String]) -> persistence::Result<()> {
    tokio::time::timeout(std::time::Duration::from_secs(10), host.shutdown(approved))
        .await
        .map_err(|_| {
            persistence::failure(
                "SHUTDOWN_PENDING",
                "host",
                "Retirement is incomplete. Inspect and retry the same shutdown.",
            )
        })?
}
async fn execute(
    host: &Host,
    command: Command,
    allowed: &BTreeSet<String>,
) -> persistence::Result<(Value, bool)> {
    let result = match command {
        Command::Preflight { entry } => {
            host.preflight_with_harnesses(entry.as_ref(), allowed)
                .await?
        }
        Command::Start { request_id, entry } => {
            let run = host
                .start_with_harnesses(request_id, entry, allowed)
                .await?;
            json!({"receipt":run.receipt,"source":run.capture.source})
        }
        Command::Runs { page: None } => json!(host.runs().await?),
        Command::Runs { page: Some(page) } => {
            serde_json::to_value(host.runs_page(page.after_request_id.as_deref()).await?)?
        }
        Command::Inspect {
            query,
            continuation,
        } => serde_json::to_value(host.projection(query, continuation).await?)?,
        Command::Humans {
            scope,
            continuation,
        } => serde_json::to_value(host.humans(scope, continuation).await?)?,
        Command::Answer { input } => json!({"receipt":host.submit_person(input).await?}),
        Command::ControlRun { input } => serde_json::to_value(host.control_run(input).await?)?,
        Command::Deliver { input } => serde_json::to_value(host.deliver(input).await?)?,
        Command::Stop {
            system_start_id,
            request_id,
        } => {
            let stopped=tokio::time::timeout(std::time::Duration::from_secs(10),host.stop(EngineStopRequest {system_start_id,request_id,activation_id:None})).await
                .map_err(|_|persistence::failure("STOP_PENDING","host","Stop is committed or unresolved. Inspect and retry; no physical receipt is implied."))??;
            serde_json::to_value(stopped)?
        }
        Command::Shutdown { approved } => {
            retire(host, &approved).await?;
            json!({"drained":true})
        }
        Command::Quit { approved } => {
            retire(host, &approved).await?;
            host.close().await?;
            return Ok((json!({"drained":true}), true));
        }
    };
    Ok((result, false))
}
async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.is_empty() || args.iter().any(|a| a == "--help") {
        println!("argentic-host --data DIR --workspace DIR --source FILE_OR_PROJECT --policy FILE --approve-policy SHA256 --stop-on-exit [--codex] [--codex-auth-file FILE] [--argentic-config FILE]\nJSON-lines commands: preflight, start, runs, inspect, humans, answer, controlRun, deliver, stop, shutdown, quit.\n--codex opts into the Codex harness for preflight and start.\n--argentic-config FILE loads the Argentic provider configuration and opts into the Argentic harness for preflight and start.\n--codex-auth-file opts into native, memory-only reuse of an existing ChatGPT file session, without its configuration or refresh writes.\n--stop-on-exit consents to native Stop/drain of this process's runs on EOF, Ctrl-C, Unix SIGTERM or output disconnection.");
        return Ok(());
    }
    let mut data = None;
    let mut workspace = None;
    let mut source = None;
    let mut policy = None;
    let mut approved = None;
    let mut allowed = BTreeSet::new();
    let mut argentic_config = None;
    let mut stop_on_exit = false;
    let mut auth_file = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--codex" => {
                allowed.insert("codex".into());
            }
            "--stop-on-exit" => stop_on_exit = true,
            name @ ("--data" | "--workspace" | "--source" | "--policy" | "--approve-policy"
            | "--codex-auth-file" | "--argentic-config") => {
                i += 1;
                let value = args.get(i).ok_or("Missing option value")?.clone();
                match name {
                    "--data" => data = Some(PathBuf::from(value)),
                    "--workspace" => workspace = Some(PathBuf::from(value)),
                    "--source" => source = Some(PathBuf::from(value)),
                    "--policy" => policy = Some(PathBuf::from(value)),
                    "--codex-auth-file" => auth_file = Some(PathBuf::from(value)),
                    "--argentic-config" => argentic_config = Some(PathBuf::from(value)),
                    _ => approved = Some(value),
                }
            }
            _ => return Err(format!("Unknown option: {}", args[i]).into()),
        }
        i += 1;
    }
    if !stop_on_exit {
        return Err("Explicit --stop-on-exit consent is required".into());
    }
    let host = Host::open(
        &data.ok_or("Missing --data")?,
        &workspace.ok_or("Missing --workspace")?,
        &source.ok_or("Missing --source")?,
        &policy.ok_or("Missing --policy")?,
        &approved.ok_or("Missing --approve-policy")?,
    )
    .await
    .map_err(|e| format!("{}: {}", e.code, e.message))?;
    let host = match auth_file {
        Some(path) => host.with_codex_auth_file(path),
        None => host,
    };
    let host = if let Some(path) = argentic_config {
        let bytes = std::fs::read(path)?;
        let config = serde_json::from_slice(&bytes).map_err(|error| {
            format!(
                "Invalid Argentic provider configuration at line {}, column {}",
                error.line(),
                error.column()
            )
        })?;
        allowed.insert("argentic".into());
        host.with_argentic(config)
            .map_err(|e| format!("{}: {}", e.code, e.message))?
    } else {
        host
    };
    serve(
        &host,
        tokio::io::BufReader::new(tokio::io::stdin()),
        move |value| {
            use std::io::Write;
            writeln!(io::stdout().lock(), "{value}").is_ok()
        },
        wait_for_interrupt(),
        |command| execute(&host, command, &allowed),
    )
    .await
}

async fn wait_for_interrupt() -> io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

type Output = mpsc::Sender<(Value, oneshot::Sender<bool>)>;

async fn write_output(output: &Output, value: Value) -> bool {
    let (written, receipt) = oneshot::channel();
    output.send((value, written)).await.is_ok() && receipt.await.unwrap_or(false)
}

// The final drain or quit response is best-effort. A blocked stdout write can
// leave a partial record when the process exits.
async fn write_final_output(output: &Output, value: Value) {
    let _ = tokio::time::timeout(Duration::from_secs(1), write_output(output, value)).await;
}

async fn serve<F: Future<Output = persistence::Result<(Value, bool)>>>(
    host: &Host,
    mut input: impl AsyncBufRead + Unpin,
    mut write: impl FnMut(Value) -> bool + Send + 'static,
    interrupt: impl Future<Output = io::Result<()>>,
    mut execute_command: impl FnMut(Command) -> F,
) -> Result<(), Box<dyn std::error::Error>> {
    let (output, mut pending) = mpsc::channel::<(Value, oneshot::Sender<bool>)>(1);
    // Keep the writer outside Tokio's blocking pool. It may stay in write()
    // until the process exits. If the thread cannot start, the channel closes.
    let _writer = std::thread::Builder::new()
        .name("argentic-host-stdout".into())
        .spawn(move || {
            while let Some((value, written)) = pending.blocking_recv() {
                let ok = write(value);
                let _ = written.send(ok);
                if !ok {
                    break;
                }
            }
        });
    tokio::pin!(interrupt);
    let closing_notice = 'commands: {
        let ready = async {
            let page = host.runs_page(None).await?;
            let mut response = json!({"ready":true,"source":host.source().await,"runs":page.runs});
            if let Some(next) = page.next_page {
                response["runsNextPage"] = json!(next);
            }
            Ok::<_, persistence::dto::EngineFailure>(response)
        };
        let mut response = tokio::select! {
            biased;
            signal = &mut interrupt => break 'commands signal.err().map(|_| signal_listener_error()),
            response = ready => response.map_err(|e| e.code)?,
        };
        loop {
            // The previous record has been acknowledged. Queue the response
            // before polling for signals so a ready result keeps its place.
            let (written, receipt) = oneshot::channel();
            if output.try_send((response, written)).is_err() {
                break 'commands None;
            }
            let writable = tokio::select! {
                biased;
                signal = &mut interrupt => break 'commands signal.err().map(|_| signal_listener_error()),
                written = receipt => written.unwrap_or(false),
            };
            if !writable {
                break 'commands None;
            }
            let mut line = String::new();
            let mut bounded = (&mut input).take(8 * 1024 * 1024 + 1);
            let read = tokio::select! {
                biased;
                signal = &mut interrupt => break 'commands signal.err().map(|_| signal_listener_error()),
                read = bounded.read_line(&mut line) => read,
            };
            match read {
                Ok(0) => break 'commands None,
                Ok(_) => (),
                Err(_) => {
                    break 'commands Some(
                        json!({"error":{"code":"INPUT_ERROR","message":"Input error. Closing input and draining owned runs."}}),
                    )
                }
            }
            if line.len() > 8 * 1024 * 1024 {
                break 'commands Some(
                    json!({"error":{"code":"INPUT_LIMIT","message":"Command exceeds 8 MiB; closing input and draining owned runs."}}),
                );
            }
            response = match serde_json::from_str::<Command>(&line) {
                Err(e) => {
                    json!({"error":{"code":"INVALID_COMMAND","message":e.to_string()},"shutdownStarted":host.shutdown_started()})
                }
                Ok(command) => {
                    let interrupted = command.interrupted();
                    match tokio::select! {
                        biased;
                        result = execute_command(command) => result,
                        // Dropping the reply cancels a preparing Start. Once commit
                        // starts, its worker keeps ownership until it settles.
                        signal = &mut interrupt => {
                            let _ = output.try_send((interrupted, oneshot::channel().0));
                            break 'commands signal.err().map(|_| signal_listener_error());
                        }
                    } {
                        Ok((value, true)) => {
                            write_final_output(&output, json!({"result":value})).await;
                            return Ok(());
                        }
                        Ok((value, false)) => json!({"result":value}),
                        Err(e) => json!({"error":e,"shutdownStarted":host.shutdown_started()}),
                    }
                }
            };
        }
    };
    if let Some(notice) = closing_notice {
        let _ = output.try_send((notice, oneshot::channel().0));
    }
    // EOF/Ctrl-C/output loss never abandons physical owners. The explicit startup
    // consent covers these runs. Retry the same retirement until it is joined.
    loop {
        match host.drain_on_disconnect().await {
            Ok(()) => {
                write_final_output(&output, json!({"drained":true})).await;
                return Ok(());
            }
            Err(e) => {
                let _ = output.try_send((
                    json!({"error":e,"shutdownStarted":host.shutdown_started(),"retryingDrain":true}),
                    oneshot::channel().0,
                ));
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    }
}

fn signal_listener_error() -> Value {
    json!({"error":{"code":"SIGNAL_LISTENER_FAILED","message":"Signal listener failed. Closing input and draining owned runs."}})
}

fn main() {
    match argentic_runtime::content_io::file_helper::initialize() {
        Ok(Some(code)) => std::process::exit(code),
        Ok(None) => (),
        Err(e) => {
            eprintln!("Content reader initialization failed: {e}");
            std::process::exit(1);
        }
    }
    let result = run_on_runtime(async {
        let result = run().await;
        argentic_runtime::standalone::flush_diagnostics().await;
        result
    });
    if let Err(e) = result {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

fn run_on_runtime<F: std::future::Future>(future: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Tokio runtime");
    let result = runtime.block_on(future);
    // Tokio's blocking stdin read may outlive an interrupted command loop.
    // The host has already drained its owned resources by this point.
    runtime.shutdown_background();
    result
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::process::Stdio;

    #[tokio::test]
    async fn interrupt_exits_with_stdin_still_open() {
        const CHILD: &str = "ARGENTIC_TEST_BLOCKED_HOST_STDIN";
        if let Some(ready) = std::env::var_os(CHILD) {
            std::thread::spawn(move || {
                run_on_runtime(async {
                    let mut input = tokio::io::stdin();
                    let mut byte = [0];
                    let mut read = Box::pin(input.read(&mut byte));
                    let mut interrupt = Box::pin(wait_for_interrupt());
                    assert!(futures::poll!(&mut interrupt).is_pending());
                    assert!(futures::poll!(&mut read).is_pending());
                    std::fs::write(ready, []).unwrap();
                    interrupt.await.unwrap();
                });
            })
            .join()
            .unwrap();
            return;
        }
        for signal in [libc::SIGINT, libc::SIGTERM] {
            let temp = tempfile::tempdir().unwrap();
            let ready = temp.path().join("stdin-ready");
            let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::interrupt_exits_with_stdin_still_open",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env(CHILD, &ready)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let _input = child.stdin.take().unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while !ready.exists() {
                    assert!(
                        child.try_wait().unwrap().is_none(),
                        "Child exited before readiness"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("Child did not install the signal handler");
            // The child has installed its signal handler and submitted the stdin read.
            assert_eq!(
                unsafe { libc::kill(child.id().unwrap() as libc::pid_t, signal) },
                0
            );
            assert!(
                tokio::time::timeout(std::time::Duration::from_secs(3), child.wait())
                    .await
                    .expect("the runtime kept waiting for stdin after drain")
                    .unwrap()
                    .success()
            );
        }
    }
}

#[cfg(test)]
mod output_tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::path::Path;
    use tokio::io::AsyncWriteExt;

    async fn waiting_host(dir: &Path) -> Host {
        let workspace = dir.join("workspace");
        let source = dir.join("source.json");
        let policy = dir.join("policy.json");
        std::fs::create_dir(&workspace).unwrap();
        std::fs::write(
            &source,
            br#"{"contract":"agsdl-0.3.0","id":"stdio","agents":{},"flow":{"entry":"wait","steps":{"wait":{"type":"approval","title":"Continue?","timeoutMs":86400000,"next":{"yes":[],"no":[]}}}}}"#,
        )
        .unwrap();
        let bytes = br#"{"owner":{"projectId":"project","planId":"plan","branch":"standalone"},"sourceRevision":"1","permissions":"workspace","readOnly":false}"#;
        std::fs::write(&policy, bytes).unwrap();
        reopen_host(dir).await
    }

    async fn reopen_host(dir: &Path) -> Host {
        let policy = dir.join("policy.json");
        let digest = format!("{:x}", Sha256::digest(std::fs::read(&policy).unwrap()));
        Host::open(
            &dir.join("data"),
            &dir.join("workspace"),
            &dir.join("source.json"),
            &policy,
            &digest,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn input_and_signal_errors_are_reported_before_drain() {
        for (signal_error, expected) in [(false, "INPUT_ERROR"), (true, "SIGNAL_LISTENER_FAILED")] {
            let dir = tempfile::tempdir().unwrap();
            let host = waiting_host(dir.path()).await;
            let (send, received) = std::sync::mpsc::channel();
            serve(
                &host,
                tokio::io::BufReader::new(&[0xff, b'\n'][..]),
                move |value| send.send(value).is_ok(),
                async move {
                    if signal_error {
                        return Err(io::Error::other("signal fixture"));
                    }
                    std::future::pending().await
                },
                |_| std::future::ready(Err(persistence::failure("UNEXPECTED", "", ""))),
            )
            .await
            .unwrap();
            let output: Vec<_> = received.try_iter().collect();
            assert_eq!(output[output.len() - 2]["error"]["code"], expected);
            assert_eq!(output.last(), Some(&json!({"drained":true})));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn interrupt_drains_host_while_output_is_stalled() {
        let dir = tempfile::tempdir().unwrap();
        let host = waiting_host(dir.path()).await;
        let (read, mut controller) = tokio::io::duplex(1024);
        controller
            .write_all(
                b"{\"op\":\"start\",\"requestId\":\"start-1\",\"entry\":{\"deliveryId\":\"entry\",\"messageJson\":\"{}\"}}\n",
            )
            .await
            .unwrap();
        let (interrupt, interrupted) = oneshot::channel();
        let (writing, stalled) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let mut writing = Some(writing);
        let mut serve = tokio::spawn(async move {
            let allowed = BTreeSet::new();
            super::serve(
                &host,
                tokio::io::BufReader::new(read),
                move |value| {
                    if value["ready"] != true {
                        if let Some(writing) = writing.take() {
                            let _ = writing.send(value);
                            let _ = blocked.recv();
                        }
                    }
                    true
                },
                async { interrupted.await.map_err(io::Error::other) },
                |command| execute(&host, command, &allowed),
            )
            .await
            .map_err(|e| e.to_string())
        });
        let response = tokio::time::timeout(Duration::from_secs(10), stalled)
            .await
            .expect("Start must produce a response")
            .unwrap();
        assert!(response.pointer("/result/receipt").is_some(), "{response}");
        interrupt.send(()).unwrap();
        let drained = tokio::time::timeout(Duration::from_secs(10), &mut serve).await;
        release.send(()).unwrap();
        drained
            .expect("shutdown must finish while the writer is blocked")
            .unwrap()
            .unwrap();
        let reopened = reopen_host(dir.path()).await;
        assert!(reopened.active_runs().await.unwrap().is_empty());
        reopened.shutdown(&[]).await.unwrap();
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn interrupt_drains_during_a_command_with_no_reply() {
        let dir = tempfile::tempdir().unwrap();
        let host = waiting_host(dir.path()).await;
        let allowed = BTreeSet::new();
        const START: &str = r#"{"op":"start","requestId":"start-1","entry":{"deliveryId":"entry","messageJson":"{}"}}"#;
        let (interrupt, interrupted) = oneshot::channel();
        let (started, reached) = oneshot::channel();
        let mut started = Some(started);
        let (send, received) = std::sync::mpsc::channel();
        let serve = serve(
            &host,
            tokio::io::BufReader::new(START.as_bytes()),
            move |value| send.send(value).is_ok(),
            async { interrupted.await.map_err(io::Error::other) },
            |command| {
                let started = started.take().unwrap();
                let command = execute(&host, command, &allowed);
                async move {
                    let (result, _) = command.await?;
                    assert!(result["receipt"].is_object());
                    started.send(result["receipt"].clone()).unwrap();
                    std::future::pending().await
                }
            },
        );
        let (served, retained) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(serve, async {
                let receipt = reached.await.unwrap();
                interrupt.send(()).unwrap();
                receipt
            })
        })
        .await
        .expect("drain must finish while the command is still waiting");
        served.unwrap();
        let output: Vec<_> = received.try_iter().collect();
        assert_eq!(output.len(), 3);
        assert_eq!(output[0]["ready"], true);
        assert_eq!(
            output[1],
            json!({"interrupted":{"op":"start","outcome":"uncertain","requestId":"start-1"}})
        );
        assert_eq!(output[2], json!({"drained":true}));
        let reopened = reopen_host(dir.path()).await;
        let retry = execute(&reopened, serde_json::from_str(START).unwrap(), &allowed).await;
        assert_eq!(retry.unwrap_err().code, "AUTHORITY");
        let inventory = reopened.runs_page(None).await.unwrap();
        assert_eq!(inventory.runs.len(), 1);
        assert_eq!(inventory.runs[0]["requestId"], "start-1");
        assert_eq!(inventory.runs[0]["receipt"], retained);
        let query = serde_json::from_value(json!({
            "systemStartId":retained["identity"]["systemStartId"],
            "source":inventory.runs[0]["source"],
        }))
        .unwrap();
        let page = reopened.projection(query, None).await.unwrap();
        assert!(page.verdict.is_some());
        assert!(page.items.iter().all(|item| !matches!(
            item,
            RuntimeProjectionItem030::Activation { value } if value.physical
        )));
        assert!(reopened.active_runs().await.unwrap().is_empty());
        reopened.drain_on_disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn ready_command_and_quit_results_win_over_a_ready_signal() {
        for (command, result, drains) in [
            (r#"{"op":"runs"}"#, json!([]), true),
            (
                r#"{"op":"quit","approved":[]}"#,
                json!({"drained":true}),
                false,
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let host = waiting_host(dir.path()).await;
            let allowed = BTreeSet::new();
            let (interrupt, interrupted) = oneshot::channel();
            let (ready, completed) = oneshot::channel();
            let (release, reply) = oneshot::channel();
            let mut gate = Some((ready, reply));
            let (send, received) = std::sync::mpsc::channel();
            let serving = serve(
                &host,
                tokio::io::BufReader::new(command.as_bytes()),
                move |value| send.send(value).is_ok(),
                async { interrupted.await.map_err(io::Error::other) },
                |command| {
                    let (ready, reply) = gate.take().unwrap();
                    let command = execute(&host, command, &allowed);
                    async move {
                        let result = command.await;
                        ready.send(()).unwrap();
                        reply.await.unwrap();
                        result
                    }
                },
            );
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(serving, async {
                    completed.await.unwrap();
                    interrupt.send(()).unwrap();
                    release.send(()).unwrap();
                })
                .0
            })
            .await
            .unwrap()
            .unwrap();
            let output: Vec<_> = received.try_iter().collect();
            assert_eq!(output[0]["ready"], true);
            assert_eq!(output[1], json!({"result":result}));
            if drains {
                assert_eq!(output[2..], [json!({"drained":true})]);
            } else {
                assert_eq!(output.len(), 2);
            }
        }
    }
}
