//! Explicit JSON-lines operator for the standalone host. See ../../HOST.md.
#![deny(clippy::undocumented_unsafe_blocks)]
use argentic_runtime::{
    harness::{CliConfig030, CliHarness030},
    persistence::{self, dto::EngineStopRequest},
    standalone::{stdio::*, Host, HostLimits, HostOptions, RunInventoryPage},
};
use std::{collections::BTreeSet, future::Future, io, path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt},
    sync::{mpsc, oneshot},
};

#[cfg(unix)]
#[path = "argentic_host/local.rs"]
mod local;

const MAX_LINE_BYTES: u64 = 8 * 1024 * 1024;

async fn ready(host: &Host) -> persistence::Result<Reply> {
    let page = host.runs_page(None).await?;
    Ok(Reply::Ready(Ready {
        ready: true,
        shutdown_started: host.shutdown_started(),
        quarantined_stops: host.quarantined_stops(),
        unavailable_runs: page.unavailable_runs,
        source: host.source().await,
        runs: page.runs,
        runs_next_page: page.next_page,
    }))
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
) -> persistence::Result<(CommandResult, bool)> {
    let result = match command {
        Command::Preflight { entry } => CommandResult::Preflight(Box::new(
            host.preflight_with_harnesses(entry.as_ref(), allowed)
                .await
                .map_err(|error| error.into_failure())?,
        )),
        Command::Start { request_id, entry } => {
            let run = host
                .start_with_harnesses(request_id, entry, allowed)
                .await?;
            CommandResult::Start(StartResult {
                receipt: run.receipt,
                source: run.capture.source,
            })
        }
        Command::StartFromCheckpoint {
            request_id,
            entry,
            checkpoint,
        } => {
            let run = host
                .start_with_argentic_session_checkpoint(request_id, entry, allowed, checkpoint)
                .await?;
            CommandResult::Start(StartResult {
                receipt: run.receipt,
                source: run.capture.source,
            })
        }
        Command::Runs { page: None } => CommandResult::Runs(host.runs().await?),
        Command::Runs { page: Some(page) } => {
            CommandResult::RunsPage(host.runs_page(page.after_request_id.as_deref()).await?)
        }
        Command::LookupRun { request_id } => CommandResult::RunsPage(RunInventoryPage {
            runs: host.lookup_run(&request_id).await?.into_iter().collect(),
            unavailable_runs: 0,
            next_page: None,
        }),
        Command::ActiveRuns {} => CommandResult::ActiveRuns(ActiveRunsResult {
            system_start_ids: host.active_runs().await?,
        }),
        Command::Inbox { continuation } => {
            CommandResult::Inbox(host.inbox_page(continuation.as_ref()).await?)
        }
        Command::Inspect {
            query,
            continuation,
        } => CommandResult::Inspect(host.projection(query, continuation).await?),
        Command::Verify { query } => CommandResult::Verify(Box::new(host.verify(&query).await?)),
        Command::Changes { query, after } => {
            CommandResult::Changes(Box::new(host.changes(&query, after.as_ref()).await?))
        }
        Command::Subscribe {
            query,
            after,
            wait_ms,
        } => {
            let wait = Duration::from_millis(wait_ms.unwrap_or(25_000));
            CommandResult::Changes(Box::new(host.subscribe(query, after).next(wait).await?))
        }
        Command::Usage {
            query,
            continuation,
        } => CommandResult::Usage(Box::new(
            host.usage_page(&query, continuation.as_ref()).await?,
        )),
        Command::Capacity {} => CommandResult::Capacity(Box::new(host.capacity())),
        Command::Capabilities {} => CommandResult::Capabilities(CapabilitiesResult {
            harnesses: host.session_capabilities(),
            allowed_harnesses: allowed.clone(),
        }),
        Command::Session {
            system_start_id,
            activation_id,
        } => CommandResult::Session(Box::new(
            host.session(&system_start_id, &activation_id).await?,
        )),
        Command::Response {
            system_start_id,
            activation_id,
        } => CommandResult::Response(ResponseResult {
            response: host.read_response(&system_start_id, &activation_id).await?,
        }),
        Command::Humans {
            scope,
            continuation,
        } => CommandResult::Humans(host.humans(scope, continuation).await?),
        Command::Answer { input } => CommandResult::Answer(host.submit_person(input).await?),
        Command::ControlRun { input } => CommandResult::ControlRun(host.control_run(input).await?),
        Command::Deliver { input } => CommandResult::Deliver(host.deliver(input).await?),
        Command::LookupDelivery { query, delivery_id } => CommandResult::LookupDelivery(Box::new(
            host.lookup_delivery(&query, &delivery_id).await?,
        )),
        Command::ResolveStop { input } => {
            CommandResult::ResolveStop(host.resolve_stop(input).await?)
        }
        Command::Stop {
            system_start_id,
            request_id,
        } => {
            let request = EngineStopRequest {
                system_start_id,
                request_id,
                activation_id: None,
            };
            let stopped = tokio::time::timeout(Duration::from_secs(10), host.stop(request)).await
                .map_err(|_| persistence::failure("STOP_PENDING", "host",
                    "Stop is committed or unresolved. Inspect and retry; no physical receipt is implied."))??;
            CommandResult::Stop(stopped)
        }
        Command::Shutdown { approved } => {
            retire(host, &approved).await?;
            CommandResult::Drained(Drained { drained: true })
        }
        Command::Quit { approved } => {
            retire(host, &approved).await?;
            host.close().await?;
            return Ok((CommandResult::Drained(Drained { drained: true }), true));
        }
    };
    Ok((result, false))
}
fn load_config<T: serde::de::DeserializeOwned>(
    path: PathBuf,
    label: &str,
) -> Result<T, Box<dyn std::error::Error>> {
    let bytes = std::fs::read(path)?;
    serde_json::from_slice(&bytes).map_err(|error| {
        format!(
            "Invalid {label} configuration at line {}, column {}",
            error.line(),
            error.column()
        )
        .into()
    })
}

fn limits_schema() -> serde_json::Value {
    // Embedders may register custom harness names, while this executable
    // provides exactly these adapters. Validate the same schema we publish.
    let mut schema = serde_json::json!(schemars::schema_for!(HostLimits));
    let names = serde_json::json!({"enum": ["argentic", "codex", "claude-code", "opencode"]});
    // Draft 7 validators may treat "format" as an annotation only.
    for key in ["maxInFlightStarts", "maxActiveRuns", "maxActiveWorkPerRun"] {
        schema["properties"][key]["maximum"] = u32::MAX.into();
    }
    let definitions = &mut schema["definitions"];
    let backlog = &mut definitions["DeliveryBacklogLimits"]["properties"];
    backlog["messages"]["maximum"] = u32::MAX.into();
    backlog["bytes"]["maximum"] = u64::MAX.into();
    // Match AgentLimits::validate. Interior spaces are legal, Unicode
    // controls and leading/trailing Unicode whitespace are not.
    let label = serde_json::json!({
        "type":"string", "minLength":1,
        "not":{"pattern": r"[\u0000-\u001f\u007f-\u009f]|^[ \u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]|[ \u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]$"}
    });
    let limits = &mut definitions["AgentLimits"]["properties"];
    limits["global"]["maximum"] = u32::MAX.into();
    limits["groups"]["propertyNames"] = label.clone();
    limits["harnesses"]["additionalProperties"]["maximum"] = u32::MAX.into();
    limits["harnesses"]["propertyNames"] = names.clone();
    let group = &mut definitions["AgentGroupLimit"]["properties"];
    group["limit"]["maximum"] = u32::MAX.into();
    group["retryCooldownMs"]["maximum"] = u32::MAX.into();
    group["models"]["items"] = label;
    group["harnesses"]["minItems"] = 1.into();
    group["harnesses"]["items"] = names;
    schema
}

fn load_limits(path: &std::path::Path) -> Result<HostLimits, Box<dyn std::error::Error>> {
    let source = std::fs::read_to_string(path)?;
    // Reject duplicate keys, including duplicates inside maps where
    // serde would otherwise silently keep only the last ceiling.
    let value = argentic_core::durable_json::value(&source)
        .map_err(|_| "Invalid limits configuration. Use unique JSON keys.")?;
    let validator = jsonschema::validator_for(&limits_schema())
        .map_err(|_| "Invalid built-in limits schema")?;
    if !validator.is_valid(&value) {
        return Err("Invalid limits configuration. See --limits-schema.".into());
    }
    serde_json::from_str(&source).map_err(|error| {
        format!(
            "Invalid limits configuration at line {}, column {}",
            error.line(),
            error.column()
        )
        .into()
    })
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args == ["--limits-schema"] {
        println!("{}", serde_json::to_string_pretty(&limits_schema())?);
        return Ok(());
    }
    if args == ["--schema"] {
        println!("{}", serde_json::to_string_pretty(&schema())?);
        return Ok(());
    }
    if args.is_empty() || args.iter().any(|a| a == "--help") {
        println!("argentic-host --data DIR --workspace DIR --source FILE_OR_PROJECT --policy FILE --approve-policy SHA256 --stop-on-exit [--serve] [--limits FILE] [--retain-checkpoints] [--resume-after-restart] [--codex] [--codex-auth-file FILE] [--argentic-config FILE] [--claude-code-config FILE] [--opencode-config FILE]\nargentic-host --connect --data DIR [--follow]\nJSON-lines commands: preflight, start, startFromCheckpoint, runs, lookupRun, activeRuns, inbox, inspect, verify, changes, subscribe, usage, capacity, capabilities, session, response, humans, answer, controlRun, deliver, lookupDelivery, stop, resolveStop, shutdown, quit.\n--version or -V prints the host, core and harness versions.\n--schema prints the JSON-lines protocol schema.\n--limits FILE sets host admission and delivery quotas. --limits-schema prints its JSON schema.\n--codex opts into the Codex harness for preflight and start.\n--argentic-config FILE loads the Argentic provider configuration and opts into the Argentic harness for preflight and start.\n--claude-code-config FILE and --opencode-config FILE opt into isolated CLI profiles for preflight and start.\n--codex-auth-file opts into native, memory-only reuse of an existing ChatGPT file session, without its configuration or refresh writes.\n--stop-on-exit consents to native Stop/drain of this process's runs on EOF, Ctrl-C, Unix SIGTERM or output disconnection.\n--serve keeps the host alive across client disconnects on a private Unix socket. Only the server process drains on Ctrl-C or SIGTERM.\n--connect attaches stdin and stdout to a running Unix host. Closing the client detaches it.\n--follow repeats one subscribe command from stdin, forwarding replies until interrupted.\n--retain-checkpoints retains private continuous Argentic histories for startFromCheckpoint.\n--resume-after-restart retains private checkpoints for continuous Argentic sessions and resumes eligible unfinished runs after an unexpected host exit.");
        return Ok(());
    }
    if args.iter().any(|arg| arg == "--connect") {
        let mut it = args.iter().map(String::as_str);
        let mut data = None;
        let mut follow = false;
        let mut connect = false;
        while let Some(flag) = it.next() {
            match flag {
                "--connect" if !connect => connect = true,
                "--data" if data.is_none() => data = Some(it.next().ok_or("Missing --data value")?),
                "--follow" if !follow => follow = true,
                _ => return Err("Use --connect with --data DIR and optionally --follow".into()),
            }
        }
        if !connect {
            return Err("Missing --connect".into());
        }
        let path = data.ok_or("Missing --data")?;
        #[cfg(unix)]
        return Ok(local::connect(path.as_ref(), follow).await?);
        #[cfg(not(unix))]
        {
            let _ = path;
            return Err("Local client mode requires Unix sockets".into());
        }
    }
    let mut serve_local = false;
    let mut limits = None;
    let mut data = None;
    let mut workspace = None;
    let mut source = None;
    let mut policy = None;
    let mut approved = None;
    let mut allowed = BTreeSet::new();
    let mut argentic_config = None;
    let mut cli_configs = Vec::new();
    let mut stop_on_exit = false;
    let mut resume_after_restart = false;
    let mut retain_checkpoints = false;
    let mut auth_file = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--codex" => {
                allowed.insert("codex".into());
            }
            "--stop-on-exit" => stop_on_exit = true,
            "--serve" => serve_local = true,
            "--resume-after-restart" => resume_after_restart = true,
            "--retain-checkpoints" => retain_checkpoints = true,
            name @ ("--data"
            | "--limits"
            | "--workspace"
            | "--source"
            | "--policy"
            | "--approve-policy"
            | "--codex-auth-file"
            | "--argentic-config"
            | "--claude-code-config"
            | "--opencode-config") => {
                i += 1;
                let value = args.get(i).ok_or("Missing option value")?.clone();
                match name {
                    "--data" => data = Some(PathBuf::from(value)),
                    "--limits" => {
                        if limits.is_some() {
                            return Err("Specify --limits only once".into());
                        }
                        limits = Some(load_limits(value.as_ref())?);
                    }
                    "--workspace" => workspace = Some(PathBuf::from(value)),
                    "--source" => source = Some(PathBuf::from(value)),
                    "--policy" => policy = Some(PathBuf::from(value)),
                    "--codex-auth-file" => auth_file = Some(PathBuf::from(value)),
                    "--argentic-config" => argentic_config = Some(PathBuf::from(value)),
                    "--claude-code-config" | "--opencode-config" => {
                        let kind = if name == "--claude-code-config" {
                            CliHarness030::ClaudeCode
                        } else {
                            CliHarness030::OpenCode
                        };
                        let config: CliConfig030 = load_config(PathBuf::from(value), kind.name())?;
                        cli_configs.push((kind, config));
                        allowed.insert(kind.name().to_owned());
                    }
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
    let argentic_config = if let Some(path) = argentic_config {
        let config = load_config(path, "Argentic provider")?;
        allowed.insert("argentic".into());
        Some(config)
    } else {
        None
    };
    let (data, workspace, source, policy, approved) = (
        data.ok_or("Missing --data")?,
        workspace.ok_or("Missing --workspace")?,
        source.ok_or("Missing --source")?,
        policy.ok_or("Missing --policy")?,
        approved.ok_or("Missing --approve-policy")?,
    );
    #[cfg(not(unix))]
    if serve_local {
        return Err("Local server mode requires Unix sockets".into());
    }
    #[cfg(unix)]
    let candidate = if serve_local {
        Some(local::Candidate::check(&data).await?)
    } else {
        None
    };
    #[cfg(unix)]
    let mut endpoint = None;
    let configure = |host: Host| {
        let host = if retain_checkpoints {
            host.with_argentic_session_checkpoints()
        } else {
            host
        };
        let host = match limits {
            Some(limits) => host.with_limits(limits)?,
            None => host,
        };
        let host = match auth_file {
            Some(path) => host.with_codex_auth_file(path),
            None => host,
        };
        let mut host = match argentic_config {
            Some(config) => host.with_argentic(config)?,
            None => host,
        };
        for (kind, config) in cli_configs {
            host = host.with_cli(kind, config)?;
        }
        #[cfg(unix)]
        if let Some(candidate) = candidate {
            endpoint = Some(candidate.bind(&host)?);
        }
        Ok(host)
    };
    let options = HostOptions::new(&data, &workspace, &source, &policy, &approved);
    // Signal registration is lazy. Install both listeners before opening
    // storage, then keep the same future alive across the adoption batch.
    // Let recovery finish before draining, even if a signal arrives after
    // the socket binds or after the first ownership transfer.
    let interrupt = wait_for_interrupt();
    tokio::pin!(interrupt);
    if let std::task::Poll::Ready(result) = futures::poll!(&mut interrupt) {
        return Ok(result?);
    }
    let host = Host::open_configured(options, resume_after_restart.then_some(&allowed), configure)
        .await
        .map_err(|e| format!("{}: {}", e.code, e.message))?;
    #[cfg(unix)]
    if let Some(endpoint) = endpoint {
        return endpoint.serve(host, allowed, interrupt).await;
    }
    serve(
        &host,
        tokio::io::BufReader::new(tokio::io::stdin()),
        |value| write_wire_line(io::stdout().lock(), &value).is_ok(),
        interrupt,
        |command| execute(&host, command, &allowed),
    )
    .await
}

fn write_wire_line(mut output: impl io::Write, value: &Reply) -> io::Result<()> {
    let line = value.to_line().map_err(io::Error::other)?;
    writeln!(output, "{line}")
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

type Output = mpsc::Sender<(Reply, oneshot::Sender<bool>)>;

async fn write_output(output: &Output, value: Reply) -> bool {
    let (written, receipt) = oneshot::channel();
    output.send((value, written)).await.is_ok() && receipt.await.unwrap_or(false)
}

// The final drain or quit response is best-effort. A blocked stdout write can
// leave a partial record when the process exits.
async fn write_final_output(output: &Output, value: Reply) {
    let _ = tokio::time::timeout(Duration::from_secs(1), write_output(output, value)).await;
}

async fn serve<F: Future<Output = persistence::Result<(CommandResult, bool)>>>(
    host: &Host,
    mut input: impl AsyncBufRead + Unpin,
    mut write: impl FnMut(Reply) -> bool + Send + 'static,
    interrupt: impl Future<Output = io::Result<()>>,
    mut execute_command: impl FnMut(Command) -> F,
) -> Result<(), Box<dyn std::error::Error>> {
    let (output, mut pending) = mpsc::channel::<(Reply, oneshot::Sender<bool>)>(1);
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
        let mut response = tokio::select! {
            biased;
            signal = &mut interrupt => break 'commands signal.err().map(|_| signal_listener_error()),
            response = ready(host) => response.map_err(|e| e.code)?,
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
            let mut bounded = (&mut input).take(MAX_LINE_BYTES + 1);
            let read = tokio::select! {
                biased;
                signal = &mut interrupt => break 'commands signal.err().map(|_| signal_listener_error()),
                read = bounded.read_line(&mut line) => read,
            };
            match read {
                Ok(0) => break 'commands None,
                Ok(_) => (),
                Err(_) => {
                    break 'commands Some(protocol_error(
                        ProtocolErrorCode::InputError,
                        "Input error. Closing input and draining owned runs.",
                        None,
                    ))
                }
            }
            if line.len() as u64 > MAX_LINE_BYTES {
                break 'commands Some(protocol_error(
                    ProtocolErrorCode::InputLimit,
                    "Command exceeds 8 MiB; closing input and draining owned runs.",
                    None,
                ));
            }
            response = match serde_json::from_str::<Command>(&line) {
                Err(e) => protocol_error(
                    ProtocolErrorCode::InvalidCommand,
                    e.to_string(),
                    Some(host.shutdown_started()),
                ),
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
                            write_final_output(
                                &output,
                                Reply::Result {
                                    result: Box::new(value),
                                },
                            )
                            .await;
                            return Ok(());
                        }
                        Ok((value, false)) => Reply::Result {
                            result: Box::new(value),
                        },
                        Err(e) => Reply::Error {
                            error: ReplyError::Engine(e),
                            shutdown_started: Some(host.shutdown_started()),
                            retrying_drain: None,
                        },
                    }
                }
            };
        }
    };
    if let Some(notice) = closing_notice {
        let _ = output.try_send((notice, oneshot::channel().0));
    }
    drain_disconnect(
        &output,
        || host.shutdown_started(),
        || host.drain_on_disconnect(),
    )
    .await
}

/// A single retirement attempt may wait on engine deadlines (for example a
/// 60 s remote MCP call or a 30 s app-server turn confirmation). Retry timed
/// out attempts until the overall drain deadline.
const DRAIN_ATTEMPT_LIMIT: Duration = Duration::from_secs(10);
/// Longer than the longest documented engine termination deadline.
const DRAIN_DEADLINE: Duration = Duration::from_secs(300);

async fn drain_disconnect<F: Future<Output = persistence::Result<()>>>(
    output: &Output,
    shutdown_started: impl Fn() -> bool,
    mut drain: impl FnMut() -> F,
) -> Result<(), Box<dyn std::error::Error>> {
    // Give retirement three attempts after hard errors. A persistent storage
    // or join failure must release the process lock so another host can
    // recover the run. Attempts that only time out keep the physical owners
    // attached and retry until the overall deadline.
    let delays = [
        Duration::ZERO,
        Duration::from_millis(250),
        Duration::from_secs(1),
    ];
    let outcome = tokio::time::timeout(DRAIN_DEADLINE, async {
        let mut failures = 0;
        loop {
            let error = match tokio::time::timeout(DRAIN_ATTEMPT_LIMIT, drain()).await {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(error)) => {
                    failures += 1;
                    if failures == delays.len() {
                        return Err(format!(
                            "Drain failed after {failures} hard errors (last code {}).",
                            error.code
                        ));
                    }
                    error
                }
                Err(_) => {
                    persistence::failure("SHUTDOWN_PENDING", "host", "Retirement attempt timed out")
                }
            };
            let _ = output.try_send((
                Reply::Error {
                    error: ReplyError::Engine(error),
                    shutdown_started: Some(shutdown_started()),
                    retrying_drain: Some(true),
                },
                oneshot::channel().0,
            ));
            let delay = delays[failures];
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
        }
    })
    .await;
    let cause = match outcome {
        Ok(Ok(())) => {
            write_final_output(output, Reply::Drained(Drained { drained: true })).await;
            return Ok(());
        }
        Ok(Err(cause)) => cause,
        Err(_) => "Drain failed because the drain deadline expired.".into(),
    };
    let message =
        format!("{cause} Reopen the data directory to inspect interrupted or uncertain runs.");
    write_final_output(
        output,
        Reply::Error {
            error: ReplyError::Engine(persistence::failure("DRAIN_FAILED", "host", &message)),
            shutdown_started: Some(shutdown_started()),
            retrying_drain: Some(false),
        },
    )
    .await;
    Err(message.into())
}

fn protocol_error(
    code: ProtocolErrorCode,
    message: impl Into<String>,
    shutdown_started: Option<bool>,
) -> Reply {
    Reply::Error {
        error: ReplyError::Protocol(ProtocolError {
            code,
            message: message.into(),
        }),
        shutdown_started,
        retrying_drain: None,
    }
}

fn signal_listener_error() -> Reply {
    protocol_error(
        ProtocolErrorCode::SignalListenerFailed,
        "Signal listener failed. Closing input and draining owned runs.",
        None,
    )
}

fn main() {
    // Let installers identify a binary without opening a host or its file reader.
    let mut args = std::env::args_os().skip(1);
    if matches!(
        args.next().as_deref().and_then(|s| s.to_str()),
        Some("--version" | "-V")
    ) && args.next().is_none()
    {
        println!(
            "argentic-host {}\nargentic-core {}\nargentic-harness {}",
            argentic_runtime::VERSION,
            argentic_core::VERSION,
            argentic_harness::VERSION,
        );
        return;
    }
    match argentic_runtime::content_io::file_helper::initialize() {
        Ok(Some(code)) => std::process::exit(code),
        Ok(None) => (),
        Err(e) => {
            eprintln!("Content reader initialization failed: {e}");
            std::process::exit(1);
        }
    }
    let success = run_on_runtime(async {
        let result = run().await;
        argentic_runtime::standalone::flush_diagnostics().await;
        if let Err(error) = result {
            let message = error.to_string();
            let report = tokio::task::spawn_blocking(move || eprintln!("{message}"));
            let _ = tokio::time::timeout(Duration::from_millis(100), report).await;
            return false;
        }
        true
    });
    if !success {
        std::process::exit(1);
    }
}

fn run_on_runtime<F: std::future::Future>(future: F) -> F::Output {
    // A client only relays a single stream. Avoid a worker per CPU for each
    // attached terminal, especially when many observers wait concurrently.
    let mut builder = if std::env::args_os().skip(1).any(|arg| arg == "--connect") {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    };
    let runtime = builder.enable_all().build().expect("Tokio runtime");
    let result = runtime.block_on(future);
    // Tokio's blocking stdin read may outlive an interrupted command loop.
    // Drain attempts and final output have already finished by this point.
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
                // SAFETY: child owns the still-running fixture process and signal is SIGINT or
                // SIGTERM.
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
    use argentic_runtime::api::RuntimeProjectionItem030;
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::path::Path;
    use tokio::io::AsyncWriteExt;

    mod host_golden;
    mod response;

    #[tokio::test(start_paused = true)]
    async fn persistent_storage_error_ends_drain_with_a_final_record() {
        let (output, mut pending) = mpsc::channel::<(Reply, oneshot::Sender<bool>)>(1);
        let reader = tokio::spawn(async move {
            let mut replies = Vec::new();
            while let Some((reply, ack)) = pending.recv().await {
                replies.push(serde_json::to_value(reply).unwrap());
                let _ = ack.send(true);
            }
            replies
        });
        let start = tokio::time::Instant::now();
        let mut attempts = Vec::new();
        let result = drain_disconnect(
            &output,
            || true,
            || {
                attempts.push(start.elapsed());
                std::future::ready(Err(persistence::failure(
                    "STORAGE",
                    "host",
                    "Test storage failure",
                )))
            },
        )
        .await;
        drop(output);

        assert!(result
            .unwrap_err()
            .to_string()
            .contains("after 3 hard errors (last code STORAGE)"));
        assert_eq!(
            attempts,
            [
                Duration::ZERO,
                Duration::from_millis(250),
                Duration::from_millis(1250)
            ]
        );
        let replies = reader.await.unwrap();
        assert_eq!(replies.len(), 3);
        assert_eq!(replies[0]["retryingDrain"], true);
        assert_eq!(replies[1]["retryingDrain"], true);
        assert_eq!(replies[2]["error"]["code"], "DRAIN_FAILED");
        assert!(replies[2]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("after 3 hard errors (last code STORAGE)"));
        assert_eq!(replies[2]["retryingDrain"], false);
        assert_eq!(replies[2]["shutdownStarted"], true);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_retirement_keeps_draining_until_it_finishes() {
        let (output, mut pending) = mpsc::channel::<(Reply, oneshot::Sender<bool>)>(8);
        let reader = tokio::spawn(async move {
            let mut replies = Vec::new();
            while let Some((reply, ack)) = pending.recv().await {
                replies.push(serde_json::to_value(reply).unwrap());
                let _ = ack.send(true);
            }
            replies
        });
        let calls = std::cell::Cell::new(0);
        let result = drain_disconnect(
            &output,
            || true,
            || {
                calls.set(calls.get() + 1);
                let slow = calls.get() <= 6;
                async move {
                    if slow {
                        // Longer than one attempt, as a 60 s MCP reply would be.
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                    Ok(())
                }
            },
        )
        .await;
        drop(output);
        result.unwrap();
        assert_eq!(calls.get(), 7);
        let replies = reader.await.unwrap();
        assert!(replies[..6]
            .iter()
            .all(|reply| reply["retryingDrain"] == true));
        assert_eq!(replies[6]["drained"], true);
    }

    #[tokio::test(start_paused = true)]
    async fn stuck_retirement_fails_after_the_drain_deadline() {
        let (output, mut pending) = mpsc::channel::<(Reply, oneshot::Sender<bool>)>(64);
        let reader = tokio::spawn(async move {
            let mut replies = Vec::new();
            while let Some((reply, ack)) = pending.recv().await {
                replies.push(serde_json::to_value(reply).unwrap());
                let _ = ack.send(true);
            }
            replies
        });
        let start = tokio::time::Instant::now();
        let result = drain_disconnect(
            &output,
            || true,
            std::future::pending::<persistence::Result<()>>,
        )
        .await;
        drop(output);
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("the drain deadline expired"));
        assert!(start.elapsed() >= DRAIN_DEADLINE);
        let replies = reader.await.unwrap();
        let last = replies.last().unwrap();
        assert_eq!(last["error"]["code"], "DRAIN_FAILED");
        assert!(last["error"]["message"]
            .as_str()
            .unwrap()
            .contains("the drain deadline expired"));
        assert_eq!(last["retryingDrain"], false);
    }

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
        Host::open_with_options(HostOptions::new(
            &dir.join("data"),
            &dir.join("workspace"),
            &dir.join("source.json"),
            &policy,
            &digest,
        ))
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
                move |value| send.send(json!(value)).is_ok(),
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
                    if !matches!(value, Reply::Ready(_)) {
                        if let Some(writing) = writing.take() {
                            let _ = writing.send(json!(value));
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
            move |value| send.send(json!(value)).is_ok(),
            async { interrupted.await.map_err(io::Error::other) },
            |command| {
                let started = started.take().unwrap();
                let command = execute(&host, command, &allowed);
                async move {
                    let (result, _) = command.await?;
                    let CommandResult::Start(result) = result else {
                        panic!("Expected Start")
                    };
                    started.send(result).unwrap();
                    std::future::pending().await
                }
            },
        );
        let (served, retained) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(serve, async {
                let result = reached.await.unwrap();
                interrupt.send(()).unwrap();
                result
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
        let (CommandResult::Start(retry), _) =
            execute(&reopened, serde_json::from_str(START).unwrap(), &allowed)
                .await
                .unwrap()
        else {
            panic!("Expected Start");
        };
        assert_eq!(retry.receipt, retained.receipt);
        assert_eq!(retry.source, retained.source);
        let inventory = reopened.runs_page(None).await.unwrap();
        assert_eq!(inventory.runs.len(), 1);
        assert_eq!(inventory.runs[0].request_id, "start-1");
        assert_eq!(inventory.runs[0].run.receipt, retained.receipt);
        let query = serde_json::from_value(json!({
            "systemStartId":retained.receipt.identity.system_start_id,
            "source":inventory.runs[0].run.source,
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
                move |value| send.send(json!(value)).is_ok(),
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
