//! Fixed failure categories only. Never retain a native error's free text,
//! details, auth callback, account identifiers or arbitrary error codes.
use crate::persistence::dto::EngineFailure;
use serde_json::Value;
use std::{
    fmt,
    io::{self, Write},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

enum Diagnostic {
    Line(String),
    Flush(oneshot::Sender<()>),
}

static STDERR: Mutex<Option<mpsc::Sender<Diagnostic>>> = Mutex::new(None);
static DROPPED: AtomicUsize = AtomicUsize::new(0);

fn start_writer() -> Option<mpsc::Sender<Diagnostic>> {
    let (sender, mut pending) = mpsc::channel(64);
    std::thread::Builder::new()
        .name("argentic-host-stderr".into())
        .spawn(move || {
            while let Some(entry) = pending.blocking_recv() {
                match entry {
                    Diagnostic::Line(message) => {
                        let _ = writeln!(io::stderr().lock(), "{message}");
                    }
                    Diagnostic::Flush(done) => {
                        let dropped = DROPPED.swap(0, Ordering::Relaxed);
                        let mut stderr = io::stderr().lock();
                        if dropped != 0 {
                            let _ = writeln!(
                                stderr,
                                r#"{{"kind":"argentic.diagnosticsDropped","count":{dropped}}}"#
                            );
                        }
                        let _ = stderr.flush();
                        let _ = done.send(());
                    }
                }
            }
        })
        .ok()
        .map(|_| sender)
}

/// The detached writer can block on stderr without holding up producers.
/// Producers never write to stderr themselves: they drop and count messages
/// when the queue is full or the writer thread cannot start (a later report
/// retries the start).
pub(crate) fn report(message: impl fmt::Display) {
    let mut writer = STDERR
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if writer.is_none() {
        *writer = start_writer();
    }
    let sent = writer.as_ref().is_some_and(|writer| {
        writer
            .try_send(Diagnostic::Line(message.to_string()))
            .is_ok()
    });
    if !sent {
        DROPPED.fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) async fn flush() {
    let writer = STDERR
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if let Some(writer) = writer {
        let (done, flushed) = oneshot::channel();
        let _ = tokio::time::timeout(Duration::from_millis(100), async {
            if writer.send(Diagnostic::Flush(done)).await.is_ok() {
                let _ = flushed.await;
            }
        })
        .await;
    }
}

/// Native call sites select these stages; no model, event or error pointer can
/// supply a stage. Several lines may describe the same propagated failure.
#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Stage {
    Executor,
    ExecutorStop,
    Session,
    Ask,
    BrokerAttach,
    BrokerAdmit,
    BrokerOwner,
    BrokerOpen,
    BrokerPump,
    BrokerWait,
    BrokerResolution,
    BrokerInspect,
    BrokerPolicy,
    BrokerDeliver,
    BrokerReply,
    WorkEvent,
    WorkSubmit,
    WorkCheck,
}

pub(crate) fn turn_error(error: &Value) -> &'static str {
    let info = &error["codexErrorInfo"];
    match info.as_str() {
        Some("sandboxError") => "CODEX_TURN_SANDBOX_ERROR",
        Some("unauthorized") => "CODEX_TURN_UNAUTHORIZED",
        Some("internalServerError") => "CODEX_TURN_INTERNAL_ERROR",
        Some("badRequest") => "CODEX_TURN_BAD_REQUEST",
        Some("contextWindowExceeded" | "sessionBudgetExceeded") => "CODEX_TURN_CONTEXT_LIMIT",
        Some("usageLimitExceeded" | "rateLimitExceeded") => "CODEX_TURN_USAGE_LIMIT",
        Some("modelNotFound") => "CODEX_TURN_MODEL_NOT_FOUND",
        Some("flexUnavailable" | "serverOverloaded" | "policyCapacityUnavailable") => {
            "CODEX_TURN_CAPACITY"
        }
        Some("cyberPolicy" | "misalignmentPolicyViolation" | "tooManyDenials") => {
            "CODEX_TURN_POLICY"
        }
        _ => match info
            .as_object()
            .filter(|object| object.len() == 1)
            .and_then(|object| object.keys().next())
            .map(String::as_str)
        {
            Some("httpConnectionFailed" | "responseStreamConnectionFailed") => {
                "CODEX_TURN_CONNECTION_FAILED"
            }
            Some("responseStreamDisconnected" | "responseTooManyFailedAttempts") => {
                "CODEX_TURN_STREAM_FAILED"
            }
            _ => "CODEX_TURN_FAILED",
        },
    }
}

fn engine_codes() -> &'static [(&'static str, &'static str)] {
    &[
        ("STORAGE", "ENGINE_STORAGE"),
        ("AUTHORITY", "ENGINE_AUTHORITY"),
        ("PERMISSION", "ENGINE_PERMISSION"),
        ("RUNTIME_UNAVAILABLE", "ENGINE_RUNTIME_UNAVAILABLE"),
        ("HOST_CAPABILITY", "ENGINE_HOST_CAPABILITY"),
        ("HARNESS_REFUSED", "ENGINE_HARNESS_REFUSED"),
        ("STALE_REFERENCE", "ENGINE_STALE_REFERENCE"),
        ("STALE_TICKET", "ENGINE_STALE_TICKET"),
        ("FLOW_BLOCKED", "ENGINE_FLOW_BLOCKED"),
        ("NOT_CLAIMABLE", "ENGINE_NOT_CLAIMABLE"),
        ("INPUT_LIMIT", "ENGINE_INPUT_LIMIT"),
        ("INPUT_CONSTRAINT", "ENGINE_INPUT_CONSTRAINT"),
        ("INTERRUPTED", "ENGINE_INTERRUPTED"),
        ("CANCELLED", "ENGINE_CANCELLED"),
        ("STOP_PENDING", "ENGINE_STOP_PENDING"),
        ("STOPPED", "ENGINE_STOPPED"),
        ("UNCERTAIN", "ENGINE_UNCERTAIN"),
        ("COMMIT_UNCERTAIN", "ENGINE_COMMIT_UNCERTAIN"),
        ("CAPTURE_CHANGED", "ENGINE_CAPTURE_CHANGED"),
        ("UNSUPPORTED", "ENGINE_UNSUPPORTED"),
        ("UNSUPPORTED_EDITION", "ENGINE_UNSUPPORTED_EDITION"),
        ("PARSE", "ENGINE_PARSE"),
        ("OPERAND", "ENGINE_OPERAND"),
        ("OUTPUT_INVALID", "ENGINE_OUTPUT_INVALID"),
        ("CALL_FAILED", "ENGINE_CALL_FAILED"),
        ("TIMEOUT", "ENGINE_TIMEOUT"),
        ("CONFLICT", "ENGINE_CONFLICT"),
        ("NOT_FOUND", "ENGINE_NOT_FOUND"),
        ("SOURCE_UNAVAILABLE", "ENGINE_SOURCE_UNAVAILABLE"),
        (
            "ROUTE_PREPARATION_FAILED",
            "ENGINE_ROUTE_PREPARATION_FAILED",
        ),
        (
            "PARTIAL_STOP_UNAVAILABLE",
            "ENGINE_PARTIAL_STOP_UNAVAILABLE",
        ),
        ("SHUTDOWN_PENDING", "ENGINE_SHUTDOWN_PENDING"),
        (
            "SHUTDOWN_ACTIVITY_CHANGED",
            "ENGINE_SHUTDOWN_ACTIVITY_CHANGED",
        ),
        (
            "UNSPECIFIED_SHARED_CANCELLATION",
            "ENGINE_UNSPECIFIED_SHARED_CANCELLATION",
        ),
    ]
}

fn native_codes() -> &'static [&'static str] {
    &[
        "ARGENTIC_PROVIDER",
        "ARGENTIC_PROVIDER_CONFIG",
        "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE",
        "ARGENTIC_SESSION_CONTEXT_CHANGED",
        "ARGENTIC_SESSION_HISTORY",
        "ARGENTIC_SESSION_KEY_UNAVAILABLE",
        "ARGENTIC_SESSION_PROVIDER_CHANGED",
        "ARGENTIC_WORK_FAILED",
        "REVIEW_DENIAL_LIMIT",
        "ARGENTIC_STOP_CLEANUP_UNCERTAIN",
        "WORK_RESOURCE_UNAVAILABLE",
        "WORK_MEMORY_LIMIT",
        "WORK_PID_LIMIT",
        "WORK_STAGING_LIMIT",
        "CODEX_OPT_IN_REQUIRED",
        "CODEX_NOT_INSTALLED",
        "CODEX_PLATFORM_UNQUALIFIED",
        "CODEX_VERSION_UNQUALIFIED",
        "CODEX_MODEL_UNQUALIFIED",
        "CODEX_LOGIN_REQUIRED",
        "CODEX_REQUEST_FAILED",
        "CODEX_RPC_SERVER_REQUEST_UNQUALIFIED",
        "CODEX_PROFILE_UNQUALIFIED",
        "CODEX_CONTEXT_UNQUALIFIED",
        "CODEX_SANDBOX_UNQUALIFIED",
        "CODEX_START_FAILED",
        "CODEX_ACCOUNT_UNQUALIFIED",
        "CODEX_PACKAGE_INCOMPLETE",
        "CODEX_AUTH_FAILED",
        "CODEX_AUTH_EXPIRED",
        "CODEX_AUTH_ACCOUNT_CHANGED",
        "CODEX_AUTH_REFRESH_REQUIRED",
        "CODEX_AUTH_TIMEOUT",
        "CODEX_AUTH_PROFILE_CONFLICT",
        "CODEX_AUTH_SOURCE_UNSUPPORTED",
        "CODEX_AUTH_SOURCE_UNAVAILABLE",
        "CODEX_AUTH_VERSION_UNQUALIFIED",
        "CODEX_TURN_FAILED",
        "CODEX_TURN_SANDBOX_ERROR",
        "CODEX_TURN_UNAUTHORIZED",
        "CODEX_TURN_INTERNAL_ERROR",
        "CODEX_TURN_BAD_REQUEST",
        "CODEX_TURN_CONTEXT_LIMIT",
        "CODEX_TURN_USAGE_LIMIT",
        "CODEX_TURN_MODEL_NOT_FOUND",
        "CODEX_TURN_CAPACITY",
        "CODEX_TURN_POLICY",
        "CODEX_TURN_CONNECTION_FAILED",
        "CODEX_TURN_STREAM_FAILED",
        "CODEX_TURN_INTERRUPTED",
        "CODEX_INTERRUPT_UNCONFIRMED",
        "CODEX_TURN_FAILED_AFTER_SCOPE_DECLINE",
        "CODEX_APPROVAL_METHOD_UNQUALIFIED",
        "NATIVE_UNCERTAIN",
        "HARNESS_CAPABILITY",
        "HARNESS_CREDENTIAL_REQUIRED",
        "HARNESS_NOT_INSTALLED",
        "HARNESS_REFUSED",
        "CLI_HARNESS_FAILED",
        "MCP_APPROVAL_UNAVAILABLE",
        "MCP_BRIDGE_UNAVAILABLE",
        "MCP_ENDPOINT_REFUSED",
        "MCP_ENDPOINT_UNAVAILABLE",
        "MCP_ENDPOINT_UNSUPPORTED",
        "MCP_SECRET_HEADER",
        "MCP_SECRET_RESERVED",
        "MCP_SECRETS_UNAVAILABLE",
        "MCP_STDIO_UNAVAILABLE",
        "MCP_TERMINATION_UNCERTAIN",
        "MCP_TOOL_LIST",
        "CONTENT_SOURCE_UNSUPPORTED",
        "CONTENT_UNAVAILABLE",
        "CONTENT_ENCODING",
        "CONTENT_FORMAT",
        "CONTENT_JSON",
        "CONTENT_ORIGIN",
        "CONTENT_TERMINATION_UNCERTAIN",
        "CONTENT_URI",
        "CONTENT_SCHEME",
        "INVALID_SKILL",
        "INVALID_SOURCE",
    ]
}

/// Only a value from this closed list enters the diagnostic. The existing work
/// protocol keeps its own closed AGENT_FAILED terminal code unchanged.
pub(crate) fn fixed_code(error: &EngineFailure) -> &'static str {
    if error.code == "CORRELATION" {
        return if error.pointer == "approvalMethod" {
            "CODEX_APPROVAL_METHOD_UNQUALIFIED"
        } else {
            "AGENT_CORRELATION"
        };
    }
    if let Some((_, code)) = engine_codes()
        .iter()
        .find(|(source, _)| *source == error.code)
    {
        return code;
    }
    native_codes()
        .iter()
        .copied()
        .find(|code| *code == error.code)
        .unwrap_or("UNCLASSIFIED_FAILURE")
}

/// Read from the same closed vocabulary, never from an arbitrary stored string.
pub(crate) fn retained_code(value: &str) -> Option<&'static str> {
    native_codes()
        .iter()
        .copied()
        .chain(engine_codes().iter().map(|(_, code)| *code))
        .chain([
            "CODEX_APPROVAL_METHOD_UNQUALIFIED",
            "AGENT_CORRELATION",
            "UNCLASSIFIED_FAILURE",
        ])
        .find(|code| *code == value)
}

/// Best-effort observation after the work controller has handled the failure.
/// A storage problem cannot change the outcome or hold a physical join open.
pub(crate) async fn record_executor_failure(
    pool: &sqlx::SqlitePool,
    attempt: &crate::engine::flow::FlowWorkAttempt030,
    error: &EngineFailure,
) {
    let write = sqlx::query(
        "INSERT INTO engine_executor_failures (system_id,invocation_id,activation_id,code)
         SELECT system_id,invocation_id,activation_id,? FROM engine_flow030_work_admissions
         WHERE system_id=? AND invocation_id=? AND activation_id=?
           AND start_effect_id=? AND owner_epoch=? AND generation=?",
    )
    .bind(fixed_code(error))
    .bind(&attempt.identity().system_start_id)
    .bind(&attempt.identity().flow_invocation_id)
    .bind(&attempt.work().activation_id)
    .bind(attempt.start_effect_id())
    .bind(&attempt.owner().owner_epoch)
    .bind(attempt.generation())
    .execute(pool);
    let _ = tokio::time::timeout(Duration::from_millis(100), write).await;
}

pub(crate) fn entry(
    attempt: &crate::engine::flow::FlowWorkAttempt030,
    error: &EngineFailure,
) -> Value {
    entry_at(attempt, Stage::Executor, error)
}

pub(crate) fn entry_at(
    attempt: &crate::engine::flow::FlowWorkAttempt030,
    stage: Stage,
    error: &EngineFailure,
) -> Value {
    serde_json::json!({"kind":"argentic.nativeAgentFailure","code":fixed_code(error),
        "stage":stage,
        "identity":attempt.identity(),"activationId":attempt.work().activation_id,
        "startEffectId":attempt.start_effect_id(),"generation":attempt.generation()})
}

/// Report at an actual fallible boundary, then propagate the original result.
/// Diagnostic IO cannot change admission, failure handling or physical cleanup.
pub(crate) fn at<T>(
    attempt: &crate::engine::flow::FlowWorkAttempt030,
    stage: Stage,
    result: crate::persistence::Result<T>,
) -> crate::persistence::Result<T> {
    if let Err(error) = &result {
        report(entry_at(attempt, stage, error));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn diagnostic_returns_with_full_stderr() {
        use std::{
            io::{ErrorKind, Write},
            os::{fd::OwnedFd, unix::net::UnixStream},
            process::{Command, Stdio},
            time::{Duration, Instant},
        };

        const CHILD: &str = "ARGENTIC_TEST_FULL_STDERR_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let attempt =
                crate::engine::flow::FlowWorkAttempt030::registry_fixture030("diagnostic");
            let error = crate::persistence::failure("CODEX_START_FAILED", "engine", "");
            for _ in 0..128 {
                assert_eq!(
                    at::<()>(&attempt, Stage::Session, Err(error.clone())).unwrap_err(),
                    error
                );
            }
            assert!(DROPPED.load(Ordering::Relaxed) > 0);
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap()
                .block_on(flush());
            println!("diagnostic returned");
            return;
        }

        // Keep a reader open without consuming anything. The socket must be
        // full before the child inherits it as blocking stderr.
        let (_reader, mut writer) = UnixStream::pair().unwrap();
        writer.set_nonblocking(true).unwrap();
        loop {
            match writer.write(&[0; 8192]) {
                Ok(n) if n > 0 => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                other => panic!("unexpected fill result: {other:?}"),
            }
        }
        writer.set_nonblocking(false).unwrap();
        let (_, module) = module_path!().split_once("::").unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(format!("{module}::diagnostic_returns_with_full_stderr"))
            .arg("--nocapture")
            .env(CHILD, "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::from(OwnedFd::from(writer)))
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= deadline {
                let _ = child.kill();
                child.wait().unwrap();
                panic!("diagnostic blocked on full stderr");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains("diagnostic returned"));
    }

    #[test]
    fn diagnostic_boundaries_preserve_the_error_and_reject_private_fields() {
        let attempt = crate::engine::flow::FlowWorkAttempt030::registry_fixture030("diagnostic");
        for (stage, name) in [
            (Stage::Executor, "executor"),
            (Stage::ExecutorStop, "executorStop"),
            (Stage::Session, "session"),
            (Stage::Ask, "ask"),
            (Stage::BrokerAttach, "brokerAttach"),
            (Stage::BrokerAdmit, "brokerAdmit"),
            (Stage::BrokerOwner, "brokerOwner"),
            (Stage::BrokerOpen, "brokerOpen"),
            (Stage::BrokerPump, "brokerPump"),
            (Stage::BrokerWait, "brokerWait"),
            (Stage::BrokerResolution, "brokerResolution"),
            (Stage::BrokerInspect, "brokerInspect"),
            (Stage::BrokerPolicy, "brokerPolicy"),
            (Stage::BrokerDeliver, "brokerDeliver"),
            (Stage::BrokerReply, "brokerReply"),
            (Stage::WorkEvent, "workEvent"),
            (Stage::WorkSubmit, "workSubmit"),
            (Stage::WorkCheck, "workCheck"),
        ] {
            let mut error =
                crate::persistence::failure("STORAGE", "SYNTHETIC_PRIVATE", "SYNTHETIC_PRIVATE");
            error.work = Some(attempt.work().clone());
            let entry = entry_at(&attempt, stage, &error);
            assert_eq!(entry["stage"], name);
            assert_eq!(entry["code"], "ENGINE_STORAGE");
            assert_eq!(entry.as_object().unwrap().len(), 7);
            assert!(!entry.to_string().contains("SYNTHETIC_PRIVATE"));
            assert_eq!(
                at::<()>(&attempt, stage, Err(error.clone())).unwrap_err(),
                error
            );
            assert_eq!(at(&attempt, stage, Ok(42)).unwrap(), 42);
        }
        for code in [
            "SYNTHETIC_PRIVATE",
            "CODEX_SYNTHETIC_PRIVATE",
            "ARGENTIC_SESSION_SYNTHETIC_PRIVATE",
            "STORAGE\nSYNTHETIC_PRIVATE",
        ] {
            assert_eq!(
                fixed_code(&crate::persistence::failure(code, "", "")),
                "UNCLASSIFIED_FAILURE"
            );
            assert_eq!(retained_code(code), None);
        }
        for code in native_codes()
            .iter()
            .copied()
            .chain(engine_codes().iter().map(|(_, code)| *code))
        {
            assert!(code.len() <= 96);
            assert_eq!(retained_code(code), Some(code));
        }
    }
    #[test]
    fn diagnostic_engine_conversions_do_not_collapse_to_agent_failed() {
        let storage: EngineFailure = sqlx::Error::RowNotFound.into();
        assert_eq!(fixed_code(&storage), "ENGINE_STORAGE");
        let malformed: EngineFailure = serde_json::from_str::<Value>("SYNTHETIC_PRIVATE")
            .unwrap_err()
            .into();
        assert_eq!(fixed_code(&malformed), "AGENT_CORRELATION");
        assert!(!serde_json::to_string(&malformed)
            .unwrap()
            .contains("SYNTHETIC_PRIVATE"));
        for code in [
            "ARGENTIC_SESSION_CHECKPOINT_UNAVAILABLE",
            "ARGENTIC_SESSION_CONTEXT_CHANGED",
            "ARGENTIC_SESSION_HISTORY",
            "ARGENTIC_SESSION_KEY_UNAVAILABLE",
            "ARGENTIC_SESSION_PROVIDER_CHANGED",
        ] {
            let error = crate::persistence::failure(code, "SYNTHETIC_PRIVATE", "SYNTHETIC_PRIVATE");
            assert_eq!(fixed_code(&error), code);
        }
        for (code, expected) in [
            ("RUNTIME_UNAVAILABLE", "ENGINE_RUNTIME_UNAVAILABLE"),
            ("AUTHORITY", "ENGINE_AUTHORITY"),
            ("PERMISSION", "ENGINE_PERMISSION"),
            ("INPUT_LIMIT", "ENGINE_INPUT_LIMIT"),
            ("UNCERTAIN", "ENGINE_UNCERTAIN"),
            ("STOP_PENDING", "ENGINE_STOP_PENDING"),
            ("CONTENT_SCHEME", "CONTENT_SCHEME"),
        ] {
            let error = crate::persistence::failure(code, "SYNTHETIC_PRIVATE", "SYNTHETIC_PRIVATE");
            assert_eq!(fixed_code(&error), expected, "{code}");
        }
    }
    #[test]
    fn diagnostic_never_exports_arbitrary_native_fields() {
        let error = crate::persistence::failure(
            "SYNTHETIC_NATIVE_SECRET",
            "SYNTHETIC_NATIVE_SECRET",
            "SYNTHETIC_NATIVE_SECRET",
        );
        assert_eq!(fixed_code(&error), "UNCLASSIFIED_FAILURE");
        assert_eq!(
            turn_error(
                &serde_json::json!({"codexErrorInfo":{"SYNTHETIC_NATIVE_SECRET":{}},"message":"SYNTHETIC_NATIVE_SECRET"})
            ),
            "CODEX_TURN_FAILED"
        );
    }
}
