use super::{
    ActivationSession, ArgenticResponse, ArgenticSessionCheckpoint, ChangeCursor, ChangePage,
    DeliveryLookup, HostCapacity, InboxContinuation, InboxPage, ReplayReport, RunInventoryEntry,
    RunInventoryPage, RunRecord, SessionCapabilities, UsageContinuation, UsageReport,
};
use crate::{
    api::{
        DeliveryReceipt030, DeliveryRequest030, EngineEntry, EngineSourceRevision, HumanSubmission,
        HumanSubmissionReceipt, OperatorRequest, PreflightReport, RuntimeProjectionContinuation030,
        RuntimeProjectionPage030, RuntimeProjectionQuery030, StopResolution,
    },
    persistence::{
        dto::EngineFailure,
        flow030::FlowReceipt030,
        public::PublicStopState,
        public030::{HumanContinuation030, HumanPage030, HumanScope030},
        start030::StartReceipt030,
    },
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// One command sent to the host on stdin.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "op",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum Command {
    /// Compile and qualify a source without starting work.
    Preflight {
        /// Entry delivery, when the flow has an entry.
        entry: Option<EngineEntry>,
    },
    /// Admit a run under a caller-supplied request ID.
    Start {
        /// Caller-supplied idempotency key.
        #[serde(rename = "requestId")]
        request_id: String,
        /// Entry delivery, when the flow has an entry.
        entry: Option<EngineEntry>,
    },
    /// Admit a new run with a retained continuous Argentic conversation.
    StartFromCheckpoint {
        /// Idempotency key for the new run.
        #[serde(rename = "requestId")]
        request_id: String,
        /// New entry delivery, when the flow has an entry.
        entry: Option<EngineEntry>,
        /// Last accepted activation of the previous continuous instance.
        checkpoint: ArgenticSessionCheckpoint,
    },
    /// List retained Starts.
    Runs {
        /// Page query. Omit it for an unpaged inventory.
        page: Option<RunPageQuery>,
    },
    /// Read the inventory page containing only the exact Start request, if present.
    LookupRun {
        /// Idempotency key supplied at Start.
        #[serde(rename = "requestId")]
        request_id: String,
    },
    /// List this host's runs that require shutdown consent.
    ActiveRuns {},
    /// Read pending human decisions across all runs without their content.
    Inbox {
        /// Previous page's nextPage. Start over on CONFLICT.
        continuation: Option<InboxContinuation>,
    },
    /// Read a page of a retained run projection.
    Inspect {
        /// Captured run identity.
        query: RuntimeProjectionQuery030,
        /// Cursor received from the previous page.
        continuation: Option<RuntimeProjectionContinuation030>,
    },
    /// Replay one run in a read-only snapshot and compare retained evidence.
    Verify {
        /// Captured run identity.
        query: RuntimeProjectionQuery030,
    },
    /// Read the initial snapshot or a page of committed changes.
    Changes {
        /// Captured run identity.
        query: RuntimeProjectionQuery030,
        /// Last applied cursor. Omit for an initial snapshot.
        after: Option<ChangeCursor>,
    },
    /// Wait for one page of committed changes. Repeat with its cursor to follow.
    Subscribe {
        /// Captured run identity.
        query: RuntimeProjectionQuery030,
        /// Last applied cursor. Omit for an immediate snapshot.
        after: Option<ChangeCursor>,
        /// Idle timeout in milliseconds. Defaults to 25000 and accepts 0 to 30000.
        #[serde(rename = "waitMs")]
        #[schemars(range(max = 30000))]
        wait_ms: Option<u64>,
    },
    /// Read usage and per-counter coverage from a single snapshot.
    Usage {
        /// Captured run identity.
        query: RuntimeProjectionQuery030,
        /// Previous usage page's nextPage. Start over on CONFLICT.
        #[serde(skip_serializing_if = "Option::is_none")]
        continuation: Option<UsageContinuation>,
    },
    /// Sample host admission slots, agent demand and occupancy.
    Capacity {},
    /// List adapter capabilities and the allowed harnesses for this host.
    Capabilities {},
    /// Inspect the local session for an agent activation.
    Session {
        /// Run identifier returned by Start.
        #[serde(rename = "systemStartId")]
        system_start_id: String,
        /// Activation identifier from the run projection.
        #[serde(rename = "activationId")]
        activation_id: String,
    },
    /// Read the accepted turn of a successful agent activation.
    Response {
        /// Run identifier returned by Start.
        #[serde(rename = "systemStartId")]
        system_start_id: String,
        /// Activation identifier from the run projection.
        #[serde(rename = "activationId")]
        activation_id: String,
    },
    /// Read a page of attested human requests.
    Humans {
        /// Run and source identity.
        scope: HumanScope030,
        /// Cursor received from the previous page.
        continuation: Option<HumanContinuation030>,
    },
    /// Submit an answer from a person.
    Answer {
        /// Correlated input for this operation.
        input: HumanSubmission,
    },
    /// Apply an operator hold, resume, pause or unpause.
    ControlRun {
        /// Correlated input for this operation.
        input: OperatorRequest,
    },
    /// Deliver a message to an eligible agent.
    Deliver {
        /// Correlated input for this operation.
        input: DeliveryRequest030,
    },
    /// Find a delivery receipt and observe its progress without sending.
    LookupDelivery {
        /// Retained run and source, optionally pinned to a snapshot.
        query: RuntimeProjectionQuery030,
        /// Original key supplied to deliver in this run.
        #[serde(rename = "deliveryId")]
        delivery_id: String,
    },
    /// Request retirement of a run.
    Stop {
        /// Run identifier returned by Start.
        #[serde(rename = "systemStartId")]
        system_start_id: String,
        /// Caller-supplied idempotency key.
        #[serde(rename = "requestId")]
        request_id: String,
    },
    /// Record an operator attestation for a previous host's unresolved Stop.
    ResolveStop {
        /// Run, original Stop request, and the operator's attestation.
        input: StopResolution,
    },
    /// Retire the approved runs and leave inspection available.
    Shutdown {
        /// Run identities the caller consents to stop.
        approved: Vec<String>,
    },
    /// Retire the approved runs and close the host.
    Quit {
        /// Run identities the caller consents to stop.
        approved: Vec<String>,
    },
}
impl Command {
    /// Describe the command if the host loses its ability to report a definite outcome.
    pub fn interrupted(&self) -> Reply {
        let (op, system_start_id, request_id, delivery_id) = match self {
            Self::Preflight { .. } => (Operation::Preflight, None, None, None),
            Self::Start { request_id, .. } => (Operation::Start, None, Some(request_id), None),
            Self::StartFromCheckpoint { request_id, .. } => {
                (Operation::StartFromCheckpoint, None, Some(request_id), None)
            }
            Self::Runs { .. } => (Operation::Runs, None, None, None),
            Self::LookupRun { request_id } => (Operation::LookupRun, None, Some(request_id), None),
            Self::ActiveRuns {} => (Operation::ActiveRuns, None, None, None),
            Self::Inbox { .. } => (Operation::Inbox, None, None, None),
            Self::Inspect { query, .. } => {
                (Operation::Inspect, Some(&query.system_start_id), None, None)
            }
            Self::Changes { query, .. } => {
                (Operation::Changes, Some(&query.system_start_id), None, None)
            }
            Self::Subscribe { query, .. } => (
                Operation::Subscribe,
                Some(&query.system_start_id),
                None,
                None,
            ),
            Self::Usage { query, .. } => {
                (Operation::Usage, Some(&query.system_start_id), None, None)
            }
            Self::Verify { query } => (Operation::Verify, Some(&query.system_start_id), None, None),
            Self::Capacity {} => (Operation::Capacity, None, None, None),
            Self::Capabilities {} => (Operation::Capabilities, None, None, None),
            Self::Session {
                system_start_id, ..
            } => (Operation::Session, Some(system_start_id), None, None),
            Self::Response {
                system_start_id, ..
            } => (Operation::Response, Some(system_start_id), None, None),
            Self::Humans { scope, .. } => {
                (Operation::Humans, Some(&scope.system_start_id), None, None)
            }
            Self::Answer { input } => (
                Operation::Answer,
                Some(&input.scope.system_start_id),
                Some(&input.request_id),
                None,
            ),
            Self::ControlRun { input } => (
                Operation::ControlRun,
                Some(&input.scope.system_start_id),
                Some(&input.request_id),
                None,
            ),
            Self::Deliver { input } => (
                Operation::Deliver,
                Some(&input.scope.system_start_id),
                None,
                Some(&input.delivery_id),
            ),
            Self::LookupDelivery { query, delivery_id } => (
                Operation::LookupDelivery,
                Some(&query.system_start_id),
                None,
                Some(delivery_id),
            ),
            Self::Stop {
                system_start_id,
                request_id,
            } => (
                Operation::Stop,
                Some(system_start_id),
                Some(request_id),
                None,
            ),
            Self::ResolveStop { input } => (
                Operation::ResolveStop,
                Some(&input.system_start_id),
                Some(&input.stop_request_id),
                None,
            ),
            Self::Shutdown { .. } => (Operation::Shutdown, None, None, None),
            Self::Quit { .. } => (Operation::Quit, None, None, None),
        };
        Reply::Interrupted {
            interrupted: Interrupted {
                op,
                outcome: InterruptedOutcome::Uncertain,
                system_start_id: system_start_id.cloned(),
                request_id: request_id.cloned(),
                delivery_id: delivery_id.cloned(),
            },
        }
    }
}

/// Command name reported with an uncertain outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum Operation {
    /// Compile and qualify a source without starting work.
    Preflight,
    /// Admit a run under a caller-supplied request ID.
    Start,
    /// Admit a new run with a retained continuous Argentic conversation.
    StartFromCheckpoint,
    /// List retained Starts.
    Runs,
    /// Look up the retained Start for one request.
    LookupRun,
    /// List the runs requiring shutdown consent.
    ActiveRuns,
    /// Read pending decisions across runs.
    Inbox,
    /// Read a page of a retained run projection.
    Inspect,
    /// Compare the retained journals for a run.
    Verify,
    /// Read committed changes or a consistent initial snapshot.
    Changes,
    /// Wait for changes or a heartbeat.
    Subscribe,
    /// Read the retained usage report.
    Usage,
    /// Read host capacity and agent demand.
    Capacity,
    /// List adapter capabilities.
    Capabilities,
    /// Inspect an activation session.
    Session,
    /// Read the accepted turn of a successful agent activation.
    Response,
    /// Read a page of attested human requests.
    Humans,
    /// Submit an answer from a person.
    Answer,
    /// Apply an operator hold, resume, pause or unpause.
    ControlRun,
    /// Deliver a message to an eligible agent.
    Deliver,
    /// Read a delivery receipt and its current status.
    LookupDelivery,
    /// Request retirement of a run.
    Stop,
    /// Resolve a previous host's unresolved Stop by operator attestation.
    ResolveStop,
    /// Retire the approved runs and leave inspection available.
    Shutdown,
    /// Retire the approved runs and close the host.
    Quit,
}

/// Cursor for the paged inventory command.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunPageQuery {
    /// Start request ID after which the next page begins.
    pub after_request_id: Option<String>,
}

/// The initial record from an open host.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Ready {
    /// Readiness flag, always true when emitted.
    #[schemars(schema_with = "true_schema")]
    pub ready: bool,
    /// Inspection is available, but new Starts are permanently closed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shutdown_started: bool,
    /// Number of retained Stops needing operator attention, across all pages.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub quarantined_stops: u32,
    /// Inconsistent Start records withheld from the first inventory page.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub unavailable_runs: u32,
    /// Currently available source.
    pub source: EngineSourceRevision,
    /// First page of previously retained Starts.
    pub runs: Vec<RunInventoryEntry>,
    /// Exclusive cursor for more Starts, omitted on the last page.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runs_next_page: Option<String>,
}

/// The portion of the Start receipt and capture disclosed to the operator.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StartResult {
    /// Durable Start receipt.
    pub receipt: StartReceipt030,
    /// Authenticated source identity.
    pub source: EngineSourceRevision,
}

/// Current activity under this host's ownership, including approvals and waits.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActiveRunsResult {
    /// Run identities requiring consent, sorted by system Start ID.
    pub system_start_ids: Vec<String>,
}

/// Adapter declarations. Only opted-in harnesses can be used, subject to preflight.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CapabilitiesResult {
    /// Registered session adapters, without querying any external providers.
    pub harnesses: std::collections::BTreeMap<String, SessionCapabilities>,
    /// Explicit operator opt-ins for preflight, Start and optional recovery.
    pub allowed_harnesses: std::collections::BTreeSet<String>,
}

/// The accepted turn of a successful agent activation.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResponseResult {
    /// Accepted turn, or null while the activation is unfinished, failed or cancelled.
    pub response: Option<ArgenticResponse>,
}

/// Notification that retirement finished.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Drained {
    /// Retirement flag, always true when emitted.
    #[schemars(schema_with = "true_schema")]
    pub drained: bool,
}

pub(super) fn is_zero(value: &u32) -> bool {
    *value == 0
}

fn true_schema(_: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
    schemars::schema::SchemaObject {
        const_value: Some(true.into()),
        ..Default::default()
    }
    .into()
}

/// Structured data the host can report for an interrupted command.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Interrupted {
    /// Operation in flight when the host was interrupted.
    pub op: Operation,
    /// Whether the command may have committed.
    pub outcome: InterruptedOutcome,
    /// Run identity when present on the command.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_start_id: Option<String>,
    /// Request identity when present on the command.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// Delivery identity when present on the command.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery_id: Option<String>,
}

fn interrupt_correlation_schema() -> Vec<schemars::schema::Schema> {
    use schemars::schema::{InstanceType, Schema, SchemaObject};
    use Operation::*;

    let fields = ["systemStartId", "requestId", "deliveryId"];
    let cases: [(&[Operation], &[&str]); 5] = [
        (
            &[
                Preflight,
                Runs,
                ActiveRuns,
                Inbox,
                Capacity,
                Capabilities,
                Shutdown,
                Quit,
            ],
            &[],
        ),
        (&[Start, StartFromCheckpoint, LookupRun], &["requestId"]),
        (
            &[
                Inspect, Verify, Changes, Subscribe, Usage, Session, Response, Humans,
            ],
            &["systemStartId"],
        ),
        (
            &[Answer, ControlRun, Stop, ResolveStop],
            &["systemStartId", "requestId"],
        ),
        (&[Deliver, LookupDelivery], &["systemStartId", "deliveryId"]),
    ];
    cases
        .into_iter()
        .map(|(operations, expected)| {
            let mut variant = SchemaObject::default();
            let object = variant.object();
            object.properties.insert(
                "op".into(),
                SchemaObject {
                    enum_values: Some(
                        operations
                            .iter()
                            .map(|op| serde_json::to_value(op).unwrap())
                            .collect(),
                    ),
                    ..Default::default()
                }
                .into(),
            );
            for field in fields {
                let schema = if expected.contains(&field) {
                    object.required.insert(field.into());
                    SchemaObject {
                        instance_type: Some(InstanceType::String.into()),
                        ..Default::default()
                    }
                    .into()
                } else {
                    Schema::Bool(false)
                };
                object.properties.insert(field.into(), schema);
            }
            variant.into()
        })
        .collect()
}

/// Outcome reported when the host was interrupted before a reply was ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum InterruptedOutcome {
    /// The caller must reconcile the original request before retrying.
    Uncertain,
}

/// Failure to read or decode stdio input, or to listen for shutdown signals.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProtocolError {
    /// Stable protocol failure code.
    pub code: ProtocolErrorCode,
    /// Human-readable failure message.
    pub message: String,
}

/// Error codes issued by the stdio loop itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ProtocolErrorCode {
    /// A line was not a supported command.
    InvalidCommand,
    /// A line exceeded the input byte limit.
    InputLimit,
    /// Reading stdin failed.
    InputError,
    /// Listening for shutdown signals failed.
    SignalListenerFailed,
}

/// Failure reported on stdout.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum ReplyError {
    /// Native failure, including correlation and optional source location.
    Engine(EngineFailure),
    /// Stdio loop failure.
    Protocol(ProtocolError),
}

/// Successful result in a command response. The input command selects the result type.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum CommandResult {
    /// Preflight report.
    Preflight(Box<PreflightReport>),
    /// Retained Start.
    Start(StartResult),
    /// Complete run inventory for an unpaged request.
    Runs(Vec<RunRecord>),
    /// Run inventory page.
    RunsPage(RunInventoryPage),
    /// Active run IDs observed when preparing to retire this host.
    ActiveRuns(ActiveRunsResult),
    /// Pending decision metadata across runs.
    Inbox(InboxPage),
    /// Retained runtime state.
    Inspect(RuntimeProjectionPage030),
    /// Full replay comparison for the selected run.
    Verify(Box<ReplayReport>),
    /// First pages of a snapshot, committed changes or an idle heartbeat.
    Changes(Box<ChangePage>),
    /// Measurements and coverage by agent, harness and model.
    Usage(Box<UsageReport>),
    /// Capacity sampled at command execution.
    Capacity(Box<HostCapacity>),
    /// Static session profiles and operator opt-ins.
    Capabilities(CapabilitiesResult),
    /// Activation and its assigned session.
    Session(Box<ActivationSession>),
    /// Accepted turn of a successful agent activation.
    Response(ResponseResult),
    /// Attested human requests.
    Humans(HumanPage030),
    /// Durable answer receipt.
    Answer(HumanSubmissionReceipt),
    /// Durable operator transition receipt.
    ControlRun(FlowReceipt030),
    /// Durable delivery receipt.
    Deliver(DeliveryReceipt030),
    /// One delivery in a committed run snapshot.
    LookupDelivery(Box<DeliveryLookup>),
    /// Stop state.
    Stop(PublicStopState),
    /// Durable operator attestation.
    ResolveStop(StopResolution),
    /// Successful shutdown or quit.
    Drained(Drained),
}

/// One line emitted by the host. A command receives at most one result or
/// interrupted record. Readiness and disconnect notices are independent of commands.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum Reply {
    /// The host has opened its retained storage and can accept commands.
    Ready(Ready),
    /// A command completed.
    Result {
        /// Command-specific output.
        result: Box<CommandResult>,
    },
    /// A command outcome is uncertain.
    Interrupted {
        /// Identity of the in-flight command.
        interrupted: Interrupted,
    },
    /// A command failed, or the host encountered an I/O or drain error.
    Error {
        /// Diagnostic details.
        error: ReplyError,
        /// Whether the host has stopped admitting work, when reported.
        #[serde(rename = "shutdownStarted", skip_serializing_if = "Option::is_none")]
        shutdown_started: Option<bool>,
        /// True when the host will retry drainage after a failure.
        #[serde(rename = "retryingDrain", skip_serializing_if = "Option::is_none")]
        retrying_drain: Option<bool>,
    },
    /// Disconnect retirement and storage closure completed.
    Drained(Drained),
}

impl Reply {
    /// Encode the compact, sorted JSON bytes used on stdout, before the newline.
    pub fn to_line(&self) -> serde_json::Result<String> {
        let mut value = serde_json::to_value(self)?;
        value.sort_all_objects();
        serde_json::to_string(&value)
    }
}

/// Generate the schema for both directions of the JSON-lines protocol.
/// A single line validates against the root. Commands and interruption records
/// carry an operation name. Clients match successful result shapes to the
/// outstanding command.
pub fn schema() -> schemars::schema::RootSchema {
    #[derive(JsonSchema)]
    #[serde(untagged)]
    #[allow(dead_code)]
    enum HostLine {
        Command(Command),
        Reply(Reply),
    }
    let mut schema = schemars::schema_for!(HostLine);
    // Closed result objects have distinct shapes. Require exactly one match.
    let schemars::schema::Schema::Object(result) = schema
        .definitions
        .get_mut("CommandResult")
        .expect("result schema")
    else {
        unreachable!("CommandResult is an enum schema");
    };
    let choices = result.subschemas();
    choices.one_of = choices.any_of.take();
    let schemars::schema::Schema::Object(interrupted) = schema
        .definitions
        .get_mut("Interrupted")
        .expect("interrupted schema")
    else {
        unreachable!("Interrupted is an object schema");
    };
    interrupted.subschemas().one_of = Some(interrupt_correlation_schema());
    schema
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn schema_matches_protocol_dtos() {
        let expected = include_str!("../../schema/argentic-host.schema.json").replace("\r\n", "\n");
        let actual = serde_json::to_string_pretty(&schema()).unwrap();
        assert_eq!(format!("{actual}\n"), expected);
    }

    #[test]
    fn wire_commands_and_replies_match_the_schema() {
        let schema = serde_json::to_value(schema()).unwrap();
        let for_type = |name| json!({"$schema":schema["$schema"], "$ref":name, "definitions":schema["definitions"]});
        let request = jsonschema::validator_for(&for_type("#/definitions/Command")).unwrap();
        let reply = jsonschema::validator_for(&for_type("#/definitions/Reply")).unwrap();
        for line in include_str!("../../tests/fixtures/host-commands.jsonl").lines() {
            let raw: Value = serde_json::from_str(line).unwrap();
            request
                .validate(&raw)
                .unwrap_or_else(|e| panic!("{e}: {line}"));
            let command: Command = serde_json::from_str(line).unwrap();
            let interrupted = serde_json::to_value(command.interrupted()).unwrap();
            reply.validate(&interrupted).unwrap();
            let encoded = serde_json::to_value(command).unwrap();
            // The input protocol permits omission of optional fields.
            for (key, value) in raw.as_object().unwrap() {
                assert_eq!(&encoded[key], value, "{line}");
            }
        }
        let replies = [
            include_str!("../../tests/fixtures/host-replies.jsonl"),
            include_str!("../../tests/fixtures/host-stdio-030.jsonl"),
            include_str!("../../tests/fixtures/host-stdio-040.jsonl"),
            include_str!("../../tests/fixtures/host-stdio-050.jsonl"),
            include_str!("../../tests/fixtures/host-stdio-070.jsonl"),
        ];
        for line in replies.into_iter().flat_map(str::lines) {
            let raw: Value = serde_json::from_str(line).unwrap();
            reply
                .validate(&raw)
                .unwrap_or_else(|e| panic!("{e}: {line}"));
            let message: Reply = serde_json::from_str(line).unwrap();
            assert_eq!(message.to_line().unwrap(), line);
            if raw["result"].get("static").is_some() {
                let mut invalid = raw;
                invalid["result"]["extra"] = json!(true);
                assert!(!reply.is_valid(&invalid));
            }
        }

        for invalid in [
            json!({"result":{"receipt":"answer-1","extra":true}}),
            json!({"result":{"receipt":"answer-1","runs":[]}}),
            json!({"result":{"runs":[],"nextPage":null,"extra":true}}),
            json!({"result":{"requests":[],"nextPage":null,"answer":"private"}}),
            json!({"result":{"systemStartIds":["run-1"],"extra":true}}),
            json!({"interrupted":{"op":"activeRuns","outcome":"uncertain","systemStartId":"sys"}}),
            json!({"interrupted":{"op":"inbox","outcome":"uncertain","systemStartId":"sys"}}),
            json!({"interrupted":{"op":"lookupRun","outcome":"uncertain"}}),
            json!({"result":{"kind":"confirmed","requestId":"stop-1","extra":true}}),
            json!({"result":{"drained":false}}),
            json!({"result":{"response":{"text":"done","finishedBy":"other","results":{}}}}),
            json!({"result":{"response":{"text":"done","finishedBy":"submit","results":{"n":1}}}}),
            json!({"result":{"response":null,"text":"done"}}),
            json!({"interrupted":{"op":"capacity","outcome":"uncertain","systemStartId":"sys"}}),
            json!({"interrupted":{"op":"usage","outcome":"uncertain"}}),
            json!({"interrupted":{"op":"response","outcome":"uncertain"}}),
            json!({"interrupted":{"op":"subscribe","outcome":"uncertain"}}),
            json!({"interrupted":{"op":"changes","outcome":"uncertain","systemStartId":"sys","deliveryId":"d"}}),
            json!({"interrupted":{"op":"start","outcome":"uncertain"}}),
            json!({"interrupted":{"op":"startFromCheckpoint","outcome":"uncertain","systemStartId":"old","requestId":"new"}}),
            json!({"interrupted":{"op":"verify","outcome":"uncertain"}}),
            json!({"interrupted":{"op":"start","outcome":"uncertain","requestId":"r","deliveryId":"d"}}),
            json!({"interrupted":{"op":"deliver","outcome":"uncertain","systemStartId":"run","deliveryId":null}}),
            json!({"interrupted":{"op":"lookupDelivery","outcome":"uncertain","systemStartId":"run"}}),
        ] {
            assert!(!reply.is_valid(&invalid), "{invalid}");
        }
    }

    #[test]
    fn interruption_echoes_request_and_delivery_ids() {
        let replies = include_str!("../../tests/fixtures/host-replies.jsonl");
        let commands = include_str!("../../tests/fixtures/host-commands.jsonl");
        for op in ["start", "deliver", "lookupDelivery"] {
            let line = commands
                .lines()
                .find(|line| serde_json::from_str::<Value>(line).unwrap()["op"] == op)
                .expect("command fixture");
            let command: Command = serde_json::from_str(line).unwrap();
            let expected = replies
                .lines()
                .find(|line| {
                    serde_json::from_str::<Value>(line).unwrap()["interrupted"]["op"] == op
                })
                .expect("interruption fixture");
            assert_eq!(command.interrupted().to_line().unwrap(), expected);
        }
    }
}
