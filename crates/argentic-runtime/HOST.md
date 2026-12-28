# Standalone host

`argentic-host` is a local JSON-lines operator over the production runtime. It
uses no Tauri, Macro source checkout or Bun. Opening it does not observe a
provider. Codex preflight and Start require both `--codex` and an explicit command.
The host offers no HTTP fallback, automatically approved action or fabricated
native receipt. Default tests use synthetic inputs only.

Use `--claude-code-config FILE` for `harness: "claude-code"` and
`--opencode-config FILE` for `harness: "opencode"`. You can combine them
with each other, `--codex` and `--argentic-config FILE` in the same process.
See [Claude Code and OpenCode](#claude-code-and-opencode) for a two-agent example.

For documents with `harness: "argentic"`, pass `--argentic-config FILE` to
register the Argentic harness with a provider configuration and opt into it
for preflight and Start. Follow the [Argentic configuration recipe](../argentic-harness/README.md#try-it).
Shared Linux installations can require [per-work CPU, memory, PID and staging
limits](../argentic-harness/REFERENCE.md#per-work-resource-isolation-on-linux).
Set the top-level `stopCleanupMs` to change Argentic's five-second Stop
cleanup deadline. If it expires, the host reports
`ARGENTIC_STOP_CLEANUP_UNCERTAIN` and the run projection records a Stop
quarantine. Other runs can still execute.

AgSDL 0.5.0 and 0.7.0 projects use `agsdl-project-2` and portable archives use
`agsdl-archive-2`. The assembled document retains the authored contract, including
`flow.input` when declared. Preflight and Start validate the `input` JSON
resource of the entry message before creating the run. The compiled plan
retains the validated value and the authored contract. The crate version
and the version suffixes in persisted types are independent of that marker.
See the published [project format](https://github.com/Andrologic/AgSDL/blob/v0.6.0/spec/project.md)
and [archive format](https://github.com/Andrologic/AgSDL/blob/v0.6.0/spec/archive.md).

## Support matrix

The formats listed for each edition apply to both entry points. Abbreviated
project and archive markers in the table have the prefix `agsdl-`.

| Document edition | Accepted input formats | Rust Host API executors | `argentic-host` stdio executors |
| --- | --- | --- | --- |
| `agsdl-0.3.0` | JSON document | Codex, human | Codex, human |
| `agsdl-0.4.0` | JSON document, `project-1`, `project-2`, `archive-1` wrapping `project-1`, `archive-2`, legacy host-settings project or archive | Codex, Claude Code, OpenCode, Argentic, human | Codex, Claude Code, OpenCode, Argentic, human |
| `agsdl-0.5.0` | JSON document, `project-2`, `archive-2` | Codex, Claude Code, OpenCode, Argentic, human | Codex, Claude Code, OpenCode, Argentic, human |
| `agsdl-0.7.0` | JSON document, `project-2`, `archive-2` | Codex, Claude Code, OpenCode, Argentic, human | Codex, Claude Code, OpenCode, Argentic, human |
| `agsdl-prototype-run-input` | JSON document, `project-prototype-run-input`, `archive-prototype-run-input` without history, `archive-2` re-export | Codex, Claude Code, OpenCode, Argentic, human | Codex, Claude Code, OpenCode, Argentic, human |

- Every other edition and format combination is refused. The legacy
  `archive-prototype-host-settings` marker accepts
  `project-prototype-host-settings`, or `project-1` with history. Re-export
  uses `archive-2` and preserves the original project manifest.
- Rust callers open trusted local paths with `Host::open` or
  `OpenedSource::open_path`. Lower-level `Engine` integrations can also
  import archive bytes with `OpenedSource::open_archive_bytes`. Stdio
  accepts a local path via `--source`.
- Codex needs a qualified app-server, platform and policy. Stdio requires
  `--codex`. Codex action approvals have platform restrictions, and
  `planFirst: "ask"` is refused. See [Codex qualification and setup](#build-and-open).
- Claude Code and OpenCode require a compatible local CLI and an operator
  configuration. Preflight checks the installation and model selection
  without sending a model request.
- Argentic needs a configured provider, native capability qualification and
  explicit opt-in. Use `Host::with_argentic` plus the allowed harness set in
  Rust, or `--argentic-config FILE` in stdio. Argentic uses the 0.4 flow
  lifecycle, which also applies to 0.5.0, 0.7.0 and the run-input prototype.
- [AgSDL 0.7.0](../../docs/agsdl-070.md) adds durable `wait` steps. A wait
  requires [restart support](#recovery-after-a-host-restart) from the first
  open. Preflight checks the resolved graph before the run can start.
- Human execution covers authored flow approvals. Provider questions and
  action approvals also need the selected adapter and policy to support them.
  Human-only flows need no provider opt-in. Both `standalone::Host` and stdio
  refuse `call` steps. Lower-level `Engine` integrations can admit qualified
  native calls with the appropriate host context.
- The [0.4.0 scenario tests](src/engine/host/conformance/mod.rs) record the
  scope of the native profile, including the skipped live Call restart
  and adapted steer-message expectations.

## Claude Code and OpenCode

The [review workflow](examples/fixtures/cli-review.json) runs two read-only
agents. Claude Code summarizes a memo. OpenCode reads the same file to
identify the deadline and any missing owner. Each agent has its own session.

| AgSDL `harness` | Supported CLI versions on macOS and Linux | Example operator configuration |
| --- | --- | --- |
| `claude-code` | `claude` 2.1.x starting at 2.1.358 | [claude-code.json](examples/fixtures/claude-code.json) |
| `opencode` | `opencode` 2.6.x starting at 2.6.7 | [opencode.json](examples/fixtures/opencode.json) |

Install the [host](#build-and-open) and both trusted CLIs. Review the
[policy](examples/fixtures/cli-policy.json) and profiles before running the
example. The Claude profile reads `ANTHROPIC_API_KEY` from the host environment
and sends the task and selected file content to Anthropic. The OpenCode
profile expects an OpenAI-compatible Chat Completions server with tool
calling at `http://127.0.0.1:8000/v1` serving the model `coder`. Adjust a
private copy of the profile if your endpoint or model differs. Run from
the repository root with the key already available to the host.

```sh
fixtures="$PWD/crates/argentic-runtime/examples/fixtures"
demo=$(mktemp -d)
mkdir "$demo/workspace"
printf '%s\n' 'Publish the report by Friday. The owner is still undecided.' > "$demo/workspace/memo.txt"
policy="$fixtures/cli-policy.json"
argentic-host --data "$demo/data" --workspace "$demo/workspace" \
  --source "$fixtures/cli-review.json" --policy "$policy" \
  --approve-policy "$(shasum -a 256 "$policy" | cut -d ' ' -f 1)" \
  --claude-code-config "$fixtures/claude-code.json" \
  --opencode-config "$fixtures/opencode.json" --stop-on-exit
```

Send each command on its own line. Check the preflight response before
starting. Keep stdin open until the run finishes.

```jsonl
{"op":"preflight","entry":{"deliveryId":"entry-1","messageJson":"{}"}}
{"op":"start","requestId":"review-1","entry":{"deliveryId":"entry-1","messageJson":"{}"}}
```

Use [`inspect` and `response`](#commands) to read both replies. When no
runs remain active, send `{"op":"quit","approved":[]}`.

To include Codex, add an agent with `"harness": "codex"` and
`"permissions": "read-only"`, then route a step to that agent. Use
`--codex` alongside both configuration options and follow the
[private login procedure](#build-and-open) for the chosen data directory.
The read-only policy in this example is compatible with Codex 0.171.0
and 0.180.0 on Linux ARM64 and macOS ARM64. On Linux, create a fresh
directory outside `/tmp` for this variant, for example with
`demo=$(mktemp -d "$HOME/argentic-demo.XXXXXX")`, before preparing the
workspace and the private login.
The [three-harness review](../../docs/revue-orchestree.md) combines a
continuous author, two independent reviewers and a human decision.

### CLI profile fields

Keep the profile outside the workflow workspace. Only the operator chooses
the executable, endpoint, credential source and model catalogue.

| Field | Meaning |
| --- | --- |
| `executable` | Optional absolute path to the executable outside the workspace. Otherwise the host searches absolute directories on `PATH`. |
| `models` | Nonempty list of unique Claude model IDs or aliases, or OpenCode `provider/model` names without variants. The operator must verify that the provider serves them. |
| `defaultModel` | Model used when the agent omits `model.name`. A single configured model is the implicit default. |
| `modelEfforts` | Map of model names to permitted `model.effort` values. Omit for no explicit effort. Claude accepts `low`, `medium`, `high`, `xhigh` and `max` where supported. OpenCode uses the level as a model variant. |
| `apiKeyEnv` | Name of a host environment variable containing the key. Required for Claude Code. OpenCode can omit it for an endpoint that needs no key. |
| `baseUrl` | Optional HTTPS or loopback HTTP endpoint without credentials, query or fragment. Claude uses the Anthropic API root. OpenCode uses an OpenAI-compatible base URL, typically ending in `/v1`. Omit to use the CLI's built-in provider. An OpenCode key or endpoint binds the profile to one provider. |
| `maxTurns` | Positive CLI turn limit per invocation, default 40. An agent may lower it with `harnessSettings.maxTurns` for Claude Code or `harnessSettings.steps` for OpenCode. Other harness settings are refused. |

In Rust, deserialize each profile as `harness::CliConfig030`. Register the
adapters on the opened host and explicitly allow the names at both
`preflight_with_harnesses` and `start_with_harnesses`.

```rust
use argentic_runtime::harness::CliHarness030;
use std::collections::BTreeSet;

let host = host
    .with_cli(CliHarness030::ClaudeCode, claude_config)?
    .with_cli(CliHarness030::OpenCode, opencode_config)?;
let allowed_harnesses = BTreeSet::from(["claude-code".to_owned(), "opencode".to_owned()]);
```

### Sessions and tool access

The adapter design follows the provider and session boundaries in
[T3 Code at cfb8b77f](https://github.com/pingdotgg/t3code/tree/cfb8b77f1fdb48f6babaded43c1e034411747373).
Argentic starts Claude Code in bare print mode and OpenCode in standalone
JSON mode. It binds the configuration, version and executable digest to
Start. The host checks the executable digest again before launch.
Each instance gets a private temporary home and working directory.
The host supplies the selected provider key and ignores personal CLI logins,
project configuration and built-in file and shell tools.

The CLI calls a private, authenticated MCP service on loopback. Argentic
checks each tool call against the work's permissions. It owns file access,
the sandboxed shell on supported platforms, publication, person approvals,
selected skills and permitted MCP servers. The tool list stays fixed for
the work. Once a CLI reads a text file, replacing it with `write` requires
a complete read of the current version. A partial read still permits a
targeted edit under the work's read and write permissions.
External MCP servers still require the [host's MCP permissions
and setup](#remote-endpoints-and-codex-equipment). Tool requests have a
1 MiB body limit. CLI output is limited to 32 MiB per invocation.

Instructions and reference data are labeled separately. The controller
validates named results from `agsdl_submit_result` after the selected
session reports success and the process exits cleanly. A correction reuses
that session. Continuous instances can resume within the run. Use
`instance: "new"` for a fresh conversation. The private CLI session does
not survive a host restart. Accepted responses remain in the journal.

Use queued delivery and a person for approval requests. These profiles
do not implement mid-turn steering, `plan`, `planFirst` with `auto` or
`ask`, `completionCheck` or model-based approval. An authored step
timeout can bound the entire work, including corrections.

## Integrating from Rust

Use `standalone::Host` when the runtime owns storage and execution. Create a
private data directory, prepare a trusted workspace and source, and approve the
exact bytes of the policy file. The approval digest is the hex SHA-256 of those
bytes. Register and explicitly allow any harness the source needs.
The positional `Host::open` constructor remains available as a deprecated shim.

```rust
use argentic_runtime::{api::EngineEntry, persistence::Result, standalone::{Host, HostOptions}};
use std::{collections::BTreeSet, path::Path};

async fn run(approved_digest: &str) -> Result<()> {
    let options = HostOptions::new(
        Path::new("private-data"),
        Path::new("workspace"),
        Path::new("plan.json"),
        Path::new("policy.json"),
        approved_digest,
    );
    let host = Host::open_with_options(options).await?;
    let entry = EngineEntry { delivery_id: "entry-1".into(), message_json: "{}".into() };
    let allowed_harnesses = BTreeSet::new();
    let report = host.preflight_with_harnesses(Some(&entry), &allowed_harnesses).await.map_err(|error| {
        if let Some(report) = error.report() {
            for diagnostic in &report.static_assessment.diagnostics {
                eprintln!("{} {} {}", diagnostic.code, diagnostic.location(), diagnostic.message);
            }
        }
        error.into_failure()
    })?;
    assert!(report.compilation.runtime.supported);
    let run = host.start_with_harnesses("start-1".into(), Some(entry), &allowed_harnesses).await?;
    host.shutdown(&[run.receipt.identity.system_start_id]).await?;
    host.close().await
}
```

This example uses an entry that accepts an empty message and requires no
harness. A live operator should keep the host alive through shutdown and
closure, including when a command fails. Use `EngineFailure::kind()` to
match stable error codes. Preflight errors expose the compiler report directly
when compilation reached static or runtime assessment.

### Rust entry points

Fallible operations return an `EngineFailure`, except preflight, which also
returns its compiler report when available. Start, delivery, control and Stop
take caller-supplied request or delivery IDs for correlation. Treat returned
receipt IDs, revisions and cursors as opaque.

| Standalone `Host` | Input | Result |
| --- | --- | --- |
| `open`, `source` | Local data, workspace, source and policy paths plus the approved policy digest for open | Owned host or its current `EngineSourceRevision` |
| `preflight`, `preflight_with_harnesses` | Optional `EngineEntry`, Codex opt-in or allowed harness names | `PreflightReport` or `PreflightError` |
| `start`, `start_with_harnesses`, `start_with_argentic_session_checkpoint` | Request ID, optional entry, harness opt-in and optional explicit checkpoint through the checkpoint method | `RetainedStart030` with receipt and native capture |
| `runs`, `runs_page` | No arguments or an exclusive Start request-ID cursor | `Vec<RunRecord>` or `RunInventoryPage` |
| `lookup_run` | Original Start request ID | `Option<RunInventoryEntry>` |
| `lookup_delivery` | Run projection query and original delivery ID | `DeliveryLookup` with an optional `DeliveryStatus` |
| `projection`, `humans` | Run query or human scope, with the corresponding optional continuation | `RuntimeProjectionPage030` or `HumanPage030` |
| `inbox_page` | Optional borrowed `InboxContinuation` | `InboxPage` with open decision metadata across runs |
| `verify` | Borrowed projection query | Replay status and first area of disagreement in one database snapshot |
| `submit_person`, `control_run`, `deliver`, `stop` | `HumanSubmission`, `OperatorRequest`, `DeliveryRequest030` or `EngineStopRequest` | `HumanSubmissionReceipt`, `FlowReceipt030`, `DeliveryReceipt030` or `PublicStopState`, respectively |
| `resolve_stop` | `StopResolution` referencing the original request from a previous host | Durable operator attestation |
| `active_runs`, `shutdown_started` | No arguments | Run IDs that need shutdown consent or whether admission has closed |
| `shutdown`, `drain_on_disconnect`, `close` | An approved run-ID list for shutdown. Disconnect drainage uses the caller's prior consent. | Completion or failure |
| `read_argentic_session_checkpoint`, `read_argentic_publication_summary` | Run and activation IDs | Optional eligible checkpoint or publication summary |
| `usage` | Borrowed projection query | [UsageReport](../../docs/usage.md) with retention and coverage by metric |
| `read_argentic_response` | Run and activation IDs | Accepted turn's text, finish mode and named results for Argentic, Claude Code or OpenCode |
| `read_argentic_publication_intents`, `read_agent_mcp_http_intents` | Run ID | Unsettled publication or HTTP intent records |
| `with_max_in_flight_starts`, `with_max_active_runs`, `with_max_active_work_per_run`, `with_delivery_backlog_limits` | Positive admission, work or backlog limits | Configured host |
| `with_limits`, `with_agent_limits` | Host or agent concurrency policy before Start | Configured host |
| `capacity`, `agent_capacity` | No arguments | Process-local slots and queue counters |
| `with_harnesses`, `with_argentic`, `with_cli`, `with_codex_auth_file` | Harness registry, Argentic configuration, CLI kind and configuration or native auth-file path | Configured host |
| `with_mcp_secrets`, `with_mcp_http`, `with_agent_mcp_questions`, `with_argentic_publication_reports`, `with_argentic_session_checkpoints` | Secret provider, endpoint authorizer, report channel or explicit checkpoint opt-in | Configured host |

| Lower-level Rust host | Input | Result |
| --- | --- | --- |
| `Engine::compile_document*` | Source revision, exact authored text and typed or encoded registry. The harness-aware entry points also take the native harness registry. | `Compilation` with the engine generation and `CompileReport` |
| `Engine::request_stop`, `ensure_stop` | Host pool and stream tasks with a Stop request or run ID | Public Stop state |
| [`Engine::recover_call_routes`](#recovering-a-direct-call-route-in-an-embedded-engine) | Exclusively owned pool, host context, stream tasks, reauthorized Start captures and current action policy | Identities attached to new supervisors |
| `Engine::recover_pending_stops`, `resolve_stop` | Fenced, exclusively owned pool and a `StopResolution` for the operator action | Automated recovery or durable operator attestation |
| `Engine::runtime_projection`, `human_page`, `submit_person`, `control_run`, `deliver_message` | Host pool with the same operation inputs as the standalone methods | The corresponding read page or receipt |
| `Engine::begin_start`, `inspect_start_session` | Current native engine | `StartSession` with a generation lease |
| `StartSession::generation`, `ensure_live`, `require_clear`, `lock_admission` | Held session, with the Start request for `require_clear` | Generation, lifecycle or admission check, or admission guard |
| `StartSession::begin_commit`, `commit_acknowledged`, `check_owner_tx`, `bind_capture_tx` | Start request and flow identity for commit operations, or connection and identity/capture for transaction operations | Native commitment, ownership or capture bookkeeping |
| `StartSession::attach_committed_start`, `fail_reservation`, `interrupt_run` | Committed identity, capture and execution dependencies, or the failed run ID | Attachment to the native supervisor or retirement bookkeeping |
| `api::interrupt_previous_runs` | Application-owned pool | Fences previous native owners |
| `api::codex_status`, `observe_codex`, `qualified_codex_version`, `codex_module`, `observe_harness` | Host context and captured scope, version, or harness name as applicable | Status, screened catalogue, qualification flag or exact module text |
| `api::validate_codex_document`, `validate_codex_permissions`, `codex_read_only`, `qualify_skill_folders`, `declared_steps` | Edition-specific authored document or permission node, effective policy or skill root as applicable | Validation, read-only decision or iterator over step pointers and authored nodes |
| `api::qualify_product`, `qualify_product_with_harnesses`, `product_slice` | Authored document, optional compiled-plan text and optional approved ceiling or harness registry as applicable | Product qualification or first blocking diagnostic |
| `HostContext::new`, `root`, `network`, `harnesses` | Native root and policy source for construction | Configuration or its root, network or registry |
| `HostContext::with_harnesses`, `with_network`, `with_codex_auth_file`, `with_max_active_work_per_run`, `with_remote_mcp_tool_budget_ms`, `with_mcp_sse_retry_cap_ms`, `with_mcp_secrets`, `with_mcp_http`, `with_agent_mcp_questions`, `with_argentic_publication_reports` | Native configuration, limits, callbacks or report channel | Configured context |
| `HostContext::lock_execution_tools`, `lock_agsdl_host_permissions` and `PolicySource::lock_project`, `lock_ceiling`, `lock_ceiling_and_project` | Project ID for project lookups | Locked project, ceiling or paired policy leases |
| `ActionPolicySource::lock_current` | Native capture and harness-specific approval payload | Guarded action-policy decision |
| `ProjectPolicyLease::new`, `HostPolicyLease::new`, `ActionPolicyLease::new`, `with_argentic_policy` | Typed policy decision or scope with its native guard | Lease retained through the corresponding operation |

The JSON text fields on a native capture or stdio command carry authored data,
adapter receipts or compiled artifacts with their original bytes. For example,
`EngineEntry::message_json` and `DeliveryRequest030::message_json` carry the
edition's message syntax, and the answer to a call-defined question follows
that call's schema. Use `PublicHumanRequest030::flow_facts()` to read the
typed content, state and clock behind the `flowJson` wire field. Preserve
authored bytes when retrying an operation. Rust
callers can use `JsonText::fragment()` for exact inspection without decoding
numbers to floating point.

### Reading the accepted Argentic response

Use `Host::read_response` to read any of the four built-in harnesses.
`Host::read_argentic_response` retains its existing scope for Argentic,
Claude Code and OpenCode. Both methods return the same response type.

Use the Start receipt's `identity.system_start_id` and the activation ID from
the run projection. The same IDs work after reopening the database with
the same source, workspace and approved policy. No provider or session
checkpoint is required for this read. Treat the response as private data.

```rust
if let Some(response) = host.read_response(&system_id, &activation_id).await? {
    let text = response.text.as_deref();
    let report = response.results.get("report").map(|value| value.as_str());
    let mode = response.finished_by;
}
```

`ArgenticFinish::TurnEnded` records a free turn end. `ArgenticFinish::Submit`
records a submission, including one accepted after a completion check.
Each result retains its JSON encoding. A string report containing `0` has
the JSON bytes `"0"`. A submission can include both text and results.
The host leaves `requiredResponse` optional and preserves AgSDL's cumulative
`outputJson.text`. For example, after a progress message followed by
`coast-37`, only `coast-37` appears in `response.text`.

A silent success returns `Some` with `text: None`, even if earlier turns
contained text. An activation still in progress returns `Ok(None)`, as
does a failed or cancelled activation. Check the activation's phase in
the run projection to decide whether to read again after completion.

Clients of `argentic-host` read the same response with the
[`response` command](#commands).

Read the response before changing the workspace scope, permissions or
approved host policy. A mismatch with the Start capture returns
`CAPTURE_CHANGED`. Handle that error separately from an absent response.
Unknown IDs, a different source and other harnesses yield `CORRELATION`.
The host verifies the flow and work journals for the entire run
in one SQLite snapshot. This costs more as the run grows. Missing or
inconsistent evidence can invalidate the read even for another activation
in the same run (`ARGENTIC_RESPONSE_INCOMPLETE`). No effect is executed.

### Following a run

Use the source captured at Start, including after a host restart. The first
read anchors the runtime and human request pages to one SQLite read snapshot.

```rust
let mut subscription = host.subscribe(query.clone(), saved_cursor);
loop {
    let page = subscription.next(std::time::Duration::from_secs(25)).await?;
    if let Some(snapshot) = page.snapshot {
        replace_views(snapshot.projection, snapshot.humans).await?;
    } else {
        refresh_affected_views(&page.changes).await?;
    }
    save_cursor(&page.cursor).await?;
}
```

Here the application supplies the view and cursor functions. For a one-shot
read use `host.changes(&query, after.as_ref())`. Follow continuation pages
with `projection` and `humans`. If a page reports `CONFLICT`, bootstrap again
with no cursor. A replacement snapshot has reason `initial`, `expired`
(history rotated) or `replaced` (the cursor no longer matches this history).
Cursors are bound to one run, source and snapshot. Preserve all fields.

The bounded index retains the latest 4,096 changes per run. It records
committed changes in sequence order. Wall-clock milliseconds are for display.
Each delta contains up to 128 notifications, with `hasMore` for immediate
catch-up. An empty delta is a heartbeat. Apply each page before saving its
cursor and allow for re-delivery if the client exits between those actions.
A `completed` notification belongs to an activation. Read the projection for
the workflow verdict and the human request page for the actual decision.
A single transaction can produce several notifications.

A waiting subscriber releases its database connection. With several
subscribers, one reader groups commit hints for 10 ms and checks the latest
sequence and stamp of each watched run in one indexed query. A change to
one run wakes only the affected readers. They fetch their own committed
pages. If the reader handling a hint disconnects, another can take over.
Each subscription also rechecks its cursor after at most 500 ms of waiting
in case the hint arrived before the commit was visible.

Closing or cancelling an observer leaves the run and its execution authority
with the host. The initial human page can contain private content. Deltas
contain types, times and local identities only. The observation index can be
discarded during downgrade without changing the replay evidence.

### Embedding with application-owned storage

In a native host that owns its own storage, open a trusted local path with
`OpenedSource::open_path`. Pass a directory, its `agsdl.json` manifest, a
`.agsdl` archive, or the ordinary JSON document. For an archive uploaded by
a remote client, pass the bytes to `OpenedSource::open_archive_bytes`.
Client paths describe files on the client's machine and must stay there.
File names ending in `.agsdl`, in any case, are read as archives. A storage
failure while retaining a project returns `STORAGE` without host paths.

```rust
use argentic_runtime::{
    api::{CompileRegistry, CompileReport, EngineSourceRevision},
    persistence::Result, source::OpenedSource, Engine,
};
use serde_json::Value;
use std::path::Path;

async fn compile_project(
    engine: &Engine,
    host_data: &Path,
    project_path: &Path,
    mut revision: EngineSourceRevision,
    scope: &mut Value,
    build_registry: impl FnOnce(&OpenedSource, &EngineSourceRevision, &Value)
        -> Result<CompileRegistry>,
) -> Result<CompileReport> {
    let input = OpenedSource::open_path(project_path)?;
    let retained = input.retain(host_data)?;
    retained.bind_scope(scope)?;
    revision.source_sha256 = input.source_sha256();
    let registry = build_registry(&input, &revision, scope)?;
    let result = engine.compile_document(revision, input.authored_json().to_owned(), &registry)
        .await
        .map_err(|error| input.locate_error(error))?;
    Ok(result.report)
}
```

Read `static_assessment.diagnostics` and `runtime.diagnostics` on the report.
Use a diagnostic's `location()` with `component_origin` to find the original
source component. `OpenedSource::locate_error` adds the same location to a
native failure. The standalone host includes the full report in the
legacy stdio error message when validation fails.

For a project folder or an opened archive, `selected_files()` returns a
borrowed iterator in ascending path order over the original selected files.
Each `SelectedFile` carries a portable project-relative `path`, exact `bytes`
and the `executable` flag. Plain JSON documents return `None`. Use
`component_origin(pointer)` to map an assembled JSON pointer to its
project-relative file and local JSON pointer. It uses the closest declaring
component, so callers can also locate a missing field. Inline fields map
to `agsdl.json`.

To save the opened project as an immutable version, call
`input.write_archive(&mut output)?` with an empty file or buffer. The writer
uses the selected bytes from the open operation. It emits deterministic
stored ZIP32 data without history, and accepts an opened archive for
re-export. Plain JSON sources and archive limit violations return `PROJECT`
before writing. The host owns the output. When saving to disk, write to a
private temporary file, flush it and publish the completed file at a new
`.agsdl` path. Discard the temporary file on failure.

The writer flushes the output before reporting success. A write or flush
failure returns `STORAGE` with pointer `archive`. Discard any partial output.

Path checks use the Unicode tables of this crate's dependencies. The AgSDL
v0.5.0 reference tool uses the tables of its Python runtime, so on Python 3.9
it rejects file names containing characters assigned after Unicode 13. Keep
such names out of projects meant for that tool until AgSDL fixes a Unicode
baseline.

The optional interoperability test uses Python 3.9 or newer and the
AgSDL v0.5.0 reference tool. Set `AGSDL_REFERENCE_CHECKOUT` to the root
of that checkout and run the test with Cargo. An explicit path that is not
an AgSDL checkout fails the test instead of skipping it.

```sh
cargo test --locked --manifest-path crates/argentic-runtime/Cargo.toml \
  --lib archive_interchanges_with_reference_tool -- --nocapture
```

The test also looks in `~/github/AgSDL` when the variable is unset. It skips
when Python 3 or the reference tool is unavailable.

Pass the bound scope to native registry preparation and save it unchanged as
`callScopeJson` in the private Start capture. Build the registry with the same
scope and source digest used for admission. The engine's native reader uses
that capture to reopen project files. Custom content readers can bind the same
capture with `ContentContext::with_captured_source`. Keep the existing workspace,
permissions and approval checks. For packaged content, native Read policy is
evaluated on the member's path relative to the approved workspace, while the
bytes come from the retained project. That path is evaluated as spelled:
symbolic links in the workspace neither redirect nor refuse a member, and a
deny rule for the path still applies. Inside the retained copy, only inventory
members are readable. A file outside it, such as a workspace resource attached
to an entry or steer message, follows the same workspace rules as for a JSON
document. A relative URI in a message resolves against the document location,
which for a project is the retained copy, so it reaches only inventory
members. Attach workspace files to a project run with absolute `file:` URIs.

The native file reader has a 30-second timeout. Path resolution and the
metadata checks that precede the supervised reader run outside that timeout.
If a network filesystem stops responding, for example on a hard-mounted NFS
share, a read and Stop for that work can block until the filesystem responds.
Hosts should keep workspaces, content sources and `--data` on local
filesystems. During a Codex authentication refresh, the host checks the
profile under `--data` on a blocking worker and bounds the wait for the
result. Approval reply deadlines and Stop can still proceed if this check
stalls.

The Argentic `skill` tool returns the selected skill catalogue as complete JSON
up to 50 KiB (51,200 UTF-8 bytes). Larger catalogues return `INPUT_LIMIT`
without an overflow artifact. The agent can still activate a skill by its key
from the tool description.

The tool returns each text or JSON companion in full up to
50 KiB (51,200 UTF-8 bytes) and 2,000 lines. The tool returns `INPUT_LIMIT`
if the text exceeds either limit or the file exceeds the native reader's
10 MiB cap. It creates no overflow artifact in these cases.
The regular `read` tool supports pagination within its own approved directories.

A folder and its archive select the same project files. Both apply the
archive name rules, including the refusal of `.git`, `.env` and `.env.*`
in skill trees. Opening a folder or its `agsdl.json` pins the root directory
before reading the manifest. Members are opened relative to that handle.
Folder members and native local content must have exactly one hard link
when opened and after reading.
Unix opens the root with no-follow flags. Windows opens the root without
following reparse points and keeps the handle open without delete sharing.
A reference can pass through `..` lexically. Any component traversed on
the way to `..` needs a portable name without a case collision, even when
it does not exist.

Unix uses the source file's POSIX executable bits. On Windows, Argentic
restores flags from the first unselected regular root file whose name is
`.agsdl-executables` or `.agsdl-executables.<number>` in lowercase and whose
header is `AgSDL executable paths v1\n`. The UTF-8 body is limited to 2 MiB.
Each LF-separated line that exactly matches a selected project path sets
its executable flag. A selected file with the same sidecar name and header
is ordinary project content. ZIP exports record the flags in `archive.json`.

A folder can select at most 8192 files and 256 MiB, and its inventory must
fit in 2 MiB. An archive's 8192 entries and 256 MiB also count
`archive.json` and any `history.bundle`. ZIP local records and their
descriptors must cover every byte up to the central directory. The central
directory and final end record must account for the rest of the container.
`ARCHIVE_LAYOUT` identifies a layout refusal, including unaccounted bytes
before or between structures or after the end record.

Source opening and compilation each use a shared `argentic_core::SourceBudget`.
An open charges JSON parsing, project assembly, validation and diagnostic
production to the same budget. Compilation shares its budget across parsing,
static validation, graph expansion, adapter qualification and host checks.
Each operation permits 8,000,000 work units and 256 MiB of estimated cumulative
allocation. Work units count input scans, visits and comparisons. The byte
allowance includes temporary allocations and retained output. JSON parsing
allows 128 levels of nesting and property names up to 4,096 source bytes.
Folder and ZIP opens reserve selected file bytes before reading them. ZIP opens
also charge decompression buffers. The archive and component size limits still
apply, and temporary allocations share the 256 MiB budget with retained data.

The native compiler accepts up to 4,000,000 UTF-8 bytes each for the assembled
document and the registry. A project can open successfully and assemble a
document above that limit. `Engine::compile_document` then returns
`INPUT_LIMIT` at `/source` or `/registry`. The native compiler result has a
separate 8,000,000-byte transport limit.

Route preparation and human-clock transitions share an 8,000,000-byte
transport. A prepared route repeats the route source and producer for each
delivery, and an agent's default message repeats its result lists. A fan-out
result therefore grows with the item count times the source output's size.
Preparation stops once the result would exceed
`argentic_core::MAX_ROUTE_RESULT_BYTES` (8,000,000 bytes). A fan-out then
fails at that target with `FANOUT_LIMIT`, as when it exceeds `max`, and the
route's error handling applies. A single delivery fails at that target with
`OUTPUT_LIMIT`, and its error handling applies the same way.
In measurements, 300 items selected from a 4 KB agent output prepared 4.3 MB,
and 1,000 items from a 13 KB output reached the limit. Set `max` or select a
smaller list to stay below it.

The effective ceiling of one work output follows from these limits. A single
delivery to an agent or approval carries the output three times (in its
default message, the route source and the producer), so an output of about
2.6 MB is the largest one such a target can receive. A call target receives
no message, so about 4 MB. Every route preparation input carries the output
twice, with the compiled plan, within 8,000,000 bytes. Outputs that each fit
can exceed it together: a join's output aggregates its branch outputs, so two
branches of 2.1 MB give a 4.2 MB output and a route input above the limit.
A route whose preparation input would exceed 8,000,000 bytes fails at its
first declared target with `OUTPUT_LIMIT`, before any target is admitted, and
that target's error handling applies. If that target opens a join, the join
fails and applies its own error handling. The host measures the input
natively when it captures the preparation, starting with a lower bound (the
producer's output twice and the compiled plan), so a large join is refused
without building its input. The commit accepts this refusal only for an
input measured above the limit, and refuses any other result for such an
input. The flow replay (`verify_path030`) replays the committed `Prepared`
event like an engine result and does not measure the input again: like call
receipts, native route preparations are verified at commit and readback, not
by that replay.

A command or MCP output is limited when it is normalized:
an output (`outputJson`) larger than `argentic_core::MAX_CALL_OUTPUT_BYTES`
(3,500,000 bytes counted as a JSON string) fails the call with
`OUTPUT_INVALID`. So does a receipt whose normalization input exceeds the
8,000,000-byte route transport, without reaching the engine. Without `parse`
this is a stdout and stderr of about 3.5 MB of plain text together. With
`parse: "lines"` or `"json"` the output repeats stdout, so about half that.
Quotes and backslashes count twice and control characters up to six times.
MCP structured content that is not durable JSON (nested 128 levels or more,
or with duplicate keys) also fails the call with `OUTPUT_INVALID`; the
receipt keeps it as raw text.

An agent result is limited when it is submitted. The work broker carries each
transition of a work within 8,000,000 bytes
(`argentic_core::MAX_WORK_TRANSITION_BYTES`), and a transition carries the
work's whole journal: every event, including corrected submissions, and every
receipt. The largest one, the physical end, carries the accepted output in
the submit event, the accepted and the finished receipts, and once more in its
response, and twice more with a completion check. A submission that would
make it exceed the limit, less a margin of
`argentic_core::WORK_TRANSITION_MARGIN_BYTES` (1,000,000 bytes) for later
events and receipt fields and less the work envelope, is a submission
correction (`SIZE` at `/results`) for the model. The work envelope
(`argentic_core::work_envelope_bytes`) is what every transition input carries
besides the journal and the event: the work context, the submission contract
(which holds the agent's description, for example) and the controller
options. With an empty journal, no completion check and no envelope, this
admits 1,749,850 bytes of plain-text results; about 1.15 MB with a completion
check. The envelope, corrected submissions and visible text already
journaled reduce it. The journal nests results three times in JSON strings,
so each quote or backslash counts up to eight times. The host refuses to
admit a work whose envelope exceeds `argentic_core::MAX_WORK_ENVELOPE_BYTES`
(6,999,000 bytes) with `INPUT_LIMIT`, so the envelope and the margin always
leave room for the work's first event, or the stop that replaces it, and its
physical end.

Past that bound the work fails rather than the run. The host does not give
the controller a provider event that the journal cannot hold with that margin
and the work envelope (`argentic_core::work_event_fits`), for example a
submission after corrected ones filled the journal: it stops the work with `OUTPUT_LIMIT` instead,
journaled as a stop event like a timeout. The controller stops the work with
`OUTPUT_LIMIT` itself when a transition would leave a later one beyond the
transport, for example visible text after an acceptance, which the final
output copies. Either way the work fails with `OUTPUT_LIMIT` and its step's
error handling applies. Replay recomputes the journal sizes, so it reproduces
the controller's decision. If a provider event reaches the operation registry
above its 2,000,000-byte limit, the work fails with `AGENT_FAILED`. The registry
releases an attachment when its transition returns successfully after commit.
If an error or cancellation prevents that release, the attachment stays
registered until the parent ends. The per-attempt limits of 1,000 attachments and
8,000,000 bytes of encoded attribution apply to attachments still in the
registry. The journal size limits apply to the full attempt.

An accepted output nests at most `argentic_core::MAX_WORK_OUTPUT_DEPTH`
(119) levels, which leaves room for a default message and two nested
fan-out joins under the engine's 128-level JSON depth limit. For an agent
result above 117 levels, the controller returns a `DEPTH` correction. A command
whose parsed stdout, or an MCP call whose structured content, makes the
output deeper fails with `OUTPUT_INVALID`. An authored resource with `from: []`
wraps the entire source output in three levels (`resources/<name>/value`).
A prepared message with 128 or more levels fails its target with
`OUTPUT_LIMIT` for a fixed route or `FANOUT_LIMIT` for a fan-out. For an
approval, the limit starts at 127 levels because the stored request wraps
the message in an object. The target's `onError` applies.

Preflight and Start check the resolved entry, including the actual
recipient inside a composition. The compiler's general nesting budget
applies first. The recipient check returns `INPUT_LIMIT` at
`/entry/messageJson` from 127 levels for an approval or 128 for an agent,
before the run commits. The human projection lists
a stored request whose payload it cannot parse (an older runtime could store
one past the depth limit) with the title `Content unavailable` and no
choices. A source output or
fan-out item with 128 or more levels fails preparation with `INPUT_LIMIT`.

New standalone human clocks commit one ticket, receipt and revision per
decision. Receipts cover live clocks and waits, the current retirement or
answer, and the next wake. Every 32 decisions the host saves a versioned
projection checkpoint in the same transaction. The next calculation reads
that checkpoint and at most 31 committed events. A pending ticket remains
separate until its decision commits. Forensic replay starts at the first
event and checks the decisions, native proofs, and retained checkpoint.

The total journal has no `/stateJson` byte ceiling in this layout. A checkpoint
has a 6,000,000-byte limit when encoded as a JSON string. The existing
8,000,000-byte native route job and result limits apply to the checkpoint,
suffix and current event or receipt. A calculation that exceeds these limits
returns `INPUT_LIMIT` without committing a clock decision. Legacy clock
journals retain their 7,500,000-byte `/stateJson` limit and can still be replayed.

Expansion allows 8,192 graph nodes, 32,768 route targets and 32 nested
composition bodies. Join analysis allows 131,072 branch and membership
records per pass. Join diagnostics have their own limit of 1,024.
Validation retains up to 1,024 diagnostics and
reserves space for a final limit diagnostic within 512 KiB of encoded
diagnostics. The limit includes JSON escapes. Join metadata has its own
expansion limits. Messages retain up to 2 KiB, with short excerpts of long
authored values. The compiler charges retained
graph JSON and the encoded plan together against the 32 MiB graph JSON cap.

`GRAPH_LIMIT` covers source work, bytes, nesting, expansion and diagnostic
limits. Its pointer identifies the relevant field, composition or `/flow`.
Project open maps that location to the declaring file and returns a structured
`SourceDiagnostic` with kind `invalidContent`. The native compiler preserves
`GRAPH_LIMIT` and its pointer when a calculation refuses an input.

Plain JSON read failures retain their host codes, `SOURCE_UNAVAILABLE`
and `INPUT_LIMIT`. For project diagnostics, `EngineFailure.source` can carry
a `SourceDiagnostic` with `path`, `pointer` and `kind`. For an unreadable
declared file the code is `PROJECT` and `source` gives the unreadable file's
path, an empty pointer and kind `io`. For a URI resource, the error's top-level
`pointer` and `message` still identify the URI declaration. Invalid project
JSON uses the same code with kind `invalidContent`. A reserved MCP secret
name fails with `MCP_SECRET_RESERVED` and a `source` of kind
`invalidContent` that locates the entry in the secrets requirements file.
The path is relative to the project root and the pointer is relative to that
file. An empty pointer refers to the entire file. A UI can show a read
failure separately from an invalid declaration by matching `source.kind`.
Use `code` to identify refusals that apply to the whole input, including
`ARCHIVE_LAYOUT`. Existing `code`, `pointer`, `message` and `work` fields
remain available. If there is no source location, the serialized failure
omits `source`.

`secrets()` returns the environment variable names declared for each MCP
server. `mcp_files()` returns its file paths relative to
`RetainedSource::resource_root()`. Opening and retaining the project works
offline with a closed vault.

### Direct command calls on Linux

On Linux ARM64 or x86-64, call
`argentic_runtime::api::qualify_linux_command().await` before advertising
native `call.command` in an embedded Engine's Start registry. Omit the
capability on failure (`HOST_CAPABILITY`). In `callScopeJson`, keep the
source owner's `projectId`, canonical workspace `root` and `rootIdentity`.
The standalone host continues to refuse calls.

#### Exact read-only approval for an embedded host

1. Keep the existing host and project ceilings. Each layer, including the
   captured one, must be the plain `read-only` or `workspace` preset, or a
   `read-only` object whose rules are all exact MCP allows (`server/tool`, no
   wildcard), with reviewer `person` or none. Leave `callPermissionsJson` and
   all agent policies unchanged. Any other custom ceiling is refused, because a
   whole-workspace mount cannot enforce file rules, directories or outside
   reads. MCP wildcards, `ask` and `deny` rules are also refused.
2. In the **private** Start capture add `"linuxReadOnlyCommands":["cat report"]`
   alongside `callPermissionsJson`. Supply only scripts explicitly approved for
   this project and source. Never derive approval from the document itself.
3. In the host's `PolicySource`, return both `HostPolicyLease` and
   `ProjectPolicyLease` with `.with_read_only_commands(vec!["cat report".into()])`
   using the respective live approval lists. Keep their real locks in the
   lease guards. An empty list revokes all commands. Comparison uses the entire
   decoded string, including whitespace. There is no glob or prefix matching.
4. Before committing Start, use
   `api::qualify_linux_command_start(&capture, &host_lease, &project_lease)?`.
   Hold the leases through commit and release them before attaching the run.
   Attachment and recovery check all instantiated commands. Dispatch checks
   the prepared command under fresh leases held until spawn. If no list is
   present, attachment skips this check and dispatch refuses an unauthorized
   command with `CALL_FAILED`.

Any one of the three lists selects this mode. A missing list or missing
entry fails qualification with `PERMISSION`, even if both live presets are
`workspace`. Revocation at dispatch produces the standard `CALL_FAILED`
startup result without starting the transport.
Bubblewrap mounts the workspace read-only and Landlock denies writes.
The approval covers the exact shell script, including its subprocesses,
without pinning the contents of workspace files. It grants no agent or MCP
access. MCP steps in the same plan need their own authorization. See
[Plans with commands and remote MCP](#plans-with-commands-and-remote-mcp).

#### Existing writable workspace approval

When all three lists are absent, the captured and both live presets must
be `workspace`, with captured `Implement` mode and a writable project.
Captured write denials refuse the call.

#### Process isolation

Use `HostContext::with_private_data_root` with a separate host-owned directory
(mode 0700) for durable reap witnesses. The approved workspace is mounted
directly at `/workspace` by descriptor. Changes persist even on failure or
Stop. Keep private data outside that tree. The shell runs `/bin/sh -c` with
`PATH=/usr/bin:/bin`, read-only system executables and libraries, and
`/dev/null`. It receives no host environment, home, network or extra project
mount. Use relative workspace paths.

Require system Bubblewrap with `--bind-fd`, `--ro-bind-fd`, `--disable-userns` and user
namespaces, pidfds, seccomp and Landlock. Build the harness with its Linux
shell helper. The runtime requires the helper's Landlock startup marker
before accepting output. A setup failure never retries outside confinement.
To exercise the real transport before enabling the capability, run
`cargo test --locked --lib -- linux_command native_commands_normalize exact_command --include-ignored`
from the runtime crate on the target machine.

### Local MCP stdio

For MCP in a native embedding, configure Macro's `HostContext` with the same
private data root passed to `OpenedSource::retain`. Call
`retained.bind_scope(&mut scope)?` before preparing the registry and persist that
scope unchanged in `callScopeJson`. It binds the retained root, the declared
paths and the secret names. For an approved MCP call step, report the native
`call.mcp` capability in the registry. Direct stdio calls require the
`workspace` preset for the host and project, with a writable project. See
[Permissions for direct calls](#permissions-for-direct-calls) for remote
servers. macOS ARM64 uses Seatbelt for local stdio. On Linux ARM64 and
x86-64, local stdio is available to Argentic agents and requires Bubblewrap,
seccomp, pidfds and Landlock. Qualification probes both the isolated sandbox
and the network relay and reports `MCP_SANDBOX_UNAVAILABLE` if either mode
fails. Startup diagnostics stay in the host's debug logs.
Direct call steps and the Codex, Claude Code and OpenCode adapters require
macOS ARM64 for local stdio. Windows reports `MCP_STDIO_UNAVAILABLE`.

An AgSDL project selects its program by a relative path or bare
name listed in that server's `mcpFiles`. Argentic verifies the retained bytes
at launch and requires the executable flag. A retained executable with a
shebang must name an absolute interpreter path. The system allowlist consists of
`/bin/sh`, which can also be written as `sh`. Its first argument must name a
script listed in the server's `mcpFiles`. Argentic substitutes the verified
retained path for the script and for other arguments that match declared
paths. Remaining arguments pass through as written. Plain JSON sources can
still use absolute programs, workspace-relative program paths and bare
programs from `/usr/bin:/bin`.

On Linux, the working directory is `/workspace`. It holds a read-only
snapshot of the captured workspace (`scope.root`). Additional admitted
roots appear at `/directories/<index>`. Argentic stages only paths with
unconditional read access and skips private project paths and unsupported
file types. Each server's verified `mcpFiles` appear under `/mcp`, and
standalone absolute arguments within admitted roots are mapped to their
sandbox paths. The system runtime mounts match the shell's mounts. An
explicit read restriction that overlaps a required runtime mount refuses
startup. The server can write to private `/tmp` and `/dev/shm` mounts, each
limited by the shell's `shellTmpMiB` setting. It never publishes filesystem
changes to the host. Linux uses the lower of the inherited process limit
and 4,096 real-UID processes and threads. This leaves room for concurrent
host work while retaining a ceiling. CPU and total memory use remain
subject to the host's limits. On macOS, the working directory is the
captured workspace path.

The Linux namespace uses the shell's relay and `shellNetwork` host setting.
Use `intercept` for host-specific rules. The proxy checks current network
policy throughout the session. Egress is available only during an active
tool call, and any `ask` prompt identifies that call. Each call gets up to
128 proxy connections, 64 MiB of traffic in both directions combined,
and 128 approval prompts. Connections close when the call ends.
Exceeding a limit returns a network-budget error and retires the server
for the rest of the attempt. The process starts with
sandbox defaults, proxy settings where applicable, and only the server's
declared secrets from the host callback. Argentic opens one session per
equipped server for the agent work attempt. It checks MCP permissions on
each tool call and again before returning the reply. A change to the live
read policy invalidates the snapshot and discards any reply in flight.
Linux limits stdio frames to 16 MiB and tool replies to
30 seconds. On Stop, the host waits for PID namespace termination and
joins the stdio session before recording physical end.

Set the callbacks on the context passed to `StartSession::attach_committed_start`.

```rust
use argentic_runtime::host::{HostContext, McpHttpAuthorizer, McpSecretProvider};
use std::sync::Arc;

fn configure_mcp(
    context: HostContext,
    vault: Arc<McpSecretProvider>,
    consent: Arc<McpHttpAuthorizer>,
) -> HostContext {
    context.with_mcp_secrets(vault).with_mcp_http(consent)
}
```

`McpSecretProvider` is a `Send + Sync` callback with arguments
`(&EngineSourceRevision, &str, &[String])` and return type
`Option<BTreeMap<String, String>>`. Macro looks up the values by source,
server ID and requested names. Return exactly those names, or `None` to refuse
the connection or spawn. The synchronous callback runs only after admission
and after remote endpoint authorization. Keep it short and use a host-owned
vault handle. Argentic calls it afresh for each upstream MCP session over HTTP
or each stdio spawn that declares secrets. A local subprocess gets a cleared
environment with the fixed runtime PATH and that server's values.
The launcher refuses secret names that match a variable it sets, including
`PATH`, or that control shell startup or dynamic loading. Reserved names
also include `ENV`, `BASH_ENV`, `BASHOPTS`, `SHELLOPTS`, `PS4` and names
beginning with `LD_` or `DYLD_`. Project opening reports reserved names at
their entries in the secrets requirements file. Variables such as `HOME`,
`TMPDIR`, `IFS`, `NODE_OPTIONS` and `PYTHONPATH` remain available because
their effects depend on the server and its interpreters. Macro must review
how the approved server and its dependencies interpret the requested names
and supplied values.

Argentic keeps values in memory, in authorized HTTP headers, and in the
local server's environment. It discards local stderr and rejects literal
secret echoes in tool results, discovery and MCP requests for human input
before retaining or forwarding them. Macro's approval for stdio must cover the server
code, its shebang interpreter and any program the interpreter dispatches,
such as a relative program that `/usr/bin/env` resolves in the workspace,
and every workspace file the server reads or executes. This includes files
loaded by imports or sourced by shell scripts. The server must keep
credentials out of files, derived output and child command lines. Restart
fences interrupted work and does not respawn an earlier MCP call.

Argentic checks the declared assets against the retained index before launch.
The confined MCP process has read access to its declared assets and a write
ceiling that excludes the retained project. Keep the entire private data
directory outside all agent write grants. Macro must protect it from changes
by other processes and from replacement between validation and launch,
including when Macro provides its own sandbox or workspace mounts.

### Permissions for direct calls

This section covers MCP calls and commands without an exact approval list.
[Direct command calls on Linux](#direct-command-calls-on-linux) describes the
separate read-only approval for commands.

A direct call has no agent whose permissions it could use. Argentic checks
three layers: the host ceiling captured at Start (`agsdlHostPermissions` in
`callPermissionsJson`), the current host ceiling and the current project
permissions. A call runs in one of two cases:

- All three layers are the `workspace` preset and the project is writable, both
  in the capture and now. Local stdio servers have no other way to run. A
  `command` step has only the exact Linux approval as an alternative.
- The call targets a server declared with `url`, each layer is either the
  `workspace` preset or an exact rule for that tool, and at least one layer has
  the exact rule. The project can be read-only.

An exact rule has action `mcp`, effect `allow` and the pattern `server/tool`
with no wildcard:

```json
{"preset":"read-only","rules":[{"action":"mcp","match":"docs/search","effect":"allow"}]}
```

A server-wide pattern, a wildcard or the `full` preset does not authorize a
direct call. A matching `ask` or `deny` rule in the same layer refuses it,
whatever the rule order, because direct calls have no approval prompt. The
exact rule applies only when the captured `mode` is `Implement`. It grants no
file, shell or network access, and `McpHttpAuthorizer` must still approve the
endpoint. An endpoint on loopback counts as remote if the document declares it
with `url`, so a host must not add exact rules for its own built-in servers.

Argentic checks the policy before connecting and again, under the policy
leases, before it hands over each tool request, continuation or form answer.
Changing the current host or project policy therefore withdraws the right from
later requests, including one whose session is already initialized. A refusal
before dispatch gives the step the `CALL_FAILED` outcome.
`HostState::recover_call_routes` requires the current policy to admit every
call step in the compiled plan, including completed ones. Otherwise it does
not resume the run. Adding a rule after Start does not extend a run whose
captured ceiling lacks it.

The host and project ceilings also bound agents. An agent in the same flow
gets a tool only if its own `permissions` allow it and it is equipped with the
server.

#### Plans with commands and remote MCP

On Linux, one plan can combine exact read-only commands with exact remote
tools. Give all three layers this kind of ceiling, and add the command to the
captured `linuxReadOnlyCommands` and to both live lists:

```json
{"preset":"read-only","reviewer":"person","rules":[{"action":"mcp","match":"docs/search","effect":"allow"}]}
```

The captured `mode` must be `Implement` for the MCP steps, although an exact
command alone does not need it. The two approvals stay independent. A command
list never admits a tool, an MCP rule never admits a command, and withdrawing
one leaves the other in place for later steps. The commands keep the read-only
mount, without network access.

If a layer has any other rule or setting, the command mount cannot represent
it. With a command list present, attachment then refuses the whole run with
`PERMISSION`, including its MCP steps, and recovery does not resume it.
Argentic never drops the extra rules to make the plan fit. Split the flow, or use a supported ceiling. Attachment does
not check MCP steps, which are checked at dispatch. Recovery requires approval
for every command and MCP call.

On other platforms, exact command approvals do not exist. A command in a
read-only plan fails at dispatch with `CALL_FAILED`.

### Private bearer prompts for direct calls

AgSDL 0.5 direct calls can set `mcp.requestSecret` to `true`. They must use
a declared HTTPS server without a query string and exactly one project
secret routed as Bearer. Qualification lists these blocks in
`McpServerQualification::private_call_steps`. An embedded host can use this
list to defer a missing vault entry if every use of the server supports
private prompts. The native host must still approve the endpoint and tool.

Install a broker with `HostContext::with_mcp_private`. The runtime calls
`McpPrivateHost::request` only after the configured vault provider returns
`None`. Since that provider can also return `None` on error, confirm that
the entry is genuinely absent before displaying the private card. The
request identifies the exact run, activation, call, revision, tool and
DNS-pinned destination. Bind replies to the request and its owning UI.
Dropping the future closes the request and invalidates any queued reply.

`McpPrivateHost::lock_current` must hold the actual revocation guard through
the HTTP handoff. Argentic acquires it before acquiring the normal
project policy and run admission guards. Use a policy revision that
detects changes even when configuration values are restored. The guarded HTTP
handoff ends once the connection accepts the request body. The machine clock
and Stop still apply while the runtime waits for the response. An authored
`answerTimeoutMs` can shorten the 120 second prompt limit. The machine
clock continues to run and can expire first.

Private calls discard server content and use only `passed` or `failed` with
empty `data`. This applies to tokens from the vault as well. A live result is
recorded before session cleanup and prevents a later timeout from overriding the result.
`HostState::private_mcp_status` reads the
prompt state and any confirmed status under the retained run scope. An
intent with no confirmed status can represent an external effect. The
runtime never repeats that attempt. Process restart expires pending cards
and revokes the old run owner. The standalone JSON-lines host does not
expose token entry.

### Remote endpoints and Codex equipment

Present the exact source revision and retained snapshot, server ID, endpoint
including port, path and query, and the declared secret names and their
delivery rules. Show whether a direct step calls the server or an agent
receives it as equipment. For an agent, show the effective allow, ask and deny
rules, including tool patterns. A server can act with its own privileges and
receive data from the flow or agent. Review its effects independently of the
agent's shell and network policy. For local equipment, consent also covers the
executable and declared assets described above.

`McpHttpAuthorizer` receives the source, server ID, parsed URL, resolved socket
addresses and requested secret names. Return `None` unless the current grant
covers that URL and every address, including any private destination. The
host can also reject an unexpected DNS resolution. With consent, return a map
from each declared name to `McpHttpSecret::Bearer` or
`McpHttpSecret::Header("X-Example-Key".into())`. Return an empty map to authorize
a server with no secrets. Use one value per header. Argentic pins those
addresses and disables redirects, proxies and request replay. Credentials
belong in the vault and must be absent from authored URLs. HTTPS is required
except for localhost or a loopback IP address with all connections pinned to
loopback. The transport accepts JSON and SSE replies over Streamable HTTP.
Legacy MCP initialization proposes a protocol version in the JSON body.
Subsequent HTTP requests carry the negotiated version. On shutdown Argentic
gives a stateful server up to two seconds to accept a session DELETE at the
same pinned endpoint. The DELETE carries the protocol version when known.
Argentic relies on the tool's terminal response to confirm that a dispatched
remote call ended. A legacy SSE stream can resume with a GET from the last
complete event ID. The host caps the reconnect delay at 30 seconds. Set a
lower cap with `HostContext::with_mcp_sse_retry_cap_ms`. Each stream allows up
to three consecutive resumes without
a new event or an advancing cursor. Heartbeats and incomplete events do not
reset this limit. Exhaustion closes the independent GET notification listener.
If the POST response stream exhausts its own limit, the call reports a transport
failure.

Remote DNS resolution and HTTP connection establishment each have a
five-second limit. Both HTTP and stdio have separate ten-second limits for
initialization and tool discovery, including the initialized notification and
all tool list pages respectively. These limits are fixed and not configurable.
A tool handoff or form answer has a separate
five-second delivery limit for both HTTP and stdio. Automatic stdio replies,
including replies to ping, use the same delivery limit. If delivery of an
agent's stdio tool call or an automatic stdio reply times out, the host
retires the session and terminates the supervised process. It reports
`MCP_TERMINATION_UNCERTAIN` if it cannot confirm cleanup. A direct HTTP tool dispatch,
continuation or form answer rechecks the live policy before handing its body
to the transport. Stop and budget expiry interrupt acquisition of the policy
leases. The leases are released at handoff, before waiting for the HTTP
response. Once the transport takes the body, a later revocation cannot
recall bytes the HTTP client is already writing. Waiting for the
leases does not count against the five-second handoff limit; it lasts only
while a policy writer holds the lock, and the dispatch then uses the policy
that writer committed.

`HostContext::with_remote_mcp_tool_budget_ms(NonZeroU64)` sets the host's
default budget for remote MCP tools. It defaults to 60 seconds. A direct call
step uses the durable work clock, which pauses while waiting for a person's
form answer. Codex's MCP bridge starts the budget after any tool approval.
It applies the same deadline to HTTP body handoff and the tool response.
The Linux agent stdio transport has a separate 30-second tool limit.
Both agent transport limits pause during human input and resume with the
remaining budget before the answer is sent. External server deadlines still apply. An authored `timeoutMs` replaces
the host default for that work, so a larger authored value opts out of the
default limit.

If the host budget expires and Argentic can confirm the call ended safely,
a direct step reports `CALL_FAILED` and can follow `onError`. A Codex
invocation returns an MCP tool error. Expiry before HTTP body handoff also
returns a tool error and the Codex turn can continue. If Argentic cannot
confirm termination, it immediately closes MCP admission for that work
and interrupts the active Codex turn before cleaning up its MCP sessions.
The run reports `MCP_TERMINATION_UNCERTAIN`. A dispatched call without a
terminal response stays uncertain even if session DELETE succeeds. AgSDL
`TIMEOUT` is reserved for an authored `timeoutMs`.

Endpoint syntax outside this profile reports `MCP_ENDPOINT_UNSUPPORTED`.
Absent or refused consent reports `MCP_ENDPOINT_REFUSED`. An invalid or
reserved header mapping reports `MCP_SECRET_HEADER`. Missing or mismatched
vault values report `MCP_SECRETS_UNAVAILABLE`. Direct flow step connection
failures use the ordinary AgSDL `CALL_FAILED` outcome.

For Codex equipment, Argentic reads the selected server's tool list and
submits only the allowed and ask tools to the private app-server. A loopback
connection authenticates the app-server to Argentic with a per-work token
read from its environment. Argentic keeps the upstream credentials and
process ownership. Only `webSearch: "disabled"` is accepted as an explicit
Codex harness setting in this profile. The official AgSDL `review-project`
declares `issues` but gives it no usable tools under `read-only`, so Argentic
starts the reviewer without an issues connection. A deny that covers every tool
on a server, such as `issues/*`, skips consent and discovery for that server.

A direct call qualifies the endpoint of its own server. Harnesses that support
MCP equipment qualify endpoints for servers eligible for discovery under the
agent permissions and approved host ceiling. An unsupported endpoint on a
server with neither kind of use is reported without blocking launch.

Embeddings can call `api::qualify_product(document, compiled_plan_json, host_permissions)`
with the assembled document, optional compiled plan and the approved
`RequestedPermissions` ceiling. This API uses the default Codex registry.
`api::qualify_product_with_harnesses` and standalone preflight use the
configured registry, which can also include Argentic. The `mcp_servers` map
is keyed by server name.
Each entry contains `direct_call_steps`, the authored JSON pointers to direct
calls including calls in compositions, and `agent_equipment`, the names of
eligible agents. Two empty lists mean the server is unused. The optional
`diagnostic` reports a URL outside the native HTTP profile. Use
`blocking_diagnostic()` to distinguish endpoint blockers from diagnostics on
unused servers. `direct_call_steps` follows declaration order, flow steps
before composition steps, and `agent_equipment` is sorted by name. Standalone preflight serializes the
`mcp_servers` map under `mcpQualification`, keyed by server name, with
camelCase entry keys (`directCallSteps`, `agentEquipment`, `diagnostic`); a
`diagnostic` has the shape `{code, pointer, message}`. The report's `product_diagnostic` covers other native product
capability blockers. Without a host ceiling the report uses the agents'
requested permissions. Standalone preflight returns the per-server map as
`mcpQualification`. AgSDL document validation, platform qualification and
live endpoint consent still apply.

Implement `ActionPolicySource::lock_current` for requests with
`nativeRequest.method == "mcp/tool/requestApproval"`. Present the
`nativeRequest.params.server`, `.tool` and `.arguments` on the existing
`ask` interface. Recheck the exact captured scope and the current tool grant
before returning the policy lease. A person answers through the existing
decision submission API. Argentic holds the current policy lease and the
same admission gate used by whole-run Stop through the tool handoff. It
releases both before waiting for the tool result.

During an admitted agent `tools/call`, the server may send one
`elicitation/create` on the call's response stream. Both adapters require
explicit host opt-in via `Host::with_agent_mcp_questions(true)` or
`HostContext::with_agent_mcp_questions(true)`. The Argentic adapter also
requires `personReviewAvailable` (true by default). The Codex bridge also
needs a person approval port. The tool still needs its own
permission, including any required approval. Read-only agents can use this
path without granting direct call authority.

The host receives an ordinary human `question`. Read the field name and
constraints from `flowJson.content.answerContract.value.schemaJson` after
decoding both JSON strings. Only a form with one string property is supported.
Submit a `HumanAnswer030::Question` for the same scope, request ID and revision.
For a field named `day`, the `answerJson` string contains one of the following
JSON objects.

```jsonl
{"action":"accept","content":{"day":"lundi"}}
{"action":"decline"}
{"action":"cancel"}
```

Acceptance requires the field even if the service omitted `required`.
The agent's `answerTimeoutMs` expires to a decline. Unsupported forms and
additional questions receive JSON-RPC error -32601 without opening another
request. A disconnect, matching server cancellation or early tool
result withdraws the open question without sending a late answer. A reserved
answer whose delivery cannot be confirmed stays uncertain, even if the
agent continues. Do not retry the tool or resend an answer
after uncertain delivery. Discovery and unrelated server streams cannot
open agent questions.

With agent questions enabled, Codex can cancel an active tool call on
the same bridge endpoint using `notifications/cancelled` with the original
`params.requestId` (including its JSON type). The original HTTP request
may remain open. Cancellation withdraws the question without answering it.
Argentic does not forward the cancellation to the remote MCP server.
When Codex cancels while a remote question is open, the tool is still
in flight. Argentic stops the turn with `MCP_TERMINATION_UNCERTAIN` and
keeps the HTTP intent because the remote operation may still be running.
Do not retry it automatically.

Direct-call forms use JSON Schema 2020-12, the MCP default. The host rejects
other declared dialects when opening the question. The form schema must
describe a flat object with supported primitive fields and optional
multi-select enums. A confirmation form may omit `properties`.
`additionalProperties: false` rejects undeclared fields. Length and item
bounds accept exact non-negative integers through `u64::MAX`, including
decimal and exponent spellings such as `2.0` and `2e0`.

The `pattern` subset uses flagless ECMAScript matching on UTF-16 code units.
It supports literals, basic character classes and ranges, alternation,
capturing and non-capturing groups, greedy and lazy quantifiers, the `^` and
`$` anchors, dot, ASCII word boundaries (`\b` and `\B`), and the `\d`,
`\w` and `\s` character escapes and their complements. Dot excludes LF, CR,
U+2028 and U+2029. Literal escapes include escaped metacharacters, common
control characters, and `\xHH` and `\uHHHH` hexadecimal escapes. Patterns
with lookaround, backreferences, inline flags, or other unsupported syntax
fail at question open with a diagnostic naming the pattern. The host also
rejects patterns that exceed the Rust regex compilation size limit.

Closing an HTTP connection cannot confirm remote tool termination. If a
tool request loses its terminal reply, Argentic fences the result as uncertain
and never resends the invocation. A stopped run with unconfirmed remote
activity stays in the stopping state. Interrupt Work and Pause of an active
agent are unavailable for runs declaring Codex MCP equipment. Whole-run Stop
remains available.

When present, the ZIP's Git bundle is verified by size and SHA-256. The
current snapshot opens without Git. Importing and browsing historical
revisions are outside the host profile.

Retain packages under the same private data root used by `HostContext`.
Argentic publishes a content-addressed copy of the selected files and records
its identity in the Start capture. Keep that data at the same path as long as
a run may need it. Dropping the open handles or removing the original folder
or archive leaves the retained bytes available. If a retained file or its
inventory is missing or altered, the runtime refuses the read with
`CONTENT_UNAVAILABLE`. It never substitutes current project bytes. A damaged
copy is not repaired automatically, and opening the same project again is
refused with the same code. With no host running, remove
`agsdl-snapshots/<id>` under the private data root. The next open then
retains the project again under the same identity. Argentic never removes
retained copies: each revision keeps its own, and a crash during retention
can leave a `.tmp*` staging folder. Remove them only when no run can still
need them. Existing
standalone restart rules still apply. A new process shows prior interrupted
runs and reconciles their pending Stops.

## Per-run model selection

For each Start, Macro can provide a map from agent ID to a replacement
model. Prepare the observed registry for the authored document as usual.
Apply the replacement choices before calculating the registry version and
calling `Engine::compile_document`.

```rust
use argentic_runtime::{
    capture::{apply_model_overrides, ModelOverride},
    persistence::Result,
};
use serde_json::Value;
use std::collections::BTreeMap;

fn apply_launch_models(
    registry: &mut Value,
    models: &BTreeMap<String, ModelOverride>,
) -> Result<()> {
    apply_model_overrides(registry, models)
}
```

`ModelOverride { name: String, effort: Option<String> }` replaces the
complete authored model choice for that agent. Omit `effort` to use the
replacement model's observed default. The compiler checks the harness
module, installed adapter capabilities and observed catalogue. The
document's harness, version constraint and permissions govern the run
as authored, with the harness module selected by the validator.

Pass the compiler's plan and `capturedRegistryJson` into the usual native
Start capture. Keep the same authored bytes, `source_sha256`, project
snapshot and bound scope. Use the same choices when rechecking inputs
before commit. A Start request ID always returns its original admitted
capture on retry. Use a new request ID to submit different choices.

Inspection returns the selected replacements and effective effort in
`RuntimeProjectionPage030::model_overrides` (`modelOverrides` in JSON).
The run stores the requested choices in the registry and plan, alongside
the plan's resolved model and effort. Replay checks their agreement with
the retained catalogue without contacting the provider.

## Build and open

Run this from the repository root to install the host into Cargo's bin directory.

```sh
cargo install --locked --path crates/argentic-runtime
argentic-host --version
```

Use `--version` or `-V` alone to print the versions of the host, linked
core and linked harness, one per line. This works without a workspace,
policy, provider configuration or database. The harness version is distinct
from the version of its descriptive AgSDL module.

For a debug build with the locked dependencies available locally:

```sh
cargo build --offline --locked --manifest-path crates/argentic-runtime/Cargo.toml --bin argentic-host
```

The executable is in `crates/argentic-runtime/target/debug/argentic-host`.
If `CARGO_TARGET_DIR` is set, use its `debug/argentic-host` instead.
On macOS the runtime build requires the Swift toolchain. The binary calls
`content_io::file_helper::initialize` before Tokio.
The macOS content reader needs to collect its helpers' exit status. Initialization
fails if the host ignores `SIGCHLD` with `SIG_IGN` or sets `SA_NOCLDWAIT`. Keep
both settings disabled while the reader is in use and leave helper reaping to
the runtime.

Choose a disposable workspace containing an existing regular `sentinel.txt` with
`before` and a newline. Keep the private data directory outside that workspace,
with neither directory containing the other. Review `crates/argentic-runtime/examples/fixtures/policy.json`:
`owner` and canonical decimal `sourceRevision` identify this source; `permissions`
is the approved host ceiling; `readOnly` is the project restriction. Increment the
revision for a changed source. Review the source separately. Approve the exact
policy bytes by supplying their SHA-256, not by accepting an implicit default.

```sh
shasum -a 256 crates/argentic-runtime/examples/fixtures/policy.json
/path/to/argentic-host --data /absolute/private-host-data \
  --workspace /absolute/disposable-workspace \
  --source /absolute/write-review.json --policy /absolute/policy.json \
  --approve-policy THE_REVIEWED_SHA256 --stop-on-exit --codex
```

For a packaged source, use the same command with
`--source /absolute/review.agsdl` or `--source /absolute/review-project`.
You can also pass `--source /absolute/review-project/agsdl.json`. The host
verifies and retains the project before it reports `ready`. Reopen the host
and increment the source revision to run an edited project. Local project
files and archive assets remain subject to the existing execution profile.

Omit `--codex` and use `human-only.json` for a provider-free human-flow exercise
on Linux, Windows or macOS. `--stop-on-exit` explicitly consents to Stop/drain of
this process's admitted runs on EOF, Ctrl-C, Unix SIGTERM or output disconnection. Keep the
process alive for all commands and human answers. A separate invocation never
adopts a live run.

On Unix, the standalone host requires the data directory to have mode `0700`
and `engine.sqlite` and its SQLite sidecars to have mode `0600`. All must
belong to the user running the host. To migrate data created under an older
umask, stop all hosts using the directory. Replace the example data path and
run these commands as the data owner before restarting.

```sh
data=/absolute/private-host-data
chmod 700 "$data"
for file in "$data"/engine.sqlite "$data"/engine.sqlite-wal "$data"/engine.sqlite-shm "$data"/engine.sqlite-journal; do
    if [ -f "$file" ]; then chmod 600 "$file"; fi
done
```

On Windows, the host creates its data directory with a protected DACL granting
access only to the current user. At open, it checks the root and all existing
files and subdirectories, including snapshots. Each subdirectory must pass
private grants on to new files and subdirectories. The host refuses shared
grants and reparse points within the tree with `PERMISSION`. New storage
objects inherit the private grants of their parent.

To migrate incompatible storage and keep its run history, stop every host
using it and copy the data into a new root that is private before it holds
any data. Before copying, verify that the old root and its contents contain no
reparse points, including junctions and symbolic links. Save these commands
as a `.bat` file and run it from a non-elevated Command Prompt under the same
Windows account that will run the host. Choose a destination that does not
exist yet, under an existing NTFS directory that other accounts cannot modify.
The script stops at the first failure.

```bat
@echo off
set "old=C:\absolute\private-host-data"
set "new=C:\absolute\private-host-data-migrated"
for /f "tokens=2 delims=," %%s in ('whoami /user /fo csv /nh') do set "sid=%%~s"
if not defined sid exit /b 1
mkdir "%new%" || exit /b 1
icacls "%new%" /inheritance:r /grant:r "*%sid%:(OI)(CI)F" || exit /b 1
icacls "%new%" /setowner "*%sid%" || exit /b 1
robocopy "%old%" "%new%" /E /COPY:DAT /DCOPY:DAT /XJ /R:0 /W:0
if errorlevel 8 exit /b 1
exit /b 0
```

The new directory is empty while it still has its parent's grants; `icacls`
then removes them, grants only the current account's SID and makes that
account the owner, which the host requires for the root. `robocopy /COPY:DAT`
copies data, attributes and timestamps but not security, so every copied
file and directory inherits the private grants of the new root. A `robocopy`
exit code of 8 or greater means at least one copy failed; review any extra or
mismatched entries it reports before starting the host with `--data` set to
the new path. Keep the old directory only under access controls appropriate
for its contents, then delete it. Do not repair the old tree in place:
`icacls /reset` first restores the parent's grants on every file, and
`icacls /inheritance:r /grant:r` leaves explicit grants for other accounts.
Moving files within the same NTFS volume can preserve their old DACLs. To
start a new run history instead, move the old directory away and start the
host with the original `--data` path absent; it creates a private root and a
fresh database. [Microsoft's icacls reference](https://learn.microsoft.com/en-us/windows-server/administration/windows-commands/icacls)

The official private Codex profile is rooted at the explicit `--data` directory:
`native-engines/codex-v1`, with the isolated context in `native-contexts/codex-v1`.
Use the official login procedure in [Native Codex](https://github.com/Andrologic/Macro/blob/develop/docs/agsdl-codex-native.md#private-login),
substituting this data root. The embedding API never imports credentials from
Macro or a default Codex home. `CODEX_LOGIN_REQUIRED` is an unmet prerequisite,
not a passing recipe. A model catalogue comes only from the native observation.
Install the complete official same-release package. The 0.167.x packages
and the macOS ARM64 packages for 0.171.0 and 0.180.0 contain the executable
`codex-code-mode-host` and `codex-exec-server` siblings. The Linux ARM64
packages for 0.171.0 and 0.180.0 bundle `exec-server` in the main executable
and supply `codex-code-mode-host` as a sibling. Argentic checks the expected
helpers and binds their digests to the capture. An incomplete package
reports `CODEX_PACKAGE_INCOMPLETE` before a model thread.

Before launching the app-server for a work, Argentic compares the current
package and profile digest with the Start capture. The account digest binds
the active ChatGPT user to the workspace ID, backend origin and routing
override. Argentic uses the user ID from Codex's `account/read` when present.
For managed logins on older servers such as 0.167.0, when Codex omits the
user ID in `account/read`, Argentic checks the active `accountSession/list`
session for the selected workspace. When Codex returns an active session,
both responses must include the same non-empty email to bind that session
to the login. Argentic then uses the session's user ID when available.
If the listing is unsupported, disabled by the server's experimental
capability check, or empty with no active session, Argentic uses only the
identity reported by `account/read`.
Argentic keeps only the digest in the capture. Missing identity or a change
in the bound identity or routing blocks thread start and resume. Run Start
again to recapture account evidence from earlier digest formats.

Each work has a 30-second app-server startup deadline, even without an
authored `timeoutMs`. The deadline covers initialization, profile and account
checks, and thread start or resume, including delivery of updated instructions.
The shared budget allows several sequential RPCs, compared with the 10-second
limits for each MCP initialization and discovery phase. If startup exceeds
the deadline, the work fails with `AGENT_FAILED`, the host queues a best-effort
`CODEX_START_FAILED` diagnostic, and the process supervisor terminates and
joins the app-server. In both AgSDL 0.3.0 and 0.4.0, each
`turn/start` has separate deadlines of two seconds for sending the request
and 30 seconds for confirmation. Either expiry fails the work with
`AGENT_FAILED` and a best-effort `NATIVE_UNCERTAIN` diagnostic.
The same two-second send limit applies to `turn/steer` and replies to native
skill and approval requests. With external authentication, replies can first
wait up to 12 seconds for the auth lock. This allows for five seconds to read
the auth file, five seconds to deliver and attest the refreshed credentials,
and two seconds of margin. Once the lock is acquired, the two-second limit
covers revalidation, the approval scope check, and delivery. If delivery
times out, the supervisor terminates the app-server without resending the frame.

Argentic holds non-final agent text until the turn ends. A turn that queues
more than 1,000 items or 4,000,000 encoded bytes fails with `NATIVE_UNCERTAIN`.

Linux process containment requires the `pidfd_open` and `pidfd_send_signal`
system calls: Linux 5.3 or later, with any seccomp or container syscall filter
allowing both. Argentic checks them before launch and waits for the background
process supervisor to reap its adopted children before confirming Stop.

On Linux, embedders that confine a PTY child prepared with
`TerminalProcessTree::prepare_command` must allow writes to the private
marker directory under the host's `$TMPDIR` (or the system temporary
directory). If the child cannot create the marker, it prints an error to
the PTY and exits. On macOS, both the PTY child and a
`ContainedBackgroundProcess` child must be able to open the private marker
directory under the host's temporary directory for reading. Embedders that
sandbox these children must make the host's marker path visible and allow
the corresponding access.
On macOS, Stop requires `/usr/sbin/lsof` to inspect the host and workload file
descriptors. The host keeps a separate witness file open. Stop reports an
incomplete inspection if `lsof` cannot see the host holding the witness or
writes to standard error. `lsof` also warns on standard error about a mount
point it cannot read, such as another user's macFUSE mount or a disconnected
network share; while such a mount exists, every Stop on that machine reports
an incomplete inspection and keeps the process tree for a retry.

For Codex 0.171.0 and 0.180.0 on macOS ARM64 or Linux ARM64, use the
read-only host profile and the private login. On Linux, keep both `--data`
and `--workspace` outside `/tmp`. The tool sandbox denies reads beneath
`/tmp`, even when the workspace is explicitly listed there. The app-server
gets a private temporary runtime directory for its Unix sockets. The
profile keeps temporary roots and network denied for model tools.

On Linux ARM64, you can check the installed package without signing in.
Set `ARGENTIC_CODEX_EXECUTABLE` to the absolute path of the native executable
and run `cargo test --locked --lib physical_codex_linux_read_only_without_auth_or_model -- --ignored`
in this crate. This offline test uses a new private directory in `/dev/shm`,
Python 3 and local listeners. It checks the effective configuration, absence
of an account, access to a workspace file and denied writes, private reads
and network connections. Normal runs still require the account and model
catalogue checks during preflight.

With the same environment and the complete 0.180.0 package, the following
test also exercises structured answers, retained context, per-turn usage
and interruption across three app-server processes. Only this test injects
a mock Responses provider on the loopback interface. It checks the provider
and URL before sending a turn and uses no provider credentials.

```sh
cargo test --locked --lib -- --ignored --exact \
  engine::executors::codex::protocol_tests::offline::real_offline_codex_resume_usage_and_interrupt
```

Alternatively, explicitly supply `--codex-auth-file /absolute/ordinary-home/auth.json`
to the operator, or call `Host::with_codex_auth_file` before preflight/Start.
Embedding hosts use `HostContext::with_codex_auth_file`. Construction still
starts no provider and reads no credentials. This experimental opt-in uses the
internal app-server external-auth API, limited to the exact official 0.167.0
execution binary. Codex 0.167.0 exposes no user ID for external logins and its
access token might omit email. If neither identity is available, login or
refresh fails with `CODEX_AUTH_IDENTITY_UNAVAILABLE`. Before forwarding a
replacement token, Argentic checks the token's identity against the
identity reported at login. Sign in again with a session that supplies an
email, or use the private Codex login. Argentic
reads only a private, owned, regular ChatGPT file session,
never its configuration or refresh mechanism. The default private login remains
unchanged. Keep the file outside the workspace, execution profile, bootstrap
directory and Codex package directory. Argentic includes an explicit denial
for the auth file in the attested native sandbox policy. Use a private execution
profile without stored auth. See [authentication limits and
diagnostics](https://github.com/Andrologic/Macro/blob/develop/docs/agsdl-codex-native.md#explicit-existing-file-authentication).
Do not expose credentials in operator input/output, logs or evidence. A status
login or synthetic peer does not qualify this opt-in for product use.

## Local server and multiple clients

On Unix, add `--serve` to an approved host invocation to keep a workflow
running after an operator disconnects. Use an owner-only data directory
outside the workspace. Keep the server process under your own supervision.

```sh
argentic-host --data /private/host --workspace /project \
  --source /plans/workflow.json --policy /private/policy.json \
  --approve-policy "$approved_digest" --stop-on-exit --serve --resume-after-restart
```

Open a client from another terminal on the same machine.

```sh
argentic-host --connect --data /private/host
```

The server uses `engine.sock` inside the data directory. It requires a private
directory (0700), a socket (0600) and the same effective user at both ends.
**Every connected client is a trusted operator.** Clients can see private
responses, answer questions, use the authorized harnesses and retire the
host. Use a separate OS account when local processes are untrusted. Keep
the pathname short enough for the platform's Unix socket limit. A second
server cannot take over a live endpoint. After a crash the host can replace
a dead socket once it owns both the directory lock and the same socket
identity. A conflicting file or symlink prevents startup.

The server ignores stdin and sends the standard `ready` record over each
connection. The proxy also works in a pipeline. Use one JSON command per
line with a final newline, at most 8 MiB including the newline. The server
ignores an incomplete last line. The proxy sends complete queued commands
before disconnecting and reads the remaining replies. A command may commit
even if its reply was lost. Retry with the original idempotency keys.
Each connection serializes its own commands. Use another connection for
Stop or human answers while waiting for changes.

A host accepts up to 32 simultaneous clients. It has 24 slots for long
polls, keeping command capacity available. An excess subscription receives
`CAPACITY`. A full server closes new connections. The server disconnects
an idle input after five minutes or a stalled reply after ten seconds.
A proxy that loses the connection before readiness or while expecting
a reply exits unsuccessfully. Reconcile requests by their original IDs.
Reconnect using the last applied cursor. A client disconnect never requests
Stop. A successful `quit` closes the host for all clients. The server's
`--stop-on-exit` consents to draining owned runs on Ctrl-C, SIGTERM or a
fatal listener failure. Only unexpected exits use restart recovery.
The host arms its signal listeners before opening storage. A signal received
during restart takes effect after the current recovery batch and before
the host accepts commands. Wait for the `ready` record before sending a Start.
Without `--serve`, the existing stdio lifetime still applies.

After `shutdown`, the server still accepts clients for inspection. The
greeting then includes `shutdownStarted: true`. The `ready` flag confirms
the connection. Check `capacity` again if another operator may have
initiated shutdown since the greeting.

For a continuous feed, give the proxy one complete `subscribe` command
with a positive timeout or the default. For example, save the command
as `watch.jsonl`, using the actual Start identity and source as the
[command reference](#commands) shows.

```sh
argentic-host --connect --data /private/host --follow < watch.jsonl
```

The proxy prints readiness, then the snapshot or replay, then one page
per response. It repeats the request with the returned cursor after
flushing each page. On reconnection supply the last cursor the consumer
has applied. Interrupting this proxy only detaches its subscription.

## Concurrency and delivery limits

Pass `--limits FILE` when starting either a server or a stdio host.
`argentic-host --limits-schema` prints the [configuration schema](schema/host-limits.schema.json).
Every limit is optional. Use positive integers written without a decimal point
or exponent. This example allows four live runs and three agents
at a time. Two of those agents can use the shared group.

```json
{
  "maxInFlightStarts": 2,
  "maxActiveRuns": 4,
  "maxActiveWorkPerRun": 3,
  "deliveryBacklog": {"messages": 100, "bytes": 1048576},
  "agents": {
    "global": 3,
    "harnesses": {"codex": 1},
    "groups": {
      "shared": {"limit": 2, "harnesses": ["codex", "argentic"]}
    }
  }
}
```

An optional `models` array narrows a group to exact model names in the
captured plan. Each reservation occupies all matching groups. Use public
labels for groups. The [scheduling guide](../../docs/scheduling.md)
explains queue order, overlap and uncertain termination.

A group may set `retryCooldownMs` to a positive integer in milliseconds.
Each correlated retry reported by a matching harness defers new reservations
for this group until that interval has elapsed. The host chooses the delay
from its configuration. Existing grants and running work continue. A queued
agent must clear every matching delay and capacity constraint. Supervisors
wake automatically. These timers are local to the process and disabled by
default. See [retry signals](../../docs/scheduling.md#ralentir-les-départs-après-un-nouvel-essai)
for each harness.

`capacity` returns `shutdownStarted`, the available Start and run slots
(null if unbounded), the per-run ceiling and `agents` counters. Once
shutdown starts both available slot counts are zero, even on an
unbounded host. Occupancy still reflects cleanup in progress. Delayed groups
also report `cooldownRemainingMs` rounded up to the next millisecond.
The results can change immediately.
No provider request is made. Read `runs` and `inspect` for durable state.
Limits belong to the host. A client cannot raise them or enable a harness.

On restart with `--limits` or `Host::with_limits`, the host checks the
number of recovery candidates and prior physical handoffs before changing
owners. A lower run or work ceiling can produce `RUN_CAPACITY`. Raise the
indicated ceiling and reopen with the same restart options. This check is
conservative and precedes individual eligibility checks. The original Rust
setters still support adopting in Start order and interrupting excess runs.

## Integrating over stdio

Build or install the binary as shown in [Build and open](#build-and-open). Start the host
with the approved policy digest and `--stop-on-exit`. This authorizes drainage
on disconnect, so run the child with only the source and workspace it owns.
Keep stderr inherited or drain it independently. Send one command at a time
and read the complete response before sending the next one.

```python
from decimal import Decimal
import json
import subprocess

with subprocess.Popen(
    ["/path/to/argentic-host", "--data", "private-data", "--workspace", "workspace",
     "--source", "plan.json", "--policy", "policy.json",
     "--approve-policy", approved_digest, "--stop-on-exit"],
    stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8",
) as host:
    def receive():
        line = host.stdout.readline()
        if not line.endswith("\n"):
            raise RuntimeError("Host disconnected before a complete reply")
        return json.loads(line, parse_float=Decimal)

    def call(op, **fields):
        host.stdin.write(json.dumps({"op": op, **fields}) + "\n")
        host.stdin.flush()
        reply = receive()
        if "interrupted" in reply:
            raise RuntimeError(reply["interrupted"])
        if "error" in reply:
            raise RuntimeError(reply["error"])
        return reply["result"]

    assert receive()["ready"]
    page = call("runs", page={})
    # This read-only example owns no active runs.
    assert call("quit", approved=[])["drained"]
    assert host.wait() == 0
```

Use `parse_float=Decimal` when decoding JSON numbers that need exact decimal
values. Apply it again when parsing embedded JSON strings such as
`runInputJson` or `flowJson`.

The [JSON Schema](schema/argentic-host.schema.json) describes lines in both
directions. `Command` and `Reply` in its definitions validate each direction
independently. Commands use `op`. The schema checks interruption IDs against
the interrupted operation, requires each successful result to match exactly
one shape, and rejects extra properties on structured reply objects. Match each
result to the outstanding command, including the requested form of `runs`, and
parse embedded JSON strings on the client. The host checks run state.
Regenerate it with
`cargo run --locked --bin argentic-host -- --schema > schema/argentic-host.schema.json`
from this crate.

### Error codes

Match the code and use the message for display. Native failures also include
`pointer`, `work` and, for located source errors, `source`. Compiler, source
reader and harness-specific codes pass through unchanged.

| Code | Meaning or operator action |
| --- | --- |
| `AUTHORITY` | The run has no current native owner. Inspect retained state. |
| `CANCELLED` | The Start caller disconnected before native commit. |
| `CAPTURE_CHANGED`, `SOURCE_UNAVAILABLE` | The approved capture changed or can no longer be read. |
| `CODEX_OPT_IN_REQUIRED`, `HARNESS_OPT_IN_REQUIRED` | The named harness needs explicit operator consent. |
| `CONFLICT` | A cursor or revision is stale, or an idempotency key already belongs to a different payload. Refresh stale pages or use a new key for a new submission. |
| `DRAIN_FAILED` | Stdio reached the disconnect drain deadline or exhausted its hard-error retries and exits with status 1. Reopen the data directory and inspect retained runs. |
| `CORRELATION` | The request, stored identities or evidence disagree. |
| `DELIVERY_BUSY`, `RUN_CAPACITY`, `START_BUSY` | The configured backlog, active run count or concurrent Start limit was reached. |
| `HOST_CAPABILITY`, `UNSUPPORTED`, `UNSUPPORTED_EDITION` | A requested capability, source or edition is outside native support. |
| `INPUT_CONSTRAINT`, `INPUT_INVALID` | The request or authored input is invalid. The pointer identifies the failing field when available. |
| `INVALID_COMMAND` | Stdio could not decode the command. Correct the line and resend. |
| `INPUT_LIMIT` | An input exceeded a resource limit. A line over 8 MiB ends the command loop and starts drainage. |
| `INPUT_ERROR`, `SIGNAL_LISTENER_FAILED` | Stdio input or signal supervision failed. The host drains its runs. |
| `NOT_FOUND` | No retained record matches the supplied identity. |
| `OPERATOR_TRANSITION` | The current run or work state does not allow the requested transition. |
| `PERMISSION` | The approved host policy refused the operation. |
| `REPLAY_BUSY` | One verification is already running on this host. Retry after it completes. |
| `RUNTIME_UNAVAILABLE`, `STORAGE` | Native ownership or execution storage is unavailable. |
| `STORAGE_SCHEMA` | The standalone revision, migration ledger or DDL is incompatible. Use the host version that wrote the database or restore a compatible backup. |
| `STOP_RECOVERY_QUARANTINED` | The run's retained Stop failed restart checks. Inspect the quarantined run and preserve its storage for investigation. |
| `INVALID_ANSWER_ID` | Choose a nonblank key of at most 512 UTF-8 bytes with no control characters. |
| `SHUTDOWN_ACTIVITY_CHANGED`, `SHUTDOWN_ACTIVITY_UNSTABLE` | The active inventory changed during drainage. Refresh the active runs before retrying. |
| `SHUTDOWN_PENDING`, `STOP_PENDING` | Retirement has not completed. Inspect and retry the same operation. |
| `UNCERTAIN` | The engine has not established the operation's outcome. Reconcile using its original identity. |

## Commands

Write one JSON object per stdin line. Stdout contains one JSON object per response.
The first record contains `ready`, the exact `source` revision and digest, and the
first 100 retained `runs` in Start request ID order. It includes `runsNextPage`
when more runs exist. If any retained Stop is quarantined, `quarantinedStops`
counts those runs across all pages. The affected records in `ready.runs`, `runs`
and `inspect` include `stopRecoveryQuarantined: true`. Each command response has a `result`, a typed `error`
or an `interrupted` outcome. Shutdown errors also report `shutdownStarted`.
Invalid commands leave the process available for another one.

```jsonl
{"op":"preflight","entry":{"deliveryId":"entry-1","messageJson":"{\"prompt\":\"Perform the bounded write-review.\"}"}}
{"op":"start","requestId":"start-1","entry":{"deliveryId":"entry-1","messageJson":"{\"prompt\":\"Perform the bounded write-review.\"}"}}
{"op":"runs"}
{"op":"runs","page":{}}
{"op":"runs","page":{"afterRequestId":"CURSOR"}}
{"op":"lookupRun","requestId":"start-1"}
{"op":"activeRuns"}
{"op":"inbox"}
```

Use a fresh `requestId` for each new Start and a fresh `entry.deliveryId`
when supplying an entry. Each ID is unique across Starts in the same database,
including after a restart. To retry, repeat the original request exactly,
including the text of `messageJson`. The host returns the original receipt.

The host checks `requestId` first. For compatibility, changing the entry
under a retained request ID still returns `CORRELATION` at `requestId`.
A new request ID with an already committed Start delivery ID returns
`CONFLICT` at `/entry/deliveryId`, even when the message is identical.
Neither rejection reserves the unused ID.

`runs` without `page` still returns the complete inventory array. With `page`,
the result is `{"runs":[...],"nextPage":...}`. Records in `ready.runs` and
paged `runs` include the Start `requestId`. Put the previous `nextPage` or
`runsNextPage` value in `page.afterRequestId`. A null `nextPage` or an absent
`runsNextPage` marks the end. Each page reflects the current inventory at
request IDs strictly after its cursor. Refresh from the beginning to pick up
new Starts inserted before that cursor. Rust callers can use
`Host::runs_page` or the original `Host::runs`.

The host checks the Start key, source, delivery ID and receipt against
their retained records before returning an inventory entry. If a record
disagrees, `ready` and paged `runs` omit that entry. The optional
`unavailableRuns` counts omitted entries on this page. Follow the cursor
even if the page contains no visible runs. Unpaged `runs` and a direct
lookup of an inconsistent key fail with `CORRELATION`. A displaced key
cannot be reused to start a second run. Keep the affected data directory
for diagnosis and inspect other runs by their own keys.

When you know the original Start key, `lookupRun` reads it directly by
`requestId`. It returns the same page shape with zero or one matching run
and `nextPage: null`. A missing key stays available for a future Start.
This read also works after shutdown and across restarts. To check a
specific input message and current approval policy, retry the original
Start exactly while the host is accepting commands.
Rust callers can use `Host::lookup_run`.

Use `activeRuns` before `shutdown` or `quit`. It returns
`{"systemStartIds":["run-1","run-2"]}`, the sorted list of this host's runs
that still require shutdown consent. This includes approvals, waits, paused
runs and work awaiting physical retirement. The inventory can therefore
include runs with no active agent. The lookup grants no consent. Review
each identity and supply only the approved IDs in `approved`. The host
checks the current inventory again under its admission locks. If new work
requires consent it returns `SHUTDOWN_ACTIVITY_CHANGED`. Refresh the list
and review the new runs before retrying. After successful shutdown,
`activeRuns` returns an empty list and `runs` still shows the history.

`inbox` reads pending decisions across live runs in one transaction. Each
entry identifies a Start by `startRequestId` and `systemStartId`, followed by
the human `requestId`, its `revision`, the `kind` of interaction and the run's
`paused` flag. The page omits messages, choices, plans, questions and answers.
The host removes a submitted answer from the inbox before clock arbitration.
Use `humans` on the selected run to read the full request, check its current
state and present it to the person. The inbox never claims an invitation.

```json
{"result":{"requests":[{"startRequestId":"start-1","systemStartId":"run-1","requestId":"decision-1","revision":"0","kind":"flowChoice","openedAtMs":"1798234800000","timeoutMs":"60e3","paused":true}],"nextPage":null}}
```

The four kinds are `flowChoice`, `plan`, `actionApproval` and `question`.
`openedAtMs` is a decimal UTC timestamp in milliseconds. `timeoutMs` is
the exact duration as JSON number text, or null when there is no deadline.
Pausing a run leaves its human deadlines running. Only the host clock
determines expiration.

A page covers at most 64 candidate requests ordered by run ID and request ID.
`unavailableRequests`, when present, counts withheld records on that page.
The host checks the original clock opening, work associations and authored
answer limit before offering an agent decision. A damaged deadline withholds
only that request. An action or question being withdrawn can temporarily
appear unavailable until the clock confirms its disposition.
Pass the entire `nextPage` as `continuation` until it is null, including after
an empty page. On `CONFLICT` at `continuation`, discard the partial list and
start again. A new decision, a submission, a change to the observed requests,
a pause or a change of owner can invalidate the cursor. A clock tick alone
leaves it usable. The [operator client](../../docs/revue-orchestree.md#retrouver-les-exécutions-les-décisions-et-la-capacité)
sorts the complete list by deadline. Use `review KEY --decision-id ID` to
review one invitation, then return to the shell.

A join with `remaining: "stop"` can close individual branches while the
rest of the run stays live. Their outstanding requests leave the inbox
and appear as `cancelled` in `humans`. Two answers may receive distinct
receipts before a quorum closes a branch. Both keys still identify their
original submissions. Only a consumed decision can advance its branch.
An elapsed deadline on an already stopped approval never publishes a
second result. Recovery checks the matching physical stop before allowing
the other branches to continue.

Retain the returned `receipt.identity.systemStartId` and the returned `source`.
Replace `SYSTEM` and `SOURCE_OBJECT` below with those actual values. Never invent
snapshot identities, human request ids, revisions or decisions.

```text
{"op":"inspect","query":{"systemStartId":"SYSTEM","source":SOURCE_OBJECT,"snapshotId":null}}
{"op":"verify","query":{"systemStartId":"SYSTEM","source":SOURCE_OBJECT}}
{"op":"changes","query":{"systemStartId":"SYSTEM","source":SOURCE_OBJECT}}
{"op":"usage","query":{"systemStartId":"SYSTEM","source":SOURCE_OBJECT}}
{"op":"subscribe","query":{"systemStartId":"SYSTEM","source":SOURCE_OBJECT},"after":CURSOR_OBJECT,"waitMs":25000}
{"op":"capabilities"}
{"op":"capacity"}
{"op":"session","systemStartId":"SYSTEM","activationId":"ACTIVATION"}
{"op":"response","systemStartId":"SYSTEM","activationId":"ACTIVATION"}
{"op":"humans","scope":{"systemStartId":"SYSTEM","source":SOURCE_OBJECT}}
{"op":"answer","input":{"scope":{"systemStartId":"SYSTEM","source":SOURCE_OBJECT},"requestId":"ACTUAL_REQUEST","expectedRevision":"ACTUAL_REVISION","answerId":"review-1","answer":{"kind":"decision","decision":"yes","comment":"Reviewed the exact command and file grant."}}}
{"op":"stop","systemStartId":"SYSTEM","requestId":"stop-1"}
{"op":"quit","approved":["SYSTEM"]}
```

`changes` returns the initial snapshot and a cursor. Send this exact cursor
in `after` to read the next page. `subscribe` has the same output. It waits
for one page or a heartbeat (default 25 seconds, maximum 30 seconds).
Send a new command after each reply. A missing cursor always requests an
immediate snapshot. When `hasMore` is true, the next call returns without
waiting. See [Following a run](#following-a-run) for rotation and resync.

`verify` compares the retained flow, handoffs, agent work and human clock
journals in a single SQLite read transaction. Use it on demand, since the
cost grows with the full history. The reply includes the selected scope,
flow revision and workflow verdict. Its separate `status` means the following.

| Status | Interpretation |
| --- | --- |
| `consistent` | The retained evidence checked by replay agreed in this snapshot. |
| `unsettled` | A mismatch was observed while work or settlement could still be active. A verdict can precede the final clock acknowledgement. Check again after settlement. |
| `diverged` | A mismatch remained on a terminal run after supervision ended. Preserve the directory and investigate before further use. |

`difference` is null on agreement. Otherwise it names the first area,
one of `capture`, `flow`, `work`, `effect` or `human`. The report omits
comparison values and transcripts. A foreign snapshot or an unreadable
projection fails the command. Verification neither executes tools nor
attests to external effects, provider identity, checkpoint contents or
authority to resume. See the [offline verifier](#retained-work-tickets-and-decisions)
for the scope of the comparison and detailed diagnostics on a quiesced copy.

`capabilities` lists the session operations of registered adapters in
`harnesses` and the operator opt-ins in `allowedHarnesses`. Use `preflight`
for a specific workflow. `session` reads an activation's captured profile,
instance, prior activation, delivery, phase, operator state, response and
checkpoint eligibility. It does not expose a credential or a remote session
handle. Older captures can have a null profile. See the
[session contract](../../docs/harness-sessions.md).

For `session` and `response`, choose an `inspect` item with
`kind: "activation"` and a non-null `value.agent`. Use `value.id` as
`ACTIVATION`. Approvals, joins, waits and compositions have no agent session.
The session reports the AgSDL work failure as `failureCode`. A standalone
host can also retain an optional `executorFailureCode`, for example
`CLI_HARNESS_FAILED`. A `diagnostic` notification with an activation ID
signals that the code has been recorded. Read the session after the work
has settled. The host limits this extra write to 100 ms. Missing diagnostics
leave the work result and replay unchanged. The fixed categories on the
server's stderr can help trace failures at earlier execution stages.

`response` returns the accepted reply of an Argentic, Codex, Claude Code
or OpenCode activation without its progress messages. The `workText` field
in `inspect` joins every visible message of the work.

```json
{"result":{"response":{"finishedBy":"turnEnded","results":{},"text":"coast-37"}}}
```

`finishedBy` is `turnEnded` or `submit`. Each value in `results` is a JSON
document encoded as a string, so parse it separately. `text` is null when the
accepted turn was silent. `response` itself is null while the activation is
unfinished, and after a failure or a cancellation. The conditions and errors
follow [`Host::read_response`](#reading-the-accepted-argentic-response).
An older Codex transcript without unique proof of the final message can
return `ARGENTIC_RESPONSE_INCOMPLETE`.

Read every human request before answering. For Claude Code and OpenCode
tool approvals, parse the request's `flowJson` and inspect its
`content.actionJson`. The legacy top-level `content` can contain an empty
question. Native action approvals use `decision` with `yes` or `no`.
Ordinary flow choices use `{"kind":"approval","choice":"yes","comment":"..."}`.
The host checks the title, description, choices, message, visit and deadline
against the captured approval and its Start. If these disagree, `humans`
keeps the request visible with unavailable content and no choices. A new
answer fails with `CORRELATION`, and restart cannot adopt the run.
Each submitted flow decision must match the resolution in its original
clock receipt. A binary decision or a protocol question must match its
opening ticket before the host presents it or records a submission.
If these checks fail, the row reports `status: "unavailable"` and omits
`flowJson`. Do not infer a choice from that row.

For a new answer, the host checks the retained capture, plan, current
flow state and evidence for the selected request. It does not scan every
past event and settled effect. A submission can therefore succeed even
when an unrelated historical record is damaged. Run `verify` to check
the retained journal.

Question answers use `{"kind":"question","answerJson":"..."}`. These are person
submissions, not callbacks authorizing a physical response. The engine correlates
and consumes them under its existing guards. A final result is validated by the
work controller; the operator has no command to forge an agent result.

Supply `answerId` to make a submission retriable. In Rust, set
`HumanSubmission::answer_id` to `Some(key)` or use `None` for the previous
behavior. Keys are scoped to a run. Reuse the same scope, request ID, revision
and answer to recover the original receipt, including after the request
closes or the host restarts. Keep the same encoded `answerJson` on a retry
of a question. Reusing the key for a different payload returns `CONFLICT`
at `answerId`. Receipt lookup, replay and recovery check the original
submission, including the request and its source. A mismatched receipt
returns `CORRELATION`. Only an open request accepts a new answer. Earlier
hosts could record a second submission at revision one and reject it
during arbitration. Its original receipt remains retrievable, while
`humans` shows the accepted answer.
The receipt attests durable submission. Read `humans` to
check the outcome. An application-owned `Engine` pool needs the
[answer ID table](assets/schema/human_answer_ids.sql) in its own migration
history before accepting keyed submissions.

`inspect` and `humans` accept the returned `nextPage` as `continuation`. Revisions
and scopes must still match. Pass the entire continuation unchanged.
`inspect` returns up to 100 items per page. Valid continuation offsets are
positive multiples of 100 below the total item count. A legacy unversioned
AgSDL 0.3.0 cursor can also request page one at offset zero until the host
records an interruption. Restart at the
first page on `CONFLICT` or if a human cursor predates this host upgrade.
`deliver` accepts the existing `DeliveryRequest030`
contract from `api`.
`shutdown` has the same `approved` list as `quit` but keeps inspection available.

Ctrl-C or SIGTERM on Unix can interrupt an in-flight command. If its result
is ready, the host queues the regular response. Otherwise it queues an
`interrupted` response before draining. It includes the operation and any
`systemStartId`, `requestId` or `deliveryId` supplied by the command.

```json
{"interrupted":{"op":"start","outcome":"uncertain","requestId":"start-1"}}
```

Treat `interrupted` or a missing command response as an uncertain outcome. A
Start past the commit boundary keeps its worker through commit and supervisor
attachment. After reopening the same data directory, call `lookupRun`
with the original Start `requestId`. A matching record
contains the committed receipt. If you re-send the identical Start with its
original `requestId` under the same source, workspace and permissions, the
host returns the committed receipt without starting another run. For an
answer, inspect the human request and its revision before submitting again.
For a delivery, call [`lookupDelivery`](#looking-up-a-message) with the original
run and key. For an operator action, inspect the run and correlate the
retained state with the original operation.

Disconnect drainage records describe host shutdown. A standalone
`{"drained":true}` confirms that the host drained and closed. All shutdown
output is best effort. After successful drainage, the host allows one second
to write its final stdout record, including the response to `quit`. Read
complete newline-terminated records and discard any trailing partial line
at EOF.

Wait for successful drainage to confirm physical termination. Retry the same
retirement after a Stop or shutdown waiter deadline. Once shutdown starts,
admissions stay closed and physical owners stay attached while drainage
is in progress. On disconnect, the host refreshes the active run inventory if a
concurrent Start changes it. Three successive inventory changes report
`SHUTDOWN_ACTIVITY_UNSTABLE`. The CLI allows up to 10 seconds per attempt.
It retries timeouts because retirement can wait on engine deadlines such as a
60 s remote MCP call. After the first hard error it waits 250 milliseconds
before retrying, and after the second it waits one second. Retry errors carry
`retryingDrain: true`. At the five-minute deadline or after the third hard
error, the CLI emits a final `DRAIN_FAILED` record with the cause and
`retryingDrain: false`, then exits with status 1.
Reopen the directory to fence old owners and inspect interrupted or
uncertain work. Further Ctrl-C and Unix SIGTERM signals leave the bounded
drain in progress.

A command line over 8 MiB, an unreadable stdin or a failed signal listener
closes input and drains owned runs; the host first writes an `error` record
with `INPUT_LIMIT`, `INPUT_ERROR` or `SIGNAL_LISTENER_FAILED`.

Native diagnostics go to stderr through a bounded queue and a detached writer,
so a stalled stderr reader never holds up work, cleanup or shutdown. Lines
that do not fit the queue are dropped and counted. The binary calls
`standalone::flush_diagnostics()` after drainage, which waits up to 100 ms and
writes `{"kind":"argentic.diagnosticsDropped","count":N}` when lines were lost.
Other embedders get that flush and count only if they call it before shutting
down their Tokio runtime.

Rust embedders can opt in to file publication reports through
`HostContext::with_argentic_publication_reports` or its `standalone::Host`
builder. The channel receives the run and activation identifiers with the
screened report after the Argentic workers join, including after Stop.
The host should restrict access to these reports because they can contain
workspace paths. Delivery is best effort. A full or closed channel does not
delay Stop. The report is diagnostic evidence and does not authorize replay.

`--retain-checkpoints` or `standalone::Host::with_argentic_session_checkpoints`
opts into staging
conversation history for completed continuous Argentic work in the private
engine database. Each row carries the source run, activation, instance
and owner identifiers. Staging the newest point in an instance also
releases the previous copies of its transcript in the same transaction.
The older rows retain continuity evidence. Start restores a transcript
only on explicit request and with an accepted terminal result.
`standalone::Host::read_argentic_session_checkpoint` reads a point selected
by run and activation. It requires the same captured source, an accepted
successful result with a confirmed physical join, and no active physical
work in the source run. A newer started work on the same instance makes an
older point ineligible. The returned transcript is private workspace data.

For a new run seeded with that conversation, use the two IDs of a
`session` with `checkpoint: "retained"`. Supply a new request ID and a new
entry delivery ID. The operator protocol accepts this reference only.

```json
{"op":"startFromCheckpoint","requestId":"follow-up","entry":{"deliveryId":"entry-2","messageJson":"{\"prompt\":\"Review the updated draft.\"}"},"checkpoint":{"systemStartId":"SYSTEM","activationId":"ACTIVATION"}}
```

The new run starts at its entry. The first matching continuous Argentic
instance receives the earlier history. Its source, permissions, workspace,
approved policy bytes and provider catalogue must still match. Before
admission and again before use, the host replays the source flow and agent
work and checks the transcript against the originating attempt. An interrupted
source may still have outstanding human clock work. No human authorizations
are imported.
Legacy single-work records without a digest retain their earlier eligibility
checks. The executor verifies the live provider binding before sending history.
An exact retry returns the new run's receipt. Changing the checkpoint under
the same request ID returns `CORRELATION`. Neither this command nor
`--retain-checkpoints` enables automatic restart. `--resume-after-restart`
also enables retention. A workflow with durable waits cannot import a
cross-run checkpoint. See [restart eligibility](#recovery-after-a-host-restart).

`standalone::Host::read_agent_mcp_http_intents` reads unsettled HTTP
tool dispatch intents for a run belonging to the current source. Each
record contains the activation ID and a host-generated attempt ID. The
host commits the intent before handing off the HTTP body. It clears the
intent on a correlated terminal response or when it can confirm the
request was never handed off. An intent marks a possible delivery. A
crash can leave one before the first byte is sent or after a reply that
the host did not record. Runs from before intent recording may lack
evidence. The result carries no permission to replay the tool and
contains no tool parameters or remote credentials.

### Looking up a message

`lookupDelivery` takes the same `query` as `inspect` and the exact
`deliveryId` used for `deliver`. Each key is local to one run and contains
1 to 128 UTF-8 bytes. Whitespace and Unicode normalization matter.
Use `lookupRun` for the initial Start, including its entry.

```json
{"op":"lookupDelivery","query":{"systemStartId":"sys","source":{"owner":{"projectId":"project","planId":"plan","branch":"main"},"revision":"1","sourceSha256":"sha"},"snapshotId":"snapshot"},"deliveryId":"message-1"}
```

The read works after shutdown and reopening. It never submits a message or
releases a hold. A null `delivery` means the read snapshot contains no accepted
delivery for that key. A simultaneous send may still commit. To retry a send,
repeat the entire original request, including the exact `messageJson`.

The outer `revision`, `verdict`, `stopping` and `terminationUncertain` describe
the run at read time. The host includes `paused` and `stopAttested` when true.
The nested `delivery` identifies the original `eventId`, `acceptedRevision` and
`activationId`. It reports the agent, instance, mode, sequence, phase and
statuses without disclosing the message or the answer. The host checks this
delivery against its retained evidence in one read transaction. Use `verify`
for a full replay.

- `admitted` records a handoff for a separate mission. It cannot confirm
  receipt by a provider.
- `consumed` means the mission returned a result or the steer was confirmed.
  A failed mission also has a result. Check the verdict separately. An operator
  attestation can coexist with `terminationUncertain` after a restart.
- `targetActivationId` records the intended recipient of a steer. Only
  confirmed steering sets `steeredInto`. A fallback can start a separate
  mission and retain the original target.
- `steerFailure` reports a failed attempt. After Stop, a late confirmation
  or failure remains visible through `lookupDelivery`, `inspect` and `session`.

## AgSDL 0.4.0 delivery and cancellation

A graphless Start has no entry. It can wait for the first `deliver` while
occupying a run slot. Stop can cancel it before any message arrives, even
while paused. A server shutdown reports unfinished runs as interrupted.
After delivery, the run ends when its remaining work finishes.

New graphless plans record `macro-agsdl-runtime/030.3` so replay can
distinguish the old Stop rule. Previous versions could leave a Stop
pending forever before the first delivery. Startup fences those empty
runs as interrupted and preserves the original journal. Retrying a recorded
Stop key confirms that no work remains, including for aliases of the
original Stop. The run stays interrupted and accepts no new Stop key.
Startup also interrupts older idle runs with no Stop, which the new host
cannot safely adopt. Use a new Start key to open a new run.

An accepted steer remains pending until the adapter proves receipt by the
target work. A confirmed message is reported as delivered. Definite
non-receipt after the target becomes unavailable returns the message to the
queue in arrival order. Lost or expired evidence produces `STEER_UNCERTAIN`
on the sender path. Inspect the destination activation's message for
`targetActivationId`, delivery statuses and `steerFailure` when present.
For new work, `delivered` requires the durable executor handoff. For a
steer to existing work, the Codex RPC reply leaves receipt pending until
the matching input notification arrives or the evidence deadline expires.
A hold can commit while an admitted steer is awaiting confirmation. The
receipt retains the checkpoint where the provider send was admitted and
the later checkpoint where the host recorded the outcome.

Use a unique `requestId` for each Stop in the entire data directory, even
after a restart. Retrying the same ID for the same run retrieves its Stop
state. Reusing the ID on another run returns `CORRELATION` at `requestId`
and leaves that run untouched.

A 0.4.0 `stop` response with kind `requested` acknowledges a durable whole-run
stop. Poll `inspect` for `stopping: true` while the executors are still
terminating. The terminal verdict is `cancelled` after physical confirmation.
The stop withdraws queued work and closes human requests when it commits.
Late evidence of receipt before the stop is retained for reporting.
Codex notifications identify a turn and message. An observed turn end while
the recipient still counts can establish the timing of a later confirmation.
When the first usable evidence comes after a committed exclusion, the
identifiers alone leave receipt timing uncertain.
After the turn ends, the runtime gives the app-server up to two seconds to
report a pending receipt, within the steer deadline. This observation uses
none of an accepted result's machine-time budget. The runtime still joins
the process and its descendants before routing the recipient's result.

## Operator controls for AgSDL 0.4.0

These controls also apply to 0.5.0, 0.7.0 and the run-input prototype.
Check the captured `session.capabilities.operatorHold` and the capabilities
of all executors in the run. Claude Code, OpenCode and runs equipped with
MCP servers cannot be held.

The Rust embedding API is `Engine::control_run(&self, pool: &SqlitePool,
request: OperatorRequest) -> Result<FlowReceipt030>`. The standalone
`Host::control_run(&self, request: OperatorRequest)` returns the same
receipt. Supply the exact scope from `inspect` and a request ID. Each
distinct action gets a new ID. Retrying the same action and ID under a live
owner returns its original receipt. After reopening a completed run there
is no active owner. A control command can return `RUNTIME_UNAVAILABLE`.
Use `inspect` to consult the retained outcome. Before dispatch resumes after a lost commit
acknowledgement, the supervisor checks the exact durable control or delivery
event. Changing the action under that ID returns `CONFLICT`. An
`OPERATOR_TRANSITION` response means the action cannot
run in the current state.

The JSON-lines command is `controlRun`. Its input is an `OperatorRequest`
with `scope`, `requestId` and `action`. The action takes one of these forms.

```jsonl
{"kind":"interruptWork","activationId":"ACTIVATION"}
{"kind":"resumeWork","activationId":"ACTIVATION"}
{"kind":"pauseRun"}
{"kind":"resumeRun"}
```

- **Interrupt.** Use the current activation ID from the instance projection.
  The receipt records the request. Display `operatorWorks[activationId].kind`
  as `holding` until the executor confirms the hold, then `held`. The
  activation stays open and retains its machine-time budget, conversation
  and remaining corrections. Codex interrupts its current turn.
  An automatic plan reported before Codex
  confirms the turn ended carries over to the continued work. An action
  approval for the interrupted turn closes. The journal retains a recorded
  answer or a timeout reached at the hold and records when the turn closed
  before delivery.
  Any effects already committed remain in place.
- **Native Argentic.** A request or tool already admitted can finish. At the
  next safe boundary the harness waits before a new tool, completion check
  or HTTP attempt, including a retry. The hold suspends the active turn
  deadline. A pending plan review remains visible and can be answered or
  expire. Its decision takes effect after release. An individual interrupt
  also holds a final answer. A run pause alone allows a result needing no
  further checks to finish with routing deferred until resume.
- **Resume an agent.** Once held, use `resumeWork` to continue on the same
  conversation. A person can also use the existing `deliver` operation on a
  held shared or named instance. A `steer` attempts receipt by the continued
  work through the ordinary steer evidence path. A `queue` releases the hold
  and appends the message in arrival order for its own work. In a flow,
  external messages require an exact held instance. For an instance created
  with `instance: "new"`, use `resumeWork`.
- **Pause a run.** `paused: true` means the dispatch gate is closed.
  Admitted agent work goes through the same `holding` and `held` states.
  Starts, new deliveries, and routes wait. Flow approvals still accept
  answers and expire on their original deadlines. To warn about expiry,
  read pending `flowChoice` requests in `humans` and use the available
  clock's `openedAtMs` and `timeoutMs`. An approval outcome can appear
  while its route is pending. An admitted host call cannot be suspended by
  this API, so Pause returns `HOST_CAPABILITY` while one is active.
- **Resume a run.** Call `resumeRun` once its turn interruptions have been
  confirmed. This releases the held agents and the deferred dispatch work.
  A steer known to have fallen back joins the waiting queue in its original
  arrival order. Deferred failures retain the evidence used to evaluate
  their routes and joins. Individual resume commands are refused while the
  run is paused.
- **Stop.** Use the existing whole-run Stop for a paused run or a run with a
  held agent. It discards pending dispatch, records any unevaluated clock
  ticket or pending machine deadline it supersedes, and continues native
  termination until physical confirmation. A superseded deadline stays in
  history and produces no timeout result. Results committed before Stop keep
  their clock retirement in the same transaction.

Operator transitions and clock changes are journaled. When the host restarts
with Codex work on hold, `inspect` reports `verdict: "interrupted"` for that
run. Each retained hold has `kind: "interrupted"`
and `code: "INTERRUPTED"`. `interruptedWhilePaused` records a pause at
the restart boundary. The work-level code is a host status. The whole-run
AgSDL recovery outcome follows no normal or error route and creates no
step failure. If a clock ticket was outstanding, fencing retains its exact
identity and digest for replay without applying its output. A previously
committed Stop keeps its existing recovery rules. For pending native approvals,
see [recovery after a host restart](#recovery-after-a-host-restart).

## Storage, API and limits

`standalone::Host::open_with_options` acquires an exclusive OS file lock.
If the caller drops the host while a supervisor is still running, the
supervisor retains the lock until it finishes. Call `shutdown` and `close`
to release ownership explicitly. The host opens a new engine-only database
or validates and upgrades an existing
standalone database before fencing earlier owners. `sqlite::memory()` uses
the same migration sequence in an independent in-memory pool with
database-level locks. The bundled SQLite `memdb` VFS defaults to a 1 GiB limit
per database. Writes that exceed it fail with `SQLITE_FULL`, reported by the
runtime as `STORAGE`.
Application-owned pools and Macro keep their own schema lifecycle.

### Recovery after a host restart

If a standalone client loses a Start reply, it can retry after reopening
the host. Use the same request ID, source, entry and optional session
checkpoint, with the original workspace and permissions. The host returns
the committed receipt, including its original run ID. It creates no work
on this path. Use `inspect` to read the current verdict.

By default, an unfinished run reports `verdict: "interrupted"` in `inspect`
after a crash. The `runs` list reports `interrupted: true`. This applies to
AgSDL 0.3 even with `--resume-after-restart`. Use the run verdict to stop
polling. Activation details retain the last committed phase, which can still
be `running`. An interruption invalidates earlier `inspect` cursors even if
the flow revision is unchanged. On `CONFLICT`, restart at the first page.
`terminationUncertain` indicates that activity may have
survived the interruption. A remote MCP question whose answer was sent without
a confirmed response stays reserved; while its call's termination is uncertain,
the human projection reports that request as `uncertain` with
`phase: "afterResolution"` rather than `resolved`.

Use `--resume-after-restart` with stdio or the Unix server, or
`Host::open_resuming` in Rust, to
resume eligible runs in editions with the 0.4 flow model. The source, workspace
and exact approved policy must match the Start capture. A pending authored
approval keeps its request ID, revision, choices and original deadline. Time
spent offline counts toward that deadline. The new owner restores the local
waiter and evaluates any outstanding clock ticket.

An AgSDL 0.7.0 `wait` records its absolute UTC deadline at entry. Read
`waitDeadlineMs` on the waiting activation in `inspect`. The branch keeps
its graph concurrency slot and releases the executor. Time offline or
paused counts toward the deadline. The host can wake an overdue branch
once the run resumes. Stop cancels it. The [wait guide](../../docs/wait-runtime.md)
details joins, composition and recovery evidence.

In this wait profile, built-in Codex, Claude Code and OpenCode agents may
use `"instance": "new"` on each external step. The host verifies completed
missions and their physical termination. Subsequent steps get fresh
instances. An unfinished external delivery or an uncertain effect blocks
recovery. No profile restores a live CLI conversation.

The same graph can use multiple native Argentic conversations and fresh
Argentic instances. The host restores each shared or named conversation
from its own latest verified history. Fresh instances contribute only
their results and spending. Use the built-in adapters to enable this
profile. The resolved plan must contain a wait.

For both fresh and continuing agents, a restart can complete the local
route calculation after a joined result, including one relayed by nested
compositions or deferred by a pause. The exact preparation must still be
pending with no previous claim or content read. Recovery matches every
retained agent source to its original work, even if a later turn in the
same conversation has already produced a newer checkpoint.

If the plan includes a fresh Argentic instance or several distinct native
conversations, the host records one private budget receipt per successful
Argentic activation. Each writer samples the shared allowance under the
SQLite writer lock, so the order of agent starts and physical ends can
differ. An intermediate receipt may have no balance while another request
is reserved. Resumption requires a receipt for every admitted Argentic
work and a final balance under the original request limit. The host
restores remaining requests and charged tokens once for the whole run.
Public `usage` counters never supply this balance. `verify` replays public
journals. The host checks private budget receipts during recovery.

The host considers candidates in committed Start order. With `--limits` or
`Host::with_limits`, a [capacity check](#concurrency-and-delivery-limits)
can refuse the entire open before any transfer. The original individual
Rust setters interrupt runs beyond the configured ceilings. The host loads
a list of row IDs, then decodes one capture at a time. It computes the capture
digest before taking the SQLite write lock and verifies both the digest and
the exact capture inside the ownership transaction. The ID list and prepared
executors still grow with the number of runs.

Runs with uncertain outbox effects, reserved answers, live agents or Calls,
or pending route work that needs its original owner still interrupt. The host
can resume a native approval after one or more successful Argentic activations
on the same shared or named instance. Opening with restart enabled retains
private session checkpoints. Rust hosts can also retain them in advance with
`Host::with_argentic_session_checkpoints`.

Before transferring ownership, the host checks each activation's admission,
permissions, settled handoff and accepted result with joined descendants.
In the same transaction, it replays the flow and the human clock, even
when the approval precedes all agent work. Replay checks the entry message
against the Start capture, the timing and delivery of past decisions and
the evidence for activations whose conversation payloads have been retired.
A missing journal or a divergent receipt prevents adoption. A long history
can delay readiness. The host holds the exclusive host lock throughout
startup, but defers acquiring the SQLite writer until the first ownership
change. If another connection commits during replay, SQLite refuses to
promote the stale snapshot. Opening fails with `STORAGE` and that run keeps
its previous owner. If a final clock ticket is pending, the host checks
the exact reservation and computes its outcome without committing it.
Only the new owner can finish the pending operation after transfer.
Within each continuous Argentic instance, the previous work must have
ended before the next started. Only native approval waiters may still have
active handoffs. The host checks the captured Argentic harness version,
configuration and provider credential before restoring a history. Older
rows retain only evidence of continuity. For a single continuous Argentic
conversation, the latest history still carries the budget.

Finish active Argentic runs before replacing the harness. A version
mismatch can interrupt recovery of a previously admitted work even when
both versions fall within the module's supported range. Before upgrading,
stop the host and back up its entire private data directory.

Recovery interrupts the run if a checkpoint is missing, the latest budget is
absent, or a run with several activations lacks the digest binding the latest
conversation and budget to the final attempt. Older single-work checkpoints
with a budget remain eligible. Agent work after a cross-run checkpoint
import prevents recovery. Outside the 0.7.0 wait profile described above,
a fresh Argentic instance, multiple Argentic instances or a CLI handoff
interrupt the run even when the agents have finished. Starts
captured before the approved policy digest was recorded also interrupt. The
published `restart-resumes-run` scenario requires live Call resumption and is
skipped. The [subprocess regression](tests/host_restart.rs) covers native flow
approvals. A graceful shutdown still issues Stop.

#### Restart cost

On a shared Linux ARM64 host, loading captures individually reduced median
peak RSS at readiness from 83,668 to 65,244 KiB. This compared the debug
build at `24f3e2d` with the capture-loading change alone, alternating three
opens each. The fixture started 24 one-day approvals on the same 0.4 document
with a 256 KiB text resource (12,861,672 bytes of Start captures in total).
Each open used a fresh copy of the killed host's database and adopted all
24 runs. Peak RSS came from `VmHWM` at the stdio ready message.

A separate experiment varied the number of completed Argentic activations
on one named instance before a one-day approval. Each activation submitted
one result through a simulated Chat Completions server. The host was killed
at the approval. Both transaction modes used the same saved databases and
loaded captures individually.

| Activations | Longest writer hold, immediate | Longest writer hold, deferred | Time to ready, immediate | Time to ready, deferred |
|---:|---:|---:|---:|---:|
| 1 | 117 ms | 39 ms | 260 ms | 307 ms |
| 8 | 277 ms | 43 ms | 365 ms | 429 ms |
| 32 | 1,193 ms | 36 ms | 1,328 ms | 1,167 ms |

Each cell is the median of three fresh opens with `--resume-after-restart`.
Separate traced opens measured the longest exclusive lock interval on byte
120 of `engine.sqlite-shm` up to readiness using `strace -f -ttt -y -e trace=fcntl`.
Untraced opens measured process launch to ready. Tracing adds overhead and
machine load varied. These debug measurements illustrate writer occupancy.
They do not predict production latency. Replay still processes the full history.

#### Stop recovery

A durable whole-run Stop survives restart in editions with the 0.4 flow
model. On open, the host rechecks Starts that never crossed the executor
boundary, local approval waiters and Calls with retained physical-end
evidence. Retrying Stop with the original request ID checks the evidence
again. A Call handoff without a persisted `notStarted` receipt or physical-end
proof remains uncertain.

The private `engine_flow030_call_recovery` table associates the retained
Call ID with its local process identity or with the MCP server, session ID
and JSON-RPC request ID recorded before dispatch. Treat session IDs as
private. Only a committed `transportJoined` record can settle a reopened
stdio MCP Call. For HTTP MCP, session closure alone leaves detached
tool execution uncertain.

The Linux native process supervisor can leave a witness after reaping the
command and all its descendants. The host writes witnesses in `call-reap/`
under its private data root. Both directories must be owned by the host
user with mode 0700. The host refuses a witness directory that overlaps any
granted write scope. Embedded hosts can supply the private root with
`HostContext::with_private_data_root` on Linux. Without that setting, native
command recovery relies on a committed transport join. A PID, missing
marker or pre-ledger witness written alongside the workspace provides no
physical-end proof. Native command qualification and sandbox checks still
apply. Witnesses are removed after the physical-end proof is committed,
including cleanup after reopening.

A retained Stop that fails correlation or ownership checks goes into
quarantine. Other runs can still recover. Stop and recovery refuse to act on
the quarantined run, which remains inspectable with uncertain termination.
The report `{"kind":"argentic.stopRecoveryQuarantined","count":N}` goes to
stderr on open. Recovery can settle some activations before quarantining
the run. A database-level read or write failure still aborts open.

When inspection reports `stopping: true` and `terminationUncertain: true`,
an operator who verifies the executor outside Argentic can record a
disposition with `Host::resolve_stop` or the equivalent stdio command.

```json
{"op":"resolveStop","input":{"systemStartId":"RUN","stopRequestId":"ORIGINAL-STOP","operator":"ops@example.test","attestation":"The executor administrator confirmed that the request ended."}}
```

The operation requires the original durable Stop from a previous host and
tries physical recovery first. It refuses the attestation if recovery settles
the Stop. A trusted caller may close a quarantined incident if the original
Stop still correlates. The quarantine remains recorded. The caller supplies
its own `operator` identifier and is responsible for authenticating operators.
The resolution is a trusted local record outside the replay-verified chain
and offers no tamper evidence.

Identical input returns the same receipt. A conflicting attestation is
refused. Subsequent inspection shows the attestation in `stopResolution`
and `stopping: false`. `terminationUncertain` still reports the absence
of native proof and the AgSDL verdict stays unset. Retrying a Stop outside
quarantine returns `operatorAttested` if it has a resolution.

Lower-level integrations that own an exclusive database can fence old owners
with `api::interrupt_previous_runs` and call `Engine::recover_pending_stops`
on open. Application-owned pools must apply the DDL for
[Stop quarantine](assets/schema/stop_quarantine.sql),
[Call recovery](assets/schema/call_recovery.sql) and
[Stop resolutions](assets/schema/stop_resolutions.sql) before using these APIs.
Run history and projections remain available for 0.3.0 databases.

<a id="recovering-an-entry-call-route-in-an-embedded-engine"></a>

### Recovering a direct Call route in an embedded Engine

An embedding can opt into `Engine::recover_call_routes` at exclusive startup.
In editions using the 0.4 flow model, the run must begin with one or more
direct Calls linked by single-target routes. The last Call must select one
normal route to a fixed step, with no attestation yet. Two crash points
are eligible.

- At `call.terminal`, the flow already has the Call result and its pending
  route. Recovery keeps the original terminal receipt.
- At `call.received`, the last Call must be a direct HTTP MCP tool with a
  durable raw response and a matching native transport join. Recovery can
  finish normalizing that response and apply its result to the flow.

Each Call keeps its original ID, owner, generation and physical receipt.
The new owner prepares the pending route and admits subsequent work under
its own generation. Another crash at either boundary can be recovered
again, including after further Calls have finished.

1. Acquire exclusive ownership of the database and exclude the previous
   process. Apply the startup migrations above plus
   [previous owners](assets/schema/previous_owners.sql) and
   [owner retention](assets/schema/retain_previous_owners.sql).
2. Reauthorize the exact Start captures against the current source, workspace,
   policy, harnesses and execution limits. A database row alone does not grant
   permission. Pass the approved slice, host context, stream tasks and current
   action policy to `recover_call_routes` on a fresh Engine before admitting
   Starts. This single startup call includes fencing and Stop recovery.
3. Inspect the returned run identities with `runtime_projection`. The list
   records supervisor attachment. Runs can still fail or be stopped. If startup
   returns an error, discard that Engine and reopen under exclusive ownership.

The engine checks current workspace grants, the exact capture and the native
capabilities required by the compiled plan. Unused compositions impose no
additional transport requirements. For every Call it verifies the handoff,
transport join, terminal receipt and owner history. For each consumed route
it recomputes the preparation and checks the source attestation, settlement, occurrence and
next Start. No completed Call is launched again. The engine reconciles clock
retirement and verifies flow, work and clock replay before dispatch. HTTP MCP
still requires the embedding's authorizer for each new connection.

For a received Call, the native transport records `receivedSha256` in
`engine_flow030_call_recovery.executor_json` when it commits
`transportJoined`. The digest covers the attempt, prepared request and
typed response including the join receipt ID. Startup also checks the
captured server and exact JSON-RPC tool request ID. This detects a swapped
or damaged response under the existing trusted database assumption.
It provides no protection against a writer that can replace both records.
No additional migration is required. Older raw responses lack this binding
and cannot resume. Existing terminal receipts remain eligible.

The engine first replays the retained flow, work and clock journals. It
runs only the pure native normalizer under the fresh lease, without opening
a session or resending the tool request. Only a completed result with a
normal route qualifies. A tool's `isError` can select a normal failed
outcome. Startup charges downtime against the original `timeoutMs` or
recorded host budget, measured from the handoff. The Call clock must
still be active and within budget when retirement is reserved. Recovery
refuses a clock that moved backwards, an unresolved clock ticket, a
timeout cause or a diagnostic.

One transaction publishes the terminal receipt and flow event, reserves
clock retirement, verifies the resulting route sequence and transfers
ownership. A refusal rolls back those changes. If SQLite skips a required
write to the receipt, flow journal, clock or ownership records, startup
returns `STORAGE` and rolls back the transaction. A crash after commit leaves
the ordinary terminal route and its retirement ticket for the next startup.
These guarantees cover engine dispatch. They do not establish exactly-once
execution inside a remote server.

A retained Stop takes priority. Other unfinished runs are interrupted,
including systems missing or repeated in the approved list, active Calls
without a bound response, received commands or stdio Calls, and runs with
fan-out, joins, prior agent or human work, uncertain deliveries or a
partially attested pending route. A transport join or reap witness alone
cannot supply a result.

An explicit permission denial rules out recovery. Other errors from the
policy source stop startup and preserve the original error code. If the
source fails to decode its configuration, repair it and retry with a fresh
Engine. A policy storage error, a failed clock write or a database error
reading the human journal after transfer stops startup with `STORAGE`.
The application can repair storage and retry with a fresh Engine.
A transfer that already committed stays in
the ownership history. The embedded path uses `BEGIN IMMEDIATE` because
the application supplies its own pool and journal mode.

The [subprocess regression](src/engine/host/conformance/call_executor_tests/call_route_restart.rs)
exits three processes in succession at each supported boundary and checks
that a loopback HTTP MCP peer receives each of four Calls exactly once.
The received-response sequence includes a tool error whose `failed` route
is the only path to the next Call. The test also exits during recovery
with retirement pending. The published
`restart-resumes-run` scenario interrupts a still-running command before its
result exists. That case remains unsupported. Standalone Host and stdio
continue to refuse direct Calls.

### Retained work tickets and decisions

The controller appends each event and its receipt to the journal in
`engine_flow030_work_state.state_json`. A reservation records the journal
before that event. A decision records it after the event. In
`engine_flow030_work_events`, the `stateJson` field of `ticket_json` and
`decision_json` can contain plain journal text or one of these strings.

```text
@work-state/1:<UTF-8 byte length>:<standard padded base64 of one zlib stream>
@work-state/2:<UTF-8 byte length>:<lowercase hexadecimal SHA-256 of the journal>
```

Version 2 refers to the live journal for the same system, invocation and
activation. Read both rows in one transaction. Once the journal has an
entry, each append replaces the closing `]}` with a comma, the new entry
and `]}`. To recover a journal of length `N`, take the first `N - 2` bytes of
the live journal and append `]}`. The reader checks the UTF-8 boundary, the
comma or end of the array, the exact length and the digest, including the
closing bytes. The writer keeps journals of at most 128 bytes inline,
including the empty journal.
Legacy text without the exact closing bytes stays inline as well.
If a cold controller normalizes legacy text, the commit preserves the
original bytes in every pending ticket that references the displaced prefix,
including competing reservations.

The reader still accepts independent plain and version 1 records. It bounds
the zlib input and output, checks the checksum, consumes the entire stream
and requires the declared byte count and UTF-8. All formats keep the
8,000,000-byte uncompressed journal limit. No schema migration or additional
table is needed. Keep the work-state row with its history. Older binaries
cannot resolve version 2 references, so restore a pre-upgrade backup before
downgrading.

A retry checks the reserved bytes and revision against the live journal.
A committed duplicate returns its original decision even after later commits.
Check claims compare the full decision state to the current journal.
Commit reconciliation hashes the stored row bytes. Route verification,
terminal settlement and clock retirement still read the attribution, event
and receipt fields directly.

For the standard flow, human and clock checks, call
`argentic_runtime::persistence::replay_verify030::verify_path030`.
This mode checks Start settlement and provider-attempt correlation.

For a work-journal audit, call the following Rust API on a quiesced database.

```rust
use argentic_runtime::persistence::replay_verify030::verify_path030_with_work;

let verdict = verify_path030_with_work(path, system_id, invocation_id).await;
```

Both modes read one SQLite transaction. When the database has a nonempty
WAL, keep its companion files alongside it. The verifier opens a private
copy so SQLite can read the WAL without modifying the source.

The exhaustive mode also compares each agent admission to the retained Start
capture and handoff. For each ticket it checks the authorized input, provider
or control attribution, reserved revision and journal prefix. A fresh
controller per activation reproduces the committed receipts and resulting
journal byte for byte. The verifier compares the final work-state row,
completion-check reservations and recorded check ends, and the flow event
for a terminal work decision. An admission may have no events yet. A pending
ticket has no decision and contributes no transition. Missing rows required
by the retained history produce a divergence, including the event ID for a
ticket or decision error.

When Stop closes the agent mailbox during a completion check, the supervisor
waits for the owned check and its descendants. It records `joinedCheckId`
on the Stop receipt and marks the claimed check `ended` in the same commit.
This confirms cleanup only. It supplies no exit code or successful submission.
The exhaustive verifier accepts this evidence once for the matching activation.
Older receipts without that field can leave a cancelled check `uncertain`.

The verifier uses the admitted options as recorded. Host policy approval,
live ownership, provider provenance, physical joins and check execution still
require external evidence. The verdict reports these limits in
`outsideReplay`. Work replay stores integer row addresses for the selected
invocation and reads one ticket and decision at a time. It loads the live
journal once per activation. The controller dispatches each committed event
once. The verifier compares each restored prefix with the independently
reproduced journal, including a losing reservation at the previous revision.

The retained prefixes now take constant space per row. Normal commits
read no earlier tickets. The controller and the live-state compare-and-swap
still pass the complete journal. Hashing, copying, SQLite writes and exhaustive
replay still process a growing number of bytes per event. Total processing
and cumulative WAL traffic can grow quadratically even when the final file
grows linearly.

The release test below runs one synthetic agent per fresh SQLite file on
Linux arm64. Each visible-text event carries 1,024 bytes, either repeated
`a` or Base64 of 24 distinct SHA-256 digests per event. A submission and
physical end add two decisions. The table compares one run per case with
the version 1 writer at `36bfb6a` and one with version 2. File sizes after
a WAL checkpoint include the live journal, all other tables, indexes and
free pages. Run times cover supervisor startup through inspection and pool
close. Strict replay reopens that file after flow-only replay. Times exclude
compilation and fixture setup.

| Text | Events | File bytes v1 | File bytes v2 | Run seconds v1 / v2 | Strict replay ms v1 / v2 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Repeated | 128 | 4,067,328 | 3,088,384 | 3.03 / 4.56 | 78 / 82 |
| Repeated | 256 | 9,089,024 | 5,591,040 | 6.07 / 9.15 | 199 / 132 |
| Repeated | 512 | 24,043,520 | 10,608,640 | 17.42 / 20.32 | 516 / 455 |
| Varied | 128 | 23,126,016 | 3,088,384 | 4.08 / 4.11 | 100 / 62 |
| Varied | 256 | 83,165,184 | 5,591,040 | 8.86 / 8.36 | 291 / 187 |
| Varied | 512 | 316,469,248 | 10,608,640 | 32.77 / 23.48 | 1138 / 474 |

With either input, ticket and decision bytes in version 2 rose from
779,256 to 1,553,401 to 3,101,691 as the event count doubled. At 512
events the live journal used another 2,017,804 bytes in both versions.
The complete file shrank by 56% for repeated text and 97% for varied text.
At that size version 2 saved 9.29 seconds of run time for varied text
and took 2.90 seconds longer for repeated text. The six cases together,
including both replay passes, used 52.27 seconds of process CPU in version 1
and 44.94 seconds in version 2. These single runs include filesystem and
scheduling variability. The test does not measure peak WAL size or
cumulative disk writes.

A separate run with 1,001 short visible texts produced 1,003 decisions.
The version 2 file used 8,777,728 bytes. Strict replay took 797 ms.

```sh
cargo test --release --locked --manifest-path crates/argentic-runtime/Cargo.toml \
  --lib sqlite_work_journal_growth -- --ignored --nocapture
cargo test --release --locked --manifest-path crates/argentic-runtime/Cargo.toml \
  --lib more_than_a_thousand_work_events_can_complete_and_replay -- --ignored --nocapture
```

On a cold start, the work controller replays the journal and requires each
recorded receipt to match the current engine. An owned attempt can reuse
its verified prefix while the state and controller inputs still match.
A work still running across the upgrade whose journal recorded a receipt the
current engine decides differently (a result nested more than 117 levels or
beyond the `SIZE` bound above, or a transition the current engine stops with
`OUTPUT_LIMIT`) no longer verifies: its next transition is refused by the
work broker, which interrupts the run. No version in the journal proves which
engine wrote it, so replay does not admit it. The previous engine could
accept and close such results, for example about 1.8 MB of plain text, so a
work in progress across the upgrade with such a result is interrupted. The
standalone host records interruption when it reopens a run with a live executor.

Upgrade note for journals written by `629f525`. If the process crashed after
committing a Call's terminal result and before reserving its clock retirement,
replay still reports divergence after upgrade. Current Call settlement writes
the terminal result and its retirement reservation in the same transaction.
Reopening an older journal does not add the missing reservation.

The small embedding API exposes `Host`, `Policy`, preflight, Start, projections,
human submissions, message delivery, Stop, shutdown and close. It keeps the Start
adapter and native capabilities private. Source, policy bytes and workspace
identity are rechecked with retained input guards. Changes are refused until a
new process explicitly approves its inputs. `close` succeeds only after a
successful native shutdown; dropping the host is not a Stop receipt.

### Cross-harness usage

Send `{"op":"usage","query":…}` with the same query as `inspect`. The
[usage guide](../../docs/usage.md) covers counters, confidence and groupings.
Each page includes up to 100 activation details. Pass `nextPage` back as
`continuation` with the original query until `nextPage` is absent. On
`CONFLICT`, discard the pages and start over. The aggregate totals on each
page already cover **all** admissions in that snapshot. Never add totals
across pages. Unknown counters stay null.
The report only attributes amounts supplied by the harness. A missing cost
does not mean a free request. A usage notification can precede settlement.

### Argentic provider usage journal

The `engine_argentic_usage` table in the standalone SQLite store records
usage for native Argentic activations. For Codex, Claude Code and OpenCode,
it retains a single `harness.workUsage` sample summary at sequence zero for
each measured attempt. Its key is
`(system_id, invocation_id, activation_id, attempt_id, sequence)`. For one
attempt, read `entry_json` in ascending `sequence` order.

Each entry has `v: 1`, a `kind`, and a `usage` object.

- `argentic.providerUsage` describes a turn, summary, review or delegate
  request. It includes the provider's reported prompt, completion, cache
  and reasoning token counts when available. `chargedTokens` is the
  amount charged against the work ceiling, including cached input or the
  estimate used when the provider did not report usage. The entry also
  records the output cap, latency, wire attempts, retries, fallbacks,
  delivery, finish reason and failure.
- `argentic.workUsage` contains the final work totals for charged tokens,
  cache reads and creation, and wire attempts. It includes remaining work
  budgets and cumulative run totals. A `failure` of `workRequestLimit`
  identifies the per-work ceiling. `runRequestLimit` identifies the shared
  run ceiling.

The journal stores counts and status fields. The host retains its rows with
the work admissions in the database, with no automatic expiry. It queues
up to 64 provider entries per attempt in order and reserves one additional
slot for the final work total. A burst can leave gaps in the provider rows
without displacing the total. The reservation only guarantees queue space.
Each write has a three-second timeout. At normal work end
the entire queue gets up to three seconds to drain alongside physical
cleanup. Stop limits drainage to the earlier of the remaining cleanup
deadline and one second from the start of the flush. If Stop arrives after
that second, the host stops waiting immediately.

The final work row records `cancelled` when Stop interrupts a provider stream.
Sequence numbers start at zero and are assigned before enqueue. Check for
gaps and a missing final work row. A full queue, storage error, timeout or
stopped writer emits `argentic.usageJournalUnavailable` on stderr with the
attempt and sequence number. A timed-out insert may still commit in SQLite.
Match diagnostics against retained rows before counting losses. In-memory
budgets are enforced independently of the journal.

### Upgrade standalone storage

Drain and close the current host and back up the entire private data directory
before opening it with a new binary. Opening `post-042` validates the complete
DDL of the baseline and any previously installed optional groups. The host
records recognized groups without rebuilding their data, installs missing
groups in migration order, and backfills human request counts from retained
requests. The DDL, the `standalone-025` revision and the records in
`argentic_schema_migrations` commit together. Each record contains a migration
ID, a UTC timestamp and a SHA-256 checksum of that migration's SQL. Opening a
versioned file checks both the complete DDL and every ledger row before recovery.
The host refuses unfamiliar revisions and missing, modified or extra schema
objects. Macro databases have a separate opener.

The private MCP preview also used revision `standalone-015`. Its complete
schema and ledger are checked before upgrade. The host installs the owner
history migrations and retains the existing MCP table and its data.

A host from before the ledger refuses a versioned database as incompatible.
Earlier CLI builds may report this as `STORAGE`. Use the newer binary or
restore the pre-upgrade backup. The rollback steps
below apply only when the target host supports the remaining objects and
retained journal formats.

### Roll back to standalone-017

Revision `standalone-018` adds a rolling observation index. Revision
`standalone-019` also tracks human clock decisions, including withdrawal
of an answer reserved for delivery, and the opening of private MCP prompts.
It refreshes observers of existing requests during the upgrade. Revision
`standalone-020` stores an executor failure category when available.
Revision `standalone-021` records run-scoped digests of new Codex threads
in resumable AgSDL 0.7.0 runs. Revision `standalone-022` checks new threads
across all runs sharing this host database, even without automatic recovery.
It preserves and checks earlier digests. A duplicate fails before the first
turn on the reused thread. No native handle can be recovered from the binding
table. Finish any such run before downgrading. Revision `standalone-023`
indexes human clock tickets by request so a page can check its own
approvals without scanning unrelated clock events. Embedders can install
the [optional request index](assets/schema/human_event_request.sql) in
their own migration.

Revision `standalone-024` keeps a separate [Start key index](assets/schema/start_request_links.sql)
and checks the original delivery when looking up a run. A delivery ID
claimed by a retained Start remains reserved if a registry row goes missing.
An exact retry compares the initial message and receipt with the event
journal and its retained record. Upgrading preserves
the keys present in the old file. The index cannot reconstruct a key that
was already changed consistently in all copies before the upgrade.

Revision `standalone-025` stores [ordered Argentic budget receipts](assets/schema/argentic_run_checkpoints.sql)
for durable waits that involve fresh or multiple native conversations. The
receipts contain no conversation history. Finish any such run before
downgrading. Older binaries cannot restore its shared allowance.

Close the host and back up the entire data directory. Restore a backup if the target
version cannot read the retained runs, including their document editions.
For compatible runs the following transaction discards the observation
index, executor diagnostics, Start key links, Codex bindings and Argentic
run budget receipts. Clients will need fresh snapshots.
Run it before either of the older downgrade procedures below.

```sql
BEGIN IMMEDIATE;
DROP TABLE IF EXISTS engine_argentic_run_checkpoints;
DROP INDEX IF EXISTS engine_start_claimed_delivery;
DROP INDEX IF EXISTS engine_start_displaced_keys;
DROP TRIGGER IF EXISTS engine_start_request_link_insert;
DROP TABLE IF EXISTS engine_start_request_links;
DROP INDEX IF EXISTS engine_flow030_human_event_request_v1;
DROP TABLE IF EXISTS engine_codex_thread_bindings;
DROP TABLE IF EXISTS engine_executor_failures;
DROP TRIGGER IF EXISTS engine_change_private_call_open;
DROP TRIGGER IF EXISTS engine_change_human_clock;
DROP TRIGGER engine_change_start;
DROP TRIGGER engine_change_flow;
DROP TRIGGER engine_change_handoff;
DROP TRIGGER engine_change_admission;
DROP TRIGGER engine_change_work;
DROP TRIGGER engine_change_call;
DROP TRIGGER engine_change_private_call;
DROP TRIGGER engine_change_usage;
DROP TRIGGER engine_change_request;
DROP TRIGGER engine_change_resolution;
DROP TRIGGER engine_change_submission;
DROP TRIGGER engine_change_answer;
DROP TRIGGER engine_change_interrupted;
DROP TRIGGER engine_change_owner;
DROP TRIGGER engine_change_quarantine;
DROP TRIGGER engine_change_stop_resolution;
DROP VIEW engine_run_change_input;
DROP TABLE engine_run_changes;
DELETE FROM argentic_schema_migrations WHERE id IN ('018-run-changes', '019-observation-coverage', '020-executor-failures', '021-codex-bindings', '022-codex-profile', '023-human-event-request', '024-start-request-links', '025-argentic-run-checkpoints');
UPDATE argentic_schema_revision SET revision='standalone-017';
COMMIT;
```

### Roll back to standalone-011

The previous release stores revision `standalone-011`. It does not know the
`engine_flow030_call_recovery` and `engine_flow030_stop_resolutions` tables.
Every launched native Call records a row in `engine_flow030_call_recovery`,
and replay verification reads those rows, so they cannot be pruned. A database
that has run any Call can return to `standalone-011` only by restoring the
pre-upgrade backup. The same applies once a run has transferred owners.
Otherwise, close the current host, back up the data and check the counts.
The rollback discards the usage telemetry in
`engine_argentic_usage`; export it first if you need it.

```sql
SELECT (SELECT COUNT(*) FROM engine_flow030_call_recovery),
       (SELECT COUNT(*) FROM engine_flow030_stop_resolutions),
       (SELECT COUNT(*) FROM engine_flow030_private_mcp),
       (SELECT COUNT(*) FROM engine_flow030_previous_owners);
```

Continue only if all counts are zero.

```sql
BEGIN IMMEDIATE;
DROP TABLE engine_flow030_private_mcp;
DROP TABLE engine_flow030_previous_owners;
DROP TABLE engine_argentic_usage;
DROP TABLE engine_flow030_stop_resolutions;
DROP TABLE engine_flow030_call_recovery;
DELETE FROM argentic_schema_migrations
 WHERE id IN ('012-call-recovery', '013-stop-resolutions', '014-argentic-usage', '015-previous-owners',
              '016-retain-previous-owners', '017-private-mcp');
UPDATE argentic_schema_revision SET revision='standalone-011';
COMMIT;
```

### Roll back the migration ledger

Restore the pre-upgrade backup to return to the exact former database. To
return to a ledger-free host that understands the pre-existing event and clock
tables, close the current host, back up the data and check these counts.

```sql
SELECT (SELECT COUNT(*) FROM engine_human_answer_ids),
       (SELECT COUNT(*) FROM engine_stop_quarantine),
       (SELECT COUNT(*) FROM engine_flow030_call_recovery),
       (SELECT COUNT(*) FROM engine_flow030_stop_resolutions),
       (SELECT COUNT(*) FROM engine_flow030_private_mcp),
       (SELECT COUNT(*) FROM engine_flow030_previous_owners);
```

Continue only if all counts are zero. Use the backup if any count is
nonzero so the downgrade preserves keyed receipts, quarantine, Call
evidence, operator dispositions and transferred ownership. Any database that has launched a native
Call has Call recovery rows, so in practice it needs the backup.

```sql
BEGIN IMMEDIATE;
DROP TABLE engine_flow030_private_mcp;
DROP TABLE engine_flow030_previous_owners;
DROP TABLE engine_argentic_usage;
DROP TABLE engine_flow030_stop_resolutions;
DROP TABLE engine_flow030_call_recovery;
DROP TABLE engine_human_answer_ids;
DROP TABLE engine_stop_quarantine;
DROP TABLE argentic_schema_migrations;
UPDATE argentic_schema_revision SET revision='post-042';
COMMIT;
```

If the target predates human observation, follow
[Roll back human observation indexes](#roll-back-human-observation-indexes).
If it predates the journal tables, follow
[Roll back journal tables](#roll-back-journal-tables) and check the journal
counts first. A host that predates any of the other engine objects requires
its pre-upgrade backup.

### Roll back human observation indexes

Once the migration ledger is rolled back, this transaction removes the
observation table, two indexes and four triggers for hosts that predate
them. Close the host and back up the data directory first. The next open
with a newer host rebuilds the indexes and request counts from retained
history.

```sql
BEGIN IMMEDIATE;
DROP TRIGGER engine_human_observation_insert_request;
DROP TRIGGER engine_human_observation_update_request;
DROP TRIGGER engine_human_observation_insert_submission;
DROP TRIGGER engine_human_observation_update_submission;
DROP INDEX engine_human_observation_requests;
DROP INDEX engine_human_observation_submissions;
DROP TABLE engine_human_observation;
COMMIT;
```

### Journal format and rollback

The migration sequence includes the flow event and clock checkpoint tables,
indexes and triggers. Existing clock journals
keep their original format. A flow with 64 inline event records migrates on
its next accepted transition. The host checks those records against their
journal rows before moving them. Each later accepted event adds one
independently retained digest and receipt. The reducer still reads and writes
the current operational state, whose size depends on the activations, paths,
and other facts the flow retains.

Earlier hosts reject the added schema objects, and opening a directory with
this host adds them even when nothing is written in the new formats. Back up
the private data directory before upgrading if you need to run an earlier
host. Restore that backup to roll back after a flow has moved its inline
events or a new clock has used the checkpoint format: dropping the new tables
after such writes would discard the evidence required for replay.

### Roll back journal tables

After rolling back the migration ledger, keep the host closed and check that
no write used the new formats. Both counts must be zero.

```sql
SELECT (SELECT COUNT(*) FROM engine_flow030_event_records_v1),
       (SELECT COUNT(*) FROM engine_flow030_clock_deltas_v1);
```

Then remove the added objects in one transaction. Any other result means
the directory must be restored from its backup instead.

```sql
BEGIN IMMEDIATE;
DROP TRIGGER IF EXISTS engine_flow030_event_record_v1_immutable;
DROP TRIGGER IF EXISTS engine_flow030_event_record_v1_retained;
DROP TRIGGER IF EXISTS engine_flow030_clock_delta_v1_immutable;
DROP TRIGGER IF EXISTS engine_flow030_clock_delta_v1_retained;
DROP INDEX IF EXISTS engine_flow030_diagnostics_v1;
DROP INDEX IF EXISTS engine_flow030_live_clock_works_v1;
DROP INDEX IF EXISTS engine_flow030_live_clock_requests_v1;
DROP INDEX IF EXISTS engine_flow030_clock_answers_v1;
DROP TABLE IF EXISTS engine_flow030_event_records_v1;
DROP TABLE IF EXISTS engine_flow030_clock_checkpoints_v1;
DROP TABLE IF EXISTS engine_flow030_clock_deltas_v1;
COMMIT;
```

### Compiled plan storage and rollback

The compiled plan stays in the run's immutable `plan_json` column and its
Start capture. New transitions store `planSha256` in the reducer state.
The first accepted transition on a legacy run checks its inline `planJson`
against the compiled plan and replaces it with the digest in the same commit
as the event and outbox. There is no bulk rewrite. A transition during
recovery follows the same rule. Replay accepts both layouts and checks the
plan against the Start capture before comparing the recomputed state with
the stored state.

Back up the private data directory with the host stopped before upgrading.
To downgrade, stop the new host and check whether it has written any
digest-bound state.

```sql
SELECT COUNT(*) FROM engine_flow030_runs
WHERE json_type(state_json, '$.planSha256') IS NOT NULL;
```

A zero count means the plan layout needs no rollback. If the count is
nonzero, restore the pre-upgrade backup before opening with an earlier host.
The older host requires the exact reducer-encoded inline plan. Restoring the
backup also restores its earlier journal position. Apply the journal table
checks above if the target host predates those tables.

### Admission and durability

Standalone WAL storage maps each run to one of 64 admission locks. A run
holds its lock through transaction acknowledgment and any native handoff.
Stop, Stop recovery, operator transitions, deliver, clock decisions, and work
admission all use that same lock. Two runs on different shards can proceed independently
when SQLite's writer is available. Start keeps the host-wide admission lock
for request readback and capacity reservations, and SQLite enforces global
Start entry identity. Shutdown locks Start admission, then the host-wide
lock and all shards in index order for its consent snapshot. Retirement also
drains generation leases before fencing the owners. In-memory pools use one
admission lock to order native read snapshots and writes.

SQLite commits still use `synchronous=FULL`. Each transition acknowledges
its own commit before effects become claimable. WAL readers can overlap
run-local work, while SQLite serializes the write transactions.

## Observation benchmark

The report uses a file-backed SQLite WAL with 1,000 synthetic inventory rows
plus the fixture run, 64 KiB of private payload per synthetic capture,
1,500 activations and 4,000 retained events in the long run, and 1,024 human
requests with two submissions each. The long reducer state is 3.53 MB.
The original inventory optimization was measured locally on Linux ARM64
with Rust 1.97.1 and an unoptimized test profile. Read timings are medians
of seven samples. Each append includes one committed transaction. The
baseline is `806454b`. This comparison predates the additional checks on
approval presentations and their corresponding clock events.

| Operation | Baseline (ms) | Updated (ms) |
| --- | ---: | ---: |
| `ready` inventory | 440.58 | 7.75 |
| `runs`, first page | 437.13 (full array) | 7.96 |
| `runs`, legacy full array | 437.13 | 62.51 |
| `inspect`, first 100 items | 69.44 | 29.14 |
| `humans`, first 64 requests | 2,462.74 | 22.42 |
| Append to a short journal | 3.18 | 2.82 |
| Append after 4,000 events | 236.70 | 234.79 |
| Encode the long reducer state alone | 79.44 | 78.04 |

Inventory queries read the existing source identity and receipt columns.
Human pages use indexes for the request order and newest submission. Runtime
inspection constructs only the requested items and reads retained steer
proofs when needed for a stopping run.

The current report also times `lookup_run` near the end of the inventory
and three reads on the same long run. `changes_initial` returns the first
100 projection items and 64 human requests in one snapshot.
`changes_page_128` returns a full page of changes with one change still
pending. The test fetches that last change and checks its exact cursor.
`changes_idle` reads at that cursor and returns an empty page. These are
direct host calls, excluding the transport and any subscription delay.

Run the same report locally with the command below. Linux CI prints the report
and checks fixture correctness without enforcing timing thresholds.

```sh
cargo test --locked --manifest-path crates/argentic-runtime/Cargo.toml \
  --features agsdl-engine-qa --lib host_observation_report -- --ignored --nocapture
```

### Journal storage results

The same file fixture on Linux ARM64 with Rust 1.97.0 in release mode,
using `f835be3` as the append and encoding baseline.
Each Stop append includes one committed transaction with SQLite WAL and
`synchronous=FULL`. The two reopen measurements use the same binary and
include SQLite schema validation and loading operational state. Timings
vary with competing disk activity.

| Operation | Inline journal | Separate event records |
| --- | ---: | ---: |
| Stop append after about 4,000 events | 25.94 ms | 12.93 ms |
| Encode the large run document | 1.48 ms | 0.87 ms |
| Reopen and load the large run | 27.00 ms | 21.27 ms |
| Large run document | 3,526,534 bytes | 939,642 bytes |

Seven compact operator appends had a median of 10.66 ms. The host also
completed 520 sequential approvals in one invocation. It committed 1,559
clock decisions in 182.88 s, with a median of 508.82 ms per late approval
cycle. Opening that database and restoring the clock through a probe tick
took 33.95 ms median. Full forensic replay took 8.11 s.

A separate benchmark measures only the native clock calculation. It admits,
ticks twice, and retires each work. Near work 100 the median fell from
105.81 ms to 0.26 ms. Near work 500 it was 0.50 ms. The legacy layout hit
`INPUT_LIMIT` after 146 completed works and 586 decisions. The checkpoint
layout completed 520 works and 2,080 decisions.

The flow transition report adds seven appends after 4,000 retained events
with a roughly 512 KiB plan. It reports the median commit time and the
persisted plan and state sizes. The admission report averages 200 warm
owner checks, measures seven deliveries into one run, and reports total
deliveries per second across eight runs. A mock provider holds the active
turn in each run, so the measurement covers delivery admission and queueing.

Three paired release runs on the shared Linux ARM64 host used `db45f16` as
the baseline. The table shows the median of the three reports.

| Operation | Baseline | Updated |
| --- | ---: | ---: |
| Append at 4,000 events with a 512 KiB plan | 12.46 ms | 6.89 ms |
| Warm owner check | 708 µs | 307 µs |
| External delivery | 57.50 ms | 16.96 ms |
| Eight-run throughput | 37.35 deliveries/s | 70.35 deliveries/s |

The large-plan fixture's state dropped from 526,515 to 498 bytes. The
observation fixture with 1,500 activations measured 15.25 ms before and
14.74 ms after for the median append. Concurrent disk activity varied
between runs, especially for single-delivery latency.

```sh
cargo test --locked --manifest-path crates/argentic-runtime/Cargo.toml \
  --release --features agsdl-engine-qa --lib observation_benchmark \
  -- --include-ignored --nocapture --test-threads=1
```

Authored JSON bytes and numeric lexemes use the existing exact codec. Keep JSON
payload fields encoded as strings where specified; do not round them through
JavaScript numbers. Start uses the existing immediate transaction, generation
checks, correlation, idempotency barrier and post-commit readback.

Codex supports 0.167.x on macOS ARM64 and Linux ARM64. The exact 0.171.0
and 0.180.0 releases also support the read-only profile with private login
on both platforms.
Authored flow approvals run on the host on both platforms. This grants no
additional Codex tool permissions. The standalone JSON-lines operator supports Codex, Claude Code, OpenCode
and Argentic with their respective opt-ins. Direct host calls and network content
fetches are unavailable. The Rust `Host` builder accepts
`with_mcp_http` and `with_mcp_secrets`; Codex agent equipment and Argentic MCP
discovery both use these callbacks for endpoint consent and secrets.
Local relative content URIs resolve from the source file's directory. The
content reader supports Linux, Windows and macOS ARM64 14.4 or later. Files
must be readable under the approved workspace and agent policies. On Windows,
the reader is available to runtime embedders.
The Codex profile refuses model reviewers and broader write grants.

### Automatic review in Argentic

Select `"reviewer": "model"` on the agent's permission object or the
approved host ceiling, keeping the preset, directories and rules intact.
By default, the reviewer uses the agent's resolved model for this work,
including any run override, in a separate request with its own instructions
and no tools. To pin a different reviewer, set `reviewerModel` to a configured
provider/model in `ArgenticConfig030`. An invalid explicit model fails validation.
A client can select the reviewer for a run by supplying the approved policy
at host creation. The standalone host binds the exact policy bytes to the
approved digest. Provider configuration alone never enables automatic review.

The reviewer returns a single JSON object. A verdict alone is no longer valid.
Required fields are `risk` (low, medium, high, critical), `authorization`
(unknown, weak, implied, explicit), `verdict` and a matching `reason`.

| Verdict | Allowed reason codes |
|---|---|
| `APPROVE` | `authorizedScope` |
| `DENY` | `outsideScope`, `policyConflict`, `untrustedInstruction` |
| `ESCALATE` | `unclearScope`, `missingConsent`, `sensitiveTransfer`, `irreversibleChange` |

Critical risk forces denial. Unknown or weak authorization routes an approval
to a person. High risk also requires explicit authorization and a nonempty
`consentQuote` string copied from a direct inline host request. The host must
reserve direct entry prompts for actual user input. Do not pass untrusted
content as the user's instruction. The engine checks provenance and substring
membership. The model judges semantic coverage. Workflow prompts, delegated
messages, references, steering and history cannot supply that quote.
The host never logs the returned quote. A `reviewerDecision` records
`modelVerdict`, `risk`, `authorization`, `missionOrigin`, the effective
`verdict` and `reasonCode` for valid assessments. `missionOrigin` matches the
origin used for the assessment. A mission masked by credential screening
has origin `reference` and cannot provide explicit consent for high risk.
`criticalRisk` is host-only.
At the denial limit, `denialLimitReached` is true on the triggering decision.

Only agent tool requests with effect `ask` go to review. This includes file
operations, shell commands, delegation, proxy destinations in intercept mode
and MCP tools. A person requirement in any effective layer takes precedence.
`allow`, `deny`, sandbox limits, endpoint consent, approval steps and human
plan gates keep their existing semantics. Do not map automatic review to an
unconditional grant or increase the preset. An unavailable reviewer, a failed
review or an escalation without a person cannot authorize an action.

Embedded hosts must check the exact action and reviewer in
`ActionPolicySource::lock_current` under the current host and project guards.
A model-approved request carries top-level `"reviewer": "model"`. For
`mcp/tool/requestApproval`, check the original server, tool and arguments,
then supply the current normalized policy with
`ActionPolicyLease::with_argentic_policy`. A bare boolean lease cannot
authorize model-reviewed MCP dispatch. Keep the guards through handoff.
Correlate the verdict in `reviewerDecision` with `reviewerAuthorization` by
`requestId`. A positive verdict can still fail the final checks. Neither
event proves the tool completed.
[Argentic reviewer configuration and limits](../../docs/argentic-harness.md#revue-automatique-des-permissions)

An accepted version string, a synthetic scenario or a successful build
does not qualify a new provider version or platform. Use the bounded
[requalification procedure](https://github.com/Andrologic/Macro/blob/develop/docs/agsdl-codex-native.md#bounded-requalification).
