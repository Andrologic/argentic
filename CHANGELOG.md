# Changelog

## Unreleased

- A direct call to a remote MCP server can run in a read-only project if an
  `mcp` rule allows its exact `server/tool`. The captured host ceiling, the
  current host ceiling and the current project must all admit it, at launch, on
  restart and before each request. Local stdio servers still need the
  `workspace` preset and a writable project.
  [Details](crates/argentic-runtime/HOST.md#permissions-for-direct-calls)
- Embedded hosts on Linux ARM64 and x86-64 can run direct `command` calls
  confined by Bubblewrap, seccomp and Landlock. A host can approve exact scripts
  over a read-only workspace through separate lists, which grant no agent or MCP
  access. One plan can combine them with exact remote MCP rules.
  [Details](crates/argentic-runtime/HOST.md#direct-command-calls-on-linux)

- [AgSDL 0.7.0](docs/agsdl-070.md) supports documents, version 2 projects
  and archives, entry resources and durable `wait` steps. The standalone
  host requires restart support for waits. It can restore multiple Argentic
  conversations, preserving their shared request allowance and charged tokens
  even when independent missions finish out of order. Codex, Claude Code and
  OpenCode steps require `"instance": "new"` in this profile.
  See the [recovery rules](docs/wait-runtime.md).
- The [operator example](docs/revue-orchestree.md) covers human decisions
  separated by a durable wait and a three-harness review with up to three
  versions. The client reads an optional entry file, follows paginated
  changes, identifies the branch before a decision and shows withdrawn
  requests. It supports explicit pause, resume and Stop operations. Operators
  can list sessions, read accepted responses and inspect usage from the terminal.
- A quorum that stops other branches cancels their outstanding invitations.
  Their deadlines cannot interrupt a later decision, including across restart.
  Concurrent submissions retain their receipts. The operator can select a
  single request from `inbox` using `review KEY --decision-id ID`.
- A graphless run can be stopped before its first message, including during
  a pause or host shutdown. The host can still replay earlier graphless
  plans and retires their idle, never-started runs as interrupted.
  [Compatibility](crates/argentic-runtime/HOST.md#agsdl-040-delivery-and-cancellation)

- Native Argentic confirms operator holds at safe boundaries. Plan reviews
  remain visible while paused. HTTP retries recheck pending steering and
  preserve both retry limits and usage accounting.
  [Operator controls](crates/argentic-runtime/HOST.md#operator-controls-for-agsdl-040)

- `verify` compares retained journals in a live read-only snapshot.
  `--retain-checkpoints` and `startFromCheckpoint` expose explicit Argentic
  conversation imports to operators. Imported histories with a recorded
  digest are checked against the originating attempt before admission and use.
  [Commands](crates/argentic-runtime/HOST.md#commands)

- `--limits FILE` applies host, harness, model group and delivery limits
  before recovery. Groups can set `retryCooldownMs` to slow new admissions
  after a correlated retry. `capacity` shows current occupancy and demand.
  [Scheduling](docs/scheduling.md) and [configuration schema](crates/argentic-runtime/schema/host-limits.schema.json)
- `usage` reports retained token counts, elapsed times and declared costs by
  harness, agent and model. Each metric records its own coverage. Shared
  CLI sessions refuse ambiguous resumes after failures. OpenCode can retry
  a correlated step. [Usage](docs/usage.md) and [sessions](docs/harness-sessions.md)
- Unix hosts support `--serve`, `--connect` and `--connect --follow`. Client
  disconnects preserve owned work. `changes` and `subscribe` resume from
  the last applied cursor. `lookupRun` finds a Start by its exact request ID.
  `lookupDelivery` finds an accepted external message by run and delivery ID.
  It distinguishes admission from confirmed steering and queue fallback.
  The optional `session.steerFailure` includes late failures after Stop.
  `activeRuns` lists the runs affected by shutdown.
  `inbox` lists open decisions across runs without their contents. The
  operator client reads every page and orders decisions by deadline.
  A missing work clock now withholds only the affected request.
  Use `capabilities` and `session` for current and captured adapter profiles.
  The stdio `response` command now also reads verified Codex results. Update
  exhaustive matches of `Command`, `Operation` and `CommandResult`.
  [Local server](crates/argentic-runtime/HOST.md#local-server-and-multiple-clients)
- Standalone hosts retain up to 4,096 committed changes per run. Rust
  clients can bootstrap both the run and its human requests in one read,
  then reconnect using a durable cursor. Back up the private directory
  before upgrading to `standalone-025`. The host retains ordered budget
  receipts for parallel or fresh Argentic instances with waits. It cross-checks Start keys and
  deliveries. The `ready` greeting and paged `runs` report omitted inconsistent
  entries in `unavailableRuns`. The host indexes opening and answer
  tickets by human request ID. Failed agent sessions can expose
  an optional `executorFailureCode` alongside the AgSDL work failure code.
  The host retains a private digest for each new Codex thread to detect
  reuse across runs and restarts. Linux ARM64 now supports authored flow
  approvals with the qualified Codex profile.
  [Observation](crates/argentic-runtime/HOST.md#following-a-run) and
  [rollback](crates/argentic-runtime/HOST.md#roll-back-to-standalone-017)
- Workflows can mix Claude Code and OpenCode with Codex and Argentic on the
  0.4.0, 0.5.0, 0.7.0 and run-input prototype editions. The new `--claude-code-config`
  and `--opencode-config` options select private CLI profiles. Both adapters
  use Argentic's tool permissions and approvals and expose the accepted turn
  through `response`. [Setup and example](crates/argentic-runtime/HOST.md#claude-code-and-opencode)
- Codex 0.180.0 on macOS ARM64 and Linux ARM64 can run with the read-only
  profile and a private login. The profile receipt identifies the exact
  read-only release. On Linux, 0.171.0 and 0.180.0 require private data
  and workspace directories outside `/tmp`.
  [Codex setup](crates/argentic-runtime/HOST.md#build-and-open)

- Argentic policies with `"reviewer": "model"` now also send shell, proxy
  network and MCP tool requests with effect `ask` to automatic review.
  The reviewer uses the active agent model in a separate request unless
  the host sets `reviewerModel`. Explicit human approvals, denials and
  sandbox limits still apply. Use `"reviewer": "person"` to require a
  person for all approval requests.
- Reviewers must return a structured verdict with risk, authorization and
  reason. A bare verdict or a failed review blocks the action. Critical
  risk forces denial. High-risk approvals require an exact quote from
  the user's direct request. An escalation requires a human decision.
  [Automatic review contract](crates/argentic-runtime/HOST.md#automatic-review-in-argentic)
- Three consecutive policy denials or ten in one work, including synchronous
  delegates, stop that work with `REVIEW_DENIAL_LIMIT`. Rust clients that
  match `argentic_harness::r#loop::Failure` exhaustively must handle the
  new `ReviewDenialLimit` variant.
- Long Argentic works keep earlier findings when their history is summarized.
  Summaries can use 8,192 output tokens instead of 1,024, with a longer
  timeout, and cover whole messages when they fit. After two failures in a
  row, the work stops asking for them.
- When a full context forces Argentic to drop old exchanges, it keeps room for
  a useful reply and drops the exchanges after an earlier summary first.
- Compaction follows the provider's token count when it exceeds the estimate.
  Works on dense data no longer stop because `read` runs out of room before
  compaction starts, or repeat requests that the provider rejects.
  [Limits and fallback order](crates/argentic-harness/REFERENCE.md#running-a-work)
- `argentic-host` accepts a `response` command that returns the final reply of
  an Argentic, Claude Code or OpenCode activation without its progress messages.
  The cumulative text is unchanged. In Rust, the public enums `Command`, `Operation` and
  `CommandResult` in `standalone::stdio` gain a `Response` variant. Update
  exhaustive matches.
  [Command reference](crates/argentic-runtime/HOST.md#commands)

## 0.3.0

The three Rust crates ship together at 0.3.0. Both Argentic modules use
version 1.4.0 and cover harness versions `>=0.3.0 <0.4.0`. The supported
AgSDL editions are unchanged. [Upgrade and rollback guide](docs/versions/0.3.0.md)

### Compatibility

- Finish pending work before upgrading. An Argentic activation saved under
  0.2.0 can be interrupted when the linked harness version changes.
  Back up the entire private data directory while the host is stopped.
  The standalone host migrates SQLite from `standalone-016` to
  `standalone-017`. The 0.2.0 host refuses the upgraded database.
- The public Rust type `api::McpServerQualification` gains
  `private_call_steps`. Update struct literals and exhaustive patterns.
  On the wire, the host omits `privateCallSteps` when the list is empty.
- `read`, `list`, `glob` and `grep` reject arguments outside their own schemas.
  The default `read` prefix now uses a colon and a space after the line number.
  After a partial read, replacing that version with `write` requires seeing
  the remaining text. Use `edit` or `apply_patch` for targeted changes.

### Host and integrations

- The Argentic host can require a nonblank reply per agent with
  `harnessSettings.requiredResponse`. Select `"text"` for the completing
  turn or `"results.<name>"` for a declared, required text result. Missing
  replies use the existing correction budget. Omitting the setting
  preserves silent completion.
- [`Host::read_argentic_response`](crates/argentic-runtime/HOST.md#reading-the-accepted-argentic-response)
  returns the accepted turn's text, finish mode and named results separately
  from progress messages. A silent success has a distinct representation.
- Embedded hosts can handle [private MCP requests](crates/argentic-runtime/HOST.md#private-bearer-prompts-for-direct-calls)
  for eligible AgSDL 0.5 HTTPS calls using `mcp.requestSecret`. The host
  checks the endpoint, tool and project policy. The standalone JSON-lines
  protocol does not accept tokens for those requests.

### Harness and tools

- On Linux the shell can show a filtered view of HEAD, the index and
  the working tree. A bounded cache reuses unchanged Git objects during
  the current task. The shell reports a fallback to a synthetic snapshot. A read
  can warn that the file will be absent from the shell.
- The host supplies directory-specific project instructions and distinguishes
  optional submissions from required results. Patch errors identify missing
  boundaries and suggest how to retry.
- The harness offers `shell_output` with the first usable capture ID.
  It can search retained output and return an excerpt without repeating
  the command. Excerpts and file reads share the context budget.

### Distribution and evaluation

- The release script builds the extracted packages under a common Cargo
  workspace and remaps build paths. `--verify-reproducible` compares the
  distribution files across two builds before keeping the result.
- The real-model benchmark can score the accepted reply separately from
  progress messages and keep the original score for comparison. Missing,
  changed or unverifiable required inputs invalidate a trial.

## 0.2.0

The three Rust crates ship together at 0.2.0. Both Argentic modules use
version 1.3.0 and cover harness versions from 0.2.0 up to, but excluding,
0.3.0. The supported AgSDL editions and storage schema are unchanged by
this version bump. [Upgrade notes](docs/versions/0.2.0.md)

### Engine and distribution

- `argentic-host --version` and `-V` print the host, core and harness versions
  without initializing a workspace. The adapter uses the linked harness
  version for new evidence and checks it during recovery.
- The runtime takes the bundled Argentic module and document schemas
  directly from the core crate. Separately packaged sources no longer need
  to share a checkout. The harness package includes its license and notice.
- For an unknown document edition, validation now names the requested
  edition and the contracts the reader can select.
- The lockfiles use Serde 1.0.230 and, where needed, pin-project-lite 0.2.19.

### Agent loop and tools

- If a file mutation fails, Argentic defers any submission in the same
  model reply. The model can review the failure, fix it or report the
  blocker on a later turn within the existing budget.
- Argentic checks whether a file changed after a native `read` before
  replacing it with `write`. A conflict prompts the agent to read the
  current version and merge the changes in a later turn.
- When a result is required, Argentic keeps a turn and a provider request
  for the parent while a read-only child works. They share the token budget.
- Under context pressure Argentic shortens tool results inside their JSON
  envelopes and preserves pagination cursors when they fit. Parallel reads
  can share the remaining context without losing the entire batch.
- Long Argentic shell logs keep the beginning and end of both stdout and
  stderr within the existing capture and preview limits. Completion checks
  retain their previous output order.
- Argentic detects short cycles of unchanged file and skill reads. The
  model gets a reminder after three cycles and the work ends with
  `toolLoop` if it completes five.
- Argentic `apply_patch` now honors exact `@@` source anchors. It rejects
  missing or ambiguous locations before publishing any part of the patch.
  Add context to patches that relied on the first of several matches.

### Evaluation

- The model benchmark can record metrics without retaining messages or
  tool payloads. Its summary reports partial token usage as a lower bound
  when any counted request lacks usage.
- The relay recognizes mixed line endings even on an open event stream.
  Policy checks handle qualified recipients and contradictory reports.
  Historical verdicts have not been rescored.

## Earlier development history

These entries predate the coordinated 0.2.0 release. They describe the
evolution of the host and harness, including intermediate storage formats.

- Embedded hosts can opt into [`Engine::recover_call_routes`](crates/argentic-runtime/HOST.md#recovering-a-direct-call-route-in-an-embedded-engine)
  at exclusive startup. A linear sequence of direct Calls can continue its
  normal route without repeating any Call. The final Call may have a
  verified terminal receipt or a newly recorded HTTP MCP response bound
  to its transport join and still within budget. Earlier raw receipts and
  in-flight Calls still interrupt. The standalone host continues to reject
  direct Call steps.
- Linux shell and local MCP stdio now mount `/usr/share/nodejs` read-only
  when present so distribution builds of Node and npm can start offline.
  Remove any overlapping entries from `shellToolchainMounts` before upgrading.

- The runtime now owns the four low-level flow writes in `persistence::flow_store030`.
  Embedded hosts admit a Start through `persistence::start030::start` and attach
  the committed run through `StartSession::attach_committed_start`.

- Linux Argentic shell, synthetic Git and MCP stdio share per-work cgroup v2
  limits of 2 GiB memory, 512 processes and threads, and two logical CPUs.
  Staging reserves up to 16 GiB by default. Shared hosts can require cgroups
  and dedicated staging mounts. See the [operator setup](crates/argentic-harness/REFERENCE.md#per-work-resource-isolation-on-linux).
- Argentic caps Stop cleanup at five seconds by default. If workers or MCP
  sessions outlast the deadline, the host quarantines the run and reports
  `ARGENTIC_STOP_CLEANUP_UNCERTAIN`. Host shutdown joins tracked reapers
  or reports that cleanup is still pending.
- Argentic now defaults to finite work and run budgets. The `local` profile
  allows up to 96 turns, 16,384 output tokens per response, 8,000,000 total
  tokens and 128 provider attempts per work. The `hosted` profile allows up to
  32 turns, 4,096 output tokens per response, 4,000,000 total tokens and 48
  provider attempts. Those turn counts fit at about 80,000 charged tokens per
  turn for local and 120,000 for hosted, with some room for optional requests.
  Cached input counts in full and is reported separately. Set
  `settings.budgetProfile` and individual limits in the host configuration.
  `maxRunProviderRequests` defaults to 512 across activations.
  Deployments that previously relied on unrestricted token or request use
  should set explicit ceilings before upgrading. When providers omit usage,
  default token limits charge an estimate and explicit token limits still
  require usage for completed turns.
- Optional summaries reserve a main request and fall back to the original
  conversation or trim whole exchanges to fit the context window. A trim marks
  the omitted messages. A budget shortfall on its own ends the work with
  `TokenLimit`. Summary timeouts scale with input size and allow at least
  60 seconds on the local profile when the turn and recovery deadlines allow.
  The `standalone-014` SQLite migration adds `engine_argentic_usage` for
  versioned provider and work usage, including latency, retries and fallbacks.
- Textual tool calls receive up to three reminders per work. When reminders
  are exhausted or another request is unavailable, the reply is handled as
  text and the usual submission rules apply. Host and user settings can opt
  into schema-validated recovery with `recoverTextualToolCalls`. Recovery
  refuses calls quoted from retained tool results or prompt text.
  `stripInlineThink` and `modelStripInlineThink` opt into lossy removal of
  inline thinking from generated text and replay.
- Rust API changes. Match the new `Event::ProviderUsage` and
  `Event::TextualToolCallUnexecuted` variants and account for
  `Event::Compaction.dropped_messages` in exhaustive patterns. `RunReport.usage`
  contains work totals. `Usage` literals now include `reasoning_tokens`, and
  `ReviewBudget::reserve` returns a `Result`. Each `Harness::run` gets a
  fresh default `RunRequestBudget`. Pass a budget to `with_run_request_budget`
  to share it across runs. Exhausting it returns `ProviderError::RunRequestLimit`.

- The Linux shell supports `timeout` and detached subprocesses. Stop and
  normal teardown still reap the entire PID namespace. Offline subprocesses
  can use unnamed Unix socket pairs for local IPC. Shell and MCP stdio
  mount `/etc/alternatives` read-only so distro compiler symlinks resolve.
  Hosts can add read-only toolchains and `PATH` entries through
  `shellToolchainMounts` and `shellToolchainPath`. Mounts that overlap read
  restrictions, the staging directory or well-known credential locations are
  refused. The credential check is name-based and best effort.
- Recover durable Stops using retained Call executor evidence after restart.
  Operators can attest an unresolved Stop through `resolveStop` without
  setting an AgSDL verdict. The migration ledger adopts existing recovery
  rows and the host quarantines corrupt recovery evidence.
- Cap remote MCP SSE reconnect delays at 30 seconds. Rust hosts can set a
  lower limit with `HostContext::with_mcp_sse_retry_cap_ms`.
- Open standalone hosts with `HostOptions::new` and
  `Host::open_with_options`. The positional constructor is deprecated.
- Argentic sends bounded `AGENTS.md` or `CLAUDE.md` guidance as a separate user
  message labelled with its repository source and containing the workspace
  filename preview. The mission, contract, permissions and submission
  rules take precedence.
- Native reads with a captured `allow` decision can run concurrently. If the
  live policy requires approval, Argentic waits for the concurrent reads to
  finish before asking. Argentic uses `mcp_search` when MCP definitions,
  built-in tool schemas and the system prompt together exceed a quarter of
  the configured context window. Set `deferMcpTools` to force either mode.
- Reads and writes require approval by default for `.env*`, `*.pem`, `*.key`,
  `*.p12`, `*.pfx`, `id_rsa*`, `id_ed25519*`, `id_ecdsa*`, `id_dsa*`,
  `.npmrc`, `.pypirc`, `.netrc`, `.pgpass`, `.git-credentials`, `.vault-token`
  and `.kube/config`. Matching ignores case at any depth. The template names
  `.env.example` and `.env.sample` and SSH key names ending in `.pub` follow the
  ordinary preset. A matching literal or specific pattern for the same
  action can override the default. Rules without a pattern and patterns
  whose last segment is only wildcards (`**`, `**/*`, `src/**`, `*.*`) leave
  it in place. Shell publication discards
  changes that require approval and publishes other eligible changes.
- File tools can read through in-root symlinks after checking their targets.
  Shell stages authorized symlinks and can publish new in-root links.
  Escaping links and hard-linked targets remain blocked.

- Argentic's Linux shell and MCP stdio expose system headers, compiler helpers
  and selected toolchain data read-only. Under `/usr/share`, the toolchain
  mounts cover only `pkgconfig`, `locale` and `zoneinfo`. Shell qualification
  rejects read restrictions that overlap these mounts, including a deny rule
  for all of `/usr/share`. Rules for other subtrees still apply.
- Work requiring a result gets a submission reminder near the turn or request
  limit. Repeated tool exchanges prompt the agent sooner.
  The native prompt includes a bounded listing of visible workspace entries.
- Flow transitions keep a plan digest in run state and read the compiled plan
  from the immutable capture. Delivery validates messages against that plan.
  Standalone WAL storage isolates run admission by shard and retains FULL sync.
  See the plan migration and rollback checks in [HOST.md](crates/argentic-runtime/HOST.md).
- Standalone storage upgrades to `standalone-013` through a transactional
  migration ledger with SHA-256 checksums. Existing `post-042` engine data
  stays in place. A retained Stop that fails correlation is quarantined and
  reported without blocking other runs.
- The `standalone-011` storage revision introduced a transactional migration
  ledger with SHA-256 checksums. Existing `post-042` engine data stays in place.
  A retained Stop that fails correlation is quarantined and reported without
  blocking other runs.
- Install the standalone JSON-lines host with `cargo install --path
  crates/argentic-runtime`. Disconnect drainage attempts are bounded.
  A final `DRAIN_FAILED` error exits with a nonzero status.
- Human submissions accept a run-scoped `answerId` and replay the same
  receipt after reconnecting. Rust struct literals for `HumanSubmission`
  supply `answer_id: None` to keep the previous behavior.
- In-memory SQLite pools use database-level locking to keep human request
  reads consistent while another connection writes. The bundled `memdb` VFS
  defaults to a 1 GiB limit per database. Writes past it fail with
  `SQLITE_FULL`, reported as `STORAGE`.
- Run the core fuzz targets weekly and on demand. The runtime denies
  undocumented unsafe blocks in Clippy.
- Organize the Codex executor under `engine/executors/codex`, with separate
  modules for session setup, turn handling, steer receipts and work context.

- Rust integration API migration. `Engine::compile_document` and its
  harness-aware counterpart take a `CompileRegistry`. Use the corresponding
  `compile_document_json*` method to pass existing encoded registry input.
  Read `Compilation::report` instead of decoding `result_json`.
  `Host::preflight*` returns a `PreflightReport`, and `PreflightError`
  exposes both the original failure and any compiler report. Use fields on
  `RunRecord` and `RunInventoryEntry` for `Host::runs` and `runs_page`.
  `Engine::submit_person` and `Host::submit_person` return
  `HumanSubmissionReceipt`. Read `.receipt` for the previous string.
  Construct a `ProjectPolicyLease` with `ProjectToolPolicy`. Convert an
  existing tool projection with `ProjectToolPolicy::from(&value)`, which
  retains the runtime's `readOnly` check. Harness observations now expose
  typed catalogue entries. For the original Codex module string, call
  `codex_module().into_string()`.
- `argentic-host` continues to use its existing JSON-lines protocol.
  Generate its schema with `argentic-host --schema`. The two integration
  quick-starts and error codes are in [HOST.md](crates/argentic-runtime/HOST.md).
- Stdio regression tests compare host output with transcripts captured on main
  for AgSDL 0.3.0, 0.4.0 and 0.5.0. The schema now checks distinct result shapes
  and rejects extra reply fields. Rust human answer facts keep their retained
  JSON bytes, preflight errors identify unsupported editions, and inspect
  diagnostics name malformed retained events.
- Shell staging updates the synthetic Git index and objects in place, keeping
  only objects from the current snapshot. Set `shellGit: false` to skip Git
  setup and avoid content hashing on read-only shell roots.

- Shell snapshots and direct searches share confined ignore matching. Shell
  staging freezes local `.ignore`, `.gitignore` and permitted
  `.git/info/exclude` rules for sampling and publication. It accepts rule
  files up to 1 MiB and scales matching work with the staging entry limit and
  active rules. Incomplete rules or an exhausted matching budget prevent
  shell execution on writable roots. Read-only roots report partial
  snapshots. Publication has no work-unit cap and rejects the whole batch
  if a matching timeout or publication size limit prevents a complete scan.
- The harness guide leads with a local-model quick start. Its reference
  collects settings, provider configuration, tools and the shell sandbox.
- Document shell command-rule limits and the open AgSDL question about
  how command text rules apply to descendants.
- A context error without input counts caps only the retry at 4,096 output
  tokens. Explicit output-limit rejections still cap later requests.
- Document when deeply nested ignore rules exhaust the search work budget.
  The bounded-scan regression test now requires the deterministic limit.
- Runtime provider-fault tests advance the turn deadline after streaming
  begins. The one-shot write approval test synchronizes with the committed ask.
- Argentic agents on Linux can use local stdio MCP servers with the shell's
  Bubblewrap, seccomp, Landlock and network relay. Servers read filtered
  workspace snapshots, and Stop cancels staging and joins their PID namespaces
  before the work ends. The launcher caps shared memory as well as temporary
  files. Network approvals and budgets apply per tool call. Live permission
  revocation can discard an in-flight reply. Servers stay alive when Tokio
  retires idle blocking threads.
- Standalone runs store flow event records separately after 64 transitions.
  New human-clock journals write one decision at a time and checkpoint every
  32 decisions. Existing journals remain readable and replayable.
- The runtime groups its AgSDL host code by responsibility. Stop recovery uses
  the core's edition rules. The standalone host checks Codex-specific
  permissions during preparation when the run uses the Codex executor.
- Add a local coding benchmark for Argentic and Codex with self-tested
  checkers and JSONL traces for each attempt.
- Argentic now includes coding and workspace guidance in the native agent
  prompt. The host can replace or extend the base prompt. Root-level
  repository instructions pass through the confined read policy, with
  `AGENTS.md` taking precedence and a diagnostic naming the loaded file.
- Argentic recovers from truncated responses and retryable interruptions
  before executing their tools. Steering survives a retry within the same
  turn. Configured context windows enable proactive compaction and unknown
  windows compact on provider rejection. Output limits respect known model
  caps and can recover once from an HTTP 400 rejecting the limit. Tool loops
  stop when calls and results repeat. The default limits rise to 96 turns
  and up to 16,384 output tokens per response.
- Agent recovery uses the token limits reported by vLLM, SGLang, llama.cpp
  and Anthropic to lower output or compact history. Recovery summaries use
  the reported window, and Anthropic context stops retain reported usage.
- Update `serde_json` to 1.0.157 in the three audited lockfiles for
  RUSTSEC-2026-0649 and RUSTSEC-2026-0650. `durable_json::at_path`
  returns a borrowed `JsonFragment`. Its `get()` method preserves
  the original JSON bytes, including member names used internally by Serde.
  Native work journals, submissions and route verification also accept those
  member names literally. Materialized JSON still encodes integer `-0` as `0`,
  preserving assembled project source hashes. Exact slices retain `-0`.
- MCP calls, check reservations, content resolution and provider checkpoints
  preserve literal JSON member names. Call verification requires an unresolved
  operand to confirm an `OPERAND` failure.
- CI runs strict Clippy on Linux, macOS and Windows. Argentic core checks exact
  JSON, validation and routing with generated cases, with three fuzz targets
  available in a manual CI workflow.
- Runtime tests cover refused call launch without a Stop, and Return handoffs
  during Stop with and without a live supervisor. Codex interrupt and steer
  tests synchronize with the protocol, and the recycled process-group test
  waits for the replacement process to report readiness. The short work-event
  test checks both attachment release and durable replay.
- File search budgets count ignore matching work and cap active rules per
  directory chain. Search notices name skipped rule files and dependency or
  cache directories. Stale pagination cursors explain how to restart the query.
- Argentic file searches honor local `.ignore` and `.gitignore` files, even
  when the admitted root has no Git metadata. Ignore files have byte and
  rule-count caps, and searches return partial results at scan limits. An
  explicit search path starts a new ignore scope. Recursive searches skip
  hidden entries and common dependency and cache directories by default.
  Grep adds file globs, case folding, and context lines. File globs support
  `*`, `**`, `?`, character classes, brace alternation, and backslash escapes.
  Bracket expressions also match literal names such as `[id]`. Read adds
  numbered line ranges and reports offsets beyond its 8 MiB prefix. Edit
  reports ambiguous locations and can replace a unique block with different
  edge whitespace.
- Shell rules classify stdin-fed interpreters, Bash arithmetic and indirect
  expansions, and more command-running Git and launcher options as opaque.
  Literal arithmetic and safe Git metadata and pager assignments can pass
  under unrelated shell restrictions.
- Linux shells report Landlock status and support directory listings and
  POSIX semaphores. Shell rules check visible wrapper targets and allow common
  build and inspection commands under unrelated restrictions. Model reviews
  reject conflicting verdict fields.
- Argentic applies conservative shell deny and ask decisions to known
  command wrappers and interpreters. Linux adds Landlock to Bubblewrap and
  seccomp when available. The HTTP proxy strips each named hop-by-hop header
  independently.
- Argentic model review requests use a larger output budget and low or
  minimal reasoning effort where supported. They accept one fenced JSON
  verdict and record actionable denial reasons in work events.
- Ctrl-C and Unix SIGTERM drain standalone runs. An interrupted command gets
  an `interrupted` response with an uncertain outcome and its available IDs.
  Ready results take precedence, including `quit`. Disconnect drainage
  refreshes the run inventory when a committing Start changes it.
- The standalone protocol caps `ready.runs` at 100. Follow `runsNextPage` with
  `runs.page` and match `requestId` to reconcile an uncertain Start. An
  unpaged `runs` request still returns the complete array. Human and runtime
  inspection build only the requested page. Replay database and WAL copies
  use a blocking worker.
- Standalone startup adds a derived human observation table and indexes.
  See HOST.md for the SQL rollback required before reopening with an older
  host.
- Standalone preflight lists all accepted AgSDL document contracts in
  `UNSUPPORTED_EDITION`. HOST.md records the format and executor matrix.
- Argentic workspace tools create permitted parent directories. The shell
  publishes eligible regular file changes and empty directory removals. It
  reports discarded writes, stages readable local `.env` files, and reuses
  private build output and package caches within the same policy and network
  mode. Linux Git commands use a separately budgeted baseline built from the
  admitted snapshot, with no access to the host repository's objects or history.
- Remember provider tool-choice fallbacks for a harness session and refund
  recognized tool-choice rejections to the work's request allowance. Retry
  a turn once when LM Studio reports a wrapped transient engine error.
- Argentic providers apply the configurable idle timeout to response headers
  and stream reads. They retry transient failures before the first chunk with
  jittered backoff and return the HTTP error if `Retry-After` exceeds 60
  seconds or the remaining turn time. A final SSE event can end at EOF.
  Mid-stream disconnects and transient errors can report a typed interruption
  to the loop. More compatible endpoints now report oversized prompts as
  context overflow.
- Chat Completions joins tool names split across frames and accepts repeated
  or cumulative names, missing call IDs or indexes, and unfamiliar finish
  reasons. Configurable reasoning replay supports models that expect their
  reasoning back in tool workflows. Anthropic prompt caching is enabled by
  default with rolling conversation breakpoints, and Responses accepts an
  optional prompt cache key for stateless requests.
- An Argentic agent whose visible text makes the work stop (for example
  `OUTPUT_LIMIT` when the work journal is full) now ends its provider attempt
  at once. The tool calls of that response no longer run.
- Start refuses an ENTRY message of 127 or more JSON levels with
  `INPUT_LIMIT` when the entry step is an approval, as route preparation
  already did. The human projection lists a stored request whose payload it
  cannot parse as `Content unavailable` instead of omitting it.
- The standalone host reports `INPUT_ERROR` and `SIGNAL_LISTENER_FAILED` on
  stdout before draining, counts dropped stderr diagnostics, and exposes
  `standalone::flush_diagnostics()` for a bounded flush at exit. Argentic
  agents with a missing `SKILL.md` are refused at preflight and Start.
- On Windows, the standalone `--data` root must be owned by the current user
  and have a protected DACL granting access only to that user. The host
  checks existing files and subdirectories, including snapshots. HOST.md
  gives the steps that copy an existing tree into a new private root and
  keep its history, and the fallback of starting with fresh private storage.
- Native local stdio MCP call steps can launch verified project assets from
  a retained snapshot. `HostContext::with_mcp_secrets` supplies each server's
  declared environment variables at spawn.
- Native embeddings can authorize Streamable HTTP MCP endpoints and deliver
  per-server secrets through bearer authentication or named headers. Remote
  calls use pinned destinations and the existing call clock and response limits.
- Codex agents can use MCP tools granted by their effective permissions.
  Argentic owns the upstream connections and routes tool approval requests
  through the existing human approval path.
- Approved Codex MCP calls keep the current policy lease and Stop admission
  gate until the request reaches the transport. Server-wide tool denials skip
  endpoint consent and discovery.
- Streamable HTTP preserves IPv6 interface scopes, sends the negotiated
  protocol version after initialization, and attempts to close stateful
  sessions on shutdown. Remote connection and discovery have deadlines.
  Session DELETE uses the protocol version when known.
- `HostContext::with_remote_mcp_tool_budget_ms` configures the remote MCP
  tool budget for direct call steps and Codex tools. It defaults to 60
  seconds. Local stdio MCP has no default tool budget, but its `initialize`
  (including process start) and tool discovery each have a ten-second limit,
  as for remote MCP. An authored
  `timeoutMs` replaces the default and can grant more time. On host budget
  expiry, a direct call with confirmed termination reports `CALL_FAILED`
  and may follow `onError`. The Codex bridge checks the deadline before
  handing off the HTTP body. Expiry before handoff returns a tool error.
  Unconfirmed termination closes MCP admission immediately, interrupts the
  active Codex turn and reports `MCP_TERMINATION_UNCERTAIN` to the run.
- Native MCP qualification reports direct calls and eligible agent equipment
  per server. Unsupported endpoints block when used by a direct call or
  when an agent can discover the server. `api::qualify_product` uses the
  default Codex registry. `api::qualify_product_with_harnesses` and standalone
  preflight also consider Argentic agents when that harness is configured.
- Native hosts can select a replacement model and effort per agent at Start.
  Inspection and replay read the frozen selection with the original source
  identity.
- Codex work startup has a 30-second deadline through thread start or resume,
  including account verification and updated instructions. On expiry the
  work fails with `AGENT_FAILED` and the host terminates and joins the app-server,
  even when the work has no authored `timeoutMs`.
- Codex 0.171.0 is qualified on macOS ARM64 and Linux ARM64 for the
  read-only profile with private login. The adapter isolates runtime sockets
  and checks the platform's package layout, including the macOS exec-server
  sibling.

- Project opening and compilation share work and allocation budgets across
  parsing, expansion, validation and output. `GRAPH_LIMIT` locates refusals,
  including when diagnostics or the retained compiled plan exceed their limits.
  Approval prompt checks reuse results across converging routes.
- Project readers reserve selected file and ZIP buffers before allocation and
  reuse verified file digests. Diagnostic producers stop at the report cap,
  including JSON escapes. The native compiler preserves `GRAPH_LIMIT` pointers
  and reports its 4,000,000-byte input limit as `INPUT_LIMIT`.
- Project folders pin their root before reading the manifest and members,
  and restore executable flags from the first matching lowercase AgSDL
  sidecar on Windows. Direct local file opens reject reparse points.
- Archive import reports `ARCHIVE_LAYOUT` for unaccounted ZIP bytes.
- Project errors expose a file, local JSON pointer and diagnostic kind.
  Component I/O failures and invalid JSON retain the `PROJECT` code.

- Argentic runtime exposes the selected project files with their original bytes
  and executable flags, and maps assembled JSON pointers to component files.
- Hosts can write a deterministic AgSDL v0.5.0 snapshot archive without Git
  history from an opened project folder or archive.
- Hosts can interrupt and resume an open Codex work, and pause and resume an
  AgSDL 0.4.0 run. Inspection reports holds and pauses, including their retained
  state after an interrupted run. Flow approval deadlines continue during pause.
- Native admission reconciles lost commit acknowledgements for operator
  actions and deliveries before dispatch and work finalization. Resuming a
  paused run preserves arrival order for steer fallbacks and uses the original
  evidence when routing deferred failures, including failed steers and approval
  timeouts.
- Interrupting Codex preserves the first automatic plan reported through
  the end of the turn. The journal preserves action answers and timeouts
  when the hold closes their delivery. Confirmations received during a hold
  retain the steer send's admission checkpoint for replay.
- Stop binds superseded deadlines to physical termination and keeps prior
  results and approval decisions. The agent result and its clock retirement
  reservation commit together. Recovery retains the exact unevaluated clock
  ticket when it fences an interrupted run.
- Run state now stores `lastEventId`. Builds predating `9c49a0e` cannot read
  run state written with this field.
