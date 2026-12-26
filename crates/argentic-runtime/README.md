# Argentic runtime

The runtime embeds SQLx 0.9 SQLite. File and in-memory pools execute the same
queries and transactions. `sqlite::memory()` gives each pool its own SQLite
`memdb` database with database-level locking. On `memdb`, a writer blocks new
readers until commit and its commit waits for existing readers to finish,
while WAL files allow readers and a writer to proceed concurrently. The pool
keeps a connection open for its lifetime. The bundled VFS defaults to a 1 GiB
limit per in-memory database. Writes past the limit fail with `SQLITE_FULL`,
reported as `STORAGE`.

## Schema ownership

`assets/schema/post042.sql` contains the effective engine objects whose table
names start with `engine_flow030_` or `engine_start030_`. It preserves the DDL of
Macro migrations 030, 031 and 033–041, excluding only the four cross-edition
triggers removed by migration 042 or by dropping their 0.2 owner tables. The
Start-entry recording trigger remains. Standalone databases apply the
ordered migrations in `src/sqlite.rs` and store their IDs, UTC timestamps and
SHA-256 checksums in `argentic_schema_migrations`. The current revision in
`argentic_schema_revision` is `standalone-025`.

Macro retains every historical migration, its identities, ordering and backup
validation. UI intentions, their 032/042 migrations and all other application
tables remain Macro-owned. Macro applies its existing migration chain and does
not invoke the standalone initializer. The integration test compares engine
DDL, including indexes, foreign keys, checks and triggers, against that chain
and exercises rollback, entry recording, immutability and foreign-key refusal.

Add future standalone DDL as a new migration with a new revision. Keep applied
migration IDs and SQL stable. Macro applies the engine changes it uses in its
own next migration and transaction. The standalone opener upgrades `post-042`
files after verifying the baseline and any optional objects already present.

The filesystem permission implementation is runtime-owned because normalization
resolves real paths and links. Its TypeScript wire mirrors remain in Macro.

## Native content reader

The reader opens regular files relative to an admitted directory handle on
Linux, Windows and macOS ARM64 14.4 or later. Linux relaunches the running image
through procfs. On macOS, the Swift launcher starts the helper suspended and
uses Security.framework to compare the loaded child's code directory hash with
the running host's. It resumes a matching child and kills and reaps a rejected
child before returning a launch error. Checking the loaded process closes the
race between checking a path and executing it. This protects against replacement
of the executable at its path. A process able to signal the suspended child,
for example with `SIGCONT`, can let a substitute run briefly with the inherited
descriptors before it is refused, but the launcher never uses its output. The launcher does
not use `Process.launchRequirement`: AMFI enforces launch constraints only when
System Integrity Protection is enabled, and a substitute ran on a CI runner
where it was disabled.
On both systems the host calls `content_io::file_helper::initialize` before
normal startup so the child can dispatch. On Windows the runtime opens the file
without following reparse points and waits for its I/O thread to exit on Stop.

The explicit `agsdl-content-qa` feature enables debug QA hooks on macOS.

## Host and test boundaries

`Engine::new()` creates one owned incarnation; cloning an Engine shares that
incarnation. `HostContext` takes explicit policy and network ports. Policy
implementations retain their actual source/configuration guards in the leases.
Native admissions, generation checks, approvals, physical replies and Stop joins
remain engine-owned. Macro keeps capture, configuration approval, commands and
its migration ledger. The read-only replay verifier is shared with Macro; its
verdict explicitly lists evidence outside the replay guarantee.

The internal `src/engine/` tree groups the host by responsibility. `host` owns the
engine incarnation, `flow` owns native transitions, outbox handoff and durable
Stop recovery, and `runtime` supervises executor tasks. `route` handles route
attestations and source verification. `human` owns answers and deadlines, while
`calls` and `work` own native calls and agent work admission. Projections and
diagnostics read those results. `executors/codex` owns the Codex adapter's
admission, session, turn handling and steer receipts. It uses the Codex
app-server client and profile code in `src/agsdl_host_codex`. The Argentic
adapter and the [Claude Code and OpenCode adapters](HOST.md#claude-code-and-opencode)
share the input resolver and native tool registry in `src/agsdl_host_argentic030`.
All adapters register through `harness`. The
`030` suffix on existing Rust types and persisted identifiers is shared by
several AgSDL editions.

Each crate has its own workspace and lockfile. Runtime uses the sibling
`argentic-core` crate; neither crate requires application source files.
The default Rust suite uses native calculations and bundled fixtures. Its
existing HTTP tests start synthetic local servers. Tests requiring a real
provider or assigned QA profile remain explicitly ignored.
On Unix the CLI test peers run under `/usr/bin/python3`. On Linux ARM64 the
[Codex test peer](tests/support/codex_peer.py) needs Python 3.11 or later
to parse the app-server flags with `tomllib`. These tests use no provider
account or installed CLI.

The `editor-parity` development feature preserves the existing TypeScript oracle
replay. It requires Bun and an explicit `ARGENTIC_EDITOR_ROOT` pointing to an
editor checkout. It is separate from the autonomous default suite. Enabling the
feature does not qualify a provider or promote scenario support.

`dev-support` exposes the existing fixed synthetic model peer and bounded checks
for application boundary tests. It exposes no native work authority, human
resolution, physical approval callback or new IPC command. Application
configuration/command tests and TypeScript wire assertions live in Macro.

## Operational host

[HOST.md](HOST.md) documents the standalone JSON-lines executable, the small
`standalone::Host` API, exact policy approval, real Codex write-review inputs,
human answers, Stop/drain and restart behavior. Its fixtures contain no registry,
authority or credentials. Each executable harness requires explicit operator opt-in.

For a complete example, follow the [operator guide](../../docs/revue-orchestree.md).
Start a Unix server, detach a client and reconnect to a pending human decision.
Use `runs` for the Start keys, `capacity` for admission limits and `inbox`
to find pending decisions across runs without exposing their contents.
The [provider-free example](examples/fixtures/deux-verifications.json)
includes a five-second wait. The [client](examples/operate.py) can inspect,
pause, resume and stop a run that supports these controls.
Use `deliver` to address a shared or named instance and `delivery` to check
the receipt by its original key after reconnecting.
The [three-harness review](examples/fixtures/revue-en-trois-versions.json)
uses a continuous author and two independent reviewers. The host can bound
[concurrency](../../docs/scheduling.md), inspect [sessions](../../docs/harness-sessions.md)
and report [usage](../../docs/usage.md). Use `verify` to compare a retained
run with its journals without issuing another model request.

[AgSDL 0.7.0](../../docs/agsdl-070.md) adds durable `wait` steps. Enable
`--resume-after-restart` or `Host::open_resuming` on the first open and on
every restart. The host can resume multiple Argentic conversations and
restore their shared budget alongside completed independent CLI missions.
See the [recovery conditions](../../docs/wait-runtime.md).

From the repository root, install the executable with
`cargo install --locked --path crates/argentic-runtime`. `sqlite::open_file`
validates the standalone revision, ledger and DDL and upgrades legacy files
in a transaction. `standalone::Host` also owns the process lock and fences
previous unfinished runs. See the [storage upgrade guide](HOST.md#upgrade-standalone-storage). Macro retains its own opening
and migration path. `api::interrupt_previous_runs` prepares the Argentic
publication journal at startup for embedded hosts. Push and pull-request CI and manual `full` runs execute the
standalone suites and build `argentic-host`. Manual `reader` runs exercise native
content reads.
