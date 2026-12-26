# Argentic core

Pure calculations and flow types for AgSDL 0.3.0, 0.4.0, 0.5.0 and 0.7.0.
This crate has no storage driver,
process execution, application or Tauri dependency. It embeds the descriptive
harness modules and preserves the integrated exact JSON codec.

`VERSION` reports the linked crate version. Use `document_schema_json` for
the embedded schema bytes used by Argentic, or
`harness_module` for a bundled adapter manifest. The experimental input
contract derives its schema in memory and has no separate schema file.

`calculation::{compile, work, route}` take encoded JSON and return encoded results
or `calculation::Failure`. Their numeric conversion argument belongs to the
native boundary; authored number lexemes bypass that conversion. Native hosts
normally use `argentic-runtime::calculation`, which supplies the existing scalar
conversion, or `argentic-runtime::standalone::Host` for actual execution.
`durable_json` validates and compares retained JSON without rounding its numbers.
`flow` contains the shared pure state/reducer contracts. A calculated plan or a
module's descriptive capability is never permission to execute it.

An AgSDL 0.7.0 `wait` requires a native host capability named `wait`.
`flow::reduce_at` takes the host's UTC time in milliseconds. Each wait
admission records its absolute deadline in `FlowState030::waits` and its
timestamp in the transition receipt. The host orders a `Wake` event
with other events and supplies its clock reading. The reducer preserves the
upstream producer and refuses an early wake. See [AgSDL 0.7.0](../../docs/agsdl-070.md).

Use `validate_portable_document_json` for interchange checks. The ordinary
reader and compiler retain Argentic's historical 0.5.0 `mcp.requestSecret`
field. The portable reader rejects this extension, as do both readers for
0.7.0. Use `accept_launch_input` for an explicit JSON launch value and
`accept_run_input` to validate a captured entry message.

`validate_document_json` validates document bytes and returns a report whose
`contract` identifies the validation schema. For an unknown document edition,
the report keeps the 0.3.0 fallback marker and the `SHAPE` diagnostic at
`/contract` names the requested edition and the supported choices, including
the run-input prototype. Callers can use the bundled harness modules or supply
their own module bytes. Modules support only 0.3.0 and 0.4.0. The Cargo suite
checks both published validation corpora through this API.

```sh
cargo test --locked --manifest-path crates/argentic-core/Cargo.toml --all-targets -- --test-threads=1
cargo test --locked --manifest-path crates/argentic-core/Cargo.toml --doc
```

Run these commands from the repository root. The default Rust suites need no
editor checkout or Bun. Editor oracle replay remains an
explicit development feature of the runtime. See the runtime's `README.md` and
`HOST.md` for operational use, platform limitations and native ownership.

## Fuzzing

The regular test suite runs 48 generated cases per property. To run the
standalone fuzz workspace with AddressSanitizer, install `cargo-fuzz` and
run this from `crates/argentic-core`:

```sh
for target in json_codec document_validation graph_compile; do
  mkdir -p "fuzz/corpus/$target"
  cargo +nightly fuzz run "$target" "fuzz/corpus/$target" "fuzz/seeds/$target" -- \
    -max_total_time=120 -max_len=8192
done
```

The **Argentic core fuzz** workflow runs weekly and on demand, with 60 seconds per target.
