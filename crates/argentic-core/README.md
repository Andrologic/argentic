# Argentic core

Pure AgSDL 0.3.0 through 0.5.0 calculations and flow types. This crate has no storage driver,
process execution, application or Tauri dependency. It embeds the descriptive
harness modules and preserves the integrated exact JSON codec.

`calculation::{compile, work, route}` take encoded JSON and return encoded results
or `calculation::Failure`. Their numeric conversion argument belongs to the
native boundary; authored number lexemes bypass that conversion. Native hosts
normally use `argentic-runtime::calculation`, which supplies the existing scalar
conversion, or `argentic-runtime::standalone::Host` for actual execution.
`durable_json` validates and compares retained JSON without rounding its numbers.
`flow` contains the shared pure state/reducer contracts. A calculated plan or a
module's descriptive capability is never permission to execute it.

`validate_document_json` validates document bytes and returns the diagnostic
report for the authored edition. The caller can use the bundled harness modules or supply its own
module bytes. The Cargo suite checks both published validation corpora through this API.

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
