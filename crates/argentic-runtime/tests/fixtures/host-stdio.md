# Standalone host transcript fixtures

`host-stdio-030.jsonl`, `host-stdio-040.jsonl` and `host-stdio-050.jsonl` were
captured from `origin/main` at `f835be35462c3774a20a39b1d26e6153f1467538`.
The example's `output_tests::host_golden::stdio_matches_origin_main` runs
`serve` with scripted stdin and records its serialized stdout. Each edition
has a normal session and a separate session that injects a signal after a
Start command begins. The fixture replaces UUIDs, SHA-256 digests and clock
observations. JSON encoding, embedded JSON and all other bytes are compared
line by line. The AgSDL 0.5.0 source declares `flow.input` and passes a decimal
that would lose precision if decoded as a binary float.

To regenerate the fixtures, run the same test against the revision whose
wire output you intend to pin. Set `ARGENTIC_CAPTURE_HOST_GOLDENS` to the
absolute path of this directory.

```sh
ARGENTIC_CAPTURE_HOST_GOLDENS=/absolute/path/to/crates/argentic-runtime/tests/fixtures \
  cargo test --locked --example argentic-host \
  output_tests::host_golden::stdio_matches_origin_main -- --exact
```

Run this from `crates/argentic-runtime` of the reference checkout. For the
original reference revision, copy `examples/output_tests/host_golden.rs` and
the three JSONL files into that checkout at the same paths. Add
`mod host_golden;` inside the example's `output_tests` module and expose the
reference stdout encoding to the test by adding this function to the example.

```rust
#[cfg(test)]
fn write_wire_line(mut output: impl io::Write, value: &Value) -> io::Result<()> {
    writeln!(output, "{value}")
}
```

Review any fixture diff, then run the test again with capture disabled.
