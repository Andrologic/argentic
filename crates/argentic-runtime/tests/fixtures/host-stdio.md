# Standalone host transcript fixtures

The three `host-stdio-*.jsonl` fixtures originated on main at
`f835be35462c3774a20a39b1d26e6153f1467538`. They now include an answer
submitted with an `answerId`, its duplicate receipt and the conflict from a
different answer using the same key. The other lines match the original
capture.

The binary test `output_tests::host_golden::stdio_matches_transcript` runs
`serve` with scripted stdin and records its serialized stdout. Each edition
has a normal session and a separate session that injects a signal after a
Start command begins. The fixture replaces UUIDs, SHA-256 digests and clock
observations. JSON encoding, embedded JSON and all other bytes are compared
line by line. The AgSDL 0.5.0 source declares `flow.input` and passes a decimal
that would lose precision if decoded as a binary float.

To regenerate the fixtures, run the test in `crates/argentic-runtime` at the
revision whose wire output you intend to pin. Set
`ARGENTIC_CAPTURE_HOST_GOLDENS` to the absolute path of this directory.

```sh
ARGENTIC_CAPTURE_HOST_GOLDENS=/absolute/path/to/crates/argentic-runtime/tests/fixtures \
  cargo test --locked --bin argentic-host \
  output_tests::host_golden::stdio_matches_transcript -- --exact
```

Compare the fixture diff to the intended wire change and run the test again
with capture disabled.
