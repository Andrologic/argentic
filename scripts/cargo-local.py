#!/usr/bin/env python3
"""Run one local Cargo command at a time across linked Linux or macOS worktrees."""

import argparse
import fcntl
import os
from pathlib import Path
import signal
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]


def run_cargo(args, env):
    # A supervisor may cancel just the launcher. Forward cancellation to Cargo
    # and its workers, keeping the worktree lock until Cargo actually exits.
    process = None
    interrupted = None

    def forward(signum, _frame):
        nonlocal interrupted
        interrupted = signum
        if process is not None and process.returncode is None:
            try:
                os.killpg(process.pid, signum)
            except ProcessLookupError:
                pass  # Cargo exited while the signal was being delivered.

    previous = {
        sig: signal.signal(sig, forward)
        for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM)
    }
    try:
        process = subprocess.Popen(args, cwd=ROOT, env=env, start_new_session=True)
        if interrupted is not None:  # Cancellation arrived during startup.
            forward(interrupted, None)
        status = process.wait()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    if interrupted is not None:
        return 128 + interrupted
    return status if status >= 0 else 128 - status


def main(argv):
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog="Pass Cargo flags after the command. Uses --locked and this worktree's target/.",
    )
    parser.add_argument("crate", choices=("core", "harness", "runtime"))
    parser.add_argument("command", choices=("check", "clippy", "build", "test"))
    # argparse.REMAINDER would eat a leading -- meant for Clippy or libtest.
    options = parser.parse_args(argv[:2])
    manifest = ROOT / "crates" / f"argentic-{options.crate}" / "Cargo.toml"
    flags = argv[2:]
    split = flags.index("--") if "--" in flags else len(flags)
    cargo_flags = flags[:split]
    names = {flag.partition("=")[0] for flag in cargo_flags}
    if "--target-dir" in names:
        parser.error("--target-dir would override this worktree's target/. Use Cargo directly.")
    if "--config" in names:
        # A command-line config (including a file) outranks CARGO_BUILD_BUILD_DIR.
        # Cargo resolves this last override relative to ROOT, its working directory.
        cargo_flags.extend(["--config", 'build.build-dir="target"'])
    args = [
        "cargo", options.command, "--locked", "--manifest-path", manifest,
        *cargo_flags, *flags[split:],
    ]

    env = os.environ.copy()
    # Hooks can export paths into a different repository or temporary index.
    for key in (
        "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    ):
        env.pop(key, None)
    # Keep both the final host and Cargo's intermediate files in this checkout.
    env["CARGO_TARGET_DIR"] = env["CARGO_BUILD_BUILD_DIR"] = str(ROOT / "target")
    env.setdefault("CARGO_BUILD_JOBS", "2")
    env.setdefault("CARGO_PROFILE_DEV_DEBUG", "0")
    if options.command == "test":
        env.setdefault("RUST_TEST_THREADS", "1")

    # Use the common directory as a stable lock across worktrees, even when
    # Git metadata is read-only. Keep it until the tests themselves finish.
    common = subprocess.check_output(
        ["git", "rev-parse", "--git-common-dir"], cwd=ROOT, text=True, env=env
    ).rstrip("\n")
    lock = os.open(ROOT / common, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("Waiting for another Argentic Cargo command…", file=sys.stderr)
            fcntl.flock(lock, fcntl.LOCK_EX)
        return run_cargo(args, env)
    finally:
        os.close(lock)


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except KeyboardInterrupt:
        sys.exit(130)
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode)
    except OSError as error:
        sys.exit(f"cargo-local: {error}")
