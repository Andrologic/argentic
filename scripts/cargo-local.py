#!/usr/bin/env python3
"""Run one local Cargo command at a time across linked Linux or macOS worktrees."""

import argparse
import fcntl
import os
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]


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
    args = ["cargo", options.command, "--locked", "--manifest-path", manifest, *argv[2:]]

    env = os.environ.copy()
    # Keep both the final host and Cargo's intermediate files in this checkout.
    env["CARGO_TARGET_DIR"] = env["CARGO_BUILD_BUILD_DIR"] = str(ROOT / "target")
    env.setdefault("CARGO_BUILD_JOBS", "2")
    env.setdefault("CARGO_PROFILE_DEV_DEBUG", "0")
    if options.command == "test":
        env.setdefault("RUST_TEST_THREADS", "1")

    # Use the common directory as a stable lock across worktrees, even when
    # Git metadata is read-only. Keep it until the tests themselves finish.
    common = subprocess.check_output(
        ["git", "rev-parse", "--git-common-dir"], cwd=ROOT, text=True
    ).rstrip("\n")
    lock = os.open(ROOT / common, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("Waiting for another Argentic Cargo command…", file=sys.stderr)
            fcntl.flock(lock, fcntl.LOCK_EX)
        status = subprocess.call(args, cwd=ROOT, env=env)
        return status if status >= 0 else 128 - status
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
