"""Local Cargo runs keep separate artifacts and serialize through test exit."""

import io
import os
from pathlib import Path
import runpy
import select
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


@unittest.skipUnless(os.name == "posix", "Local Cargo launcher requires flock")
class LocalCargoTests(unittest.TestCase):
    def setUp(self):
        self.script = Path(__file__).resolve().with_name("cargo-local.py")
        self.root = self.script.parents[1]
        self.run_cargo = runpy.run_path(str(self.script))["main"]
        common = tempfile.TemporaryDirectory()
        self.addCleanup(common.cleanup)
        self.common = common.name
        git = patch("subprocess.check_output", return_value=self.common + "\n")
        self.git = git.start()
        self.addCleanup(git.stop)

    def test_local_defaults_preserve_filters_and_isolate_inherited_directories(self):
        inherited = {"CARGO_TARGET_DIR": "/shared", "CARGO_BUILD_BUILD_DIR": "/shared"}
        test = "sqlite::tests::migration_checksums_are_pinned"
        with patch.dict(os.environ, inherited, clear=True), patch(
            "subprocess.Popen"
        ) as cargo:
            cargo.return_value.wait.return_value = 0
            self.run_cargo(["runtime", "test", "--", "--exact", test])
        self.git.assert_called_once_with(
            ["git", "rev-parse", "--git-common-dir"], cwd=self.root, text=True,
            env=cargo.call_args.kwargs["env"],
        )
        args = cargo.call_args.args[0]
        self.assertEqual(args, [
            "cargo", "test", "--locked", "--manifest-path",
            self.root / "crates/argentic-runtime/Cargo.toml",
            "--", "--exact", test,
        ])
        env = cargo.call_args.kwargs["env"]
        for key in inherited:
            self.assertEqual(env[key], str(self.root / "target"))
        self.assertEqual(env["CARGO_BUILD_JOBS"], "2")
        self.assertEqual(env["RUST_TEST_THREADS"], "1")
        self.assertEqual(env["CARGO_PROFILE_DEV_DEBUG"], "0")

    def test_inherited_git_paths_cannot_redirect_the_lock_or_tests(self):
        inherited = dict.fromkeys(
            ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE"), "/other"
        )
        with patch.dict(os.environ, inherited), patch("subprocess.Popen") as cargo:
            cargo.return_value.wait.return_value = 0
            self.run_cargo(["core", "check"])
        for command in (self.git, cargo):
            self.assertTrue(inherited.keys().isdisjoint(command.call_args.kwargs["env"]))

    def test_directory_options_apply_only_before_the_separator(self):
        with patch("subprocess.Popen") as cargo:
            cargo.return_value.wait.return_value = 0
            for flags in (["--target-dir", "/other"], ["--target-dir=/other"]):
                with self.assertRaises(SystemExit) as error, patch("sys.stderr", io.StringIO()):
                    self.run_cargo(["runtime", "build", *flags])
                self.assertEqual(error.exception.code, 2)
            cargo.assert_not_called()
            trailing = ["--", "--target-dir=/test", "--config", "example"]
            config = ["--config", 'build.build-dir="/other"']
            self.run_cargo(["core", "test", *config, *trailing])
            self.assertEqual(cargo.call_args.args[0][5:], [
                *config, "--config", 'build.build-dir="target"', *trailing,
            ])

    def test_explicit_settings_and_clippy_separator_survive(self):
        settings = {
            "CARGO_BUILD_JOBS": "1",
            "CARGO_PROFILE_DEV_DEBUG": "line-tables-only",
            "RUST_TEST_THREADS": "3",
        }
        with patch.dict(os.environ, settings, clear=True), patch(
            "subprocess.Popen"
        ) as cargo:
            cargo.return_value.wait.return_value = 0
            self.run_cargo(["core", "test", "--lib"])
            for key, value in settings.items():
                self.assertEqual(cargo.call_args.kwargs["env"][key], value)
            self.run_cargo(["harness", "clippy", "--", "-D", "warnings"])
            self.assertEqual(cargo.call_args.args[0][-3:], ["--", "-D", "warnings"])

    def test_lock_held_during_command_and_released_after_failure(self):
        import fcntl

        other = os.open(self.common, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, other)

        def failing_test():
            with self.assertRaises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return 101

        with patch("subprocess.Popen") as cargo:
            cargo.return_value.wait.side_effect = failing_test
            self.assertEqual(self.run_cargo(["runtime", "test", "--lib"]), 101)
        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_termination_waits_for_cargo_before_unlocking(self):
        import fcntl

        # Only the launcher receives SIGTERM. Fake Cargo acknowledges the
        # signal, then waits for stdin to close before finishing its cleanup.
        git = Path(self.common) / "git"
        git.write_text('#!/bin/sh\nprintf "%s\\n" "$FAKE_COMMON_DIR"\n')
        git.chmod(0o700)
        cargo = Path(self.common) / "cargo"
        cargo.write_text("""#!/usr/bin/env python3
import os, signal, sys
signal.signal(signal.SIGTERM, lambda *_: os.write(1, b"stopping\\n"))
print("ready", flush=True)
sys.stdin.read()
""")
        cargo.chmod(0o700)
        # A missing or non-executable stub must never fall back to real Cargo.
        (Path(self.common) / "python3").symlink_to(sys.executable)
        env = dict(os.environ, PATH=self.common, FAKE_COMMON_DIR=self.common)
        other = os.open(self.common, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, other)
        with subprocess.Popen(
            [sys.executable, "-B", self.script, "core", "test"], env=env,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        ) as launcher:
            self.assertTrue(select.select([launcher.stdout], [], [], 5)[0])
            self.assertEqual(launcher.stdout.readline(), "ready\n")
            launcher.terminate()
            self.assertTrue(select.select([launcher.stdout], [], [], 5)[0])
            self.assertEqual(launcher.stdout.readline(), "stopping\n")
            with self.assertRaises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
            launcher.communicate(timeout=5)
            self.assertEqual(launcher.returncode, 128 + signal.SIGTERM)
        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
