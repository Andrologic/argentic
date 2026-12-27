"""Local Cargo runs keep separate artifacts and serialize through test exit."""

import os
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import patch


@unittest.skipUnless(os.name == "posix", "Local Cargo launcher requires flock")
class LocalCargoTests(unittest.TestCase):
    def setUp(self):
        script = Path(__file__).with_name("cargo-local.py")
        self.root = script.resolve().parents[1]
        self.run_cargo = runpy.run_path(str(script))["main"]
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
            "subprocess.call", return_value=0
        ) as cargo:
            self.run_cargo(["runtime", "test", "--", "--exact", test])
        self.git.assert_called_once_with(
            ["git", "rev-parse", "--git-common-dir"], cwd=self.root, text=True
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

    def test_explicit_settings_and_clippy_separator_survive(self):
        settings = {
            "CARGO_BUILD_JOBS": "1",
            "CARGO_PROFILE_DEV_DEBUG": "line-tables-only",
            "RUST_TEST_THREADS": "3",
        }
        with patch.dict(os.environ, settings, clear=True), patch(
            "subprocess.call", return_value=0
        ) as cargo:
            self.run_cargo(["core", "test", "--lib"])
            for key, value in settings.items():
                self.assertEqual(cargo.call_args.kwargs["env"][key], value)
            self.run_cargo(["harness", "clippy", "--", "-D", "warnings"])
            self.assertEqual(cargo.call_args.args[0][-3:], ["--", "-D", "warnings"])

    def test_lock_held_during_command_and_released_after_failure(self):
        import fcntl

        other = os.open(self.common, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, other)

        def failing_test(*args, **kwargs):
            with self.assertRaises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return 101

        with patch("subprocess.call", side_effect=failing_test):
            self.assertEqual(self.run_cargo(["runtime", "test", "--lib"]), 101)
        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
