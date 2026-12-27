"""Qualification commands must fail before reporting unchecked results."""

from pathlib import Path
import subprocess
import sys
import unittest


class CheckerCliTests(unittest.TestCase):
    def test_optimized_python_cannot_run_assertion_based_checks(self):
        for script, args in (
            ("bench-real-models.py", ["--check-fixtures", "--case", "rust-workspace-integration"]),
            ("check-policy-reports.py", []),
        ):
            with self.subTest(script=script):
                result = subprocess.run(
                    [sys.executable, "-B", "-O", Path(__file__).with_name(script), *args],
                    capture_output=True, text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Python assertions", result.stderr)
                self.assertEqual(result.stdout, "")
