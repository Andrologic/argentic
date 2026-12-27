"""Qualification commands must fail before reporting unchecked results."""

from pathlib import Path
import subprocess
import sys
import unittest


class CheckerCliTests(unittest.TestCase):
    def test_optimized_python_cannot_run_assertion_based_checks(self):
        scripts = Path(__file__).parent
        for script, args in (
            (scripts / "bench-real-models.py", ["--check-fixtures", "--case", "rust-workspace-integration"]),
            (scripts / "check-policy-reports.py", []),
            (scripts.parent / "docs/audit-harnais/sondes_prerequis.py", ["--controls", __file__]),
        ):
            with self.subTest(script=script):
                result = subprocess.run(
                    [sys.executable, "-B", "-O", script, *args],
                    capture_output=True, text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Python assertions", result.stderr)
                self.assertEqual(result.stdout, "")
