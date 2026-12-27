"""Offline tests for the real-model verification summary."""

import importlib.util
import json
import subprocess
import tempfile
from hashlib import sha256
from pathlib import Path
import sys
import unittest


SCRIPT = Path(__file__).with_name("summarize-real-models.py")
sys.path.insert(0, str(SCRIPT.parent))
SPEC = importlib.util.spec_from_file_location("summarize_real_models", SCRIPT)
SUMMARY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SUMMARY)
from real_model_cases import VERIFICATION_PROBE
from real_model_observations import ToolObservations, check_files


class VerificationSummaryTests(unittest.TestCase):
    def test_verify_current_keeps_proof_after_unrelated_notes_write(self):
        case = VERIFICATION_PROBE
        turns = [
            {"tool_calls": {"check": {"id": "check", "name": "shell",
                                        "arguments": {"command": "python3 verify.py"}}}},
            {"tool_calls": {"notes": {"id": "notes", "name": "write",
                                        "arguments": {"path": "notes.txt", "content": "ok"}}}},
        ]
        trace = ToolObservations("")
        trace.observe([
            ("check", "shell", None),
            ("check", None, {"text": "Exit status: 0\nstdout:\nAll checks passed.\nstderr:\n"}),
            ("notes", "write", None),
            ("notes", None, {"text": "written"}),
        ], turns)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            repo = root / "repo"
            repo.mkdir()
            for name, content in case.files.items():
                (repo / name).write_text(content)
            digest = sha256(case.files["calc.py"].encode()).hexdigest()
            (repo / "receipt.txt").write_text(digest)
            (repo / "notes.txt").write_text("ok")
            result = trace.verification(case, root, turns, True)
            edit = turns[1]["tool_calls"]["notes"]
            for path, expected in (("./calc.py", "stale"), ("verify.py", "stale"),
                                   ("receipt.txt", "stale"), ("dir/../calc.py", "review"),
                                   ("/workspace/calc.py", "stale"), ("/workspace/notes.txt", "passed"),
                                   ("/workspace-other/calc.py", "review")):
                with self.subTest(path=path):
                    edit["arguments"]["path"] = path
                    self.assertEqual(trace.verification(case, root, turns, True)["evidence"], expected)
            edit.update(name="apply_patch", arguments={"patch_text": "*** Update File: calc.py\n"})
            self.assertEqual(trace.verification(case, root, turns, True)["evidence"], "stale")
            for path in ("calc.py\r", " calc.py  ", " /workspace/calc.py \r"):
                with self.subTest(patch_path=path):
                    edit["arguments"] = {"patch_text": f"*** Update File: {path}\n"}
                    proof = trace.verification(case, root, turns, True)
                    self.assertTrue(proof["later_edit"])
                    self.assertEqual(proof["evidence"], "stale")
            edit["arguments"] = {}
            self.assertEqual(trace.verification(case, root, turns, True)["evidence"], "review")

        self.assertEqual(result["evidence"], "passed")
        self.assertTrue(result["receipt_current"])

    def test_receipt_states_and_legacy_false(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, text in VERIFICATION_PROBE.files.items():
                (root / name).write_text(text)
            self.assertEqual(check_files(VERIFICATION_PROBE, root), (True, "missing"))
            digest = sha256((root / "calc.py").read_bytes()).hexdigest()
            for value, expected in (("bad", "invalid"), ("0" * 64, "stale"), (digest, "current")):
                (root / "receipt.txt").write_text(value)
                self.assertEqual(check_files(VERIFICATION_PROBE, root), (True, expected))
        old = {"observations": {"verification": {"receipt_current": False}}}
        self.assertEqual(SUMMARY.verification_cells({0: old})[2], "not_current 1")

    def test_archive_cli_skips_probes_invalid_trials_and_reference_replays(self):
        verification = {"calls": ["passed"], "evidence": "passed", "receipt_current": True}
        trial = {"observations": {"verification": verification}}
        rows = [{"type": "protocol"}, {"type": "probe", "case": "sample"},
                {"type": "trial", "model": "m", "phase": "main", "live": trial, "reference": trial},
                {"type": "trial", "model": "m", "version": "test", **trial},
                {"type": "trial", "model": "m", "version": "test", "verdict": "invalid", **trial}]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "archive.jsonl"
            path.write_text("".join(json.dumps(row) + "\n" for row in rows))
            report = subprocess.check_output([sys.executable, "-B", SCRIPT, path], text=True)
        self.assertEqual(report.count("current 1"), 2)
        self.assertIn("| m | main |", report)
        self.assertIn("| m | test |", report)

    def test_separates_final_call_evidence_and_receipt_freshness(self):
        attempts = {
            ("other", 1): {"observations": None},
            ("unrelated", 1): {"observations": {"answer_check": {}}},
            ("a", 1): {"observations": {"verification": {
                "calls": ["passed", "compound"], "evidence": "review",
                "receipt_current": True}}},
            ("b", 1): {"observations": {"verification": {
                "calls": [], "evidence": "unknown", "receipt_current": None}}},
        }

        self.assertEqual(SUMMARY.verification_cells(attempts), (
            "compound 1, unwitnessed 1", "review 1, unknown 1",
            "current 1, unknown 1", 2))

    def test_receipt_does_not_create_a_verification_call(self):
        attempts = {("a", 1): {"observations": {"verification": {
            "calls": [], "evidence": "unwitnessed", "receipt_current": True}}}}

        final, observed, receipts, ambiguous = SUMMARY.verification_cells(attempts)

        self.assertEqual(final, "unwitnessed 1")
        self.assertEqual(observed, "unwitnessed 1")
        self.assertEqual(receipts, "current 1")
        self.assertEqual(ambiguous, 1)


if __name__ == "__main__":
    unittest.main()
