"""Offline tests for the real-model verification summary."""

import importlib.util
from pathlib import Path
import sys
import unittest


SCRIPT = Path(__file__).with_name("summarize-real-models.py")
sys.path.insert(0, str(SCRIPT.parent))
SPEC = importlib.util.spec_from_file_location("summarize_real_models", SCRIPT)
SUMMARY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SUMMARY)


class VerificationSummaryTests(unittest.TestCase):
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
