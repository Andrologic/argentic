"""Offline regressions for repeated tool IDs in observed request histories."""

import sys
from pathlib import Path
import unittest


sys.path.insert(0, str(Path(__file__).parent))
from real_model_observations import ToolObservations


class ToolHistoryTests(unittest.TestCase):
    def setUp(self):
        self.turns = [
            {"tool_calls": {"first": {"id": "reused", "name": "shell",
                                         "arguments": {"command": "first"}}}},
            {"tool_calls": {"second": {"id": "reused", "name": "shell",
                                          "arguments": {"command": "second"}}}},
        ]
        self.history = [
            ("reused", "shell", '{"command":"first"}'),
            ("reused", None, '{"text":"Exit status: 0\\nstdout:\\nfirst result\\nstderr:\\n"}'),
            ("reused", "shell", '{"command":"second"}'),
            ("reused", None, '{"text":"Exit status: 7\\nstdout:\\nsecond result\\nstderr:\\n"}'),
        ]

    def test_reused_id_in_two_turns_assigns_each_distinct_result(self):
        observations = ToolObservations(None)

        observations.observe(self.history, self.turns)

        self.assertEqual(observations.replies, {
            (0, "reused"): ("executed", 0, False),
            (1, "reused"): ("executed", 7, False),
        })

    def test_replaying_complete_history_does_not_duplicate_or_change_results(self):
        observations = ToolObservations(None)
        observations.observe(self.history, self.turns)
        first_results = dict(observations.replies)

        observations.observe(self.history, self.turns)

        self.assertEqual(observations.replies, first_results)
        self.assertEqual(len(observations.replies), 2)

    def test_ambiguous_short_history_does_not_claim_result_then_full_history_resolves(self):
        observations = ToolObservations(None)
        shortened = self.history[:2]

        observations.observe(shortened, self.turns)

        self.assertEqual(observations.replies, {})

        observations.observe(self.history, self.turns)

        self.assertEqual(observations.replies, {
            (0, "reused"): ("executed", 0, False),
            (1, "reused"): ("executed", 7, False),
        })

    def test_replayed_first_exchange_does_not_steal_second_call_result(self):
        self.turns[1]["tool_calls"]["second"]["arguments"] = {"command": "python3 verify.py"}
        observations = ToolObservations(None)
        observations.observe(self.history[:2] * 2, self.turns)
        self.assertTrue(observations.incomplete)
        self.assertNotIn((1, "reused"), observations.replies)

    def test_partial_later_exchange_resolves_when_full_history_arrives(self):
        self.turns[0]["tool_calls"]["first"]["arguments"] = {"command": "pwd"}
        self.turns[1]["tool_calls"]["second"]["arguments"] = {"command": "python3 verify.py"}
        history = [
            ("reused", "shell", '{"command":"pwd"}'),
            ("reused", None, '{"text":"Exit status: 0\\nstdout:\\n/work\\nstderr:\\n"}'),
            ("reused", "shell", '{"command":"python3 verify.py"}'),
            ("reused", None, '{"text":"Exit status: 0\\nstdout:\\nverified\\nstderr:\\n"}'),
        ]
        observations = ToolObservations(None)

        observations.observe(history[:2], self.turns[:1])
        observations.observe(history[2:], self.turns)
        self.assertNotIn((1, "reused"), observations.replies)
        observations.observe(history, self.turns)

        self.assertFalse(observations.incomplete)
        self.assertEqual(observations.replies, {
            (0, "reused"): ("executed", 0, False),
            (1, "reused"): ("executed", 0, False),
        })


if __name__ == "__main__":
    unittest.main()
