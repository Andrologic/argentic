"""Regression for unindexed Chat tool call deltas in the benchmark gateway."""

import json
import runpy
from pathlib import Path
import unittest


BENCH = runpy.run_path(str(Path(__file__).with_name("bench-real-models.py")))
Gateway = BENCH["Gateway"]


def observe(turn, calls, finish_reason=None):
    choice = {"delta": {"tool_calls": calls}}
    if finish_reason:
        choice["finish_reason"] = finish_reason
    Gateway.observe(turn, json.dumps({"choices": [choice]}).encode())


class ChatUnindexedTests(unittest.TestCase):
    def test_only_first_choice_zero_contributes_calls_and_text(self):
        def choice(index, name):
            call = {"id": name, "function": {"name": name, "arguments": "{}"}}
            return {"index": index, "delta": {"tool_calls": [call], "content": name}}

        turn = {"path": BENCH["CHAT"]}
        choices = [choice(1, "grep"), choice(0, "read"), choice(0, "list")]
        Gateway.observe(turn, json.dumps({"choices": choices}).encode(), collect_text=True)
        self.assertEqual(turn["tool_calls"], {0: {"id": "read", "name": "read", "arguments": "{}"}})
        self.assertEqual(turn["text"], "read")

    def test_unindexed_calls_keep_distinct_ids_and_reuse_repeated_ids(self):
        turn = {"path": BENCH["CHAT"]}
        observe(turn, [{"id": "a", "function": {"name": "read", "arguments": "{}"}}])
        observe(turn, [{"id": "b", "function": {"name": "grep", "arguments": '{"query":'}}])
        observe(turn, [{"id": "b", "function": {"name": "grep", "arguments": '"word"'}}])
        observe(turn, [{"function": {"arguments": "}"}}], "tool_calls")

        self.assertEqual(turn["tool_calls"], {
            0: {"id": "a", "name": "read", "arguments": "{}"},
            1: {"id": "b", "name": "grep", "arguments": '{"query":"word"}'},
        })


if __name__ == "__main__":
    unittest.main()
