"""Regressions for streamed tool fragments observed by the benchmark gateway."""

import json
import runpy
from pathlib import Path
import unittest


BENCH = runpy.run_path(str(Path(__file__).with_name("bench-real-models.py")))
Gateway = BENCH["Gateway"]


def observe(turn, event):
    Gateway.observe(turn, json.dumps(event).encode())


class ToolFragmentsTests(unittest.TestCase):
    def test_split_name_and_repeated_prefix(self):
        turn = {"path": BENCH["CHAT"]}
        for name in ("shell", "_out", "shell_output"):
            observe(turn, {"choices": [{"delta": {"tool_calls": [
                {"index": 0, "id": "x", "function": {"name": name}},
            ]}}]})
        self.assertEqual(turn["tool_calls"][0]["name"], "shell_output")

    def test_chat_repeated_identifiers_and_names_do_not_duplicate_calls(self):
        turn = {"path": BENCH["CHAT"]}
        observe(turn, {"choices": [{"delta": {"tool_calls": [
            {"index": 1, "id": "call_b", "function": {"name": "second", "arguments": "{\"y\":"}},
            {"index": 0, "id": "call_a", "function": {"name": "first", "arguments": "{\"x\":"}},
        ]}}]})
        observe(turn, {"choices": [{"delta": {"tool_calls": [
            {"index": 1, "id": "call_b", "function": {"name": "second", "arguments": "2}"}},
            {"index": 0, "id": "call_a", "function": {"name": "first", "arguments": "1}"}},
        ]}}]})

        self.assertEqual(list(turn["tool_calls"]), [0, 1])
        self.assertEqual(turn["tool_calls"], {
            0: {"id": "call_a", "name": "first", "arguments": "{\"x\":1}"},
            1: {"id": "call_b", "name": "second", "arguments": "{\"y\":2}"},
        })

    def test_responses_item_done_without_arguments_preserves_stream(self):
        item = {"type": "function_call", "call_id": "call_a", "name": "shell"}
        arguments = '{"command":"pwd"}'
        added = {"type": "response.output_item.added", "output_index": 0, "item": item | {"arguments": ""}}
        delta = {"type": "response.function_call_arguments.delta", "output_index": 0, "delta": arguments}
        done = {"type": "response.function_call_arguments.done", "output_index": 0, "arguments": arguments}
        for sequence in ([added, delta], [added, done], [added, delta | {"delta": arguments[:6]}, done],
                         [delta, added], [done, added], [delta, added | {"item": item | {"arguments": arguments[:6]}}]):
            with self.subTest(sequence=sequence):
                turn = {"path": BENCH["RESPONSES"]}
                for event in sequence:
                    observe(turn, event)
                observe(turn, {"type": "response.output_item.done", "output_index": 0, "item": item})
                observe(turn, {"type": "response.completed", "response": {}})
                self.assertEqual(turn["tool_calls"], {
                    0: {"id": "call_a", "name": "shell", "arguments": arguments},
                })


if __name__ == "__main__":
    unittest.main()
