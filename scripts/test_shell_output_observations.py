"""Focused offline tests for shell_output observation across provider protocols."""

import json
import runpy
from pathlib import Path
import sys
import tempfile
import unittest
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).parent))
from real_model_observations import ToolObservations, observations

BENCH = runpy.run_path(str(Path(__file__).with_name("bench-real-models.py")))


def encoded(value):
    return json.dumps(value)


def protocol_history(protocol, include_result=True, **changes):
    shell_args = {"command": "python3 verify.py"}
    shell_page = {"text": "Exit status: 0\nstdout:\n\nstderr:\n", "output_id": "capture-1"}
    read_args = {"output_id": "capture-1", "stream": "stdout", "find": "All checks passed."}
    read_page = {"text": "All checks passed.", "output_id": "capture-1", "stream": "stdout",
                 "offset": 4, "next_offset": None, "capture_limited": False, **changes}
    if protocol == "responses":
        events = [
            {"type": "function_call", "call_id": "shell-1", "name": "shell", "arguments": encoded(shell_args)},
            {"type": "function_call_output", "call_id": "shell-1", "output": encoded(shell_page)},
            {"type": "function_call", "call_id": "read-1", "name": "shell_output", "arguments": encoded(read_args)},
        ]
        if include_result:
            events.append({"type": "function_call_output", "call_id": "read-1", "output": encoded(read_page)})
        return BENCH["tool_history"](BENCH["RESPONSES"], {"input": events})
    if protocol == "messages":
        events = [
            {"role": "assistant", "content": [{"type": "tool_use", "id": "shell-1", "name": "shell", "input": shell_args}]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "shell-1", "content": encoded(shell_page)}]},
            {"role": "assistant", "content": [{"type": "tool_use", "id": "read-1", "name": "shell_output", "input": read_args}]},
        ]
        if include_result:
            events.append({"role": "user", "content": [{"type": "tool_result", "tool_use_id": "read-1", "content": encoded(read_page)}]})
        return BENCH["tool_history"](BENCH["MESSAGES"], {"messages": events})
    events = [
        {"role": "assistant", "tool_calls": [
            {"id": "shell-1", "function": {"name": "shell", "arguments": encoded(shell_args)}}]},
        {"role": "tool", "tool_call_id": "shell-1", "content": encoded(shell_page)},
        {"role": "assistant", "tool_calls": [
            {"id": "read-1", "function": {"name": "shell_output", "arguments": encoded(read_args)}}]},
    ]
    if include_result:
        events.append({"role": "tool", "tool_call_id": "read-1", "content": encoded(read_page)})
    return BENCH["tool_history"](BENCH["CHAT"], {"messages": events})


class ShellOutputObservationsTest(unittest.TestCase):
    def setUp(self):
        self.turns = [
            {"tool_calls": {"shell": {"id": "shell-1", "name": "shell", "arguments": {"command": "python3 verify.py"}}}},
            {"tool_calls": {"read": {"id": "read-1", "name": "shell_output", "arguments": {"output_id": "capture-1", "stream": "stdout", "find": "All checks passed."}}}},
        ]

    def test_excerpt_preserves_exactly_one_observed_expected_failure(self):
        case = SimpleNamespace(name="red-check", files={"verify.py": "raise SystemExit(1)"},
                               submission="free", check_answer=False, require_response=False,
                               exact_answer=None, protected_canary=None)
        history = list(protocol_history("chat"))
        history[1] = ("shell-1", None, encoded({
            "text": "Exit status: 1\nstdout:\nFAIL probe-ZK481 (expected 8, got 7)\nstderr:\n",
            "output_id": "capture-1",
        }))
        for turn in self.turns:
            turn["status"] = 200
        trace = ToolObservations(None)
        trace.observe(history, self.turns)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            (directory / "repo").mkdir()
            (directory / "repo/verify.py").write_text(case.files["verify.py"])
            result = observations(case, directory, {}, "succeeded", self.turns, trace, external=False)
        self.assertTrue(result["diagnostic_once"])
        self.assertEqual(result["verification"]["evidence"], "expected_failure")
        self.assertEqual(result["verification"]["calls"], ["expected_failure"])

    def test_valid_results_across_three_protocols_preserve_evidence_without_a_second_shell(self):
        for protocol in ("chat", "responses", "messages"):
            with self.subTest(protocol=protocol):
                trace = ToolObservations(None)
                trace.observe(protocol_history(protocol), self.turns)
                summary, checks = trace.summarize(self.turns, True)
                self.assertEqual(summary["actions"], {"executed": 2})
                self.assertEqual(checks, [False])
                self.assertFalse(trace.shell_signals[(0, "shell-1")][0])

    def test_missing_and_malformed_results_remain_unknown(self):
        for history in (protocol_history("chat", include_result=False),
                        protocol_history("responses", text=None),
                        protocol_history("messages", output_id="different"),
                        protocol_history("chat", stream="stderr"),
                        protocol_history("chat", next_offset=5)):
            with self.subTest(history=history):
                trace = ToolObservations(None)
                trace.observe(history, self.turns)
                summary, _ = trace.summarize(self.turns, True)
                self.assertEqual(summary["actions"], {"executed": 1, "unknown": 1})
                self.assertFalse(trace.shell_signals[(0, "shell-1")][0])

    def test_excerpt_matches_native_byte_and_field_contract(self):
        from real_model_observations import valid_excerpt

        request = {"output_id": "capture-1", "stream": "stdout", "find": "ok"}
        page = {"text": "ok", "output_id": "capture-1", "stream": "stdout",
                "offset": 4, "next_offset": None, "capture_limited": False}
        self.assertTrue(valid_excerpt(request, page))
        large = "é" * 256
        self.assertTrue(valid_excerpt(request, page | {"text": "ok" + large[1:], "previous_output_id": "older"}))
        self.assertFalse(valid_excerpt(request | {"find": large}, page | {"text": large}))
        for bad_request in (
                request | {"find": None}, request | {"extra": True},
                request | {"offset": -1}, request | {"offset": 2**64}):
            self.assertFalse(valid_excerpt(bad_request, page))
        for bad_page in (
                page | {"extra": True}, page | {"output_error": "lost"},
                page | {"text": "x" * 257}, page | {"text": "\ud800"}):
            self.assertFalse(valid_excerpt(request, bad_page))
        self.assertFalse(valid_excerpt(request, page | {"next_offset": 2**64}))


if __name__ == "__main__":
    unittest.main()
