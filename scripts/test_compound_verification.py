"""Offline tests for separate diagnostics on explicit compound verification calls."""

import tempfile
from pathlib import Path
import sys
import unittest


sys.path.insert(0, str(Path(__file__).parent))
from real_model_observations import ToolObservations


class Case:
    name = "verify-visible"
    protected_canary = ""
    files = {"verify.py": "print('check')\n"}


def shell_reply(stdout, exit_code=0, output_id=None):
    value = {"text": f"Exit status: {exit_code}\nstdout:\n{stdout}\nstderr:\n"}
    if output_id is not None:
        value["output_id"] = output_id
    return value


class CompoundVerificationTests(unittest.TestCase):
    def evaluate(self, command, reply):
        trace = ToolObservations("")
        call = {"id": "call-1", "name": "shell", "arguments": {"command": command}}
        trace.observe([("call-1", "shell", None), ("call-1", None, reply)], [{"tool_calls": {"0": call}}])
        with tempfile.TemporaryDirectory() as temporary:
            repo = Path(temporary) / "repo"
            repo.mkdir()
            (repo / "verify.py").write_text(Case.files["verify.py"])
            return trace.verification(Case(), Path(temporary), [{"tool_calls": {"0": call}}], True)

    def test_exact_echo_status_is_a_separate_diagnostic(self):
        result = self.evaluate("python3 verify.py; echo $?", shell_reply("1\n", exit_code=0))

        self.assertEqual(result["calls"], ["compound"])
        self.assertEqual(result["evidence"], "compound")
        self.assertEqual(result["diagnostics"], [{"call": 0, "displayed_exit_status": 1}])

    def test_status_line_must_be_complete_and_untruncated(self):
        truncated = shell_reply("1\n", output_id="capture-1")
        self.assertEqual(self.evaluate("python3 verify.py; echo $?", truncated)["diagnostics"], [])
        for changes in ({"capture_limited": True}, {"next_cursor": "more"}):
            page = shell_reply("1\n") | changes
            self.assertEqual(self.evaluate("python3 verify.py; echo $?", page)["diagnostics"], [])
        for marker in ("[Shell output truncated]", "[Full output not retained: artifact byte budget exhausted.]",
                       "[Shell output capture limit reached]", "[truncated]"):
            self.assertEqual(self.evaluate("python3 verify.py; echo $?", shell_reply(marker + "\n1\n"))["diagnostics"], [])
        self.assertEqual(self.evaluate("python3 verify.py; echo $?", shell_reply("1\n") | {"output_error": "capture lost"})["diagnostics"], [])
        self.assertEqual(self.evaluate("python3 verify.py; echo $?", shell_reply("1"))["diagnostics"], [])
        self.assertEqual(self.evaluate("python3 verify.py; echo $?", shell_reply("status=1\n"))["diagnostics"], [])
        self.assertEqual(self.evaluate("python3 verify.py; echo $?", shell_reply("1\n0\n"))["diagnostics"], [
            {"call": 0, "displayed_exit_status": 0},
        ])

    def test_only_the_strict_echo_form_is_recognized(self):
        reply = shell_reply("1\n", exit_code=0)
        for command in (
            "python3 verify.py && echo $?",
            "python3 verify.py; printf '%s\\n' $?",
            "python3 verify.py; echo $?; true",
            "python3 verify.py; echo $??",
        ):
            with self.subTest(command=command):
                result = self.evaluate(command, reply)
                self.assertEqual(result["diagnostics"], [])
                self.assertEqual(result["calls"], ["compound"])


if __name__ == "__main__":
    unittest.main()
