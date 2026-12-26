"""Reproduce observation races in the review client without a live provider."""

import io
import json
import runpy
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch


script_path = Path(__file__).resolve().parents[2] / "examples/operate.py"
client = SimpleNamespace(**runpy.run_path(str(script_path)))
SCOPE = {"systemStartId": "run", "source": {"revision": "1"}}
QUERY = {**SCOPE, "snapshotId": "snapshot"}


def pending(name):
    return {"id": name, "status": "open", "flowJson": '{"content":{"kind":"flowChoice"}}'}


def first(name, *, open_choice=True):
    projection = {
        "items": [{"kind": "path"}] * 100, "verdict": None, "stopping": False,
        "nextPage": {"scope": QUERY, "offset": 100, "revision": name},
    }
    rows = [{"status": "consumed"}] * 64
    if open_choice:
        rows[0] = pending(name)
    humans = {
        "scope": SCOPE, "requests": rows,
        "nextPage": {"scope": SCOPE, "offset": 64, "cursor": name},
    }
    return {"cursor": {"stamp": name}, "changes": [], "hasMore": False,
            "snapshot": {"projection": projection, "humans": humans}}


def steps(name):
    activation = {"kind": "activation", "value": {"step": [name], "phase": "running"}}
    return {"items": [activation], "nextPage": None}


class ReviewPagination(unittest.TestCase):
    @patch("subprocess.Popen")
    def test_only_the_latest_complete_pair_of_lists_can_prompt_a_person(self, popen):
        requests = {"requests": [pending("last")], "nextPage": None}
        replaced = first("current", open_choice=False)
        replaced["snapshot"]["reason"] = "expired"
        script = [
            first("conflict"), steps("conflict"),
            {"error": {"code": "CONFLICT", "pointer": "continuation"}},
            first("changed"), steps("changed"), requests,
            {"cursor": {"stamp": "between"}, "changes": [{"kind": "work"}] * 128, "hasMore": True},
            {"changes": [{"kind": "answerSubmitted"}], "hasMore": False},
            first("expired"), steps("expired"), requests, replaced,
            steps("current"), requests,
            {"cursor": {"stamp": "done"}, "changes": [{"kind": "usage"}], "hasMore": False},
        ]
        proxy = popen.return_value.__enter__.return_value
        proxy.stdin = io.BytesIO()
        proxy.stdout = io.BytesIO(b'{"ready":true}\n' + b"".join(
            (json.dumps(row if "error" in row else {"result": row}) + "\n").encode()
            for row in script
        ))
        output = io.StringIO()
        args = SimpleNamespace(host="host", data="data")
        with client.connection(args) as call, redirect_stdout(output):
            choice = client.observe(call, QUERY, True, set())
        self.assertEqual(choice, pending("last"))
        self.assertIn("current (running)", output.getvalue())
        for stale in ("conflict", "changed", "expired"):
            self.assertNotIn(stale, output.getvalue())
        sent = [json.loads(line) for line in proxy.stdin.getvalue().splitlines()]
        self.assertEqual(len(sent), len(script))
        self.assertIn({"op": "changes", "query": QUERY, "after": {"stamp": "between"}}, sent)
        self.assertEqual(sent[-3], {"op": "inspect", "query": QUERY,
                                    "continuation": replaced["snapshot"]["projection"]["nextPage"]})
        self.assertEqual(sent[-2], {"op": "humans", "scope": SCOPE,
                                    "continuation": replaced["snapshot"]["humans"]["nextPage"]})
        self.assertEqual(sent[-1], {"op": "changes", "query": QUERY, "after": replaced["cursor"]})


if __name__ == "__main__":
    unittest.main()
