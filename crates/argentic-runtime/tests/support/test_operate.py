"""Reproduce observation races in the review client without a live provider."""

import io
import json
import runpy
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch


script_path = Path(__file__).resolve().parents[2] / "examples/operate.py"
client = SimpleNamespace(**runpy.run_path(str(script_path)))
SCOPE = {"systemStartId": "run", "source": {"revision": "1"}}
QUERY = {**SCOPE, "snapshotId": "snapshot"}


def pending(name):
    return {"id": name, "status": "open",
            "flowJson": '{"content":{"kind":"flowChoice","choices":["yes","no"]}}'}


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


class OperatorDisplay(unittest.TestCase):
    def test_exact_timeouts_do_not_block_the_prompt(self):
        for duration, expected in (
            ("60e3", "1970-01-01 00:01:00.123 UTC"),
            ("61234.0", "1970-01-01 00:01:01.357 UTC"),
            ("1e4400", "hors plage"),
            ("1e10000000000000000000000", "hors plage"),
        ):
            clock = {"kind": "available", "value": {"openedAtMs": "123", "timeoutMs": duration}}
            flow = {"clock": clock, "content": {"title": "Review", "choices": ["yes"]}}
            with self.subTest(duration=duration), redirect_stdout(io.StringIO()) as out:
                with patch("builtins.input", side_effect=["yes", ""]):
                    answer = client.decision({"flowJson": json.dumps(flow)})
                self.assertEqual(answer["choice"], "yes")
                self.assertIn(expected, out.getvalue())
                self.assertLess(len(out.getvalue()), 150)

    def test_refusal_shows_a_single_bounded_diagnostic_without_the_capture(self):
        report = {"capturedRegistryJson": "private", "static": {"diagnostics": [
            {"severity": "warning", "message": "irrelevant"},
        ]}, "runtime": {"diagnostics": [
            {"code": "REFERENCE", "path": "/flow/entry", "message": "Missing " + "x" * 1000},
            {"message": "irrelevant"},
        ]}}
        error = {"code": "UNSUPPORTED", "pointer": "source", "message": json.dumps(report)}
        message = client.preparation_error(error)
        for part in ("REFERENCE", "/flow/entry", "Missing"):
            self.assertIn(part, message)
        self.assertNotIn("private", message)
        self.assertNotIn("irrelevant", message)
        self.assertLess(len(message), 360)
        error["message"] = "Local error. Compile report: " + error["message"]
        self.assertNotIn("private", client.preparation_error(error))

    def test_one_usage_page_per_refresh_even_with_many_agents(self):
        view = {"revision": "2", "stopping": False, "items": [
            {"kind": "activation", "value": {"id": str(i), "step": [str(i)],
             "phase": "running", "agent": "worker", "physical": True}} for i in range(120)
        ], "operatorWorks": {"0": {"kind": "held"}, "1": {"kind": "holding"}}}
        report = {"revision": "2", "detailsTruncated": False,
                  "activations": [{"activationId": "2"}]}
        call = Mock(return_value=report)
        active = client.active_steps(call, QUERY, view)
        call.assert_called_once_with("usage", query=QUERY)
        self.assertIn("resumeWork", active[0])
        self.assertIn("suspension en cours", active[1])
        self.assertEqual(active[2:4], ["2 (admis)", "3 (en attente d’admission)"])
        self.assertEqual(active[12:], ["+108 (en attente d’admission)"])
        view["paused"] = True
        report["detailsTruncated"] = True
        active = client.active_steps(call, QUERY, view)
        self.assertNotIn("resumeWork", active[0])
        self.assertEqual(active[2:4], ["2 (admis)", "3 (admission non vérifiée)"])
        report.update(revision="3", detailsTruncated=False)
        self.assertIn("admission non vérifiée", client.active_steps(call, QUERY, view)[2])

    def test_attestation_ends_live_and_reconnected_follow_without_a_verdict(self):
        view = {"stopping": True, "terminationUncertain": True, "stopRecoveryQuarantined": True,
                "verdict": None, "items": [], "nextPage": None}
        humans = {"requests": [], "nextPage": None}
        initial = {"cursor": "before", "snapshot": {"projection": view, "humans": humans}}
        resolved = {**view, "stopping": False, "stopResolution": {"attestation": "private"}}
        last = {"cursor": "after", "snapshot": {"projection": resolved, "humans": humans}}
        for live in (True, False):
            events = [initial, {"changes": [{"kind": "stopResolved"}]}, last] if live else [last]
            metrics = {"inputTokens": None, "outputTokens": None, "costNanoUsd": None}
            replies = events + [{"status": "consistent"}, last, {"totals": {"metrics": metrics}}]
            call = Mock(side_effect=replies)
            with self.subTest(live=live), redirect_stdout(io.StringIO()) as out:
                self.assertIsNone(client.observe(call, QUERY, not live, set()))
                text = out.getvalue()
                self.assertEqual(text.count("non confirmée"), 1)
                self.assertEqual(text.count("quarantaine"), 1)
                self.assertIn("sans verdict AgSDL", text)
                self.assertIn("hors attestation", text)
                self.assertNotIn("private", text)
                ops = [record.args[0] for record in call.call_args_list]
                self.assertEqual(ops.count("subscribe"), int(live))

    def test_only_accepted_choices_are_shown_as_decisions(self):
        resolution = {"accepted": True, "answer": {"answer": {"choice": "no"}}}
        accepted = {"kind": "consumed", "resolution": resolution}
        self.assertEqual(client.decision_outcome(accepted), '"no"')
        self.assertEqual(client.decision_outcome({"kind": "expired"}), "échéance dépassée")
        self.assertEqual(client.decision_outcome({"kind": "cancelled"}), "décision annulée")
        resolution["accepted"] = False
        self.assertEqual(client.decision_outcome({"kind": "resolved", "resolution": resolution}),
                         "sans décision")

    def test_unverified_decision_has_no_prompt_or_reported_choice(self):
        requests = [{"id": "request", "status": "open",
                     "flowJson": '{"content":{"kind":"flowChoice","choices":[]}}'}]
        view = {"stopping": False, "verdict": None, "items": [], "nextPage": None}
        humans = {"requests": requests, "nextPage": None}
        page = {"cursor": "cursor", "snapshot": {"projection": view, "humans": humans}}
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(RuntimeError, "vérifié"):
            client.observe(Mock(return_value=page), QUERY, True, set())
        view["verdict"] = "interrupted"
        requests[0] = {"id": "request", "status": "unavailable"}
        metrics = {"inputTokens": None, "outputTokens": None, "costNanoUsd": None}
        call = Mock(side_effect=[page, {"status": "diverged"}, page,
                                 {"totals": {"metrics": metrics}}])
        with redirect_stdout(io.StringIO()) as out:
            client.observe(call, QUERY, False, set())
            self.assertIn("Décision indisponible", out.getvalue())
            self.assertNotIn("→", out.getvalue())


if __name__ == "__main__":
    unittest.main()
