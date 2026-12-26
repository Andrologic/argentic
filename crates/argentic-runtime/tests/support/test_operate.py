"""Reproduce observation races in the review client without a live provider."""

import io
import json
import runpy
import unittest
from contextlib import contextmanager, nullcontext, redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch


script_path = Path(__file__).resolve().parents[2] / "examples/operate.py"
client = SimpleNamespace(**runpy.run_path(str(script_path)))
SCOPE = {"systemStartId": "run", "source": {"revision": "1"}}
QUERY = {**SCOPE, "snapshotId": "snapshot"}


def pending(name):
    request = human("flowChoice", title="Approuver ?", choices=["yes", "no"])
    flow = dict(json.loads(request["flowJson"]), id=name, workIds=["work-" + name])
    return dict(request, id=name, workIds=flow["workIds"], flowJson=json.dumps(flow))


def first(name, *, open_choice=True):
    projection = {
        "scope": QUERY, "total": "101", "revision": name,
        "items": [{"kind": "path"}] * 100, "verdict": None, "stopping": False,
        "nextPage": {"scope": QUERY, "offset": 100, "revision": name},
    }
    rows = [{"id": str(i), "status": "consumed"} for i in range(64)]
    if open_choice:
        rows[0] = pending(name)
    humans = {
        "scope": SCOPE, "total": "65", "requests": rows,
        "nextPage": {"scope": SCOPE, "offset": 64, "cursor": name},
    }
    return {"cursor": {"stamp": name}, "changes": [], "hasMore": False,
            "snapshot": {"projection": projection, "humans": humans}}


def steps(name):
    activation = {"kind": "activation", "value": {"step": [name], "phase": "running"}}
    return {"scope": QUERY, "total": "101", "revision": name, "items": [activation], "nextPage": None}


def human(kind, **content):
    base = {"id": kind, "revision": "1", "workIds": ["work"]}
    clock = {"kind": "available", "value": {"openedAtMs": "123", "timeoutMs": "60e3"}}
    flow = {**base, "scope": SCOPE, "clock": clock, "state": {"kind": "open"},
            "content": {"kind": kind, **content}}
    return {**base, "status": "open", "flowJson": json.dumps(flow)}


def question(name="day", **constraints):
    field = {"type": "string", "minLength": 2, **constraints}
    schema = {"type": "object", "required": ["action"], "properties": {
        "action": {"enum": ["accept", "decline", "cancel"]},
        "content": {"type": "object", "properties": {name: field}, "required": [name]},
    }}
    contract = {"kind": "available", "value": {"protocol": "mcp", "schemaJson": json.dumps(schema)}}
    return human("question", question="Quel jour ?", expectedResponse="Jour de la semaine",
                 answerContract=contract)


def snapshot(*requests, verdict=None):
    projection = {"scope": QUERY, "items": [], "verdict": verdict, "stopping": False, "nextPage": None}
    humans = {"scope": SCOPE, "requests": requests, "nextPage": None}
    return {"cursor": "cursor", "snapshot": {"projection": projection, "humans": humans}}


class OperatorCommands(unittest.TestCase):
    def test_only_a_host_without_lookup_falls_back_to_inventory_pages(self):
        args = SimpleNamespace(action="review", request="z", data="data", host="host",
                               entry_file=None, no_entry=False)
        run = {"requestId": "z"}
        first_page = {"result": {"runs": [{"requestId": "a"}], "nextPage": "a"}}
        last_page = {"result": {"runs": [run], "nextPage": None}}
        for error, pages in [
            ("INVALID_COMMAND", [first_page, last_page]),
            ("INVALID_COMMAND", [first_page, first_page]),
            ("STORAGE", []),
        ]:
            lines = [{"ready": True}, {"error": {"code": error}}, *pages]
            proxy = Mock(stdin=io.BytesIO(), stdout=io.BytesIO(
                b"".join(json.dumps(line).encode() + b"\n" for line in lines)))
            with patch("subprocess.Popen", return_value=nullcontext(proxy)), client.connection(args) as call:
                if pages and pages[-1] == last_page:
                    self.assertEqual(client.locate(call, args), run)
                else:
                    with self.assertRaises(RuntimeError):
                        client.locate(call, args)
            commands = [json.loads(line) for line in proxy.stdin.getvalue().splitlines()]
            self.assertEqual(commands[0], {"op": "lookupRun", "requestId": "z"})
            self.assertEqual(commands[1:], [
                {"op": "runs", "page": {}},
                {"op": "runs", "page": {"afterRequestId": "a"}},
            ] if pages else [])

    def test_exact_lookup_alone_decides_whether_a_request_exists(self):
        args = SimpleNamespace(action="watch", request="revue-é", entry_file=None, no_entry=False)
        run = {"requestId": args.request}
        call = Mock(return_value={"runs": [run], "nextPage": None})
        self.assertEqual(client.locate(call, args), run)
        call.assert_called_once_with("lookupRun", requestId=args.request)
        for reply in [
            {"runs": [], "nextPage": None},
            {"runs": [{"requestId": "revue-e"}]},
            {"runs": [run, run]},
            {"runs": [], "nextPage": "revue-e"},
        ]:
            call = Mock(return_value=reply)
            with self.assertRaises(RuntimeError):
                client.locate(call, args)
            call.assert_called_once_with("lookupRun", requestId=args.request)

    def test_withheld_records_cannot_prove_that_a_start_is_missing(self):
        incomplete = {"runs": [], "nextPage": "a", "unavailableRuns": 1}
        last = {"runs": [], "nextPage": None}
        call = Mock(side_effect=[incomplete, last])
        with self.assertRaisesRegex(RuntimeError, "Inventaire incomplet"):
            client.lookup_from_inventory(call, "z")
        known = {"runs": [{"requestId": "z"}], "nextPage": None}
        self.assertEqual(client.lookup_from_inventory(Mock(side_effect=[incomplete, known]), "z"), known)
        args = SimpleNamespace(action="start", request="z", entry_file=None, no_entry=False)
        call = Mock(return_value=dict(last, unavailableRuns=1))
        with self.assertRaisesRegex(RuntimeError, "recherche"):
            client.locate(call, args)
        call.assert_called_once_with("lookupRun", requestId="z")

    def test_checking_an_entry_during_shutdown_never_dispatches_start(self):
        for runs in [[], [{"requestId": "z"}]]:
            args = SimpleNamespace(action="start", request="z", entry_file="entry.json", no_entry=False)
            call = Mock(side_effect=[{"runs": runs, "nextPage": None}, {"shutdownStarted": True}])
            with self.assertRaisesRegex(RuntimeError, "status"):
                client.locate(call, args)
            self.assertEqual([invocation.args[0] for invocation in call.call_args_list], ["lookupRun", "capacity"])

    def test_graphless_start_sends_null_and_revalidates_exact_retries(self):
        run = {"requestId": "demo", "source": SCOPE["source"], "receipt": {"identity": QUERY}}
        report = {"plan": {"entry": None}, "static": {"valid": True}, "runtime": {"supported": True}}
        argv = ["operate.py", "start", "demo", "--data", "data", "--no-entry"]
        for existing in [False, True]:
            replies = [{"runs": [run] if existing else []}, {"shutdownStarted": False}]
            call = Mock(side_effect=replies + ([run] if existing else [report, run]))
            with patch.dict(client.main.__globals__, connection=lambda args: nullcontext(call)):
                with patch("sys.argv", argv), redirect_stdout(io.StringIO()):
                    client.main()
            expected = ["lookupRun", "capacity", "start"] if existing else [
                "lookupRun", "capacity", "preflight", "start"
            ]
            self.assertEqual([item.args[0] for item in call.call_args_list], expected)
            if not existing:
                self.assertEqual(call.call_args_list[2].kwargs, {"entry": None})
            call.assert_called_with("start", requestId="demo", entry=None)

        args = SimpleNamespace(action="start", request="demo", entry_file=None, no_entry=True)
        call = Mock(side_effect=[{"runs": []}, {}, dict(report, plan={"entry": ["review"]})])
        with self.assertRaisesRegex(RuntimeError, "exige un message"):
            client.locate(call, args)
        call.assert_called_with("preflight", entry=None)

    def test_explicit_entry_replay_still_uses_exact_utf8(self):
        args = SimpleNamespace(action="start", request="z", entry_file="entry.json", no_entry=False)
        raw = '{"resources":{"dossier":{"value":{"clé":123.00}}}}\r\n'
        call = Mock(side_effect=[{"runs": [{"requestId": "z"}]}, {}, {}])
        with patch("builtins.open", return_value=io.BytesIO(raw.encode())):
            client.locate(call, args)
        call.assert_called_with("start", requestId="z", entry={"deliveryId": "z", "messageJson": raw})

    def test_delivery_commands_never_start_a_run_when_the_request_is_missing(self):
        for action in ("deliver", "delivery"):
            args = SimpleNamespace(action=action, request="demo", entry_file=None, no_entry=False)
            call = Mock(return_value={"runs": []})
            with self.assertRaisesRegex(RuntimeError, "introuvable"):
                client.locate(call, args)
            call.assert_called_once_with("lookupRun", requestId="demo")

    def test_selecting_an_agent_never_falls_back_to_a_whole_run_control(self):
        run = {"requestId": "demo", "source": SCOPE["source"], "receipt": {"identity": QUERY}}
        activation = '["run","work",0]'
        for action, kind in (("pause", "interruptWork"), ("resume", "resumeWork")):
            argv = ["operate.py", action, "demo", "--data", "data",
                    "--operation-id", "id", "--activation-id", activation]
            call = Mock(side_effect=[{"runs": [run]}, {"eventId": "operator-event"}])
            with patch.dict(client.main.__globals__, connection=lambda args: nullcontext(call)):
                with patch("sys.argv", argv), redirect_stdout(io.StringIO()):
                    client.main()
            call.assert_called_with("controlRun", input={
                "scope": QUERY, "requestId": "id", "action": {"kind": kind, "activationId": activation}
            })
            self.assertEqual(call.call_count, 2)

    def test_invalid_operation_flags_fail_before_opening_a_connection(self):
        deliver = ["deliver", "--operation-id", "id", "--agent", "a", "--mode", "queue",
                   "--message-file", "message.json"]
        for flags in [
            ["resume"], ["stop", "--operation-id", ""],
            ["pause", "--activation-id", "", "--operation-id", "pause"],
            ["stop", "--activation-id", "agent", "--operation-id", "stop"],
            ["review", "--operation-id", "new"], ["status", "--all-requests"],
            ["review", "--decision-id"], ["review", "--decision-id", " "],
            ["review", "--decision-id", "a", "--decision-id", "b"], ["watch", "--decision-id", "a"],
            ["watch", "--entry-file", "message.json"],
            ["session"], ["response"], ["session", "--activation-id", ""],
            ["response", "--activation-id", "  "], ["sessions", "--activation-id", "work"],
            ["usage", "--entry-file", "message.json"],
            ["watch", "--no-entry"], ["start", "--no-entry", "--entry-file", "entry.json"],
            ["review", "--message-file", "note"], ["pause", "--operation-id", "id", "--agent", "a"],
            ["start", "--mode", "queue"], ["status", "--instance", "test"],
            deliver[:-2], ["deliver", *deliver[3:]], [*deliver, "--activation-id", "work"],
            [*deliver, "--mode", "direct"], [*deliver, "--agent", " "],
            [*deliver, "--instance", "new"], [*deliver, "--instance", ""],
            [*deliver, "--instance", "démo"], [*deliver, "--instance", "a" * 65],
            [*deliver, "--operation-id", "é" * 65],
            [*deliver, "--operation-id", " \t"], ["pause", "--operation-id", "\u00a0"],
            ["resume", "--operation-id", " "], ["stop", "--operation-id", "\t"],
            ["delivery"], ["delivery", "--operation-id", ""], ["delivery", "--operation-id", "é" * 65],
            ["delivery", "--operation-id", "x", "--message-file", "message.json"],
            ["delivery", "--operation-id", "x", "--activation-id", "work"],
            ["delivery", "--operation-id", "x", "--mode", "queue"],
        ]:
            argv = ["operate.py", flags[0], "demo", "--data", "data", *flags[1:]]
            with patch("sys.argv", argv), patch("subprocess.Popen") as proxy:
                with self.subTest(flags=flags), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    client.main()
                proxy.assert_not_called()

    def test_status_never_subscribes_or_prompts_even_during_an_unsettled_replay(self):
        page = snapshot(pending("review"))
        page["snapshot"]["projection"]["revision"] = "1"
        terminal = snapshot(verdict="succeeded")
        for state in ("running", "unsettled"):
            totals = {"metrics": {"inputTokens": None, "outputTokens": None, "costNanoUsd": None}}
            steps = [page] if state == "running" else [terminal, {"status": state}, terminal, {"totals": totals}]
            call = Mock(side_effect=steps)
            with self.subTest(state=state), redirect_stdout(io.StringIO()) as out, patch("builtins.input") as prompt:
                client.observe(call, QUERY, False, {}, once=True)
                self.assertIn("Décision en attente" if state == "running" else "unsettled", out.getvalue())
                self.assertNotIn("subscribe", [item.args[0] for item in call.call_args_list])
                prompt.assert_not_called()


class HostReadouts(unittest.TestCase):
    def invoke(self, action, *replies):
        greeting = {"ready": True, "runs": ["PRIVATE"]}
        lines = b"".join(json.dumps(line).encode() + b"\n" for line in (greeting, *replies))
        proxy = Mock(stdin=io.BytesIO(), stdout=io.BytesIO(lines))
        argv = ["operate.py", "--data", "data", action]
        with patch("sys.argv", argv), patch("subprocess.Popen", return_value=nullcontext(proxy)):
            with redirect_stdout(io.StringIO()) as out, patch("builtins.input") as prompt:
                client.main()
                prompt.assert_not_called()
        return out.getvalue(), [json.loads(line) for line in proxy.stdin.getvalue().splitlines()]

    def item(self, name, timeout=None, **fields):
        return {"startRequestId": name, "systemStartId": "r\u202e", "requestId": "id\x1b", "revision": "0",
                "kind": "flowChoice", "openedAtMs": "123", "timeoutMs": timeout, "paused": False, **fields}

    def test_inbox_restarts_before_printing_and_follows_an_entirely_withheld_page(self):
        first = {"offset": 64, "cursor": "old"}
        new = {"offset": 64, "cursor": "new"}
        more = {"offset": 128, "cursor": "next"}
        stale = {"result": {"requests": [self.item("PRIVATE")], "nextPage": first, "unavailableRequests": 1}}
        conflict = {"error": {"code": "CONFLICT", "pointer": "continuation", "message": "PRIVATE"}}
        hidden = {"result": {"requests": [], "nextPage": new, "unavailableRequests": 64}}
        later = self.item("plan", "1e3", openedAtMs="60000", kind="plan", plan="PRIVATE")
        untimed = self.item("question", kind="question", question="PRIVATE")
        middle = {"result": {"requests": [untimed, later], "nextPage": more}}
        early = self.item("démo\n", "60e3", paused=True, title="PRIVATE", flowJson="PRIVATE")
        action = self.item("action", "61234.0", kind="actionApproval", actionJson="PRIVATE")
        last = {"result": {"requests": [action, early], "nextPage": None, "unavailableRequests": 2}}
        out, calls = self.invoke("inbox", stale, conflict, hidden, middle, last)
        self.assertEqual(calls, [{"op": "inbox"}, {"op": "inbox", "continuation": first}, {"op": "inbox"},
                                 {"op": "inbox", "continuation": new}, {"op": "inbox", "continuation": more}])
        rows = out.splitlines()
        self.assertEqual(rows[0], 'Démarrage "démo\\n" · systemStartId "r\\u202e" · demande "id\\u001b" · révision "0"'
                                   ' · Choix du workflow · exécution en pause · échéance 1970-01-01 00:01:00.123 UTC')
        self.assertIn("Plan · échéance 1970-01-01 00:01:01.000 UTC", rows[1])
        self.assertIn("Autorisation d’action · échéance 1970-01-01 00:01:01.357 UTC", rows[2])
        self.assertIn("Question MCP · sans échéance", rows[3])
        self.assertIn("Décisions indisponibles 66", out)
        self.assertIn("review CLÉ --decision-id ID", out)
        self.assertIn("--all-requests", out)
        for value in ("PRIVATE", "expirée", "dépassée"):
            self.assertNotIn(value, out)

    def test_inbox_orders_exact_deadlines_even_when_the_clock_cannot_display_them(self):
        requests = [self.item("one", "9007199254740992"), self.item("two", "9007199254740993"),
                    self.item("three", "1e4400"), self.item("four", "1e10000000000000000000000"),
                    self.item("five", "10e9999999999999999999999", openedAtMs="124"),
                    self.item("six", "1.1e10000000000000000000000"), self.item("seven")]
        out, calls = self.invoke("inbox", {"result": {"requests": requests[::-1], "nextPage": None}})
        self.assertEqual(calls, [{"op": "inbox"}])
        lines = [line.partition(" · ")[0] for line in out.splitlines() if line.startswith("Démarrage ")]
        self.assertEqual(lines, ['Démarrage "' + request["startRequestId"] + '"' for request in requests])
        self.assertEqual(out.count("hors plage"), 4)
        self.assertNotIn("--all-requests", out)
        self.assertLess(len(out), 2000)

    def test_inbox_stops_after_three_conflicts_or_one_stalled_cursor_without_printing(self):
        cursor = {"offset": 64, "cursor": "same"}
        first = {"requests": [self.item("never shown")], "nextPage": cursor}
        for replies, message in [
            ([first, client.PageChanged()] * 3, "Relancez inbox"),
            ([first, first], "curseur"),
            ([dict(first, nextPage=dict(cursor, offset=0))], "curseur"),
        ]:
            call = Mock(side_effect=replies)
            with self.subTest(message=message), redirect_stdout(io.StringIO()) as out:
                with self.assertRaisesRegex(RuntimeError, message):
                    client.show_inbox(call)
                self.assertEqual(call.call_count, len(replies))
                self.assertEqual(out.getvalue(), "")
        empty = {"requests": [], "nextPage": None}
        self.assertEqual(self.invoke("inbox", {"result": empty})[0], "Aucune décision ouverte.\n")
        withheld = dict(empty, unavailableRequests=1)
        self.assertEqual(self.invoke("inbox", {"result": withheld})[0], "Décisions indisponibles 1\n")

    def test_runs_follows_withheld_pages_and_only_prints_public_identifiers_and_warnings(self):
        first = {"runs": [], "nextPage": "PRIVATE", "unavailableRuns": 100}
        run = {"requestId": "démo\n\x1b", "receipt": {"identity": dict(QUERY, systemStartId="r\u202e")},
               "interrupted": True, "stopRecoveryQuarantined": True, "source": "PRIVATE", "messageJson": "PRIVATE"}
        last = {"runs": [run], "nextPage": None, "unavailableRuns": 2}
        out, commands = self.invoke("runs", {"result": first}, {"result": last})
        self.assertEqual(commands, [{"op": "runs", "page": {}}, {"op": "runs", "page": {"afterRequestId": "PRIVATE"}}])
        self.assertEqual(out, 'Démarrage "démo\\n\\u001b" · systemStartId "r\\u202e" · interruption enregistrée'
                              ' · arrêt en quarantaine\nEnregistrements indisponibles 102\n')

    def test_runs_distinguishes_empty_withheld_and_stalled_pages(self):
        empty = {"runs": [], "nextPage": None}
        self.assertIn("Aucun démarrage", self.invoke("runs", {"result": empty})[0])
        withheld = dict(empty, unavailableRuns=1)
        self.assertEqual(self.invoke("runs", {"result": withheld})[0], "Enregistrements indisponibles 1\n")
        page = {"result": dict(withheld, nextPage="x")}
        with self.assertRaisesRegex(RuntimeError, "curseur"):
            self.invoke("runs", page, page)

    def test_capacity_keeps_overlapping_groups_separate_and_distinguishes_shutdown_from_unlimited(self):
        count = {"limit": 1, "active": 1, "uncertain": 1, "waiting": 2}
        agents = {"global": dict(count, limit=None), "harnesses": {"codex": count},
                  "groups": {"a": count, "b\t": dict(count, cooldownRemainingMs=400)},
                  "runs": {"run": count}, "source": "PRIVATE"}
        report = {"availableStartSlots": None, "availableRunSlots": 3, "maxActiveWorkPerRun": 1, "agents": agents}
        out, commands = self.invoke("capacity", {"result": report})
        self.assertEqual(commands, [{"op": "capacity"}])
        self.assertIn("Places de démarrage sans plafond · places d’exécution 3 · travaux par exécution au plus 1", out)
        self.assertNotIn("PRIVATE", out)
        self.assertNotIn("Arrêt engagé", out)
        for label in ["Global", 'Harnais "codex"', 'Groupe "a"', 'Groupe "b\\t"', 'Exécution "run"']:
            self.assertIn(label + " · réservées 1 · dont incertaines 1 · en attente 2", out)
        self.assertEqual(out.count("délai restant 400 ms"), 1)
        closed = dict(report, shutdownStarted=True, availableStartSlots=0, availableRunSlots=0)
        out, commands = self.invoke("capacity", {"result": closed})
        self.assertIn("Arrêt engagé", out)
        self.assertIn("Places de démarrage 0 · places d’exécution 0", out)
        self.assertEqual(commands, [{"op": "capacity"}])

    def test_host_read_errors_do_not_print_private_diagnostics(self):
        for action in ("runs", "capacity", "inbox"):
            with self.subTest(action=action):
                with self.assertRaisesRegex(RuntimeError, "STORAGE") as error:
                    self.invoke(action, {"error": {"code": "STORAGE", "message": "PRIVATE"}})
                self.assertNotIn("PRIVATE", str(error.exception))

    def test_only_host_reads_omit_the_key_and_they_reject_options_for_individual_runs(self):
        for args in [["status"], ["start", "--no-entry"], ["runs", "demo"], ["capacity", "demo"],
                     ["inbox", "demo"], ["inbox", "--all-requests"], ["inbox", "--operation-id", "id"],
                     ["inbox", "--decision-id", "a"],
                     ["runs", "--operation-id", "id"], ["capacity", "--activation-id", "id"],
                     ["runs", "--no-entry"], ["capacity", "--agent", "a"], ["runs", "--all-requests"]]:
            with self.subTest(args=args), patch("sys.argv", ["operate.py", "--data", "data", *args]):
                with patch("subprocess.Popen") as proxy, redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit):
                        client.main()
                    proxy.assert_not_called()


class OperatorReadouts(unittest.TestCase):
    def invoke(self, action, replies, *flags):
        run = {"requestId": "demo", "source": SCOPE["source"], "receipt": {"identity": QUERY}}
        call = Mock(side_effect=[{"runs": [run]}, *replies])
        argv = ["operate.py", action, "demo", "--data", "data", *flags]
        with patch.dict(client.main.__globals__, connection=lambda args: nullcontext(call)):
            with patch("sys.argv", argv), redirect_stdout(io.StringIO()) as out, patch("builtins.input") as prompt:
                client.main()
                prompt.assert_not_called()
        self.assertEqual(call.call_args_list[0].args, ("lookupRun",))
        return out.getvalue(), call.call_args_list[1:]

    def test_delivery_lookup_is_passive_even_if_the_receipt_has_not_arrived(self):
        key = "é" * 64
        report = {"scope": QUERY, "deliveryId": key, "revision": "25", "verdict": None,
                  "stopping": False, "terminationUncertain": False, "delivery": None,
                  "messageJson": "PRIVATE"}
        with patch("builtins.open") as opened:
            out, calls = self.invoke("delivery", [report], "--operation-id", key)
            opened.assert_not_called()
        self.assertEqual([item.args[0] for item in calls], ["lookupDelivery"])
        self.assertEqual(calls[0].kwargs, {"query": QUERY, "deliveryId": key})
        self.assertIn("Aucun reçu", out)
        self.assertIn("encore être accepté", out)
        self.assertNotIn("PRIVATE", out)
        for invalid in [dict(report, scope=SCOPE), dict(report, deliveryId="other")]:
            with self.assertRaisesRegex(RuntimeError, "cette clé"):
                self.invoke("delivery", [invalid], "--operation-id", key)

    def test_delivery_lookup_preserves_a_whitespace_only_key_from_another_client(self):
        key = " \t\u00a0\n"
        report = {"scope": QUERY, "deliveryId": key, "revision": "25", "verdict": None,
                  "stopping": False, "terminationUncertain": False, "delivery": None}
        out, calls = self.invoke("delivery", [report], "--operation-id", key)
        self.assertEqual([item.args[0] for item in calls], ["lookupDelivery"])
        self.assertEqual(calls[0].kwargs["deliveryId"], key)
        self.assertIn(json.dumps(key, ensure_ascii=False), out)

    def test_delivery_lookup_distinguishes_pause_and_stop_attestation_from_receipt(self):
        report = {"scope": QUERY, "deliveryId": "id", "revision": "25", "verdict": None,
                  "stopping": False, "terminationUncertain": False, "delivery": None}
        paused, calls = self.invoke("delivery", [dict(report, paused=True)], "--operation-id", "id")
        self.assertIn("ne lève pas la pause globale", paused)
        self.assertIn("encore être accepté", paused)
        self.assertEqual([item.args[0] for item in calls], ["lookupDelivery"])
        for state in [dict(stopAttested=True), dict(stopping=True), dict(verdict="interrupted")]:
            with self.subTest(state=state):
                out, calls = self.invoke("delivery", [dict(report, **state)], "--operation-id", "id")
                self.assertIn("Aucun reçu", out)
                self.assertNotIn("encore être accepté", out)
                self.assertEqual("ne confirme pas la remise" in out, bool(state.get("stopAttested")))
                self.assertEqual([item.args[0] for item in calls], ["lookupDelivery"])

    def test_delivery_lookup_distinguishes_target_admission_and_confirmed_receipt(self):
        report = {"scope": QUERY, "deliveryId": "id", "revision": "25", "verdict": None,
                  "stopping": False, "terminationUncertain": False}
        target = '["run","work",0]'
        pending = {"eventId": "event", "acceptedRevision": "17", "activationId": "note",
                   "agentName": "worker", "instance": None, "delivery": "steer", "phase": "running",
                   "sequence": "5", "statuses": ["sent"], "admitted": False, "targetActivationId": target,
                   "steerFailure": None, "steeredInto": None, "messageJson": "PRIVATE", "text": "PRIVATE"}
        consumed = ["sent", "delivered", "consumed"]
        for status, delivery, expected in [
            ("pending", pending, "La cible seule"),
            ("uncertain", dict(pending, steerFailure="STEER_UNCERTAIN"), "Remise incertaine"),
            ("confirmed", dict(pending, phase="done", statuses=consumed, steeredInto=target),
             "Guidage reçu par le travail " + target),
            ("fallback", dict(pending, admitted=True, statuses=["sent", "fallback", "delivered"]),
             "travail distinct"),
            ("queued", dict(pending, delivery="queue", admitted=True, targetActivationId=None,
                            statuses=consumed, phase="done"), "L’envoi au fournisseur n’est pas garanti"),
        ]:
            with self.subTest(status=status):
                result = dict(report, delivery=delivery, terminationUncertain=status == "uncertain")
                out, calls = self.invoke("delivery", [result], "--operation-id", "id")
                self.assertEqual([item.args[0] for item in calls], ["lookupDelivery"])
                self.assertIn("Activation note", out)
                self.assertIn('"acceptedRevision": "17"', out)
                self.assertIn(expected, out)
                self.assertNotIn("PRIVATE", out)
                self.assertEqual("Guidage reçu" in out, status == "confirmed")
                self.assertEqual("Travail admis" in out, delivery["admitted"])
                self.assertEqual("Fin physique" in out, status == "uncertain")

    def test_delivery_lookup_failure_never_falls_back_to_replaying_the_message(self):
        args = SimpleNamespace(data="data", host="host", operation_id="id")
        lines = [{"ready": True}, {"error": {"code": "INVALID_COMMAND", "message": "PRIVATE"}}]
        proxy = Mock(stdin=io.BytesIO(), stdout=io.BytesIO(
            b"".join(json.dumps(line).encode() + b"\n" for line in lines)))
        with patch("subprocess.Popen", return_value=nullcontext(proxy)), client.connection(args) as call:
            with self.assertRaisesRegex(RuntimeError, "INVALID_COMMAND") as error:
                client.show_delivery(call, QUERY, args)
        self.assertNotIn("PRIVATE", str(error.exception))
        self.assertEqual(json.loads(proxy.stdin.getvalue()),
                         {"op": "lookupDelivery", "query": QUERY, "deliveryId": "id"})

    def test_delivery_preserves_raw_message_and_prints_only_the_correlated_receipt(self):
        raw = '{"prompt":[{"value":{"t":"PRIVATE-é","n":1.2300,"z":-0}}]}\r\n'
        key = "é" * 64
        receipt = {"deliveryId": key, "eventId": "event", "revision": "2", "scope": QUERY}
        flags = ["--agent", "worker", "--message-file", "message.json", "--operation-id", key]
        for mode, instance in [("queue", None), ("steer", "agent-0_test")]:
            extra = ["--instance", instance] if instance else []
            with patch("builtins.open", return_value=io.BytesIO(raw.encode())) as opened:
                out, calls = self.invoke("deliver", [dict(receipt, messageJson=raw)],
                                         *flags, "--mode", mode, *extra)
            opened.assert_called_once_with("message.json", "rb")
            self.assertEqual([item.args[0] for item in calls], ["deliver"])
            self.assertEqual(calls[0].kwargs["input"], {
                "deliveryId": key, "agentName": "worker", "instance": instance, "delivery": mode,
                "scope": QUERY, "messageJson": raw,
            })
            self.assertIn("event", out)
            self.assertIn("sessions", out)
            self.assertNotIn("PRIVATE", out)
        for invalid in [dict(receipt, deliveryId="other"), dict(receipt, scope=SCOPE)]:
            with patch("builtins.open", return_value=io.BytesIO(b"{}")):
                with self.assertRaisesRegex(RuntimeError, "Reçu inattendu"):
                    self.invoke("deliver", [invalid], *flags, "--mode", "queue")

    def test_delivery_enforces_a_utf8_byte_limit_before_sending(self):
        args = SimpleNamespace(operation_id="id", agent="worker", instance=None, mode="queue",
                               message_file="message.json")
        raw = ("é" * 500_000).encode()
        with patch("builtins.open", return_value=io.BytesIO(raw)):
            self.assertEqual(len(client.read_message("f", client.MAX_MESSAGE_BYTES)), 500_000)
        for payload, cause in [(raw + b"\n", RuntimeError), (b"\x80", UnicodeDecodeError)]:
            call = Mock()
            with patch("builtins.open", return_value=io.BytesIO(payload)), self.assertRaises(cause):
                client.deliver(call, QUERY, args)
            call.assert_not_called()

    def test_sessions_expose_external_delivery_status_and_never_the_message(self):
        message = {"sender": "host", "sequence": "7", "delivery": "steer", "statuses": ["sent"],
                   "targetActivationId": "recipient", "steerFailure": "STEER_UNCERTAIN",
                   "messageJson": "PRIVATE"}
        page = dict(steps("current"), total="2")
        entry = page["items"][0]["value"]
        entry.update(agent="reader", id="work", message=dict(message, targetActivationId="entry-target"))
        page["items"].append({"kind": "activation", "value": dict(entry, step=None, id="note", message=message)})
        out, _ = self.invoke("sessions", [page])
        self.assertEqual(out.count("Remise"), 1)
        self.assertIn("recipient", out)
        self.assertIn("STEER_UNCERTAIN", out)
        self.assertNotIn("entry-target", out)
        self.assertNotIn("PRIVATE", out)

    def test_sessions_enumerate_completed_agents_and_restart_from_a_changed_page(self):
        def agent(index):
            return {"kind": "activation", "value": {
                "id": f'["s","f","entry","activation",{index}]', "step": ["read"], "phase": "done",
                "agent": "Pierre", "workText": "PRIVATE", "message": {"value": "PRIVATE"},
            }}

        old = first("old")["snapshot"]["projection"]
        old["items"][0] = agent(999)
        current = first("new")["snapshot"]["projection"]
        current["items"] = [agent(i) for i in range(100)]
        last = dict(steps("new"), items=[agent(100)])
        out, calls = self.invoke("sessions", [old, client.PageChanged(), current, last])
        self.assertEqual([item.args[0] for item in calls], ["inspect"] * 4)
        self.assertEqual(calls[2].kwargs, {"query": QUERY})
        self.assertEqual(calls[3].kwargs["continuation"], current["nextPage"])
        ids = [line.removeprefix("Activation ") for line in out.splitlines() if line.startswith("Activation ")]
        self.assertEqual(ids, [agent(i)["value"]["id"] for i in range(101)])
        self.assertNotIn("PRIVATE", out)

    def test_sessions_refuse_an_incomplete_inventory_or_a_stalled_cursor(self):
        page = first("v")["snapshot"]["projection"]
        for replies in [
            [dict(page, nextPage=None)], [page, page], [page, steps("other")],
            [page, client.PageChanged()] * 3,
        ]:
            with self.assertRaises(RuntimeError):
                self.invoke("sessions", replies)

    def test_control_characters_in_activation_ids_are_escaped_without_losing_the_id(self):
        identifier = '["run","\u202edirection","activation",0]'
        page = dict(steps("current"), total="1")
        page["items"][0]["value"].update(agent="reader", id=identifier)
        out, _ = self.invoke("sessions", [page])
        self.assertNotIn("\u202e", out)
        self.assertIn("Activation (chaîne JSON) " + json.dumps(identifier), out)

    def test_session_and_response_target_only_the_explicit_activation(self):
        args = {"systemStartId": "run", "activationId": '["s","f","entry","activation",0]'}
        flags = ["--activation-id", args["activationId"]]
        out, calls = self.invoke("session", [dict(args, response="available")], *flags)
        self.assertEqual(calls[0].args, ("session",))
        self.assertEqual(calls[0].kwargs, args)
        self.assertIn("available", out)
        with self.assertRaisesRegex(RuntimeError, "activation"):
            self.invoke("session", [dict(args, activationId="other")], *flags)
        raw = '{"amount":9007199254740993.00,"tag":"12","marker":-0}'
        for response, text in [
            (None, "Aucune réponse acceptée."),
            ({"text": None, "finishedBy": "turnEnded", "results": {}}, "Texte null"),
            ({"text": "\x1b[2J", "finishedBy": "submit", "results": {"report": raw}}, raw),
        ]:
            out, calls = self.invoke("response", [{"response": response}], *flags)
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0].args, ("response",))
            self.assertEqual(calls[0].kwargs, args)
            self.assertIn(text, out)
            self.assertNotIn("\x1b", out)

    def test_usage_displays_coverage_for_all_groups_from_one_page(self):
        measures = {
            "inputTokens": {"coverage": "complete", "value": "123456789012345678901234"},
            "outputTokens": {"coverage": "partial", "value": "0"},
            "costNanoUsd": {"coverage": "unknown", "value": None},
        }
        totals = dict(activations="101", partial="1", missing="0", inconsistent="0", metrics=measures)
        report = dict(scope=QUERY, revision="7", totals=totals, detailsTruncated=True,
                      byHarness={"opencode": totals}, byAgent={"author": totals},
                      byModel={"tiny": totals}, activations=[{"activationId": "PRIVATE"}])
        out, calls = self.invoke("usage", [report])
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0].args, ("usage",))
        self.assertEqual(calls[0].kwargs, {"query": QUERY})
        for label in ["Total", 'Harnais "opencode"', 'Agent "author"', 'Modèle "tiny"']:
            line, = [line for line in out.splitlines() if line.startswith(label + " ")]
            actual = json.loads(line[len(label):])
            self.assertEqual(actual["activations"], "101")
            for name, value in measures.items():
                self.assertEqual(actual[name], value)
        self.assertNotIn("PRIVATE", out)


class TargetedReview(unittest.TestCase):
    def invoke(self, identifier, replies, *, answers=(), all_requests=False, error=None):
        run = {"requestId": "demo", "source": SCOPE["source"], "receipt": {"identity": QUERY}}
        call = Mock(side_effect=[{"runs": [run]}, *replies])
        argv = ["operate.py", "review", "demo", "--data", "data", "--decision-id", identifier]
        if all_requests:
            argv.append("--all-requests")
        connected = False
        inputs = iter(answers)

        @contextmanager
        def connection(args):
            nonlocal connected
            connected = True
            try:
                yield call
            finally:
                connected = False

        def read(prompt):
            self.assertFalse(connected)
            return next(inputs)

        with patch.dict(client.main.__globals__, connection=connection), patch("sys.argv", argv):
            with redirect_stdout(io.StringIO()) as out, patch("builtins.input", side_effect=read) as prompt:
                with self.assertRaisesRegex(RuntimeError, error) if error else nullcontext():
                    client.main()
        self.assertEqual(prompt.call_count, len(answers))
        self.assertEqual(call.call_count, len(replies) + 1)
        self.assertNotIn("PRIVATE", out.getvalue())
        self.assertEqual(sum(item.args[0] == "answer" for item in call.call_args_list), 0 if error else 1)
        return out.getvalue(), call.call_args_list

    def test_selects_only_the_second_page_target_and_returns_immediately_after_one_receipt(self):
        target = pending("cible")
        before = snapshot(pending("PRIVATE"))
        cursor = {"scope": SCOPE, "offset": 1, "cursor": "next"}
        before["snapshot"]["humans"].update(total="2", nextPage=cursor)
        activations = [{"kind": "activation", "value": {"id": "work-" + name, "phase": "running", "step": [name]}}
                       for name in ("PRIVATE", "cible")]
        before["snapshot"]["projection"].update(paused=True, items=activations)
        last = {"scope": SCOPE, "total": "2", "requests": [target], "nextPage": None}
        verified = {"cursor": "stable", "changes": [], "hasMore": False}
        after = snapshot(target, pending("PRIVATE"))
        out, calls = self.invoke("cible", [before, last, verified, after, {"receipt": "ok"}], answers=["yes", "vu"])
        self.assertEqual([item.args[0] for item in calls], ["lookupRun", "changes", "humans", "changes",
                                                          "changes", "answer"])
        self.assertEqual(calls[2].kwargs["continuation"], cursor)
        self.assertEqual(calls[-1].kwargs["input"], {
            "scope": SCOPE, "requestId": "cible", "expectedRevision": "1", "answerId": "review-cible",
            "answer": {"kind": "approval", "choice": "yes", "comment": "vu"},
        })
        self.assertIn("Exécution en pause", out)
        self.assertIn('Étape concernée ["cible"]', out)
        self.assertIn('Demande "cible" révision "1"', out)
        self.assertNotIn("Étapes actives", out)
        self.assertEqual(out.count("Réponse déposée"), 1)

    def test_no_fallback_before_the_prompt_or_after_a_race(self):
        target, other = pending("cible"), pending("PRIVATE")
        closed = dict(target, status="consumed")
        flow = json.loads(target["flowJson"])
        rejected = [snapshot(other), snapshot(closed, other), snapshot(target, closed), snapshot(target, target),
                    snapshot(dict(target, status="uncertain"), other), snapshot(target, verdict="cancelled"),
                    snapshot(dict(target, flowJson="invalid"), other)]
        for field in ("stopping", "stopRecoveryQuarantined", "terminationUncertain"):
            page = snapshot(target, other)
            page["snapshot"]["projection"][field] = True
            rejected.append(page)
        for key in ("humans", "projection"):
            page = snapshot(target, other)
            page["snapshot"][key]["scope"] = {"systemStartId": "another"}
            rejected.append(page)
        for change in ({"scope": QUERY}, {"id": "other"}, {"revision": "2"}, {"workIds": ["other"]},
                       {"clock": {"kind": "unavailable"}}, {"state": {"kind": "expired"}}):
            rejected.append(snapshot(dict(target, flowJson=json.dumps(dict(flow, **change))), other))
        for index, page in enumerate(rejected):
            with self.subTest(case=index):
                self.invoke("cible", [page], error="vérifier|absente")
                self.invoke("cible", [snapshot(target), page], answers=["yes", ""], error="vérifier|absente")
        changed = dict(flow, content=dict(flow["content"], title="nouveau choix"))
        after = snapshot(dict(target, flowJson=json.dumps(changed)))
        self.invoke("cible", [snapshot(target), after], answers=["yes", ""], error="a changé")

    def test_agent_requests_keep_their_explicit_opt_in_and_consent_prompts(self):
        raw = '{"nativeRequest":{"method":"read","params":{"n":1}}}'
        action = human("actionApproval", title="Lecture", actionJson=raw)
        for target, answers in [(human("plan", plan="A"), ["approuver", ""]), (action, ["autoriser", ""]),
                                (question(), ["répondre", "lundi", "envoyer"])]:
            page = snapshot(pending("PRIVATE"), target)
            with self.subTest(kind=target["id"]):
                self.invoke(target["id"], [page], error="--all-requests")
                out, calls = self.invoke(target["id"], [page, page, {"receipt": "ok"}],
                                         all_requests=True, answers=answers)
                self.assertEqual(calls[-1].kwargs["input"]["requestId"], target["id"])
                self.assertNotIn("lundi", out)


class HumanReview(unittest.TestCase):
    def test_equal_titles_identify_each_step_and_revision_before_input(self):
        requests = [pending("a"), pending("b")]
        page = snapshot(*requests)
        works = [
            {"id": "work-a", "step": ["administration"], "phase": "running", "nearestFanoutIndex": "0"},
            {"id": "work-b", "step": ["exploitation"], "phase": "running", "agent": "agent-b"},
        ]
        page["snapshot"]["projection"]["items"] = [
            {"kind": "activation", "value": work} for work in reversed(works)]
        for i, request in enumerate(requests):
            with self.subTest(i=i), redirect_stdout(io.StringIO()) as out:
                selected = client.observe(Mock(return_value=page), QUERY, True,
                                          {row["id"]: "submitted" for row in requests[:i]})
                self.assertEqual(selected, request)

                def answer(prompt):
                    shown = out.getvalue()
                    self.assertIn(f'Demande "{request["id"]}" révision "1"', shown)
                    self.assertIn("Étape concernée " + client.display(works[i]["step"]), shown)
                    self.assertNotIn("Étape concernée " + client.display(works[1-i]["step"]), shown)
                    self.assertEqual('Agent "agent-b"' in shown, bool(i))
                    self.assertEqual('Indice de l’élément "0"' in shown, i == 0)
                    return "yes"

                with patch("builtins.input", side_effect=answer):
                    client.decision(selected)
        for key in ("id", "workIds", "revision"):
            with patch("builtins.input") as prompt, self.assertRaises(RuntimeError):
                client.decision({**requests[0], key: "changed"})
            prompt.assert_not_called()

    def test_watch_reports_withdrawn_actions_once_and_does_not_resume_on_stop(self):
        action = human("actionApproval")
        cancelled = dict(action, status="cancelled")
        paused = snapshot(cancelled)
        paused["snapshot"]["projection"]["paused"] = True
        stopping = snapshot(cancelled)
        stopping["snapshot"]["projection"]["stopping"] = True
        final = snapshot(verdict="cancelled")
        for initial in ([snapshot(action)], []):
            call = Mock(side_effect=[*initial, paused, paused, stopping, final])
            with redirect_stdout(io.StringIO()) as out, patch.dict(
                client.observe.__globals__, finish=Mock()
            ):
                self.assertIsNone(client.observe(call, QUERY, False, {}))
                text = out.getvalue()
                self.assertEqual(text.count("Décision annulée"), 1)
                self.assertEqual(text.count("Arrêt en cours"), 1)
                self.assertNotIn("Exécution reprise", text)
                self.assertNotIn("restent ouvertes", text)

    def test_watch_stays_passive_even_for_unknown_requests_and_review_requires_opt_in(self):
        requests = [human("future"), human("plan", plan="A"), human("actionApproval"), question()]
        initial = snapshot(*requests)
        final = snapshot(verdict="cancelled")
        metrics = {"inputTokens": None, "outputTokens": None, "costNanoUsd": None}
        call = Mock(side_effect=[initial, final, {"status": "consistent"}, final,
                                 {"totals": {"metrics": metrics}}])
        with patch("builtins.input") as prompt, redirect_stdout(io.StringIO()) as out:
            self.assertIsNone(client.observe(call, QUERY, False, {}))
            self.assertEqual(out.getvalue().count("Décision en attente"), len(requests))
            self.assertEqual([x.args[0] for x in call.call_args_list],
                             ["changes", "subscribe", "verify", "changes", "usage"])
            with self.assertRaisesRegex(RuntimeError, "--all-requests"):
                client.observe(Mock(return_value=initial), QUERY, True, {})
            mixed = snapshot(*requests, pending("choice"))
            self.assertEqual(client.observe(Mock(return_value=mixed), QUERY, True, {}),
                             pending("choice"))
            prompt.assert_not_called()

    def test_actions_and_plans_require_an_exact_verb_after_full_display(self):
        big = "9" * 4301
        raw = ('{"nativeRequest":{"method":"read","params":{"bytes":' + big
               + ',"amount":12.300,"label":"\\u001b[0m"}}}')
        action = human("actionApproval", title="Lecture\u202e", actionJson=raw)
        plan = human("plan", plan="Étape 1\nÉtape 2")
        for request, yes, shown in ((plan, "approuver", "Étape 2"), (action, "autoriser", raw)):
            for value, decision in ((yes, "yes"), ("refuser", "no")):
                with self.subTest(value=value), redirect_stdout(io.StringIO()) as out:
                    with patch("builtins.input", side_effect=[value, "commentaire"]):
                        answer = client.decision(request, all_requests=True)
                    self.assertEqual(answer, {"kind": "decision", "decision": decision,
                                              "comment": "commentaire"})
                    for part in ("00:00:00.123 UTC", "00:01:00.123 UTC", shown):
                        self.assertIn(part, out.getvalue())
                    self.assertNotIn("\u202e", out.getvalue())
                    self.assertNotIn("\x1b", out.getvalue())
            for choice, error in (("", EOFError), ("yes", RuntimeError), (" " + yes, RuntimeError)):
                with patch("builtins.input", return_value=choice), redirect_stdout(io.StringIO()):
                    with self.assertRaises(error):
                        client.decision(request, all_requests=True)

    def test_only_a_supported_public_contract_can_prompt(self):
        invalid = [human("plan", plan="Content unavailable"), human("actionApproval", actionJson="{}"),
                   {**human("plan", plan="A"), "revision": "2"},
                   human("question", question="?", answerContract={"kind": "unavailable"}),
                   question(type="integer"), question(writeOnly=True), question("api_key"),
                   question(description="Votre mot de passe")]
        for request in invalid:
            with self.subTest(request=request), redirect_stdout(io.StringIO()):
                with patch("builtins.input") as prompt, self.assertRaises(RuntimeError):
                    client.decision(request, all_requests=True)
                prompt.assert_not_called()

    def test_mcp_text_needs_confirmation_and_is_absent_from_the_summary(self):
        for reply, action in ((["répondre", "lundi", "envoyer"], "accept"),
                              (["refuser"], "decline"), (["annuler"], "cancel")):
            with patch("builtins.input", side_effect=reply), redirect_stdout(io.StringIO()) as out:
                answer = client.decision(question(), all_requests=True)
                self.assertEqual(answer["kind"], "question")
                expected = {"action": action}
                if action == "accept":
                    expected["content"] = {"day": "lundi"}
                self.assertEqual(json.loads(answer["answerJson"]), expected)
                for part in ("Quel jour ?", "Jour de la semaine", "minLength", "secret"):
                    self.assertIn(part, out.getvalue())
                state = {"kind": "consumed", "resolution": {"accepted": True,
                         "answer": {"answer": answer}}}
                self.assertNotIn("lundi", out.getvalue() + client.decision_outcome(state))
        for reply in (["lundi"], ["répondre", ""], ["répondre", "lundi", ""]):
            with patch("builtins.input", side_effect=reply), redirect_stdout(io.StringIO()):
                with self.assertRaises((EOFError, RuntimeError)):
                    client.decision(question(), all_requests=True)

    def test_disconnect_before_input_and_never_resubmit_a_replaced_plan(self):
        plan = human("plan", plan="A")
        run = {"requestId": "demo", "source": SCOPE["source"], "receipt": {"identity": QUERY}}
        call = Mock(side_effect=[{"runs": [run]}, snapshot(plan), snapshot(human("plan", plan="B"))])
        connected = False

        @contextmanager
        def connection(args):
            nonlocal connected
            connected = True
            try:
                yield call
            finally:
                connected = False

        def reader(prompt):
            self.assertFalse(connected)
            return "approuver" if "choix" in prompt else ""

        argv = ["operate.py", "review", "demo", "--data", "data", "--all-requests"]
        with patch.dict(client.main.__globals__, connection=connection), patch("sys.argv", argv):
            with patch("builtins.input", side_effect=reader), redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError, "a changé"):
                    client.main()
        self.assertEqual([x.args[0] for x in call.call_args_list], ["lookupRun", "changes", "changes"])

    def test_confirmed_text_uses_the_captured_scope_without_echo_or_resubmission(self):
        req = question()
        observed = json.loads(req["flowJson"])
        observed["clock"]["value"]["observedAtMs"] = "500"
        refreshed = {**req, "flowJson": json.dumps(observed)}
        run = {"requestId": "demo", "source": SCOPE["source"], "receipt": {"identity": QUERY}}
        call = Mock(side_effect=[{"runs": [run]}, snapshot(req), snapshot(refreshed),
                                 RuntimeError("Connexion perdue")])
        argv = ["operate.py", "review", "demo", "--data", "data", "--all-requests"]
        with patch.dict(client.main.__globals__, connection=lambda args: nullcontext(call)):
            with patch("sys.argv", argv), redirect_stdout(io.StringIO()) as out:
                with patch("builtins.input", side_effect=["répondre", "lundi", "envoyer"]), \
                        self.assertRaisesRegex(RuntimeError, "perdue"):
                    client.main()
                self.assertNotIn("lundi", out.getvalue())
        self.assertEqual([x.args[0] for x in call.call_args_list],
                         ["lookupRun", "changes", "changes", "answer"])
        sent = call.call_args.kwargs["input"]
        self.assertEqual(sent["scope"], SCOPE)
        self.assertEqual(sent["requestId"], req["id"])
        self.assertEqual(sent["expectedRevision"], req["revision"])
        self.assertEqual(json.loads(sent["answer"]["answerJson"]),
                         {"action": "accept", "content": {"day": "lundi"}})

    def test_a_receipt_or_an_uncertain_delivery_is_not_a_confirmed_decision(self):
        state = {"resolution": {"accepted": True, "answer": {"answer": {"decision": "yes"}}}}
        for kind, expected in (("submitted", "arbitrage en attente"), ("uncertain", "incertaine"),
                               ("resolved", "accord (remise non confirmée)"), ("consumed", "accord")):
            result = client.decision_outcome(dict(state, kind=kind))
            self.assertIn(expected, result)
            if kind in ("submitted", "uncertain"):
                self.assertNotIn("accord", result)


class ReviewPagination(unittest.TestCase):
    @patch("subprocess.Popen")
    def test_only_the_latest_complete_pair_of_lists_can_prompt_a_person(self, popen):
        requests = {"scope": SCOPE, "total": "65", "requests": [pending("last")], "nextPage": None}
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
            choice = client.observe(call, QUERY, True, {})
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
            request = pending("a")
            flow = dict(json.loads(request["flowJson"]), clock=clock)
            with self.subTest(duration=duration), redirect_stdout(io.StringIO()) as out:
                with patch("builtins.input", side_effect=["yes", ""]):
                    answer = client.decision(dict(request, flowJson=json.dumps(flow)))
                self.assertEqual(answer["choice"], "yes")
                self.assertIn(expected, out.getvalue())
                self.assertLess(len(out.getvalue()), 200)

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
                self.assertIsNone(client.observe(call, QUERY, not live, {}))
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
            client.observe(Mock(return_value=page), QUERY, True, {})
        view["verdict"] = "interrupted"
        requests[0] = {"id": "request", "status": "unavailable"}
        metrics = {"inputTokens": None, "outputTokens": None, "costNanoUsd": None}
        call = Mock(side_effect=[page, {"status": "diverged"}, page,
                                 {"totals": {"metrics": metrics}}])
        with redirect_stdout(io.StringIO()) as out:
            client.observe(call, QUERY, False, {})
            self.assertIn("Décision indisponible", out.getvalue())
            self.assertNotIn("→", out.getvalue())


if __name__ == "__main__":
    unittest.main()
