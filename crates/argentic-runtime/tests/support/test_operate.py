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
        "items": [{"kind": "path"}] * 100, "verdict": None, "stopping": False,
        "nextPage": {"scope": QUERY, "offset": 100, "revision": name},
    }
    rows = [{"id": str(i), "status": "consumed"} for i in range(64)]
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
    projection = {"items": [], "verdict": verdict, "stopping": False, "nextPage": None}
    humans = {"scope": SCOPE, "requests": requests, "nextPage": None}
    return {"cursor": "cursor", "snapshot": {"projection": projection, "humans": humans}}


class OperatorCommands(unittest.TestCase):
    def test_only_a_host_without_lookup_falls_back_to_inventory_pages(self):
        args = SimpleNamespace(action="review", request="z", data="data", host="host", entry_file=None)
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
        args = SimpleNamespace(action="watch", request="revue-é", entry_file=None)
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
        args = SimpleNamespace(action="start", request="z", entry_file=None)
        call = Mock(return_value=dict(last, unavailableRuns=1))
        with self.assertRaisesRegex(RuntimeError, "recherche"):
            client.locate(call, args)
        call.assert_called_once_with("lookupRun", requestId="z")

    def test_checking_an_entry_during_shutdown_never_dispatches_start(self):
        for runs in [[], [{"requestId": "z"}]]:
            args = SimpleNamespace(action="start", request="z", entry_file="entry.json")
            call = Mock(side_effect=[{"runs": runs, "nextPage": None}, {"shutdownStarted": True}])
            with patch("builtins.open", return_value=io.BytesIO(b"{}")):
                with self.assertRaisesRegex(RuntimeError, "status"):
                    client.locate(call, args)
            self.assertEqual([invocation.args[0] for invocation in call.call_args_list], ["lookupRun", "capacity"])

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
        for flags in [
            ["resume"], ["stop", "--operation-id", ""],
            ["pause", "--activation-id", "", "--operation-id", "pause"],
            ["stop", "--activation-id", "agent", "--operation-id", "stop"],
            ["review", "--operation-id", "new"], ["status", "--all-requests"],
            ["watch", "--entry-file", "message.json"],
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
