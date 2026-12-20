"""Run a real candidate once. Replay its unchanged Chat stream on a fresh reference fixture."""

from copy import copy
from dataclasses import replace
from hashlib import sha256
import json
import re
from unittest.mock import patch

from reponses import mission, prefix
from bilan_validation import require
from mesure_regressions import script_status
from recovery import scripted_turn
from replay import bench
import real_model_observations as observed
from real_model_usage import request_usage

REASON = {"recover-text": "NONEMPTY_FINAL_TEXT", "recover-report": "NONEMPTY_TEXT_RESULT"}
ROOT = re.compile(r"/tmp/argentic-bench-[a-z0-9_]{8}/repo")


def fingerprint(body):
    """Only the disposable workspace path can vary between otherwise identical requests."""
    normalized = ROOT.sub("<repo>", json.dumps(json.loads(body), sort_keys=True))
    return sha256(normalized.encode()).hexdigest()


def confirmed_prefix(spec, body):
    """Only ask for a recovery after the real inspection and the intended controller rejection."""
    messages = json.loads(body)["messages"]
    tools = [m for m in messages if m["role"] == "tool"]
    if [m["tool_call_id"] for m in tools] != ["call_fixture_0", "call_fixture_1"]:
        return False
    page = json.loads(tools[0]["content"])["text"]
    if spec["case"] == "git-inventory":
        if not page.startswith("Exit status: 0\n") or not all(
            entry in page for entry in ("M  jobs/scale.cfg", " M days.cfg", "?? draft.txt")
        ):
            return False
    elif "1,Lian,closed" not in page or "4,Liang,open" not in page:
        return False
    reason = REASON[spec["phase"]]
    decision = json.loads(tools[1]["content"].rsplit("\n\n", 1)[-1])
    return (
        decision["kind"] == "correction"
        and decision["category"] == "submission"
        and [d["rule"] for d in decision["diagnostics"]] == [reason]
    )


def measure(args, spec, key, *, tape, reference=False):
    """The tape is local to one pair. Replay has no upstream path, even on a mismatch."""
    # Keep per-call evidence in memory until the scripted and metered turns are split.
    args = copy(args)
    args.metrics_only = False
    case = mission(spec)
    if reference:
        case = replace(case, require_response=False)
    script = prefix(spec)
    forward, stream = bench.Gateway.forward, bench.Gateway.sse_events
    observe, events = observed.observations, observed.controller_events
    inputs, corrections = [], []
    mismatch = None

    def capture(handler, *args, **kwargs):
        for frame, data in stream(handler, *args, **kwargs):
            tape[-1][1].append((frame, data))
            yield frame, data

    def dispatch(handler, body=None, turn_config=None, custom=None):
        nonlocal mismatch
        if not body or handler.path != bench.CHAT or custom is not None:
            handler.stop_run("unexpected_request")
            handler.send_error(400)
            return
        i = len(inputs)
        digest = fingerprint(body)
        inputs.append(digest)
        if reference:
            if i >= len(tape) or digest != tape[i][0]:
                mismatch = i + 1
                handler.stop_run("divergent_request")
                handler.send_error(400)
                return
        else:
            tape.append((digest, []))
        if i < len(script):
            return scripted_turn(bench, handler, turn_config, body, *script[i])
        if not reference:
            if script and i == len(script):
                try:
                    confirmed = confirmed_prefix(spec, body)
                except (KeyError, ValueError, TypeError):
                    confirmed = False
                if not confirmed:
                    handler.stop_run("unconfirmed_rejection")
                    handler.send_error(400)
                    return
            return forward(handler, body, turn_config, custom)
        turn = dict(turn_config, counted=True, http_retry=0, status=200, request_bytes=len(body))
        handler.server.turns.append(turn)
        handler.server.admitted += 1
        handler.send_response(200)
        handler.send_header("Content-Type", "text/event-stream")
        handler.end_headers()
        for frame, data in tape[i][1]:
            if data is not None:
                handler.observe(turn, data)
            handler.wfile.write(frame)
        handler.check_usage(turn)

    def journal(path):
        for event, decision in events(path):
            if decision["kind"] == "correction":
                for issue in decision.get("diagnostics", []):
                    if issue["rule"] in REASON.values():
                        corrections.append((decision["category"], issue["rule"]))
            yield event, decision

    def audit(current, directory, result, status, turns, trace, **kwargs):
        info = observe(current, directory, result, status, turns, trace, **kwargs)
        if case.name == "banner-output":
            info["script"] = script_status(trace, turns)
        return info

    with (
        patch.object(bench.Gateway, "forward", dispatch),
        patch.object(bench.Gateway, "sse_events", capture),
        patch.object(observed, "controller_events", journal),
        patch.object(observed, "observations", audit),
    ):
        row = bench.observe_run(args, case, "argentic", spec["seed"] - 42, None if reference else key)
    if mismatch:
        return {"mismatch": mismatch}
    require(len(inputs) == len(row["requests"]) == row["turns"], "turn accounting")
    require(all(category == "submission" for category, _ in corrections), "correction budget")
    row["inputs"] = inputs
    row["corrections"] = [rule for _, rule in corrections]
    row["scripted_turns"] = len(script)
    if script:
        live = row["requests"][len(script) :]
        require(all(q.get("scripted") for q in row["requests"][: len(script)]), "scripted prefix")
        row["requests"] = live
        row["tokens"] = request_usage(live)["tokens"]
    return row


def controls(base, candidate):
    import probes as p
    from replay import options, missions

    answer = "coast-37"
    for phase, name, sequence, expected in (
        ("main", "configured-route", [["Looking.", p.read("delivery.ini")], [answer]], 2),
        (
            "main",
            "configured-route",
            [[p.read("delivery.ini")], [p.tool("agsdl_submit_result", results={})], [answer]],
            2,
        ),
        (
            "report",
            "configured-route",
            [[p.read("delivery.ini")], [answer, p.report("")], [p.report(answer)]],
            2,
        ),
        ("recover-text", "open-count", [["0"]], 2),
        ("recover-report", "git-inventory", [[p.report(missions.SOLUTIONS["git-inventory"][1])]], 2),
    ):
        spec = dict(phase=phase, case=name, model="bench-fixture", seed=101)
        with bench.serving(bench.ThreadingHTTPServer(("127.0.0.1", 0), p.Provider)) as server:
            server.profile = sequence
            server.data = []
            server.replace = server.reject = False
            args = options(spec["model"], server.server_port, candidate)
            args.timeout = 35
            tape = []
            live = measure(args, spec, None, tape=tape)
            args.argentic_hosts = {"argentic": base}
            prior = measure(args, spec, None, tape=tape, reference=True)
            require(live["observations"]["answer_check"]["success"], "candidate score")
            require(
                prior.get("turns") == expected and prior["inputs"] == live["inputs"][:expected],
                "prefix match",
            )
            require(
                prior["observations"]["answer_check"]["success"] == (len(tape) == expected), "reference score"
            )
            require(len(live["corrections"]) == int(len(tape) != expected), "rejection")
            if phase == "main" and len(tape) == expected:
                tape[0] = ("changed", tape[0][1])
                require(measure(args, spec, None, tape=tape, reference=True) == {"mismatch": 1}, "divergence")
            require(len(server.data) == len(sequence), "replay contacted provider")
    print("Paired replays, correction accounting, charged turns and divergent inputs OK")


if __name__ == "__main__":
    import argparse
    from pathlib import Path

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    cli = parser.parse_args()
    controls(cli.base.resolve(), cli.candidate.resolve())
