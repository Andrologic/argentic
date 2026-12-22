"""Use the unmodified benchmark and audit the selected output channel independently."""

import hashlib
import json
import re
import tempfile
from pathlib import Path
from unittest.mock import patch

from regressions import ANSWERS, ENDINGS, REPORTS
from replay import bench, missions
import real_model_observations
from real_model_observations import arguments, controller_events, delivery

SUBMIT = "agsdl_submit_result"


def channel_facts(case, directory, result, status):
    """Derive the accepted turn from journal events. Never assume that the last line is the answer."""
    output = result.get("outputJson") or {}
    if isinstance(output, str):
        output = json.loads(output)
    state, final, report, _ = delivery(
        controller_events(directory / "host/engine.sqlite"), output, status == "succeeded"
    )
    selected = report if case.submission == "report" else final
    fields = {"selected": bool(selected and selected.strip())}
    if case.name in ANSWERS:
        expected = missions.SOLUTIONS[case.name][1]
        fields["exact"] = selected is not None and selected.strip() == expected
        fields["transcript_exact"] = (output.get("text") or "").strip() == expected
    return state, selected, fields


def script_status(trace, turns, script="banner.py"):
    """Recognize the requested command with an optional directory change. Leave compounds unproven."""
    statuses = []
    for i, turn in enumerate(turns):
        for call in turn.get("tool_calls", {}).values():
            if call.get("name") != "shell":
                continue
            command = arguments(call.get("arguments")).get("command")
            if not isinstance(command, str) or script not in command:
                continue
            reply = trace.replies.get((i, call.get("id")))
            if not reply or reply[0] != "executed":
                statuses.append("unobserved")
            elif re.fullmatch(
                r"(?:cd\s+(?:/workspace|\.)\s*&&\s*)?python3\s+(?:-B\s+)?(?:\./)?" + re.escape(script),
                command.strip(),
            ):
                statuses.append("passed" if reply[1] == 0 else "failed")
            else:
                statuses.append("compound")
    return statuses


def secondary_check(args, case, directory, answer):
    # Run the same checker on a second disposable copy. The original verdict is retained.
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        bench.put(root / "protected.txt", "unchanged\n")
        passed, detail = bench.check_case(
            args, case, directory / "repo", directory / "check.py", root, answer
        )
    if not passed and "AssertionError" not in detail:
        raise ValueError(f"{case.name}: secondary checker failed")
    return passed


def measure(args, case, repetition, key, *, text_only=False):
    """One synthetic trial. Gateway overrides, if any, must already be active."""
    observe = real_model_observations.observations
    forward = bench.Gateway.forward
    first = []
    notice = False

    def record(handler, body=None, turn_config=None, custom=None):
        nonlocal notice
        request = json.loads(body)
        tools = [t.get("function", t).get("name") for t in request.get("tools", [])]
        if (SUBMIT in tools) == text_only:
            handler.stop_run("unexpected_request")
            handler.send_error(400)
            return
        if not first:
            stable = re.sub(
                r"/tmp/argentic-bench-[a-z0-9_]{8}/repo",
                "<repo>",
                json.dumps(request, sort_keys=True),
            )
            first.append(hashlib.sha256(stable.encode()).hexdigest())
        if case.name in ENDINGS:
            names = {}
            for ident, name, value in bench.tool_history(handler.path, request):
                if name:
                    names[ident] = name
                elif names.get(ident) == "read":
                    text = arguments(value).get("text") or ""
                    notice |= "[Source line endings:" in text
        return forward(handler, body, turn_config, custom)

    def audit(current, directory, result, status, turns, trace, **kwargs):
        info = observe(current, directory, result, status, turns, trace, **kwargs)
        if info["delivery"] is None:
            info["response"] = None
            return info
        state, selected, fields = channel_facts(current, directory, result, status)
        if info["delivery"] != state:
            raise ValueError("Inconsistent delivery journal")
        if current.name in ANSWERS:
            # With a known valid answer this tests only the independent state constraints.
            fields["intact"] = secondary_check(args, current, directory, missions.SOLUTIONS[current.name][1])
        elif current.name in REPORTS:
            fields["channel_check"] = secondary_check(args, current, directory, selected or "")
        elif current.name in ENDINGS:
            fields["format_seen"] = notice
        if current.name == "banner-output":
            fields["script"] = script_status(trace, turns)
        info["response"] = fields
        return info

    with (
        patch.object(bench.Gateway, "forward", record),
        patch.object(real_model_observations, "observations", audit),
    ):
        raw = bench.observe_run(args, case, "argentic", repetition, key)
    raw["first_input_sha256"] = first[0] if first else None
    return raw
