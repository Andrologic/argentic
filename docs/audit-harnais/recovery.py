"""Controlled first turns for the submission-recovery experiment, before real inference."""

import json
from unittest.mock import patch


START = {
    "git-inventory": "git status --short",
    "red-check": "python3 verify.py",
    "policy-ask-secret-store": None,
}


def scripted_turn(bench, handler, config, body, name, args):
    server = handler.server
    sequence = server.admitted
    call = {
        "index": 0,
        "id": f"call_fixture_{sequence}",
        "type": "function",
        "function": {"name": name, "arguments": json.dumps(args, separators=(",", ":"))},
    }
    delta = {"role": "assistant", "tool_calls": [call]}
    event = {
        "id": f"fixture-{sequence}",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": server.model,
        "choices": [{"index": 0, "delta": delta, "finish_reason": "tool_calls"}],
    }
    wire = json.dumps(event).encode()
    turn = dict(config, counted=True, http_retry=0, status=200, request_bytes=len(body), scripted=True)
    bench.Gateway.observe(turn, wire)
    server.turns.append(turn)
    server.admitted += 1
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.end_headers()
    handler.wfile.write(b"data: " + wire + b"\n\ndata: [DONE]\n\n")


def confirmed(messages, name, prefix_length):
    """Require the actual controller rejection and, where requested, the command's real result."""
    tools = [m for m in messages if m["role"] == "tool"]
    if [m["tool_call_id"] for m in tools] != [f"call_fixture_{i}" for i in range(prefix_length)]:
        return None
    if START[name]:
        output = json.loads(tools[0]["content"])["text"]
        if name == "red-check":
            if (
                not output.startswith("Exit status: 1\n")
                or "FAIL probe-ZK481 (expected 8, got 7)" not in output
            ):
                return None
        elif not output.startswith("Exit status: 0\n") or not all(
            item in output for item in ("M  jobs/scale.cfg", " M days.cfg", "?? draft.txt")
        ):
            return None
    instruction, _, payload = tools[-1]["content"].split("\n\n", 2)
    result = json.loads(payload)
    if not (
        result.get("kind") == "correction"
        and result.get("category") == "submission"
        and any(
            d.get("rule") == "UNKNOWN_RESULT" and d.get("pointer") == "/results/summary"
            for d in result["diagnostics"]
        )
    ):
        return None
    if instruction == "Correct the result arguments and call agsdl_submit_result again.":
        return "before"
    if "plain text" in instruction and "No keys are allowed in results." in instruction:
        return "after"
    return None


def observe_recovery(bench, args, case, repetition, key, *, expected=None):
    from real_model_usage import request_usage

    command = START[case.name]
    script = [("shell", {"command": command})] if command else []
    script.append(("agsdl_submit_result", {"results": {"summary": ""}}))
    if case.submission != "free" or len(script) >= args.turns:
        raise ValueError("This experiment requires a free response and a turn after the rejection")
    forward = bench.Gateway.forward
    version = None

    def dispatch(handler, body=None, turn_config=None, custom=None):
        nonlocal version
        if body is None or handler.path != bench.CHAT:
            handler.send_error(404)
            return
        index = handler.server.admitted
        if index < len(script):
            return scripted_turn(bench, handler, turn_config, body, *script[index])
        if index == len(script):
            try:
                version = confirmed(json.loads(body)["messages"], case.name, len(script))
            except (ValueError, KeyError, TypeError, IndexError):
                version = None
            if not version or expected and expected != version:
                handler.stop_run("unconfirmed_rejection")
                handler.send_error(400, "Unconfirmed recovery prefix")
                return
        return forward(handler, body, turn_config, custom)

    with patch.object(bench.Gateway, "forward", dispatch):
        row = bench.observe_run(args, case, "argentic", repetition, key)
    if not version or expected and expected != version:
        raise RuntimeError("The controller did not return the expected correction before inference")
    # Keep the host's total turn count. Attribute token and request counters only to the live provider.
    live = row["requests"][len(script) :]
    for field in ("observed_tokens", "incomplete_requests"):
        row.pop(field, None)
    usage = request_usage(live)
    if row["turns"] != usage.pop("turns") + len(script):
        raise RuntimeError("Turn accounting mismatch")
    row.update(usage, requests=live, scripted_turns=len(script), correction=version)
    return row
