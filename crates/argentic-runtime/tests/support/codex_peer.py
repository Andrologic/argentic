#!/usr/bin/python3 -I
"""Local Codex app-server peer for standalone restart and interruption tests."""

import json
from pathlib import Path
import sys
import tomllib


def emit(**frame):
    print(json.dumps(frame), flush=True)


def report_usage(thread, turn, number):
    last = dict(
        inputTokens=13, cachedInputTokens=2, outputTokens=5, reasoningOutputTokens=1, totalTokens=18
    )
    total = {key: value * number for key, value in last.items()}
    usage = {"total": total, "last": last}
    emit(
        method="thread/tokenUsage/updated",
        params=dict(threadId=thread, turnId=turn, tokenUsage=usage),
    )


def finish(thread, turn, number):
    report_usage(thread, turn, number)
    report = {"results": {"report": {"body": "verified"}}}
    text = json.dumps({"text": "Accepted", "submissionJson": json.dumps(report)})
    item = dict(type="agentMessage", id="item-" + turn, text=text, phase="final_answer")
    emit(method="item/completed", params=dict(threadId=thread, turnId=turn, item=item))
    emit(
        method="turn/completed",
        params=dict(threadId=thread, turn=dict(id=turn, status="completed")),
    )


if sys.argv[1:] == ["--version"]:
    print("codex-cli 0.167.0")
    sys.exit(0)

flags = tomllib.loads("\n".join(sys.argv[i + 1] for i, arg in enumerate(sys.argv) if arg == "-c"))
root = Path(__file__).parent
log = root / "events"
thread = None
steer = None
interrupt = root / "interrupt"
for line in sys.stdin:
    frame = json.loads(line)
    if "id" not in frame:
        continue
    if frame["id"] == "late-skill":
        reply = frame["result"]
        assert reply["success"] is False and reply["contentItems"][0]["type"] == "inputText"
        assert "Private skill body" not in json.dumps(reply)
        (root / "declined").touch()
        emit(
            method="turn/completed",
            params=dict(threadId=thread, turn=dict(id=turn, status="interrupted")),
        )
        continue
    method = frame["method"]
    params = frame.get("params", {})
    if method == "initialize":
        result = {}
    elif method == "config/read":
        result = {"layers": [{"name": {"type": "sessionFlags"}, "config": flags}], "config": flags}
    elif method == "skills/list":
        result = {"data": [{"cwd": str(Path.cwd()), "skills": [], "errors": []}]}
    elif method == "command/exec":
        result = {"exitCode": 0}
    elif method == "account/read":
        result = {
            "userId": "fixture-user",
            "account": {"type": "chatgpt", "email": "fixture@example.invalid"},
            "workspaceRouting": {
                "chatgptAccountId": "fixture-account",
                "backendOrigin": "https://chatgpt.com",
                "accountRoutingOverride": "NO_CONSTRAINT",
            },
        }
    elif method == "model/list":
        model = dict(
            model="synthetic-model",
            isDefault=True,
            defaultReasoningEffort="medium",
            supportedReasoningEfforts=[{"reasoningEffort": "medium"}],
        )
        result = {"data": [model], "nextCursor": None}
    elif method == "thread/start":
        index = 1 + (log.read_text().count("thread/start") if log.exists() else 0)
        thread = "thread-1" if (root / "reuse").exists() else f"thread-{index}"
        result = {
            key: params[key] for key in ("model", "cwd", "runtimeWorkspaceRoots", "approvalPolicy")
        }
        result.update(
            thread={"id": thread},
            approvalsReviewer="user",
            activePermissionProfile={"id": "macro-agsdl"},
            instructionSources=[],
        )
    elif method == "turn/start":
        assert thread and params["threadId"] == thread
        number = 1 + log.read_text().splitlines().count(f"turn/start {thread}")
        turn = f"turn-{index}-{number}"
        result = {"turn": {"id": turn}}
    elif method == "turn/steer":
        assert params["threadId"] == thread and params["expectedTurnId"] == turn
        steer = (frame["id"], params["clientUserMessageId"])
        (root / "steering").touch()
        continue
    elif method == "turn/interrupt":
        assert params == dict(threadId=thread, turnId=turn)
        # Acknowledging the RPC does not mean all turn notifications have arrived.
        emit(id=frame["id"], result={})
        if steer:
            emit(id=steer[0], result=dict(turnId=turn))
            item = dict(type="userMessage", clientId=steer[1])
            emit(method="item/completed", params=dict(threadId=thread, turnId=turn, item=item))
        emit(
            method="turn/completed",
            params=dict(threadId=thread, turn=dict(id="different-turn", status="interrupted")),
        )
        report_usage(thread, "different-turn", 20)
        report_usage(thread, turn, number)
        report_usage(thread, turn, number)
        emit(
            method="error",
            params=dict(threadId=thread, turnId=turn, willRetry=True, error=dict(message="retry")),
        )
        emit(
            id="late-skill",
            method="item/tool/call",
            params=dict(
                threadId=thread, turnId=turn, callId="late-call",
                tool="agsdl_load_skill", arguments=dict(name="review"),
            ),
        )
        continue
    else:
        raise AssertionError(method)
    if method in ("thread/start", "turn/start"):
        # A human workflow decision must leave the tool policy unchanged.
        assert params["approvalPolicy"] == "never" and params["permissions"] == "macro-agsdl"
        with log.open("a") as out:
            print(method, thread, file=out)
    emit(id=frame["id"], result=result)
    if method == "turn/start":
        if interrupt.exists() and number == 1:
            (root / "active").touch()
        else:
            finish(thread, turn, number)
