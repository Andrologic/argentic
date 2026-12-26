#!/usr/bin/python3 -I
"""Local Codex app-server peer for sequential standalone restart tests."""

import json
from pathlib import Path
import sys
import tomllib


def emit(**frame):
    print(json.dumps(frame), flush=True)


def finish(thread, turn, number):
    last = dict(
        inputTokens=13, cachedInputTokens=2, outputTokens=5, reasoningOutputTokens=1, totalTokens=18
    )
    total = {key: value * number for key, value in last.items()}
    usage = {"total": total, "last": last}
    emit(
        method="thread/tokenUsage/updated",
        params=dict(threadId=thread, turnId=turn, tokenUsage=usage),
    )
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
for line in sys.stdin:
    frame = json.loads(line)
    if "id" not in frame:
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
        turn = f"turn-{index}"
        result = {"turn": {"id": turn}}
    else:
        raise AssertionError(method)
    if method in ("thread/start", "turn/start"):
        # A human workflow decision must leave the tool policy unchanged.
        assert params["approvalPolicy"] == "never" and params["permissions"] == "macro-agsdl"
        with log.open("a") as out:
            print(method, thread, file=out)
    emit(id=frame["id"], result=result)
    if method == "turn/start":
        finish(thread, turn, log.read_text().splitlines().count(f"turn/start {thread}"))
