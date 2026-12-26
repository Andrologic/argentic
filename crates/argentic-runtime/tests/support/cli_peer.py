#!/usr/bin/python3 -I
"""Deterministic CLI peer used by Argentic's standalone integration tests."""
import json
import os
from pathlib import Path
import re
import sys
import time
from urllib import error, request


def flag(name):
    return sys.argv[sys.argv.index(name) + 1]


def emit(**frame):
    print(json.dumps(frame), flush=True)


claude = Path(__file__).name == "claude"
home = Path(os.environ["HOME"])
assert "CARGO_PKG_NAME" not in os.environ
if sys.argv[1:] == ["--version"]:
    assert Path.cwd().samefile(home)
    assert "ANTHROPIC_API_KEY" not in os.environ and "ARGENTIC_PROVIDER_KEY" not in os.environ
    print("2.1.358 (Claude Code)" if claude else "opencode v2.6.7")
    sys.exit(0)

assert Path.cwd().samefile(home / "work")
assert not (Path.cwd() / "memo.txt").exists()
data = sys.stdin.read()
session = "cli-session"
if claude:
    assert "--bare" in sys.argv and "--strict-mcp-config" in sys.argv
    assert flag("--tools") == "" and flag("--permission-mode") == "dontAsk"
    assert flag("--max-turns") == "5"
    assert flag("--model") == "claude-sonnet-4-6"
    assert os.environ["ANTHROPIC_API_KEY"] == "argentic-runtime"
    server = json.loads(flag("--mcp-config"))["mcpServers"]["argentic"]
    headers = {"Authorization": os.path.expandvars(server["headers"]["Authorization"])}
    resume = "--resume"
else:
    assert sys.argv[1] == "run" and "--standalone" in sys.argv
    assert flag("--agent") == "argentic" and "--auto" not in sys.argv
    assert flag("--model") == "local/fixture"
    assert os.environ["ARGENTIC_PROVIDER_KEY"] == "argentic-runtime"
    config = json.loads(os.environ["OPENCODE_CONFIG_CONTENT"])
    agent = config["agents"]["argentic"]
    assert agent["steps"] == 5 and agent["permissions"][0]["effect"] == "deny"
    server = config["mcp"]["servers"]["argentic"]
    headers = server["headers"]
    resume = "--session"

review = Path(__file__).with_suffix(".review").exists()
continuation = "Continue instance" in data or data.startswith("Correct the result")
if continuation or (review and "COMMENT-" in data):
    assert flag(resume) == session and (home / "prior").is_file()
else:
    assert resume not in sys.argv and not (home / "prior").exists()
(home / "prior").touch()


def rpc(method, params=None, auth=True):
    body = json.dumps(dict(jsonrpc="2.0", id=1, method=method, params=params or {})).encode()
    message = request.Request(server["url"], body, headers if auth else {})
    with request.urlopen(message, timeout=10) as stream:
        return json.load(stream)["result"]


def tool(tool_name, expected_error=False, **arguments):
    result = rpc("tools/call", dict(name=tool_name, arguments=arguments))
    assert result["isError"] == expected_error, result
    return result["content"][0]["text"]


try:
    rpc("tools/list", auth=False)
    raise AssertionError("accepted without authorization")
except error.HTTPError as e:
    assert e.code == 401
names = [t["name"] for t in rpc("tools/list")["tools"]]
if claude:
    allowed = ["mcp__argentic__" + name for name in names]
    assert all(name in sys.argv for name in allowed)
    emit(type="system", subtype="init", session_id=session, permissionMode="dontAsk",
         model=flag("--model"), claude_code_version="2.1.358", tools=allowed,
         mcp_servers=[dict(name="argentic", status="connected")])
else:
    assert [rule["action"] for rule in agent["permissions"][1:]] == ["argentic_" + n for n in names]
    emit(type="step_start", sessionID=session, part=dict(sessionID=session, messageID="m1"))

if claude and "Transient retry" in data:
    emit(type="system", subtype="api_retry", session_id=session, attempt=1,
         error="rate_limit", error_status=429, max_retries=10, retry_delay_ms=7)
elif claude and "Foreign retry" in data:
    emit(type="system", subtype="api_retry", session_id="foreign", attempt=1,
         error="rate_limit", error_status=429, max_retries=10, retry_delay_ms=7)
elif "Transient retry" in data or "Foreign retry" in data:
    emit(type="text", sessionID=session,
         part=dict(sessionID=session, messageID="m1", text="Abandoned prefix"))
    emit(type="retry", sessionID=session, messageID="m2" if "Foreign retry" in data else "m1",
         attempt=2, nextRetryAt=1770000000000, error={"message": "retry detail"})
if "Wait here" in data:
    if not claude:
        emit(type="step_finish", sessionID=session, part=dict(
            sessionID=session, messageID="m1", reason="tool-calls",
            tokens=dict(input=12, output=6, reasoning=3, cache=dict(read=2, write=0))))
        emit(type="step_start", sessionID=session, part=dict(sessionID=session, messageID="m2"))
        rpc("tools/list")
    Path(__file__).with_suffix(".ready").write_text(json.dumps([os.getpid(), str(home), server["url"]]))
    time.sleep(120)
if "Use skill" in data:
    assert "skill" in names and "Skill body" not in data
    tool("skill", True, name="unselected")
    tool("skill", True, name="review", path="notes.txt")
    assert "Skill body" in tool("skill", name="review")
    assert "Skill notes" in tool("skill", name="review", path="notes.txt")
if "Use equipment" in data:
    assert "argentic-fixture-mcp-" not in str([os.environ.copy(), data, rpc("tools/list")])
    assert "mcp__first__check" in names
    assert "mcp__first__echo" not in names and "mcp__first__approve" not in names
    tool("mcp__first__echo", True, value="denied")
    assert "allowed value" in tool("mcp__first__check", value="allowed value")
if "Run command" in data:
    assert "shell" in names
    assert "before" in tool("read", path="shell.txt")
    tool("shell", command="printf '%s' checked > shell.txt")
    conflict = tool("write", True, path="shell.txt", content="stale overwrite")
    assert "changed since the last read" in conflict
    assert "checked" in tool("read", path="shell.txt")
elif "Write memo" in data:
    assert "write" in names and "shell" not in names
    tool("write", path="memo.txt", content="handoff text")
else:
    assert "write" not in names and "shell" not in names
    tool("write", True, path="memo.txt", content="unexpected")
    if "Read memo" in data:
        assert "handoff text" in tool("read", path="memo.txt")
        assert "restricted" not in tool("read", True, path="private.txt")
if review:
    if claude:
        counter = home / "round"
        version = int(counter.read_text()) + 1 if counter.exists() else 1
        if version > 1:
            for name in ("COMMENT", "REVIEW-CODEX", "REVIEW-OPENCODE", "DRAFT"):
                assert f"{name}-{version - 1}" in data
        counter.write_text(str(version))
        tool("agsdl_submit_result", results={"proposition": f"DRAFT-{version}"})
    else:
        assert "REVIEW-CODEX-" not in data and "COMMENT-" not in data
        drafts = set(re.findall(r"DRAFT-(\d+)", data))
        assert len(drafts) == 1
        version = drafts.pop()
        tool("agsdl_submit_result", results={"rapport": {
            "avis": "favorable", "motif": f"REVIEW-OPENCODE-{version}", "corrections": []}})
    text = "Ready."
elif "Omit submission" in data:
    text = "Incomplete."
else:
    tool("agsdl_submit_result", True, results={"report": {}})
    tool("agsdl_submit_result", results={"report": {"body": "verified"}})
    tool("read", True, path="memo.txt")
    text = "argentic-runtime" if "Echo credential" in data else "Ready."
if "Wrong session" in data:
    session = "different"
if claude:
    turns = version if review else (2 if resume in sys.argv else 1)
    emit(type="assistant", session_id=session, message={"content": "not a final response"})
    emit(type="result", subtype="error_max_turns" if "Turn limit" in data else "success",
         is_error="Turn limit" in data, session_id=session,
         usage=dict(input_tokens=10, output_tokens=4, cache_read_input_tokens=3,
                    cache_creation_input_tokens=1), total_cost_usd=turns * 0.001,
         stop_reason="end_turn", terminal_reason="completed", result=text)
else:
    part = dict(sessionID=session, messageID="m1")
    emit(type="text", sessionID=session, part=dict(part, text=text))
    emit(type="step_finish", sessionID=session, part=dict(
        part, reason="length" if "Turn limit" in data else "stop", cost=0.002,
        tokens=dict(input=10, output=2, reasoning=3, cache=dict(read=6, write=1))))
if "Late failure" in data or "Turn limit" in data:
    sys.exit(7)
