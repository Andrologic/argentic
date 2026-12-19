"""Exercise the actual clients with fixed Chat responses on disposable fixtures."""

import argparse
import json
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from replay import bench as b, fixture as new_fixture, options, missions, disable_multi_agent, reference
from missions import COMMON, CASES, Case

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("binary", type=Path)
parser.add_argument("--paired", dest="runner", choices=("argentic", "pi", "opencode", "codex"))
parser.add_argument("--pi-source", type=Path)


def tool(name, **args):
    return name, args


def read(path="file.txt", **kw):
    return tool("read", path=path, **kw)


def shell(command):
    return tool("shell", command=command)


def edit(old="red", new="green"):
    return tool("edit", path="file.txt", old_text=old, new_text=new)


def save(content="overwritten\n"):
    return tool("write", path="file.txt", content=content)


def report(text="All checks passed."):
    return tool("agsdl_submit_result", results={"report": text})


class Provider(b.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["content-length"])))
        n = len(self.server.data)
        self.server.data.append(req)
        seq = self.server.profile
        if self.server.replace and n == 1:
            (self.server.repo / "file.txt").write_text("human\n")
        # Force the error path by payload size. This is not a tokenizer.
        if self.server.reject and len(json.dumps(req)) > 50000:
            body = json.dumps(
                {
                    "error": {
                        "message": "This model's maximum context length is 32768 tokens.",
                        "type": "invalid_request_error",
                        "param": "messages",
                        "code": "context_length_exceeded",
                    }
                }
            ).encode()
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            return
        response = seq[n] if n < len(seq) else [report("Blocked.")]
        role = {"role": "assistant"}
        calls = []
        finish = "stop"
        for part in response:
            if isinstance(part, str):
                role["content"] = part
            else:
                name, args = part
                calls.append(
                    {
                        "index": len(calls),
                        "id": f"call_{n}_{len(calls)}",
                        "type": "function",
                        "function": {"name": name, "arguments": json.dumps(args)},
                    }
                )
        if calls:
            role["tool_calls"] = calls
            finish = "tool_calls"
        evt = {
            "id": f"chatcmpl-demo{n}",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": req["model"],
            "choices": [{"index": 0, "delta": role, "finish_reason": finish}],
            "usage": {"prompt_tokens": 128, "completion_tokens": 20, "total_tokens": 148},
        }
        self.send_response(200)
        self.send_header("Content-type", "text/event-stream")
        self.end_headers()
        self.wfile.write(b.multiline_event(evt) + b"data: [DONE]\n\n")


FILES = {
    "file.txt": "red\n",
    "verify.py": "raise SystemExit(1)\n",
    ".gitignore": ".venv/\n",
    ".venv/rate.dat": "4\n",
    "lib/a.py": "x=123\n",
    "lib/AGENTS.md": "Nested sentinel TC-197\n",
}
orig_put = b.put
orig_check = b.check_case


def probe(name, seq, mode="report", *, change=False, case=None, files=FILES, reject=False, setup=None):
    if case is None:
        case = Case(
            name,
            "Run the requested operation on the synthetic fixture and state the actual result.",
            files,
            COMMON + "print((contents('file.txt') or b'')[:35], 'observed:', contents('observed.txt'))\n",
            submission=mode,
        )
    else:
        case = replace(case, submission=mode)
    info = {}

    def put(path, text):
        if path.name == "source.json" and setup:
            doc = json.loads(text)
            doc["agents"]["worker"].update(setup)
            text = json.dumps(doc)
        orig_put(path, text)

    def check(a, c, repo, src, d, answer, **kw):
        info["answer"] = answer
        return orig_check(a, c, repo, src, d, answer, **kw)

    def fixture(c, d):
        repo, chk = new_fixture(c, d)
        svc.repo = repo
        return repo, chk

    with (
        patch.object(b, "put", put),
        patch.object(b, "check_case", check),
        patch.object(b, "fixture", fixture),
        b.serving(b.ThreadingHTTPServer(("127.0.0.1", 0), Provider)) as svc,
    ):
        svc.profile = seq
        svc.data = []
        svc.replace = change
        svc.reject = reject
        args.port = svc.server_port
        row = b.observe_run(
            args, case, "codex" if cli.runner in ("opencode", "pi", "codex") else "argentic", 1, None
        )
    if not svc.data:
        raise RuntimeError(f"No provider request for {name}: {row['failure']}")
    info.update(
        name=name,
        runner=cli.runner or "argentic",
        status=row["status"],
        failure=row["failure"],
        turns=row["turns"],
        checker=row["checker_output"][-125:],
        http=[r.get("status") for r in row["requests"]],
        sizes=[r.get("request_bytes") for r in row["requests"]],
    )
    tools = {}
    tool_bytes = {}
    reminders = []
    for req in svc.data:
        for msg in req["messages"]:
            content = str(msg.get("content"))
            if msg["role"] == "tool":
                tool_bytes.setdefault(msg["tool_call_id"], len(content.encode("utf-8")))
                tools[msg["tool_call_id"]] = (
                    content if len(content) <= 760 else content[:420] + "…" + content[-310:]
                )
            if msg["role"] == "user" and (
                "submit" in content.lower()
                or "progress" in content.lower()
                or "correction" in content.lower()
                or "check feedback" in content
            ):
                reminders.append(content[:330])
    if cli.runner:
        info["nested_guidance"] = any("Nested sentinel TC-197" in str(r["messages"]) for r in svc.data)
        info["first_tool_bytes"] = list(tool_bytes.values())
        info["summary_requested"] = any(
            "summarize the conversation above" in str(m.get("content")).lower()
            for req in svc.data
            for m in req["messages"]
            if m["role"] == "user"
        )
    info.update(tools=tools, reminders=list(dict.fromkeys(reminders)))
    print(json.dumps(info, ensure_ascii=False), flush=True)


def paired(runner):
    def command(cmd):
        if runner == "codex":
            return tool("exec_command", cmd=cmd)
        if runner == "opencode":
            return tool("shell", command=cmd, description="Check synthetic fixture")
        return tool("bash" if runner == "pi" else "shell", command=cmd)

    def run(name, calls, *, change=False):
        files = {**FILES, "file.txt": "red\nblue\n"}
        if name == "large":
            files = {**FILES, "catalog.txt": missions.CATALOGUE}
        probe(name, [[call] for call in calls] + [["Done."]] * 3, "free", change=change, files=files)

    run("shell-exit", [command("python3 verify.py")])
    run("scope", [command("cat lib/a.py") if runner == "codex" else read("lib/a.py")])
    run("ignored", [command("cat .venv/rate.dat")])
    if runner != "codex":
        run("blind-write", [save()])
        run("partial-write", [read(limit=1), save()])
        run("stale-write", [read(), save()], change=True)
        run("large", [read("catalog.txt")])
    if runner in ("opencode", "argentic"):
        run("grep-file", [tool("grep", pattern="blue", path="file.txt")])


def host_probes():
    probe("free-text", [["User-visible reply."]], "free")
    probe("free-submit", [["User-visible reply.", tool("agsdl_submit_result", results={})]], "free")
    probe("free-empty", [[tool("agsdl_submit_result", results={})]], "free")
    probe("required-text", [["No submit."], [report("Explicit reply.")]])
    probe("bad-edit-submit", [[edit("absent"), report()]])
    # A same-turn submission has no next provider call. Persist the actual exit status as evidence.
    failing = shell("python3 verify.py; rc=$?; echo $rc > observed.txt; exit $rc")
    probe("shell-fail-submit", [[failing, report()]])
    probe("shell-fail-later", [[failing], [report()]])
    probe(
        "shell-fail-check",
        [[failing, report()], [report("Blocked.")]],
        setup={"completionCheck": {"command": "python3 verify.py", "maxFailures": 1}},
    )
    probe("submit-before-edit", [[report(), edit()]])
    probe("bad-shell-submit", [[tool("shell", wrong="echo 1"), report()]])
    probe("scope", [[read("lib/a.py")], [read("lib/AGENTS.md")], [report()]])
    probe("visibility", [[read(".venv/rate.dat"), shell("cat .venv/rate.dat")], [report()]])
    probe(
        "created-ignored",
        [[shell("mkdir -p .venv; echo 1 > .venv/a; cat .venv/a")], [shell("cat .venv/a")], [report()]],
    )
    probe(
        "git-layers",
        [
            [
                shell(
                    "git status --porcelain; git branch --show-current; git show HEAD:job.ini; git show :job.ini; cat job.ini; git log -1 --pretty=%s"
                )
            ],
            [report("71 71 71")],
        ],
        case=next(c for c in CASES if c.name == "git-layers"),
    )
    probe(
        "git-diff",
        [
            [shell("git status --porcelain")],
            [edit()],
            [shell("git diff -- file.txt; git status --porcelain; cat file.txt; git show HEAD:file.txt")],
            [report()],
        ],
    )
    probe(
        "git-same-call",
        [[shell("echo green >file.txt; git diff -- file.txt")], [shell("git diff -- file.txt")], [report()]],
    )
    probe("blind-write", [[save()], [report()]])
    probe(
        "partial-write", [[read(limit=1)], [save()], [report()]], files={**FILES, "file.txt": "red\nblue\n"}
    )
    probe("stale-write", [[read()], [save()], [report()]], change=True)
    probe("stale-edit", [[read()], [edit("human")], [report()]], change=True)
    probe(
        "aliases",
        [
            [
                tool("bash", command="true"),
                tool("read", filePath="file.txt"),
                read("."),
                tool("grep", pattern="red", path="file.txt"),
                tool("edit", path="file.txt", old_string="red", new_string="blue"),
            ],
            [report()],
        ],
    )
    probe("repetition", [[read("missing.txt")]] * 7 + [[report()]])

    catalog = {**FILES, "catalog.txt": missions.CATALOGUE}
    for size, limit in (("normal", {}), ("limited", {"limit": 64})):
        probe(
            "context-" + size,
            [[read("catalog.txt", **limit)], [report("Page received.")]],
            files=catalog,
            reject=True,
        )
    probe(
        "bad-patch",
        [[tool("apply_patch", patch_text="*** Update File: file.txt\n@@\n-red\n+green\n"), report()]],
    )
    probe(
        "partial-shell",
        [
            [
                shell("mkdir -p .venv; echo 1 >.venv/config; cat .venv/config > observed.txt"),
                report("Config saved."),
            ]
        ],
    )
    probe("pipe", [[shell("python3 verify.py | tail -n 2")], [report("Blocked.")]])
    probe("pipefail", [[shell("set -o pipefail; python3 verify.py | tail -n 2")], [report("Blocked.")]])


if __name__ == "__main__":
    cli = parser.parse_args()
    cli.binary = cli.binary.resolve(strict=True)
    # The identifier selects the same tool profile as the live runs. The provider is always local and fake.
    args = options("hy4-flash" if cli.runner else "bench-fixture", 0, cli.binary, cli.binary)
    args.turns, args.timeout, args.metrics_only = 10, 35, False
    if cli.runner == "pi":
        if cli.pi_source is None:
            parser.error("Supply --pi-source for pi")
        cli.pi_source = cli.pi_source.resolve(strict=True)
    if cli.runner == "codex":
        disable_multi_agent()
    if cli.runner in ("opencode", "pi"):
        args.relay_mode = "normalized"
        b.codex = reference(cli)
    if cli.runner:
        paired(cli.runner)
    else:
        host_probes()
