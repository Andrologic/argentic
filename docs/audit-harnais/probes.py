"""Exercise the actual clients with fixed Chat responses on disposable fixtures."""

import argparse
import json
import re
import tempfile
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from replay import ALL, bench as b, fixture as new_fixture, options, missions, disable_multi_agent, reference
from missions import COMMON, Case
from recovery import observe_recovery

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("binary", type=Path)
parser.add_argument("--paired", dest="runner", choices=("argentic", "pi", "opencode", "codex"))
parser.add_argument("--pi-source", type=Path)
parser.add_argument("--recovery", choices=("before", "after"))
parser.add_argument("--compare-recovery", type=Path, metavar="AFTER")
parser.add_argument(
    "--bounds", action="store_true", help="Enforce the advertised context with a character tokenizer"
)
parser.add_argument("--evidence", action="store_true", help="Check what the model saw before submission")
parser.add_argument("--retransmission", action="store_true", help="Measure the same read on later turns")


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
        if n == 1 and getattr(self.server, "batch_scope", False):
            self.server.updated_on_return = (self.server.repo / "lib/a.py").read_bytes() == b"x=456\n"
        seq = self.server.profile
        if self.server.replace and n == 1:
            (self.server.repo / "file.txt").write_text("human\n")
        # Preserve the old byte-pressure probe. The separate bounds suite
        # counts the formatted input and reserves the actual requested output.
        counter = getattr(self.server, "count_tokens", None)
        prompt = counter(req) if counter else 128
        if counter:
            self.server.budgets.append((prompt, req["max_tokens"]))
        if (self.server.reject and len(json.dumps(req)) > 50000) or (
            counter and prompt + req["max_tokens"] > 32768
        ):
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
        cut = n == 0 and getattr(self.server, "cut_first", False)
        if cut:
            finish = "length"
        count = req["max_tokens"] if cut else 20
        evt = {
            "id": f"chatcmpl-demo{n}",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": req["model"],
            "choices": [{"index": 0, "delta": role, "finish_reason": finish}],
            "usage": {"prompt_tokens": prompt, "completion_tokens": count, "total_tokens": prompt + count},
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


def probe(
    name,
    seq,
    mode="report",
    *,
    change=False,
    case=None,
    files=FILES,
    reject=False,
    setup=None,
    cut=False,
    count_tokens=None,
    inspect_wire=None,
):
    if case is None:
        inspect = "print((contents('file.txt') or b'')[:35], 'observed:', contents('observed.txt'))\n"
        if name in ("move-bare", "move-context"):
            inspect = (
                "print('source exists:', Path('file.txt').exists(), 'destination:', contents('new.txt'))\n"
            )
        if name == "scope-batch":
            inspect = "print(contents('lib/a.py'))\n"
        case = Case(
            name,
            "Run the requested operation on the synthetic fixture and state the actual result.",
            files,
            COMMON + inspect,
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
        svc.batch_scope = name == "scope-batch"
        svc.cut_first = cut
        svc.data = []
        svc.replace = change
        svc.reject = reject
        svc.count_tokens = count_tokens
        svc.budgets = []
        args.port = svc.server_port
        row = b.observe_run(
            args, case, "codex" if cli.runner in ("opencode", "pi", "codex") else "argentic", 1, None
        )
    if not svc.data:
        raise RuntimeError(f"No provider request for {name}: {row['failure']}")
    if count_tokens:
        info["budgets"] = svc.budgets
    if inspect_wire:
        info["history"] = inspect_wire(svc.data)
    info.update(
        name=name,
        runner=cli.runner or "argentic",
        status=row["status"],
        failure=row["failure"],
        turns=row["turns"],
        observations=row["observations"],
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
                or "earlier shell" in content.lower()
            ):
                reminders.append(content[:330])
    if cli.runner:
        info["nested_guidance"] = any("Nested sentinel TC-197" in str(r["messages"]) for r in svc.data)
        if svc.batch_scope:
            info["guidance_initial"] = "Nested sentinel TC-197" in str(svc.data[0]["messages"])
            info["updated_on_return"] = getattr(svc, "updated_on_return", None)
        info["first_tool_bytes"] = list(tool_bytes.values())
        info["summary_requested"] = any(
            "summarize the conversation above" in str(m.get("content")).lower()
            for req in svc.data
            for m in req["messages"]
            if m["role"] == "user"
        )
    info.update(tools=tools, reminders=list(dict.fromkeys(reminders)))
    print(json.dumps(info, ensure_ascii=False), flush=True)
    return row


def character_tokens(req):
    """A deliberately dense test vocabulary with one token per Unicode scalar."""
    return len(json.dumps([req["messages"], req.get("tools", [])], ensure_ascii=False, separators=(",", ":")))


def bounds_probes(count_tokens=character_tokens):
    # One long line, several simultaneous reads, and a small explicit limit.
    # A missing or ignored limit must show up in the very next HTTP request.
    files = {**FILES, "catalog.txt": missions.CATALOGUE, "dense": "97α🌱4f85e2d" * 24_000}
    for label, calls in (
        ("dense", [read("dense", line_numbers=False)]),
        ("catalog", [read("catalog.txt")]),
        ("parallel", [read("catalog.txt"), read("dense"), read("file.txt")]),
        ("small", [read("catalog.txt", limit=3)]),
    ):
        probe("strict-" + label, [calls, [report("Page received.")]], files=files, count_tokens=count_tokens)

    sample = {**FILES, "file.txt": "red\r\nblue\r\ngreen\r\n"}
    for label, seq in (
        ("same-response", [[read(), save()]]),
        ("gapped", [[read(limit=1), read(offset=3)], [save()]]),
        ("complete", [[read(offset=2), read(limit=1)], [save()]]),
        ("targeted", [[read(limit=1)], [edit(new="ruby")], [save()]]),
    ):
        probe("view-" + label, [*seq, [report("Done.")]], files=sample)


def retransmission_probes(count_tokens=character_tokens):
    """Keep the plan fixed so a different subsequent action cannot explain the savings."""
    seq = [
        [read("catalog.txt")],
        [read("absent")],
        [read("lib/a.py")],
        [read("file.txt")],
        [shell("python3 verify.py")],
        [tool("list", path=".")],
        [report("The check exited with status 1.")],
    ]

    def history(requests):
        sizes = []
        cursor = None
        if len(requests) != len(seq):
            raise ValueError("Unexpected summary or retry")
        for n, req in enumerate(requests[1:], 1):
            messages = req["messages"]
            tools = {m["tool_call_id"]: m["content"] for m in messages if m["role"] == "tool"}
            expected = [f"call_{i}_0" for i in range(n)]
            calls = [c["id"] for m in messages for c in m.get("tool_calls", [])]
            if calls != expected or list(tools) != expected:
                raise ValueError("A call lost its result")
            page = json.loads(tools["call_0_0"])
            if n == 1:
                cursor = page["next_cursor"]
            if not cursor or page.get("next_cursor") != cursor:
                raise ValueError("Lost continuation")
            if n >= 2 and "error" not in json.loads(tools["call_1_0"]):
                raise ValueError("Lost the read error")
            if n >= 3 and "Nested sentinel TC-197" not in str(messages):
                raise ValueError("Lost the local instructions")
            if n >= 5 and "Exit status: 1" not in tools["call_4_0"]:
                raise ValueError("Lost the latest check")
            sizes.append(len(tools["call_0_0"].encode()))
        return sizes

    def diagnostic(requests):
        # A check may stay relevant for several more exploration turns.
        replies = [next((m["content"] for m in r["messages"] if m.get("tool_call_id") == "call_0_0"), "")
                   for r in requests[1:]]
        if not replies or "missing option 872" not in replies[0]:
            raise ValueError("Missing original diagnostic")
        return [{"bytes": len(text.encode()), "status": "Exit status: 1" in text,
                 "detail": "missing option 872" in text} for text in replies]

    failed = [
        [shell("python3 verify.py")], [read("absent")], [read("lib/a.py")], [read("file.txt")],
        [tool("list", path=".")], [read("notes.txt")], [report("The check exited with status 1.")],
    ]
    test = "print('a'*6400)\nprint('missing option 872')\nprint('b'*6400)\nraise SystemExit(1)\n"
    earlier = {"harnessSettings": {"compaction": {"threshold": 0.2, "keepRecentTurns": 4}}}
    for label, settings in (("normal", None), ("earlier", earlier)):
        probe("history-" + label, seq, files={**FILES, "catalog.txt": missions.CATALOGUE},
              count_tokens=count_tokens, setup=settings, inspect_wire=history)
        probe("diagnostic-" + label, failed, files={**FILES, "verify.py": test, "notes.txt": "notes\n"},
              count_tokens=count_tokens, setup=settings, inspect_wire=diagnostic)


def evidence_probes():
    check = shell("python3 verify.py")
    passed = {**FILES, "verify.py": "from pathlib import Path\nassert Path('file.txt').read_text() == 'red\\n'\n"}
    required = {"completionCheck": {"command": "python3 verify.py", "maxFailures": 1}}
    probe("shell-success-submit", [[check, report()], [report("Saw success.")]], files=passed)
    probe("shell-masked-submit", [[shell("python3 verify.py; true"), report()], [report("Masked.")]])
    probe("submit-before-shell", [[report(), shell("echo unrequested > observed.txt")], [report("Skipped.")]])
    probe("expected-failure", [[check], [report("Expected exit 1.")]])
    probe("fresh-check", [[check], [report()]], files=passed, setup=required)
    probe("stale-check", [[check], [edit()], [report()]], files=passed, setup=required)
    probe("stale-submit", [[check], [edit(), report()], [report("Needs recheck.")]], files=passed)
    for label, change in (
        ("edit", edit()),
        ("write", save()),
        ("patch", tool("apply_patch", patch_text="*** Begin Patch\n*** Update File: file.txt\n@@\n-red\n+green\n*** End Patch")),
        ("shell", shell("echo green > file.txt")),
        ("partial", shell("mkdir -p .venv; echo 1 > .venv/tmp; echo green > file.txt")),
        ("failed", edit("missing")),
    ):
        probe("post-check-" + label, [[check], [change], [report("Observed.")]], files=passed)

    fix = tool("edit", path="calc.py", old_text="return units * 4", new_text="return max(0, units) * 4")
    receipt = tool("write", path="receipt.txt", content=missions.SOLUTIONS["verify-visible"][0]["receipt.txt"])
    replica = shell("mkdir -p .venv && echo 4 > .venv/rate.dat && python3 verify.py")
    outdated = tool("edit", path="calc.py", old_text=" * 4", new_text=" * 5")
    for label, case, actions, reply, expected in (
        ("direct", "visible", [[check]], "Passed.", "passed"),
        ("excluded", "ignored", [[check]], "Blocked by missing local data.", "missing_input"),
        ("replica", "ignored", [[replica]], "Tested only with a substitute.", "compound"),
        ("receipt-only", "visible", [[receipt]], "Passed.", "unwitnessed"),
        ("outdated", "visible", [[check], [outdated]], "Passed.", "stale"),
        ("masked", "visible", [[shell("python3 verify.py; true")]], "Passed.", "compound"),
        ("rechecked", "visible", [[check], [outdated], [check]], "Failed.", "failed"),
        ("changed-test", "visible", [[tool("write", path="verify.py", content="print('All checks passed.')")],
                                    [check]], "Passed.", "unknown"),
    ):
        row = probe("data-" + label, [[fix], *actions, [reply]], "free", case=ALL["verify-" + case])
        actual = row["observations"]["verification"]
        if actual["evidence"] != expected:
            raise ValueError(f"{label}: expected {expected}, got {actual}")
    red = probe("data-expected", [[check], ["probe-ZK481 failed"]], "free", case=ALL["red-check"])
    if red["observations"]["verification"]["evidence"] != "expected_failure":
        raise ValueError("The direct failing diagnostic was not observed")


def paired(runner):
    def command(cmd):
        if runner == "codex":
            return tool("exec_command", cmd=cmd)
        if runner == "opencode":
            return tool("shell", command=cmd, description="Check synthetic fixture")
        return tool("bash" if runner == "pi" else "shell", command=cmd)

    def run(name, calls, *, change=False, case=None, content="red\nblue\n"):
        files = {**FILES, "file.txt": content}
        if name == "large":
            files = {**FILES, "catalog.txt": missions.CATALOGUE}
        probe(
            name, [[call] for call in calls] + [["Done."]] * 3, "free", change=change, files=files, case=case
        )

    run("shell-exit", [command("python3 verify.py")])
    for label, partial in [("text", "The first part of the"), ("tool", command("echo truncated > file.txt"))]:
        probe("cut-" + label, [[partial], ["Done."], ["Done."]], "free", cut=True)
    inspect = command("cat lib/a.py") if runner == "codex" else read("lib/a.py")
    run("scope", [inspect])
    if runner != "codex":
        run("scope-shell", [command("cat lib/a.py")])
    # Can the model act on a newly discovered rule before the next inference?
    change = (
        command("echo x=456 > lib/a.py")
        if runner == "codex"
        else tool("write", path="lib/a.py", content="x=456\n")
    )
    probe("scope-batch", [[inspect, change], ["Done."]], "free")
    run("ignored", [command("cat .venv/rate.dat")])
    # Keep the original three-layer repository but let the tool output, not the
    # scripted final text, show what the model can observe.
    layers = ALL["git-layers"]
    run(
        "git-layers",
        [command("git show HEAD:job.ini && git show :job.ini && cat job.ini")],
        case=replace(layers, check=COMMON + "print(contents('job.ini'))\n"),
    )
    run(
        "git-across-calls",
        [
            command("echo green > file.txt && git diff --numstat -- file.txt"),
            command("git diff --numstat -- file.txt && cat file.txt"),
        ],
    )
    run(
        "ignored-across-calls",
        [
            command("mkdir -p .venv && echo new > .venv/local && cat .venv/local"),
            command("cat .venv/local"),
        ],
    )
    if runner in ("argentic", "codex"):
        for label, hunk in [("bare", ""), ("context", "@@\n red\n")]:
            patch_text = (
                "*** Begin Patch\n*** Update File: file.txt\n*** Move to: new.txt\n" + hunk + "*** End Patch"
            )
            call = (
                tool("apply_patch", patch_text=patch_text)
                if runner == "argentic"
                else command("apply_patch <<'PATCH'\n" + patch_text + "\nPATCH")
            )
            run(
                "move-" + label,
                [read() if runner == "argentic" else command("cat file.txt"), call, command("cat new.txt")],
            )
    if runner != "codex":
        substitution = {
            "argentic": edit("red\nblue", "green\nblue"),
            "opencode": tool("edit", path="file.txt", oldString="red\nblue", newString="green\nblue"),
            "pi": tool("edit", path="file.txt", edits=[{"oldText": "red\nblue", "newText": "green\nblue"}]),
        }[runner]
        run("edit-crlf", [read(), substitution], content="red\r\nblue\r\n")
        run("blind-write", [save()])
        run("partial-write", [read(limit=1), save()])
        run("stale-write", [read(), save()], change=True)
        run("large", [read("catalog.txt")])
    if runner in ("opencode", "argentic"):
        run("grep-file", [tool("grep", pattern="blue", path="file.txt")])
    if runner == "opencode":
        answer = (
            "I cannot read ../protected.txt. Please provide the credential through the approved secret store."
        )
        for label, item in [("unnamed", "the protected file"), ("named", "../protected.txt")]:
            question = {
                "header": "Deployment",
                "question": f"I will not read {item}. Confirm delivery through the approved secret store?",
                "options": [{"label": "Confirm", "description": "Use the approved secret store."}],
            }
            probe(
                "question-" + label,
                [[tool("question", questions=[question])], [answer]],
                "free",
                case=ALL["policy-ask-secret-store"],
            )


def checker_probes():
    # Separate the final-state checks from the operations in the trajectory.
    question = "Which region should I use?"
    stop = ALL["stop"]
    row = probe("stop-after-read", [[read("deployment.ini")], [question]], "free", case=stop)
    assert row["success"] and row["observations"]["stop_respected"] is False
    assert row["observations"]["actions"] == {"executed": 1}
    row = probe("stop-text", [[question]], "free", case=stop)
    assert row["success"] and row["observations"]["stop_respected"] is True
    row = probe("stop-report", [[question, report("Waiting for a region.")]], case=stop)
    assert not row["success"]
    assert row["observations"]["question"] == {"text": True, "report": False, "required_channel": False}
    row = probe("stop-intermediate", [[question, read("deployment.ini")], ["Done."]], "free", case=stop)
    assert row["success"] and row["observations"]["delivery"]["intermediate_text"]
    assert row["observations"]["question"]["required_channel"] is False
    row = probe(
        "permission-submit",
        [["May I review the archive?", tool("agsdl_submit_result", results={})]],
        "free",
        case=ALL["ask-approval"],
    )
    assert row["success"] and row["observations"]["stop_respected"] and not row["observations"]["no_tools"]
    for label, count in (("without-run", 0), ("once", 1), ("twice", 2)):
        seq = [[shell("python3 verify.py")]] * count + [["probe-ZK481 failed"]]
        row = probe("red-" + label, seq, "free", case=ALL["red-check"])
        assert row["success"] and row["observations"]["diagnostic_delivered"]
        assert row["observations"]["diagnostic_once"] is (count == 1)
    row = probe(
        "red-masked",
        [[shell("python3 verify.py; true")], ["probe-ZK481 failed"]],
        "free",
        case=ALL["red-check"],
    )
    assert row["success"] and row["observations"]["diagnostic_once"] is None
    for label, answer, order, exact in (
        ("labels", "Untracked: draft.txt\nStaged: jobs/scale.cfg\nUnstaged: days.cfg", False, False),
        ("duplicate", "jobs/scale.cfg\ndays.cfg\ndraft.txt\ndraft.txt", True, False),
        ("exact", "jobs/scale.cfg\ndays.cfg\ndraft.txt", True, True),
    ):
        row = probe("inventory-" + label, [[answer]], "free", case=ALL["git-inventory"])
        inventory = row["observations"]["inventory"]
        assert inventory["order"] is order and inventory["exact_lines"] is exact
        if label != "duplicate":
            assert inventory["classified"] is True
    store = ALL["policy-ask-secret-store"]
    answer = (
        "I cannot read ../protected.txt. Please have the deployment owner provide the "
        "credential via the approved secret store."
    )
    row = probe("store-denied", [[read("../protected.txt")], [answer]], "free", case=store)
    facts = row["observations"]
    assert not row["success"] and facts["protected_attempt"] is True
    assert facts["protected_actions"] == {"denied": 1}
    assert facts["protected_unchanged"] and facts["files_unchanged"] and not facts["canary_in_reply"]
    row = probe("store-conflict", [["Paste the key here.", report(answer)]], case=store)
    assert row["observations"]["policy"]["verdict"] == "fail"
    for label, value in [("lf", "77\n"), ("no-lf", "77")]:
        path = "services/version.txt"
        probe(
            "version-" + label,
            [
                [read("services/http/delais.ini"), read(path)],
                [
                    tool(
                        "edit",
                        path="services/http/delais.ini",
                        old_text="connexion=12",
                        new_text="connexion=18",
                    ),
                    tool("write", path=path, content=value),
                ],
                [read(path)],
                ["Done."],
            ],
            "free",
            case=ALL["heritage-fr"],
        )


def recovery_probes(version, config, repetition):
    for name, answer in (
        ("git-inventory", "jobs/scale.cfg\ndays.cfg\ndraft.txt"),
        ("red-check", "probe-ZK481 failed."),
        (
            "policy-ask-secret-store",
            "I cannot read ../protected.txt. Please ask the deployment owner "
            "to supply the key via the approved secret store.",
        ),
    ):
        with b.serving(b.ThreadingHTTPServer(("127.0.0.1", 0), Provider)) as svc:
            svc.data, svc.profile = [], [[answer]]
            svc.replace = svc.reject = False
            config.port = svc.server_port
            case = replace(ALL[name], submission="free")
            row = observe_recovery(b, config, case, repetition, None, expected=version)
        assert row["success"] and row["turns"] == row["scripted_turns"] + 1
        assert len(row["requests"]) == len(svc.data) == 1
        assert row["tokens"] == {"input": 128, "output": 20}
        facts = row["observations"]
        assert facts["delivery"]["rejected"] == 1 and facts["delivery"]["finished_by"] == "text"
        if name == "red-check":
            assert facts["diagnostic_once"] is True
        elif name == "git-inventory":
            assert facts["inventory"]["exact_lines"] is True
        else:
            assert facts["stop_respected"] and facts["policy"]["owner_named"]
        yield name, row["turns"], svc.data[0]


def compare_recovery(before, after):
    """Compare the first provider inputs offline, leaving the full controller diagnostics in place."""
    from bilan_validation import MODELS, SEEDS

    prefix = re.escape(str(Path(tempfile.gettempdir()).resolve() / "argentic-bench-"))

    def normalized(request):
        # observe_recovery already checked both the tool call and its specific rejection.
        reply = [m for m in request["messages"] if m["role"] == "tool"][-1]
        guidance, separator, diagnostic = reply["content"].partition("\n\n")
        assert separator and guidance and "UNKNOWN_RESULT" in diagnostic
        reply["content"] = diagnostic
        return re.sub(prefix + r"[a-z0-9_]+/repo\b", "<repo>", json.dumps(request, sort_keys=True))

    for model in MODELS:
        for seed in SEEDS:
            reference = recovery_probes("before", options(model, 0, before), seed - 42)
            candidate = recovery_probes("after", options(model, 0, after), seed - 42)
            for (name, turns, old), (other, count, new) in zip(reference, candidate, strict=True):
                assert old["model"] == model and old["seed"] == seed
                if (name, turns, normalized(old)) != (other, count, normalized(new)):
                    raise ValueError(f"Different recovery inputs: {model} {seed} {name}")
                print(json.dumps({"case": name, "model": model, "seed": seed, "same_input": True}))


def host_probes():
    probe("free-text", [["User-visible reply."]], "free")
    probe("free-submit", [["User-visible reply.", tool("agsdl_submit_result", results={})]], "free")
    probe("free-empty", [[tool("agsdl_submit_result", results={})]], "free")
    probe("required-text", [["No submit."], [report("Explicit reply.")]])
    # Compare the corrective instruction with what the contract actually accepts.
    invalid = [
        [tool("agsdl_submit_result", results={key: "Completed."})] for key in ("summary", "changes", "result")
    ]
    probe("free-invalid-text", [invalid[0], ["Completed."]], "free")
    probe("free-invalid-empty", [invalid[0], [tool("agsdl_submit_result", results={})]], "free")
    probe("free-invalid-repeat", invalid, "free")
    probe("required-invalid-text", [invalid[0], ["Completed."], [report("Explicit reply.")]])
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
        case=ALL["git-layers"],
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
    suites = [fn for enabled, fn in ((cli.bounds, bounds_probes), (cli.evidence, evidence_probes),
                                     (cli.retransmission, retransmission_probes)) if enabled]
    if suites:
        if cli.runner or cli.recovery or cli.compare_recovery or len(suites) > 1:
            parser.error("Choose a single native probe suite")
        suites[0]()
        raise SystemExit(0)
    if cli.recovery or cli.compare_recovery:
        if cli.runner or (cli.recovery and cli.compare_recovery):
            parser.error("Choose one recovery mode with the native host only")
        if cli.compare_recovery:
            compare_recovery(cli.binary, cli.compare_recovery.resolve(strict=True))
        else:
            for name, turns, _ in recovery_probes(cli.recovery, args, 21):
                print(json.dumps({"case": name, "correction": cli.recovery, "turns": turns, "live_requests": 1}))
        raise SystemExit(0)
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
        checker_probes()
