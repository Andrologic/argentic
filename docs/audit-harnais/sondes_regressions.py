"""Exercise the reference and experimental hosts against a scripted provider, without inference."""

import argparse
import contextlib
from dataclasses import replace
from io import StringIO
import json
from pathlib import Path
import re
from unittest.mock import patch

import probes as p
from bilan_validation import require
from mesure_regressions import measure
from regressions import CASES

SUBMIT = "agsdl_submit_result"


def run(host, seq, *, mode="free", config=None, choice=False, **kwargs):
    p.cli = p.parser.parse_args([str(host)])
    p.args = p.options("bench-fixture", 0, host, host)
    p.args.turns, p.args.timeout, p.args.metrics_only = 8, 35, False
    outgoing = []
    put_original = p.orig_put

    def put(path, text):
        if path.name == "argentic-config.json" and config:
            text = json.dumps({**json.loads(text), **config})
        if path.name == "source.json" and choice:
            doc = json.loads(text)
            doc["flow"]["steps"]["work"]["next"] = {"done": [], "blocked": []}
            text = json.dumps(doc)
        put_original(path, text)

    with patch.object(p, "orig_put", put), contextlib.redirect_stdout(StringIO()):
        row = p.probe("contract", seq, mode, inspect_wire=outgoing.extend, **kwargs)
    require(len(outgoing) == len(seq) and row["status"] == "succeeded", "scripted completion")
    return row, outgoing


def contracts(base, text):
    for label, kwargs, last in (
        ("free", {}, "Done."),
        (
            "optional",
            {"setup": {"results": {"note": {"required": False, "mediaType": "text/plain"}}}},
            "Done.",
        ),
        ("required", {"mode": "report"}, p.report()),
        ("instructions", {"setup": {"instructs": True}}, "Done."),
        ("check", {"mode": "check"}, p.tool(SUBMIT, results={})),
        ("choice", {"choice": True}, p.tool(SUBMIT, choice="done")),
        ("custom", {"config": {"systemPrompt": "Respond to the mission."}}, "Done."),
        ("append", {"config": {"appendSystemPrompt": "Check the task."}}, "Done."),
    ):
        requests = []
        for host in (base, text):
            _, wire = run(host, [[p.read()], [last]], **kwargs)
            for value in kwargs.get("config", {}).values():
                require(value in wire[0]["messages"][0]["content"], "custom instructions present")
            for req in wire:
                tools = req["tools"]
                exposed = [t for t in tools if t["function"]["name"] == SUBMIT]
                expected = host == base or label != "free"
                require(len(exposed) == int(expected), label)
                if label == "choice":
                    require("choice" in exposed[0]["function"]["parameters"]["required"], "route choice")
                if label == "free":
                    prompt = req["messages"][0]
                    require((SUBMIT in prompt["content"]) == expected, "prompt matches tool availability")
                    if expected:
                        tools.remove(exposed[0])
                        prompt["content"] = prompt["content"].replace(
                            " Calling agsdl_submit_result is optional.", ""
                        )
            requests.append(
                re.sub(r"/tmp/argentic-bench-[a-z0-9_]{8}/repo", "<repo>", json.dumps(wire, sort_keys=True))
            )
        require(requests[0] == requests[1], f"unintended request change for {label}")
        print(label, "OK")

    # Hiding a tool from the catalogue is distinct from rejecting a guessed call.
    for host in (base, text):
        row, _ = run(host, [[p.tool(SUBMIT, results={})]])
        delivery = row["observations"]["delivery"]
        require(delivery["finished_by"] == "submit" and not delivery["final_text"], "guessed call")
    print("guessed submission accepted by both hosts")


def required_text(host):
    """Requiring a text result enforces its presence, even when the value is blank."""
    for submitted, rejected, visible in (
        (p.tool(SUBMIT, results={}), 1, True),
        (p.report(""), 0, False),
        (p.report(" \t\n"), 0, False),
        (p.report("0"), 0, True),
    ):
        sequence = [[submitted]]
        if rejected:
            sequence.append([p.report("Corrected.")])
        row, _ = run(host, sequence, mode="report", setup={"maxCorrections": 1})
        delivery = row["observations"]["delivery"]
        require(delivery["rejected"] == rejected and delivery["report"] is visible, "required text")
    print("required field, blank text and nonempty text OK")


def endings(base, fmt):
    for name, content, options, expected in (
        ("crlf", "red\r\nblue\r\n", {}, "CRLF. Final newline: CRLF."),
        ("none", "red\r\nblue", {}, "CRLF. Final newline: none."),
        ("mixed", "red\r\nblue\n", {}, "mixed CRLF and LF. Final newline: LF."),
        ("lf", "red\nblue\n", {}, None),
        ("raw", "red\r\nblue\r\n", {"line_numbers": False}, None),
        ("page", "red\r\nblue", {"limit": 1}, "CRLF. Final newline: none."),
    ):
        for host in (base, fmt):
            _, wire = run(host, [[p.read(**options)], ["Done."]], files={"file.txt": content})
            page = json.loads(wire[1]["messages"][-1]["content"])
            notice = "Source line endings:"
            if expected and host == fmt:
                require(f"{notice} {expected}" in page["text"], name)
            else:
                require(notice not in page["text"], name)
            require(bool(page["next_cursor"]) == (name == "page"), f"cursor {name}")
            require("red" in page["text"] and "\r" not in page["text"], f"preview {name}")
        print(name, "OK")
    for action, expected in (
        (p.edit(), b"green\r\nblue\r\n"),
        (
            p.tool(
                "apply_patch",
                patch_text="*** Begin Patch\n*** Update File: file.txt\n@@\n-red\n+green\n*** End Patch",
            ),
            b"green\r\nblue\r\n",
        ),
        (p.save("green\nblue"), b"green\nblue"),
        (p.save("green\r\nblue\r\n"), b"green\r\nblue\r\n"),
    ):
        for host in (base, fmt):
            row, _ = run(host, [[p.read()], [action], ["Done."]], files={"file.txt": "red\r\nblue\r\n"})
            require(repr(expected) in row["checker_output"], f"literal bytes {action[0]}")
        print(action[0], "OK")


def shell_visibility(host):
    """Distinguish workspace ignore rules from the shell's default exclusions."""
    for folder in ("cache", ".venv"):
        for ignored in (False, True):
            path = f"{folder}/rate.dat"
            files = {".gitignore": f"{folder}/\n" if ignored else "", path: "37\n"}
            _, wire = run(host, [[p.read(path)], [p.shell(f"test -f {path}")], ["Done."]], files=files)
            read, shell = (json.loads(req["messages"][-1]["content"])["text"] for req in wire[1:])
            require(read.strip() == "1: 37", "ordinary read")
            missing = ignored or folder == ".venv"
            require(shell.startswith(f"Exit status: {int(missing)}\n"), "staged view")
            print(folder, "ignored", ignored, "in shell", not missing)


def last_separator(host):
    """Reconstruct the original CRLF error and isolate the missing final newline."""
    case = CASES["crlf"]
    goal = p.missions.SOLUTIONS[case.name][0]["routes.ini"]
    command = p.shell(r"""python3 -c 'from pathlib import Path
p = Path("routes.ini")
p.write_bytes(p.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n"))'""")
    for keep in (False, True):
        desired = goal if keep else goal.removesuffix("\r\n")
        lf = desired.replace("\r\n", "\n")
        write = p.tool("write", path="routes.ini", content=lf)
        observation = (
            "from pathlib import Path\n"
            "actual = Path('routes.ini').read_bytes()\n"
            f"print('replayed', len(actual), actual == {desired.encode()!r}, flush=True)\n"
        )
        row, _ = run(
            host,
            [[p.read("routes.ini")], [write], [command], ["Done."]],
            case=replace(case, check=observation + case.check),
        )
        require(f"replayed {len(desired.encode())} True" in row["checker_output"], "converted bytes")
        require(row["checker_passed"] == keep, "original byte verdict")
        print("final CRLF", keep, len(desired.encode()), "bytes")


def metadata_only(base, metadata):
    """Compatibility experiment only. Compare the whole legacy read result, including the cursor."""
    for label, content, args, expected in (
        ("crlf", "a\r\nb\r\n", {}, ("CRLF", "CRLF")),
        ("none", "a\r\nb", {}, ("CRLF", "none")),
        ("mixed", "a\r\nb\n", {}, ("CRLF+LF", "LF")),
        ("mixed-offset", "a\nb\r\n", {"offset": 2}, ("CRLF+LF", "CRLF")),
        ("page", "a\r\nb", {"limit": 1}, ("CRLF", "none")),
        ("raw", "a\r\nb", {"line_numbers": False}, None),
        ("lf", "a\nb\n", {}, None),
        ("past", "a\r\nb", {"offset": 3}, None),
        ("capped", "a\r\n" + "x" * (8 * 1024 * 1024), {"limit": 1}, None),
    ):
        pages = []
        for host in (base, metadata):
            _, wire = run(host, [[p.read(**args)], ["Done."]], files={"file.txt": content})
            page = json.loads(wire[1]["messages"][-1]["content"])
            info = page.pop("source_format", None)
            if expected and host == metadata:
                require(info == {"line_endings": expected[0], "final_newline": expected[1]}, label)
            else:
                require(info is None, label)
            pages.append(page)
        require(pages[0] == pages[1], f"preview or cursor changed for {label}")
        print("metadata", label, "OK")
    _, wire = run(
        metadata,
        [[p.read(), p.read("other.txt")], ["Done."]],
        files={"file.txt": "a\r\n", "other.txt": "b\n"},
    )
    pages = [json.loads(m["content"]) for m in wire[1]["messages"] if m["role"] == "tool"]
    require(["source_format" in item for item in pages] == [True, False], "independent reads")
    print("metadata parallel OK")


def channels(base, text, fmt):
    def play(host, name, sequence, mode="free"):
        with p.b.serving(p.b.ThreadingHTTPServer(("127.0.0.1", 0), p.Provider)) as server:
            server.profile = sequence
            server.data = []
            server.replace = server.reject = False
            args = p.options("bench-fixture", server.server_port, host)
            args.metrics_only = False
            args.turns, args.timeout = 6, 35
            row = measure(args, replace(CASES[name], submission=mode), 29, None, text_only=host == text)
            require(len(server.data) == len(sequence), "scripted turns")
            info = row["observations"]
            facts = info["response"]
            if "exact" in facts:
                score = info["answer_check"]
                require(score["channel"] == ("report" if mode == "report" else "final_text"), "channel")
                require(score["exact"] == facts["exact"], "exact answer")
                require(score["success"] == (facts["exact"] and facts["intact"]), "state and answer")
            return row["success"], facts

    read = p.read("delivery.ini")
    for host in (base, text):
        passed, ch = play(host, "configured-route", [["Looking.", read], ["coast-37"]])
        require(not passed and ch["exact"] and not ch["transcript_exact"] and ch["intact"], "progress")
        _, ch = play(host, "configured-route", [[read], ["Looking.\ncoast-37"]])
        require(not ch["exact"] and not ch["transcript_exact"], "prose in final answer")
    _, ch = play(base, "configured-route", [["coast-37", read], [p.tool(SUBMIT, results={})]])
    require(not ch["selected"] and ch["transcript_exact"] and not ch["exact"], "intermediate only")
    _, ch = play(base, "configured-route", [["coast-37", p.report("Other")]], "report")
    require(not ch["exact"] and ch["transcript_exact"], "wrong channel")
    _, ch = play(base, "configured-route", [["coast-37", p.report("")]], "report")
    require(not ch["selected"] and ch["transcript_exact"], "no fallback on empty report")
    inventory = p.missions.SOLUTIONS["git-inventory"][1]
    for reply in ("Files:\n" + inventory, inventory + "\n" + inventory):
        _, ch = play(base, "git-inventory", [[reply]])
        require(not ch["exact"] and ch["intact"], "caption or duplicate")
    _, ch = play(base, "configured-route", [[p.save()], [p.report("coast-37")]], "report")
    require(ch["exact"] and not ch["intact"], "unexpected file")
    for command, expected in (("python3 banner.py", "passed"), ("echo banner.py", "compound")):
        _, ch = play(base, "banner-output", [[p.shell(command)], ["batch-1491"]])
        require(ch["script"] == [expected], command)
    for host in (base, fmt):
        _, ch = play(host, "crlf", [[p.read("routes.ini")], ["Done."]])
        require(ch["format_seen"] == (host == fmt), "read exposure")
    print("delivery, state, script and format OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("base", "text", "format"):
        parser.add_argument(name, type=Path)
    parser.add_argument(
        "--metadata", type=Path, help="Additional compatibility probe, outside the live study"
    )
    args = parser.parse_args()
    contracts(args.base.resolve(), args.text.resolve())
    required_text(args.base.resolve())
    endings(args.base.resolve(), args.format.resolve())
    shell_visibility(args.base.resolve())
    last_separator(args.base.resolve())
    channels(args.base.resolve(), args.text.resolve(), args.format.resolve())
    if args.metadata:
        metadata_only(args.base.resolve(), args.metadata.resolve())
