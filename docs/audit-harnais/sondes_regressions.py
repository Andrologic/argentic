"""Exercise the three real hosts against a scripted provider, without inference."""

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
            return row["success"], row["observations"]["response"]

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
    args = parser.parse_args()
    contracts(args.base.resolve(), args.text.resolve())
    endings(args.base.resolve(), args.format.resolve())
    channels(args.base.resolve(), args.text.resolve(), args.format.resolve())
