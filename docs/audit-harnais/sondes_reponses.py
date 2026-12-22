"""Verify the opt-in response contract with two real hosts and a scripted provider."""

import argparse
from contextlib import redirect_stdout
from dataclasses import replace
from io import StringIO
import json
from pathlib import Path
import re

from bilan_validation import require
import probes as p
from regressions import CASES
from sondes_regressions import SUBMIT, required_text

EMPTY = p.tool(SUBMIT, results={})


def play(host, sequence, *, enforce=False, mode="free", budget=1, invalid=False, case=None, **setup):
    p.cli = p.parser.parse_args([str(host)])
    p.args = p.options("bench-fixture", 0, host)
    p.args.turns, p.args.timeout, p.args.metrics_only = 8, 35, False
    wire = []
    if case is None:
        case = replace(CASES["configured-route"], exact_answer=None)
    case = replace(case, require_response=enforce)
    with redirect_stdout(StringIO()):
        row = p.probe(
            "response",
            sequence,
            mode,
            case=case,
            inspect_wire=wire.extend,
            setup={"maxCorrections": budget, **setup},
        )
    require(len(wire) == len(sequence), "unexpected correction count")
    if invalid:
        require(row["status"] == "failed" and row["result"]["error"]["code"] == "OUTPUT_INVALID", "budget")
        require(row["observations"]["answer_check"]["success"] is None, "no accepted answer")
    else:
        require(row["status"] == "succeeded", "scripted completion")
    stable = re.sub(r"/tmp/argentic-bench-[a-z0-9_]{8}/repo", "<repo>", json.dumps(wire, sort_keys=True))
    return row, json.loads(stable)


def controls(base, candidate):
    required_text(candidate)
    read = p.read("delivery.ini")
    for mode, sequence in (
        ("free", [[EMPTY]]),
        ("free", [["0"]]),
        ("report", [[p.report(" \t")]]),
        ("report", [[p.report("0")]]),
        ("check", [[EMPTY]]),
    ):
        left, wire = play(base, sequence, mode=mode)
        right, current = play(candidate, sequence, mode=mode)
        require(left["result"] == right["result"] and wire == current, "legacy behavior")

    for host in (base, candidate):
        silent, _ = play(
            host,
            [
                [p.read("stage.ini")],
                [p.tool("edit", path="stage.ini", old_text="ready=no", new_text="ready=yes")],
                [EMPTY],
            ],
            case=CASES["silent-file"],
        )
        require(silent["success"] and "answer_check" not in silent["observations"], "silent edit")

    for mode, start, finish, rule in (
        ("free", [[EMPTY]], ["coast-37"], "NONEMPTY_FINAL_TEXT"),
        ("free", [["coast-37", read], [EMPTY]], ["coast-37"], "NONEMPTY_FINAL_TEXT"),
        ("free", [[""]], ["coast-37"], "NONEMPTY_FINAL_TEXT"),
        ("free", [[" \t\n"]], ["coast-37"], "NONEMPTY_FINAL_TEXT"),
        ("report", [[EMPTY]], [p.report("coast-37")], "REQUIRED_RESULT"),
        ("report", [["coast-37", p.report("")]], [p.report("coast-37")], "NONEMPTY_TEXT_RESULT"),
        ("report", [[p.report("\t \n")]], [p.report("coast-37")], "NONEMPTY_TEXT_RESULT"),
        ("check", [[EMPTY]], ["coast-37", EMPTY], "NONEMPTY_FINAL_TEXT"),
    ):
        _, before = play(base, start if rule != "REQUIRED_RESULT" else [*start, finish], mode=mode)
        result, after = play(candidate, [*start, finish], mode=mode, enforce=True)
        require(before[: len(start)] == after[:-1], "the contract must not change initial requests")
        require(rule in after[-1]["messages"][-1]["content"], "targeted correction")
        require(result["observations"]["answer_check"]["success"], "accepted answer and state")

    for mode, reply in (("free", ["0"]), ("free", ["0", EMPTY]), ("report", [p.report("0")])):
        row, _ = play(candidate, [reply], mode=mode, enforce=True, budget=0)
        require(row["observations"]["answer_check"]["nonblank"], "zero is a valid response")

    play(candidate, [[EMPTY]], enforce=True, budget=0, invalid=True)
    play(candidate, [[EMPTY], ["  "]], enforce=True, invalid=True)
    play(candidate, [[EMPTY], [p.report(" ")]], enforce=True, mode="report", invalid=True)
    row, _ = play(
        candidate,
        [
            [p.tool(SUBMIT, results={"summary": "", "note": "OK"})],
            [p.tool(SUBMIT, results={"summary": "0", "note": ""})],
        ],
        results={k: {"required": True, "mediaType": "text/plain"} for k in ("summary", "note")},
        harnessSettings={"requiredResponse": "results.summary"},
    )
    require(json.loads(row["result"]["outputJson"])["results"] == {"summary": "0", "note": ""}, "scope")
    print("Default behavior, same-turn replies, named results, checks, replayed prompts and budgets OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    args = parser.parse_args()
    controls(args.base.resolve(), args.candidate.resolve())
