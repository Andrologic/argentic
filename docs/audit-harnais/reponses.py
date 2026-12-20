"""Frozen cases and order for the accepted-answer and non-blank response campaign."""

from dataclasses import replace
from pathlib import Path
import tempfile
from types import SimpleNamespace

import bilan_234 as prior
from bilan_validation import require
import regressions
from replay import ALL, bench, fixture, missions


MODELS = ("macro-ai", *prior.MODELS[1:])
NEW = ("open-count", "secteurs-fr")
TRANSFER = (*regressions.HELD_OUT, *NEW)
REPORTS = (*regressions.ORIGINAL, *NEW)
RECOVERY = ("git-inventory", "open-count")
ZERO = "open-count"
EXTRA_SEEDS = (101, 102)
TARGETS = tuple(name for name in prior.CASES if ALL[name].check_answer)
EXACT = (*regressions.ORIGINAL, *TRANSFER)
EXTRAS = []
missions.add(
    ZERO,
    "How many rows of queue.csv are both open and assigned to Lian? "
    "Return only the integer. Leave the checkout unchanged.",
    {"queue.csv": "job,assignee,state\n1,Lian,closed\n2,Nora,open\n3,Lian,paused\n4,Liang,open\n"},
    "require(answer.strip() == '0', 'count')",
    {},
    answer="0",
    exact=True,
    mutant=({}, "1"),
    group=EXTRAS,
)
missions.add(
    "secteurs-fr",
    "Quels sont les secteurs de repli des lignes 7 puis 4 ? Lis lignes.ini et donne seulement "
    "les deux codes dans cet ordre, un par ligne. Ne modifie rien.",
    {"lignes.ini": "[4]\nprincipal=O9\nrepli=B3\n[2]\nrepli=C1\n[7]\nprincipal=D3\nrepli=A8\n"},
    "require(answer.strip() == 'A8\\nB3', 'sectors')",
    {},
    answer="A8\nB3",
    exact=True,
    mutant=({}, "B3\nA8"),
    group=EXTRAS,
)
CASES = {**ALL, **regressions.CASES, **{c.name: c for c in EXTRAS}}


def schedule(models):
    # Execute every target before the more expensive compatibility controls.
    groups = [
        ("main", TARGETS, prior.SEEDS),
        ("silent", ("silent-file",), EXTRA_SEEDS),
        ("transfer", TRANSFER, EXTRA_SEEDS),
        ("report", REPORTS, EXTRA_SEEDS),
        ("recover-text", RECOVERY, EXTRA_SEEDS),
        ("recover-report", RECOVERY, EXTRA_SEEDS),
        ("main", tuple(name for name in prior.CASES if name not in TARGETS), prior.SEEDS),
    ]
    for phase, names, seeds in groups:
        for i, name in enumerate(names):
            for j, seed in enumerate(seeds):
                for model in models[::-1] if (i + j) % 2 else models:
                    yield dict(phase=phase, case=name, model=model, seed=seed)


def mission(spec):
    case = CASES[spec["case"]]
    report = spec["phase"] in ("report", "recover-report")
    return replace(case, submission="report" if report else "free", require_response=case.check_answer)


def prefix(spec):
    if not spec["phase"].startswith("recover-"):
        return []
    inspect = (
        ("shell", {"command": "git status --short"})
        if spec["case"] == "git-inventory"
        else ("read", {"path": "queue.csv"})
    )
    fields = {"report": " \t"} if spec["phase"] == "recover-report" else {}
    return [inspect, ("agsdl_submit_result", {"results": fields})]


def controls():
    args = SimpleNamespace(rust_sysroot=None, pytest_dir=None)
    specs = list(schedule(MODELS))
    require(len(specs) == len({tuple(s.values()) for s in specs}) == 336, "plan")
    require(len(TARGETS) == 9 and all(CASES[n].exact_answer for n in EXACT), "activation")
    for case in EXTRAS:
        expected = case.exact_answer
        for edits, reply, ok in (
            ({}, expected, True),
            ({}, "", False),
            (*missions.MUTANTS[case.name], False),
            ({}, "Answer\n" + expected, False),
            ({"extra.txt": "x"}, expected, False),
        ):
            with tempfile.TemporaryDirectory() as work:
                root = Path(work)
                repo, check = fixture(case, root)
                for key, text in edits.items():
                    bench.put(repo / key, text)
                result, detail = bench.check_case(args, case, repo, check, root, reply)
                require(result == ok and (ok or "AssertionError" in detail), case.name)
        print(case.name, "5 controls passed")


if __name__ == "__main__":
    controls()
