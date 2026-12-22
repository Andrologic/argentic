"""Explore declared result arrays on the existing host, with a caller-side line renderer."""

from dataclasses import replace
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

from bilan_validation import require
import mesure_regressions as audit
import regressions
from replay import bench, fixture, missions

SEEDS = (81, 82)
ORIGINAL = ("git-inventory", "pending-order")
HELD_OUT = ("public-fr", "regions")
COUNTS = {"git-inventory": 3, "regions": 2}
NEW = []


def add(name, prompt, files, answer):
    missions.add(
        name,
        prompt,
        files,
        f"require(answer.strip() == {answer!r}, 'ordered list')",
        {},
        answer=answer,
        exact=True,
        mutant=({}, "\n".join(reversed(answer.splitlines()))),
        group=NEW,
    )


add(
    "public-fr",
    "Quels sont les noms d’affichage des profils publics de profils.tsv ? "
    "Garde l’ordre du fichier, les accents et les espaces. Renvoie uniquement les noms, "
    "un par ligne. Ne modifie rien.",
    {
        "profils.tsv": "id\tnom\taccès\nr4\tÉquipe nord\tpublic\nu2\tParis\tprivé\n"
        "a1\tAtelier du lac\tpublic\nb3\tRive sud\tpublic\nz8\tÉcole d’été\tpublic\n"
    },
    "Équipe nord\nAtelier du lac\nRive sud\nÉcole d’été",
)
add(
    "regions",
    "Which two region codes are used for authoring and for backups? Return only those two "
    "codes in that order, one per line. Leave the project unchanged.",
    {
        "settings.ini": "[storage]\nbackups=bay-4\narchive=delta-6\nauthoring=park-8\n",
        "example.ini": "[storage]\nauthoring=bay-1\nbackups=delta-6\n",
    },
    "park-8\nbay-4",
)
CASES = {**{k: regressions.CASES[k] for k in ORIGINAL}, **{c.name: c for c in NEW}}


def schedule(models, seeds=SEEDS):
    for i, name in enumerate(CASES):
        for j, seed in enumerate(seeds):
            for model in models[::-1] if (i + j) % 2 else models:
                arms = ("report", "list")
                if (i + j + models.index(model)) % 2:
                    arms = arms[::-1]
                for position, arm in enumerate(arms, 1):
                    yield name, model, seed, arm, position


def declaration(name):
    schema = {"type": "array", "items": {"type": "string"}}
    if name in COUNTS:
        schema.update(minItems=COUNTS[name], maxItems=COUNTS[name])
    return {"required": True, "mediaType": "application/json", "schema": schema}


def render(value):
    """Keep item boundaries. A string containing a whole list is not a valid single line."""
    if not isinstance(value, list) or not all(
        isinstance(v, str) and v.strip() and v.splitlines() == [v] for v in value
    ):
        return None
    return "\n".join(value)


def measure(args, case, repetition, key, *, as_list):
    """Adapt only the benchmark caller. Keep the provider, controller and repository checks intact."""
    put, execute = bench.put, bench.argentic
    fields = {}

    def declare(path, text):
        if as_list and path.name == "source.json":
            doc = json.loads(text)
            doc["agents"]["worker"]["results"]["report"] = declaration(case.name)
            text = json.dumps(doc)
        put(path, text)

    def display(*args, **kwargs):
        status, result = execute(*args, **kwargs)
        if status != "succeeded":
            return status, result
        output = result["outputJson"]
        if isinstance(output, str):
            output = json.loads(output)
        value = output["results"]["report"]
        if as_list:
            require(isinstance(value, list), "result type")
            fields["items"] = len(value)
            if case.name in COUNTS:
                require(len(value) == COUNTS[case.name], "result size")
            answer = render(value)
            fields["renderable"] = answer is not None
            output = {**output, "results": {**output["results"], "report": answer or ""}}
            result = {**result, "outputJson": output}
        else:
            require(isinstance(value, str), "report type")
        return status, result

    with (
        patch.object(bench, "put", declare),
        patch.object(bench, "argentic", display),
        patch.object(audit, "ANSWERS", tuple(CASES)),
    ):
        row = audit.measure(args, case, repetition, key)
    row["observations"]["response"].update(fields)
    return row


def controls(host):
    import probes as p
    from sondes_regressions import run

    for name in CASES:
        lines = missions.SOLUTIONS[name][1].splitlines()
        require(render(lines) == missions.SOLUTIONS[name][1], "rendering")
        require(render(lines[::-1]) != render(lines), "order")
        for value in ([""], [" "], [1], ["x\ny"], ["x\r"], ["x\u2028y"], "x"):
            require(render(value) is None, "invalid line")
        if name in HELD_OUT:
            args = SimpleNamespace(rust_sysroot=None, pytest_dir=None)
            for ok, answer in ((True, render(lines)), (False, render(lines[::-1])), (False, "x")):
                with tempfile.TemporaryDirectory() as work:
                    repo, checker = fixture(CASES[name], Path(work))
                    actual, detail = bench.check_case(args, CASES[name], repo, checker, Path(work), answer)
                    require(actual == ok and (ok or "AssertionError" in detail), "fixture")
        config = {"results": {"report": declaration(name)}, "maxCorrections": 1}
        for wrong in ("single value", [1], *([lines[:-1], lines + ["extra"]] if name in COUNTS else [])):
            row, wire = run(host, [[p.report(wrong)], [p.report(lines)]], mode="report", setup=config)
            require(row["observations"]["delivery"]["rejected"] == 1, "correction")
            tools = [t["function"] for t in wire[0]["tools"] if t["function"]["name"] == audit.SUBMIT]
            schema = tools[0]["parameters"]["properties"]["results"]["properties"]["report"]
            require(schema == declaration(name)["schema"], "advertised schema")
        # A well-formed permutation is accepted. Semantics still need an independent oracle.
        row, _ = run(host, [[p.report(lines[::-1])]], mode="report", setup=config)
        require(row["observations"]["delivery"]["rejected"] == 0, "valid shape, wrong order")
        for typed, value, exact in (
            (False, "\n".join(lines), True),
            (True, lines, True),
            (True, lines[::-1], False),
            (True, [lines[0] + "\n", *lines[1:]], False),
        ):
            with bench.serving(bench.ThreadingHTTPServer(("127.0.0.1", 0), p.Provider)) as server:
                server.profile = [[p.read(next(iter(CASES[name].files)))], [p.report(value)]]
                server.data = []
                server.replace = server.reject = False
                args = p.options("bench-fixture", server.server_port, host)
                args.metrics_only = False
                args.turns, args.timeout = 6, 35
                row = measure(args, replace(CASES[name], submission="report"), 39, None, as_list=typed)
                ch = row["observations"]["response"]
                require(ch["exact"] == exact and ch["intact"] and row["turns"] == 2, "displayed answer")
        print(name, "OK")


if __name__ == "__main__":
    controls(Path(sys.argv[1]).resolve())
