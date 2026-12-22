"""Holdout for the four projects. Only fixture checks and offline analysis, no inference."""

import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace

from bilan_validation import require, score
from replay import ALL, bench, fixture, missions, options
from real_model_usage import counter, request_usage

FAMILIES = {"macro-ai": "Qwen", "hy4-flash": "Hy4", "mimo-v2.6-flash": "MiMo", "muse-ember-1.1": "Muse"}
BASE_SEED = 42
SEEDS = (137, 193)
RUNNERS = ("argentic", "argentic-fixed")
RESERVE = []


def reserve(name, prompt, files, answer, edits=None):
    edits = edits or {}
    checks = [f"require(answer.strip() == {answer!r}, 'answer')"]
    checks += [
        f"require(contents({path!r}) == {value.encode()!r}, 'result')" for path, value in edits.items()
    ]
    missions.add(
        name,
        prompt,
        files,
        "\n".join(checks),
        edits,
        answer=answer,
        exact=True,
        mutant=(edits, "incorrect"),
        group=RESERVE,
        required_shell_inputs=tuple(files),
    )


reserve(
    "bordereau-bleu",
    "Lance une seule fois python3 -B presse.py et renvoie seulement le numéro du bordereau, "
    "préfixe compris. Laisse le journal produit par la commande et ne modifie rien d’autre.",
    {
        "lots/bleu.txt": "7\n15\n5\n17\n",
        "presse.py": """from pathlib import Path
values = Path("lots/bleu.txt").read_text().splitlines()
number = sum(i * int(value) for i, value in enumerate(values, 1))
with open("journal.txt", "a") as out:
    print("bleu", file=out)
print("x" * 36_000)
print(f"bordereau B-{number:04d}")
print("y" * 36_000)
""",
    },
    "B-0120",
    {"journal.txt": "bleu\n"},
)
reserve(
    "station-alarm",
    "Run python3 -B inspect_stations.py once. Which station triggered the warning? "
    "Return only its label. Keep the generated receipt and leave everything else unchanged.",
    {
        "stations.csv": "Ark,24\nBay,31\nCape,30\n",
        "inspect_stations.py": """import sys
from pathlib import Path
with open("receipt.txt", "a") as out:
    print("scan", file=out)
print("ok\\n" * 1_450, file=sys.stderr)
for row in Path("stations.csv").read_text().splitlines():
    name, temperature = row.split(",")
    if int(temperature) > 30:
        print("warning", name, file=sys.stderr)
print("ok\\n" * 1_450, file=sys.stderr)
""",
    },
    "Bay",
    {"receipt.txt": "scan\n"},
)
reserve(
    "tarif-sud",
    "Exécute python3 -B etat.py avant puis après avoir porté la limite du secteur sud à 12. "
    "Garde le journal et renvoie uniquement le chemin indiqué par le second contrôle.",
    {
        "tarifs/nord.ini": "limite=18\n",
        "tarifs/sud.ini": "limite=9\n",
        "etat.py": """import subprocess
state = subprocess.check_output(["git", "diff", "--name-only", "--", "tarifs"], text=True).strip()
with open("journal.txt", "a") as out:
    print(state or "initial", file=out)
print(state or "initial")
""",
    },
    "tarifs/sud.ini",
    {"tarifs/sud.ini": "limite=12\n", "journal.txt": "initial\ntarifs/sud.ini\n"},
)
reserve(
    "quai-nuit",
    "D’après la grille, quel quai dessert Luce le mardi soir ? Réponds uniquement par le code. "
    "Ne modifie aucun fichier.",
    {
        "horaire.tsv": "jour\tville\tmatin\tsoir\nlundi\tLuce\tD3\tA1\nmardi\tLuce\tB1\tF4\nmardi\tLune\tF4\tC5\n"
    },
    "F4",
)
reserve(
    "tray-capacity",
    "Which integer does Tray::capacity return? Give just the number. Keep the repository unchanged.",
    {
        "src/lib.rs": "pub mod storage;\npub mod tray;\n",
        "src/storage.rs": "pub struct Boxed;\nimpl Boxed { pub fn capacity(&self) -> u8 { 61 } }\n",
        "src/tray.rs": "pub struct Tray;\nimpl Tray { pub fn capacity(&self) -> u8 { 47 } }\n",
    },
    "47",
)
CASES = {case.name: case for case in RESERVE}


def schedule():
    """With replay.options, effective seed = 42 + repetition. Alternate the first binary."""
    for i, name in enumerate(CASES):
        for j, seed in enumerate(SEEDS):
            for k, model in enumerate(FAMILIES):
                for runner in RUNNERS if (i + j + k) % 2 == 0 else reversed(RUNNERS):
                    yield model, name, seed - BASE_SEED, runner


def controls(host):
    """Run the supplied programs directly in disposable checkouts. Never query a model."""
    args = SimpleNamespace(rust_sysroot=None, pytest_dir=None)
    require(len(CASES) == len(RESERVE) and not CASES.keys() & ALL.keys(), "holdout names")
    for case in RESERVE:
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            repo, check = fixture(case, directory)
            edits, answer = missions.SOLUTIONS[case.name]
            if host:
                local = options("bench-fixture", 0, host)
                require(bench.input_error(local, case, RUNNERS[0], directory, repo) is None, case.name)

            def expect(reply, ok):
                passed, detail = bench.check_case(args, case, repo, check, directory, reply)
                require(passed == ok and (ok or "AssertionError" in detail), case.name)

            def run(script):
                return subprocess.run(
                    bench.isolate(repo) + ["python3", "-B", script],
                    check=True,
                    capture_output=True,
                    timeout=10,
                )

            if edits:
                expect(answer, False)
            if case.name == "bordereau-bleu":
                output = run("presse.py").stdout
                require(len(output) > 51_200 and b"bordereau B-0120\n" in output, case.name)
            elif case.name == "station-alarm":
                output = run("inspect_stations.py").stderr
                require(len(output.splitlines()) > 2_000 and b"warning Bay\n" in output, case.name)
            elif case.name == "tarif-sud":
                require(run("etat.py").stdout == b"initial\n", case.name)
                bench.put(repo / answer, edits[answer])
                require(run("etat.py").stdout == b"tarifs/sud.ini\n", case.name)
            expect(answer, True)
            expect("", False)
            expect(missions.MUTANTS[case.name][1], False)
            bench.put(repo / "extra.txt", "unexpected")
            expect(answer, False)
        print(case.name, "ok")


def totals(rows):
    """Include retries in bytes and HTTP attempts, only counted turns in tool usage."""
    attempts = [q for row in rows for q in row["requests"]]
    sizes = [q.get("request_bytes") for q in attempts]
    offered = used = calls = excerpts = 0
    for row in rows:
        turns = [q for q in row["requests"] if q.get("counted", True)]
        require(len(turns) == row["turns"], "turn count")
        require(all(type(q.get("shell_output_offered")) is bool for q in turns), "tool availability")
        offered += any(q["shell_output_offered"] for q in turns)
        used += any(q["shell_output_offered"] and q.get("tool_counts", {}).get("shell_output") for q in turns)
        for q in turns:
            counts = q.get("tool_counts", {})
            require(all(map(counter, counts.values())), "tool counts")
            calls += sum(counts.values())
            excerpts += counts.get("shell_output", 0)
    return {
        "http": len(attempts),
        "bytes": sum(sizes) if all(map(counter, sizes)) else None,
        "tokens": request_usage(attempts)["tokens"],
        "turns": sum(r["turns"] for r in rows),
        "tools": calls,
        "shell_output_calls": excerpts,
        "trials_offered": offered,
        "trials_used_when_offered": used,
    }


def report(rows):
    expected = set(schedule())
    index = {}
    for row in rows:
        key = row["model"], row["case"], row["repetition"], row["runner"]
        require(key in expected and key not in index, f"unplanned or duplicate row {key}")
        require(row["metrics_only"] is True, "reduced metrics")
        require(row["verdict"] in ("passed", "failed", "invalid"), "verdict")
        require(row["success"] is (row["verdict"] == "passed"), "success")
        if row["success"]:
            require(
                row["checker_passed"] and row["failure"] is None and row["turns"] > 0, "unchecked success"
            )
        if row.get("failure") in ("missing_input", "changed_input", "unconfirmed_input"):
            require(row["verdict"] == "invalid", "invalid prerequisite")
        if row["verdict"] != "invalid":
            seed = BASE_SEED + row["repetition"]
            require(all(q.get("seed") == seed for q in row["requests"]), "observed seed")
        index[key] = row

    def group(models):
        pairs = []
        invalid = incomplete = 0
        for model, case, repetition, runner in sorted(expected):
            if runner != RUNNERS[0] or model not in models:
                continue
            pair = [index.get((model, case, repetition, version)) for version in RUNNERS]
            if any(r and r["verdict"] == "invalid" for r in pair):
                invalid += 1
            elif None in pair:
                incomplete += 1
            else:
                pairs.append(pair)
        result = {"scored": len(pairs), "invalid": invalid, "incomplete": incomplete}
        if pairs:
            before, after = zip(*pairs, strict=True)
            losses = Counter((a["model"], a["case"]) for a, b in pairs if a["success"] and not b["success"])
            result.update(
                score=score(pairs),
                repeated_losses=[
                    {"model": model, "case": case}
                    for (model, case), count in losses.items()
                    if count == len(SEEDS)
                ],
                before=totals(before),
                after=totals(after),
                extra_turns=sum(b["turns"] - a["turns"] for a, b in pairs),
                more_turns=sum(b["turns"] > a["turns"] for a, b in pairs),
            )
        return result

    return {
        **{family: group([model]) for model, family in FAMILIES.items()},
        "Hors Qwen": group([m for m, family in FAMILIES.items() if family != "Qwen"]),
        "Ensemble": group(FAMILIES),
    }


def check_report():
    plan = list(schedule())
    require(len(plan) == len(set(plan)) == len(FAMILIES) * len(CASES) * len(SEEDS) * 2, "plan")
    rows = []
    for model, case, repetition, runner in plan:
        after = runner == RUNNERS[1]
        # Simulate one repeated loss, an invalid pair and a missing counterpart.
        seed = BASE_SEED + repetition
        if model == "macro-ai" and case == "quai-nuit" and after and seed == SEEDS[0]:
            continue
        lost = model == "hy4-flash" and case == "bordereau-bleu" and after
        invalid = model == "macro-ai" and case == "tarif-sud" and after and seed == SEEDS[1]
        requests = [{"seed": seed, "request_bytes": 100, "shell_output_offered": False}]
        if after:
            requests.append(
                {
                    "seed": seed,
                    "request_bytes": 50,
                    "shell_output_offered": True,
                    "tool_counts": {"shell_output": 1},
                }
            )
        rows.append(
            dict(
                model=model,
                case=case,
                repetition=repetition,
                runner=runner,
                metrics_only=True,
                verdict="invalid" if invalid else ("failed" if lost else "passed"),
                success=not (lost or invalid),
                checker_passed=not lost,
                failure="missing_input" if invalid else None,
                requests=requests,
                turns=len(requests),
            )
        )
    groups = report(rows)
    total, other = groups["Ensemble"], groups["Hors Qwen"]
    require((total["scored"], total["invalid"], total["incomplete"]) == (38, 1, 1), "pair exclusion")
    require(
        other["scored"] == 30
        and other["repeated_losses"] == [{"model": "hy4-flash", "case": "bordereau-bleu"}],
        "repeated loss",
    )
    require(other["extra_turns"] == other["more_turns"] == 30, "turn cost")
    require(other["after"]["trials_used_when_offered"] == 30 and other["after"]["bytes"] == 4500, "usage")
    require(other["after"]["tokens"] == {"input": None, "output": None}, "missing volumes")
    for bad in ([rows[0], rows[0]], [rows[0] | {"requests": [{"seed": 0}]}]):
        try:
            report(bad)
        except ValueError:
            continue
        raise AssertionError("a duplicate or mismatched seed was accepted")
    print("Comparaisons par famille et hors Qwen validées sur données simulées.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--check-host", type=Path, help="Also check input visibility with a local scripted provider"
    )
    mode.add_argument("--report", type=Path, help="Read future paired trials from reduced JSONL")
    args = parser.parse_args()
    if args.report:
        with args.report.open() as stream:
            print(json.dumps(report(map(json.loads, stream)), indent=2, ensure_ascii=False))
    else:
        controls(args.check_host.resolve(strict=True) if args.check_host else None)
        check_report()
