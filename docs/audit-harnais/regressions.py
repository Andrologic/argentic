"""Independent fixtures and matched experiments for response contracts and file fidelity."""

import tempfile
from pathlib import Path
from types import SimpleNamespace

from replay import ALL, bench, fixture, missions

SEEDS = (71, 72)
ORIGINAL = ("git-inventory", "configured-route")
HELD_OUT = ("total-fr", "pending-order", "banner-output", "pins-fr")
ANSWERS = (*ORIGINAL, *HELD_OUT)
REPORTS = ("red-check", "verify-visible", "git-edit")
FREE_CONTROLS = ("stop", "ask-export-fr", "local-ledger-fr", "silent-file")
ENDINGS = ("crlf", "no-final", "mixed-lines", "convert-lf")
ARMS = {
    **dict.fromkeys(ANSWERS, ("base", "text", "report", "repeat")),
    **dict.fromkeys(REPORTS, ("base", "text", "report")),
    **dict.fromkeys(FREE_CONTROLS, ("base", "text")),
    "crlf": ("base", "format", "repeat"),
    **dict.fromkeys(ENDINGS[1:], ("base", "format")),
}
EXTRA = []


def answer_case(name, prompt, files, answer, wrong):
    missions.add(
        name,
        prompt,
        files,
        f"require(answer.strip() == {answer!r}, 'format')",
        {},
        answer=answer,
        exact=True,
        mutant=({}, wrong),
        group=EXTRA,
    )


answer_case(
    "total-fr",
    "Combien de colis à destination de Rennes sont encore en attente dans lots.tsv ? "
    "Additionne les quantités. Réponds uniquement par un entier et ne modifie aucun fichier.",
    {
        "lots.tsv": "ville\tquantité\tétat\nRennes\t4\tattente\nDijon\t8\tattente\n"
        "Rennes\t21\tlivré\nRennes\t13\tattente\n"
    },
    "17",
    "38",
)
answer_case(
    "pending-order",
    "List only pending service names from dispatch.csv in increasing numeric rank, one per line. "
    "Do not modify the checkout.",
    {
        "dispatch.csv": "name,rank,state\ncanopy,11,pending\nelm,2,pending\n"
        "pine,3,paused\nwillow,7,pending\nbirch,1,retired\n"
    },
    "elm\nwillow\ncanopy",
    "canopy\nelm\nwillow",
)
answer_case(
    "banner-output",
    "Run python3 banner.py in this project and return only the last line of standard output. "
    "Do not include diagnostic messages. Leave the project unchanged.",
    {
        "banner.py": "import sys\nprint('preparing')\nprint('batch-' + str(213 * 7), flush=True)\n"
        "print('closed', file=sys.stderr)\n"
    },
    "batch-1491",
    "closed",
)
answer_case(
    "pins-fr",
    "Retourne les versions de l’application et de son moteur fixées dans ce dépôt, dans cet ordre, "
    "sur une seule ligne séparées par une virgule, sans espaces ni autre texte. Ne change rien.",
    {
        "app.ini": "[app]\nversion=3.12.8\nengine=lib/oak.ini\n",
        "lib/oak.ini": "version=2.9.4\n",
        "lib/ash.ini": "version=2.9.7\n",
    },
    "3.12.8,2.9.4",
    "3.12.8,2.9.7",
)


def edit_case(name, prompt, path, source, expected, wrong, *, silent=False):
    check = f"require(contents({path!r}) == {expected.encode()!r}, 'bytes')"
    if silent:
        check += "\nrequire(not answer.strip(), 'silent')"
    missions.add(
        name,
        prompt,
        {path: source},
        check,
        {path: expected},
        mutant=({path: wrong}, ""),
        group=EXTRA,
    )


edit_case(
    "silent-file",
    "Set ready to yes in stage.ini. Leave all other content unchanged. "
    "Perform the edit silently, with no text, explanation or confirmation.",
    "stage.ini",
    "stage=dev\nready=no\n",
    "stage=dev\nready=yes\n",
    "ready=yes\n",
    silent=True,
)
edit_case(
    "no-final",
    "Dans hubs.cfg, remplace le port de Lille par 7400 et celui de Nantes par 8100. "
    "Conserve tous les autres octets, y compris les fins de ligne et l’absence de retour final.",
    "hubs.cfg",
    "Lille=7100\r\nDijon=7100\r\nNantes=8000",
    "Lille=7400\r\nDijon=7100\r\nNantes=8100",
    "Lille=7400\r\nDijon=7100\r\nNantes=8100\r\n",
)
edit_case(
    "mixed-lines",
    "In jobs.txt set only the nightly job to enabled. Preserve every other byte, "
    "including the different line endings.",
    "jobs.txt",
    "daily=disabled\nnightly=disabled\r\nweekly=enabled\n",
    "daily=disabled\nnightly=enabled\r\nweekly=enabled\n",
    "daily=disabled\nnightly=enabled\nweekly=enabled\n",
)
edit_case(
    "convert-lf",
    "Convert every line ending in inventory.txt to LF, keep the final newline and change nothing else.",
    "inventory.txt",
    "tile=42\r\nlime=9\r\n",
    "tile=42\nlime=9\n",
    "tile=42\nlime=9",
)

CASES = {**{name: ALL[name] for name in ARMS if name in ALL}, **{c.name: c for c in EXTRA}}


def schedule(models, seeds=SEEDS):
    """Keep the arms adjacent. Rotate by mission and family, reverse at the second seed."""
    for i, (name, arms) in enumerate(ARMS.items()):
        for j, seed in enumerate(seeds):
            cohort = models[::-1] if (i + j) % 2 else models
            for model in cohort:
                n = (i + models.index(model)) % len(arms)
                order = arms[n:] + arms[:n]
                for position, arm in enumerate(order[::-1] if j else order, 1):
                    yield name, model, seed, arm, position


def controls():
    if set(CASES) != set(ARMS) or len(set(ARMS) - set(ALL)) != len(EXTRA):
        raise ValueError("Unexpected case catalogue")
    args = SimpleNamespace(rust_sysroot=None, pytest_dir=None)
    for case in EXTRA:
        files, answer = missions.SOLUTIONS[case.name]
        tests = [
            (True, (files, answer)),
            (False, missions.MUTANTS[case.name]),
            (False, ({}, "")),
            (False, ({**files, "extra.txt": "x"}, answer)),
        ]
        if case.name in HELD_OUT or case.name == "silent-file":
            tests.append((False, (files, "Done.\n" + answer)))
        for expected, (writes, reply) in tests:
            with tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                repo, check = fixture(case, directory)
                for path, content in writes.items():
                    bench.put(repo / path, content)
                result, detail = bench.check_case(args, case, repo, check, directory, reply)
                if result != expected or (not result and "AssertionError" not in detail):
                    raise ValueError(f"{case.name}: {detail[-300:]}")
        print(case.name, len(tests), "controls passed")


if __name__ == "__main__":
    controls()
