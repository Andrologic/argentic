"""Compare direct reads, searches and shell snapshots on a disposable repository, without inference."""

import argparse
import json
from pathlib import Path
import subprocess
from unittest.mock import patch

from bilan_validation import require
import probes as p
from sondes_regressions import run

SOURCE = "samples/rate.dat"
GENERATED = "samples/output-rate.dat"
PATHS = (
    "tests/data/rate.dat",
    ".example/rate.dat",
    ".venv/rate.dat",
    "app/target/rate.dat",
    SOURCE,
    GENERATED,
    "notes/rate.dat",
    "reports/rate.dat",
    "local/rate.dat",
)


def fixture_case(source, paths, rules=None):
    files = dict.fromkeys(paths, "37\n") | (rules or {})
    files["check.py"] = (
        "from pathlib import Path\n"
        f"assert Path({source!r}).read_bytes() == b'37\\n'\n"
        "Path('receipt.txt').write_text('checked')\n"
    )
    return p.Case(
        "shell-visibility",
        "Run the local check on the supplied data.",
        files,
        p.COMMON
        + f"require(all(contents(path) == b'37\\n' for path in {paths!r}), 'originals')\n"
        + "require(contents('receipt.txt') == b'checked', 'receipt')\n",
        required_shell_inputs=(source,),
    )


def verify(row, wire, source, available):
    pages = [json.loads(m["content"])["text"] for m in wire[-1]["messages"] if m["role"] == "tool"]
    check = pages.pop()
    require(check.startswith(f"Exit status: {0 if available else 1}\n"), "original data check")
    if not available:
        require("FileNotFoundError" in check and source in check, "missing original")
        require("AssertionError: receipt" in row["checker_output"], "only the receipt is missing")
    require(row["success"] is available and row["checker_passed"] is available, "receipt and original bytes")
    require(row["verdict"] == ("passed" if available else "invalid"), "P2 verdict")
    require(row["failure"] == (None if available else "missing_input"), "P2 reason")
    return pages


def observe(host, *, custom=False, git=True, narrow=False):
    fixture = p.new_fixture

    def prepare(case, base):
        repo, check = fixture(case, base)
        # A new ignore pattern can also match a file that was already committed.
        if not narrow:
            (repo / ".gitignore").write_text("samples/*.dat\n")
        (repo / ".git/info").mkdir(exist_ok=True)
        (repo / ".git/info/exclude").write_text("reports/\n")
        tracked = subprocess.check_output(
            ["git", "ls-files", "--", "*.dat"], cwd=repo, text=True, env=p.b.ENV, timeout=5
        )
        require(set(tracked.splitlines()) == set(PATHS) - {GENERATED}, "source tracked, output untracked")
        return repo, check

    # Compare identical paths without letting an exit status depend on the last missing file.
    inspect = "for f in " + " ".join(PATHS) + '; do if test -f "$f"; then echo "$f"; fi; done'
    sequence = [[p.read(name) for name in PATHS[i : i + 3]] for i in range(0, len(PATHS), 3)]
    sequence += [
        [p.tool("glob", pattern="**/*.dat"), p.tool("glob", pattern="**/*.dat", include_ignored=True)],
        [p.shell(inspect)],
        [p.shell("python3 -B check.py")],
        ["Done."],
    ]
    settings = {"maxTurns": 8, "maxOutputTokens": 4096, "shellGit": git}
    if custom:
        settings["shellExcludes"] = ["local/"]
    rules = {".gitignore": "samples/output-*.dat\n", ".ignore": "notes/\n"}
    with patch.object(p, "new_fixture", prepare):
        row, wire = run(
            host, sequence, case=fixture_case(SOURCE, PATHS, rules), config={"settings": settings}
        )
    pages = verify(row, wire, SOURCE, narrow)
    require(len(pages) == len(PATHS) + 3 and all(t.strip() == "1: 37" for t in pages[:-3]), "direct reads")
    search, expanded, listing = pages[-3:]
    require(set(expanded.splitlines()) == set(PATHS), "include_ignored")
    require(listing.startswith("Exit status: 0\n"), "shell listing")
    shell = set(listing.partition("\nstdout:\n")[2].partition("\nstderr:\n")[0].split())
    return set(search.splitlines()), shell


def additional_root(host):
    """Provide one original input from a separate, explicitly read-only test directory on Linux."""
    permissions = {"preset": "workspace", "directories": {"../test-data": "read"}}
    fixture, put = p.new_fixture, p.orig_put

    def prepare(case, base):
        repo, check = fixture(case, base)
        put(base / "test-data/rate.dat", "37\n")
        return repo, check

    def configure(path, text):
        if path.name == "policy.json":
            text = json.dumps(json.loads(text) | {"permissions": permissions})
        put(path, text)

    script = (
        "import os\nfrom pathlib import Path\n"
        "source = Path('/directories/1/rate.dat')\n"
        "assert os.statvfs(source).f_flag & os.ST_RDONLY\n"
        "assert source.read_bytes() == b'37\\n'\n"
        "Path('receipt.txt').write_text('checked')\n"
    )
    case = p.Case(
        "additional-input",
        "Check the supplied read-only data.",
        {"check.py": script},
        p.COMMON
        + "require(contents('receipt.txt') == b'checked' and not Path('rate.dat').exists(), 'receipt')\n",
    )
    actions = [[p.read("rate.dat", root=1)], [p.shell("python3 -B check.py")], ["Done."]]
    with patch.object(p, "new_fixture", prepare), patch.object(p, "orig_put", configure):
        row, wire = run(host, actions, case=case, setup={"permissions": permissions})
    read, shell = (json.loads(req["messages"][-1]["content"])["text"] for req in wire[1:])
    require(read.strip() == "1: 37" and shell.startswith("Exit status: 0\n"), "read-only input")
    require(row["success"], "receipt from separate input")
    print("read-only root · read and shell agree")


def controls(host):
    search = {"tests/data/rate.dat", "app/target/rate.dat", "local/rate.dat"}
    shell = {"tests/data/rate.dat", ".example/rate.dat"}
    for label, settings, expected in (
        ("defaults", {}, (search, shell | {"local/rate.dat"})),
        ("additional exclusion", {"custom": True}, (search, shell)),
        ("without Git view", {"custom": True, "git": False}, (search, shell)),
        ("narrow ignore rule", {"custom": True, "narrow": True}, (search | {SOURCE}, shell | {SOURCE})),
    ):
        actual = observe(host, **settings)
        require(actual == expected, label)
        print(label, "· glob", len(actual[0]), "· shell", sorted(actual[1]))
    # Each fresh repository contains exactly one original and no ignore files.
    for source, available in ((".venv/rate.dat", False), ("tests/data/rate.dat", True)):
        case = fixture_case(source, (source,))
        row, wire = run(host, [[p.read(source)], [p.shell("python3 -B check.py")], ["Done."]], case=case)
        (read,) = verify(row, wire, source, available)
        require(read.strip() == "1: 37", "single input")
        print(source, row["verdict"])
    additional_root(host)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", nargs="+", type=Path)
    for binary in parser.parse_args().host:
        print("SHA-256", p.b.digest_file(binary))
        controls(binary.resolve(strict=True))
