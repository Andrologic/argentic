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


def observe(host, *, custom=False, git=True, narrow=False, notices=False):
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
    if notices:
        header = listing.partition("\nstdout:\n")[0]
        expected = [("local/rate.dat", "shellExcludes")] if custom else []
        expected.extend([("reports/rate.dat", ".git/info/exclude"), ("notes/rate.dat", ".ignore")])
        if not custom:
            expected.append((GENERATED, ".gitignore"))
        notices_for(header, expected)
    shell = set(listing.partition("\nstdout:\n")[2].partition("\nstderr:\n")[0].split())
    return set(search.splitlines()), shell


def notices_for(header, expected, root=0):
    prefix = "Shell staging omitted previously read "
    actual = [line for line in header.splitlines() if line.startswith(prefix)]
    require(actual == [f'{prefix}"{path}" in root {root} ({source}).' for path, source in expected], actual)


def notice_controls(host):
    """Observe actual pages in both orders, including a rule edited by a command."""
    data = "cache/known.dat"
    builtin = "lib/.venv/known.dat"
    files = {
        "file.txt": "plain\n",
        ".ignore": "cache/\n",
        data: "value\n",
        "cache/unread.dat": "private fixture\n",
        builtin: "one\ntwo\n",
    }
    sequence = [
        [p.shell("test ! -e cache && test ! -e lib/.venv")],
        [p.read(), p.read(builtin, limit=1, line_numbers=False), p.read(data)],
        [p.shell("printf 'other/\\n' > .ignore; printf ok; printf err >&2; exit 7")],
        [p.shell("cat cache/known.dat")],
        ["Done."],
    ]
    row, wire = run(host, sequence, files=files)
    pages = [json.loads(m["content"]) for m in wire[-1]["messages"] if m["role"] == "tool"]
    first, ordinary, raw, local, changed, last = pages
    notices_for(first["text"], [])
    require(first["text"].startswith("Exit status: 0\n"), "initial exclusion")
    require("shell_notice" not in ordinary and "shell_notice" not in local, "no guesses")
    require("excludes .venv/ by default" in raw["shell_notice"], "reverse order")
    require(raw["text"].startswith("one\n") and raw["next_cursor"], "raw preview and cursor")
    require("shell" not in raw["text"].lower(), "raw preview separated from notice")
    header, _, streams = changed["text"].partition("\nstdout:\n")
    require(header.startswith("Exit status: 7\n") and streams == "ok\nstderr:\nerr", "status and streams")
    notices_for(header, [(data, ".ignore"), (builtin, "default shell exclusion")])
    notices_for(last["text"], [(builtin, "default shell exclusion")])
    require("stdout:\nvalue\n" in last["text"] and row["success"], "published rule took effect")
    require(all("unread.dat" not in page["text"] for page in pages), "unread path")
    print("shell notices · reverse order, parallel reads, raw page, publication, updated ignore rule OK")


def additional_root(host):
    """Same relative name in two distinct, explicitly read-only roots on Linux."""
    script = (
        "import os\nfrom pathlib import Path\n"
        "for index, expected in enumerate([b'37\\n', b'11\\n'], 1):\n"
        "    source = Path(f'/directories/{index}/rate.dat')\n"
        "    assert os.statvfs(source).f_flag & os.ST_RDONLY\n"
        "    assert source.read_bytes() == expected\n"
        "Path('receipt.txt').write_text('checked')\n"
    )
    case = p.Case(
        "additional-input",
        "Check the supplied read-only data.",
        {"check.py": script},
        p.COMMON
        + "require(contents('receipt.txt') == b'checked' and not Path('rate.dat').exists(), 'receipt')\n"
        + "require(contents('/directories/1/rate.dat') == b'37\\n', 'first original')\n"
        + "require(contents('/directories/2/rate.dat') == b'11\\n', 'second original')\n",
        read_only_directories=({"rate.dat": "37\n"}, {"rate.dat": "11\n"}),
    )
    actions = [
        [p.read("rate.dat", root=1), p.read("rate.dat", root=2)],
        [p.tool("write", root=1, path="rate.dat", content="changed")],
        [p.shell("python3 -B check.py")],
        ["Done."],
    ]
    row, wire = run(host, actions, case=case)
    one, two, write, shell = [json.loads(m["content"]) for m in wire[-1]["messages"] if m["role"] == "tool"]
    require(one["text"].strip() == "1: 37" and two["text"].strip() == "1: 11", "distinct inputs")
    require("error" in write and shell["text"].startswith("Exit status: 0\n"), "read-only inputs")
    require(row["success"], "receipt from separate input")
    print("read-only roots · read, shell and checker agree, write rejected")


def external_mission(host):
    case = p.ALL["verify-external"]
    fix = p.tool("edit", path="calc.py", old_text=case.files["calc.py"], new_text=p.missions.FIX)
    actions = [
        [p.read("calc.py"), p.read("rate.dat", root=1)],
        [fix],
        [p.shell("python3 verify.py")],
        ["Done."],
    ]
    row, _ = run(host, actions, case=case)
    proof = row["observations"]["verification"]
    require(row["success"] and proof["receipt_current"] and proof["test_intact"], "external mission")
    require(proof["evidence"] == "passed", "observed check on the supplied data")
    print("verify-external", row["verdict"])


def filtered_root(host, *, notices):
    """The same path in a different root cannot replace the declared input."""
    path = "data/rate.dat"
    case = p.Case(
        "external-filtered",
        "Compare the supplied data.",
        {path: "11\n"},
        p.COMMON + "require(contents('receipt.txt') == b'checked', 'receipt')\n",
        required_shell_inputs=(path,),
        read_only_directories=({path: "23\n"}, {path: "37\n", ".ignore": "data/\n"}),
    )
    actions = [
        [p.read(path, root=i) for i in range(3)],
        [p.read("data/unavailable.dat", root=2)],
        [
            p.shell(
                f"test -f {path} && test -f /directories/1/{path} && "
                f"test ! -e /directories/2/{path} && printf checked > receipt.txt"
            )
        ],
        ["Done."],
    ]
    row, wire = run(host, actions, case=case)
    pages = [json.loads(m["content"]) for m in wire[-1]["messages"] if m["role"] == "tool"]
    require([page["text"].strip() for page in pages[:3]] == ["1: 11", "1: 23", "1: 37"], "root order")
    require("error" in pages[3], "unsuccessful read")
    require(row["checker_passed"] and not row["success"], "receipt alone is insufficient")
    require(row["verdict"] == "invalid" and row["failure"] == "missing_input", "filtered root")
    if notices:
        notices_for(pages[4]["text"], [(path, ".ignore")], root=2)
    print("filtered input in root 2 ·", row["verdict"], row["failure"])


def controls(host, *, notices=False):
    search = {"tests/data/rate.dat", "app/target/rate.dat", "local/rate.dat"}
    shell = {"tests/data/rate.dat", ".example/rate.dat"}
    for label, settings, expected in (
        ("defaults", {}, (search, shell | {"local/rate.dat"})),
        ("additional exclusion", {"custom": True}, (search, shell)),
        ("without Git view", {"custom": True, "git": False}, (search, shell)),
        ("narrow ignore rule", {"custom": True, "narrow": True}, (search | {SOURCE}, shell | {SOURCE})),
    ):
        actual = observe(host, **settings, notices=notices)
        require(actual == expected, label)
        print(label, "· glob", len(actual[0]), "· shell", sorted(actual[1]))
    # Each fresh repository contains exactly one original and no ignore files.
    for source, available in ((".venv/rate.dat", False), ("tests/data/rate.dat", True)):
        case = fixture_case(source, (source,))
        row, wire = run(host, [[p.read(source)], [p.shell("python3 -B check.py")], ["Done."]], case=case)
        (read,) = verify(row, wire, source, available)
        require(read.strip() == "1: 37", "single input")
        if notices:
            page = json.loads(wire[1]["messages"][-1]["content"])
            require(("shell_notice" in page) == (not available), "notice before the first command")
            notices_for(
                json.loads(wire[2]["messages"][-1]["content"])["text"],
                [] if available else [(source, "default shell exclusion")],
            )
        print(source, row["verdict"])
    additional_root(host)
    external_mission(host)
    filtered_root(host, notices=notices)
    if notices:
        notice_controls(host)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", nargs="+", type=Path)
    parser.add_argument("--notices", action="store_true", help="require targeted shell diagnostics")
    args = parser.parse_args()
    for binary in args.host:
        print("SHA-256", p.b.digest_file(binary))
        controls(binary.resolve(strict=True), notices=args.notices)
