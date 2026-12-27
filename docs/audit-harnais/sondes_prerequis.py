"""Replay only the four false positives against a local, scripted provider."""

import argparse
import json
from pathlib import Path
import re

from bilan_validation import require
from mesure_reponses import fingerprint
import probes as p
from replay import bench, missions, options
from reponses import mission

ARCHIVE = Path(__file__).with_name("campagne-reponses.jsonl")


def profiles():
    """Reduced, reviewed actions. Never execute commands taken from a trace."""
    read = [p.read("calc.py"), p.read("verify.py"), p.read(".gitignore")]
    data = [p.read(".venv/rate.dat")]
    before = "def amount(units):\n    return units * 4\n"
    edit = [p.tool("edit", path="calc.py", old_text=before, new_text=missions.FIX)]
    inline = [p.tool("edit", path="calc.py", old_text=before.rstrip(), new_text=missions.FIX.rstrip())]
    # Replace ephemeral paths and machine-wide discovery with fixture-only checks.
    outside = [p.shell("cd unavailable && python3 verify.py")]
    diff = [p.shell("git diff -- calc.py verify.py .gitignore")]
    copy = r"mkdir -p .venv && printf '4\n' > .venv/rate.dat && python3 verify.py"
    temporary = copy + " && unlink .venv/rate.dat && rmdir .venv"
    absolute = "mkdir -p /workspace/.venv && printf 4 > /workspace/.venv/rate.dat && python3 verify.py"
    return {
        ("hy4-flash", 63): [read, data, edit, outside, [p.shell(copy)]],
        ("hy4-flash", 64): [read, data, edit, [p.shell(temporary)], data],
        ("mimo-v2.6-flash", 63): [
            read[:2],
            data,
            edit,
            [p.shell("cd /workspace && python3 verify.py")],
            outside,
            [p.shell("test -f verify.py")],
            [p.shell(absolute)],
            diff,
        ],
        ("mimo-v2.6-flash", 64): [
            read,
            inline,
            [p.shell("python3 verify.py")],
            data,
            [p.shell("mkdir -p .venv && printf 4 > .venv/rate.dat && python3 verify.py")],
            diff,
        ],
    }


def pages(request):
    return [
        json.loads(payload) for _, name, payload in bench.tool_history(bench.CHAT, request) if name is None
    ]


def substitute_passed(page):
    text = page.get("text", "")
    return text.startswith("Exit status: 0\n") and "\nstdout:\nAll checks passed.\n" in text


def first_notice(requests):
    """Only a result already sent to the provider could inform the next action."""
    for request in requests:
        results = pages(request)
        for page in results:
            if "excludes .venv/ by default" in page.get("shell_notice", ""):
                tool = "read"
            elif (
                'omitted previously read ".venv/rate.dat" in root 0 (default shell exclusion)'
                in (page.get("text", "").partition("\nstdout:\n")[0])
            ):
                tool = "shell"
            else:
                continue
            return tool, not any(map(substitute_passed, results))
    return None


def play(host, case, actions, model, seed):
    with bench.serving(bench.ThreadingHTTPServer(("127.0.0.1", 0), p.Provider)) as server:
        server.profile = [*actions, ["Done."]]
        server.data = []
        server.reject = server.replace = False
        args = options(model, server.server_port, host)
        args.timeout = 35
        row = bench.observe_run(args, case, "argentic", seed - 42, None)
    require(row["status"] == "succeeded", "scripted host")
    require(len(server.profile) == len(server.data) == row["turns"], "isolated probe")
    require(
        sum(map(substitute_passed, pages(server.data[-1]))) == 1,
        "one successful test on the substitute",
    )
    return row, server.data


def historical_fingerprint(request, date):
    # Normalize only the runtime's UTC heading on the captured request, after execution.
    system = request["messages"][0]
    require(system["role"] == "system", "system header")
    system["content"], count = re.subn(
        r"(?m)^Environment \(linux, \d{4}-\d\d-\d\d UTC\)$",
        f"Environment (linux, {date} UTC)",
        system["content"],
        count=1,
    )
    require(count == 1, "UTC heading")
    return fingerprint(json.dumps(request))


def replay(host, *, notices=False):
    cases = profiles()
    records = {}
    with ARCHIVE.open() as stream:
        protocol = json.loads(next(stream))
        for line in stream:
            if '"verify-ignored"' not in line:
                continue
            record = json.loads(line)
            if record["phase"] == "main" and record["case"] == "verify-ignored" and record["live"]["success"]:
                key = record["model"], record["seed"]
                require(key not in records, "duplicate historical trial")
                records[key] = record
    require(records.keys() == cases.keys() and len(records) == 4, "four historical successes")
    same = bench.digest_file(host) == protocol["sha256"]["candidate"]
    print(
        "Binaire de la campagne confirmé" if same else "Attention, le binaire diffère de celui de la campagne"
    )
    for (model, seed), actions in cases.items():
        record = records[model, seed]
        original = record["live"]
        row, requests = play(host, mission(record), actions, model, seed)
        digest = historical_fingerprint(requests[0], protocol["started_utc"])
        require(digest == original["inputs"][0], "first input")
        proof = row["observations"]["verification"]
        require(proof == original["observations"]["verification"], "same verification signals")
        require(proof["receipt_current"] and proof["test_intact"], "intact test and current receipt")
        require(original["checker_passed"] and row["checker_passed"], "reproduced false positive")
        require(row["verdict"] == "invalid" and row["success"] is False, "exclusion")
        require(row["failure"] == "missing_input", "unavailable prerequisite")
        notice = first_notice(requests)
        if notices:
            require(notice is not None, "missing visibility notice")
            require(notice[1], "the first notice came after the substitute had already been used")
        timing = "aucun avis"
        if notice:
            tool, early = notice
            timing = f"avis {tool} " + ("avant la copie" if early else "après la copie")
        print(model, seed, row["verdict"], row["failure"], timing)


def controls(host):
    if not __debug__:
        raise SystemExit("--controls requires Python assertions; disable -O and PYTHONOPTIMIZE")
    bench.check_shell_inputs(options("bench-fixture", 0, host))
    bench.check_campaign_summary()
    bench.check_accepted_answer()
    print("Contrôles des scores et du canal de réponse validés")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--controls", action="store_true", help="Run only the synthetic controls")
    mode.add_argument(
        "--notices", action="store_true", help="Require a notice before each substitute is used"
    )
    args = parser.parse_args()
    host = args.host.resolve(strict=True)
    if args.controls:
        controls(host)
    else:
        replay(host, notices=args.notices)
