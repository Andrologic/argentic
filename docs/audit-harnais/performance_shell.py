"""Measure the Linux shell on fresh local fixtures or summarize a saved JSONL run."""

import argparse
from hashlib import file_digest
import json
import os
from pathlib import Path
import platform
from statistics import median

from projection import shell_results, timed_calls

# Alternate A/B and B/A. W is a second run of A on a separate checkout.
ORDERS = ("ABW", "BAW", "WAB", "WBA")
COUNTERS = {
    "shell_us": ("copy", "git", "launch", "publication", "cleanup"),
    "checkout_us": ("listing", "matching", "reread", "files"),
}


def sample(binary, files, profile):
    svc = timed_calls(binary, "after", files)
    for i, result in enumerate(shell_results(svc, 5), 1):
        if not result.startswith("Exit status: 0\n") or f"sample-{i}\n" not in result:
            raise RuntimeError(f"Shell command {i} failed")
    times = {"total": [round((b - a) / 1000) for a, b in zip(svc.samples, svc.samples[1:])]}
    for prefix, names in COUNTERS.items():
        rows = [line.split()[1:] for line in svc.stderr.splitlines() if line.startswith(prefix + " ")]
        if prefix == "checkout_us" and profile == "shell":
            continue
        if len(rows) != (5 if profile else 0):
            raise RuntimeError(f"Unexpected {prefix} records. Check the binary and --profile.")
        for row in rows:
            for field, value in zip(names, row, strict=True):
                if field == "files":
                    if int(value) != files:
                        raise RuntimeError("Unexpected number of files read")
                else:
                    times.setdefault(field, []).append(int(value))
    return times


def run(args):
    binaries = {"A": args.reference.resolve(strict=True)}
    if args.candidate:
        binaries["B"] = args.candidate.resolve(strict=True)
    hashes = {}
    for version, binary in binaries.items():
        with binary.open("rb") as stream:
            hashes[version] = file_digest(stream, "sha256").hexdigest()
    protocol = dict(
        sha256=hashes,
        kernel=platform.release(),
        arch=platform.machine(),
        cpus=sorted(os.sched_getaffinity(0)),
        profile=args.profile,
        sizes=args.sizes,
        rounds=args.rounds,
    )
    print(json.dumps(protocol), flush=True)
    for block in range(args.rounds):
        order = ORDERS[block % len(ORDERS)] if args.candidate else "A"
        for files in args.sizes:
            for slot in order:
                row = dict(block=block, files=files, slot=slot, load1=os.getloadavg()[0])
                binary = binaries["A" if slot == "W" else slot]
                row["us"] = sample(binary, files, args.profile)
                print(json.dumps(row), flush=True)


def summarize(path):
    with path.open() as stream:
        protocol = json.loads(next(stream))
        rows = [json.loads(line) for line in stream]
    paired = "B" in protocol["sha256"]
    expected = [
        (block, files, slot)
        for block in range(protocol["rounds"])
        for files in protocol["sizes"]
        for slot in (ORDERS[block % len(ORDERS)] if paired else "A")
    ]
    if expected != [(r["block"], r["files"], r["slot"]) for r in rows]:
        raise ValueError("Missing or out-of-order samples")
    print(
        "files calls phase median_ms_A"
        + (" median_ms_B median_ms_W gain_B% gain_W% wins_B" if paired else "")
    )
    for files in protocol["sizes"]:
        for label, calls in (("first", slice(0, 1)), ("next", slice(1, 5))):
            for phase in rows[0]["us"]:
                grouped = {}
                for row in rows:
                    if row["files"] == files:
                        times = row["us"][phase]
                        if len(times) != 5 or min(times) < 0:
                            raise ValueError("Invalid timing")
                        grouped.setdefault(row["slot"], []).append(times[calls])
                ms = {k: median(t for repo in v for t in repo) / 1000 for k, v in grouped.items()}
                out = f"{files} {label} {phase} {ms['A']:.3f}"
                if paired:
                    wins = sum(median(b) < median(a) for a, b in zip(grouped["A"], grouped["B"], strict=True))
                    gains = [f"{100 * (1 - ms[k] / ms['A']):.2f}" if ms["A"] else "-" for k in "BW"]
                    out += f" {ms['B']:.3f} {ms['W']:.3f} {gains[0]} {gains[1]} {wins}"
                print(out)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", nargs="?", type=Path)
    parser.add_argument("candidate", nargs="?", type=Path)
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--sizes", type=int, nargs="+", default=[1, 1000, 10000])
    parser.add_argument(
        "--profile",
        choices=["shell", "checkout"],
        help="require temps-shell.patch, with relecture-shell.patch for checkout",
    )
    parser.add_argument("--summary", type=Path)
    args = parser.parse_args()
    if args.summary:
        summarize(args.summary)
    elif args.reference and args.rounds > 0 and min(args.sizes) > 0:
        run(args)
    else:
        parser.error("Provide a reference host and positive counts or --summary FILE")
