"""Measure the Linux shell on fresh local fixtures or summarize a saved JSONL run."""

import argparse
from dataclasses import replace
from hashlib import file_digest
from itertools import product
import json
import os
from pathlib import Path
import platform
from statistics import median
import subprocess

from projection import (
    ALL,
    CHECK_FILE,
    bench,
    compare_git,
    fixture,
    shell,
    shell_results,
    simulate,
    timed_calls,
)

# Alternate A/B and B/A. W is a second run of A on a separate checkout.
ORDERS = ("ABW", "BAW", "WAB", "WBA")
COUNTERS = {
    "shell_us": ("copy", "git", "launch", "publication", "cleanup"),
    "checkout_us": ("listing", "matching", "reread", "files"),
}


def changing_checkout(binary):
    """Keep the same work while the host changes the index, HEAD, ignore rules and Git format."""
    base = ALL["git-layers"]
    # More distinct blobs than the historical extraction budget. Reusing SHA-1
    # IDs in the SHA-256 checkout would force a fallback to a synthetic view.
    padding = {f"group/{i}": f"{i}\n" for i in range(1025)}
    case = replace(base, files=base.files | padding, check=CHECK_FILE)
    command = "git show HEAD:job.ini; git show :job.ini; cat job.ini; git ls-files group | wc -l"
    profile = [
        [shell(command + "; echo capacity=73 > job.ini; git add -A && git commit -qm local")],
        [shell(command)],
        [shell("set -e; " + command)],
    ]
    indexes = []

    def observe(repo):
        def git(*args):
            subprocess.run(
                ["git", "-c", "user.name=Demo", "-c", "user.email=demo@example.invalid", *args],
                cwd=repo,
                env=bench.ENV | {"HOME": str(repo.parent)},
                check=True,
                timeout=15,
            )

        target = repo / "job.ini"
        index = repo / ".git/index"
        if indexes and indexes[-1] != index.read_bytes():
            raise RuntimeError("The private Git command changed the host index")
        if len(indexes) == 1:
            if target.read_bytes() != b"capacity=73\n":
                raise RuntimeError("Missing publication")
            git("commit", "-qm", "External commit")
            git("add", "job.ini")
            stamp = target.stat()
            target.write_bytes(b"capacity=92\n")
            os.utime(target, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
            (repo / ".ignore").write_text("group/\n")
        elif len(indexes) == 2:
            (repo / ".ignore").unlink()
            (repo / ".git").rename(repo.parent / "old-git")
            git("init", "-q", "--template=", "--object-format=sha256")
            git("add", "-A")
            git("commit", "-qm", "New format")
            target.write_bytes(b"capacity=71\n")
        indexes.append(index.read_bytes())

    svc = simulate(binary, case, fixture, profile, observe=observe)
    results = shell_results(svc, len(profile))
    expected = [(38, 56, 71, 1025), (56, 73, 92, 0), (92, 92, 71, 1025)]
    for result, (head, index, work, files) in zip(results, expected, strict=True):
        layers = f"capacity={head}\ncapacity={index}\ncapacity={work}\n{files}\n"
        if (
            not result.startswith("Exit status: 0\n")
            or "filtered checkout" not in result
            or layers not in result
        ):
            raise RuntimeError("Unexpected projection after an external change")
    return results


def controls(reference, candidate):
    if changing_checkout(reference) != changing_checkout(candidate):
        raise RuntimeError("Shell responses changed")
    for kind in ("absent", "missing-index"):
        timed_calls(candidate, "after", 1, kind)
    for variant in product(("sha1", "sha256"), (False, True), (False, True)):
        compare_git(candidate, *variant)
    print("Matching responses, two fallback cases and eight Git fixtures passed")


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


def load_run(path):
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
    return protocol, rows


def summarize(paths):
    protocol, rows = load_run(paths[0])
    for path in paths[1:]:
        other, extra = load_run(path)
        if any(other[k] != protocol[k] for k in ("sha256", "kernel", "arch", "cpus", "profile")):
            raise ValueError("Cannot pool different hosts or settings")
        rows.extend(extra)
    paired = "B" in protocol["sha256"]
    print(
        "files calls phase median_ms_A"
        + (" median_ms_B median_ms_W gain_B% gain_W% wins_B" if paired else "")
    )
    for files in sorted({r["files"] for r in rows}):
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
    parser.add_argument("--summary", type=Path, nargs="+", help="pool runs with the same hosts and settings")
    parser.add_argument("--controls", action="store_true", help="check both hosts without timing")
    args = parser.parse_args()
    if args.summary:
        summarize(args.summary)
    elif args.controls:
        if not args.candidate:
            parser.error("--controls requires both hosts")
        controls(args.reference.resolve(strict=True), args.candidate.resolve(strict=True))
    elif args.reference and args.rounds > 0 and min(args.sizes) > 0:
        run(args)
    else:
        parser.error("Provide a reference host and positive counts or --summary FILE")
