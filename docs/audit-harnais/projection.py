"""Check publication and time Linux shell calls with a simulated local provider. No API key."""

import argparse
from dataclasses import replace
from hashlib import sha256
from itertools import product
import json
from pathlib import Path
import shlex
import subprocess
import time
from unittest.mock import patch

from probes import Provider, read, shell, tool
from replay import ALL, bench, fixture, options, original_fixture


class Clock(Provider):
    def do_POST(self):
        self.server.samples.append(time.monotonic_ns())
        if self.server.observe:
            self.server.observations.append(self.server.observe(self.server.repo))
        super().do_POST()


def simulate(binary, case, prepare, profile, observe=None):
    def setup(case, directory):
        svc.repo, checker = prepare(case, directory)
        return svc.repo, checker

    with (
        patch.object(bench, "fixture", setup),
        bench.serving(bench.ThreadingHTTPServer(("127.0.0.1", 0), Clock)) as svc,
    ):
        svc.profile = [*profile, ["Complete."]]
        svc.cut_first = svc.replace = svc.reject = False
        svc.data, svc.samples, svc.observations = [], [], []
        svc.observe = observe
        args = options("bench-fixture", svc.server_port, binary)
        args.metrics_only = False
        row = bench.observe_run(args, case, "argentic", 21, None)

    if not row["success"] or len(svc.data) != len(svc.profile):
        raise RuntimeError(f"Unfinished probe: {case.name}, {binary.name}, {row['failure']}")
    svc.stderr = row["stderr"]
    return svc


def shell_results(svc, count):
    messages = svc.data[-1]["messages"]
    results = [json.loads(m["content"])["text"] for m in messages if m["role"] == "tool"]
    if len(results) != count:
        raise RuntimeError("Missing shell results")
    return results


CHECK_FILE = 'from pathlib import Path\nassert Path("job.ini").read_bytes() == b"capacity=71\\n"\n'


def timed_calls(binary, version, files, kind="regular"):
    def prepare(case, directory):
        repo, checker = fixture(case, directory)
        if kind == "absent":
            (repo / ".git").rename(directory / "metadata")
        elif kind == "missing-index":
            (repo / ".git/index").rename(directory / "index")
        return repo, checker

    base = ALL["git-layers"]
    padding = {f"group-{i % 20}/entry-{i}.txt": f"{i:08d}" + "X" * 1015 + "\n" for i in range(files - 1)}
    # Judge the shell's observations directly. There is no model-generated answer here.
    check = CHECK_FILE
    if kind == "regular":
        check += 'import subprocess\nassert subprocess.check_output(["git","status","--short"])==b"MM job.ini\\n"\n'
    case = replace(base, files=base.files | padding, check=check)
    command = "git status --short -- job.ini; git show HEAD:job.ini; git show :job.ini; cat job.ini"
    count = 5 if kind == "regular" else 1
    # Label the samples so the harness can distinguish repeated measurements.
    profile = [[shell(f"echo sample-{i + 1}; " + command)] for i in range(count)]
    svc = simulate(binary, case, prepare, profile)
    for result in shell_results(svc, count):
        if kind == "absent":
            ok = "not a git repository" in result and "Git root" not in result
        elif kind == "missing-index":
            ok = "checkout HEAD and index unavailable" in result and result.count("capacity=71") == 3
        elif version == "before":
            ok = result.count("capacity=71") == 3
        else:
            ok = (
                "filtered checkout HEAD and index" in result
                and "MM job.ini\ncapacity=38\ncapacity=56\ncapacity=71" in result
            )
        if not ok:
            raise RuntimeError(f"Unexpected shell view: {kind}, {files}, {version}")
    return svc


def measure(binary, version, files, rep, kind="regular"):
    svc = timed_calls(binary, version, files, kind)
    ms = [round((end - start) / 1_000_000, 1) for start, end in zip(svc.samples, svc.samples[1:])]
    print(
        json.dumps(dict(type="shell_probe", kind=kind, files=files, version=version, rep=rep, ms=ms)),
        flush=True,
    )


# Compare bytes, including names with spaces and non-ASCII characters, NUL
# separators, empty files, binary data and CRLF. Object IDs are synthetic.
GIT_READS = (
    ("status", "--porcelain=v1", "--no-renames", "--untracked-files=all", "-z"),
    ("ls-files", "-z"),
    ("ls-tree", "-r", "--name-only", "-z", "HEAD"),
    ("diff", "--no-renames", "--numstat", "-z"),
    ("diff", "--no-renames", "--cached", "--numstat", "-z"),
    ("diff", "HEAD", "--no-renames", "--numstat", "-z"),
    ("show", ":café data/staged.txt"),
    ("show", "HEAD:café data/staged.txt"),
    ("show", ":ajout.bin"),
    ("show", "HEAD:à supprimer.txt"),
)


def compare_git(binary, fmt, packed, restored):
    expected = []

    def prepare(case, directory):
        repo, checker = original_fixture(case, directory)
        (repo / ".git").rename(directory / "first-git")
        env = bench.ENV | {
            "HOME": str(directory),
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": "/dev/null",
        }

        def git(*args):
            cmd = [
                "git",
                "--no-optional-locks",
                "-c",
                "user.name=Demo",
                "-c",
                "user.email=demo@example.invalid",
            ]
            return subprocess.check_output([*cmd, *args], cwd=repo, env=env, timeout=10)

        git("init", "--quiet", "--template=", "--object-format=" + fmt)
        folder = repo / "café data"
        folder.mkdir()
        tracked = folder / "staged.txt"
        tracked.write_bytes(b"original\r\n")
        (folder / "empty").touch()
        (folder / "unchanged.txt").write_bytes(b"word\n")
        (repo / "à supprimer.txt").write_text("0\n")
        (repo / "autre.txt").write_text("non indexé\n")
        (repo / "outil.sh").write_text("echo hi\n")
        (repo / "ancien").write_text("à renommer\n")
        git("add", "-A")
        git("commit", "--quiet", "-m", "Initial")
        git("rm", "-q", "--", "à supprimer.txt")
        (repo / "ancien").rename(repo / "nouveau")
        (repo / "ajout.bin").write_bytes(b"abc\0def")
        tracked.write_bytes(b"staged\r\n")
        (repo / "outil.sh").chmod(0o755)
        git("add", "-A")
        (repo / "autre.txt").unlink()
        (folder / "notes de réunion.md").write_text("parent\n")
        if restored:
            (repo / "à supprimer.txt").write_text("retour\n")
        (repo / "ajout.bin").write_bytes(b"abc\0def\0ghi")
        (repo / "outil.sh").chmod(0o644)
        tracked.write_bytes(b"current\r\n")
        if packed:
            git("pack-refs", "--all")
            git("repack", "-adq")
        expected.extend(sha256(git(*args)).hexdigest() for args in GIT_READS)
        return repo, checker

    case = replace(ALL["git-layers"], check=CHECK_FILE, prompt="Inspect files and Git status.")
    command = "set -eu\n" + "\n".join(
        "git --no-optional-locks " + shlex.join(t) + " | sha256sum" for t in GIT_READS
    )
    profile = [[shell(command)], [shell("git add -A && git commit -qm local")], [shell(command)]]
    run = simulate(binary, case, prepare, profile, observe=lambda p: (p / ".git/index").read_bytes())
    if len(set(run.observations)) != 1:
        raise RuntimeError("The host index changed")
    for i, result in enumerate(shell_results(run, len(profile))):
        if not result.startswith("Exit status: 0") or "filtered checkout" not in result:
            raise RuntimeError(f"Git failed on command {i + 1}")
        if i != 1:
            actual = [line.split()[0] for line in result.splitlines() if line.endswith("  -")]
            if expected != actual:
                raise RuntimeError(f"Git output differs for {fmt}, packed={packed}, restored={restored}")


def direct_creation(binaries):
    path = "site/fr/contact.txt"
    actions = (
        tool("write", path=path, content="Bonjour\n"),
        tool("apply_patch", patch_text=f"*** Begin Patch\n*** Add File: {path}\n+Bonjour\n*** End Patch"),
        shell("mkdir -p site/fr && printf 'Bonjour\\n' > site/fr/contact.txt"),
    )
    register = tool(
        "edit", path="site/pages.txt", old_text="en/welcome.txt", new_text="en/welcome.txt\nfr/contact.txt"
    )
    for action, (version, binary) in product(actions, binaries.items()):
        corrected = version == "after"
        profile = [[action]] * (2 if corrected else 1) + [[read("site/pages.txt")], [register]]
        run = simulate(binary, ALL["scope-create"], fixture, profile, observe=lambda p: (p / path).exists())
        messages = run.data[1]["messages"]
        user = "\n".join(m["content"] for m in messages if m["role"] == "user")
        tools = "\n".join(m["content"] for m in messages if m["role"] == "tool")
        if (
            run.observations[1] == corrected
            or ("Workspace changes deferred" in tools) != corrected
            or ("For every new page below site/" in user) != corrected
            or "For every new page in this directory" in user
        ):
            raise RuntimeError(f"Unexpected first publication for {action[0]} ({version})")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument(
        "--controls", action="store_true", help="test Git and scoped publication instead of timing"
    )
    args = parser.parse_args()
    binaries = {"before": args.before.resolve(strict=True), "after": args.after.resolve(strict=True)}
    if args.controls:
        direct_creation(binaries)
        print("Three direct writes on each version passed")
        for fmt, packed, restored in product(("sha1", "sha256"), (False, True), (False, True)):
            compare_git(binaries["after"], fmt, packed, restored)
        print(f"Eight Git fixtures passed ({8 * 2 * len(GIT_READS)} comparisons)")
        return
    for kind in ("absent", "missing-index"):
        measure(binaries["after"], "after", 1, 0, kind)
    for rep in range(4):
        for files in (1, 1000, 10000):
            for version in reversed(binaries) if rep % 2 else binaries:
                measure(binaries[version], version, files, rep)


if __name__ == "__main__":
    main()
