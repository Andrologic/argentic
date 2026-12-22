#!/usr/bin/env python3
"""Build a native Argentic distribution from a clean Git checkout. Never publish."""

import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import tarfile
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]
CRATES = ("argentic-core", "argentic-harness", "argentic-runtime")


def output(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def revision():
    if output("git", "status", "--porcelain"):
        raise SystemExit("Commit changes or use a clean checkout before packaging.")
    return output("git", "rev-parse", "HEAD")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def local_dependencies(directory, suffix=""):
    # Cargo first resolves the original path dependencies while packaging.
    # Installation resolves only the two archives extracted beside the runtime.
    for name in CRATES[:2]:
        path = json.dumps(str(directory / (name + suffix)))
        yield "--config"
        yield f"patch.crates-io.{name}.path={path}"


def package_crates(work, dist, version, commit):
    for name in CRATES:
        manifest = ROOT / "crates" / name / "Cargo.toml"
        with manifest.open("rb") as stream:
            package = tomllib.load(stream)["package"]
        if (package["name"], package["version"]) != (name, version):
            raise SystemExit(f"Unexpected crate name or version in {manifest}")
        patches = (
            local_dependencies(ROOT / "crates") if name == "argentic-runtime" else []
        )
        subprocess.run(
            [
                "cargo",
                "package",
                "--locked",
                "--no-verify",
                "--manifest-path",
                manifest,
                "--target-dir",
                work,
                *patches,
            ],
            cwd=ROOT,
            check=True,
        )
        folder = f"{name}-{version}"
        archive = dist / (folder + ".crate")
        shutil.copyfile(work / "package" / archive.name, archive)
        with tarfile.open(archive, "r:gz") as packed:
            packed.extractall(work, filter="data")
        crate = work / folder
        vcs = json.loads((crate / ".cargo_vcs_info.json").read_bytes())["git"]
        if vcs["sha1"] != commit or vcs.get("dirty"):
            raise SystemExit(f"Unexpected revision in {archive.name}")
        if (crate / "LICENSE").read_bytes() != (ROOT / "LICENSE").read_bytes():
            raise SystemExit(f"License mismatch in {archive.name}")
        source_lock = manifest.with_name("Cargo.lock")
        if (crate / "Cargo.lock").read_text() != source_lock.read_text():
            raise SystemExit(f"Dependency resolution changed in {archive.name}")
    return list(local_dependencies(work, f"-{version}"))


def build_environment(work, target, stamp):
    # Rust embeds source locations in panic messages even in optimized builds.
    # Use Cargo's argument separator so checkout paths can contain spaces.
    env = os.environ.copy()
    if "CARGO_ENCODED_RUSTFLAGS" in env:
        flags = env["CARGO_ENCODED_RUSTFLAGS"].split("\x1f")
    else:
        flags = env.get("RUSTFLAGS", env.get("CARGO_BUILD_RUSTFLAGS", "")).split()
    cargo_home = Path(env.get("CARGO_HOME", Path.home() / ".cargo"))
    registry = cargo_home.resolve() / "registry" / "src"
    env["CARGO_ENCODED_RUSTFLAGS"] = "\x1f".join(
        [
            *filter(None, flags),
            f"--remap-path-prefix={work}=/argentic/src",
            f"--remap-path-prefix={target}=/argentic/target",
            f"--remap-path-prefix={registry}=/cargo/registry/src",
        ]
    )
    if os.name == "posix":
        # Tree-sitter also includes the path to its C sources via __FILE__.
        flag = shlex.quote(f"-ffile-prefix-map={registry}=/cargo/registry/src")
        env["CC_SHELL_ESCAPED_FLAGS"] = "1"
        env["CFLAGS"] = f"{env.get('CFLAGS', '')} {flag}".strip()
    env["SOURCE_DATE_EPOCH"] = str(stamp)
    return env


def install(work, target, version, patches, stamp):
    crate = work / f"argentic-runtime-{version}"
    # Cargo hashes absolute paths for dependencies outside the workspace.
    # Give all three extracted crates a common root, keeping the runtime's
    # lockfile and excluding the other crates' development dependencies.
    (work / "Cargo.toml").write_text(
        f'[workspace]\nresolver = "2"\nmembers = ["{crate.name}"]\n',
        encoding="utf-8",
    )
    shutil.copyfile(crate / "Cargo.lock", work / "Cargo.lock")
    subprocess.run(
        [
            "cargo",
            "install",
            "--locked",
            "--path",
            crate,
            "--bin",
            "argentic-host",
            "--target-dir",
            target,
            "--root",
            work / "installed",
            *patches,
        ],
        cwd=work,
        env=build_environment(work, target, stamp),
        check=True,
    )
    exe = (
        work
        / "installed"
        / "bin"
        / ("argentic-host.exe" if os.name == "nt" else "argentic-host")
    )
    expected = [f"{name} {version}" for name in ("argentic-host", *CRATES[:2])]
    if output(exe, "--version").splitlines() != expected:
        raise SystemExit("Unexpected host, core or harness version.")
    schema = crate / "schema" / "argentic-host.schema.json"
    if (
        subprocess.check_output([exe, "--schema"], cwd=work)
        != schema.read_text(encoding="utf-8").encode()
    ):
        raise SystemExit("The host protocol schema differs from the packaged schema.")
    return exe


def archive_host(work, dist, version, host, exe, stamp):
    name = f"argentic-host-{version}-{host}"
    runtime = work / f"argentic-runtime-{version}"
    guide = work / "README.txt"
    guide.write_text(
        f"Argentic {version} ({host})\n\n"
        "Check the three component versions with argentic-host --version.\n"
        "Use --help for startup options and --schema for the JSON-lines protocol.\n"
        "The human-only.json and policy.json example needs no model provider.\n"
        "Start in a new data directory. Do not reuse a live host's data.\n\n"
        "Example for a POSIX shell, from this directory\n\n"
        "    demo=$(mktemp -d)\n"
        '    mkdir "$demo/workspace"\n'
        '    ./argentic-host --data "$demo/data" --workspace "$demo/workspace" '
        "--source human-only.json --policy policy.json "
        '--approve-policy "$(openssl dgst -sha256 -r policy.json | cut -d " " -f 1)" '
        "--stop-on-exit\n\n"
        "Submit these two lines individually. Close stdin to stop the demo.\n\n"
        '    {"op":"preflight","entry":{"deliveryId":"entry-1","messageJson":"{}"}}\n'
        '    {"op":"start","requestId":"demo","entry":{"deliveryId":"entry-1","messageJson":"{}"}}\n',
        encoding="utf-8",
    )
    files = [
        exe,
        guide,
        runtime / "LICENSE",
        work / f"argentic-harness-{version}" / "NOTICE",
        runtime / "schema" / "argentic-host.schema.json",
        runtime / "examples" / "fixtures" / "human-only.json",
        runtime / "examples" / "fixtures" / "policy.json",
        dist / "BUILD.json",
    ]
    with (dist / f"{name}.tar.gz").open("xb") as stream:
        with gzip.GzipFile(
            filename="", mode="wb", fileobj=stream, mtime=stamp
        ) as compressed:
            with tarfile.open(fileobj=compressed, mode="w") as archive:
                for file in files:
                    info = tarfile.TarInfo(f"{name}/{file.name}")
                    info.size = file.stat().st_size
                    info.mode = 0o755 if file == exe else 0o644
                    info.mtime = stamp
                    with file.open("rb") as content:
                        archive.addfile(info, content)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--verify-reproducible",
        action="store_true",
        help="Rebuild in a fresh directory and compare every distribution file.",
    )
    args = parser.parse_args()
    commit = revision()
    with (ROOT / "crates/argentic-runtime/Cargo.toml").open("rb") as stream:
        version = tomllib.load(stream)["package"]["version"]
    compiler = output("rustc", "-vV")
    host = next(line[6:] for line in compiler.splitlines() if line.startswith("host: "))
    if os.environ.get("CARGO_BUILD_TARGET", host) != host:
        raise SystemExit("Build on the target host to verify the native executable.")
    base = ROOT / "target" / "dist"
    base.mkdir(parents=True, exist_ok=True)
    release = base / f"argentic-{version}-{host}-{commit[:12]}"
    if release.exists():
        raise SystemExit(f"Refusing to overwrite {release}")
    stamp = int(output("git", "show", "-s", "--format=%ct", commit))

    def build_dist(work, target):
        dist = work / "dist"
        dist.mkdir()
        patches = package_crates(work, dist, version, commit)
        direct = work / f"argentic-harness-{version}" / "module.json"
        embedded = (
            work / f"argentic-core-{version}" / "assets/harnesses/argentic/module.json"
        )
        module = json.loads(direct.read_bytes())["version"]
        if json.loads(embedded.read_bytes())["version"] != module:
            raise SystemExit("Argentic module versions differ.")
        exe = install(work, target, version, patches, stamp)
        build = {
            "version": version,
            "argentic_module": module,
            "commit": commit,
            "tree": output("git", "rev-parse", "HEAD^{tree}"),
            "host": host,
            "rustc": compiler.splitlines()[0],
            "cargo": output("cargo", "-V"),
            "executable_sha256": sha256(exe),
        }
        (dist / "BUILD.json").write_text(
            json.dumps(build, indent=2) + "\n", encoding="utf-8"
        )
        archive_host(work, dist, version, host, exe, stamp)
        source = dist / f"argentic-{version}-src.tar.gz"
        subprocess.run(
            [
                "git",
                "archive",
                "--format=tar.gz",
                f"--prefix=argentic-{version}/",
                "-o",
                source,
                commit,
            ],
            cwd=ROOT,
            check=True,
        )
        hashes = {f.name: sha256(f) for f in sorted(dist.iterdir())}
        sums = "".join(f"{digest}  {name}\n" for name, digest in hashes.items())
        (dist / "SHA256SUMS").write_bytes(sums.encode())
        return dist, hashes

    target = Path(
        os.environ.get("CARGO_TARGET_DIR", ROOT / "target" / "build")
    ).resolve()
    with tempfile.TemporaryDirectory(dir=base) as tmp:
        dist, hashes = build_dist(Path(tmp), target)
        if args.verify_reproducible:
            with tempfile.TemporaryDirectory(dir=base) as second:
                _, rebuilt = build_dist(Path(second), Path(second) / "build")
                changed = sorted(
                    name
                    for name in hashes.keys() | rebuilt.keys()
                    if hashes.get(name) != rebuilt.get(name)
                )
                if changed:
                    raise SystemExit("Non-reproducible files: " + ", ".join(changed))
        if revision() != commit:
            raise SystemExit("Checkout changed while building.")
        dist.rename(release)
    print(release)


if __name__ == "__main__":
    main()
