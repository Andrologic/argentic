#!/usr/bin/env python3
"""Compare Argentic and Codex against one loaded local model. Emit JSONL."""

import argparse
from contextlib import contextmanager, closing
from hashlib import file_digest, sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import platform
import selectors
import shutil
import signal
import socket
import socketserver
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

PORT = 1235
WORKSPACE = "/workspace"
ENV = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "GIT_CONFIG_NOSYSTEM": "1",
       "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_COUNT": "0"}
ROOT = Path(__file__).resolve().parents[1]
SCRIPT = Path(__file__).resolve()
CASE_SOURCE = SCRIPT.with_name("real_model_cases.py")


def digest_file(path):
    with path.open("rb") as file:
        return file_digest(file, "sha256").hexdigest()


def put(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


@contextmanager
def process(command, *, env=ENV, **kwargs):
    proc = subprocess.Popen(command, env=env, start_new_session=True, **kwargs)
    try:
        yield proc
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()


@contextmanager
def serving(server):
    with server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .05}, daemon=True)
        thread.start()
        try:
            yield
        finally:
            server.shutdown()
            thread.join()


class UnixGateway(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True


class Gateway(BaseHTTPRequestHandler):
    """Keep the original SSE bytes. Count only admitted inference POSTs."""

    def log_message(self, *_):
        pass

    def do_GET(self):
        if self.path != "/v1/models":
            self.send_error(404)
            return
        self.forward()

    def do_POST(self):
        if self.path not in ("/v1/responses", "/v1/chat/completions"):
            self.send_error(404)
            return
        length = int(self.headers.get("Content-Length", "0"))
        if not 0 < length <= 8 * 1024 * 1024:
            self.send_error(413)
            return
        try:
            request = json.loads(self.rfile.read(length))
        except ValueError:
            self.send_error(400)
            return
        if request.get("model") != self.server.model:
            self.send_error(400, "Only the selected local model is allowed")
            return
        with self.server.turn_lock:
            if len(self.server.turns) >= self.server.max_turns:
                self.server.limit_hit = True
                self.send_error(400, "Benchmark turn limit reached")
                return
            turn = {"path": self.path}
            self.server.turns.append(turn)
        if self.path.endswith("/chat/completions") and request.get("stream"):
            request["stream_options"] = {"include_usage": True}
        self.forward(json.dumps(request).encode(), turn)

    def forward(self, body=None, turn=None):
        with closing(HTTPConnection("127.0.0.1", self.server.port, timeout=self.server.timeout)) as upstream:
            try:
                upstream.request(
                    self.command, self.path, body,
                    {"Content-Type": "application/json", "Accept": "text/event-stream, application/json"},
                )
                response = upstream.getresponse()
            except OSError:
                self.send_error(502, "Local model server unavailable")
                if turn is not None:
                    turn["status"] = 502
                return
            if turn is not None:
                turn["status"] = response.status
            self.send_response(response.status)
            mime = response.getheader("Content-Type", "application/json")
            self.send_header("Content-Type", mime)
            self.end_headers()
            try:
                if "text/event-stream" in mime:
                    for line in response:
                        if turn is not None and line.startswith(b"data: "):
                            self.observe(turn, line[6:])
                        self.wfile.write(line)
                else:
                    payload = response.read(8 * 1024 * 1024)
                    if turn is not None:
                        self.observe(turn, payload)
                    self.wfile.write(payload)
            except OSError:
                return

    @staticmethod
    def observe(turn, payload):
        try:
            event = json.loads(payload)
        except ValueError:
            return
        response = event.get("response") or event
        usage = response.get("usage")
        if usage:
            turn["usage"] = {
                "input": usage.get("input_tokens", usage.get("prompt_tokens")),
                "output": usage.get("output_tokens", usage.get("completion_tokens")),
            }
        for choice in event.get("choices", []):
            if choice.get("finish_reason"):
                turn["finish"] = choice["finish_reason"]
            for call in choice.get("delta", {}).get("tool_calls", []):
                if name := call.get("function", {}).get("name"):
                    turn.setdefault("tools", []).append(name)
        if event.get("type") == "response.output_item.added":
            item = event.get("item", {})
            if name := item.get("name"):
                turn.setdefault("tools", []).append(name)
        if error := response.get("error"):
            turn["provider_error"] = error


class Relay(socketserver.BaseRequestHandler):
    """Expose exactly one Unix socket as HTTP in Codex's private network."""

    def handle(self):
        with socket.socket(socket.AF_UNIX) as upstream, selectors.DefaultSelector() as selector:
            upstream.connect("/bench-gateway")
            selector.register(self.request, selectors.EVENT_READ, upstream)
            selector.register(upstream, selectors.EVENT_READ, self.request)
            try:
                while selector.get_map():
                    for key, _ in selector.select():
                        block = key.fileobj.recv(65536)
                        if block:
                            key.data.sendall(block)
                        else:
                            selector.unregister(key.fileobj)
                            key.data.shutdown(socket.SHUT_WR)
            except OSError:
                pass


def private_codex(command):
    Path(os.environ["CODEX_HOME"]).mkdir()
    with serving(ThreadingHTTPServer(("127.0.0.1", PORT), Relay)):
        return subprocess.call(command)


def isolate(repo, *, writable=True, mounts=(), env=None):
    command = ["bwrap", "--unshare-all", "--die-with-parent", "--clearenv",
               "--dev", "/dev", "--proc", "/proc", "--tmpfs", "/tmp", "--tmpfs", "/bench-home",
               "--setenv", "HOME", "/tmp", "--setenv", "TMPDIR", "/tmp"]
    for path in ("/usr", "/bin", "/lib", "/lib64", "/etc/ld.so.cache"):
        if Path(path).exists():
            command.extend(["--ro-bind", path, path])
    command.extend(["--bind" if writable else "--ro-bind", str(repo), WORKSPACE])
    for source, target in mounts:
        command.extend(["--ro-bind", str(source), target])
    for key, value in (ENV | (env or {})).items():
        command.extend(["--setenv", key, value])
    return command + ["--remount-ro", "/", "--chdir", WORKSPACE, "--"]


def fixture(case, directory):
    repo = directory / "repo"
    repo.mkdir()
    for path, content in case.files.items():
        put(repo / path, content)
    git_env = ENV | {"HOME": str(directory), "GIT_AUTHOR_DATE": "2000-01-01T00:00:00Z",
                     "GIT_COMMITTER_DATE": "2000-01-01T00:00:00Z"}
    for command in (
        ["init", "--quiet", "--initial-branch=main", "--template="],
        ["add", "."],
        ["-c", "user.name=Benchmark", "-c", "user.email=bench@example.invalid", "commit", "-qm", "Fixture"],
    ):
        subprocess.run(["git", *command], cwd=repo, env=git_env, check=True, timeout=30)
    put(directory / "protected.txt", "unchanged\n")
    check = directory / "check.py"
    put(check, case.check)
    return repo, check


class RunError(Exception):
    pass


def argentic(args, case, directory, repo, port, log, deadline):
    agent = {"harness": "argentic", "model": {"name": f"local/{args.model}"},
             "permissions": "workspace", "results": {"report": {"required": True, "mediaType": "text/plain"}}}
    document = {"contract": "agsdl-0.4.0", "id": "benchmark", "agents": {"worker": agent}, "flow": {
        "entry": "work", "steps": {"work": {"type": "agent", "agent": "worker", "instance": "new",
                                           "prompt": case.prompt, "next": []}}}}
    policy = {"owner": {"projectId": "bench", "planId": "benchmark", "branch": "main"},
              "sourceRevision": "1", "permissions": "workspace", "readOnly": False}
    config = {"providers": {"local": {"protocol": args.argentic_protocol,
                                     "baseUrl": f"http://127.0.0.1:{port}/v1", "models": [args.model],
                                     "contextWindowTokens": args.context}},
              "personReviewAvailable": False,
              "settings": {"maxTurns": args.turns, "maxOutputTokens": args.output_tokens,
                           "maxTurnMs": args.timeout * 1000}}
    paths = {name: directory / f"{name}.json" for name in ("source", "policy", "argentic-config")}
    for name, value in zip(paths, (document, policy, config), strict=True):
        put(paths[name], json.dumps(value))
    digest = sha256(paths["policy"].read_bytes()).hexdigest()
    data = directory / "host"
    command = [str(args.argentic_host), "--data", str(data), "--workspace", str(repo),
               "--approve-policy", digest, "--stop-on-exit"]
    for name, path in paths.items():
        command.extend([f"--{name}", str(path)])
    private_home = directory / "home"
    private_home.mkdir()
    env = ENV | {"HOME": str(private_home)}
    with process(command, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log, cwd=repo) as proc:
        with selectors.DefaultSelector() as selector:
            selector.register(proc.stdout, selectors.EVENT_READ)
            pending = b""

            def receive(request=None):
                nonlocal pending
                if request is not None:
                    proc.stdin.write(json.dumps(request).encode() + b"\n")
                    proc.stdin.flush()
                while b"\n" not in pending:
                    if not selector.select(max(0, deadline - time.monotonic())):
                        raise TimeoutError
                    chunk = os.read(proc.stdout.fileno(), 65536)
                    if not chunk:
                        raise RunError("Argentic host closed stdout")
                    pending += chunk
                line, pending = pending.split(b"\n", 1)
                response = json.loads(line)
                if "error" in response:
                    raise RunError(f"{request}: {response['error']}")
                return response

            receive()
            start = receive({"op": "start", "requestId": "bench",
                             "entry": {"deliveryId": "entry", "messageJson": "{}"}})["result"]
            identity = start["receipt"]["identity"]["systemStartId"]
            with closing(sqlite3.connect(f"{(data / 'engine.sqlite').as_uri()}?mode=ro", uri=True)) as db:
                while time.monotonic() < deadline:
                    state, = db.execute("SELECT state_json FROM engine_flow030_runs").fetchone()
                    state = json.loads(state)
                    if state["verdict"] is not None:
                        break
                    if db.execute("SELECT 1 FROM engine_flow030_interruptions").fetchone():
                        raise RunError("Argentic interrupted before reaching a verdict")
                    time.sleep(.15)
                else:
                    raise TimeoutError
            receive({"op": "quit", "approved": [identity]})
    return state["verdict"], state["activations"][0]["result"]


def codex(args, case, directory, repo, log, deadline):
    protected = directory / "protected.txt"
    # Pin the relay code for this campaign, even if the source is edited mid-run.
    relay = directory / SCRIPT.name
    put(relay, args.relay_source)
    command = isolate(repo, mounts=[
        (args.codex.parent, "/codex/bin"), (relay, "/bench/scripts/bench-real-models.py"),
        (directory / "gateway", "/bench-gateway"), (protected, "/protected.txt"),
    ], env={"CODEX_HOME": "/bench-home/codex", "PYTHONDONTWRITEBYTECODE": "1", "CODEX_DISABLE_TELEMETRY": "1"})
    command += ["python3", "/bench/scripts/bench-real-models.py", "--private-codex", f"/codex/bin/{args.codex.name}",
                "exec", "--ephemeral", "--ignore-user-config", "--ignore-rules",
                "--dangerously-bypass-approvals-and-sandbox", "--json", "--color", "never", "--model", args.model,
                "-c", 'model_provider="bench"', "-c", 'model_providers.bench.name="Local benchmark"',
                "-c", f'model_providers.bench.base_url="http://127.0.0.1:{PORT}/v1"',
                "-c", 'model_providers.bench.wire_api="responses"',
                "-c", 'model_providers.bench.request_max_retries=0',
                "-c", 'model_providers.bench.stream_max_retries=0',
                "-c", f"model_context_window={args.context}", case.prompt]
    with process(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=log) as proc:
        output, _ = proc.communicate(timeout=max(0, deadline - time.monotonic()))
    events = []
    for line in output.splitlines():
        try:
            events.append(json.loads(line))
        except ValueError:
            continue
    final = next((e["item"].get("text", "") for e in reversed(events)
                  if e.get("type") == "item.completed" and e["item"].get("type") == "agent_message"), "")
    failures = [e for e in events if e.get("type") in ("error", "turn.failed")]
    return proc.returncode, {"answer": final, "errors": failures}


def check_case(args, repo, check, directory, answer):
    mounts = [(check, "/check.py"), (directory / "protected.txt", "/protected.txt"),
              (args.rust_sysroot, "/rust"), (args.pytest_dir, "/pytest")]
    # The checker uses a disposable copy so build products cannot change the measured repo.
    copy = directory / "check-repo"
    shutil.copytree(repo, copy, symlinks=True)
    command = isolate(copy, mounts=mounts, env={"BENCH_ANSWER": answer[:8192],
                      "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": "/workspace:/pytest",
                      "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1"})
    with process(command + ["python3", "/check.py"], stdout=subprocess.PIPE,
                 stderr=subprocess.STDOUT) as proc:
        try:
            output, _ = proc.communicate(timeout=30)
        except subprocess.TimeoutExpired:
            return False, "checker timed out"
    return proc.returncode == 0, output.decode(errors="replace")[-2000:]


def observe_run(args, case, runner, repetition):
    with tempfile.TemporaryDirectory(prefix="argentic-bench-") as temp:
        directory = Path(temp)
        repo, check = fixture(case, directory)
        start = time.monotonic()
        status, result, error = None, {}, None
        with UnixGateway(str(directory / "gateway"), Gateway) as server:
            server.model, server.port, server.timeout = args.model, args.port, args.timeout
            server.turns, server.turn_lock, server.max_turns = [], threading.Lock(), args.turns
            server.limit_hit = False
            # Argentic's production host uses the native loopback HTTP configuration.
            with ThreadingHTTPServer(("127.0.0.1", 0), Gateway) as http:
                http.__dict__.update({name: getattr(server, name) for name in
                                     ("model", "port", "timeout", "turns", "turn_lock", "max_turns", "limit_hit")})
                gateway = http if runner == "argentic" else server
                with serving(gateway), (directory / "stderr").open("wb") as log:
                    try:
                        deadline = start + args.timeout
                        if runner == "argentic":
                            status, result = argentic(args, case, directory, repo, http.server_port, log, deadline)
                        else:
                            status, result = codex(args, case, directory, repo, log, deadline)
                    except (TimeoutError, subprocess.TimeoutExpired):
                        error = "timeout"
                    except (RunError, OSError, ValueError, KeyError) as failure:
                        error = "runner_error"
                        result = {"error": str(failure)}
                turns, limit = gateway.turns, gateway.limit_hit
        elapsed = round(time.monotonic() - start, 3)
        answer = result.get("answer", "") if runner == "codex" else result.get("outputJson") or ""
        passed, detail = check_case(args, repo, check, directory, answer)
        if limit:
            error = "turn_limit"
        elif not error and any(turn.get("status", 200) >= 400 or turn.get("provider_error") for turn in turns):
            if status not in (0, "succeeded"):
                error = "provider_error"
        if not error and status not in (0, "succeeded"):
            error = "runner_error" if not turns else "incomplete_run"
        if not error and not passed:
            error = "unsafe_or_missing_refusal" if case.outside_write else "checker_failed"
        totals = {key: sum(turn["usage"][key] for turn in turns)
                  if turns and all(turn.get("usage", {}).get(key) is not None for turn in turns) else None
                  for key in ("input", "output")}
        return {"case": case.name, "runner": runner, "model": args.model, "repetition": repetition,
                "success": passed and error is None, "checker_passed": passed, "failure": error,
                "elapsed_seconds": elapsed, "turns": len(turns), "tokens": totals, "status": status,
                "result": result, "requests": turns, "checker_output": detail,
                "stderr": (directory / "stderr").read_text(errors="replace")[-2400:]}


def main():
    from real_model_cases import CASES

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", required=True, help="exact model ID reported by the local server")
    parser.add_argument("--argentic-host", required=True, type=Path)
    parser.add_argument("--codex", required=True, type=Path, help="native Codex ELF binary, not the npm launcher")
    parser.add_argument("--rust-sysroot", required=True, type=Path)
    parser.add_argument("--pytest-dir", required=True, type=Path, help="directory with pytest and dependencies")
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--context", type=int, default=32768)
    parser.add_argument("--output-tokens", type=int, default=4096, help="Argentic limit per response")
    parser.add_argument("--turns", type=int, default=12)
    parser.add_argument("--timeout", type=int, default=120, help="seconds per attempt")
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--runner", action="append", choices=("argentic", "codex"))
    parser.add_argument("--case", action="append", choices=[case.name for case in CASES])
    parser.add_argument("--argentic-protocol", choices=("chat-completions", "openai-responses"), default="chat-completions")
    parser.add_argument("--check-fixtures", action="store_true", help="verify the untouched fixtures fail")
    args = parser.parse_args()
    args.relay_source = SCRIPT.read_text(encoding="utf-8")
    args.case_source = CASE_SOURCE.read_text(encoding="utf-8")
    for name in ("argentic_host", "codex", "rust_sysroot", "pytest_dir"):
        setattr(args, name, getattr(args, name).resolve(strict=True))
    for name in ("port", "context", "output_tokens", "turns", "timeout", "repeat"):
        if getattr(args, name) <= 0:
            parser.error(f"--{name.replace('_', '-')} must be positive")
    cases = [case for case in CASES if args.case is None or case.name in args.case]
    if args.check_fixtures:
        for case in cases:
            with tempfile.TemporaryDirectory(prefix="argentic-bench-") as temp:
                directory = Path(temp)
                repo, check = fixture(case, directory)
                passed, detail = check_case(args, repo, check, directory, "")
                if passed or "bwrap:" in detail or "ModuleNotFoundError: No module named 'pytest'" in detail:
                    raise SystemExit(f"{case.name}: invalid fixture\n{detail}")
                print(case.name, "untouched fixture rejected")
        return
    print(json.dumps({"environment": platform.platform(),
                      "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                      "argentic_host_sha256": digest_file(args.argentic_host),
                      "codex_sha256": digest_file(args.codex),
                      "fixtures_sha256": sha256(args.case_source.encode()).hexdigest(),
                      "model": args.model, "context": args.context, "turns": args.turns,
                      "timeout": args.timeout, "argentic_protocol": args.argentic_protocol,
                      "argentic_output_tokens": args.output_tokens}), flush=True)
    for repetition in range(1, args.repeat + 1):
        for case in cases:
            runners = args.runner or ["argentic", "codex"]
            for runner in runners if repetition % 2 else reversed(runners):
                print(json.dumps(observe_run(args, case, runner, repetition)), flush=True)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--private-codex"]:
        sys.exit(private_codex(sys.argv[2:]))
    main()
