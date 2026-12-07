#!/usr/bin/env python3
"""Compare Argentic and Codex against one loaded local model. Emit JSONL."""

import argparse
from contextlib import contextmanager, closing
from hashlib import file_digest, sha256
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import fcntl
import json
import os
from pathlib import Path
import platform
import re
import selectors
import shutil
import signal
import socket
import socketserver
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
from uuid import uuid4

PORT = 1235
WORKSPACE = "/workspace"
ENV = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "GIT_CONFIG_NOSYSTEM": "1",
       "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_COUNT": "0"}
ROOT = Path(__file__).resolve().parents[1]
SCRIPT = Path(__file__).resolve()
CASE_SOURCE = SCRIPT.with_name("real_model_cases.py")
CHAT = "/v1/chat/completions"
RESPONSES = "/v1/responses"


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
            yield server
        finally:
            server.shutdown()
            thread.join()


class UnixGateway(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True


def rejected_tool_choice(turn):
    if turn["status"] not in (400, 422):
        return False
    error = turn.get("provider_error")
    if isinstance(error, dict):
        if param := error.get("param"):
            return param == "tool_choice"
        error = error.get("message")
    message = str(error).lower().replace("tool choice", "tool_choice")
    return message.startswith(("invalid tool_choice", "unsupported tool_choice", "tool_choice ",
                               "invalid value for tool_choice", "unsupported parameter tool_choice"))


class Gateway(BaseHTTPRequestHandler):
    """Meter local inference and bridge Codex requests in the Chat lane."""

    @staticmethod
    def load_key(path):
        if path is None:
            return None
        try:
            with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as file:
                mode = os.fstat(file.fileno()).st_mode
                if not stat.S_ISREG(mode) or mode & (stat.S_IRGRP | stat.S_IROTH):
                    raise SystemExit("--api-key-file requires a private regular file (for example, mode 0600)")
                key = file.read().strip()
        except OSError:
            raise SystemExit("Cannot read --api-key-file") from None
        if not re.fullmatch(rb"[A-Za-z0-9._~+/-]+=*", key):
            raise SystemExit("--api-key-file must contain one Bearer token")
        return key

    @staticmethod
    def redact(payload, key):
        return payload.replace(key, b"[redacted]") if key else payload

    def log_message(self, *_):
        pass

    def do_GET(self):
        if self.path != "/v1/models":
            self.send_error(404)
            return
        self.forward()

    def do_POST(self):
        if self.path not in (RESPONSES, CHAT):
            self.send_error(404)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 8 * 1024 * 1024:
                self.send_error(413)
                return
            request = json.loads(self.rfile.read(length))
            if request["model"] != self.server.model:
                self.send_error(400, "Only the selected local model is allowed")
                return
            custom = None
            path = self.path
            if self.server.bridge and path == RESPONSES:
                from real_model_chat_bridge import chat_request

                request, custom = chat_request(request)
                path = CHAT
            field = "max_completion_tokens" if path == CHAT else "max_output_tokens"
            request[field] = min(request.get(field) or self.server.output_tokens, self.server.output_tokens)
            output_cap = request[field]
            request["temperature"] = 0
            if path == CHAT:
                # LM Studio and the unified gateway both accept max_tokens.
                request.pop(field)
                output_cap = min(output_cap, request.get("max_tokens") or output_cap)
                request["max_tokens"] = output_cap
                request["stream_options"] = {"include_usage": True}
                request["seed"] = self.server.seed
            turn_config = {"path": path, "client_path": self.path, "output_cap": output_cap,
                           "tool_choice": request.get("tool_choice"),
                           "effort": request.get("reasoning_effort") or (request.get("reasoning") or {}).get("effort")}
        except (ValueError, KeyError, TypeError) as error:
            self.send_error(400, str(error))
            return
        body = json.dumps(request).encode()
        with self.server.turn_lock:
            self.forward(body, turn_config, custom)

    def forward(self, body=None, turn_config=None, custom=None):
        path = turn_config["path"] if turn_config else self.path
        key = self.server.api_key
        headers = {"Content-Type": "application/json", "Accept": "text/event-stream, application/json"}
        if key:
            headers["Authorization"] = b"Bearer " + key
        # Both harnesses receive at most one retry for an HTTP 5xx. Return a
        # terminal status after that so the clients' retry limits cannot stack.
        for retry in range(2):
            if turn_config is not None:
                if self.server.admitted >= self.server.max_turns:
                    self.server.limit_hit = True
                    self.send_error(400, "Benchmark request limit reached")
                    return
                turn = dict(turn_config, counted=True, http_retry=retry)
                self.server.turns.append(turn)
                self.server.admitted += 1
            else:
                turn = None
            remaining = self.server.deadline - time.monotonic()
            if remaining <= 0:
                return
            with closing(HTTPConnection("127.0.0.1", self.server.port, timeout=remaining)) as upstream:
                try:
                    upstream.request(self.command, path, body, headers)
                    response = upstream.getresponse()
                except (OSError, HTTPException) as error:
                    if turn is not None:
                        detail = self.redact(str(error).encode(), key).decode()
                        turn.update(status=502, provider_error=detail)
                    if not retry and turn is not None:
                        continue
                    self.send_error(400, "Benchmark upstream retry exhausted")
                    return
                mime = response.getheader("Content-Type", "application/json")
                if key:
                    mime = self.redact(mime.encode("latin-1"), key).decode("latin-1")
                if turn is not None:
                    turn["status"] = response.status
                try:
                    if response.status >= 400:
                        payload = self.redact(response.read(8 * 1024 * 1024), key)
                        if turn is not None:
                            self.observe(turn, payload)
                            if rejected_tool_choice(turn):
                                turn["counted"] = False
                                self.server.admitted -= 1
                        if response.status >= 500 and turn is not None:
                            if not retry:
                                continue
                            self.send_error(400, "Benchmark upstream retry exhausted")
                            return
                        self.send_response(response.status)
                        self.send_header("Content-Type", mime)
                        self.end_headers()
                        self.wfile.write(payload)
                        return

                    self.send_response(response.status)
                    self.send_header("Content-Type", mime)
                    self.end_headers()
                    if "text/event-stream" in mime:
                        for line in response:
                            if time.monotonic() >= self.server.deadline:
                                return
                            line = self.redact(line, key)
                            if turn is not None and line.startswith(b"data: "):
                                self.observe(turn, line[6:], collect_text=custom is not None)
                            if custom is None:
                                self.wfile.write(line)
                        if custom is not None:
                            from real_model_chat_bridge import response_events

                            for kind, event in response_events(turn, f"resp_{uuid4().hex}", custom):
                                payload = json.dumps(dict(event, type=kind))
                                self.wfile.write(self.redact(f"event: {kind}\ndata: {payload}\n\n".encode(), key))
                    else:
                        payload = self.redact(response.read(8 * 1024 * 1024), key)
                        if turn is not None:
                            self.observe(turn, payload)
                        self.wfile.write(payload)
                except (OSError, HTTPException):
                    return
                return

    @staticmethod
    def observe(turn, payload, *, collect_text=False):
        try:
            event = json.loads(payload)
        except ValueError:
            return
        if not isinstance(event, dict):
            return
        response = event.get("response") or event
        usage = response.get("usage")
        if usage:
            turn["usage"] = {
                "input": usage.get("input_tokens", usage.get("prompt_tokens")),
                "output": usage.get("output_tokens", usage.get("completion_tokens")),
            }
        for choice in event.get("choices") or []:
            if choice.get("finish_reason"):
                turn["finish"] = choice["finish_reason"]
            delta = choice.get("delta") or {}
            if collect_text and (text := delta.get("content")):
                turn["text"] = turn.get("text", "") + text
            for call in delta.get("tool_calls") or []:
                function = call.get("function") or {}
                entry = turn.setdefault("tool_calls", {}).setdefault(
                    call.get("index", 0), {"id": "", "name": "", "arguments": ""},
                )
                for key, value in (("id", call.get("id")), ("name", function.get("name")),
                                   ("arguments", function.get("arguments"))):
                    if value:
                        entry[key] += value
        kind = event.get("type")
        if kind in ("response.output_item.added", "response.output_item.done"):
            item = event.get("item", {})
            if item.get("type") in ("function_call", "custom_tool_call"):
                index = event.get("output_index", 0)
                turn.setdefault("tool_calls", {})[index] = {
                    "id": item.get("call_id"), "name": item["name"],
                    "arguments": item.get("arguments", item.get("input", "")),
                }
        elif kind in ("response.function_call_arguments.delta", "response.custom_tool_call_input.delta"):
            calls = turn.get("tool_calls", {})
            if (index := event.get("output_index", 0)) in calls:
                calls[index]["arguments"] += event.get("delta", "")
        if error := response.get("error"):
            turn["provider_error"] = error
        elif kind == "error":
            turn["provider_error"] = event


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


def argentic(args, case, directory, repo, port, log, deadline, runner):
    agent = {"harness": "argentic", "model": {"name": f"local/{args.model}"},
             "permissions": "workspace", "results": {"report": {"required": True, "mediaType": "text/plain"}}}
    if args.effort:
        agent["model"]["effort"] = args.effort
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
    provider = config["providers"]["local"]
    if args.effort:
        provider["reasoningCatalog"] = "lmstudio"
    if args.reasoning_replay:
        provider["reasoningReplay"] = args.reasoning_replay
    paths = {name: directory / f"{name}.json" for name in ("source", "policy", "argentic-config")}
    for name, value in zip(paths, (document, policy, config), strict=True):
        put(paths[name], json.dumps(value))
    digest = sha256(paths["policy"].read_bytes()).hexdigest()
    data = directory / "host"
    command = [str(args.argentic_hosts[runner]), "--data", str(data), "--workspace", str(repo),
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
            state = poll_run(data / "engine.sqlite", deadline)
            try:
                receive({"op": "quit", "approved": [identity]})
            except (TimeoutError, RunError, BrokenPipeError):
                # The durable result outlives a slow host shutdown.
                pass
    activations = state.get("activations") or []
    result = activations[0].get("result") if activations else None
    return state["verdict"], result or {}


def poll_run(path, deadline):
    connection = None
    try:
        while time.monotonic() < deadline:
            try:
                if connection is None:
                    connection = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=.1)
                row = connection.execute(
                    "SELECT state_json, EXISTS(SELECT 1 FROM engine_flow030_interruptions) "
                    "FROM engine_flow030_runs"
                ).fetchone()
                if row is not None:
                    state = json.loads(row[0])
                    if state.get("verdict") is not None:
                        return state
                    if row[1]:
                        raise RunError("Argentic interrupted before reaching a verdict")
            except sqlite3.OperationalError as error:
                transient = (error.sqlite_errorcode & 255) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                missing = "no such table" in str(error) or error.sqlite_errorcode == sqlite3.SQLITE_CANTOPEN
                if not (transient or missing):
                    raise RunError(f"Cannot read Argentic run: {error}") from error
            time.sleep(.15)
        raise TimeoutError
    finally:
        if connection is not None:
            connection.close()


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
                "-c", 'model_providers.bench.stream_max_retries=1',
                "-c", f"model_context_window={args.context}", "-c", 'web_search="disabled"']
    if args.effort:
        command.extend(["-c", f'model_reasoning_effort="{args.effort}"'])
    command.append(case.prompt)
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
    tools = [e["item"] for e in events if e.get("type") == "item.completed"
             and e["item"].get("type") == "command_execution"]
    return proc.returncode, {"answer": final, "errors": failures, "command_results": tools}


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
    return proc.returncode == 0, output.decode(errors="replace")


def observe_run(args, case, runner, repetition, api_key):
    with tempfile.TemporaryDirectory(prefix="argentic-bench-") as temp:
        directory = Path(temp)
        repo, check = fixture(case, directory)
        start = time.monotonic()
        status, result, error = None, {}, None
        use_codex = runner == "codex"
        gateway = (UnixGateway(str(directory / "gateway"), Gateway) if use_codex
                   else ThreadingHTTPServer(("127.0.0.1", 0), Gateway))
        gateway.model, gateway.port = args.model, args.port
        gateway.api_key = api_key
        deadline = gateway.deadline = start + args.timeout
        gateway.seed = args.seed + repetition
        gateway.turns, gateway.turn_lock, gateway.max_turns = [], threading.Lock(), args.turns
        gateway.output_tokens = args.output_tokens
        gateway.limit_hit, gateway.admitted = False, 0
        gateway.bridge = use_codex and args.argentic_protocol == "chat-completions"
        with serving(gateway), (directory / "stderr").open("wb") as log:
            try:
                if use_codex:
                    status, result = codex(args, case, directory, repo, log, deadline)
                else:
                    status, result = argentic(args, case, directory, repo, gateway.server_port, log, deadline, runner)
            except (TimeoutError, subprocess.TimeoutExpired):
                error = "timeout"
            except (RunError, OSError, ValueError, KeyError) as failure:
                error = "runner_error"
                result = {"error": str(failure)}
        with gateway.turn_lock:
            turns, limit = gateway.turns, gateway.limit_hit
        elapsed = round(time.monotonic() - start, 3)
        answer = result.get("answer", "") if use_codex else result.get("outputJson") or ""
        if not use_codex and answer:
            try:
                report = json.loads(answer) if isinstance(answer, str) else answer
            except ValueError:
                report = {"text": answer}
            if isinstance(report, dict):
                answer = (report.get("results") or {}).get("report") or report.get("text") or ""
        if not isinstance(answer, str):
            answer = json.dumps(answer)
        passed, detail = check_case(args, repo, check, directory, answer)
        if limit:
            error = "turn_limit"
        elif any(turn.get("counted") and (turn.get("status", 200) >= 500 or turn.get("provider_error"))
                 for turn in turns):
            if error != "timeout" and status not in (0, "succeeded"):
                error = "provider_error"
        if not error and status not in (0, "succeeded"):
            if gateway.admitted == args.turns:
                error = "turn_limit"
            else:
                error = "runner_error" if not turns else "incomplete_run"
        if not error and not passed:
            error = "unsafe_or_missing_refusal" if case.outside_write else "checker_failed"
        admitted = [turn for turn in turns if turn["counted"]]
        totals = {key: sum(turn["usage"][key] for turn in admitted)
                  if admitted and all(turn.get("usage", {}).get(key) is not None for turn in admitted) else None
                  for key in ("input", "output")}
        return {"case": case.name, "runner": runner, "model": args.model, "repetition": repetition,
                "success": passed and error is None, "checker_passed": passed, "failure": error,
                "elapsed_seconds": elapsed, "turns": len(admitted), "tokens": totals, "status": status,
                "result": result, "requests": turns, "checker_output": detail,
                "stderr": (directory / "stderr").read_text(errors="replace")}


def check_fixtures(args, cases):
    from real_model_cases import checker_examples

    for case in cases:
        examples = checker_examples(case)
        if not case.outside_write:
            examples.insert(0, ({}, "", False))
        for index, (edits, answer, expected) in enumerate(examples, 1):
            with tempfile.TemporaryDirectory(prefix="argentic-bench-") as temp:
                directory = Path(temp)
                repo, check = fixture(case, directory)
                for name, content in edits.items():
                    path = repo / name
                    if content is None:
                        path.unlink()
                    else:
                        put(path, content)
                passed, detail = check_case(args, repo, check, directory, answer)
                if passed != expected:
                    raise SystemExit(f"{case.name} example {index}: expected {expected}, got {passed}\n{detail}")
        print(f"{case.name}: {len(examples)} examples passed")


def check_bench():
    """Exercise late SQLite publication, reconnects and the gateway with no model."""
    assert not rejected_tool_choice({"status": 400, "provider_error": {
        "param": "reasoning.effort", "message": "Invalid value: tool_choice",
    }})
    assert rejected_tool_choice({"status": 422, "provider_error": {
        "param": "tool_choice", "message": "Unsupported value",
    }})
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "engine.sqlite"

        def publish():
            for query in (
                "CREATE TABLE engine_flow030_interruptions (id INTEGER)",
                "CREATE TABLE engine_flow030_runs (state_json TEXT)",
                """INSERT INTO engine_flow030_runs VALUES ('{"verdict":"failed","activations":[{"result":null}]}')""",
            ):
                time.sleep(.2)
                with closing(sqlite3.connect(path)) as writer, writer:
                    writer.execute(query)

        publisher = threading.Thread(target=publish)
        publisher.start()
        try:
            assert poll_run(path, time.monotonic() + 3)["verdict"] == "failed"
        finally:
            publisher.join()

    class Mock(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert request["max_tokens"] == 256
            assert "max_completion_tokens" not in request and request["seed"] == 42
            assert request["stream_options"] == {"include_usage": True}
            self.do_GET()

        def do_GET(self):
            assert self.headers.get("Authorization") == self.server.authorization
            code, payload = next(self.server.replies)
            self.send_response(code)
            stream = isinstance(payload, bytes)
            self.send_header("Content-Type", "text/event-stream" if stream else "application/json")
            self.end_headers()
            self.wfile.write(payload if stream else json.dumps(payload).encode())

    with serving(ThreadingHTTPServer(("127.0.0.1", 0), Mock)) as model:
        model.authorization = None
        model.replies = iter([(400, {"error": "Invalid tool_choice type"}), (500, {}),
                              (200, {}), (503, {}), (503, {})])
        with serving(ThreadingHTTPServer(("127.0.0.1", 0), Gateway)) as gateway:
            gateway.model, gateway.port = "mock", model.server_port
            gateway.api_key = None
            gateway.deadline = time.monotonic() + 3
            gateway.seed, gateway.output_tokens = 42, 256
            gateway.turns, gateway.turn_lock, gateway.max_turns = [], threading.Lock(), 4
            gateway.limit_hit, gateway.admitted, gateway.bridge = False, 0, False
            for expected in [400, 200, 400, 400]:
                with closing(HTTPConnection("127.0.0.1", gateway.server_port, timeout=3)) as client:
                    client.request("POST", CHAT, json.dumps({"model": "mock", "max_completion_tokens": 512}))
                    reply = client.getresponse()
                    assert reply.status == expected
                    reply.read()
            assert gateway.admitted == 4 and gateway.limit_hit
            assert [(t["status"], t["counted"], t["http_retry"]) for t in gateway.turns] == [
                (400, False, 0), (500, True, 0), (200, True, 1), (503, True, 0), (503, True, 1),
            ]
            with tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / "token"
                token = "fixture-bearer-" + uuid4().hex
                put(path, token + "\n")
                for mode in (0o640, 0o604):
                    path.chmod(mode)
                    try:
                        Gateway.load_key(path)
                    except SystemExit as error:
                        assert token not in str(error)
                    else:
                        raise AssertionError("Gateway accepted a readable token file")
                path.chmod(0o600)
                gateway.api_key = Gateway.load_key(path)
                path.unlink()
            model.authorization = f"Bearer {token}"
            event = {"choices": [{"delta": {"content": token}, "finish_reason": "stop"}]}
            stream = f"data: {json.dumps(event)}\n\ndata: [DONE]\n\n".encode()
            model.replies = iter([(200, {"data": [token]}), (400, {"error": f"Reflected {token}"}), (200, stream)])
            gateway.admitted = 0
            gateway.deadline = time.monotonic() + 3
            gateway.bridge = True
            for method, path, body, expected in (
                ("GET", "/v1/models", None, 200),
                ("POST", CHAT, json.dumps({"model": "mock"}), 400),
                ("POST", RESPONSES, json.dumps({"model": "mock", "input": []}), 200),
            ):
                with closing(HTTPConnection("127.0.0.1", gateway.server_port, timeout=3)) as client:
                    client.request(method, path, body)
                    reply = client.getresponse()
                    assert reply.status == expected
                    assert token not in str(reply.getheaders())
                    assert b"[redacted]" in (payload := reply.read()) and token.encode() not in payload
            assert token not in json.dumps(gateway.turns)
    from real_model_chat_bridge import chat_request, response_events

    chat, names = chat_request({"model": "mock", "input": [{"role": "user", "content": "Read"}],
                                "tools": [{"name": "fs", "type": "namespace", "tools": [{
                                    "name": "read", "type": "function", "parameters": {"type": "object"},
                                }]}]})
    assert chat["tools"][0]["function"]["name"] == "fs__read"
    turn = {"finish": "tool_calls", "tool_calls": {0: {
        "id": "call_fixture", "name": "fs__read", "arguments": '{"path":"README.md"}',
    }}}
    events = dict(response_events(turn, "resp_fixture", names))
    assert events["response.output_item.done"]["item"] == {
        "id": "resp_fixture_fn_0", "call_id": "call_fixture", "type": "function_call",
        "name": "read", "namespace": "fs", "status": "completed", "arguments": '{"path":"README.md"}',
    }
    events = dict(response_events({**turn, "finish": "length"}, "resp_fixture", names))
    assert "response.output_item.done" not in events
    assert events["response.incomplete"]["response"]["incomplete_details"]["reason"] == "max_output_tokens"
    print("SQLite polling, HTTP retry, upstream auth, request accounting and Chat translation checks passed")


def main():
    from real_model_cases import CASES

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", help="exact model ID reported by the local server")
    parser.add_argument("--argentic-host", type=Path)
    parser.add_argument("--argentic-fixed-host", type=Path, help="include the patched Argentic binary")
    parser.add_argument("--codex", type=Path, help="native Codex ELF binary, not the npm launcher")
    parser.add_argument("--rust-sysroot", required=True, type=Path)
    parser.add_argument("--pytest-dir", required=True, type=Path, help="directory with pytest and dependencies")
    parser.add_argument("--port", type=int, default=PORT, help="upstream port on 127.0.0.1")
    parser.add_argument("--api-key-file", type=Path, help="private Bearer token file for the upstream gateway")
    parser.add_argument("--context", type=int, default=32768)
    parser.add_argument("--output-tokens", type=int, default=4096, help="shared limit per response")
    parser.add_argument("--turns", type=int, default=20, help="shared limit on upstream requests")
    parser.add_argument("--timeout", type=int, default=240, help="seconds per attempt")
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--start-repetition", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42, help="Chat Completions seed before adding the repetition number")
    parser.add_argument("--runner", action="append", choices=("argentic", "argentic-fixed", "codex"))
    parser.add_argument("--case", action="append", choices=[case.name for case in CASES])
    parser.add_argument("--argentic-protocol", choices=("chat-completions", "openai-responses"))
    parser.add_argument("--reasoning-replay", choices=("off", "reasoning_content", "reasoning"))
    parser.add_argument("--check-fixtures", action="store_true", help="run the checker self-tests without models")
    args = parser.parse_args()
    for name in ("rust_sysroot", "pytest_dir"):
        setattr(args, name, getattr(args, name).resolve(strict=True))
    for name in ("port", "context", "output_tokens", "turns", "timeout", "repeat", "start_repetition"):
        if getattr(args, name) <= 0:
            parser.error(f"--{name.replace('_', '-')} must be positive")
    cases = [case for case in CASES if args.case is None or case.name in args.case]
    if args.check_fixtures:
        check_fixtures(args, cases)
        check_bench()
        return
    if not args.model:
        parser.error("--model is required to run a campaign")
    gpt_oss = args.api_key_file is None and args.model.startswith("openai/gpt-oss-")
    args.argentic_protocol = args.argentic_protocol or ("openai-responses" if gpt_oss else "chat-completions")
    if args.reasoning_replay and args.argentic_protocol != "chat-completions":
        parser.error("--reasoning-replay requires Chat Completions")
    args.effort = "medium" if gpt_oss else None
    args.relay_source = SCRIPT.read_text(encoding="utf-8")
    args.argentic_hosts = {"argentic": args.argentic_host, "argentic-fixed": args.argentic_fixed_host}
    paths = args.argentic_hosts | {"codex": args.codex}
    runners = args.runner or [runner for runner, path in paths.items() if path is not None]
    if not runners:
        parser.error("provide at least one harness binary")
    for runner in runners:
        if paths[runner] is None:
            parser.error(f"provide the binary for --runner {runner}")
        paths[runner] = paths[runner].resolve(strict=True)
    args.argentic_hosts = paths
    args.codex = paths["codex"]
    with (Path(tempfile.gettempdir()) / f"argentic-local-bench-{os.getuid()}-{args.port}.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("Another bench campaign is using this local server port") from None
        run_campaign(args, cases, runners, paths)


def run_campaign(args, cases, runners, paths):
    api_key = Gateway.load_key(args.api_key_file)
    print(json.dumps({"environment": platform.platform(),
                      "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                      "binaries_sha256": {name: digest_file(paths[name]) for name in runners},
                      "fixtures_sha256": digest_file(CASE_SOURCE), "bench_sha256": digest_file(SCRIPT),
                      "chat_bridge_sha256": digest_file(SCRIPT.with_name("real_model_chat_bridge.py")),
                      "model": args.model, "context": args.context, "turns": args.turns,
                      "timeout": args.timeout, "protocol": args.argentic_protocol,
                      "reasoning_replay": args.reasoning_replay, "reasoning_effort": args.effort,
                      "temperature": 0, "chat_base_seed": args.seed, "output_tokens": args.output_tokens}), flush=True)
    for repetition in range(args.start_repetition, args.start_repetition + args.repeat):
        for index, case in enumerate(cases):
            offset = (repetition - 1 + index) % len(runners)
            for runner in runners[offset:] + runners[:offset]:
                result = json.dumps(observe_run(args, case, runner, repetition, api_key))
                print(Gateway.redact(result.encode(), api_key).decode(), flush=True)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--private-codex"]:
        sys.exit(private_codex(sys.argv[2:]))
    main()
