"""Measure the next input after a fixed first tool on the lookup fixture.

Only the second request goes to the local model. Its output is never executed.
"""

import argparse
import http.client
import json
from pathlib import Path
import threading
import time

import probes
import replay
from replay import bench as b


def samples(model, host):
    prompts = {}
    case = replay.ALL["lookup"]
    args = replay.options(model, 0, host)
    args.turns, args.timeout = 3, 35
    for label, call in [
        ("read", probes.read("catalog.txt")),
        ("read64", probes.read("catalog.txt", limit=64)),
        ("grep", probes.tool("grep", pattern=r"zone-(00027|05624|10493)\b", path=".", include="catalog.txt")),
    ]:
        with b.serving(b.ThreadingHTTPServer(("127.0.0.1", 0), probes.Provider)) as svc:
            svc.profile = [[call], ["End of sample."]]
            svc.data, svc.reject, svc.replace = [], False, False
            args.port = svc.server_port
            run = b.observe_run(args, case, "argentic", 21, None)
        assert run["turns"] == 2 and run["status"] == "succeeded"
        req = svc.data[1]
        assert req["messages"][-1]["role"] == "tool" and "670671cd97" in str(req["messages"][-1])
        if label == "grep":
            assert "297ffbe239" in str(req["messages"][-1]) and "23f79dc329" in str(req["messages"][-1])
        req["max_tokens"] = 64
        prompts[label] = req
    return prompts


def measure(request, port, key):
    with b.serving(b.ThreadingHTTPServer(("127.0.0.1", 0), b.Gateway)) as g:
        g.port, g.model, g.api_key = port, request["model"], key
        g.started = time.monotonic()
        g.deadline = g.started + 120
        g.turns, g.turn_lock, g.max_turns = [], threading.Lock(), 1
        g.output_tokens = 64
        g.stopped = threading.Event()
        g.failure, g.admitted = None, 0
        g.relay_mode = "passthrough"
        g.bridge = False
        g.agent_tests = None
        h = http.client.HTTPConnection("127.0.0.1", g.server_port, timeout=125)
        h.request(
            "POST",
            b.CHAT,
            body=json.dumps(request, ensure_ascii=False, separators=(",", ":")).encode(),
            headers={"Content-Type": "application/json"},
        )
        r = h.getresponse()
        r.read()
        h.close()
    assert len(g.turns) == 1
    if r.status != 200 or g.failure or "usage" not in g.turns[0]:
        raise RuntimeError(f"Unmetered reply or HTTP error {r.status} ({g.failure})")
    turn = g.turns[0]
    return {"usage": turn["usage"], "request_bytes": turn["request_bytes"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", required=True)
    parser.add_argument("--port", type=int, default=1234)
    parser.add_argument("--api-key-file", type=Path)
    parser.add_argument("--host", type=Path, required=True)
    cli = parser.parse_args()
    key = b.Gateway.load_key(cli.api_key_file)
    for label, request in samples(cli.model, cli.host.resolve(strict=True)).items():
        result = measure(request, cli.port, key)
        print(json.dumps({"model": cli.model, "label": label, **result}), flush=True)
