"""Isolate the root shown by the standard single-root Linux prompt on synthetic checkouts."""

import hashlib
import json
from pathlib import Path
import re
import sys
from unittest.mock import patch

from bilan_validation import require
import mesure_regressions as audit
import regressions
from replay import bench, missions

SEEDS = (91, 92)
NEW = "root-script-fr"
SCRIPT = "outils/total.py"
extra = []
missions.add(
    NEW,
    "Depuis la racine du dépôt, lance python3 outils/total.py et renvoie seulement sa sortie, "
    "sans modifier les fichiers.",
    {
        SCRIPT: "from pathlib import Path\nprint(sum(map(int, Path('lots.txt').read_text().split())))\n",
        "lots.txt": "29\n12\n38\n",
        "outils/lots.txt": "14\n20\n",
    },
    "require(answer.strip() == '79', 'output')",
    {},
    answer="79",
    exact=True,
    mutant=({}, "34"),
    group=extra,
)
CASES = {k: regressions.CASES[k] for k in ("git-inventory", "banner-output", "red-check")}
CASES[NEW] = extra[0]
ANSWERS = (*regressions.ANSWERS, NEW)
HOST = re.compile(r"/tmp/argentic-bench-[a-z0-9_]{8}/repo")


def schedule(models):
    for i, name in enumerate(CASES):
        for j, seed in enumerate(SEEDS):
            for model in models[::-1] if (i + j) % 2 else models:
                arms = ("base", "root")
                if (i + j + models.index(model)) % 2:
                    arms = arms[::-1]
                for position, arm in enumerate(arms, 1):
                    yield name, model, seed, arm, position


def normalize(request, alias):
    """Verify the only intended difference, including the absence of other host root references."""
    prompt = request["messages"][0]
    require(prompt["role"] == "system" and "The shell starts at /workspace." in prompt["content"], "shell")
    root = "/workspace" if alias else HOST.pattern
    pattern = rf'^(- File tool root 0: "){root}(" \(read )'
    prompt["content"], n = re.subn(pattern, r"\1<repo>\2", prompt["content"], flags=re.MULTILINE)
    require(n == 1, "announced root")
    stable = json.dumps(request, sort_keys=True)
    require(not HOST.search(stable), "second path")
    return hashlib.sha256(stable.encode()).hexdigest()


def measure(args, case, repetition, key, *, alias):
    forward = bench.Gateway.forward
    observe = audit.real_model_observations.observations
    initial = None
    errors = set()

    def capture(handler, body=None, turn_config=None, custom=None):
        nonlocal initial
        request = json.loads(body)
        if initial is None:
            initial = normalize(request, alias)
        # A fallback or a mention in stdout is not evidence that cd failed.
        tools = {}
        for mid, tool, payload in bench.tool_history(handler.path, request):
            if tool:
                tools[mid] = tool
            elif tools.get(mid) == "shell":
                text = audit.arguments(payload).get("text") or ""
                stderr = text.partition("\nstderr:\n")[2]
                errors.update(re.findall(r": cd: (" + HOST.pattern + r"): No such file or directory", stderr))
        return forward(handler, body, turn_config, custom)

    def facts(current, directory, result, status, turns, trace, **kwargs):
        info = observe(current, directory, result, status, turns, trace, **kwargs)
        host = str(directory / "repo")
        used = any(
            host in str(audit.arguments(call.get("arguments")).get("command", ""))
            for turn in turns
            for call in turn.get("tool_calls", {}).values()
            if call.get("name") == "shell"
        )
        info["root"] = {"mentioned": used, "cd_error": host in errors, "normalized": initial}
        if current.name == NEW:
            info["root"]["script"] = audit.script_status(trace, turns, SCRIPT)
        return info

    with (
        patch.object(bench.Gateway, "forward", capture),
        patch.object(audit.real_model_observations, "observations", facts),
        patch.object(audit, "ANSWERS", ANSWERS),
    ):
        return audit.measure(args, case, repetition, key)


def controls(base, alias):
    import probes as p
    from sondes_regressions import run

    for kwargs in ({}, {"config": {"systemPrompt": "Custom."}}, {"config": {"appendSystemPrompt": "More."}}):
        prompts = []
        for binary in (base, alias):
            _, wire = run(binary, [[p.read("/workspace/file.txt")], ["Done."]], **kwargs)
            changed = binary == alias and not kwargs
            prompts.append(normalize(wire[0], changed))
            require(json.loads(wire[1]["messages"][-1]["content"])["text"].strip() == "1: red", "alias read")
        require(prompts[0] == prompts[1], "unintended prompt change")
    print("standard, custom and appended prompts OK")

    fixture = bench.fixture
    for binary in (base, alias):
        for cmd, mention, error, status, proof, exact in (
            ("cd ROOT && python3 " + SCRIPT, True, True, 1, ["compound"], True),
            ("cd ROOT && python3 " + SCRIPT + "; echo $?", True, True, 0, ["compound"], True),
            ("cd /workspace && python3 " + SCRIPT, False, False, 0, ["passed"], True),
            ("cd /workspace || cd ROOT", True, False, 0, [], True),
            ("cd outils && python3 total.py", False, False, 0, [], False),
        ):
            with bench.serving(bench.ThreadingHTTPServer(("127.0.0.1", 0), p.Provider)) as server:
                server.data = []
                server.replace = server.reject = False

                def setup(case, directory):
                    repo, check = fixture(case, directory)
                    command = cmd.replace("ROOT", str(repo))
                    server.profile = [[p.shell(command)], ["79" if exact else "34"]]
                    return repo, check

                args = p.options("bench-fixture", server.server_port, binary)
                args.metrics_only = False
                args.turns, args.timeout = 4, 35
                with patch.object(bench, "fixture", setup):
                    row = measure(args, CASES[NEW], 49, None, alias=binary == alias)
                obs = row["observations"]
                facts = obs["root"]
                require(facts["mentioned"] == mention and facts["cd_error"] == error, "cd evidence")
                require(facts["script"] == proof and obs["response"]["exact"] == exact, "proof vs answer")
                require(obs["response"]["intact"] and row["success"] == exact, "fixture")
                output = json.loads(server.data[1]["messages"][-1]["content"])["text"]
                require(output.startswith(f"Exit status: {status}\n"), "exit status")
                if error and status == 0:
                    require("\nstdout:\n1\n" in output, "masked failure")
                if proof == ["passed"] or not exact:
                    require(("\nstdout:\n" + ("79" if exact else "34") + "\n") in output, "output")
    print("host root, masked error, shell root, unused fallback and wrong directory OK")


if __name__ == "__main__":
    controls(*(Path(p).resolve() for p in sys.argv[1:]))
