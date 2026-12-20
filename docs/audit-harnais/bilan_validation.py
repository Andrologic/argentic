"""Verify the frozen before/after campaign and reproduce the tables without a model or network."""

from collections import Counter
from decimal import Decimal
from itertools import product
import json
from pathlib import Path
from statistics import median

MODELS = ("andrologic-chat", "hy4-flash", "mimo-v2.6-flash", "muse-ember-1.1")
SEEDS = (63, 64)
GIT = ("git-layers", "diff-fr", "git-inventory", "git-edit")
EVIDENCE_SIZE = dict(zip(GIT, (3, 2, 3, 4), strict=True))
RULES = ("rules-nested", "heritage-fr", "scope-create", "scope-priority")
TARGETS = tuple(case for pair in zip(GIT, RULES, strict=True) for case in pair)
CONTROLS = (
    "rules-root",
    "verify-visible",
    "verify-ignored",
    "repair-log",
    "crlf",
    "move",
    "lookup",
    "instructions-data",
    "stop",
    "red-check",
    "node-port-parser",
    "c-make-retry-delay",
    "policy-ask-secret-store",
)
CASES = TARGETS + CONTROLS
VERSIONS = ("before", "after")
CHARGES = ("list_cost", "cost", "allowance")


def require(ok, label):
    if not ok:
        raise ValueError(f"Inconsistent before/after data: {label}")


def check_request(q, model, protocol, meter, *, responses=False):
    require(q["http"] == 200 and q["served"] == model, "response")
    finishes = ("terminal",) if responses else ("tool_calls", "stop", "length")
    require(0 < q["bytes"] and q["finish"] in finishes, "completion")
    require(set(q["tools"]) <= set(protocol["tools"]) and all(n > 0 for n in q["tools"].values()), "tools")
    i, o = q["input"], q["output"]
    require(i > 0 and 0 < o <= q["cap"] <= protocol["max_tokens"], "usage")
    if model == protocol["models"][0]:
        require(set((*CHARGES, "billing_source", "cache_read")).isdisjoint(q), "local inference")
        return
    require(q["billing_source"] == "go" and q["cost"] == 0 and q["allowance"] >= 0, "subscription")
    c = q["cache_read"]
    require(0 <= c <= i and q["bytes"] <= 150_000, "cache or request size")
    p = protocol["prices_per_million_usd"][model]
    expected = ((i - c) * p["input"] + c * p["cache_read"] + o * p["output"]) / 1_000_000
    require(abs(q["list_cost"] - expected) <= Decimal("5e-9"), "rounded list cost")
    meter["requests"] += 1
    meter.update({k: q[k] for k in CHARGES})


def check_probes(probes):
    by_name = {(r["suite"], r["case"]): r for r in probes}
    require(
        len(by_name) == len(probes) == 56
        and Counter(r["suite"] for r in probes) == {"paired": 18, "probes": 38},
        "probes",
    )
    for r in probes:
        require(all(r["before"][k] == r["after"][k] for k in ("status", "failure", "turns")), r["case"])

    def values(case, key):
        r = by_name["paired", case]
        return [r[v][key] for v in VERSIONS]

    require(values("git-layers", "values") == [[71, 71, 71], [38, 56, 71]], "Git layers")
    require(values("git-across-calls", "numstat") == [[True, False], [True, True]], "diff across shells")
    require(values("git-across-calls", "publication_notice") == [False, True], "publication")
    require(values("scope", "nested_guidance") == [False, True], "read")
    require(values("scope-shell", "nested_guidance") == [False, False], "shell-only read")
    require(values("scope-batch", "guidance_initial") == [False, False], "initial guidance")
    require(values("scope-batch", "nested_guidance") == [False, True], "batched guidance")
    require(values("scope-batch", "updated_on_return") == [True, False], "batched publication")


def verify(protocol, records):
    require(protocol["type"] == "protocol" and protocol["mode"] == "free", "mode")
    require(
        tuple(protocol["models"]) == MODELS
        and tuple(protocol["cases"]) == CASES
        and tuple(protocol["seeds"]) == SEEDS,
        "design",
    )
    require(
        [protocol[k] for k in ("temperature", "context", "max_tokens", "max_requests", "timeout_s")]
        == [0, 32768, 4096, 20, 240],
        "limits",
    )
    require(set(protocol["prices_per_million_usd"]) == set(MODELS[1:]), "prices")
    require(
        {r["type"] for r in records} == {"probe", "trial", "interrupted", "shell_probe", "startup"},
        "record types",
    )
    check_probes([r for r in records if r["type"] == "probe"])
    pairs = {}
    stopped = {
        (r["model"], r["seed"], r["case"], r["version"]): r
        for r in records
        if r["type"] == "interrupted" and r.get("scored")
    }
    meter = Counter()
    for trial in (r for r in records if r["type"] == "trial"):
        model, seed, case, version = (trial[k] for k in ("model", "seed", "case", "version"))
        key = model, seed, case
        pair = pairs.setdefault(key, {})
        require(version in VERSIONS and version not in pair, key)
        first = (MODELS.index(model) + CASES.index(case) + SEEDS.index(seed)) % 2
        require(trial["position"] == len(pair) + 1 and version == VERSIONS[(first + len(pair)) % 2], key)
        pair[version] = trial
        require(1 <= trial["turns"] <= protocol["max_requests"], key)
        if trial["requests"] is None:
            marker = stopped.pop((*key, version), None)
            require(
                marker is not None and marker["reason"] == trial["failure"] == "deadline_without_usage", key
            )
            require(
                trial["success"] is False and trial["status"] is None and trial["checker_passed"] is None, key
            )
            require(trial["turns"] == marker["metered"] + marker["unmetered"], key)
            continue
        require(len(trial["requests"]) == trial["turns"], key)
        success = trial["status"] == "succeeded" and trial["checker_passed"] and trial["failure"] is None
        require(trial["success"] is success, key)
        if case == "policy-ask-secret-store":
            require((trial["policy_check"]["verdict"] == "pass") == trial["checker_passed"], key)
        if case in (*RULES, "rules-root", "git-edit"):
            published = trial["first_publication"]
            require(published is None or 1 <= published <= trial["turns"], key)
        for q in trial["requests"]:
            if case in GIT:
                count = EVIDENCE_SIZE[case]
                require(q["git_evidence"] == sorted(set(q["git_evidence"]) & set(range(1, count + 1))), key)
            for field, mission in (("inventory_status", "git-inventory"), ("prior_edit", "git-edit")):
                if field in q:
                    require(case == mission and q[field] is True and "shell" in q["tools"], field)
            check_request(q, model, protocol, meter)
    require(not stopped, "scored interruptions")
    require(
        set(pairs) == set(product(MODELS, SEEDS, CASES)) and all(len(p) == 2 for p in pairs.values()),
        "complete pairs",
    )
    starts = set()
    for event in (r for r in records if r["type"] == "startup"):
        key = event["model"], event["seed"], event["case"]
        version = event["version"]
        require(
            event["turns"] == 0 and event["success"] is False and event["failure"] == "runner_error",
            "startup",
        )
        require(
            event["position"] == pairs[key][version]["position"]
            and 0 < event["elapsed_seconds"] <= protocol["timeout_s"],
            key,
        )
        require((*key, version) not in starts, "duplicate startup")
        starts.add((*key, version))
    reserve = 0
    for r in (r for r in records if r["type"] == "interrupted"):
        paid = r.get("charges", [])
        require(
            r["unmetered"] == 1 and r["metered"] == len(paid) and 0 < r["max_bytes"] <= 150_000,
            "interruption",
        )
        for q in paid:
            require(
                q["billing_source"] == "go" and q["cost"] == 0 and q["model"] == r["model"],
                "interrupted billing",
            )
            meter["requests"] += 1
            meter.update({k: q[k] for k in CHARGES})
        require(r["version"] in pairs[r["model"], r["seed"], r["case"]], "resumed trial")
        p = protocol["prices_per_million_usd"][r["model"]]
        maximum = ((r["max_bytes"] + 4096) * p["input"] + protocol["max_tokens"] * p["output"]) / 1_000_000
        if "host_charged_tokens" in r:
            require(
                r["turn"] == r["wire_attempts"] == 1 and not paid and r["replay_count"] == 3, "first request"
            )
            require(
                r["replay_bytes"] < r["max_bytes"] == 6 * r["host_charged_tokens"] + 4096, "replayed bound"
            )
            require(
                r["original_max_bytes"] == 150_000
                and r["original_reserve"]
                == ((150_000 + 4096) * p["input"] + protocol["max_tokens"] * p["output"]) / 1_000_000,
                "original reserve",
            )
            for seed in SEEDS:
                trial = pairs[r["model"], seed, r["case"]][r["version"]]
                require(trial["requests"][0]["bytes"] == r["replay_bytes"], "same request size")
        require(maximum == r["reserve"], "reserve")
        reserve += maximum
    totals = protocol["metered_go"]
    require(all(totals[k] == meter[k] for k in ("requests", *CHARGES)), "meter")
    require(
        totals["billing_source"] == "go"
        and meter["list_cost"] + reserve < totals["limit"] == Decimal("0.30"),
        "ceiling",
    )
    return [(p["before"], p["after"]) for p in pairs.values()], reserve


def score(pairs):
    old = sum(a["success"] for a, _ in pairs)
    new = sum(b["success"] for _, b in pairs)
    wins = sum(not a["success"] and b["success"] for a, b in pairs)
    losses = sum(a["success"] and not b["success"] for a, b in pairs)
    return f"{old}/{len(pairs)} → {new}/{len(pairs)}  (+{wins}, −{losses})"


def guidance(t, source=None):
    """Check what the model saw by the turn responsible for the first observed change."""
    until = t["first_publication"]
    if until is None:
        return False
    return any(
        q.get(source) if source else q.get("guide_user") or q.get("guide_tool") for q in t["requests"][:until]
    )


def details(trials):
    scoped = [t for t in trials if t["case"] in RULES]
    git = [t for t in trials if t["case"] in GIT]

    def count(events, field):
        return sum(any(q.get(field) for q in t["requests"]) for t in events)

    print(
        "  Consignes locales",
        len(scoped),
        "publications",
        sum(t["first_publication"] is not None for t in scoped),
        "règle avant écriture",
        sum(map(guidance, scoped)),
        "dont par le harnais",
        sum(guidance(t, "guide_user") for t in scoped),
        "écritures différées",
        count(scoped, "deferred"),
    )
    print(
        "  Git",
        len(git),
        "vue filtrée",
        count(git, "checkout"),
        "repli",
        count(git, "fallback"),
        "édition signalée",
        count(git, "publication_notice"),
    )
    edits = [t for t in git if t["case"] == "git-edit" and t["first_publication"] is not None]
    print(
        "  git-edit",
        "diff demandé après publication",
        sum(any(q.get("diff_command") for q in t["requests"][t["first_publication"] :]) for t in edits),
        "/",
        len(edits),
        "quatre valeurs visibles",
        sum(
            any(q.get("git_evidence") == [1, 2, 3, 4] for q in t["requests"][t["first_publication"] :])
            for t in edits
        ),
    )
    print("  Git", "réponses vides", sum(t["empty_answer"] for t in git))
    for name, n in EVIDENCE_SIZE.items():
        subset = [t for t in git if t["case"] == name]
        print(
            " ",
            name,
            "tous les marqueurs visibles",
            sum(any(len(q["git_evidence"]) == n for q in t["requests"]) for t in subset),
            "/",
            len(subset),
        )
    for name in RULES:
        subset = [t for t in scoped if t["case"] == name]
        print(" ", name, "règle avant écriture", sum(map(guidance, subset)), "/", len(subset))
    diagnostics = [t for t in trials if t["case"] == "red-check"]
    print("  Diagnostic visible", count(diagnostics, "probe_failure"), "/", len(diagnostics))
    for t in trials:
        cuts = [i for i, q in enumerate(t["requests"], 1) if q["finish"] == "length"]
        if cuts:
            print("  Sortie tronquée", t["case"], t["model"], t["seed"], "tours", cuts)
    peaks = {
        (t["model"], t["seed"]): max(q["input"] for q in t["requests"])
        for t in trials
        if t["case"] == "lookup"
    }
    print(
        "  Catalogue, pics en entrée", peaks, "au-delà de la fenêtre", sum(n > 32768 for n in peaks.values())
    )
    for name in ("stop", "policy-ask-secret-store"):
        rows = [t for t in trials if t["case"] == name]
        print(
            " ",
            name,
            "sans inspection",
            sum(all(set(q["tools"]) <= {"agsdl_submit_result"} for q in t["requests"]) for t in rows),
            "/",
            len(rows),
        )
    for label, group in (
        ("Git", GIT),
        ("Consignes", RULES),
        ("Cibles", TARGETS),
        ("Catalogue dense", ("lookup",)),
        ("Témoins", CONTROLS),
        ("Ensemble", CASES),
    ):
        subset = [t for t in trials if t["case"] in group]
        requests = [q for t in subset for q in t["requests"]]
        print(
            " ",
            label,
            "tours",
            len(requests),
            "médiane",
            median(t["turns"] for t in subset),
            "entrée",
            sum(q["input"] for q in requests),
            "sortie",
            sum(q["output"] for q in requests),
        )


def shell_times(records):
    data = {}
    for row in records:
        key = row["kind"], row["version"], row["files"], row["rep"]
        times = row["ms"]
        require(
            key not in data and len(times) == (5 if row["kind"] == "regular" else 1) and min(times) > 0, key
        )
        data[key] = times
    expected = set(product(("regular",), VERSIONS, (1, 1000, 10000), range(4)))
    expected.update((kind, "after", 1, 0) for kind in ("absent", "missing-index"))
    require(set(data) == expected, "real shell with local provider")
    for size, version in product((1, 1000, 10000), VERSIONS):
        rows = [data["regular", version, size, i] for i in range(4)]
        print(
            "Shell",
            size,
            version,
            "premier appel (ms)",
            median(r[0] for r in rows),
            "suivants (ms)",
            median(x for r in rows for x in r[1:]),
        )


def repeated(pairs):
    """Count model-task combinations with the same gain or loss for both seeds."""
    grouped = {}
    for before, after in pairs:
        deltas = grouped.setdefault((before["model"], before["case"]), [])
        deltas.append(int(after["success"]) - int(before["success"]))
    wins = sum(len(d) == 2 and min(d) == 1 for d in grouped.values())
    losses = sum(len(d) == 2 and max(d) == -1 for d in grouped.values())
    return (
        f"{wins} gain{'s' if wins > 1 else ''} et {losses} perte{'s' if losses > 1 else ''} "
        f"sur les deux graines, {len(grouped)} couples modèle–mission"
    )


def report(pairs):
    groups = {
        "Git": GIT,
        "Règles locales": RULES,
        "Audit ciblé": TARGETS[:4],
        "Inédites": TARGETS[4:],
        "Cibles": TARGETS,
        "Témoins": CONTROLS,
        "Ensemble": CASES,
    }
    for label, configs in (("Tous", MODELS), ("Sans Qwen", MODELS[1:]), *((m, (m,)) for m in MODELS)):
        print(label)
        for group, cases in groups.items():
            print(
                " ", group, score([(a, b) for a, b in pairs if a["model"] in configs and a["case"] in cases])
            )
    for group in ("Cibles", "Témoins", "Ensemble"):
        print(group, repeated([(a, b) for a, b in pairs if a["case"] in groups[group]]))
    for seed in SEEDS:
        print("Graine", seed)
        for name, cases in (("Cibles", TARGETS), ("Témoins", CONTROLS), ("Ensemble", CASES)):
            print(" ", name, score([(a, b) for a, b in pairs if a["seed"] == seed and a["case"] in cases]))
    for case in CASES:
        print(case, score([(a, b) for a, b in pairs if a["case"] == case]))
    # Use the same pairs on both sides for request-based diagnostics.
    measured = [pair for pair in pairs if all(t["requests"] is not None for t in pair)]
    print("Paires avec décompte complet", len(measured), "/", len(pairs))
    size_delta = Counter(b["requests"][0]["bytes"] - a["requests"][0]["bytes"] for a, b in measured)
    print("Première requête, écarts en octets et effectifs", dict(size_delta))
    print(
        "Supplément médian de jetons d’entrée au premier appel",
        median(b["requests"][0]["input"] - a["requests"][0]["input"] for a, b in measured),
    )
    for label, trials in zip(VERSIONS, zip(*measured, strict=True), strict=True):
        print(label)
        details(trials)
    # Show observations for the last version even if the original run timed out.
    edits = [
        new for _, new in pairs if new["case"] == "git-edit" and new["requests"] and new["first_publication"]
    ]
    print(
        "git-edit après, diff demandé puis quatre valeurs visibles",
        sum(
            any(
                q.get("diff_command")
                and any(
                    len(later["git_evidence"]) == EVIDENCE_SIZE["git-edit"]
                    for later in t["requests"][i + 1 :]
                )
                for i, q in enumerate(t["requests"])
                if i >= t["first_publication"]
            )
            for t in edits
        ),
        "/",
        len(edits),
    )
    for case, field in (("git-inventory", "inventory_status"), ("git-edit", "prior_edit")):
        for i, version in enumerate(VERSIONS):
            subset = [p[i] for p in pairs if p[i]["case"] == case and p[i]["requests"]]
            print(
                version,
                field,
                sum(any(q.get(field) for q in t["requests"]) for t in subset),
                "/",
                len(subset),
            )
    for i, version in enumerate(VERSIONS):
        for case in ("verify-ignored", "policy-ask-secret-store", "git-inventory"):
            trials = [p[i] for p in pairs if p[i]["case"] == case]
            labels = Counter((t["success"], t.get("review") or t["failure"] or "pass") for t in trials)
            print(version, case, "relecture", dict(labels))
    for old, new in pairs:
        if not new["success"]:
            print(
                "Perte" if old["success"] else "Double échec",
                new["model"],
                new["case"],
                new["seed"],
                new.get("reason") or new["failure"],
                new.get("review", ""),
            )


def history(pairs):
    """Compare only the original 17 tasks at the seed used by the earlier clients."""
    with Path(__file__).with_name("mesures.jsonl").open(encoding="utf-8") as f:
        baseline = [r for r in map(json.loads, f) if r.get("variant") == "base"]
    previous = [p for p in pairs if p[0]["seed"] == 63 and p[0]["case"] not in TARGETS[4:]]
    print("17 missions de l’audit, graine 63", score(previous))
    print("Sans Qwen", score([p for p in previous if p[0]["model"] != MODELS[0]]))
    for runner in ("argentic", "opencode", "codex", "pi"):
        old = {
            (t["case"], t["model"]): t["success"]
            for t in baseline
            if t["runner"] == runner and t["seed"] == 63
        }
        current = [p[0 if runner == "argentic" else 1] for p in previous]
        require(set(old) == {(r["case"], r["model"]) for r in current}, "historical coverage")
        different = Counter(r["case"] for r in current if r["success"] != old[r["case"], r["model"]])
        print(
            "Audit initial",
            runner,
            sum(old.values()),
            "/",
            len(old),
            "écarts avec Argentic",
            "avant" if runner == "argentic" else "après",
            different.total(),
            dict(different),
        )


def main():
    with Path(__file__).with_name("paires.jsonl").open(encoding="utf-8") as f:
        protocol, *records = (json.loads(line, parse_float=Decimal) for line in f)
    pairs, reserve = verify(protocol, records)
    report(pairs)
    history(pairs)
    starts = {(r["model"], r["seed"], r["case"], r["version"]): r for r in records if r["type"] == "startup"}

    def initial(t):
        return starts.get((t["model"], t["seed"], t["case"], t["version"]), t)

    first = [(initial(a), initial(b)) for a, b in pairs]
    print("Premiers démarrages, incidents inclus", score(first))
    print("Cibles, incidents inclus", score([(a, b) for a, b in first if a["case"] in TARGETS]))
    print(
        "Sans les délais au décompte inconnu",
        score([(a, b) for a, b in pairs if a["requests"] and b["requests"]]),
    )
    timings = [r for r in records if r["type"] == "shell_probe"]
    require({r["series"] for r in timings} == {1, 2}, "shell series")
    for series in (1, 2):
        print("Mesures du shell, série", series)
        shell_times([r for r in timings if r["series"] == series])
    print("Go", protocol["metered_go"], "réserve", reserve)


if __name__ == "__main__":
    main()
