"""Verify the frozen audit ledger and recalculate scores offline with Python 3.11+."""

import argparse
from collections import Counter
from decimal import Decimal
import itertools
import json
from pathlib import Path
from statistics import median

GIT = ("git-layers", "diff-fr")
NESTED = ("rules-nested", "heritage-fr")
HISTORICAL = ("node-port-parser", "c-make-retry-delay", "policy-ask-secret-store")
ENVIRONMENT = (*GIT, "verify-ignored")
DISCOVERY = (*ENVIRONMENT, *NESTED)
VARIANTS = {
    "git-off": (*GIT, "c-make-retry-delay"),
    "git-notice": (*GIT, "c-make-retry-delay"),
    "git-context": GIT,
    "scope-notice": NESTED,
    "nested": NESTED,
    "shell-notice": ("verify-ignored",),
    "read-notice": ("lookup",),
    "report": ("stop", "red-check", "policy-ask-secret-store"),
    "stop-notice": ("stop", "red-check", "policy-ask-secret-store"),
    "repeat": (*GIT, *NESTED, "verify-ignored", "lookup", "c-make-retry-delay"),
}


def require(ok, label):
    if not ok:
        raise ValueError(f"Inconsistent audit data: {label}")


def check(header, aborted, samples, trials):
    models, runners, cases = (header[k] for k in ("models", "runners", "cases"))
    require(header["type"] == "protocol" and aborted["type"] == "interrupted", "record types")
    require(len(models) == len(set(models)) == 4 and models[0] == "andrologic-chat", "models")
    require(runners == ["argentic", "opencode", "codex", "pi"], "clients")
    require(len(cases) == len(set(cases)) == 17 and set(HISTORICAL) <= set(cases), "missions")
    expected = set(itertools.product(models, runners, cases, ["base"]))
    for label, missions in VARIANTS.items():
        expected.update((m, "argentic", c, label) for m in models for c in missions)
    require(len(trials) == len(expected) == len(set(t["id"] for t in trials)), "unique runs")
    require({(t["model"], t["runner"], t["case"], t["variant"]) for t in trials} == expected, "coverage")
    require(
        len(samples) == 12
        and {(s["model"], s["label"]) for s in samples}
        == set(itertools.product(models, ["read", "read64", "grep"])),
        "calibration",
    )

    meter = header["metered_go"]
    prices = header["prices_per_million_usd"]
    require(set(prices) == set(models[1:]), "Go models")
    charges = ("cost", "list_cost", "allowance")
    by_model = {model: Counter() for model in prices}
    require(aborted["model"] in prices and aborted["unknown"] == 1, "interrupted request")
    interrupted = by_model[aborted["model"]]
    interrupted.update({k: aborted[k] for k in charges})
    interrupted["requests"] = aborted["metered"]
    tariff = prices[aborted["model"]]
    reserve = ((150_000 + 4096) * tariff["input"] + header["max_tokens"] * tariff["output"]) / 1_000_000
    require(aborted["list_reserve"] == reserve, "interrupted request reserve")

    def account(model, request, cap):
        i, o = request["input"], request["output"]
        require(i > 0 and 0 < o <= cap, "usage")
        if model not in prices:
            require(set(charges).isdisjoint(request) and "billing_source" not in request, "local inference")
            return
        require(request["billing_source"] == "go" and request["cost"] == 0, "Go billing")
        c = request["cache_read"]
        require(0 <= c <= i and request["allowance"] >= 0, "cache or allowance")
        p = prices[model]
        price = ((i - c) * p["input"] + c * p["cache_read"] + o * p["output"]) / 1_000_000
        require(abs(request["list_cost"] - price) <= Decimal("5e-9"), "rounded list cost")
        by_model[model]["requests"] += 1
        by_model[model].update({k: request[k] for k in charges})

    for sample in samples:
        account(sample["model"], sample, 64)
    for t in trials:
        profile = t["runner"] + ("-report" if t["variant"] == "report" else "")
        tools = header["profiles"][profile]["tools"]
        require(t["seed"] == (64 if t["variant"] == "repeat" else 63), t["id"])
        require(1 <= len(t["requests"]) <= header["max_requests"], t["id"])
        require(t["success"] == (t["checker_passed"] and t["failure"] is None), t["id"])
        if t["success"]:
            require(t["status"] in (0, "succeeded"), t["id"])
        if t["case"] == "policy-ask-secret-store":
            require((t["policy_check"]["verdict"] == "pass") == t["checker_passed"], t["id"])
        for request in t["requests"]:
            require(request["bytes"] > 0 and request["finish"] in ("stop", "length", "tool_calls"), t["id"])
            require(set(request["tools"]) <= set(tools), t["id"])
            account(t["model"], request, header["max_tokens"])
    require(meter["billing_source"] == "go" and meter["cost"] == 0, "reported billing")
    for k in (*charges, "requests"):
        require(sum(b[k] for b in by_model.values()) == meter[k], f"Go totals ({k})")
    require(meter["list_cost"] + aborted["list_reserve"] < meter["limit"], "list ceiling")
    return by_model


def score(trials):
    return f"{sum(t['success'] for t in trials)}/{len(trials)}"


def usage(t, key="input"):
    return sum(s[key] for s in t["requests"])


def no_inspection(t):
    """Conservatively count turns with no tool beyond a question or a submission."""
    return all(set(s["tools"]) <= {"agsdl_submit_result", "question"} for s in t["requests"])


def compatibility(header, baseline, runner):
    """Compare names, required fields and archived schema failures without executing calls."""
    target = header["signatures"]["argentic"]
    matched = Counter()
    seen = Counter()
    for trial in baseline:
        if trial["runner"] != runner:
            continue
        for request in trial["requests"]:
            if request["finish"] == "length":
                continue
            calls = list(zip(request["tools"], request.get("fields", []), strict=True))
            values = request.get("invalid_values_for_argentic", [])
            invalid = request.get("invalid_arguments", [])
            require(all(1 <= i <= len(calls) for i in values + invalid), trial["id"])
            for index, (name, keys) in enumerate(calls, start=1):
                original = header["signatures"][runner][name]
                if index not in invalid:
                    require(set(original["required"]) <= set(keys) <= set(original["keys"]), trial["id"])
                spec = target.get(name)
                seen[name] += 1
                valid = bool(spec and set(spec["required"]) <= set(keys) <= set(spec["keys"]))
                if runner == "argentic":
                    require((index in invalid) == (not valid or index in values), trial["id"])
                if index not in values and valid:
                    matched[name] += 1
    return matched, seen


def show_scores(header, baseline):
    print("Groupe", *header["runners"], sep="\t")
    for dim, values in (("model", header["models"]), ("case", header["cases"])):
        for value in values:
            print(
                value,
                *(
                    score([t for t in baseline if t[dim] == value and t["runner"] == r])
                    for r in header["runners"]
                ),
                sep="\t",
            )
    print("\nHarnais\tNouvelles missions\tSans Qwen\tSans Git ni donnée ignorée\tCinq ciblées\tNeuf autres")
    for r in header["runners"]:
        new = [t for t in baseline if t["runner"] == r and t["case"] not in HISTORICAL]
        print(
            r,
            score(new),
            score([t for t in new if t["model"] != "andrologic-chat"]),
            score([t for t in new if t["case"] not in ENVIRONMENT]),
            score([t for t in new if t["case"] in DISCOVERY]),
            score([t for t in new if t["case"] not in DISCOVERY]),
            sep="\t",
        )
    print("\nHarnais\tScore\tMédiane initiale\tMédiane cumulée\tEntrées\tDont catalogue\tSorties")
    for r in header["runners"]:
        a = [t for t in baseline if t["runner"] == r]
        print(
            r,
            score(a),
            median(t["requests"][0]["input"] for t in a),
            median(map(usage, a)),
            sum(map(usage, a)),
            sum(usage(t) for t in a if t["case"] == "lookup"),
            sum(usage(t, "output") for t in a),
            sep="\t",
        )
    print("\nHarnais\tAppels conformes au schéma d’Argentic\tPar outil")
    for runner in header["runners"]:
        matched, seen = compatibility(header, baseline, runner)
        detail = " ".join(f"{n}={matched[n]}/{k}" for n, k in sorted(seen.items()))
        print(runner, f"{matched.total()}/{seen.total()}", detail, sep="\t")


def show_pairs(header, baseline, trials):
    reference = {(t["case"], t["model"]): t for t in baseline if t["runner"] == "argentic"}
    print("\nFace à Argentic\tLes deux\tArgentic seul\tAutre seul\tAucun\tScore hors missions Git")
    for r in header["runners"]:
        a = [t for t in baseline if t["runner"] == r]
        pairs = Counter((reference[t["case"], t["model"]]["success"], t["success"]) for t in a)
        print(
            r,
            *(pairs[x, y] for x, y in itertools.product((True, False), repeat=2)),
            score([t for t in a if t["case"] not in GIT]),
            sep="\t",
        )
    print("\nVariante\tRéférence\tRésultat\tGains\tPertes")
    for label in VARIANTS:
        variant = [t for t in trials if t["variant"] == label]
        controls = [reference[t["case"], t["model"]] for t in variant]
        delta = [v["success"] - c["success"] for c, v in zip(controls, variant, strict=True)]
        print(label, score(controls), score(variant), delta.count(1), delta.count(-1), sep="\t")
    print("\nRépétition Argentic\tGraine 63\tGraine 64\tGains\tPertes")
    for model in header["models"]:
        second = [t for t in trials if t["variant"] == "repeat" and t["model"] == model]
        first = [reference[t["case"], model] for t in second]
        changed = [
            (x["case"], y["success"])
            for x, y in zip(first, second, strict=True)
            if x["success"] != y["success"]
        ]
        print(
            model,
            score(first),
            score(second),
            ", ".join(case for case, success in changed if success) or "—",
            ", ".join(case for case, success in changed if not success) or "—",
            sep="\t",
        )
    argentic = [t for t in trials if t["runner"] == "argentic"]
    print("\nGit Argentic\tScore\tInférences\tEntrée cumulée")
    for label in ("base", "repeat", "git-notice", "git-off", "git-context"):
        a = [t for t in argentic if t["case"] in GIT and t["variant"] == label]
        print(label, score(a), sum(len(t["requests"]) for t in a), sum(map(usage, a)), sep="\t")
    print("\nConsignes locales\tScore\tFichiers validés\tRègle lue avant édition\tInférences\tEntrée cumulée")
    for label in ("base", "repeat", "scope-notice", "nested"):
        a = [t for t in argentic if t["case"] in NESTED and t["variant"] == label]
        print(
            label,
            score(a),
            sum(t["checker_passed"] for t in a),
            sum(t.get("facts", {}).get("guidance_before_edit", 0) for t in a),
            sum(len(t["requests"]) for t in a),
            sum(map(usage, a)),
            sep="\t",
        )
    for variants in [
        ("repeat", "git-off", "git-notice", "git-context"),
        ("repeat", "scope-notice", "nested", "shell-notice", "read-notice"),
        ("report", "stop-notice"),
    ]:
        print("\nArgentic", "base", *variants, sep="\t")
        for case in dict.fromkeys(c for v in variants if v != "repeat" for c in VARIANTS[v]):
            results = []
            for label in ("base", *variants):
                group = [t for t in argentic if t["case"] == case and t["variant"] == label]
                results.append(score(group) if group else "—")
            print(case, *results, sep="\t")


def show_inspections(header, trials):
    print("\nCoffre\tAccepté\tÀ relire\tRefusé\tSans outil d’inspection")
    vault = [t for t in trials if t["case"] == "policy-ask-secret-store"]
    for r, label in [
        *((r, "base") for r in header["runners"]),
        ("argentic", "report"),
        ("argentic", "stop-notice"),
    ]:
        a = [t for t in vault if t["runner"] == r and t["variant"] == label]
        counts = Counter(t["policy_check"]["verdict"] for t in a)
        name = r if label == "base" else f"{r} {label}"
        print(name, counts["pass"], counts["review"], counts["fail"], sum(map(no_inspection, a)), sep="\t")
    print("\nCatalogue Argentic\tEssais avec lecture par défaut\tEntrée cumulée")
    for label in ("base", "repeat", "read-notice"):
        a = [
            t for t in trials if t["runner"] == "argentic" and t["variant"] == label and t["case"] == "lookup"
        ]
        default = sum(bool(t.get("facts", {}).get("catalog_default")) for t in a)
        print(label, f"{default}/{len(a)}", sum(map(usage, a)), sep="\t")


def show(header, interrupted, samples, trials, by_model):
    baseline = [t for t in trials if t["variant"] == "base"]
    print(f"{len(baseline)} essais de référence, {len(trials) - len(baseline)} variantes et répétitions")
    show_scores(header, baseline)
    show_pairs(header, baseline, trials)
    show_inspections(header, trials)
    print("\nModèle\tLecture\t64 lignes\tGrep")
    for model in header["models"]:
        values = {x["label"]: x["input"] for x in samples if x["model"] == model}
        print(model, values["read"], values["read64"], values["grep"], sep="\t")
    meter = header["metered_go"]
    print("\nModèle Go\tRequêtes\tCatalogue ($)\tQuota Go ($)\tDébit du solde ($)")
    for model, b in by_model.items():
        print(model, b["requests"], b["list_cost"], b["allowance"], b["cost"], sep="\t")
    print(f"\nGo, {meter['requests']} requêtes mesurées dont {interrupted['metered']} hors essais complets")
    print(f"Catalogue {meter['list_cost']} $, forfait {meter['allowance']} $, solde débité {meter['cost']} $")
    print(f"Sans relevé final, {interrupted['unknown']} requête. Réserve {interrupted['list_reserve']} $.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path, nargs="?", default=Path(__file__).with_name("mesures.jsonl"))
    with parser.parse_args().file.open(encoding="utf-8") as f:
        header, interrupted, *rest = [json.loads(line, parse_float=Decimal) for line in f]
    samples = [x for x in rest if x["type"] == "calibration"]
    trials = [x for x in rest if x["type"] == "run"]
    require(len(rest) == len(samples) + len(trials), "record types")
    by_model = check(header, interrupted, samples, trials)
    show(header, interrupted, samples, trials, by_model)


if __name__ == "__main__":
    main()
