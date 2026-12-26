#!/usr/bin/env python3
"""Summarize benchmark JSONL with Wilson intervals and paired task outcomes."""

import argparse
from collections import Counter, defaultdict
from itertools import combinations
import json
from math import sqrt
from pathlib import Path

from real_model_usage import counter, request_usage


def interval(accepted, total):
    if not total:
        return "—"
    proportion = accepted / total
    z = 1.959963984540054
    denominator = 1 + z * z / total
    center = (proportion + z * z / (2 * total)) / denominator
    radius = z * sqrt(proportion * (1 - proportion) / total + z * z / (4 * total * total)) / denominator
    return f"{accepted}/{total} [{100 * max(0, center - radius):.1f} %, {100 * min(1, center + radius):.1f} %]"


def http_success(status):
    return counter(status) and 200 <= status < 300


def trial_usage(row):
    """Prefer a full request trace. Older filtered runs may have only totals."""
    statuses = row.get("http_statuses")
    if "requests" in row:
        requests = row["requests"]
        usage = request_usage(requests)
        if usage["turns"] == row.get("turns", usage["turns"]):
            statuses = [r.get("status") for r in requests if r.get("counted", True)]
            row = usage
    turns = row.get("turns")
    tokens = row.get("tokens") or {}
    missing = row.get("incomplete_requests")
    metered = successes = absent = None
    if counter(turns):
        if isinstance(statuses, list) and len(statuses) == turns:
            successes = sum(map(http_success, statuses))
            absent = statuses.count(None)
        if all(counter(tokens.get(k)) for k in ("input", "output")) or not turns:
            metered = turns
        elif isinstance(missing, list) and 0 < len(missing) <= turns:
            metered = turns - len(missing)
    return {"turns": turns, "successes": successes, "absent": absent, "metered": metered,
            "exact": tokens, "partial": row.get("observed_tokens") or {}}


def usage_cells(attempts):
    trials = [trial_usage(row) for row in attempts]

    def count(key):
        values = [trial[key] for trial in trials]
        return sum(values) if all(map(counter, values)) else "—"

    def total(key):
        complete = True
        values = []
        for trial in trials:
            if trial["turns"] == 0:
                continue
            value = trial["exact"].get(key)
            if not counter(value):
                complete = False
                value = trial["partial"].get(key)
            if counter(value):
                values.append(value)
        if not values:
            return "—"
        return ("" if complete else "≥ ") + str(sum(values))

    return [count("turns"), count("successes"), count("absent"), count("metered"),
            total("input"), total("output")]


def verification_cells(attempts):
    """Count verification observations without inferring execution from a receipt."""
    final = Counter()
    observed = Counter()
    receipts = Counter()
    ambiguous = 0
    for row in attempts.values():
        verification = (row.get("observations") or {}).get("verification")
        if not isinstance(verification, dict):
            continue
        calls = verification.get("calls")
        final_call = calls[-1] if isinstance(calls, list) and calls else "unwitnessed"
        if not isinstance(final_call, str):
            final_call = "unknown"
        final[final_call] += 1
        evidence = verification.get("evidence")
        observed[evidence if isinstance(evidence, str) else "unknown"] += 1
        receipt = verification.get("receipt_current")
        # Legacy False combines unavailable, malformed and outdated receipts.
        state = verification.get("receipt_state")
        if not state:
            state = "current" if receipt is True else "not_current" if receipt is False else "unknown"
        receipts[state] += 1
        if (final_call in ("unobserved", "compound", "unconfirmed", "unwitnessed", "unknown")
                or evidence in (None, "review", "unknown", "unwitnessed")):
            ambiguous += 1

    if not final:
        return None

    def cells(counts):
        return ", ".join(f"{key} {counts[key]}" for key in sorted(counts) if counts[key]) or "0"

    return cells(final), cells(observed), cells(receipts), ambiguous


def display_verifications(groups):
    verification_rows = []
    for model, runners in groups.items():
        for runner, attempts in runners.items():
            cells = verification_cells(attempts)
            if cells is None:
                continue
            final, observed, receipts, ambiguous = cells
            verification_rows.append(f"| {model} | {runner} | {final} | {observed} | {receipts} | {ambiguous} |")
    if verification_rows:
        print("\nVérifications instrumentées sur les essais retenus. Le reçu décrit l’état final des fichiers.\n")
        print("| Modèle | Harnais ou variante | Dernier appel observé | Résultat d’observation | Actualité du reçu | Preuves ambiguës/inconnues |")
        print("| --- | --- | --- | --- | --- | ---: |")
        print(*verification_rows, sep="\n")


def audit_verifications(path, rows):
    """Report only instrumented trials, keeping archival arms separate."""
    groups = defaultdict(lambda: defaultdict(dict))
    for line, raw in enumerate(rows, 2):
        if raw.get("type") != "trial":
            continue
        trial = raw.get("live", raw)
        if trial.get("verdict") == "invalid" or not (trial.get("observations") or {}).get("verification"):
            continue
        labels = {key: raw[key] for key in ("experiment", "version", "arm", "phase") if key in raw}
        variant = " · ".join(f"{key}={value}" if len(labels) > 1 else str(value)
                             for key, value in labels.items())
        groups[raw["model"]][variant or "live"][line] = trial
    print(f"\nArchive {path.name} — observations historiques, sans requalification des prérequis.")
    if groups:
        display_verifications(groups)
    else:
        print("Aucune vérification instrumentée.")


def display(models, responses, unconfirmed):
    for model in models:
        label = json.dumps(responses[model]) if model in responses else "inconnu"
        unit = "essai" if unconfirmed[model] == 1 else "essais"
        print(f"Modèle déclaré en réponse pour {model} — {label} "
              f"({unconfirmed[model]} {unit} sans identification complète)")
    print()
    # Keep every request in usage totals, but only compare trials with valid inputs.
    eligible = defaultdict(dict)
    invalid = Counter()
    for model, runners in models.items():
        for runner, attempts in runners.items():
            eligible[model][runner] = {}
            for key, row in attempts.items():
                if row.get("verdict") == "invalid":
                    invalid[model, runner, row["failure"]] += 1
                else:
                    eligible[model][runner][key] = row
    if invalid:
        print("Essais invalides exclus des scores et des paires.\n")
        for (model, runner, reason), count in sorted(invalid.items()):
            print(f"- {model} · {runner} · {reason} × {count}")
        print()
    scores = []
    for model, runners in eligible.items():
        for runner, attempts in runners.items():
            answers = [(row["success"], check["success"]) for row in attempts.values()
                       if (check := (row.get("observations") or {}).get("answer_check")) is not None]
            if not answers:
                continue
            known = [(old, new) for old, new in answers if new is not None]
            historical = sum(old for old, _ in known)
            accepted = sum(new for _, new in known)
            gains = sum(new and not old for old, new in known)
            losses = sum(old and not new for old, new in known)
            comparison = f"{accepted}/{len(known)} | {historical}/{len(known)}" if known else "— | —"
            scores.append(f"| {model} | {runner} | {comparison} | {gains} | {losses} | {len(answers) - len(known)} |")
    if scores:
        print("Réponses demandées, sur les mêmes essais mesurables.\n")
        print("| Modèle | Harnais | Canal attendu | Historique | Gains | Pertes | Inconnues |")
        print("| --- | --- | ---: | ---: | ---: | ---: | ---: |")
        print(*scores, sep="\n")
        print("\nScore historique sur les essais valides.\n")
    print("| Modèle | Harnais | Réussite, IC 95 % | Vérificateur, IC 95 % | Échecs |")
    print("| --- | --- | --- | --- | --- |")
    for model, runners in eligible.items():
        for runner, attempts in runners.items():
            success = interval(sum(row["success"] for row in attempts.values()), len(attempts))
            checked = interval(sum(row["checker_passed"] for row in attempts.values()), len(attempts))
            failures = Counter(row["failure"] for row in attempts.values() if row["failure"])
            detail = ", ".join(f"{key} {count}" for key, count in sorted(failures.items())) or "0"
            print(f"| {model} | {runner} | {success} | {checked} | {detail} |")

    display_verifications(eligible)

    print("\n| Modèle | Harnais | Requêtes comptées | HTTP 2xx | Sans statut | Usage complet | Jetons d’entrée | Jetons de sortie |")
    print("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for model, runners in models.items():
        for runner, attempts in runners.items():
            usage = " | ".join(map(str, usage_cells(attempts.values())))
            print(f"| {model} | {runner} | {usage} |")
    print("\nLe signe ≥ indique un minimum observé. Un tiret indique une donnée indisponible.")
    if not any(len(runners) > 1 for runners in eligible.values()):
        return
    print("\nChaque cellule appariée donne les succès de A seul, de B seul et le nombre d’égalités.")
    for model, runners in eligible.items():
        for (name_a, a), (name_b, b) in combinations(runners.items(), 2):
            by_case = defaultdict(list)
            for key in sorted(a.keys() & b.keys()):
                by_case[key[0]].append((a[key], b[key]))
            if not by_case:
                continue
            print(f"\n**{model} · {name_a} (A) / {name_b} (B)**\n")
            print("| Tâche | Paires | Réussite A/B/égalités | Vérificateur A/B/égalités |")
            print("| --- | ---: | ---: | ---: |")
            for case, pairs in by_case.items():
                counts = []
                for metric in ("success", "checker_passed"):
                    deltas = Counter(int(left[metric]) - int(right[metric]) for left, right in pairs)
                    counts.append(f"{deltas[1]}/{deltas[-1]}/{deltas[0]}")
                print(f"| {case} | {len(pairs)} | {counts[0]} | {counts[1]} |")


def campaign_identity(header, runner, source):
    settings = {key: value for key, value in header.items() if key != "binaries_sha256"}
    binary = header.get("binaries_sha256", {}).get(runner)
    required = ("revision", "model", "protocol", "bench_sha256", "fixtures_sha256",
                "chat_bridge_sha256", "context", "turns", "timeout", "output_tokens",
                "upstream_kind", "relay_mode")
    # An explicit null records a disabled option. A missing key says nothing.
    options = ("reasoning_effort", "reasoning_replay", "argentic_chat_options",
               "rust_sysroot_sha256", "pytest_dir_sha256")
    if (binary and (settings.get("environment") or settings.get("platform"))
            and all(settings.get(key) for key in required)
            and all(key in settings for key in options)):
        return settings, binary
    # Summarize legacy data within one section and runner only.
    return (source, runner), binary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jsonl", nargs="+", type=Path)
    args = parser.parse_args()
    models = defaultdict(lambda: defaultdict(dict))
    skipped = Counter()
    settings = {}
    binaries = {}
    responses = {}
    unconfirmed = Counter()
    archives = 0
    for path in args.jsonl:
        with path.open(encoding="utf-8") as file:
            header = {}
            source = object()
            rows = map(json.loads, file)
            for row in rows:
                if row.get("type") == "protocol" and "case" not in row:
                    audit_verifications(path, rows)
                    archives += 1
                    break
                if "case" not in row:
                    header = row
                    source = object()
                    continue
                if row.get("skipped"):
                    skipped[row["reason"]] += 1
                    continue
                model, runner = row["model"], row["runner"]
                if header.get("model", model) != model:
                    parser.error(f"{path}: result model differs from campaign header")
                shared, binary = campaign_identity(header, runner, source)
                if settings.setdefault(model, shared) != shared:
                    parser.error(f"{path}: incompatible campaign settings for {model}")
                if binaries.setdefault((model, runner), binary) != binary:
                    parser.error(f"{path}: incompatible binary for {model} {runner}")
                # Check the whole alias across retries, tasks, files and runners.
                # Missing observations never remove failed attempts from the score.
                replies = [turn for turn in row.get("requests", []) if http_success(turn.get("status"))]
                complete = bool(replies)
                for turn in replies:
                    label = turn.get("response_model")
                    if turn.get("response_model_changed"):
                        parser.error(f"{path}: incompatible response models in one request for {model}")
                    if not isinstance(label, str) or not label.strip():
                        complete = False
                    elif responses.setdefault(model, label) != label:
                        parser.error(f"{path}: incompatible response models for {model}")
                if not complete:
                    unconfirmed[model] += 1
                attempts = models[model][runner]
                key = (row["case"], row["repetition"])
                if key in attempts:
                    parser.error(f"duplicate result: {row['model']} {row['runner']} {key}")
                attempts[key] = row
    for reason, count in sorted(skipped.items()):
        print(f"Essais ignorés ({reason}) : {count}")
    if models:
        display(models, responses, unconfirmed)
    elif not skipped and not archives:
        parser.error("no attempts found")


if __name__ == "__main__":
    main()
