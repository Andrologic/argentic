#!/usr/bin/env python3
"""Summarize benchmark JSONL with Wilson intervals and paired task outcomes."""

import argparse
from collections import Counter, defaultdict
from itertools import combinations
import json
from math import sqrt
from pathlib import Path


def interval(accepted, total):
    proportion = accepted / total
    z = 1.959963984540054
    denominator = 1 + z * z / total
    center = (proportion + z * z / (2 * total)) / denominator
    radius = z * sqrt(proportion * (1 - proportion) / total + z * z / (4 * total * total)) / denominator
    return f"{accepted}/{total} [{100 * max(0, center - radius):.1f} %, {100 * min(1, center + radius):.1f} %]"


def display(models, responses, unconfirmed):
    for model in models:
        label = json.dumps(responses[model]) if model in responses else "inconnu"
        unit = "essai" if unconfirmed[model] == 1 else "essais"
        print(f"Modèle déclaré en réponse pour {model} — {label} "
              f"({unconfirmed[model]} {unit} sans identification complète)")
    print()
    print("| Modèle | Harnais | Réussite, IC 95 % | Vérificateur, IC 95 % | Échecs |")
    print("| --- | --- | --- | --- | --- |")
    for model, runners in models.items():
        for runner, attempts in runners.items():
            success = interval(sum(row["success"] for row in attempts.values()), len(attempts))
            checked = interval(sum(row["checker_passed"] for row in attempts.values()), len(attempts))
            failures = Counter(row["failure"] for row in attempts.values() if row["failure"])
            detail = ", ".join(f"{key} {count}" for key, count in sorted(failures.items())) or "0"
            print(f"| {model} | {runner} | {success} | {checked} | {detail} |")

    print("\nChaque cellule appariée donne les succès de A seul, de B seul et le nombre d’égalités.")
    for model, runners in models.items():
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
    for path in args.jsonl:
        with path.open(encoding="utf-8") as file:
            header = {}
            source = object()
            for line in file:
                row = json.loads(line)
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
                replies = [turn for turn in row.get("requests", []) if 200 <= turn.get("status", 0) < 300]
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
    elif not skipped:
        parser.error("no attempts found")


if __name__ == "__main__":
    main()
