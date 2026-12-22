"""Reconcile per-attempt provider counters without imputing missing usage."""

import json


# Only report fixed categories. Never persist arbitrary tool names from model output.
BENCH_TOOLS = frozenset(("read", "list", "glob", "grep", "write", "edit", "apply_patch",
                         "shell", "shell_output", "agsdl_submit_result"))
BENCH_FIELDS = {
    "grep": ("cursor", "next_cursor", "offset", "include", "glob"),
    "edit": ("old_text", "new_text", "old_string", "new_string", "oldString", "newString"),
    "apply_patch": ("patch_text", "input"),
}


def counter(value):
    return type(value) is int and value >= 0


def request_metrics(request):
    """Keep provenance, latency and accounting without tool payloads or error bodies."""
    fields = ("counted", "http_retry", "status", "response_model", "response_model_changed",
              "request_bytes", "started_ms", "headers_ms", "first_data_ms", "elapsed_ms",
              "output_limit_exceeded", "unmetered_output")
    metrics = {key: request[key] for key in fields if key in request}
    # Pair trials on the sampling seed actually sent to the provider.
    seed = request.get("request_shape", {}).get("sampling", {}).get("seed")
    if type(seed) is int and -(2**63) <= seed < 2**63:
        metrics["seed"] = seed
    if type(request.get("shell_output_offered")) is bool:
        metrics["shell_output_offered"] = request["shell_output_offered"]
    if "provider_error" in request:
        metrics["provider_error"] = bool(request["provider_error"])
    if request.get("tool_choice") == {"type": "function", "function": {"name": "agsdl_submit_result"}}:
        metrics["named_submission"] = True
    counts, fields, boundaries = {}, {}, {}
    for call in request.get("tool_calls", {}).values():
        name = call.get("name")
        category = name if isinstance(name, str) and name in BENCH_TOOLS else "other"
        counts[category] = counts.get(category, 0) + 1
        if category not in BENCH_FIELDS:
            continue
        arguments = call.get("arguments")
        if isinstance(arguments, str):
            try:
                arguments = json.loads(arguments)
            except (ValueError, RecursionError):
                continue
        if isinstance(arguments, dict):
            if category == "apply_patch" and isinstance(arguments.get("patch_text"), str):
                patch = arguments["patch_text"].strip("\r\n")
                begin = patch.partition("\n")[0].removesuffix("\r") == "*** Begin Patch"
                end = patch.rpartition("\n")[2] == "*** End Patch"
                label = {
                    (True, True): "both", (False, False): "missing_both",
                    (True, False): "missing_end", (False, True): "missing_begin",
                }[begin, end]
                boundaries[label] = boundaries.get(label, 0) + 1
            for key in BENCH_FIELDS[category]:
                if key in arguments:
                    label = f"{category}.{key}"
                    fields[label] = fields.get(label, 0) + 1
    if counts:
        metrics["tool_counts"] = counts
    if fields:
        metrics["field_counts"] = fields
    if boundaries:
        metrics["patch_boundaries"] = boundaries
    usage = request.get("usage")
    if isinstance(usage, dict):
        metrics["usage"] = {key: usage[key] if counter(usage.get(key)) else None
                            for key in ("input", "output")}
    return metrics


def request_usage(requests):
    """Keep the original all-or-nothing totals and any observable lower bounds."""
    turns = 0
    missing = []
    totals = {"input": None, "output": None}
    complete = {"input": True, "output": True}
    for index, request in enumerate(requests, 1):
        if not request.get("counted", True):
            continue
        turns += 1
        usage = request.get("usage")
        for key in totals:
            value = usage.get(key) if isinstance(usage, dict) else None
            if counter(value):
                totals[key] = (totals[key] or 0) + value
            else:
                complete[key] = False
                if not missing or missing[-1] != index:
                    missing.append(index)
    result = {"turns": turns, "tokens": {k: v if complete[k] else None for k, v in totals.items()}}
    if missing:
        result.update(observed_tokens=totals, incomplete_requests=missing)
    return result
