"""Reconcile per-attempt provider counters without imputing missing usage."""


# Only report fixed categories. Never persist arbitrary tool names from model output.
BENCH_TOOLS = frozenset(("read", "list", "glob", "grep", "write", "edit", "apply_patch",
                         "shell", "agsdl_submit_result"))


def counter(value):
    return type(value) is int and value >= 0


def request_metrics(request):
    """Keep provenance, latency and accounting without tool payloads or error bodies."""
    fields = ("counted", "http_retry", "status", "response_model", "response_model_changed",
              "request_bytes", "started_ms", "headers_ms", "first_data_ms", "elapsed_ms",
              "output_limit_exceeded", "unmetered_output")
    metrics = {key: request[key] for key in fields if key in request}
    if "provider_error" in request:
        metrics["provider_error"] = bool(request["provider_error"])
    if request.get("tool_choice") == {"type": "function", "function": {"name": "agsdl_submit_result"}}:
        metrics["named_submission"] = True
    counts = {}
    for call in request.get("tool_calls", {}).values():
        name = call.get("name")
        category = name if isinstance(name, str) and name in BENCH_TOOLS else "other"
        counts[category] = counts.get(category, 0) + 1
    if counts:
        metrics["tool_counts"] = counts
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
