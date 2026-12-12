"""Reconcile per-attempt provider counters without imputing missing usage."""


def counter(value):
    return type(value) is int and value >= 0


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
