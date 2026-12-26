"""Offline summaries of the frozen short-command panel. No client dependencies."""

from itertools import product
from math import comb, fsum, isfinite

from score import quantile

CASES = ("routine", "syntax", "compact", "mutation")
ARMS = ("before", "after", "pi", "opencode")
REPS = range(1, 6)
TOTALS = ("requests", "poll_only", "uncached")


def index(rows):
    expected = set(product(CASES, ARMS, REPS))
    data = {}
    if not isinstance(rows, list):
        raise TypeError("expected a list of observations")
    for row in rows:
        if not isinstance(row, dict) or not (
            type(row.get("case")) is str
            and type(row.get("arm")) is str
            and type(row.get("rep")) is int
            and type(row.get("success")) is bool
            and type(row.get("timeout")) is bool
            and not (row["timeout"] and row["success"])
            and all(type(row.get(k)) is int for k in ("ms", *TOTALS))
            and row["ms"] > 0
            and 1 <= row["requests"] <= 8
            and 0 <= row["poll_only"] <= row["requests"] - int(row["success"])
            and row["uncached"] >= 0
            and type(row.get("usd")) is float
            and isfinite(row["usd"])
            and row["usd"] >= 0
        ):
            raise ValueError("invalid observation")
        key = row["case"], row["arm"], row["rep"]
        if key not in expected:
            raise ValueError("duplicate or unexpected observation")
        expected.remove(key)
        data[key] = row
    if expected:
        raise ValueError("incomplete panel")
    return data


def totals(groups):
    rows = [r for group in groups for r in group]
    hits = [sum(r["success"] for r in group) for group in groups]
    passed = sum(hits)
    usd = fsum(r["usd"] for r in rows)
    return {
        "attempts": len(rows),
        "successes": passed,
        "pass@1": passed / len(rows),
        "pass^3": sum(comb(n, 3) for n in hits) / (comb(len(REPS), 3) * len(hits)),
        "timeouts": sum(r["timeout"] for r in rows),
        "usd": usd,
        "usd_per_success": usd / passed if passed else None,
        "uncached_per_success": sum(r["uncached"] for r in rows) / passed
        if passed
        else None,
        **{k: sum(r[k] for r in rows) for k in TOTALS},
    }


def interval(values):
    if None in values:
        return None
    return [quantile(values, q) for q in (0.025, 0.975)]


def speed(pairs, draw, q):
    sample = [p for c in draw for p in pairs[c]]
    if not sample:
        return None, None, None
    after, other = (quantile(list(col), q) for col in zip(*sample))
    return after, other, after / other


def compare(groups, cases, peer):
    pairs = {
        c: [
            (a["ms"], b["ms"])
            for a, b in zip(groups["after"][c], groups[peer][c], strict=True)
            if a["success"] and b["success"]
        ]
        for c in cases
    }
    counts = {c: len(p) for c, p in pairs.items()}
    draws = list(product(cases, repeat=len(cases)))
    result = {
        "pairs": sum(counts.values()),
        "pairs_by_case": counts,
        "covered_tasks": sum(bool(n) for n in counts.values()),
        "tasks": len(cases),
        "bootstrap_draws": len(draws),
        "empty_draws": sum(not any(counts[c] for c in d) for d in draws),
    }
    for measure in ("pass@1", "pass^3"):
        deltas = {
            c: totals([groups["after"][c]])[measure]
            - totals([groups[peer][c]])[measure]
            for c in cases
        }

        result[measure + "_delta"] = {
            "estimate": fsum(deltas.values()) / len(cases),
            "ci95": interval([fsum(deltas[c] for c in d) / len(d) for d in draws]),
        }
    for label, q, minimum in (("p50", 0.5, 40), ("p95", 0.95, 100)):
        after, other, ratio = speed(pairs, cases, q)
        result[label] = {
            "after_ms": after,
            "peer_ms": other,
            "ratio": ratio,
            "ci95": interval([speed(pairs, d, q)[2] for d in draws]),
            "min_pairs": minimum,
            "enough_pairs": result["pairs"] >= minimum,
        }
    return result


def summary(rows):
    data = index(rows)

    def panel(cases):
        groups = {
            arm: {c: [data[c, arm, r] for r in REPS] for c in cases} for arm in ARMS
        }
        return {
            "arms": {arm: totals(groups[arm].values()) for arm in ARMS},
            "comparisons": {
                peer: compare(groups, cases, peer) for peer in ARMS if peer != "after"
            },
        }

    return {
        "method": (
            "Descriptive only. No formal speed verdict below 40 P50 or 100 P95 pairs. "
            "Time ratios divide after by peer nearest-rank quantiles on common successes "
            "matched by case and repetition. Rate differences use all attempts. "
            "Exact paired task bootstrap with replacement, nearest-rank 95% percentiles. "
            "Time intervals are null if any draw has no pairs. Costs include failures."
        ),
        "all": panel(CASES),
        "transfer": panel(CASES[1:]),
        "by_case": {c: panel([c]) for c in CASES},
    }
