"""Break down historical B second-turn time using only metering and grade receipts."""

import hashlib
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

import b_deadlines as base
from exercises import save, sha
from score import add_tokens, calls_in_order, quantile, read_lines, usage_summary

DEADLINES = base.REPORTS / "2026-12-26-b-deadlines.json"
METERS = {
    "412a7cab01e08f90a5b915df808e0f255afa508e7664a88e99d4ab77564e24ba": "65c9d885",
    "eb9fbc0ee0b373e66a1569a1e17bce998586f110eb58199d6bee948938aed63b": "ed268d59",
}
MODEL = "gpt-6-luna"
ARMS = ("orch", "pi")
SEED = 20261223
DRAWS = 10000
TOOLS = {
    "command": {"exec_command", "bash"},
    "read_search": {"read", "file_read", "file_search", "text_search"},
    "edit_write": {"apply_patch", "file_edit", "file_write", "edit", "write"},
    "stdin": {"write_stdin"},
}
CATEGORIES = (*TOOLS, "mixed", "intermediate_no_tools", "final")


def classify(row, last):
    tools = set(row["calls"])
    if last:
        assert not tools and row["delivered"]
        return "final"
    if not tools:
        assert row["tool_bytes"] == 2
        return "intermediate_no_tools"
    assert tools <= set.union(*TOOLS.values())
    return next((label for label, group in TOOLS.items() if tools <= group), "mixed")


def validate_calls(rows, starts, turn, seen):
    assert 1 <= len(rows) <= base.LIMITS[1]
    assert [(r["id"], r["index"]) for r in starts] == [
        (r["id"], i) for i, r in enumerate(rows, 1)
    ]
    for i, row in enumerate(rows, 1):
        assert row["turn"] == turn and row["index"] == i
        assert row["status"] == "completed" and row["http_status"] == 200
        assert row["requested_model"] == row["model"] == MODEL
        assert row["reserved_usd"] >= row["estimated_usd"] >= 0
        assert type(row["ms"]) is int and row["ms"] >= 0
        for field in ("id", "provider_request_id", "response_id"):
            key = field, row[field]
            if not row[field] or key in seen:
                raise ValueError("missing or duplicate request identity")
            seen.add(key)


def measure(rows, wall, totals):
    relay = 0
    for i, row in enumerate(rows):
        category = classify(row, i == len(rows) - 1)
        relay += row["ms"]
        usage = row["usage"]
        counters = {
            "requests": 1,
            "relay_ms": row["ms"],
            "proposals": len(row["calls"]),
            "input": usage["input_tokens"],
            "uncached": usage["input_tokens"]
            - usage["input_tokens_details"]["cached_tokens"],
            "output": usage["output_tokens"],
            "reasoning": usage["output_tokens_details"]["reasoning_tokens"],
        }
        for label in ("all", category):
            totals[label].update(counters)
    return wall, relay, wall - relay


def attempt(folder, arm, evidence, client, seen, hashes, totals):
    receipt = base.checked(folder / "result.json", evidence["result_digest"])
    meter = folder / "meter"
    meta = base.read(meter / "manifest.json")
    assert meta["client"] == arm and meta["binary"] == client
    assert meta["model"] == MODEL and meta["reasoning"] == "medium"
    assert meta["limits"] == base.LIMITS[1:]
    revision = METERS[meta["sources"]["meter.py"]]
    hashes.update(sha(meter / "manifest.json").encode())
    times = base.timing(receipt["turns"], base.LIMITS[0])
    assert all(evidence[k] == v for k, v in times.items()) and not times["timeout"]
    assert len(receipt["turns"]) == 2 and times["fraction"] <= 1
    counts = Counter(denied=0)
    usd = 0.0
    # Both turns are required to reconcile the archived per-attempt token totals.
    for turn in (1, 2):
        path = meter / f"turn-{turn}.jsonl"
        starts = path.with_suffix(".starts")
        hashes.update((sha(starts) + sha(path)).encode())
        rows = calls_in_order(path)
        validate_calls(rows, read_lines(starts), turn, seen)
        counts["requests"] += len(rows)
        for row in rows:
            add_tokens(counts, row, turn)
            usd += row["estimated_usd"]
    assert (
        usage_summary({MODEL}, set(), counts, usd)
        == receipt["usage"]
        == evidence["usage"]
    )
    return revision, measure(rows, receipt["turns"][1]["elapsed_ms"], totals)


def paired_deltas(pairs):
    grouped = defaultdict(list)
    for task, (a, b) in pairs:
        grouped[task].append(tuple(x - y for x, y in zip(a, b, strict=True)))
    units = list(grouped.values())
    rng = random.Random(SEED)
    samples = []
    for _ in range(DRAWS):
        trial = [r for cluster in rng.choices(units, k=len(units)) for r in cluster]
        samples.append([sum(col) / len(trial) for col in zip(*trial, strict=True)])
    result = {}
    for i, field in enumerate(("wall_ms", "relay_ms", "signed_remainder_ms")):
        by_task = sorted(sum(v[i] for v in unit) for unit in units)
        per_arm = [[p[j][i] for _, p in pairs] for j in range(2)]
        result[field] = {
            "totals": [sum(col) for col in per_arm],
            "p50": [quantile(col, 0.5) for col in per_arm],
            "orch_higher": sum(p[0][i] > p[1][i] for _, p in pairs),
            "paired_mean_delta": sum(by_task) / len(pairs),
            "mean_cluster_interval": [
                quantile([s[i] for s in samples], q) for q in (0.025, 0.975)
            ],
            "top_two_task_delta_ms": sum(by_task[-2:]),
        }
    return result


def report(root):
    prior = base.read(DEADLINES)
    assert prior["driver"] == sha(Path(base.__file__))
    sources = base.checked(base.PAIRED, prior["paired"])["sources"]
    reference = prior["feature_common_success_ms"]["pi"]
    grade = base.checked(
        root / "formal-b-155-repair-private-checks.json", sources["private"]
    )
    panel = root / "formal-b-155-resume"
    batch = base.checked(panel / "reconciled.json", sources["feature"])
    assert batch["registration"] == grade["original"] and batch["metering_complete"]
    retained = {}
    for check in grade["attempts"][120:]:
        key = check["task"], check["repetition"], check["client"]
        if key[2] in ARMS and base.failure_reason(check) is None:
            assert key not in retained
            retained[key] = check["result_sha256"]
    positions = sorted(
        (name, n)
        for name, n, arm in retained
        if arm == "orch" and (name, n, "pi") in retained
    )
    assert len(positions) == reference["common"] == 37
    assert len({t for t, _ in positions}) == reference["tasks"] == 8
    evidence = {r["result_digest"]: r for r in batch["attempts"]}
    seen, hashes, pairs = set(), hashlib.sha256(), []
    totals = {arm: defaultdict(Counter) for arm in ARMS}
    revisions, matched = Counter(), []
    for name, n in positions:
        timing = []
        for arm in ARMS:
            row = evidence[retained[name, n, arm]]
            assert (row["task"], row["repetition"], row["client"]) == (name, n, arm)
            assert row["delivered_within_limits"]
            timing.append(
                attempt(
                    panel / f"{name}-{n}-{arm}",
                    arm,
                    row,
                    sources["local_clients"][arm],
                    seen,
                    hashes,
                    totals[arm],
                )
            )
        versions, values = zip(*timing, strict=True)
        revisions["/".join(versions)] += 1
        pairs.append((name, values))
        if versions[0] == versions[1]:
            matched.append(pairs[-1])
    for j, arm in enumerate(ARMS):
        values = [p[j][0] for _, p in pairs]
        assert all(
            reference[arm]["followup"][k] == v
            for k, v in base.distribution(values).items()
        )
        assert (
            sum((totals[arm][k] for k in CATEGORIES), Counter()) == totals[arm]["all"]
        )
        for kind in CATEGORIES:
            for metric in totals[arm]["all"]:
                totals[arm][kind].setdefault(metric, 0)
    return {
        "scope": "Historical 155c29a local B feature pairs only. Automated successes in both clients. No holdout text, argument, patch or response review. No current release credit.",
        "method": "Orch then Pi. Paired means are additive, medians are not. Whole tasks resampled for descriptive 95% intervals. Top two tasks ranked by signed aggregate gap per metric. Relay covers request handling including upstream and transport. No request intervals. Wall minus summed relay is a signed remainder affected by overlap, not tool duration. Output includes reasoning. Categories describe proposed tools only.",
        "meter_revisions": METERS,
        "meter_pairs": revisions,
        "driver": sha(Path(__file__)),
        "deadlines": sha(DEADLINES),
        "ordered_meter_digests": hashes.hexdigest(),
        "distinct_requests_both_turns": len(seen) // 3,
        "second_turn": {
            "pairs": len(pairs),
            "tasks": reference["tasks"],
            "seed": SEED,
            "draws": DRAWS,
            "exclusive_upstream_ms": None,
            "exclusive_non_upstream_ms": None,
            "timing": paired_deltas(pairs),
            "same_meter_sensitivity": {
                "pairs": len(matched),
                "timing": paired_deltas(matched),
            },
            "requests": totals,
        },
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    root, output = map(Path, sys.argv[1:])
    if output.exists():
        raise FileExistsError(output)
    save(output, report(root))
