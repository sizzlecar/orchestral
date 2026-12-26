"""Separate final-response requests from other time in the archived second A panel."""

import json
import math
import random
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

from a2_read_choices import PANEL, attempt_dir, calls_in_order, read, sha
from action_trace import load
from response_rounds import matched

SEED = 20261226
DRAWS = 10000


def rank(values, q=0.5):
    return sorted(values)[math.ceil(q * len(values)) - 1]


def measure(root, plan, entry, seen):
    folder = attempt_dir(root, plan, entry)
    result = read(folder / "result.json")
    manifest = read(folder / "meter/manifest.json")
    task, rep, arm = entry
    assert (result["task"], result["repetition"]) == (task, rep)
    assert manifest["binary"] == plan["clients"][arm]
    assert manifest["model"] == plan["model"]
    if result["status"] != "passed":
        return None
    row = Counter(poll_only=0, poll_ms=0, edit_batches=0, pre_edit=0, after_edit=0)
    for i, turn in enumerate(result["turns"], 1):
        calls = calls_in_order(folder / f"meter/turn-{i}.jsonl")
        assert calls and not turn["timed_out"] and turn["exit_code"] == 0
        last = calls[-1]
        assert last["delivered"] and not last["calls"]
        for r in calls:
            assert r.get("model") == plan["model"] and r["status"] == "completed"
            assert r["http_status"] == 200 and r["turn"] == i
            for k in ("provider_request_id", "response_id", "id"):
                assert r[k] and (k, r[k]) not in seen
                seen.add((k, r[k]))
        usage = last["usage"]
        actions = load(folder, arm, i, expand_artifacts=False)
        batches = list(matched(calls, actions))
        assert batches[-1][0] == "without_tools"
        for phase, request, _ in batches[:-1]:
            if phase == "poll_only":
                row.update(poll_only=1, poll_ms=request["ms"])
            elif phase == "with_edit":
                row.update(edit_batches=1)
            elif row["edit_batches"]:
                row.update(after_edit=1)
            else:
                row.update(pre_edit=1)
        other = sum(r["ms"] for r in calls[:-1])
        row.update(
            wall_ms=turn["elapsed_ms"],
            final_ms=last["ms"],
            other_requests_ms=other,
            residual_ms=turn["elapsed_ms"] - other - last["ms"],
            final_output=usage["output_tokens"],
            final_reasoning=usage["output_tokens_details"]["reasoning_tokens"],
            requests=len(calls),
            turns=1,
        )
    assert row["edit_batches"] > 0
    assert (
        sum(
            row[k]
            for k in ("poll_only", "pre_edit", "after_edit", "edit_batches", "turns")
        )
        == row["requests"]
    )
    return dict(row)


def split(a, b):
    """Symmetric product difference for total non-final request time."""
    na = a["requests"] - a["turns"]
    nb = b["requests"] - b["turns"]
    assert na > 0 and nb > 0
    ta = a["other_requests_ms"] / na
    tb = b["other_requests_ms"] / nb
    volume = (na - nb) * (ta + tb) / 2
    duration = (ta - tb) * (na + nb) / 2
    assert math.isclose(
        volume + duration, a["other_requests_ms"] - b["other_requests_ms"], abs_tol=1e-6
    )
    return {"count_component_ms": volume, "duration_component_ms": duration}


def compare(pairs, reference):
    assert len(pairs) == reference["common"]
    units = defaultdict(list)
    for task, rep, a, b in pairs:
        units[task].append((a, b, split(a, b)))
    assert len(units) == reference["covered_tasks"]
    out = {}
    for field in pairs[0][2]:
        left, right = zip(*((a[field], b[field]) for _, _, a, b in pairs))
        out[field] = {
            "p50": [rank(left), rank(right)],
            "sum": [sum(left), sum(right)],
            "orch_higher": sum(a > b for a, b in zip(left, right)),
            "paired_mean_delta": (sum(left) - sum(right)) / len(left),
        }
    for label, q in (("p50", 0.5), ("p95", 0.95)):
        assert [rank([p[i]["wall_ms"] for p in pairs], q) for i in (2, 3)] == [
            reference[label][k] for k in ("orch_ms", "peer_ms")
        ]
    # Resample whole task clusters, keeping repeated attempts together.
    rng = random.Random(SEED)
    groups = list(units.values())
    samples = defaultdict(list)
    for key in ("count_component_ms", "duration_component_ms"):
        out[key] = {
            "paired_mean_delta": statistics.fmean(
                r[key] for g in groups for _, _, r in g
            )
        }
    for _ in range(DRAWS):
        turns = [pair for g in rng.choices(groups, k=len(groups)) for pair in g]
        for key in ("count_component_ms", "duration_component_ms"):
            samples[key].append(statistics.fmean(r[key] for _, _, r in turns))
        for k in ("wall_ms", "final_ms", "other_requests_ms", "residual_ms", "poll_ms"):
            samples[k].append(statistics.fmean(a[k] - b[k] for a, b, _ in turns))
    for k, vals in samples.items():
        out[k]["mean_delta_cluster_interval"] = [rank(vals, 0.025), rank(vals, 0.975)]
    return {
        "paired": len(pairs),
        "tasks": len(units),
        "metrics": out,
        "lead_reversed": sum(
            a["wall_ms"] - a["final_ms"] < b["wall_ms"] - b["final_ms"]
            and a["wall_ms"] > b["wall_ms"]
            for _, _, a, b in pairs
        ),
    }


def audit(root):
    panel = read(PANEL)
    path = root / "plan.json"
    assert sha(path) == panel["registration"] and not panel["amendment"]
    plan = read(path)
    seen, rows = set(), defaultdict(dict)
    for entry in plan["order"]:
        task, rep, arm = entry
        assert arm not in rows[(task, rep)]
        rows[(task, rep)][arm] = measure(root, plan, entry, seen)
    assert len(rows) == 100 and all(
        set(v) == set(plan["clients"]) for v in rows.values()
    )
    for arm in plan["clients"]:
        assert (
            sum(r[arm] is not None for r in rows.values())
            == panel["summary"][arm]["status"]["passed"]
        )
    comparisons = {}
    for arm in ("pi", "opencode"):
        pairs = [
            (t, n, r["orch"], r[arm])
            for (t, n), r in rows.items()
            if r["orch"] and r[arm]
        ]
        comparisons[arm] = compare(pairs, panel["comparisons"][arm]["latency"]["local"])
    return {
        "scope": "Historical mechanical passes only. Last delivered request per turn includes provider and transport. Residual includes tools, overlap and startup. No causal estimate or current-build credit.",
        "order": "Orch then peer, deltas Orch minus peer. Timings in ms. 95% task cluster percentile intervals for means, unstratified.",
        "panel": sha(PANEL),
        "registration": sha(path),
        "driver": sha(Path(__file__)),
        "seed": SEED,
        "draws": DRAWS,
        "model": plan["model"],
        "comparisons": comparisons,
        "attempts": [{"task": t, "rep": n, **r} for (t, n), r in rows.items()],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    result = audit(Path(sys.argv[1]))
    # Keep each attempt on its own line for review.
    attempts = result.pop("attempts")
    body = json.dumps(result, indent=2).removesuffix("\n}")
    table = ",\n".join("    " + json.dumps(record) for record in attempts)
    payload = body + ',\n  "attempts": [\n' + table + "\n  ]\n}\n"
    assert json.loads(payload) == {**result, "attempts": attempts}
    with Path(sys.argv[2]).open("x") as output:
        output.write(payload)
