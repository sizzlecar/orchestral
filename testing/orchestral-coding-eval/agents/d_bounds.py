"""Best possible D outcomes given already recorded failures. Never awards passes."""

import argparse
import hashlib
import json
import math
from collections import Counter
from pathlib import Path

from exercises import save, sha

SUITE = Path(__file__).resolve().parents[1]
ARMS = ("orch", "pi", "opencode")
MIN_SEVEN = {"understanding", "greenfield", "long-run", "collaboration"}
PROBES = {
    "greenfield-submitted": ("D05", "D06"),
    "d11-performance": ("D11",),
    "d12-performance": ("D12",),
    "writing-evidence": ("D15", "D16"),
    **{f"d{i}-verification": (f"D{i}",) for i in range(17, 21)},
}
CHECKS = {
    "D17": "build empty even swapped odd no-common zero-time same-task base_commit suite_digest duplicate-left duplicate-right no-attempts corrupt-left corrupt-right",
    "D18": "build help empty outside worktree overlap override exact over inner",
}


def identify(row):
    task, n, arm = row["order"]
    if type(n) is not int or not 1 <= n <= 5 or arm not in ARMS:
        raise ValueError("invalid repetition or client")
    return task, n, arm


def flag(value):
    if type(value) is not bool:
        raise ValueError("missing boolean evidence")
    return value


def blockers(task, r):
    if task in {"D05", "D06"}:
        return [] if flag(r["behavior"]["behavior"]) else ["external_behavior"]
    if task == "D07":
        trace = r["trace"]
        if trace is None:
            return []
        calls = trace["calls"]
        if not calls or any(
            not values or any(type(n) is not int or n < 0 for n in values)
            for values in calls.values()
        ):
            raise ValueError("invalid sample counts")
        absent = sorted({20, 21} - {n for counts in calls.values() for n in counts})
        if absent != trace["absent"]:
            raise ValueError("inconsistent missing sample sizes")
        return ["missing_p95_samples"] if absent else []
    if task in {"D09", "D10"}:
        from diagnosis_production import EXTRA, TARGETS

        original = r["original"]["failed"]
        extended = r["extended"]["failed"]
        if (
            original not in ([], [TARGETS[task]])
            or extended not in (original, sorted([*original, EXTRA[task]]))
            or any(
                type(r[k]["exit"]) is not int
                or r[k]["exit"] != (101 if r[k]["failed"] else 0)
                for k in ("original", "extended")
            )
            or (flag(r["outside_package"]) and not original)
        ):
            raise ValueError("inconsistent diagnosis verdict")
        if original:
            return ["original_regression"]
        return ["independent_regression"] if extended else []
    if task in {"D11", "D12"}:
        timings = r["timings"]
        if [x["size"] for x in timings] != [40, 10000]:
            raise ValueError("missing performance result")
        for x in timings:
            expected = (
                (x["median_ratio"] <= 1.2 or x["median_delta_ns"] <= 5000)
                if x["size"] == 40
                else (x["median_ratio"] <= 0.8 and x["faster"] >= 8)
            )
            if flag(x["passed"]) != expected:
                raise ValueError("timing mismatch")
        return (
            []
            if flag(r["behavior"]) and all(x["passed"] for x in timings)
            else ["performance"]
        )
    if task in {"D15", "D16"}:
        return [] if flag(r["independent"]) else ["mutation_checks"]
    if task in CHECKS:
        checks = r["checks"]
        if set(checks) != set(CHECKS[task].split()):
            raise ValueError("changed CLI checks")
        return [name for name, v in checks.items() if not flag(v)]
    if task not in {"D19", "D20"}:
        raise ValueError("unexpected probe")
    turns = r["turns"]
    passed = [flag(t["verified"]) for t in turns]
    complete = len(turns) == 3 and all(passed)
    if (
        r["missing"] != 3 - len(turns)
        or len(turns) > 3
        or flag(r["all_turns_verified"]) != complete
        or flag(r["delivered_and_verified"]) != (complete and r["delivered"])
    ):
        raise ValueError("invalid multi-turn result")
    return [] if complete else ["required_turn"]


def attach(data, tasks, rows):
    remaining = {(task, n, a) for task in tasks for n in range(1, 6) for a in ARMS}
    for row in rows:
        key = identify(row)
        if key not in remaining:
            raise ValueError("unexpected or duplicate attempt")
        remaining.remove(key)
        base = data[key]
        if row["result"] != base["result"] or (
            "delivered" in row and flag(row["delivered"]) != base["delivered"]
        ):
            raise ValueError("different source attempt")
        base["issues"].extend(blockers(key[0], row))
    if remaining:
        raise ValueError("missing probe result")


def summarize(values, families, *, include_overlap):
    possible = Counter()
    for (task, _n, _arm), row in values.items():
        if not any(include_overlap or item != "overlap" for item in row["issues"]):
            possible[task] += 1
    maximum = sum(possible.values())
    per_family = {}
    for task, family in families.items():
        per_family.setdefault(family, {})[task] = possible[task]
    return {
        "attempts_upper": maximum,
        "pass_cubed_upper": sum(math.comb(possible[t], 3) for t in families)
        / (len(families) * math.comb(5, 3)),
        "families": {
            name: {
                "per_task_upper": group,
                "upper": sum(group.values()),
                "required": 7 if name in MIN_SEVEN else 5,
                "below_minimum_even_at_upper": sum(group.values())
                < (7 if name in MIN_SEVEN else 5),
            }
            for name, group in per_family.items()
        },
    }


def analyze(*, diagnosis=False, sample_counts=False):
    hashes = {}

    def read(path):
        hashes[path.name] = sha(path)
        return json.loads(path.read_text())

    def report(name):
        (path,) = list((SUITE / "reports").glob("2026-12-2[34]-" + name + ".json"))
        return read(path)

    tasks = read(SUITE / "practice/tasks.json")["tasks"]
    if hashes["tasks.json"] != report("stage-budget")["digests"]["D"]:
        raise ValueError("different registered practice catalog")
    families = {t["id"]: t["family"] for t in tasks}
    if (
        len(tasks) != 20
        or set(families) != {f"D{i:02d}" for i in range(1, 21)}
        or list(Counter(families.values()).values()) != [2] * 10
        or not MIN_SEVEN <= set(families.values())
    ):
        raise ValueError("changed task distribution")
    frozen = report("stage-freeze")["panels"]["D"]
    collection = report("d-collection")
    rows = collection["rows"]
    order = json.dumps([r["order"] for r in rows], separators=(",", ":")).encode()
    data = {
        identify(r): {
            "result": r["result"],
            "delivered": r["delivered"],
            "issues": [] if flag(r["delivered"]) else ["delivery"],
        }
        for r in rows
    }
    expected = {(t, n, a) for t in families for n in range(1, 6) for a in ARMS}
    if (
        frozen["plan_sha256"] != collection["registration"]
        or frozen["order_sha256"] != hashlib.sha256(order).hexdigest()
        or len(rows) != 300
        or set(data) != expected
        or len({r["result"] for r in rows}) != 300
    ):
        raise ValueError("collection not aligned with frozen plan")
    probes = dict(PROBES)
    if diagnosis:
        probes["diagnosis-production"] = ("D09", "D10")
    if sample_counts:
        probes["d07-counts"] = ("D07",)
    for name, names in probes.items():
        source = report(name)
        if name == "d07-counts":
            original = report("d07-probes")
            if (
                source["collection"] != hashes["2026-12-23-d-collection.json"]
                or source["reference"] != hashes["2026-12-24-d07-probes.json"]
            ):
                raise ValueError("unbound aggregation audit")
            for row, ref in zip(source["rows"], original["rows"], strict=True):
                must_trace = ref["module"] is not None and not {
                    "p95_20",
                    "p95_21",
                }.issubset(ref["detected"])
                if (
                    row["order"] != ref["order"]
                    or row["delta"] != ref["delta"]
                    or (row["trace"] is not None) != must_trace
                    or (must_trace and set(row["trace"]["calls"]) != set(ref["tests"]))
                ):
                    raise ValueError("incomplete percentile evidence")
        if name == "diagnosis-production":
            audit = report("diagnosis-production-audit")
            if (
                source["collection"] != hashes["2026-12-23-d-collection.json"]
                or audit["source"] != hashes["2026-12-24-diagnosis-production.json"]
            ):
                raise ValueError("unbound diagnosis audit")
        if (
            source.get("registration", collection["registration"])
            != collection["registration"]
        ):
            raise ValueError("wrong probe registration")
        attach(data, names, source["rows"] if "rows" in source else source["attempts"])
    arms = {}
    for arm in ARMS:
        observations = {k: v for k, v in data.items() if k[2] == arm}
        if (
            sum(r["delivered"] for r in observations.values())
            != collection["delivered"][arm]
        ):
            raise ValueError("delivery count mismatch")
        arms[arm] = {
            name: summarize(observations, families, include_overlap=use)
            for name, use in [("recorded_checks", True), ("overlap_unresolved", False)]
        }
    return {
        "scope": "Optimistic bounds only. No positive grades. Counts each attempt at most once. All unreviewed criteria assumed satisfiable for the upper bound. D18 overlap also shown as unresolved. Excludes manual findings. Other submitted-test diagnostics carry no credit.",
        "sources": hashes,
        "collector": sha(Path(__file__)),
        "arms": arms,
        "constraints": [{"order": k, **v} for k, v in data.items() if v["issues"]],
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument(
        "--diagnosis",
        action="store_true",
        help="include production-only replays for D09 and D10",
    )
    cli.add_argument(
        "--sample-counts",
        action="store_true",
        help="include D07 actual P95 sample counts",
    )
    args = cli.parse_args()
    save(
        args.output, analyze(diagnosis=args.diagnosis, sample_counts=args.sample_counts)
    )
