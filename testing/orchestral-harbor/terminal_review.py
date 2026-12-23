"""Reconcile paired terminal replacements offline without exporting sealed trial details."""

import argparse
import math
import os
from collections import Counter, defaultdict
from pathlib import Path

import terminal_controls as controls
import terminal_incidents as incidents
import terminal_parallel as parallel
import terminal_replacement as replacement
import terminal_trials as frozen
from terminal_parallel import read
from terminal_trials import identify, sha256


def validate_original(original, updated, remote, evidence, references, tasks, reserves):
    old = sha256(original / "plan.json")
    key = sha256(updated / "plan.json")
    prior = read(original / "plan.json")
    meta = frozen.read_plan(updated / "plan.json", key)
    if controls.amended(original / "plan.json", old, remote / "cache") != meta:
        raise ValueError("unregistered change in verifier transport")
    replacement.verify_references(meta, key, old, read(references))
    start = read(original / "start.json")
    launch = read(updated / "start.json")
    initial = read(original / "handoff.json")
    if (
        any((d / "stop.json").exists() for d in (original, updated))
        or any(
            initial[k] != v
            for k, v in parallel.layout(prior, old, initial["serial"]).items()
        )
        or not start["time"] <= initial["time"] <= launch["time"]
        or launch["handoff"] != sha256(updated / "handoff.json")
    ):
        raise ValueError("invalid campaign handoff")
    prompts = parallel.locked_prompts(meta, tasks, reserves)
    first = parallel.audit(original, prior, old, initial, prompts=prompts)
    positions = incidents.affected(original, prior, old, read(evidence))
    record = {
        "plan": key,
        "original": old,
        "original_summary": sha256(original / "summary.json"),
        "incidents": sha256(evidence),
        "controls": sha256(references),
        "sources": {
            Path(m.__file__).name: sha256(Path(m.__file__))
            for m in (incidents, controls, parallel)
        },
        "runner": sha256(Path(replacement.__file__)),
        "serial": 0,
        "positions": positions,
        "lanes": replacement.selection(meta, positions),
        **replacement.budget(meta, first, start, old, launch["time"]),
    }
    if first != read(original / "summary.json") or record != read(
        updated / "handoff.json"
    ):
        raise ValueError("wrong first campaign or paired selection")
    return meta, first, record, prompts


def position_proof(local, attempt, row):
    if (
        any(row[k] != local[k] for k in ("receipt", "lock", "exception", "reward"))
        or attempt["receipt"] != local["receipt"]
        or attempt["verification"] != bool(local["tests"])
        or (attempt["delivery"] and row["exception"] is not None)
    ):
        raise ValueError("remote proof differs from metered trial")
    reason = row["classification"]
    if local["tests"] and (
        reason != "tests"
        or row["reward"] != {"reward": 1.0}
        or local["tests"]["ctrf"] != row["ctrf"]
        or local["tests"]["stdout"] != row["log"]
    ):
        raise ValueError("positive verifier result lacks bound logs")
    if reason == "tests":
        if (
            not row["ctrf"]
            or not row["log"]
            or row["reward"] not in ({"reward": 0.0}, {"reward": 1.0})
        ):
            raise ValueError("incomplete independent tests")
        if (row["reward"] == {"reward": 1.0}) != attempt["verification"]:
            raise ValueError("inconsistent independent tests")
        return "tests"
    if reason == "agent-timeout" and row["exception"] == "AgentTimeoutError":
        return "timeout"
    # No more replacements. An unresolved verifier invalidates the whole rotation.
    return "unresolved"


def rotations(population):
    if len(population) % 3:
        raise ValueError("partial rotation")
    for i in range(0, len(population), 3):
        rotation = population[i : i + 3]
        if len({tuple(x["order"][:2]) for x, _ in rotation}) != 1 or {
            x["order"][2] for x, _ in rotation
        } != {"orch", "pi", "opencode"}:
            raise ValueError("unbalanced rotation")
        if any(
            status not in ("tests", "timeout", "unresolved") for _, status in rotation
        ):
            raise ValueError("unclassified receipt")
        yield rotation, any(status == "unresolved" for _, status in rotation)


def paired_totals(population):
    arms = defaultdict(Counter)
    pending = 0
    for rotation, withheld in rotations(population):
        if withheld:
            pending += 3
            continue
        for attempt, status in rotation:
            arm = attempt["order"][2]
            arms[arm].update(
                attempts=1,
                tests=int(status == "tests"),
                timeout=int(attempt["exception"] == "AgentTimeoutError"),
                delivered=int(attempt["delivery"]),
                all_tests_and_delivery=int(
                    attempt["delivery"] and attempt["verification"]
                ),
            )
    return {"pending_positions": pending, "arms": dict(arms)}


def diagnostic_bounds(results, pending):
    """Range over unresolved rotations only, before reviewing user constraints."""
    from score import success_rates

    if not results or set(pending) - set(results):
        raise ValueError("missing terminal problem")
    bounds = {}
    for key in ("pass@1", "pass^3", "pass@3"):
        endpoints = []
        for unresolved in (False, True):
            rates = []
            for task, values in results.items():
                rate = success_rates(values + [unresolved] * pending[task])
                if rate is None:
                    raise ValueError("not five attempts per problem")
                rates.append(rate[key])
            endpoints.append(math.fsum(rates) / len(rates))
        bounds[key] = endpoints
    return bounds


def terminal_metrics(entries, seconds):
    """Publish no task keys, prompts or per-trial data from this sealed subset."""
    from score import paired

    arms = ("orch", "pi", "opencode")
    plan = {(task, n) for task in seconds for n in range(1, 6)}
    seen, pending = set(), Counter()
    kept = {arm: {} for arm in arms}
    for rotation, withheld in rotations(entries):
        task, n = rotation[0][0]["order"][:2]
        key = task, n
        if key not in plan or key in seen:
            raise ValueError("unexpected or duplicate rotation")
        seen.add(key)
        if withheld:
            pending[task] += 1
            continue
        for row, _ in rotation:
            passed = row["delivery"] and row["verification"]
            ms = row["elapsed_ms"]
            if passed and (type(ms) is not int or not 0 < ms <= seconds[task] * 1000):
                raise ValueError("unverified timing")
            usage = row["usage"]
            if (
                usage["issues"]
                or usage["usd"] != row["estimated_usd"]
                or usage["observed"]["requests"] != row["requests"]
                or usage["uncached"] is None
                or usage["uncached"] != usage["observed"].get("uncached")
                or usage["usd"] is None
                or not math.isfinite(usage["usd"])
            ):
                raise ValueError("unverified charges")
            kept[row["order"][2]][key] = {"automated": passed, "ms": ms, "usage": usage}
    if seen != plan:
        raise ValueError("missing rotation")
    summary = {}
    for arm, index in kept.items():
        by_task = {task: [] for task in seconds}
        for (task, _), row in index.items():
            by_task[task].append(row["automated"])
        passed = sum(map(sum, by_task.values()))
        cost = math.fsum(row["usage"]["usd"] for row in index.values())
        observations = [r["usage"]["observed"] for r in index.values()]
        totals = {}
        for token in sorted(set().union(*observations)):
            values = [r.get(token) for r in observations]
            totals[token] = None if None in values else sum(values)
        summary[arm] = {
            "attempts": len(index),
            "successful": passed,
            "maximum_with_pending": passed + pending.total(),
            "mechanical_bounds": diagnostic_bounds(by_task, pending),
            "delivered_and_verified_by_fraction": {
                str(f): sum(
                    r["automated"] and r["ms"] <= 1000 * f * seconds[task]
                    for (task, _), r in index.items()
                )
                for f in (0.25, 0.5, 1)
            },
            "meter": totals,
            "estimated_usd": cost,
            "per_attempt_usd": cost / len(index) if index else None,
            "per_success_usd": cost / passed if passed else None,
            "per_success_uncached": totals["uncached"] / passed if passed else None,
        }
    return {
        "scope": "Spark only. Withhold every member of a disputed rotation. Bounds cover missing verifier outcomes only, not sampling error. No imputation, ranking or acceptance.",
        "pending_rotations": pending.total(),
        "summary": summary,
        "latency": {arm: paired(kept["orch"], kept[arm], plan) for arm in arms[1:]},
    }


def bind_proofs(root, key, meta, positions, summary, proof):
    if (
        proof["plan"] != key
        or proof["classifier"] != sha256(Path(incidents.__file__))
        or proof["partial"] is not (len(positions) != len(meta["order"]))
        or proof["trials"].keys() != {str(i) for i in positions}
    ):
        raise ValueError("unmatched trial inventory")
    matched = {}
    for i, attempt in zip(positions, summary["trials"], strict=True):
        job, _, _ = identify(meta, key, i)
        local = read(root / job / "result.json")
        if attempt["order"] != meta["order"][i]:
            raise ValueError("wrong original position")
        matched[i] = (attempt, position_proof(local, attempt, proof["trials"][str(i)]))
    return matched


def check_identities(folders, count):
    ids = {name: set() for name in ("id", "response_id", "provider_request_id")}
    for root in folders:
        for path in root.glob("trial-*"):
            for r in parallel.requests(path):
                for name, seen in ids.items():
                    if not r[name] or r[name] in seen:
                        raise ValueError("duplicate or unmatched paid request")
                    seen.add(r[name])
    if any(len(s) != count for s in ids.values()):
        raise ValueError("different total request count")


def review(original, updated, remote, evidence, references, tasks, reserves, extra):
    meta, first, record, prompts = validate_original(
        original, updated, remote, evidence, references, tasks, reserves
    )
    positions = record["positions"]
    second = parallel.audit(
        updated, meta, record["plan"], record, positions=positions, prompts=prompts
    )
    if second != read(updated / "summary.json"):
        raise ValueError("mismatched second ledger")
    replacement.validate_usage(first, second, record)
    count = first["requests"] + second["requests"]
    check_identities([original, updated], count)
    base = bind_proofs(
        original,
        record["original"],
        meta,
        range(len(meta["order"])),
        first,
        read(evidence),
    )
    amended = bind_proofs(updated, record["plan"], meta, positions, second, read(extra))
    entries = [amended.get(i, base[i]) for i in range(len(base))]
    return {
        "scope": "Independent terminal verifier and native delivery only. Constraint and answer reviews pending.",
        "review": sha256(Path(__file__)),
        "original": record["original"],
        "amendment": record["plan"],
        "handoff": sha256(updated / "handoff.json"),
        "summaries": [sha256(x / "summary.json") for x in (original, updated)],
        "inventories": [sha256(x) for x in (evidence, extra)],
        "references": sha256(references),
        "retained": len(base) - len(amended),
        "replaced": len(amended),
        "billed_trials": len(base) + len(amended),
        "requests_including_superseded": count,
        "estimated_usd_including_superseded": round(
            first["estimated_usd"] + second["estimated_usd"], 9
        ),
        "requests_selected": sum(x["requests"] for x, _ in entries),
        "estimated_usd_selected": round(sum(x["estimated_usd"] for x, _ in entries), 9),
        "metrics": terminal_metrics(
            entries,
            {
                key: task["agent_seconds"]
                for key, task in meta["inventory"]["qualified"].items()
            },
        ),
        **paired_totals(entries),
    }


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for name in (
        "original",
        "updated",
        "remote",
        "evidence",
        "references",
        "tasks",
        "reserves",
        "extra",
        "output",
    ):
        cli.add_argument(name, type=Path)
    args = vars(cli.parse_args())
    output = args.pop("output")
    frozen.write(output, review(**args))
