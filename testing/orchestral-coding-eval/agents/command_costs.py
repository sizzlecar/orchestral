"""Separate command arguments, cache charges and pure wait proposals on a fixed A prefix."""

import argparse
import json
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

from action_trace import load
from exercises import save, sha
from meter import PRICES
from repair_costs import COMPONENTS, partition
from response_rounds import inspect, matched, read, selected_tasks
from score import calls_in_order, collect, measured, turn_paths


def observed_workspace(actions):
    """Archives may move. Only trust roots in successful native observations."""
    roots = {
        a.result["workspace"]
        for a in actions
        if a.tool in {"file_read", "text_search"}
        and a.error is False
        and a.result.get("workspace")
    }
    if not roots:
        return None
    if len(roots) != 1 or not Path(next(iter(roots))).is_absolute():
        raise ValueError("ambiguous or relative workspace")
    return roots.pop()


def directories(actions, root):
    counts = Counter()
    for a in actions:
        if a.tool != "exec_command":
            continue
        counts["launches"] += 1
        if "workdir" not in a.args:
            counts["implicit"] += 1
        elif root is None:
            counts["unbound"] += 1
        elif a.args["workdir"] == str(root):
            counts["exact_root"] += 1
            compact = lambda value: len(
                json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
            )
            counts["redundant_argument_bytes"] += compact(a.args) - compact(
                {k: v for k, v in a.args.items() if k != "workdir"}
            )
        else:
            counts["other"] += 1
    return counts


def stage(root, registration, incident, count):
    plan = read(registration)
    tasks = selected_tasks(root, plan, sha(registration), count, incident)
    if len(tasks) != count or count < 1:
        raise ValueError("invalid prefix")
    sample = [(task, n) for task in tasks for n in range(1, 6)]
    results = collect(root / "jobs")["attempts"]
    checkpoint = {
        "registration": sha(registration),
        **({"incident": sha(incident)} if incident is not None else {}),
        "tasks": sorted(tasks),
        "per_arm": len(sample),
        "arms": {},
    }
    arms = {}
    for i, arm in enumerate(plan["clients"]):
        source = {(a["task"], a["repetition"]): a for a in results[arm] if measured(a)}
        if not source.keys() >= set(sample):
            raise ValueError("missing or unmeasured attempt in selected prefix")
        observations = [source[k] for k in sample]
        success = sum(r["automated"] for r in observations)
        charge = sum(r["usage"]["usd"] for r in observations)
        checkpoint["arms"][arm] = {
            "normal_and_verified": success,
            "all_five": sum(
                all(source[task, n]["automated"] for n in range(1, 6)) for task in tasks
            ),
            "usd_all": round(charge, 9),
            "usd_per_delivered_verified": round(charge / success, 10)
            if success
            else None,
            "requests": sum(r["usage"]["observed"]["requests"] for r in observations),
            "uncached": sum(r["usage"]["uncached"] for r in observations),
        }
        stats = defaultdict(Counter)
        evidence = []
        for task, n in sample:
            folder = root / "jobs" / f"client-{i}" / task / f"attempt-{n}"
            paths = turn_paths(folder)
            for turn, path in enumerate(
                sorted(paths, key=lambda p: int(p.stem.split("-")[1])), 1
            ):
                actions = load(folder, arm, turn)
                evidence.extend(
                    a
                    for a in actions
                    if a.tool in {"file_read", "text_search", "exec_command"}
                )
                for j, (group, row, _) in enumerate(
                    matched(calls_in_order(path), actions)
                ):
                    phase = "first" if j == 0 else group
                    tokens, _ = partition([row], plan["model"])
                    for target in (phase, "all"):
                        stats[target].update(tokens)
                        stats[target].update(
                            requests=1, ms=row["ms"], usd=row["estimated_usd"]
                        )
        total = stats["all"]
        if (
            total["requests"] != checkpoint["arms"][arm]["requests"]
            or round(total["usd"], 9) != round(charge, 9)
            or total["ordinary"] + total["cache_write"]
            != checkpoint["arms"][arm]["uncached"]
        ):
            raise ValueError("inconsistent campaign charges")
        for item in stats.values():
            item["usd"] = round(item["usd"], 9)
        dirs = directories(evidence, observed_workspace(evidence))
        arms[arm] = {"phases": dict(stats), "launch": dict(dirs)}
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "checkpoint.json"
        save(path, checkpoint)
        proof = inspect(root, registration, path, incident)
    return {
        "scope": "Preliminary A prefix. "
        + (
            "Full affected task held out pending compiler-incident rotation. "
            if incident
            else ""
        )
        + "First request of each turn has priority over tool phase. Durations can overlap tool execution. Argument sizes use compact JSON, not billed token counts. Constraints and claims pending.",
        "collector": sha(Path(__file__)),
        "model": plan["model"],
        "usd_per_million": dict(zip(COMPONENTS, PRICES[plan["model"]], strict=True)),
        "checkpoint": checkpoint,
        "rounds": proof,
        "charges": arms,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("registration", type=Path)
    parser.add_argument("incident", type=Path, nargs="?")
    parser.add_argument("output", type=Path)
    parser.add_argument("count", type=int)
    args = vars(parser.parse_args())
    output = args.pop("output")
    if output.exists():
        parser.error("new output required")
    save(output, stage(**args))
