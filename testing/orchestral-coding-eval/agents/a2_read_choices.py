"""Account for actual pre-edit requests in the second A rotation."""

import argparse
from collections import Counter
from pathlib import Path

from a_input_sources import prefix
from a_replacement import attempt_dir
from action_trace import load
from exercise_receipts import read
from exercises import HERE, save, sha
from response_rounds import matched
from score import calls_in_order

PANEL = HERE.parent / "reports/2026-12-24-a2-panel.json"


def observe(calls, actions):
    counts = Counter(turns=1)
    previous = Counter()
    for label, _, fresh in prefix(calls, actions):
        previous[label] += fresh
        counts["initial" if label == "first" else "subsequent"] += fresh
    first = None
    for phase, _, batch in matched(calls, actions):
        if phase == "with_edit":
            counts["edit_turns"] += 1
            break
        for a in batch:
            if a.tool in {"read", "file_read"}:
                counts["reads"] += 1
                if first is None:
                    first = a.args
    if first is not None:
        counts.update(
            first_read=1,
            explicit_limit=int("limit" in first),
            later_offset=int(first.get("offset", 1) > 1),
        )
        if first.get("offset", 1) == 1 and "limit" not in first:
            counts.update(default_first_page=1)
    return counts, previous


def analyze(root):
    panel = read(PANEL)
    plan = read(root / "plan.json")
    if (
        sha(root / "plan.json") != panel["registration"]
        or panel["amendment"] is not None
    ):
        raise ValueError("wrong panel")
    results = {}
    for arm, version in plan["clients"].items():
        counts = Counter()
        batches = Counter()
        tasks = {}
        for task, n, client in plan["order"]:
            if client != arm:
                continue
            folder = attempt_dir(root, plan, (task, n, arm))
            r = read(folder / "result.json")
            manifest = read(folder / "meter/manifest.json")
            if (
                manifest["binary"] != version
                or [r["task"], r["repetition"]] != [task, n]
                or manifest["model"] != plan["model"]
            ):
                raise ValueError("different attempt")
            for i in range(1, len(r["turns"]) + 1):
                calls = calls_in_order(folder / f"meter/turn-{i}.jsonl")
                actions = load(folder, arm, i, expand_artifacts=False)
                summary, previous = observe(calls, actions)
                counts.update(summary)
                tasks.setdefault(task, Counter()).update(summary)
                batches.update(previous)
        if counts["turns"] != panel["host_load"]["all"][arm]["turns"]:
            raise ValueError("missing turns")
        results[arm] = {"totals": counts, "by_task": tasks, "by_previous": batches}
    return {
        "scope": "A2 observation only. Input minus cache reads through first dedicated edit proposal inclusive, or whole turn without one. First read means first dedicated file read before the edit batch. Shell reads excluded from read counts. Previous labels describe whole batches, not causes.",
        "driver": sha(Path(__file__)),
        "panel": sha(PANEL),
        "arms": results,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("output", type=Path)
    args = p.parse_args()
    if args.output.exists():
        p.error("use a new output")
    save(args.output, analyze(args.root))
