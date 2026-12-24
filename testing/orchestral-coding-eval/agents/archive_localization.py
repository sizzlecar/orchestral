"""Reconcile the public D09 search and test sequence, independent of final grading."""

import argparse
from pathlib import Path

from action_trace import load
from catalog_callers import REG
from diagnosis_timeline import ARCHIVE, trace
from exercise_receipts import read
from exercises import save, sha
from practice_review import delta
from response_rounds import matched
from score import calls_in_order
from search_offsets import unpack
from selection_context import returned_text


def result_text(action):
    if action.error is not False or action.end is None:
        return ""
    if action.tool == "text_search":
        page = action.result
        hits = (
            unpack(page)["hits"] if "match_columns" in page else page.get("matches", [])
        )
        return "\n".join(
            f"{hit['path']}:{hit['line_number']}:{hit['preview']}" for hit in hits
        )
    if action.tool in ("grep", "glob"):
        return action.result.get("output", "")
    return returned_text(action)


def observation(folder, order, target, broken):
    if read(folder / "window.json")["order"] != order:
        raise ValueError("different window")
    arm = order[2]
    result = read(folder / "result.json")
    meter = folder / "meter/turn-1.jsonl"
    calls = calls_in_order(meter)
    issued = [r for r in calls if "reserved_usd" in r]
    if (
        result["arm"] != arm
        or result["task"] != "D09"
        or len(issued) != result["usage"]["observed"]["requests"]
    ):
        raise ValueError("different arm, task or usage")
    actions = load(
        folder, "orch" if arm == "baseline" else arm, 1, expand_artifacts=False
    )
    summary = trace(actions, calls, ARCHIVE)
    first = min(summary["edit_steps"])
    pages = []
    for index, (_, _, batch) in enumerate(matched(calls, actions), 1):
        if index >= first:
            break
        for action in batch:
            text = result_text(action)
            if target in text or broken in text:
                pages.append(
                    {
                        "request": index,
                        "tool": action.tool,
                        "path_literal": target in text,
                        "source_literal": broken in text,
                    }
                )
    changes = delta(folder / "turn-1")
    return {
        "order": order,
        "result": sha(folder / "result.json"),
        "delta": sha(folder / "turn-1/delta.json"),
        "meter": sha(meter),
        "requests": len(issued),
        "delivered": result["delivered"],
        "target_changed": target in changes,
        "before_edit": pages,
        **summary,
    }


def audit(live):
    plan = read(live / "plan.json")
    if {k: v for k, v in plan.items() if k not in ("started", "config")} != read(REG):
        raise ValueError("different registration")
    orders = [o for o in plan["order"] if o[0] == "D09"]
    if len(orders) != 20 or {tuple(o[1:]) for o in orders} != {
        (n, a) for n in range(1, 6) for a in ("orch", "baseline", "pi", "opencode")
    }:
        raise ValueError("incomplete D09 block")
    ((target, _, broken),) = plan["cases"]["D09"]["edits"]
    return {
        "scope": "D09 diagnostic only. Recorded native outputs without archive expansion. Literal matches do not prove model attention. Successful dedicated edits define boundaries. A changed path or a retained test does not establish correctness.",
        "registration": sha(REG),
        "driver": sha(Path(__file__)),
        "plan": sha(live / "plan.json"),
        "rows": [
            observation(live / "-".join(map(str, o)), o, target, broken) for o in orders
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("live", type=Path)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    if args.report.exists():
        parser.error("use a fresh path")
    save(args.report, audit(args.live))
