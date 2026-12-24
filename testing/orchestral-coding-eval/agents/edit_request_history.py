"""Count observed edit calls and the first edit batch per turn on A2 and public D."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path

from a2_read_choices import PANEL
from a_replacement import attempt_dir
from action_trace import EDITS, load
from d_packets import bound_rows
from exercise_receipts import read
from exercises import HERE, practice, save, sha
from public_replay import schedule
from response_rounds import matched
from score import calls_in_order

COLLECTION = HERE.parent / "reports/2026-12-23-d-collection.json"


def public_attempts(root, registration):
    continuation = root.with_name(root.name + "-suffix") / "continuation.json"
    entries = bound_rows(COLLECTION, registration, continuation)
    campaign = read(root / "plan.json")["campaign"]
    for name in practice.TASKS:
        for order, folder, result in schedule(root, registration, continuation, name):
            entry = entries.pop(tuple(order))
            if entry["result"] != sha(folder / "result.json") or entry["turns"] != len(
                result["turns"]
            ):
                raise ValueError("different public attempt")
            yield order, folder, entry["turns"], campaign
    if entries:
        raise ValueError("missing public attempts")


def a_attempts(root):
    panel = read(PANEL)
    plan = read(root / "plan.json")
    if (
        sha(root / "plan.json") != panel["registration"]
        or panel["amendment"] is not None
    ):
        raise ValueError("different second rotation")
    for order in plan["order"]:
        folder = attempt_dir(root, plan, order)
        result = read(folder / "result.json")
        if [result["task"], result["repetition"]] != order[:2]:
            raise ValueError("different A attempt")
        yield order, folder, len(result["turns"]), plan


def observe(records, actions):
    # Do not infer a sequence within a parallel proposal or across turns.
    groups = []
    for step, (_, _, batch) in enumerate(matched(records, actions), 1):
        edits = [a for a in batch if a.tool in EDITS]
        if any(type(a.error) is not bool for a in edits):
            raise ValueError("unknown outcome")
        if edits:
            groups.append((step, edits))
    totals = Counter(edit_requests=len(groups))
    tools = defaultdict(Counter)
    for i, (step, edits) in enumerate(groups):
        bad = any(a.error for a in edits)
        totals["with_error"] += bad
        if bad and i + 1 < len(groups):
            following, next_edits = groups[i + 1]
            totals["with_later_edit"] += 1
            totals["later_edit_gap"] += following - step
            totals["next_edit_all_ok"] += not any(a.error for a in next_edits)
        if i == 0:
            totals["turns_with_edits"] += 1
            totals["first_with_error"] += bad
            names = {a.tool for a in edits}
            key = next(iter(names)) if len(names) == 1 else "mixed"
            tools[key]["first_requests"] += 1
            tools[key]["first_with_error"] += bad
        for a in edits:
            tools[a.tool]["calls"] += 1
            tools[a.tool]["errors"] += a.error
            if a.error and a.tool in {"apply_patch", "file_edit", "file_write"}:
                code = a.result.get("code")
                if code is not None:
                    tools[a.tool]["error_" + code] += 1
                    if i == 0:
                        tools[a.tool]["first_error_" + code] += 1
    return totals, tools


def common(edits):
    outcomes = Counter()
    for group in edits.values():
        if set(group) != {"orch", "pi", "opencode"}:
            continue
        outcomes["turns"] += 1
        for peer, first_failed in group.items():
            outcomes[peer] += first_failed
    return outcomes


def analyze(attempts, expected):
    seen = set()
    edits = defaultdict(dict)
    counts = defaultdict(Counter)
    tools = defaultdict(lambda: defaultdict(Counter))
    excluded = []
    for order, folder, turns, plan in attempts:
        peer = order[2]
        manifest = read(folder / "meter/manifest.json")
        if (
            tuple(order) in seen
            or manifest["binary"] != plan["clients"][peer]
            or manifest["model"] != plan["model"]
            or manifest["client"] != peer
        ):
            raise ValueError("unexpected attempt")
        seen.add(tuple(order))
        for turn in range(1, turns + 1):
            counts[peer]["turns"] += 1
            actions = load(folder, peer, turn, expand_artifacts=False)
            records = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
            try:
                total, summary = observe(records, actions)
            except (KeyError, ValueError) as e:
                if str(e) not in {
                    "'calls'",
                    "extra native actions",
                    "incomplete or inconsistent tool observations",
                    "unidentified request",
                }:
                    raise
                excluded.append([*order, turn, str(e)])
                continue
            counts[peer]["matched"] += 1
            counts[peer].update(total)
            if total["turns_with_edits"]:
                edits[order[0], order[1], turn][peer] = total["first_with_error"]
            for tool, values in summary.items():
                tools[peer][tool].update(values)
    if len(seen) != 300 or sum(c["turns"] for c in counts.values()) != expected:
        raise ValueError("missing turns")
    return {
        "total": counts,
        "tools": tools,
        "excluded": excluded,
        "first_errors_on_common_edit_turns": common(edits),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("public", "registration", "rotation", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("use a new output")
    save(
        args.output,
        {
            "scope": "Historical observations only. Include whole turns with matched meter and native records. First refers to the earliest request containing a dedicated edit per turn. An error means at least one edit tool returned an error. Later edit gap counts model requests up to and including the next edit request in that turn. Common turns require a matched dedicated edit on every client for the same task, repetition and turn. Excludes shell edits. No quality, savings or causal claims.",
            "driver": sha(Path(__file__)),
            "collection": sha(COLLECTION),
            "panel": sha(PANEL),
            "D": analyze(
                public_attempts(args.public, args.registration),
                read(COLLECTION)["turns"],
            ),
            "A2": analyze(
                a_attempts(args.rotation),
                sum(v["turns"] for v in read(PANEL)["host_load"]["all"].values()),
            ),
        },
    )
