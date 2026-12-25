"""Replay availability before each request without executing archived commands."""

import json
import sys
from collections import Counter
from pathlib import Path

from action_trace import load
from exercises import sha
from foreground_visibility import cases
from response_rounds import matched
from score import calls_in_order
from session import regular_file

from tool_surface import SEARCH


def possible_session(action):
    if action.tool != "exec_command":
        return action.tool in {"write_stdin", "orchestral_workflow"}
    result = action.result
    return not (
        action.error is False
        and isinstance(result, dict)
        and type(result.get("exit_code")) is int
        and "session_id" not in result
        and result.get("alive", False) is False
        and result.get("kind") != "artifact"
    )


def replay(prior, recovery, transfer, receipt):
    calls = {p: Counter() for p in ("orch", "pi")}
    sessions = {p: Counter() for p in calls}
    totals = {p: Counter() for p in calls}
    hidden = Counter()
    blocked = Counter()
    for key, folder, _, _, turns in cases(prior, recovery, transfer, receipt):
        peer = key[-1]
        if peer not in totals:
            continue
        stats = totals[peer]
        seen = set()
        stats.update(sessions=1, turns=turns)
        if peer == "orch":
            (journal,) = (folder / "session-journals").rglob("session-*.json")
            records = json.loads(regular_file(journal))
            remaining = {
                i
                for i, r in enumerate(records)
                if r["payload"]["type"] == "tool_exchange_committed"
            }
            retained = False
        for turn in range(1, turns + 1):
            launched = False
            actions = load(folder, peer, turn, expand_artifacts=False)
            raw = calls_in_order(folder / f"meter/turn-{turn}.jsonl")
            for _, row, batch in matched(raw, actions):
                stats["requests"] += 1
                names = row["calls"]
                calls[peer].update(names)
                seen.update(names)
                if peer != "orch":
                    continue
                deferred = set()
                if not retained:
                    deferred.add("artifact_read")
                if not launched:
                    deferred.add("write_stdin")
                hidden.update(deferred)
                blocked.update(n for n in names if n in deferred)
                stats["both_deferred"] += int(len(deferred) == 2)
                stats["search_requests"] += int(bool(SEARCH.intersection(names)))
                if not batch:
                    continue
                # All calls in one response see the same pre-exchange tools.
                (index,) = {action.start for action in batch}
                remaining.remove(index)
                ex = records[index]["payload"]
                if names != [
                    c["name"]
                    for c in ex["assistant"]["content"]
                    if c["type"] == "tool_call"
                ]:
                    raise ValueError("inconsistent native exchange")
                retained |= bool(ex["retained_artifacts"])
                launched |= any(possible_session(action) for action in batch)
        sessions[peer].update(seen)
        if peer == "orch":
            if remaining:
                raise ValueError("unmatched journal exchanges")
            stats["search_sessions"] += int(bool(SEARCH & seen))
    return {
        "scope": "Paired prior Orch and Pi arms on nine development repairs. Observed calls held fixed. Excludes the older baseline. No counterfactual task score.",
        "receipt": sha(receipt),
        "totals": totals,
        "calls": calls,
        "sessions_using": sessions,
        "requests_deferring": hidden,
        "calls_before_visible": blocked,
    }


if __name__ == "__main__":
    receipt = (
        Path(__file__).resolve().parents[1] / "reports/2026-12-24-foreground-nine.json"
    )
    report = replay(*map(Path, sys.argv[1:]), receipt)
    print(json.dumps(report, sort_keys=True, indent=2))
