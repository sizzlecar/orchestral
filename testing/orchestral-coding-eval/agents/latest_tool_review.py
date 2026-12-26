"""Summarize the two C10 read probes. Use the original JSON from both packaged CLI runs."""

import json
import sys
from collections import Counter
from pathlib import Path

import latest_tool_probe as probe
from exercise_receipts import read
from exercises import sha


def summarize(path):
    report = read(path)
    assert (
        report["context_tokens"] == 12000 and report["reserved_output_tokens"] == 1024
    )
    stamps = report["sha256"]
    assert stamps["driver"] == sha(Path(probe.__file__))
    assert stamps["fixture"] == sha(Path(probe.fixture.__file__))
    assert report["repetitions"] == 5
    cases = report["cases"]
    assert len(cases) == 5 * len(probe.LENGTHS) * len(probe.CAPACITIES)
    table = []
    for cap in probe.CAPACITIES:
        for width in probe.LENGTHS:
            subset = [
                r
                for r in cases
                if (r["summary_capacity"], r["workspace_bytes"]) == (cap, width)
            ]
            assert sorted(r["repetition"] for r in subset) == [1, 2, 3, 4, 5]
            losses, strategies = Counter(), Counter()
            restarts = 0
            for row in subset:
                reads = row["reads"]
                assert [r["request"] for r in reads] == list(range(3, 11))
                compactions = {c["seq"]: c for c in row["compactions"]}
                assert len(compactions) == len(row["compactions"]) >= 2
                strategies.update(c["strategy"] for c in compactions.values())
                missing = []
                for result in reads:
                    assert result["source_bytes"] == 15087
                    seen = result["latest_pair_present"]
                    assert (
                        seen
                        == result["latest_pair_last"]
                        == result["exact_tool_output"]
                        == result["full_source_in_messages"]
                    )
                    cover = result["covered_before_next_action"]
                    if seen:
                        assert not cover and result["roles"][-2:] == [
                            "assistant",
                            "tool",
                        ]
                    else:
                        assert cover
                        for seq in cover:
                            c = compactions[seq]
                            assert (
                                c["first"] <= result["exchange_seq"] <= c["last"] < seq
                            )
                        missing.append(result["request"])
                losses.update(missing)
                assert row["passed"] == (not missing)
                state = row["continuity"]
                if missing:
                    assert (
                        row["fixture_stopped_at_request"] == missing[0]
                        and state is None
                    )
                else:
                    assert row["fixture_stopped_at_request"] is None
                    assert state["advertised_tokens"] == cap
                    assert state["executions"] == 1 and state["processes"] == 4
                    assert (
                        state["labels_and_hidden_line_restored"]
                        and not state["foreign_content_visible"]
                    )
                    assert state["denial"] == "artifact_reference_invalid"
                    restarts += 1
            table.append(
                {
                    "capacity": cap,
                    "workspace_bytes": width,
                    "checked_reads": 8 * len(subset),
                    "missing": sum(losses.values()),
                    "missing_by_request": dict(sorted(losses.items())),
                    "restart_passes": restarts,
                    "compactions": dict(strategies),
                }
            )
    n = sum(r["restart_passes"] for r in table)
    missed = sum(r["missing"] for r in table)
    assert report["totals"] == {
        "cases": 45,
        "passed": n,
        "continuity_completed": n,
        "reads": 360,
        "missing_latest_pair": missed,
    }
    assert report["passed"] == (n == 45)
    return {
        "source": sha(path),
        "sha256": stamps,
        "totals": report["totals"],
        "groups": table,
    }


def compare(control, candidate):
    if not __debug__:
        raise RuntimeError("assertions required")
    a, b = summarize(control), summarize(candidate)
    assert a["sha256"]["config"] == b["sha256"]["config"]
    assert a["sha256"]["binary"] != b["sha256"]["binary"]
    return {
        "scope": "Local read visibility at a 12000 token limit with 1024 reserved. Five fixture seeds per combination. Each missing read was covered by a committed summary before the next action. Its group did not enter restart. No blind task, paid model, time or peer score.",
        "driver": sha(Path(__file__)),
        "prior": a,
        "candidate": b,
        "regression_resolved": a["totals"]["missing_latest_pair"] > 0
        and b["totals"]["passed"] == 45,
    }


if __name__ == "__main__":
    print(json.dumps(compare(*map(Path, sys.argv[1:])), indent=2))
