"""Summarize measured relay intervals without exporting terminal prompts or transcripts."""

import itertools
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1] / "orchestral-coding-eval" / "agents")
)

import meter_timing
from score import calls_in_order, read_lines

import terminal_sample as sample
from terminal_schedule import sha256


def intervals(calls, starts):
    results = meter_timing.measure(calls, starts)
    if results["rejected_before_send"]:
        raise ValueError("not a clean set of requests")
    clocks = [r["timing_ns"] for r in calls]
    local = meter_timing.interval_summary(
        [(r["received"], r["finished"]) for r in clocks]
    )
    if local["overlap_excess"]:
        raise ValueError("concurrent client requests require separate analysis")
    return {
        "upstream_ms": round(results["upstream_to_eof"]["active"] / 1e6),
        "other_relay_ms": round(
            (local["active"] - results["upstream_to_eof"]["active"]) / 1e6
        ),
        "between_requests_ms": round(local["between"] / 1e6),
        "longest_gap_ms": round(
            max(
                (b["received"] - a["finished"] for a, b in itertools.pairwise(clocks)),
                default=0,
            )
            / 1e6
        ),
        "requests": len(calls),
        "tools": dict(Counter(tool for row in calls for tool in row["calls"])),
        "bytes": sum(r["request_bytes"] for r in calls),
    }


def audit(root):
    report = sample.read(root / "receipt.json")
    key = report["registration"]
    meta = sample.trials.read_plan(root / "plan.json", key)
    live = root / "live"
    if sha256(live / "ledger.jsonl") != report["ledger"]:
        raise ValueError("different request ledger")
    rows = []
    for index, record in zip(sample.selection(meta), report["rows"], strict=True):
        job, _, client = sample.trials.identify(meta, key, index)
        path = live / job / "meter.jsonl"
        result = intervals(
            calls_in_order(path), read_lines(path.with_suffix(".starts"))
        )
        if (
            result["requests"] != record["requests"]
            or record["position"] != index
            or record["client"] != client
        ):
            raise ValueError("different trial")
        rows.append(
            {
                "client": client,
                "elapsed_ms": record["elapsed_ms"],
                "meter": sha256(path),
                **result,
            }
        )
    return {
        "scope": "Spark process elapsed time, local meter upstream-to-EOF and other relay intervals, gaps between successive requests. Intervals do not include startup or final handoff. Gaps are not attributable solely to tools.",
        "registration": key,
        "source": sha256(root / "receipt.json"),
        "driver": sha256(Path(__file__)),
        "meter_timing": sha256(Path(meter_timing.__file__)),
        "rows": rows,
    }


if __name__ == "__main__":
    sample.trials.write(Path(sys.argv[2]), audit(Path(sys.argv[1])))
