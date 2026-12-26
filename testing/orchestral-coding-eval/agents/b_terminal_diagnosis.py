"""Attribute historic metered terminal requests by tool class. No prompts or arguments."""

import sys
from collections import Counter, defaultdict
from pathlib import Path

from b_paired import CLIENTS, REPORTS, records, validate
from exercise_receipts import read
from exercises import save, sha
from native_evidence import ledger_check
from score import add_tokens, calls_in_order, read_lines, usage_summary

METER = "412a7cab01e08f90a5b915df808e0f255afa508e7664a88e99d4ab77564e24ba"


def kind(calls):
    if not calls:
        return "no_tool"
    if set(calls) == {"write_stdin"}:
        return "stdin_only"
    if set(calls) <= {"bash", "exec_command"}:
        return "command_only"
    return "other_or_mixed"


def measure(data):
    result = defaultdict(Counter)
    for sample, calls in data:
        result["all"].update(attempts=1, elapsed_ms=sample[1])
        for call in calls:
            usage = call["usage"]
            metrics = {
                "requests": 1,
                "relay_ms": call["ms"],
                "output": usage["output_tokens"],
                "reasoning": usage["output_tokens_details"]["reasoning_tokens"],
                "proposals": len(call["calls"]),
            }
            for label in ("all", kind(call["calls"])):
                result[label].update(metrics)
    return dict(result)


def diagnose(root):
    from terminal_parallel import chronological
    from terminal_trials import identify

    groups, _, _ = records(root)
    validate(groups)
    prior = REPORTS / "2026-12-26-b-paired.json"
    ref = read(prior)
    assert sha(Path(__file__).with_name("b_paired.py")) == ref["driver"]
    original = root / "formal-terminal-155"
    updated = root / "formal-terminal-155-mounted"
    meta = read(updated / "plan.json")
    handoff = read(updated / "handoff.json")
    result = {}
    hashes = []
    for folder, slots, key in [
        (original, range(120), "original"),
        (updated, handoff["positions"], "plan"),
    ]:
        assert read(folder / "plan.json")["inventory"]["sources"]["meter.py"] == METER
        summary = read(folder / "summary.json")
        assert sha(folder / "ledger.jsonl") == summary["ledger_sha256"]
        layout = read(folder / "handoff.json")
        assert sha(folder / "handoff.json") == summary["handoff_sha256"]
        ranks = {i: n for n, i in enumerate(slots)}
        lanes = [[ranks[i] for i in lane if i in ranks] for lane in layout["lanes"]]
        windows = {}
        charged = []
        for n, row in zip(slots, summary["trials"], strict=True):
            path = folder / identify(meta, handoff[key], n)[0]
            calls = calls_in_order(path / "meter.jsonl")
            assert len(calls) == row["requests"] and all(
                r["status"] == "completed" and r["ms"] >= 0 for r in calls
            )
            assert [
                (s["id"], s["index"]) for s in read_lines(path / "meter.starts")
            ] == [(c["id"], c["index"]) for c in calls]
            totals = Counter(requests=len(calls), denied=0)
            for call in calls:
                add_tokens(totals, call, 1)
            assert (
                usage_summary(
                    {meta["model"]},
                    set(),
                    totals,
                    sum(c["estimated_usd"] for c in calls),
                )
                == row["usage"]
            )
            if n < layout["serial"]:
                windows[ranks[n]] = (
                    int(path.stat().st_birthtime * 1e9),
                    (path / "checked.json").stat().st_mtime_ns,
                )
            else:
                window = read(path / "window.json")
                assert window["index"] == n and window["plan"] == handoff[key]
                windows[ranks[n]] = (window["start_ns"], window["end_ns"])
            charged.append(calls)
            hashes.append(sha(path / "meter.jsonl"))
            result[tuple(row["order"])] = calls
        ledger = read_lines(folder / "ledger.jsonl")
        ordered = chronological(ledger, charged, lanes, windows, meta["usd_cap"])
        assert len(ordered) == summary["requests"] <= meta["request_cap"]
        assert (
            abs(
                ledger_check(ledger, ordered, meta["usd_cap"])
                - summary["estimated_usd"]
            )
            < 1e-8
        )
    assert len(result) == 120
    comparisons = {}
    for peer in CLIENTS[1:]:
        subsets = defaultdict(lambda: defaultdict(list))
        for name, rows in groups["terminal"].items():
            for n in range(1, 6):
                a, b = rows["orch", n], rows[peer, n]
                if a is None:
                    continue
                subset = (
                    ("both" if b[0] else "orch_only")
                    if a[0]
                    else ("peer_only" if b[0] else "neither")
                )
                for arm in ("orch", peer):
                    subsets[subset][arm].append((rows[arm, n], result[name, n, arm]))
        assert sum(len(v["orch"]) for v in subsets.values()) == 39
        assert (
            len(subsets["both"]["orch"])
            == ref["comparisons"][peer]["terminal"]["common"]
        )
        comparisons[peer] = {
            k: {arm: measure(data) for arm, data in arms.items()}
            for k, arms in subsets.items()
        }
    import hashlib

    return {
        "scope": "Historical terminal panel only. Entire unresolved rotation withheld. Request categories reflect proposals, not execution, stdin contents or command duration. Relay times can overlap and cannot be subtracted from wall time as exclusive intervals. Reasoning included in output.",
        "paired": sha(prior),
        "driver": sha(Path(__file__)),
        "meter": METER,
        "ordered_meter_digests": hashlib.sha256("".join(hashes).encode()).hexdigest(),
        "comparisons": comparisons,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    root, out = map(Path, sys.argv[1:])
    if out.exists():
        raise FileExistsError(out)
    save(out, diagnose(root))
