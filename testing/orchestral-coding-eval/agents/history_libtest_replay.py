"""Offline length check for the public 1129f67 budget-repair journal.

Run python3 -B history_libtest_replay.py /path/to/attempt-1. No model traffic.
"""

import json
import re
import sys
from itertools import groupby
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, sha
from idle_input import append, output, wire
from meter import digest, user_text
from score import calls_in_order
from verification_sensitivity import CROSS

PAIR = HERE.parent / "reports/2026-12-26-integrated-pair.json"
PACKAGE = HERE.parent / "reports/2026-12-26-integrated-package.json"
REVISION = "1129f67572e9b2f23edbc48cc3fd72f31551a6a7"
METERS = (
    "c31558b4c09f973942f4f57b12fbb916adf2856275009d5f8d3e2648054f0122",
    "64aa3b03b764c3aedcff0070991318d5ac9e363e23b627ea9c6f21fc7d716b6b",
)


def module(name):
    parent, sep, suffix = name.rpartition("::")
    if (
        not sep
        or len(parent.encode()) < 6
        or not suffix
        or ":" in suffix
        or any(not part or ":" in part for part in parent.split("::"))
    ):
        return None
    return parent + "::"


def projected(result):
    """The complete, inline foreground subset of session_context/test_output.rs."""
    if (
        set(result) != {"exit_code", "stdout", "stderr"}
        or result["exit_code"] != 0
        or not isinstance(result["stderr"], str)
        or not isinstance(result["stdout"], str)
    ):
        return None
    stdout = result["stdout"]
    header = next(
        (
            h
            for h in re.finditer(r"(?m)^running (\d+) tests\n", stdout)
            if int(h[1]) >= 32
        ),
        None,
    )
    if not header:
        return None
    count = int(header[1])
    end = header.end()
    names = []
    for _ in range(count):
        match = re.match(r"test ([\w:]+) \.\.\. ok\n", stdout[end:])
        if not match:
            return None
        names.append(match[1])
        end += match.end()
    if not stdout[end:].startswith(f"\ntest result: ok. {count} passed; 0 failed;"):
        return None
    ordered = []
    for prefix, chunk in groupby(names, key=module):
        run = list(chunk)
        if prefix and len(run) >= 5 and (len(run) - 3) * len(prefix.encode()) >= 48:
            suffixes = [name[len(prefix) :] for name in run[1:-1]]
            ordered.extend((run[0], {"prefix": prefix, "suffixes": suffixes}, run[-1]))
        else:
            ordered.extend(run)
    parts = [
        stdout[: header.end()],
        {"line_format": "test {name} ... ok\n", "names_in_order": ordered},
        stdout[end:],
    ]
    restored = []
    for item in parts[1]["names_in_order"]:
        if isinstance(item, str):
            restored.append(item)
        else:
            restored.extend(item["prefix"] + s for s in item["suffixes"])
    body = "".join(parts[1]["line_format"].format(name=n) for n in restored)
    if restored != names or (parts[0] + body + parts[-1]).encode() != stdout.encode():
        raise ValueError("libtest round trip changed the observation")
    return {"exit_code": 0, "stderr": result["stderr"], "stdout_parts": parts}, count


def inputs(folder):
    if not __debug__:
        raise ValueError("run without -O to enable evidence checks")
    pair = read(PAIR)
    package = read(PACKAGE)["package"]
    manifest = read(folder / "meter/manifest.json")
    assert sha(PACKAGE) == pair["plan"]["package"]
    assert package["revision"] == REVISION
    assert manifest["client"] == "orch"
    assert (
        package["executable_sha256"]
        == manifest["binary"]["sha256"]
        == pair["plan"]["configs"]["orch"]["client"]["sha256"]
    )
    (attempt,) = [r for r in pair["rows"] if r["task"] == CROSS]
    assert attempt["repetition"] == 1 and attempt["arm"] == "orch"
    records = []
    for turn, (summary, expected) in enumerate(
        zip(attempt["turns"], METERS, strict=True), 1
    ):
        receipt = folder / f"meter/turn-{turn}.session"
        log = folder / f"meter/turn-{turn}.jsonl"
        assert sha(receipt) == summary["receipt"] and sha(log) == expected
        proof = read(receipt)
        assert proof["compactions"] == 0
        rows = calls_in_order(log)
        assert [r["calls"] for r in rows] == summary["batches"]
        assert [r["usage"]["input_tokens"] for r in rows] == summary["inputs"]
        records.append(rows)
    (journal,) = (folder / "session-journals").rglob("session-*.json")
    assert sha(journal) == proof["journal_sha256"]
    return journal, records


def replay(folder):
    # append() and the evidence helpers also use assertions.
    if not __debug__:
        raise ValueError("run without -O to enable evidence checks")
    journal, records = inputs(folder)
    raw, view, projections, requests = [], [], [], []
    turn = 0
    overhead = None
    for item in read(journal):
        event = item["payload"]
        kind = event["type"]
        if kind == "run_input_committed":
            turn += 1
            step = 0
        start = len(raw)
        append(raw, event)
        view.extend(raw[start:])
        if kind == "tool_exchange_committed":
            calls = [
                c for c in event["assistant"]["content"] if c["type"] == "tool_call"
            ]
            assert [c["name"] for c in calls] == records[turn - 1][step - 1]["calls"]
            by_id = {c["call_id"]: c for c in calls}
            positions = [
                i
                for i in range(start, len(raw))
                if raw[i].get("type") == "function_call_output"
            ]
            for pos, block in zip(positions, event["tool"]["content"], strict=True):
                call = by_id[block["call_id"]]
                assert raw[pos]["call_id"] == call["extensions"]["openai/tool_call_id"]
                assert raw[pos]["output"] == output(block["result"])
                if block["is_error"] or call["name"] != "exec_command":
                    continue
                replacement = projected(block["result"])
                if replacement is None:
                    continue
                result, count = replacement
                view[pos] = {**raw[pos], "output": output(result)}
                projections.append(
                    {
                        "turn": turn,
                        "after_request": step,
                        "item_zero_based": pos,
                        "names_restored": count,
                        "raw_item_bytes": len(wire(raw[pos])),
                        "projected_item_bytes": len(wire(view[pos])),
                        "saved_item_bytes": len(wire(raw[pos])) - len(wire(view[pos])),
                    }
                )
        if kind == "run_output_committed":
            assert step == len(records[turn - 1]) and not records[turn - 1][-1]["calls"]
            continue
        row = records[turn - 1][step]
        step += 1
        assert (turn, step) == (row["turn"], row["index"])
        assert row["user_digests"] == [digest(p) for p in user_text({"input": view})]
        if overhead is None:
            overhead = row["request_bytes"] - len(wire(raw))
            assert overhead > 0
        before = len(wire(raw)) + overhead
        after = len(wire(view)) + overhead
        assert before - after == sum(p["saved_item_bytes"] for p in projections)
        assert after == row["request_bytes"]
        requests.append(
            {
                "turn": turn,
                "request": step,
                "meter_bytes": row["request_bytes"],
                "raw_estimate_bytes": before,
                "projected_estimate_bytes": after,
                "raw_excess_bytes": before - after,
            }
        )
    assert turn == 2 and len(requests) == sum(map(len, records)) == 9
    assert len(raw) == len(view)
    changed = [i for i, (a, b) in enumerate(zip(raw, view, strict=True)) if a != b]
    assert changed == [p["item_zero_based"] for p in projections] == [33, 40]
    return {
        "scope": (
            "One historical public budget repair. Offline reconstruction of the "
            "complete foreground libtest subset only. A constant envelope size is "
            "fitted on request 1, leaving eight subsequent length checks against "
            "the retained meters. Equal length does not prove identical request "
            "content. Item sizes include JSON escaping. No model call, token, "
            "latency or release claim."
        ),
        "revision": REVISION,
        "task": CROSS,
        "script": sha(Path(__file__)),
        "input_helper": sha(HERE / "idle_input.py"),
        "historical_pair": sha(PAIR),
        "package": sha(PACKAGE),
        "journal": sha(journal),
        "meter_sha256": list(METERS),
        "fitted_overhead_bytes": overhead,
        "journal_view_items": len(raw),
        "projections": projections,
        "requests": requests,
        "raw_mismatches": sum(r["raw_excess_bytes"] != 0 for r in requests),
        "projected_mismatches": sum(
            r["projected_estimate_bytes"] != r["meter_bytes"] for r in requests
        ),
        "cumulative_raw_excess_bytes": sum(r["raw_excess_bytes"] for r in requests),
    }


if __name__ == "__main__":
    print(json.dumps(replay(Path(sys.argv[1])), indent=2))
