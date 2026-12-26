"""Attach cache writes to the stored next-action trial using actual meter entries."""

import sys
from pathlib import Path

from exercise_receipts import read
from exercises import save, sha
from meter import digest
from native_evidence import ledger_check
from score import read_lines


def attach(work):
    report = read(work / "report.json")
    rows = []
    for key, trial in zip(report["order"], report["trials"], strict=True):
        meter = work / "-".join(map(str, key)) / "meter.jsonl"
        (row,) = read_lines(meter)
        usage = row["usage"]
        inputs = usage["input_tokens_details"]
        if (
            usage["input_tokens"] != trial["input"]
            or usage["output_tokens"] != trial["output"]
            or inputs["cached_tokens"] != trial["cached"]
            or row["estimated_usd"] != trial["usd"]
            or row["calls"] != [a.get("tool", "exec_command") for a in trial["actions"]]
        ):
            raise ValueError("different request")
        trial["write"] = inputs.get("cache_write_tokens", 0)
        trial["provider_sha256"] = digest(row["provider_request_id"])
        rows.append(row)
    ledger = work / "ledger.jsonl"
    cost = ledger_check(read_lines(ledger), rows, report["usd_cap"])
    if abs(cost - report["estimated_usd"]) > 1e-10:
        raise ValueError("ledger mismatch")
    report["ledger"] = sha(ledger)
    return report


if __name__ == "__main__":
    save(Path(sys.argv[2]), attach(Path(sys.argv[1])))
