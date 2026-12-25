"""Export non-content receipt fields, or recompute the public page probe ledger."""

import hashlib
import json
import math
import sys
from collections import Counter
from pathlib import Path

RATES = [0.1, 0.01, 0.125, 0.50]  # USD per million tokens, 2026-12-23 snapshot
MODEL = "gpt-6-luna"
IDS = ("id", "provider_request_id", "response_id")
PREFIX = "2026-12-26-page-"


def digest(value):
    return hashlib.sha256(value).hexdigest()


def report_rows(folder):
    repair = (folder / (PREFIX + "repair.json")).read_bytes()
    comparison = json.loads((folder / (PREFIX + "comparison.json")).read_bytes())
    assert comparison["plan"]["previous"] == digest(repair)
    first = json.loads(repair)
    for case, order in first["plan"]["order"].items():
        for arm in order:
            yield case, arm, first["cases"][case]["rows"][arm]
    for arm in comparison["plan"]["order"]:
        yield "peers", arm, comparison["rows"][arm]


def export(folder, raw):
    for case, arm, row in report_rows(folder):
        body = (raw / case / "live" / arm / "meter/turn-1.jsonl").read_bytes()
        assert digest(body) == row["meter"]
        for line in body.splitlines():
            yield receipt(case, arm, json.loads(line))


def receipt(case, arm, r):
    assert r["model"] == r["requested_model"] == MODEL and r["rates"] == RATES
    assert all(r[k] for k in IDS)
    u = r["usage"]
    details = u["input_tokens_details"]
    assert not details.get("cache_write_tokens_details", {}).get("ttl_12h_tokens")
    return {
        "case": case,
        "arm": arm,
        "index": r["index"],
        "ids": [digest(r[k].encode()) for k in IDS],
        "model": r["model"],
        "rates": r["rates"],
        "ms": r["ms"],
        "input": u["input_tokens"],
        "cached": details["cached_tokens"],
        "cache_write": details.get("cache_write_tokens", 0),
        "output": u["output_tokens"],
        "reasoning": u["output_tokens_details"]["reasoning_tokens"],
        "usd": r["estimated_usd"],
    }


def verify(folder, entries):
    return verify_attempts(report_rows(folder), entries)


def verify_attempts(attempt_rows, entries):
    seen = set()
    total = 0
    source = iter(entries)
    attempts = 0
    for case, arm, row in attempt_rows:
        attempts += 1
        count = Counter()
        cost = 0
        times = row.get("ms_by_request")
        if times is None:
            times = [None] * (len(row["calls"]) - 1) + [row["last_request_ms"]]
        for i, ms in enumerate(times, 1):
            rec = next(source)
            assert type(rec["ms"]) is int and rec["ms"] >= 0
            if ms is None:
                ms = rec["ms"]
            assert (case, arm, i, ms) == tuple(
                rec[k] for k in ("case", "arm", "index", "ms")
            )
            assert rec["model"] == MODEL and rec["rates"] == RATES
            for kind, key in zip(IDS, rec["ids"], strict=True):
                assert len(bytes.fromhex(key)) == 32 and (kind, key) not in seen
                seen.add((kind, key))
            for field in ("input", "cached", "cache_write", "output", "reasoning"):
                assert type(rec[field]) is int and rec[field] >= 0
                count[field] += rec[field]
            normal = rec["input"] - rec["cached"] - rec["cache_write"]
            assert normal >= 0 and rec["reasoning"] <= rec["output"] <= 2048
            units = [normal, rec["cached"], rec["cache_write"], rec["output"]]
            expected = sum(x * y for x, y in zip(units, RATES, strict=True)) / 1e6
            assert rec["usd"] == expected
            cost += expected
            count["requests"] += 1
        assert count["requests"] == row["tokens"]["requests"] <= 12
        assert all(row["tokens"][key] == value for key, value in count.items())
        assert count["input"] - count["cached"] == row["tokens"]["uncached"]
        assert math.isclose(cost, row["usd"], abs_tol=1e-12)
        total += cost
    assert next(source, None) is None
    return {
        "attempts": attempts,
        "requests": len(seen) // len(IDS),
        "usd": round(total, 9),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    reports = Path(__file__).resolve().parents[1] / "reports"
    if sys.argv[1:2] == ["--export"] and len(sys.argv) == 3:
        rows = list(export(reports, Path(sys.argv[2])))
        verify(reports, rows)
        for entry in rows:
            print(json.dumps(entry, separators=(",", ":")))
    elif not sys.argv[1:]:
        source = (reports / (PREFIX + "ledger.jsonl")).read_text().splitlines()
        print(json.dumps(verify(reports, map(json.loads, source))))
    else:
        raise ValueError("no arguments to check, --export DIR to generate")
