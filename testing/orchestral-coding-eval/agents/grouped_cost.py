"""Audit a preregistered two-report probe. Output contains no raw provider IDs."""

import argparse
import json
from collections import Counter
from pathlib import Path

from exercises import save, sha
from meter import PRICES, quote
from native_evidence import ledger_check
from score import read_lines


def correct(response, expected):
    try:
        items = json.loads(response)
    except ValueError:
        return False
    return items == expected and all(
        isinstance(a, bool) == isinstance(b, bool)
        for a, b in zip(items, expected, strict=True)
    )


def score(plan, rows, *, fresh=False):
    tasks = plan["tasks"]
    arms = ("before", "after")
    if fresh and len(tasks) != 6:
        raise ValueError("expected six report pairs")
    order = [
        [k, i + 1, arm]
        for i in range(1 if fresh else 3)
        for j, k in enumerate(tasks)
        for arm in arms[:: (-1 if (i + j) % 2 else 1)]
    ]
    if (
        plan["order"] != order
        or [[t["case"], t["repetition"], t["arm"]] for t in rows] != order
    ):
        raise ValueError("paired order mismatch")
    totals = {arm: Counter() for arm in arms}
    pairs = {}
    for t in rows:
        k = t["case"]
        ok = correct(t["response"], tasks[k][1])
        if ("correct" if ok else "incorrect") != t["choice"]:
            raise ValueError("answer mismatch")
        pairs.setdefault((k, t["repetition"]), {})[t["arm"]] = t["input"]
        c = totals[t["arm"]]
        c.update({key: t[key] for key in ("input", "output", "cached", "usd")})
        c.update(answers=1, correct=int(ok))
    price, _, _, out = PRICES[plan["model"]]
    for c in totals.values():
        c["usd"] = round(c["usd"], 10)
        c["without_cache_usd"] = round(
            (c["input"] * price + c["output"] * out) / 1e6, 10
        )
    a, b = totals.values()
    checks = {
        "exact": b["correct"] == b["answers"] > 0,
        "input": all(
            pair["after"] * 100 <= pair["before"] * 97 for pair in pairs.values()
        ),
        "price": b["without_cache_usd"] <= a["without_cache_usd"],
    }
    if fresh:
        checks["cache"] = all(
            abs(x["cached"] - y["cached"]) <= 128
            for x, y in zip(rows[::2], rows[1::2], strict=True)
        )
        checks["metered"] = b["usd"] <= a["usd"]
    return {"totals": totals, "checks": checks, "accepted": all(checks.values())}


def audit(target, frozen):
    plan = json.loads(frozen.read_text())
    raw = target / "report.json"
    reported = json.loads(raw.read_text())
    rows = reported.pop("trials")
    cost = reported.pop("estimated_usd")
    if reported != plan or (target / "plan.json").read_bytes() != frozen.read_bytes():
        raise ValueError("registration drift")
    fresh = "output" in plan and "output_limit" not in plan
    result = score(plan, rows, fresh=fresh)
    limit = plan["output"] if fresh else plan["output_limit"]
    meters = []
    for row in rows:
        root = target / f"{row['case']}-{row['repetition']}-{row['arm']}"
        (m,) = read_lines(root / "meter.jsonl")
        u = m["usage"]
        if (
            m["status"] != "completed"
            or not m["current_prompt"]
            or m["model"] != plan["model"]
            or m["route"] != plan["route"]
            or m["rates"] != list(PRICES[m["model"]])
            or row["input"] != u["input_tokens"]
            or row["output"] != u["output_tokens"]
            or u["output_tokens"] > limit
            or row["cached"] != u["input_tokens_details"]["cached_tokens"]
            or row["usd"] != m["estimated_usd"]
            or row["usd"] != quote(m["model"], u)
            or read_lines(root / "meter.starts") != [{"id": m["id"], "index": 1}]
        ):
            raise ValueError("invalid request")
        meters.append(m)
    for key in ("id", "response_id", "provider_request_id"):
        if len({m[key] for m in meters if m[key]}) != len(meters):
            raise ValueError("missing or duplicate request")
    ledger = target / "ledger.jsonl"
    if abs(ledger_check(read_lines(ledger), meters, plan["cap"]) - cost) > 1e-10:
        raise ValueError("billing mismatch")
    return dict(
        auditor=sha(Path(__file__)),
        registration=sha(frozen),
        source=sha(raw),
        ledger=sha(ledger),
        **result,
        plan=plan,
        trials=rows,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("run", "frozen", "output"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("use a new output")
    save(args.output, audit(args.run, args.frozen))
