"""Audit all document discovery trials, including incomplete solutions, offline."""

import json
import sys
from pathlib import Path

import page_ledger as meter

REPORTS = Path(__file__).resolve().parents[1] / "reports"
PREFIX = "2026-12-26-contract-"
BATCHES = {
    "index": ".",
    "discovery": "auto",
    "boundaries": "contracts",
    "shipment": "shipment",
}


def attempts():
    for batch in BATCHES:
        report = json.loads((REPORTS / (PREFIX + batch + ".json")).read_bytes())
        order = report["plan"]["order"]
        if batch == "shipment":
            assert list(report["rows"]) == order
            for arm in order:
                yield batch, arm, report["rows"][arm]
            continue
        assert set(report["groups"]) == set(order)
        for case, clients in order.items():
            rows = report["groups"][case]["rows"]
            assert list(rows) == [f"{i}-{client}" for i, client in enumerate(clients)]
            for arm, row in rows.items():
                yield f"{batch}/{case}", arm, row


def export(raw):
    for case, arm, row in attempts():
        batch, _, task = case.partition("/")
        body = (
            raw / BATCHES[batch] / "live" / task / arm / "meter/turn-1.jsonl"
        ).read_bytes()
        assert meter.digest(body) == row["journal"]
        for line in body.splitlines():
            yield meter.receipt(case, arm, json.loads(line))


def verify(entries):
    result = meter.verify_attempts(attempts(), entries)
    # Reject receipts recycled from the prior page probes as well.
    prior = (REPORTS / (meter.PREFIX + "ledger.jsonl")).read_text().splitlines()
    old = {key for line in prior for key in json.loads(line)["ids"]}
    assert all(old.isdisjoint(entry["ids"]) for entry in entries)
    return result


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    if sys.argv[1:2] == ["--export"] and len(sys.argv) == 3:
        entries = list(export(Path(sys.argv[2])))
        verify(entries)
        for entry in entries:
            print(json.dumps(entry, separators=(",", ":")))
    elif len(sys.argv) == 1:
        ledger = (REPORTS / (PREFIX + "ledger.jsonl")).read_text().splitlines()
        print(json.dumps(verify(list(map(json.loads, ledger)))))
    else:
        raise ValueError("no arguments to check, --export DIR to generate")
