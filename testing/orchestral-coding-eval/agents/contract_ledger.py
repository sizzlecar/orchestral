"""Audit all document discovery trials, including incomplete solutions, offline."""

import argparse
import json
import math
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


PACKAGE = {"package": "packaged"}


def attempts(batches=BATCHES):
    for batch in batches:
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
            if batch == "package":
                assert list(rows) == clients and set(clients) == {
                    "trial",
                    "prior",
                    "pi",
                    "opencode",
                }
                plan = report["plan"]
                for role in ("trial", "prior"):
                    assert (
                        plan["clients"][role]
                        == plan["packages"][role]["executable_sha256"]
                    )
                group = report["groups"][case]
                assert (
                    sum(r["tokens"]["requests"] for r in rows.values())
                    == group["requests"]
                )
                assert math.isclose(
                    sum(r["usd"] for r in rows.values()), group["usd"], abs_tol=1e-12
                )
                assert group["usd"] <= plan["per_case_usd"]
            else:
                assert list(rows) == [
                    f"{i}-{client}" for i, client in enumerate(clients)
                ]
            for arm, row in rows.items():
                yield f"{batch}/{case}", arm, row


def export(raw, batches=BATCHES):
    for case, arm, row in attempts(batches):
        batch, _, task = case.partition("/")
        body = (
            raw / batches[batch] / "live" / task / arm / "meter/turn-1.jsonl"
        ).read_bytes()
        assert meter.digest(body) == row["journal"]
        for line in body.splitlines():
            yield meter.receipt(case, arm, json.loads(line))


def verify(entries, batches=BATCHES):
    result = meter.verify_attempts(attempts(batches), entries)
    # Reject receipts recycled from the prior page probes as well.
    prior = (REPORTS / (meter.PREFIX + "ledger.jsonl")).read_text().splitlines()
    if "package" in batches:
        prior.extend((REPORTS / (PREFIX + "ledger.jsonl")).read_text().splitlines())
    old = {key for line in prior for key in json.loads(line)["ids"]}
    assert all(old.isdisjoint(entry["ids"]) for entry in entries)
    return result


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--package", action="store_true", help="check the packaged clients separately"
    )
    parser.add_argument(
        "--export", type=Path, metavar="DIR", help="export from original receipt tree"
    )
    args = parser.parse_args()
    batches = PACKAGE if args.package else BATCHES
    if args.export:
        entries = list(export(args.export, batches))
        verify(entries, batches)
        for entry in entries:
            print(json.dumps(entry, separators=(",", ":")))
    else:
        name = "package-ledger.jsonl" if args.package else "ledger.jsonl"
        ledger = (REPORTS / (PREFIX + name)).read_text().splitlines()
        print(json.dumps(verify(list(map(json.loads, ledger)), batches)))
