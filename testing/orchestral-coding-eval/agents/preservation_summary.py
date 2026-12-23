"""Audit the four independent behavior panels against the archived repair-scope study."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path

import diagnosis_checks
import preservation_replay as replay
import rust_checks
from exercises import save, sha
from preservation_cases import CHECKS, cases, contract
from score import calls_in_order, turn_paths
from study_receipts import read


def confirm(name, folder, row):
    log = folder / "cargo.log"
    checks = folder / "checks.json"
    if (
        sha(checks) != row["receipt"]
        or sha(log) != row["log"]
        or read(checks) != {k: v for k, v in row.items() if k != "receipt"}
    ):
        raise ValueError("changed independent evidence")
    body = log.read_text()
    if name == "D10":
        result = rust_checks.test_results(
            row["exit"], body, ["verify::independent_test_selection"]
        )
        if row["check"] != contract()["checks"][name]:
            raise ValueError("different assertion")
    else:
        result = diagnosis_checks.verify(row["exit"], body, name, CHECKS)
    if any(row[k] != v for k, v in result.items()):
        raise ValueError("different behavioral result")


def summarize(root, registration, invoice, base):
    original = replay.preparation(root, registration, invoice)
    report = read(invoice)
    counts = defaultdict(Counter)
    ids = set()
    by_task = {}
    rows = []
    for name in cases():
        folder = base / f"scope-verification-{name}"
        path = folder / "observations.json"
        panel = read(path)
        if (
            panel["task"] != name
            or panel["driver"] != sha(Path(replay.__file__))
            or panel["registration"] != sha(registration)
            or panel["invoice"] != sha(invoice)
            or panel["probe"] != contract()["checks"][name]
        ):
            raise ValueError("unbound behavior panel")
        group = defaultdict(Counter)
        for row in panel["rows"]:
            key = tuple(row["order"])
            source, att = original[key]
            if (
                key in ids
                or key[0] != name
                or row["result"] != att["result_digest"]
                or row["delta"] != sha(source / "turn-1/delta.json")
                or row["delivered"] != att["delivered"]
            ):
                raise ValueError("different or repeated observation")
            ids.add(key)
            confirm(name, folder / source.name, row)
            (meter,) = turn_paths(source)
            requests = [r for r in calls_in_order(meter) if "reserved_usd" in r]
            observed = att["usage"]["observed"]
            if att["usage"]["issues"] or len(requests) != observed["requests"]:
                raise ValueError("unmatched usage")
            wait = sum(
                bool(r["calls"]) and set(r["calls"]) == {"write_stdin"}
                for r in requests
            )
            for total in (counts[key[2]], group[key[2]]):
                total.update(
                    attempts=1,
                    delivered=int(row["delivered"]),
                    independent=int(row["verified"]),
                    both=int(row["delivered"] and row["verified"]),
                    requests=len(requests),
                    usd=att["usage"]["usd"],
                    external_test_files=row["extra_test_files"],
                )
            rows.append(
                {
                    "order": row["order"],
                    "result": row["result"],
                    "checks": row["receipt"],
                    "verified": row["verified"],
                    "delivered": row["delivered"],
                    "requests": len(requests),
                    "stdin_only": wait,
                    "last_tools": requests[-1]["calls"],
                    "exit": att["turns"][0]["exit"],
                    "timeout": att["turns"][0]["timeout"],
                }
            )
        by_task[name] = {"observations": sha(path), "arms": dict(group)}
    if (
        ids != set(original)
        or sum(t["requests"] for t in counts.values()) != report["requests_recorded"]
        or round(sum(t["usd"] for t in counts.values()), 9)
        != round(report["total_estimated_usd"], 9)
    ):
        raise ValueError("unbalanced ledger or missing executions")
    return {
        "scope": "Withdrawn repair guidance, public development data. Independent behavior and delivery only. Does not assess answer claims or run additional tests outside the selected package.",
        "registration": sha(registration),
        "invoice": sha(invoice),
        "review": sha(Path(__file__)),
        "requests": report["requests_recorded"],
        "estimated_usd": report["total_estimated_usd"],
        "arms": dict(counts),
        "panels": by_task,
        "trials": rows,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for field in ("root", "registration", "invoice", "base", "output"):
        cli.add_argument(field, type=Path)
    args = vars(cli.parse_args())
    out = args.pop("output")
    if out.exists():
        cli.error("new output required")
    save(out, summarize(**args))
