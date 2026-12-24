"""Review the reproduction panel with gaps, without assigning cost or release credit.

Run externally with the original registered modules first on sys.path.
"""

import hashlib
import json
import os
import runpy
import sys
from pathlib import Path

from exercise_receipts import read
from exercises import save, sha
from native_evidence import ledger_check
from redraft_study import manifest
from score import read_lines

PLAN = "d1b8e180cc4a31d222ec3ac520bf0c1868e1bb50a397a92de73b1d603c6b7e6b"
LEDGER = "7603ad8cd48445950bf073b183cad41de898d65085c46d3b5f99123d943863a2"
FAILED = "c252e3edc931eaf47337913de78d5ad5c483e27e732628adde07f727ac085bad"
LOG = "94b07e18d610aec6a425df3224ac03f5f487e91ba7cefa88ee59149b32686a66"


def exposure(events, requests, cap):
    pending = [r for r in requests if not r.get("provider_request_id")]
    ids = [r["id"] for r in requests]
    if (
        not pending
        or len(set(ids)) != len(ids)
        or [e["id"] for e in events if e["phase"] == "reserve"] != ids
    ):
        raise ValueError("unexpected request inventory")
    held = 0.0
    for row in pending:
        if (
            row.get("rejected")
            not in ("RemoteDisconnected", "TimeoutError", "ConnectionResetError")
            or row.get("delivered") is not False
            or set(row)
            & {
                "usage",
                "http_status",
                "provider_request_id",
                "response_id",
                "estimated_usd",
            }
            or not 0 < row["reserved_usd"] < cap
            or [e for e in events if e["id"] == row["id"]]
            != [{"id": row["id"], "phase": "reserve", "usd": row["reserved_usd"]}]
        ):
            raise ValueError("not an unresolved transport reservation")
        held += row["reserved_usd"]
    unknown = {r["id"] for r in pending}
    settled = ledger_check(
        [e for e in events if e["id"] not in unknown],
        [r for r in requests if r["id"] not in unknown],
        cap - held,
    )
    return {
        "settled_requests": len(ids) - len(pending),
        "settled_estimated_usd": settled,
        "reserved_unsettled_usd": held,
        "requests_recorded": len(ids),
        "total_estimated_usd": None,
    }


def reconcile(root, ledger):
    failed = root / "DN2-1-orch"
    if (
        sha(root / "plan.json") != PLAN
        or sha(failed / "result.json") != FAILED
        or sha(failed / "meter/turn-1.jsonl") != LOG
        or hashlib.sha256(ledger.read_bytes()[:11812]).hexdigest() != LEDGER
    ):
        raise ValueError("unrecognized interrupted panel")
    # Verify the original design and all measurements against the frozen modules.
    verifier = Path(__file__).with_name("study_receipts.py")
    observe = runpy.run_path(str(verifier))["observations"]
    plan, rows, calls, missing, seen, versions = observe(
        root, allow_transport_gaps=True
    )
    if (
        plan["panel"] != "reproduction"
        or len(plan["order"]) != 80
        or len(versions) != 1
        or rows[2]["delivered"]
        or rows[2]["status"] != "agent_error"
        or rows[2]["result_digest"] != FAILED
        or len(calls) + len(missing) * 32 > plan["max_requests"]
        or any((root / k).exists() or (root / k).is_symlink() for k in missing)
    ):
        raise ValueError("noncontiguous, over budget or different incident")
    report = {
        "scope": "Development behavior only. Retain all failures. Missing provider receipts preclude cost, timing and release comparisons.",
        "plan_digest": PLAN,
        "ledger_digest": sha(ledger),
        "verifier": sha(verifier),
        "driver": sha(Path(__file__)),
        "recorded": len(rows),
        "missing": missing,
        "attempts": rows,
        **exposure(read_lines(ledger), calls, plan["usd_cap"]),
    }
    return report, seen


def resume(root, old, new, registration, incident):
    ledger = old.parent / "ledger.jsonl"
    plan = read(root / "plan.json")
    if (
        sys.platform != "darwin"
        or sha(ledger) != LEDGER
        or read(registration)
        != {k: v for k, v in plan.items() if k not in ("started", "config")}
        or read(registration)
        != json.loads(json.dumps(manifest(old, new, "reproduction")))
    ):
        raise ValueError("configuration drift")
    for arm, record in plan["clients"].items():
        binary = read(old if arm == "baseline" else new)["tools"][
            "orch" if arm == "baseline" else arm
        ]
        if sha(Path(binary)) != record["sha256"]:
            raise ValueError("different native client")
    report, seen = reconcile(root, ledger)
    if report["recorded"] != 3:
        raise ValueError("different prefix")
    incident.mkdir()
    save(incident / "prefix.json", report)

    def on_disconnect(folder):
        # No further dispatch until every issued request is accounted for.
        updated, _ = reconcile(root, ledger)
        save(incident / (folder.name + ".json"), updated)
        if all(r["usage"]["issues"] for r in updated["attempts"][-2:]):
            raise SystemExit("consecutive interruptions, inspect provider availability")

    run = runpy.run_path(str(Path(__file__).with_name("nested_prelaunch.py")))[
        "run_remaining"
    ]
    run(
        root,
        old,
        new,
        plan,
        3,
        seen,
        set(report["attempts"][0]["usage"]["versions"]),
        on_disconnect=on_disconnect,
    )


if __name__ == "__main__":
    os.umask(0o077)
    args = list(map(Path, sys.argv[1:]))
    if len(args) == 2:
        print(json.dumps(reconcile(*args)[0], indent=2))
    else:
        resume(*args)
