"""Retain the #73 failed delivery and outstanding charges in the nested development study.

Run with the registered collection modules first on sys.path. This is not a
replacement for a complete cost receipt or for the original release scorer.
"""

import hashlib
import json
import os
import sys
from pathlib import Path

from native_evidence import ledger_check
from redraft_study import delivered, manifest, read, save, sha
from score import calls_in_order, read_lines, tally
from study_receipts import collect, design

PLAN = "9a77caa31216c0890fd6e4884856b00f2c68082116a39fee6de069f543870ce7"
PREFIX = "675e5b5eb28a7281f72684ec3b614bd86b222c6e543cf2dfeb2f4b0c113f88c5"
PREFIX_BYTES = 221480
GAP = "f79737e48d7b1ec4f5c137ad138bc2b38f1c9ad6eb9f77a40adbffec97c7b62b"
FAILED = "7e4b0b94c5ad8c2776cd8eb9796a379dffdd8e645ae298a99b7d6200a082b58e"
STOP = 73


def account(events, calls, incident, cap):
    pending = {r["id"]: r for r in incident if not r.get("provider_request_id")}
    if (
        len(pending) != 2
        or [(r["index"], r.get("rejected")) for r in pending.values()]
        != [(4, "RemoteDisconnected"), (14, "TimeoutError")]
        or len({r["id"] for r in calls}) != len(calls)
        or [r["id"] for r in calls]
        != [e["id"] for e in events if e["phase"] == "reserve"]
        or [r for r in calls if not r.get("provider_request_id")]
        != list(pending.values())
    ):
        raise ValueError("unexpected unacknowledged requests")
    held = 0.0
    for key, row in pending.items():
        if (
            row.get("delivered") is not False
            or set(row)
            & {
                "usage",
                "response_id",
                "estimated_usd",
                "http_status",
                "provider_request_id",
            }
            or not 0 < row["reserved_usd"] < cap
            or [e for e in events if e["id"] == key]
            != [{"id": key, "phase": "reserve", "usd": row["reserved_usd"]}]
        ):
            raise ValueError("unmatched reservation")
        held += row["reserved_usd"]
    spent = ledger_check(
        [e for e in events if e["id"] not in pending],
        [r for r in calls if r["id"] not in pending],
        cap - held,
    )
    return {
        "requests_recorded": len(calls),
        "settled_requests": len(calls) - 2,
        "settled_estimated_usd": spent,
        "reserved_unsettled_usd": held,
        "total_estimated_usd": None,
    }


def reconcile(root, ledger):
    # Keep the original strict parser for all evidence before the incident.
    import shutil
    import tempfile

    plan = design(root)
    order = plan["order"]
    if (
        sha(root / "plan.json") != PLAN
        or len(order) != 80
        or hashlib.sha256(ledger.read_bytes()[:PREFIX_BYTES]).hexdigest() != PREFIX
        or order[STOP - 1] != ["DN2", 5, "orch"]
    ):
        raise ValueError("changed collection checkpoint")
    names = ["-".join(map(str, e)) for e in order]
    with tempfile.TemporaryDirectory() as tmp:
        prefix = Path(tmp).resolve()
        for item in ["config.yaml", "plan.json", *names[: STOP - 1]]:
            source = root / item
            if source.is_dir():
                shutil.copytree(source, prefix / item, symlinks=True)
            else:
                shutil.copyfile(source, prefix / item)
        original = collect(prefix, ledger)
    if original["recorded"] != STOP - 1:
        raise ValueError("incomplete prefix")
    attempts = original["attempts"]
    seen, sessions, launches = set(), set(), set()
    calls, incident = [], []
    missing = []
    if {p.parent.name for p in root.glob("*/result.json")} - set(names):
        raise ValueError("unregistered results")
    for i, (key, (name, rep, arm)) in enumerate(zip(names, order, strict=True), 1):
        folder = root / key
        if not folder.exists() and not folder.is_symlink():
            missing.append(key)
            continue
        if missing or folder.is_symlink():
            raise ValueError("noncontiguous or aliased result")
        result = read(folder / "result.json")
        meter = folder / "meter"
        log = meter / "turn-1.jsonl"
        issued = [r for r in calls_in_order(log) if "reserved_usd" in r]
        calls.extend(issued)
        if i == STOP:
            incident = issued
            if (
                sha(log) != GAP
                or sha(folder / "result.json") != FAILED
                or result["delivered"]
                or result["status"] != "agent_error"
                or len(issued) != 32
                or read(log.with_suffix(".cleanup"))["metering_complete"] is not False
            ):
                raise ValueError("unrecognized interruption")
        if i >= STOP:
            # Recheck the starting tree, client, protected paths and turn evidence.
            verify_trial(plan, root, folder, name, arm, issued, attempts)
        launch = read(meter / "manifest.json")["session"]
        native = read(log.with_suffix(".session"))["session"]
        usage = tally(meter, 1, plan["model"], seen)
        if (
            not launch
            or not native
            or launch in launches
            or native in sessions
            or usage != result["usage"]
            or usage["versions"] != [plan["model"]]
            or usage["issues"] != (["missing request identity"] if i == STOP else [])
            or len(result["turns"]) != 1
            or result["delivered"] != delivered(folder, plan["cases"][name], result)
            or not 1 <= len(issued) <= 32
        ):
            raise ValueError("unexpected attempt evidence")
        launches.add(launch)
        sessions.add(native)
        if i >= STOP:
            attempts.append(
                {
                    "task": name,
                    "repetition": rep,
                    "arm": arm,
                    "delivered": result["delivered"],
                    "status": result["status"],
                    "usage": usage,
                    "result_digest": sha(folder / "result.json"),
                }
            )
    charges = account(read_lines(ledger), calls, incident, plan["usd_cap"])
    if charges["requests_recorded"] + 32 * len(missing) > 2560:
        raise ValueError("request allowance exceeded")
    return {
        "scope": "Development only. Attempt 73 failed, two provider identities and costs unknown. No timing, cost comparison or release credit.",
        "plan_digest": PLAN,
        "ledger_digest": sha(ledger),
        "reviewer": sha(Path(__file__)),
        "recorded": len(attempts),
        "missing": missing,
        "attempts": attempts,
        **charges,
    }, seen


def verify_trial(plan, root, folder, name, arm, issued, attempts):
    from meter import digest
    from practice_review import delta
    from workspace_trace import events

    result = read(folder / "result.json")
    meter = folder / "meter"
    evidence = read(meter / "manifest.json")

    def example(field, value):
        row = next(r for r in attempts[: STOP - 1] if r[field] == value)
        return root / f"{row['task']}-{row['repetition']}-{row['arm']}"

    reference = read(example("arm", arm) / "meter/manifest.json")
    fields = ("client", "binary", "model", "context", "limits", "reasoning", "sources")
    if (
        (result["task"], result["arm"], result["client"])
        != (name, arm, reference["client"])
        or any(evidence[k] != reference[k] for k in fields)
        or (
            result["client"] == "orch"
            and read(meter / "turn-1.session")["session"] != digest(evidence["session"])
        )
        or sha(folder / "initial.json") != sha(example("task", name) / "initial.json")
        or "LOCAL_NOTES.txt" in delta(folder / "turn-1")
        or any(e["path"] == "LOCAL_NOTES.txt" for e in events(meter, 1))
        or result["turns"][0]["violations"]
        or any(
            r["requested_model"] != plan["model"]
            or ("usage" in r and r["usage"]["output_tokens"] > 4096)
            for r in issued
        )
    ):
        raise ValueError("changed suffix configuration or constraint")


def resume(root, old, new, registration, output):
    from nested_prelaunch import run_remaining

    plan = design(root)
    if (
        sys.platform != "darwin"
        or sha(old.parent / "ledger.jsonl") != PREFIX
        or read(registration)
        != {k: v for k, v in plan.items() if k not in ("started", "config")}
        or read(registration) != json.loads(json.dumps(manifest(old, new, "nested")))
    ):
        raise ValueError("changed settings")
    for arm, client in plan["clients"].items():
        tools = read(old if arm == "baseline" else new)["tools"]
        if sha(Path(tools["orch" if arm == "baseline" else arm])) != client["sha256"]:
            raise ValueError("different binary")
    report, seen = reconcile(root, old.parent / "ledger.jsonl")
    if report["recorded"] != STOP or len(report["missing"]) != 7:
        raise ValueError("require seven never-issued attempts")
    output.mkdir()
    save(output / "before.json", report)
    print(
        "validated",
        report["requests_recorded"],
        report["settled_estimated_usd"],
        report["reserved_unsettled_usd"],
        flush=True,
    )
    run_remaining(root, old, new, plan, STOP, seen, {plan["model"]})


if __name__ == "__main__":
    os.umask(0o077)
    args = list(map(Path, sys.argv[1:]))
    if len(args) == 2:
        print(json.dumps(reconcile(*args)[0], indent=2))
    else:
        resume(*args)
