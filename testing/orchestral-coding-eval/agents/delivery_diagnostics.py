"""Separate public D delivery failures by observed terminal event, without rescoring."""

import argparse
import hashlib
import inspect
import subprocess
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import meter
from d_packets import bound_rows
from exercise_receipts import read as read_json
from exercises import save, sha
from public_replay import schedule
from score import calls_in_order

FROZEN = "015b87debb2bad0e7450ff4ceb216ebe515b2f8a"


def verify_instrumentation(plan):
    # The newer meter handles quoted OpenCode prompts differently. Use the
    # original recorded flags and check that the success predicate is identical.
    observed = {}
    for filename in ("meter.py", "native.py"):
        data = subprocess.check_output(
            [
                "git",
                "show",
                f"{FROZEN}:testing/orchestral-coding-eval/agents/{filename}",
            ],
            cwd=Path(__file__).parent,
        )
        observed[filename] = hashlib.sha256(data).hexdigest()
        if observed[filename] != plan["campaign"]["contract"]["sources"][filename]:
            raise ValueError("different original instrumentation")
        if (
            filename == "meter.py"
            and data.count(inspect.getsource(meter.Meter.success).encode()) != 1
        ):
            raise ValueError("different meter success predicate")
    return observed


def terminal(rows, limits, cleanup):
    _, cap, output = limits
    if not rows or not any(r.get("current_prompt") for r in rows):
        raise ValueError("no observed prompt")
    paid = [r for r in rows if "reserved_usd" in r]
    last = rows[-1]
    missing = [
        r
        for r in paid
        if not r.get("provider_request_id") or r.get("estimated_usd") is None
    ]
    if (
        not paid
        or len(paid) > cap
        or cleanup["terminated"]
        or cleanup["campaign_exhausted"]
        or cleanup["metering_complete"] is not (not missing)
        or [r["index"] for r in rows] != list(range(1, len(rows) + 1))
        or meter.Meter.success(SimpleNamespace(rows=rows))
    ):
        raise ValueError("inconsistent or unsupported delivery evidence")

    if missing:
        if (
            last.get("delivered") is not True
            or last.get("status") != "completed"
            or last.get("calls") != []
            or len(rows) != len(paid)
            or any(
                r.get("disconnected") or (r.get("rejected") and r not in missing)
                for r in rows
            )
            or any(
                r.get("rejected") not in ("TimeoutError", "ConnectionResetError")
                or r.get("provider_request_id")
                or r.get("estimated_usd") is not None
                for r in missing
            )
        ):
            raise ValueError("unresolved transport needs review")
        reason = "answer_after_unsettled_transport"
    elif (
        last.get("rejected") == "request cap"
        and len(paid) == cap
        and rows[:-1] == paid
        and not any(r.get("rejected") or r.get("disconnected") for r in paid)
    ):
        reason = "next_request_rejected"
    elif len(paid) != len(rows) or any(
        r.get("rejected") or r.get("disconnected") for r in rows
    ):
        raise ValueError("unexpected rejection or disconnect")
    elif last["status"] == "incomplete" and last["usage"]["output_tokens"] == output:
        reason = "output_limit"
    elif len(paid) == cap and last["status"] == "completed" and last["calls"]:
        reason = "tools_on_final_request"
    else:
        raise ValueError("unclassified failure")
    return {
        "kind": reason,
        "paid_or_reserved": len(paid),
        "last_output": paid[-1]["usage"]["output_tokens"],
        "last_calls": paid[-1]["calls"],
        "last_delivered": paid[-1]["delivered"],
        "unsettled": [{k: r[k] for k in ("index", "rejected", "ms")} for r in missing],
    }


def collect(root, registration, continuation, collection):
    catalog = bound_rows(collection, registration, continuation)
    plan = read_json(root / "plan.json")
    sources = verify_instrumentation(plan)
    counts = {arm: Counter() for arm in plan["campaign"]["clients"]}
    evidence = []
    failed = {order for order, r in catalog.items() if not r["delivered"]}
    for name in sorted({key[0] for key in failed}):
        for order, folder, result in schedule(root, registration, continuation, name):
            if tuple(order) not in failed:
                continue
            failed.remove(tuple(order))
            row = catalog[tuple(order)]
            turn = len(result["turns"])
            end = result["turns"][-1]
            logs = folder / f"turn-{turn}"
            path = folder / "meter" / f"turn-{turn}.jsonl"
            cleanup = path.with_suffix(".cleanup")
            manifest = read_json(path.parent / "manifest.json")
            if (
                sha(folder / "result.json") != row["result"]
                or any(manifest["sources"][k] != v for k, v in sources.items())
                or turn != row["turns"]
                or end["timed_out"]
                or end["output_limit"]
                or end["exit_code"] != 1
                or end["violations"]
            ):
                raise ValueError("unexpected turn termination")
            observed = terminal(
                calls_in_order(path), plan["limits"][name], read_json(cleanup)
            )
            if observed["unsettled"] and (
                not (logs / "stdout.txt").stat().st_size
                or "incomplete generation, quota rejection or missing user history"
                not in (logs / "stderr.txt").read_text()
            ):
                raise ValueError("missing wrapper error or client output")
            counts[order[2]][observed["kind"]] += 1
            evidence.append(
                {
                    "order": order,
                    "turn": turn,
                    "meter": sha(path),
                    "cleanup": sha(cleanup),
                    "stdout": sha(logs / "stdout.txt"),
                    "stderr": sha(logs / "stderr.txt"),
                    **observed,
                }
            )
    if failed:
        raise ValueError("missing observations")
    return {
        "scope": "Last turn of public D wrapper failures. No score, cost or client exit inferred from answer text.",
        "collector": sha(Path(__file__)),
        "instrumentation": sources,
        "collection": sha(collection),
        "counts": counts,
        "observations": evidence,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "continuation", "collection", "output"):
        parser.add_argument(name, type=Path)
    args = vars(parser.parse_args())
    dest = args.pop("output")
    if dest.exists():
        parser.error("use a new output")
    save(dest, collect(**args))
