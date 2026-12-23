"""Reconcile the registered recovered D panel and its single sequential suffix."""

import argparse
import math
from collections import Counter
from pathlib import Path

import d_meter_suffix
from exercise_receipts import delivered, read, schedule
from exercises import practice, save, sha
from native_evidence import ledger_check
from public_replay import original_trial
from score import calls_in_order, check_turn, read_lines, tally, turn_paths
from workspace_trace import events


def reconcile_totals(record, calls, ledger):
    prior = record["exposure_including_voided"]
    first = record["ledger_summary"]
    if len(calls) + prior["requests"] > record["max_requests"]:
        raise ValueError("request cap exceeded")
    tail = ledger_check(ledger, calls, record["cap"] - prior["usd"])
    return {
        "requests": first["requests"] + len(calls),
        "settled_usd": first["settled_usd"] + tail,
        "reserved_unsettled_usd": first["reserved_unsettled_usd"],
        "total_usd": None,
        "including_prior_and_voided": {
            "requests": prior["requests"] + len(calls),
            "exposure_usd": prior["usd"] + tail,
        },
    }


def manifest_ok(manifest, campaign, arm, limits):
    return (
        manifest["client"] == arm
        and manifest["binary"] == campaign["clients"][arm]
        and manifest["limits"] == limits[1:]
        and manifest["model"] == campaign["model"]
        and manifest["client_cargo_sha256"] == campaign["client_cargo_sha256"]
        and all(
            manifest[k] == campaign["contract"][k]
            for k in ("reasoning", "context", "sources")
        )
    )


def collect(root, registration, continuation):
    record, meta, _ = d_meter_suffix.check(root, registration)
    suffix = root.with_name(root.name + "-suffix")
    campaign = meta["campaign"]
    planned = schedule(meta, practice.TASKS)
    if (
        len(planned) != 300
        or record != read(continuation)
        or record != read(suffix / "continuation.json")
    ):
        raise ValueError("changed continuation or design")
    rows, tail, all_calls = [], [], []
    sessions, native, seen, versions = set(), set(), set(), set()
    previous_end = 0
    for i, entry in enumerate(planned):
        task, _, arm = entry
        name = "-".join(map(str, entry))
        resumed = i in record["pending"]
        folder = (suffix if resumed else root) / name
        other = (root if resumed else suffix) / name
        if other.exists() or other.is_symlink():
            raise ValueError("duplicated attempt")
        trial = original_trial(root, folder, i)
        incident = i == d_meter_suffix.STOP
        if incident:
            if (trial / "window.json").exists():
                raise ValueError("unexpected window for interrupted trial")
        else:
            window = read(trial / "window.json")
            if (
                window["position"] != i
                or tuple(window["order"]) != entry
                or not 0 < window["start_ns"] < window["end_ns"]
                or window["wall"] >= record["deadline"]
            ):
                raise ValueError("invalid attempt window")
            if resumed:
                if previous_end > window["start_ns"]:
                    raise ValueError("suffix overlap or reordering")
                previous_end = window["end_ns"]
        result = read(trial / "result.json")
        meter = trial / "meter"
        manifest = read(meter / "manifest.json")
        limits = meta["limits"][task]
        turns = result["turns"]
        session = read(meter / "turn-1.session")["session"]
        if (
            not manifest_ok(manifest, campaign, arm, limits)
            or result["task"] != task
            or result["client"] != arm
            or not session
            or session in native
            or not manifest["session"]
            or manifest["session"] in sessions
            or len(turn_paths(trial)) != len(turns)
        ):
            raise ValueError("missing or inconsistent attempt identity")
        sessions.add(manifest["session"])
        native.add(session)
        usage = tally(meter, len(turns), campaign["model"], seen)
        versions.update(usage["versions"])
        if incident:
            if usage["issues"] != ["missing request identity"] or "usage" in result:
                raise ValueError("different metering incident")
        elif usage != result["usage"] or usage["issues"]:
            raise ValueError("usage mismatch")
        paid = []
        for j in range(1, len(turns) + 1):
            path = meter / f"turn-{j}.jsonl"
            calls = calls_in_order(path)
            changes = events(meter, j)
            if incident:
                # d_meter_suffix.check verified this exact log and both reservations.
                paid.extend(r for r in calls if "reserved_usd" in r)
            else:
                paid.extend(
                    check_turn(
                        read(path.with_suffix(".cleanup")),
                        calls,
                        changes,
                        limits,
                        campaign["model"],
                    )
                )
        all_calls.extend(paid)
        if resumed:
            tail.extend(paid)
        rows.append(
            {
                "order": list(entry),
                "result": sha(trial / "result.json"),
                "window": None if incident else sha(trial / "window.json"),
                "turns": len(turns),
                "status": result["status"],
                "delivered": bool(delivered(trial, practice.TASKS[task], result)),
                "requests": len(paid),
                "usd": usage["usd"],
            }
        )
    ledger = suffix / "settings/ledger.jsonl"
    totals = reconcile_totals(record, tail, read_lines(ledger))
    if (
        len(versions) != 1
        or totals["requests"] != len(all_calls)
        or len({r["id"] for r in all_calls}) != len(all_calls)
        or sum("estimated_usd" not in r for r in all_calls) != 2
        or not math.isclose(
            totals["settled_usd"],
            sum(r.get("estimated_usd", 0) for r in all_calls),
            abs_tol=1e-8,
            rel_tol=0,
        )
    ):
        raise ValueError("unreconciled combined panel")
    return {
        "scope": "Public D collection. Delivery only, no task scores. Two unresolved charges on one retained failure. No complete total cost.",
        "registration": sha(registration),
        "continuation": sha(continuation),
        "driver": sha(Path(__file__)),
        "suffix_ledger": sha(ledger),
        "versions": sorted(versions),
        "attempts": len(rows),
        "turns": sum(r["turns"] for r in rows),
        "delivered": dict(Counter(r["order"][2] for r in rows if r["delivered"])),
        "metering_complete": False,
        "ledger": totals,
        "rows": rows,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for k in ("root", "registration", "continuation", "output"):
        cli.add_argument(k, type=Path)
    args = vars(cli.parse_args())
    out = args.pop("output")
    if out.exists():
        raise ValueError("use a new collection path")
    summary = collect(**args)
    save(out, summary)
    print({k: summary[k] for k in ("attempts", "turns", "delivered", "ledger")})
