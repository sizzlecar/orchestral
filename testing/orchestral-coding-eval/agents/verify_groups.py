"""Replace two interrupted groups once. Preserve all discarded samples and charges."""

import argparse
import os
from pathlib import Path

from a_receipts import stopped, validated_reports
from a_replacement import attempt_dir
from exercises import save, sha
from meter import check_upstream, quote
from native_evidence import ledger_check
from score import calls_in_order, read_lines
from verify_supplement import dispatch, prepare
from verify_windows import CATALOG, EXTRA, OLD, PRIOR, check_inventory, read

CAP = 0.65
WALL = 3600
LOGS = {
    "pi": "343f3f07f0bcee0e719d37a33f1085aa3ad8d56cda8634123c585a8d40a4c709",
    "opencode": "cb123ad6b8f279847807a4ab2add6be0fa933ef3e3a9d6dd51c062aff6d16577",
}


def replacement(plan, previous, failures):
    names = {(t, n) for t, n, _ in failures}
    if len(names) != 2 or tuple(previous["interrupted"][:2]) in names:
        raise ValueError("unexpected or already replaced group")
    order = [e for e in plan["order"] if tuple(e[:2]) in names]
    counts = [
        sum(e[0] == t and e not in order for e in plan["order"]) for t in plan["tasks"]
    ]
    for t, count in zip(plan["tasks"], counts, strict=True):
        if [e for e in plan["order"] if e[0] == t][count:] != [
            e for e in order if e[0] == t
        ]:
            raise ValueError("non-terminal interruption")
    if len(order) != 2 * len(plan["clients"]):
        raise ValueError("incomplete group")
    return counts, order


def incident(root):
    plan, extra, prev = read(OLD), read(EXTRA), read(PRIOR)
    ledger = root / "meter/ledger.jsonl"
    marker = root / "jobs/stopped.json"
    if (
        sha(EXTRA) != "ce19770cc3ccb02f5728afd83f7887dcfb7fc070d76e757f4ada4b079c236f01"
        or sha(ledger)
        != "7f9f98411748d6a9df3f174aff23677cdbe7530c4e1b430a7af9590e3cef2b84"
        or sha(marker)
        != "a01e2833aa218a4b87a2ba28b660e69b9acd6aa96a75011626e232783afebaf3"
        or read(root / "plan.json") != extra
        or read(root / "exit.json") != {"runner_exit": 1}
        or any(
            sha(root / "meter" / (name + ".json")) != digest
            for name, digest in extra["settings"].items()
        )
    ):
        raise ValueError("changed interrupted window")
    context = {**plan, **extra, "scope": plan["scope"]}
    stop = stopped(root / "jobs", context, ledger)
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    reports = validated_reports(root / "jobs", context, tasks, 5)
    rows, unknown, failed = {}, {}, []
    recorded = []
    for entry in extra["order"]:
        t, n, arm = entry
        d = attempt_dir(root, plan, entry)
        if not (d / "result.json").exists():
            continue
        result = read(d / "result.json")
        if result != reports[arm][t, n]:
            raise ValueError("changed attempt")
        recorded.append(tuple(entry))
        log = d / "meter/turn-1.jsonl"
        broken = result["status"] == "infrastructure_error"
        if broken:
            if sha(log) != LOGS[arm]:
                raise ValueError("unrecognized incident")
            failed.append(entry)
        calls = calls_in_order(log)
        if read_lines(log.with_suffix(".starts")) != [
            {"id": r["id"], "index": r["index"]} for r in calls
        ]:
            raise ValueError("unreconciled call")
        for r in calls:
            key = r["id"]
            if (
                key in rows
                or r.get("route") != plan["route"]
                or r["requested_model"] != plan["model"]
            ):
                raise ValueError("changed request")
            rows[key] = r
            if r.get("provider_request_id"):
                if quote(plan["model"], r["usage"]) != r["estimated_usd"]:
                    raise ValueError("price drift")
            elif (
                broken
                and r.get("rejected") == "OSError"
                and r.get("delivered") is False
                and "upstream" in r["timing_ns"]
                and "headers" not in r["timing_ns"]
                and not {
                    "usage",
                    "estimated_usd",
                    "http_status",
                    "response_id",
                }.intersection(r)
            ):
                unknown[key] = r["reserved_usd"]
            else:
                raise ValueError("unexpected failure")
    check_inventory(root / "jobs", reports, recorded, tasks)
    events = read_lines(ledger)
    for key, usd in unknown.items():
        if not usd > 0 or [e for e in events if e["id"] == key] != [
            {"id": key, "usd": usd, "phase": "reserve"}
        ]:
            raise ValueError("changed held reservation")
    paid = [e for e in events if e["id"] not in unknown]
    issued = [rows[e["id"]] for e in paid if e["phase"] == "reserve"]
    held = sum(unknown.values())
    settled = ledger_check(paid, issued, extra["usd_cap"] - held)
    if (
        len(unknown) != 10
        or len(issued) + len(unknown) != len(rows)
        or len(failed) != 2
    ):
        raise ValueError("wrong request inventory")
    counts, order = replacement(plan, prev, failed)
    if (
        counts != [16, 20, 16, 20]
        or any(e not in order for e in stop["missing"])
        or len(rows) + 12 * len(order) > extra["max_requests"]
        or settled + held + CAP > extra["usd_cap"]
        or read(marker)["elapsed_ms"] + WALL * 1000 > extra["wall_seconds"] * 1000
    ):
        raise ValueError("outside registered bounds")
    return {
        "previous": sha(EXTRA),
        "ledger": sha(ledger),
        "marker": sha(marker),
        "failed": failed,
        "logs": LOGS,
        "requests": len(rows),
        "unsettled": len(unknown),
        "held_usd": held,
        "settled_usd": settled,
        "recorded": list(map(list, recorded)),
        "completed_prefixes": counts,
        "order": order,
    }


def main():
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("prior", "meter", "extra", "runner", "native", "out", "plan"):
        cli.add_argument(arg, type=Path)
    cli.add_argument("--live", action="store_true")
    a = cli.parse_args()
    closed, settings = prepare(
        a.prior, a.meter, a.runner, a.native, a.out, a.live, cap=CAP
    )
    if (
        closed != read(PRIOR)
        or sha(a.runner) != read(EXTRA)["runner"]
        or any((p / ".git").exists() for p in [a.out, *a.out.parents])
    ):
        raise ValueError("unexpected registration, runner or output")
    record = incident(a.extra)
    plan = {
        **record,
        "scope": "Only the two new transport interruptions. Replace entire groups once in original order. Preserve the earlier group replacement. No further retries, pooled time, total price or stage credit.",
        "driver": sha(Path(__file__)),
        "launcher": sha(Path(__file__).with_name("verify_supplement.py")),
        "runner": sha(a.runner),
        "wall_seconds": WALL,
        "usd_cap": CAP,
        "max_requests": len(record["order"]) * 12,
        "settings": settings["settings"],
    }
    if not a.live:
        if a.plan.exists():
            cli.error("use a fresh plan")
        save(a.plan, plan)
        return
    if read(a.plan) != plan:
        raise ValueError("plan mismatch")
    check_upstream(read(a.out / "meter/candidate.json").get("connect_port"))
    with (a.meter / "verify-repair-groups.claim").open("x") as handle:
        print(sha(a.plan), file=handle)
    dispatch(a.prior, a.runner, a.native, a.out, read(OLD), plan)


if __name__ == "__main__":
    main()
