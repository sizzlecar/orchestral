"""Record incomplete development rotations without awarding task credit."""

import argparse
from collections import Counter
from pathlib import Path

from a_receipts import read, stopped
from a_replacement import attempt_dir
from exercises import HERE, save, sha
from native_evidence import ledger_check
from score import calls_in_order, read_lines, turn_paths

PLANS = {
    "foreground-coding": "9f6834b3a2feb575f7960a2e699d1fe6a398a3df6913705e65b653a250415860",
    "resume": "8f33163e7a0745b63262efaee7b53b9efc7588a3ba83068a76d1c15de13a1de4",
}


def remaining(order, arms, completed):
    width = len(arms)
    cut = completed - completed % width
    if not 0 <= completed < len(order):
        raise ValueError("no interruption")
    for i in range(cut, len(order), width):
        group = order[i : i + width]
        if (
            len(group) != width
            or {r[2] for r in group} != set(arms)
            or len({tuple(r[:2]) for r in group}) != 1
        ):
            raise ValueError("incomplete group")
    return order[cut:]


def audit(root, ledger, name):
    registered = HERE.parent / f"reports/2026-12-24-{name}-registered.json"
    plan = read(registered)
    if (
        sha(registered) != PLANS[name]
        or read(root / "plan.json") != plan
        or read(root / "exit.json") != {"runner_exit": 1}
    ):
        raise ValueError("expected stopped registered run")
    stop = stopped(root / "jobs", plan, ledger)["stop"]
    n = stop["completed"]
    order = plan["order"]
    tail = remaining(order, plan["clients"], n)
    logs = read_lines(ledger)
    pending = {x["id"]: x for x in logs}
    held = {key: x["usd"] for key, x in pending.items() if x["phase"] == "reserve"}
    rows = []
    errors = []
    receipts = []
    for i, entry in enumerate(order[: n + 1]):
        folder = attempt_dir(root, plan, entry)
        receipts.append(sha(folder / "result.json"))
        for path in turn_paths(folder):
            for r in calls_in_order(path):
                if "reserved_usd" not in r:
                    continue
                if r["id"] in held:
                    if (
                        i != n
                        or r["reserved_usd"] != held[r["id"]]
                        or r.get("rejected") not in ("OSError", "TimeoutError")
                        or r.get("delivered") is not False
                    ):
                        raise ValueError("unexplained open reservation")
                    errors.append(
                        {
                            "type": r["rejected"],
                            "http": r.get("http_status"),
                            "ms": r["ms"],
                        }
                    )
                else:
                    rows.append(r)
    if (
        not errors
        or len(errors) != len(held)
        or len(rows) + len(held) != stop["request_starts"]
        or len(logs) != 2 * len(rows) + len(held)
    ):
        raise ValueError("incomplete reservation trace")
    ledger_check([x for x in logs if x["id"] not in held], rows, plan["usd_cap"])
    if sum(x["usd"] for x in pending.values()) > plan["usd_cap"]:
        raise ValueError("budget exceeded")
    return {
        "registration": sha(registered),
        "stop": stop,
        "ledger": sha(ledger),
        "marker": sha(root / "jobs/stopped.json"),
        "results": receipts,
        "interruption": order[n],
        "errors": errors,
        "settled_requests": len(rows),
        "known_usd": round(sum(r["estimated_usd"] for r in rows), 10),
        "reserved_not_settled_usd": round(sum(held.values()), 10),
        "retained_complete_blocks": dict(Counter(t for t, _, _ in order[: -len(tail)])),
        "displaced": n % len(plan["clients"]),
        "recovery_order": tail,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("coding", "coding_ledger", "resume", "resume_ledger", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("use a fresh output")
    save(
        args.output,
        {
            "scope": "Interrupted development only. Keep original charges and reservations. Restore the interrupted four-client block once in original order, then continue unstarted blocks. No task credit or full price inferred.",
            "driver": sha(Path(__file__)),
            "coding": audit(args.coding, args.coding_ledger, "foreground-coding"),
            "resume": audit(args.resume, args.resume_ledger, "resume"),
        },
    )
