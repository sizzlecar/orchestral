"""Join the intact and replaced blocks of the foreground development rotation."""

import argparse
from pathlib import Path

from a_receipts import read
from a_replacement import attempt_dir
from exercises import HERE, save, sha
from foreground_intervals import inspect
from foreground_panel import measurements, panel, summary
from recovered_rotation import audit_recovery, derive
from score import tally, timing

INTACT = HERE.parent / "reports/2026-12-24-foreground-intact.json"


def prior(root, ledger, recovery):
    plan = read(root / "plan.json")
    intact = inspect(
        root, len(plan["tasks"]), union=True, ledger=ledger, interrupted=True
    )
    if intact != read(INTACT):
        raise ValueError("changed intact block")
    replacement = audit_recovery("coding", root, ledger, recovery)
    catalog = HERE.parent / "tasks.json"
    if sha(catalog) != plan["catalog"]:
        raise ValueError("changed catalog")
    tasks = {t["id"]: t for t in read(catalog)["tasks"]}
    group = intact["receipt"]["recovery_order"]
    folder = recovery / group[0][0]
    local, _ = derive(plan, group, read(folder / "recovery.json"))
    rows = []
    seen = set()
    prompts = {}
    sessions = set()
    versions = set()
    for pos, entry in enumerate(plan["order"]):
        name, rep, arm = entry
        offset = pos - len(intact["rows"])
        if offset < 0:
            row = intact["rows"][pos]
            identity = [row["task"], row["rep"], row["arm"]]
            d = attempt_dir(root, plan, entry)
            m = row["metrics"]
            automated = m["eligible"]
        else:
            row = replacement["rows"][offset]
            identity = row["order"]
            d = attempt_dir(folder, local, row["local"])
            m = row
            automated = m["automated"]
        if identity != entry or sha(d / "result.json") != row["result"]:
            raise ValueError("changed attempt")
        turns = read(d / "result.json")["turns"]
        for i in range(1, len(turns) + 1):
            digest = sha(d / f"turn-{i}/prompt.txt")
            if digest != prompts.setdefault((name, i), digest):
                raise ValueError("changed prompt")
        session = read(d / "meter/turn-1.session")["session"]
        if not session or session in sessions:
            raise ValueError("missing or reused session")
        sessions.add(session)
        usage = tally(d / "meter", len(turns), plan["model"], seen)
        versions.update(usage["versions"])
        if usage["issues"] or abs(usage["usd"] - m["usd"]) > 1e-10:
            raise ValueError("different usage")
        obs = {
            "delivered": m["delivered"],
            "verified": m["verified"],
            "eligible_for_review": automated,
        }
        metrics = measurements(d, arm, tasks[name], obs)
        elapsed = timing(turns, plan["limits"][0])
        if elapsed["ms"] != m["elapsed_ms"]:
            raise ValueError("changed timing")
        rows.append(
            {
                "arm": arm,
                "task": name,
                "repetition": rep,
                "part": "prior",
                "result": row["result"],
                "automated": automated,
                "metrics": metrics,
                "usage": usage,
                **elapsed,
            }
        )
    if len(versions) != 1:
        raise ValueError("different model versions")
    return rows, {"intact": sha(INTACT), "replacement": replacement}


def report(args):
    rows, meta = prior(args.root, args.ledger, args.recovery)
    names = {"prior": read(args.root / "plan.json")["tasks"]}
    receipts = {"prior": meta}
    if args.transfer:
        root, ledger = args.transfer
        if args.ledger.samefile(ledger) or (
            args.recovery / "settings/ledger.jsonl"
        ).samefile(ledger):
            raise ValueError("separate ledger required")
        more, receipts["transfer"] = panel(root, ledger, "transfer")
        rows.extend(more)
        names["transfer"] = read(root / "plan.json")["tasks"]
    result = {
        "scope": "Development only. All attempts of retained complete blocks plus the registered replacements. Displaced attempts and open reservations remain in the recovery accounting. Concurrent work affects timings. No content verdict.",
        "driver": sha(Path(__file__)),
        "panels": receipts,
        "observations": rows,
        "separate": {key: summary(rows, {key: tasks}) for key, tasks in names.items()},
    }
    if args.transfer:
        result["combined"] = summary(rows, names)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("root", "ledger", "recovery", "output"):
        parser.add_argument(field, type=Path)
    parser.add_argument("--transfer", nargs=2, type=Path)
    args = parser.parse_args()
    save(args.output, report(args))
