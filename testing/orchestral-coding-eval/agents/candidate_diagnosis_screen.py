"""Reconstruct the frozen public diagnosis screen from a complete native archive."""

import argparse
import math
from pathlib import Path

from diagnosis_production import EXTRA, OTHERS, PROBES, TARGETS, run_once
from diagnosis_production_audit import reconcile
from exercise_receipts import delivered, read
from exercise_stage import reconcile as ledger_check
from exercises import HERE, practice, save, sha
from meter import PRICES
from score import calls_in_order, tally


def validate(pin, plan):
    campaign = plan["campaign"]
    if (
        {k: v for k, v in plan.items() if k != "campaign"} != pin["design"]
        or campaign["clients"] != pin["clients"]
        or campaign["model"] != pin["model"]
        or list(PRICES[pin["model"]]) != pin["price"]
        or campaign["client_cargo_sha256"] != pin["profile"]
        or campaign["guard"] != pin["sources"]["exercise_stage.py"]
        or campaign["native_step_limits"]
        != {"32": {"orch": 32, "pi": None, "opencode": 32}}
        or pin["budget"]
        != {
            "wall_seconds": campaign["seconds"],
            "max_requests": campaign["max_requests"],
            "usd_cap": campaign["usd_cap"],
        }
        or any(sha(HERE / name) != d for name, d in pin["sources"].items())
        or practice.SUITE["revision"] != pin["tasks_revision"]
        or {name: sha(HERE / "checks" / PROBES[name][1]) for name in TARGETS}
        != pin["checks"]
    ):
        raise ValueError(
            "different candidate, budget, price, harness or independent checks"
        )


def control(name, mode, entry):
    expected = [] if mode == "healthy" else [TARGETS[name]]
    extended = [] if mode == "healthy" else sorted([TARGETS[name], EXTRA[name]])
    if (
        entry["original"]["failed"] != expected
        or entry["extended"]["failed"] != extended
    ):
        raise ValueError("wrong control verdict")


def outside_review(name, changes):
    """Match the frozen overlay's allowlist without opening an unreviewed tree."""
    for key in changes:
        path = Path(key)
        if (
            not path.parts
            or path.is_absolute()
            or ".." in path.parts
            or path.as_posix() != key
        ):
            raise ValueError("invalid patch path")
    source = practice.TASKS[name]["edits"][0][0]
    return set(changes) != {source} and set(changes) not in OTHERS[name]


def review(root, registration, dest):
    work = root / "live"
    plan = read(work / "plan.json")
    pin = read(registration)
    validate(pin, plan)
    campaign = plan["campaign"]
    if (
        (work / "stop.json").exists()
        or not (work / "ledger.jsonl").is_file()
        or sha(work / "config-32.yaml") != campaign["config"]["32"]
    ):
        raise ValueError("incomplete execution or different configuration")
    seen = set()
    requests = []
    rows = []
    controls = {}
    dest.mkdir(exist_ok=True)

    def check(name, key, trial=None, reference=False):
        folder = dest / key
        if not folder.exists():
            probe = HERE / "checks" / PROBES[name][1]
            run_once(
                practice.TASKS[name], folder, probe, attempt=trial, reference=reference
            )
        receipt = read(folder / "receipt.json")
        reconcile(folder, name, receipt)
        if trial and receipt["delta"] != sha(trial / "turn-1/delta.json"):
            raise ValueError("wrong submission")
        return receipt

    for name, rep, client in plan["order"]:
        if name not in controls:
            controls[name] = {}
            for mode in ("seeded", "healthy"):
                row = check(name, name + "-" + mode, reference=mode == "healthy")
                control(name, mode, row)
                controls[name][mode] = row
        key = f"{name}-{rep}-{client}"
        trial = work / key
        result = read(trial / "result.json")
        usage = tally(trial / "meter", 1, pin["model"], seen)
        if (
            (name, client) != (result["task"], result["client"])
            or usage != result["usage"]
            or usage["issues"]
        ):
            raise ValueError("mismatched result or incomplete measurement")
        requests.extend(
            c
            for c in calls_in_order(trial / "meter/turn-1.jsonl")
            if "reserved_usd" in c
        )
        row = {
            "order": [name, rep, client],
            "result": sha(trial / "result.json"),
            "delivered": delivered(trial, practice.TASKS[name], result),
            "usage": usage,
            "tested": None,
        }
        delta = trial / "turn-1/delta.json"
        if outside_review(name, read(delta)):
            if (dest / key / "receipt.json").exists():
                raise ValueError("unexpected receipt for unreviewed changes")
            row.update(pending="unreviewed delta", delta=sha(delta))
            rows.append(row)
            continue
        receipt = check(name, key, trial)
        row["receipt"] = sha(dest / key / "receipt.json")
        row["tested"] = all(
            receipt[phase]["exit"] == 0 for phase in ("original", "extended")
        )
        rows.append(row)
    amount = ledger_check(work / "ledger.jsonl", requests, campaign["usd_cap"])
    if (
        len(rows) != 30
        or len(requests) > campaign["max_requests"]
        or not math.isclose(
            sum(row["usage"]["usd"] for row in rows), amount, rel_tol=1e-7, abs_tol=1e-8
        )
    ):
        raise ValueError("unreconciled charges or scope")
    return {
        "scope": "Production screen only. No task credit. Explanation, scope, verification and submitted tests still require review.",
        "registration": sha(registration),
        "plan": sha(work / "plan.json"),
        "driver": sha(Path(__file__)),
        "controls": controls,
        "rows": rows,
        "requests": len(requests),
        "complete": True,
        "cost_if_settled": amount,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    save(args.output / "screen.json", review(args.root, args.registration, args.output))
