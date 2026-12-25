"""Check a verification cue in fresh Orch runs without replacing prior observations."""

import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import contract_batch as batch
from contract_sweep import sweep

GUIDANCE = "check the affected entry point against its documented behavior"
ORDERS = {"duration": ("trial", "trial"), "tags": ("trial", "trial")}


def plan_for_verification():
    plan, tools, port = batch.plan_for_trial()
    previous = batch.ROOT.parent / "reports/2026-12-26-contract-batch.json"
    first = batch.read(previous)["plan"]
    for field in (
        "config",
        "fixtures",
        "model",
        "effort",
        "limits",
        "sources",
        "candidate",
    ):
        if first[field] != plan[field]:
            raise ValueError("different comparison conditions")
    if (
        plan["clients"]["old"] != first["clients"]["old"]
        or plan["clients"]["trial"] in first["clients"].values()
    ):
        raise ValueError("wrong binary")
    plan["reference"] = batch.sha(previous)
    for path in (
        Path(__file__),
        batch.ROOT / "contract_sweep.py",
        batch.ROOT / "boundary_sweep.py",
    ):
        plan["sources"][path.name] = batch.sha(path)
    plan["criteria"] = (
        "New diagnostic only. Two fresh sessions per case. Require all four repairs to pass each interface, preserve and pass existing and new tests, detect both isolated defects, verify after edits, meet scope and deliver. "
        "Check the offline grids for regressions. Report the earlier first-batch measure independently as qualified. Record all request counts and timings. Existing controls are historical, no causal speed claim."
    )
    return plan, tools, port


def audit(plan):
    result = batch.audit(plan)
    for case, group in result["groups"].items():
        for name, row in group["rows"].items():
            root = Path("live") / case / name
            grid = sweep(case, {n: (root / n).read_text() for n in batch.driver.FILES})
            row["grid"] = grid
            row["verified_repair"] = (
                row["repair"]
                and row["detect_logic"]
                and row["detect_wiring"]
                and grid["public"] == grid["helper"] == grid["total"]
            )
    return result


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    # Configure only this standalone process. Keep the original runner and
    # its first-batch scoring rule pinned to the prior commit.
    batch.ORDERS = ORDERS
    batch.GUIDANCE = GUIDANCE
    plan, tools, port = plan_for_verification()
    if sys.argv[1:] == ["--register"]:
        with batch.PLAN.open("x") as f:
            json.dump(plan, f, indent=2)
        print(batch.sha(batch.PLAN))
    elif (
        len(sys.argv) >= 3
        and batch.read(batch.PLAN) == plan
        and batch.sha(batch.PLAN) == sys.argv[2]
    ):
        if sys.argv[1] == "--live" and len(sys.argv) == 3:
            batch.driver.Trace = batch.Observation
            batch.check_upstream(port)
            key = batch.provider_key()
            Path("live").mkdir()
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = [pool.submit(batch.run, c, tools, port, key) for c in ORDERS]
                for job in jobs:
                    job.result()
        elif sys.argv[1] == "--audit" and len(sys.argv) == 4:
            batch.save(Path(sys.argv[3]), audit(plan))
        else:
            raise ValueError("expected --live SHA or --audit SHA REPORT")
    else:
        raise ValueError("register or verify the pinned plan")
