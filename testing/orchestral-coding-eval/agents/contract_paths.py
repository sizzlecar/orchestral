"""Third arm of the contract replay. Only display workspace filenames."""

import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import contract_context as base

original_reads = base.reads
batch = base.batch


def reads(case, arm):
    if arm != "paths":
        return original_reads(case, arm)
    listing = "".join(f"{n}\n" for n in sorted(base.driver.fixture(case)))
    return [
        *original_reads(case, "source"),
        (
            "exec_command",
            {"cmd": "ls -1"},
            {"exit_code": 0, "stderr": "", "stdout": listing},
        ),
    ]


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    # Resolve the original two arms and check their inputs before adding an arm.
    # The working directory is next to the same two frozen native traces.
    plan, tools, port = base.registration()
    parent = Path("../context/report.json")
    earlier = batch.read(parent)
    if (
        earlier["registration"]
        != "851b411c5c5d9b3adf5a726950af2800390532cdf9f9a5b6190a34bbd65190c5"
        or earlier["plan"] != plan
        or batch.sha(Path("../context/plan.json")) != earlier["registration"]
    ):
        raise ValueError("changed baseline")
    base.reads = reads
    base.ORDERS = {c: ("paths", "paths") for c in base.CASES}
    plan["order"] = {k: list(v) for k, v in base.ORDERS.items()}
    plan["reference"] = batch.sha(parent)
    plan["sources"]["contract_paths.py"] = batch.sha(Path(__file__))
    plan["criteria"] = (
        "Supplementary diagnostic. Same prefix as source plus one root listing. No replacement. Require the model to obtain the correct clause before editing, pass both independent interfaces, both isolated faults, grids, final verification, delivery and scope in all four. No ranking."
    )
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
            base.driver.Trace = base.Replay
            batch.check_upstream(port)
            key = batch.provider_key()
            Path("live").mkdir()
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = [pool.submit(base.run, c, tools, port, key) for c in base.CASES]
                for job in jobs:
                    job.result()
        elif sys.argv[1] == "--audit" and len(sys.argv) == 4:
            report = base.audit(plan)
            for case, g in report["groups"].items():
                for name, row in g["rows"].items():
                    path = Path("live") / case / name
                    raw = batch.read_lines(path / "meter/turn-1.jsonl")
                    changed = next(
                        (
                            r["index"]
                            for r in raw
                            if r["workspace"] != raw[0]["workspace"]
                        ),
                        None,
                    )
                    row["first_change_visible"] = changed
                    row["before_edit"] = bool(
                        changed and row["docs_input"] and row["docs_input"][0] < changed
                    )
            batch.save(Path(sys.argv[3]), report)
        else:
            raise ValueError("operation")
    else:
        raise ValueError("register or verify the pinned plan")
