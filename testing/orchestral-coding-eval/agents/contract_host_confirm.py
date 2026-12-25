"""Fresh opt-in repetitions only after all four configured repairs passed."""

import json
import os
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import contract_host as host
from contract_host import base


def configure():
    host.ORDER = {case: ["on"] * 3 for case in host.ORDER}
    plan, _, port = host.register()
    first = Path("../report.json")
    prior = base.read(first)
    if (
        prior["registration"]
        != "fbab450737eaf04c46a044865c3a7d14dcb1e1ebe1ebd17ad036f55144713152"
        or prior["registration"] != base.sha(Path("../plan.json"))
        or prior["plan"] != base.read(Path("../plan.json"))
        or {**plan, "order": prior["plan"]["order"]} != prior["plan"]
    ):
        raise ValueError("comparison changed")
    for group in prior["groups"].values():
        hits = [
            row["verified"]
            for name, row in group["rows"].items()
            if name.endswith("-on")
        ]
        if hits != [True, True]:
            raise ValueError("not eligible")
    plan["first"] = base.sha(first)
    plan["criteria"] = (
        "Three additional on sessions per case, no replacements. Combine with first two. Both tasks require 5/5 exact projections and independent verified repairs. Diagnostic only."
    )
    plan["sources"]["contract_host_confirm.py"] = base.sha(Path(__file__))
    return plan, port


def attempt(case):
    plan, _ = configure()
    if plan != base.read(base.PLAN):
        raise ValueError("resource drift")
    # Reuse the unchanged task runner; its internal registration includes
    # the original paired criteria, so dispatch the exact three jobs here.
    _, tools, port = host.register()
    key = base.provider_key()
    base.driver.Trace = host.Evidence
    base.driver.CONFIG = host.ENABLED
    start = host.time.monotonic()
    for i in range(3):
        if host.time.monotonic() - start > base.LIMIT - 90:
            raise TimeoutError(case)
        folder = Path("live") / case / f"{i}-on"
        base.driver.run(folder, tools, port, case, "orch", key)
        if any(
            r.get("rejected") or r.get("disconnected") or r.get("estimated_usd") is None
            for r in base.read_lines(folder / "meter/turn-1.jsonl")
        ):
            raise ValueError("incomplete meter")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    plan, port = configure()
    if sys.argv[1:] == ["--register"]:
        with base.PLAN.open("x") as f:
            json.dump(plan, f, indent=2)
        print(base.sha(base.PLAN))
    elif (
        len(sys.argv) >= 3
        and base.read(base.PLAN) == plan
        and base.sha(base.PLAN) == sys.argv[2]
    ):
        if sys.argv[1] == "--live" and len(sys.argv) == 3:
            base.check_upstream(port)
            Path("live").mkdir()
            with ProcessPoolExecutor(max_workers=2) as pool:
                list(pool.map(attempt, host.ORDER))
        elif sys.argv[1] == "--audit" and len(sys.argv) == 4:
            base.save(Path(sys.argv[3]), host.audit(plan))
        else:
            raise ValueError("operation")
    else:
        raise ValueError("register or verify the pinned plan")
