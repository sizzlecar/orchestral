"""Reconstruct and audit the additional three trials per task (offline only)."""

import sys
from pathlib import Path

from contract_verification import GUIDANCE, ORDERS, audit, batch, plan_for_verification


def confirm():
    if not __debug__:
        raise RuntimeError("enable assertions")
    batch.ORDERS = {k: ("trial",) * 3 for k in ORDERS}
    batch.GUIDANCE = GUIDANCE
    plan, _, _ = plan_for_verification()
    first = Path("../report.json")
    previous = batch.read(first)
    pinned = "3e41f350240b28962934b99c4bfea8d2064b68abee20b95e030f754d2e817216"
    if (
        previous["registration"] != pinned
        or batch.sha(Path("../plan.json")) != pinned
        or previous["plan"] != batch.read(Path("../plan.json"))
        or {**plan, "order": previous["plan"]["order"]} != previous["plan"]
        or batch.sha(first)
        != batch.sha(
            batch.ROOT.parent / "reports/2026-12-26-contract-verification.json"
        )
        or not all(
            row["verified_repair"]
            for group in previous["groups"].values()
            for row in group["rows"].values()
        )
    ):
        raise ValueError("unexpected initial study")
    plan["first"] = batch.sha(first)
    plan["confirmation_driver"] = batch.sha(Path("confirm.py"))
    plan["criteria"] = plan["criteria"].replace(
        "Two fresh sessions per case. Require all four",
        "Three supplemental sessions per case after the initial two. No replacement. Require all ten",
    )
    if (
        batch.sha(batch.PLAN)
        != "d869a5f7689a0cd185f7e1214d60efcbc1b776ec0208f131ba4854ea1dc0cad4"
        or batch.read(batch.PLAN) != plan
    ):
        raise ValueError("confirmation plan mismatch")
    return audit(plan)


if __name__ == "__main__":
    batch.save(Path(sys.argv[1]), confirm())
