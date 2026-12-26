"""Verify both single-client follow-ups against the registered A contracts."""

import hashlib
import sys
import tempfile
from pathlib import Path

from a_receipts import ObservationReview, read, validated_reports
from exercises import HERE, save, sha
from native import cargo_profile
from native_evidence import ledger_check
from post_edit_batches import timeline
from release_resume import turns, verdicts
from score import collect, read_lines
from verification_trial import CATALOG, PATCH, REG

TRIAL = "8391964e1fa56182d853014fbe9a53a88b6d6633c4f3540378019f94e39f4cca"


def review(root, jobs):
    spec = read(root / "plan.json")
    arm = spec["configs"]["orch"]
    if (
        sha(root / "plan.json") != TRIAL
        or spec["release_plan"] != REG
        or sha(HERE / "verification_trial.py") != spec["driver"]
        or sha(PATCH) != spec["patch"]
        or sha(CATALOG) != spec["catalog"]
        or sha(root / "orch.json") != arm["config"]
        or sha(root / "orch.settings.json") != arm["settings"]
        or any(sha(HERE / k) != v for k, v in spec["sources"].items())
    ):
        raise ValueError("registration drift")
    tools = read(root / "orch.settings.json")["tools"]
    plan = {
        **spec,
        "clients": {"orch": arm["client"]},
        "native_step_limits": {"orch": arm["steps"]},
        "native": spec["sources"],
        "wall_seconds": spec["wall"],
        "effort": spec["reasoning"],
        "client_cargo_sha256": hashlib.sha256(
            cargo_profile(tools.get("macos_sdk"))
        ).hexdigest(),
    }
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"] if t["id"] in spec["tasks"]}
    verified = validated_reports(jobs, plan, tasks, 1)["orch"]
    check = ObservationReview(plan, tasks)
    scores = collect(root / "jobs")
    if not scores["measurement_complete"] or scores["versions"] != [plan["model"]]:
        raise ValueError("unmetered run")
    rows = []
    paid = []
    for name, row in zip(spec["tasks"], scores["attempts"]["orch"], strict=True):
        data = check.inspect(jobs, [name, 1, "orch"], verified[name, 1], paid)
        folder = root / "jobs" / name / "attempt-1"
        history = turns(folder, "orch")
        if (
            name != row["task"]
            or data["eligible_for_review"] != row["automated"]
            or sum(r["ms"] for r in history) != row["ms"]
            or sum(r["requests"] for r in history)
            != row["usage"]["observed"]["requests"]
        ):
            raise ValueError("attempt differs from independent review")
        rows.append(
            {
                **row,
                **data,
                "turns": history,
                "controls": {
                    k: verdicts(root / "jobs" / name / k)
                    for k in ("reference", "regression")
                },
                "checks": verdicts(folder / "verification")
                if (folder / "verification/0/stdout.txt").is_file()
                else [],
                "diff": (folder / "changes.patch").read_text()
                if (folder / "changes.patch").exists()
                else None,
                "timeline": timeline(folder, "orch", tasks[name], True),
            }
        )
    ledger = root / "ledger.jsonl"
    cost = ledger_check(read_lines(ledger), paid, spec["budget_usd"])
    if (
        len(paid) > spec["requests"]
        or abs(cost - sum(r["usage"]["usd"] for r in rows)) > 1e-10
    ):
        raise ValueError("request totals differ")
    return {
        "registration": TRIAL,
        "plan": spec,
        "reviewer": sha(Path(__file__)),
        "rows": rows,
        "requests": len(paid),
        "ledger": sha(ledger),
        "estimated_usd": cost,
        "exit": read(root / "exit.json")["runner_exit"],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    root = Path(sys.argv[1]).resolve()
    original = root / "jobs"
    with tempfile.TemporaryDirectory() as temp:
        view = Path(temp)
        (view / "client-0").symlink_to(original, target_is_directory=True)
        for name in [
            "agent-config.yaml",
            *read(root / "plan.json")["tasks"],
            "stopped.json",
        ]:
            if (original / name).exists():
                (view / name).symlink_to(original / name)
        save(Path(sys.argv[2]), review(root, view))
