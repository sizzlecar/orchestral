"""Offline custody, correction and verification evidence for the listener comparison."""

import hashlib
import sys
from pathlib import Path

from a_campaign import CATALOG, STAGE_CATALOG, SUITE
from a_receipts import ObservationReview, read, validated_reports
from a_replacement import attempt_dir
from exercises import HERE, save, sha
from native import cargo_profile
from native_evidence import ledger_check
from post_edit_batches import REPORTS, timeline
from score import collect, read_lines


def review(root, registration, profile):
    assert sha(root / "plan.json") == registration
    spec = read(root / "plan.json")
    assert sha(HERE / "listener_trial.py") == spec["driver"]
    assert spec["patch"] == sha(root / "notice.patch")
    assert spec["catalog"] == STAGE_CATALOG == sha(CATALOG) and spec["suite"] == SUITE
    assert all(sha(HERE / n) == h for n, h in spec["sources"].items())
    prior = read(REPORTS / "2026-12-26-post-edit-batches.json")["release"]
    assert prior["plan"]["revision"] == spec["base_release"]
    assert all(
        spec[k] == prior["plan"][k]
        for k in (
            "base",
            "tasks",
            "model",
            "reasoning",
            "limits",
            "runner",
            "route",
            "sources",
        )
    )
    assert spec["order"] == ["orch", "pi", "baseline", "opencode"]
    for arm, c in spec["configs"].items():
        assert c["settings"] == sha(root / f"{arm}.settings.json")
        assert c["config"] == sha(root / f"{arm}.json")
        if arm != "orch":
            label = "orch" if arm == "baseline" else arm
            assert c["client"] == prior["plan"]["configs"][label]["client"]
    clients = {k: spec["configs"][k]["client"] for k in spec["order"]}
    p = read(profile)
    assert p["driver"] == sha(HERE / "listener_profiles.py")
    denied = p["profiles"]["denied"]
    for arm, key in (("orch", "candidate_bind"), ("baseline", "base_bind")):
        assert denied[key]["cli"] == clients[arm]["sha256"]
        assert denied[key]["bind_denied"] and denied[key]["exit"] == 17
    assert (
        denied["candidate_bind"]["description"]
        == denied["base_bind"]["description"] + p["info"]
    )
    tools = read(root / "orch.settings.json")["tools"]
    plan = {
        **spec,
        "clients": clients,
        "native_step_limits": {k: spec["configs"][k]["steps"] for k in spec["order"]},
        "native": spec["sources"],
        "wall_seconds": spec["wall"],
        "effort": spec["reasoning"],
        "client_cargo_sha256": hashlib.sha256(
            cargo_profile(tools.get("macos_sdk"))
        ).hexdigest(),
    }
    jobs = root / "jobs"
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"] if t["id"] in plan["tasks"]}
    reports = validated_reports(jobs, plan, tasks, 1)
    checks = ObservationReview(plan, tasks)
    scores = collect(jobs)
    assert scores["measurement_complete"] and scores["versions"] == [plan["model"]]
    rows = []
    paid = []
    for arm in plan["order"]:
        (row,) = scores["attempts"][arm]
        name = row["task"]
        attempt = reports[arm][name, 1]
        entry = [name, 1, arm]
        inspected = checks.inspect(jobs, entry, attempt, paid)
        assert row["automated"] == inspected["eligible_for_review"]
        folder = attempt_dir(root, plan, entry)
        history = timeline(
            folder, "orch" if arm == "baseline" else arm, tasks[name], True
        )
        assert history["prompt"] == prior["rows"][0]["timeline"]["prompt"]
        patch = folder / "changes.patch"
        rows.append(
            {
                **row,
                **inspected,
                "timeline": history,
                "result": sha(folder / "result.json"),
                "patch": sha(patch) if patch.is_file() else None,
            }
        )
    ledger = root / "ledger.jsonl"
    cost = ledger_check(read_lines(ledger), paid, spec["budget_usd"])
    assert (
        len(paid) <= spec["requests"]
        and abs(cost - sum(r["usage"]["usd"] for r in rows)) < 1e-10
    )
    return {
        "scope": "One shared public task. Baseline is packaged 6712fd3, orch is the isolated patch. Review answers separately.",
        "plan": spec,
        "registration": registration,
        "driver": sha(Path(__file__)),
        "profiles": p,
        "rows": rows,
        "requests": len(paid),
        "estimated_usd": cost,
        "rates": paid[0]["rates"],
        "ledger": sha(ledger),
        "exit": read(root / "exit.json")["runner_exit"],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[4]), review(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3])))
