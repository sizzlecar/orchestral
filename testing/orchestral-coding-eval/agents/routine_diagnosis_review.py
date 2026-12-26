"""Check a prospective single-client run without changing the three-way denominator."""

import argparse
import tempfile
from pathlib import Path

import frozen_diagnosis as frozen
import routine_diagnosis as study
from exercise_receipts import delivered, read, tally, timing
from exercise_stage import reconcile
from exercises import practice, save, sha
from score import calls_in_order

PIN = "261478c35b9ee444f704aacef58d446c6b06cce25e73073e8ea049f6117c85e2"


def review(previous, builds, root, run):
    with tempfile.TemporaryDirectory() as tmp:
        registered = Path(tmp) / "registration"
        study.register(previous, builds, registered)
        assert sha(registered / "plan.json") == PIN == sha(root / "plan.json")
        assert sha(registered / "settings.json") == sha(root / "settings.json")
    plan = read(root / "plan.json")
    folder = root / "live/D10-1-orch"
    meter = folder / "meter"
    profile = read(meter / "manifest.json")
    reference = read(previous / "live/D10-1-orch/meter/manifest.json")
    for key in (
        "client",
        "model",
        "reasoning",
        "sources",
        "context",
        "limits",
        "client_cargo_sha256",
        "native_step_limit",
    ):
        assert profile[key] == reference[key], key
    assert profile["binary"] == plan["client"]
    assert profile["session"] and profile["session"] != reference["session"]
    result = read(folder / "result.json")
    assert (result["task"], result["client"], len(result["turns"])) == (
        "D10",
        "orch",
        1,
    )
    usage = tally(meter, 1, plan["model"], set())
    calls = calls_in_order(meter / "turn-1.jsonl")
    paid = [r for r in calls if "reserved_usd" in r]
    spent = reconcile(root / "ledger.jsonl", paid, plan["cap"])
    assert not usage["issues"] and usage["versions"] == [plan["model"]]
    assert abs(spent - usage["usd"]) < 1e-9
    row = {
        "client": "orch",
        "result": sha(folder / "result.json"),
        "usage": usage,
        "delivered_within_limits": delivered(folder, study.TASK, result),
        **timing(result["turns"], plan["limits"][0]),
    }
    if run:
        (root / "checks").mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        template = Path(tmp).resolve() / "template"
        with frozen.clean_root(template) as work:
            practice.prepare(study.TASK, work)
            if run:
                box = frozen.Sandbox(work)
                for cmd in (["test", "--locked", "--no-run"], ["clean"]):
                    assert (
                        box.run("cargo", *cmd, "--offline", "-p", frozen.PACKAGE)[0]
                        == 0
                    )
            work.rename(template)
        checks = frozen.analyze(root, template, row, run)
    polls = sum(r["phase"] == "poll_only" for r in checks["rounds"])
    timeline = checks.get("timeline", {})
    mechanical = all(
        [
            checks["only_target"],
            checks["delivered"],
            timeline.get("failure_before_first_edit"),
            timeline.get("pass_after_last_edit"),
            checks.get("production", {}).get("extended", {}).get("exit") == 0,
            bool(checks.get("detected_by_added")),
            polls <= 1,
        ]
    )
    return {
        "plan": plan,
        "registration": PIN,
        "ledger": sha(root / "ledger.jsonl"),
        "attempt": row,
        "checks": checks,
        "poll_only": polls,
        "mechanical_before_answer_review": mechanical,
        "review": sha(Path(__file__)),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("previous", "builds", "root", "output"):
        p.add_argument(name, type=lambda s: Path(s).resolve())
    p.add_argument("--run", action="store_true")
    args = p.parse_args()
    save(args.output, review(args.previous, args.builds, args.root, args.run))
