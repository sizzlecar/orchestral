"""Reconcile public action results with native transcripts and client-side notices."""

import sys
from pathlib import Path

import check_selection as run
from exercise_receipts import read
from exercises import HERE, save, sha
from release_blind_review import charge

REG = "d4075a72220cc33578ca4a819e84ca8f94c0811d80afe959f6a3871f1e33e8c4"


def review():
    report = read(Path("report.json"))
    assert sha(Path("plan.json")) == REG == report["registration"]
    plan = read(Path("plan.json"))
    assert report["plan"] == plan and run.audit(plan) == report
    assert all(sha(HERE / k) == v for k, v in plan["driver"].items())
    for row in report["rows"]:
        case, arm = row["case"], row["arm"]
        folder = Path("live") / f"{case}-{arm}"
        client = "orch" if arm == "prior" else arm
        text = run.final_text(client, (folder / "turn-1/stdout.txt").read_text())
        assert run.digest(text) == row["answer"]
        assert len(text) <= 750
        row["final_text"] = text
        commands = run.load(folder, client, 1, expand_artifacts=False)
        if client == "orch":
            row["notices"] = [
                a.result.get("test_notice")
                for a in commands
                if a.tool == "exec_command"
            ]
        calls = run.calls_in_order(folder / "meter/turn-1.jsonl")
        row["charges"] = [charge(c) for c in calls]
    pre = read(Path("pre/report.json"))
    assert pre["registration"] == REG and pre["driver"] == sha(
        HERE / "check_selection_replay.py"
    )
    report.update(
        preflight=pre,
        reviewer=sha(Path(__file__)),
        billing=sha(HERE / "release_blind_review.py"),
    )
    return report


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[1]), review())
