"""One prospective development check of the changed prompt, never replace a panel row."""

import argparse
import subprocess
import tempfile
from pathlib import Path

import exercises
import frozen_diagnosis as frozen
from exercise_receipts import read
from exercise_stage import Campaign
from exercises import HERE, practice, save, sha

REPORTS = HERE.parent / "reports"
SOURCE = REPORTS / "2026-12-26-frozen-d10.json"
PANEL = "03bc09882f50cd8f9a51974d773e244e9e0f48b20401eb01e976e5fc667055b1"
WALL = 720
TASK = frozen.TASK
CAP = 0.1


def register(previous, builds, root):
    frozen.inputs(previous)
    assert (
        sha(SOURCE)
        == "f8d206662301bbeb0d966167a8fa6e6634f0e7d8bd7251e39a37115b0d4d46d7"
    )
    assert sha(builds / "live/plan.json") == PANEL
    panel = read(builds / "live/plan.json")
    after = builds / "after"
    assert sha(after) == panel["clients"]["after"]
    version = subprocess.check_output([after, "--version"], text=True).strip()
    opts = read(previous / "settings.json")
    assert opts["identities"]["orch"]["version"] == version
    opts["tools"]["orch"] = str(after)
    opts["identities"]["orch"]["sha256"] = sha(after)
    opts["cap"] = CAP
    root.mkdir()
    save(root / "settings.json", opts)
    (root / "live").mkdir()
    plan = {
        "scope": "One forward check of Orch only on D10, not a paired timing comparison or score. Same public task, model, client resource profile, and checks. Test-profile CLI.",
        "gate": "Require verified delivery, original reproduction before editing, preserved original tests, post-change success, independent behavior check, new test detecting the fault on transfer, accurate answer and no more than one poll-only round. Count all model requests. Never retry.",
        "previous": sha(SOURCE),
        "panel": PANEL,
        "previous_registration": frozen.REGISTRATION,
        "client": opts["identities"]["orch"],
        "model": opts["model"],
        "effort": "medium",
        "cap": CAP,
        "wall": WALL,
        "limits": list(exercises.limits(TASK)),
        "settings": sha(root / "settings.json"),
        "config": sha(previous / "live/config-32.yaml"),
        "tasks": sha(practice.HERE / "tasks.json"),
        "audit": sha(Path(frozen.__file__)),
        "driver": sha(Path(__file__)),
    }
    assert (
        plan["config"] == read(previous / "live/plan.json")["campaign"]["config"]["32"]
    )
    assert plan["audit"] == read(SOURCE)["audit"]
    save(root / "plan.json", plan)
    print(sha(root / "plan.json"))


def execute(previous, builds, root, identity):
    with tempfile.TemporaryDirectory() as tmp:
        reference = Path(tmp) / "fresh"
        register(previous, builds, reference)
        assert identity == sha(root / "plan.json") == sha(reference / "plan.json")
        assert sha(root / "settings.json") == sha(reference / "settings.json")
    settings = root / "settings.json"
    campaign = Campaign({32: settings}, WALL)
    campaign.verify_binaries()
    target = root / "live/D10-1-orch"
    result = exercises.attempt(
        TASK,
        None,
        target,
        settings,
        "orch",
        previous / "live/config-32.yaml",
        campaign=campaign,
    )
    print(result["status"], len(campaign.rows), campaign.spent)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("previous", "builds", "root"):
        parser.add_argument(name, type=lambda s: Path(s).resolve())
    parser.add_argument("--live")
    a = parser.parse_args()
    if a.live:
        execute(a.previous, a.builds, a.root, a.live)
    else:
        register(a.previous, a.builds, a.root)
