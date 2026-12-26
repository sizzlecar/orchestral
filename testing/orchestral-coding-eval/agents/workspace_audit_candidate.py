"""One packaged Orch follow-up to the frozen DevAudit trial. Never rerun peers."""

import os
import sys
from pathlib import Path
from unittest.mock import patch

import exercises
from exercise_receipts import read
from exercises import HERE, Campaign, attempt, save, sha, tally
from meter import check_upstream
from workspace_audit_trial import TASK, prepare, validate

BASE = "11eee0b9da544e8f9053a94c3b651b8c2b1d7fb1b0d42d8d3f45ec2bc74fc93b"
PACKAGE = HERE.parent / "reports/2026-12-26-shell-approval-package.json"
CAP = 0.06
OUT = "DevAudit-1-orch"


def design(root, cli):
    ref = root / "first"
    old = validate(ref, BASE)
    archive = read(PACKAGE)["archive"]
    assert sha(cli) == archive["executable_sha256"]
    options = read(ref / "settings.json")
    options["tools"]["orch"] = str(cli)
    options["identities"]["orch"]["sha256"] = sha(cli)
    options["cap"] = CAP
    config = ref / "live/config-32.yaml"
    assert sha(config) == read(ref / "live/plan.json")["campaign"]["config"]["32"]
    assert sha(root / "qualified.json") == old["qualification"]
    plan = {
        "scope": "One new cold Orch attempt under Auto. No retries, peers, holdout or ranking credit. Record denied operations from the native journal. No denial means recovery untested.",
        "source": BASE,
        "revision": archive["revision"],
        "binary": sha(cli),
        "config": sha(config),
        "cap": CAP,
        "order": [[TASK["id"], 1, "orch"]],
        "limits": old["limits"],
        "require": old["require"],
        "runner": sha(Path(__file__)),
        "checks": {
            k: sha(HERE / k)
            for k in ("workspace_audit_review.py", "workspace_audit_replay.py")
        },
    }
    return options, config, plan, old


def run(root, cli, identity=None):
    out = root / "candidate"
    options, config, plan, old = design(root, cli)
    settings = out / "settings.json"
    if identity is None:
        out.mkdir()
        save(settings, options)
        plan["settings"] = sha(settings)
        save(out / "plan.json", plan)
        print(sha(out / "plan.json"))
        return
    plan["settings"] = sha(settings)
    assert read(settings) == options and read(out / "plan.json") == plan
    assert sha(out / "plan.json") == identity and not (out / OUT).exists()
    campaign = Campaign({32: settings}, 720)
    campaign.verify_binaries()
    campaign.admit(600, 1, 1)
    check_upstream(options["connect_port"])

    def start(task, root, folder):
        prompts = prepare(task, root, folder)
        assert {
            str(k.relative_to(root)): sha(k)
            for k in root.rglob("*")
            if k.is_file() and ".git" not in k.parts
        } == old["files"]
        return prompts

    with patch.object(exercises, "prepare", start):
        result = attempt(
            TASK, None, out / OUT, settings, "orch", config, campaign=campaign
        )
    result["usage"] = tally(out / OUT / "meter", 1, campaign.model, set())
    save(out / OUT / "result.json", result)
    print(result["status"], campaign.spent)
    assert not result["usage"]["issues"]


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    root, cli, *rest = sys.argv[1:]
    run(Path(root).resolve(strict=True), Path(cli).resolve(strict=True), *rest)
