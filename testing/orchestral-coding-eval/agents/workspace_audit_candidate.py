"""Single-client Orch follow-ups to the frozen DevAudit trial. Never rerun peers."""

import os
import sys
from pathlib import Path
from unittest.mock import patch

import exercises
import scratch_residue
from exercise_receipts import read
from exercises import HERE, Campaign, attempt, save, sha, tally
from meter import check_upstream
from workspace_audit_trial import TASK, prepare, validate

BASE = "11eee0b9da544e8f9053a94c3b651b8c2b1d7fb1b0d42d8d3f45ec2bc74fc93b"
PACKAGE = HERE.parent / "reports/2026-12-26-shell-approval-package.json"
CAP = 0.06
OUT = "DevAudit-1-orch"


def design(root, cli, revision=None):
    ref = root / "first"
    old = validate(ref, BASE)
    archive = read(PACKAGE)["archive"]
    if revision is None:
        assert sha(cli) == archive["executable_sha256"]
    else:
        assert len(revision) == 40 and all(c in "0123456789abcdef" for c in revision)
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
        "revision": revision or archive["revision"],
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
    if revision:
        plan["followup"] = {
            "prior": sha(root / "candidate/plan.json"),
            "scope": "Single local dev build. Verify end-to-end work under documented Auto policy. No timing comparison with optimized builds.",
            "accept": "Original gates and no approval denial or restricted actions. No retries.",
        }
    return options, config, plan, old


def run(root, cli, identity=None, *, revision=None, archive=None):
    out = root / ("recovery" if archive else "policy" if revision else "candidate")
    if archive:
        manifest = read(archive)
        assert revision is None and sha(cli) == manifest["executable_sha256"]
        assert sha(archive.parent.parent / manifest["archive"]) == manifest["sha256"]
        revision = manifest["revision"]
    options, config, plan, old = design(root, cli, revision)
    if archive:
        plan["checks"].update(
            {
                k: sha(HERE / k)
                for k in (
                    "scratch_residue.py",
                    "workspace_audit_followup.py",
                    "scratch_recovery_review.py",
                )
            }
        )
        plan["followup"].update(
            scope="Single packaged Orch diagnostic after two previous unattended failures. No retries or peer comparison.",
            baseline=sha(root / "policy/plan.json"),
            archive=manifest,
            added_gate="Workspace inventory must only show submitted sources/tests, including no scratch left under hidden project paths. Independently report evidence of per-Run temporary storage. Do not credit error recovery without a failure and subsequent successful private reproduction.",
        )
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

    baseline = {}
    capture = exercises.capture

    def record(root, initial, previous, output, readonly):
        if archive:
            save(
                out / "inventory.json",
                scratch_residue.compare(baseline, scratch_residue.snapshot(root)),
            )
        return capture(root, initial, previous, output, readonly)

    def start(task, root, folder):
        prompts = prepare(task, root, folder)
        assert {
            str(k.relative_to(root)): sha(k)
            for k in root.rglob("*")
            if k.is_file() and ".git" not in k.parts
        } == old["files"]
        if archive:
            baseline.update(scratch_residue.snapshot(root))
        return prompts

    with (
        patch.object(exercises, "prepare", start),
        patch.object(exercises, "capture", record),
    ):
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
    archive = (
        Path(rest.pop(0)).resolve(strict=True)
        if rest and rest[0].endswith("archive.json")
        else None
    )
    revision = rest.pop(0) if rest and len(rest[0]) == 40 else None
    run(
        Path(root).resolve(strict=True),
        Path(cli).resolve(strict=True),
        *rest,
        revision=revision,
        archive=archive,
    )
