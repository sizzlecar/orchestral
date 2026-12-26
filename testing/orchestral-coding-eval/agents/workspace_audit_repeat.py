"""Register a fresh three-client DevAudit block, changing only the Orch package."""

import shutil
import sys
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, Campaign, save, sha
from meter import route
from workspace_audit_candidate import BASE
from workspace_audit_trial import validate

REPORT = HERE.parent / "reports/2026-12-26-small-output-verification.json"


def register(root, out, cli):
    ref = root / "first"
    reg = validate(ref, BASE)
    settings = read(ref / "settings.json")
    package = read(REPORT)["package"]
    assert sha(cli) == package["executable_sha256"]
    assert settings["model"] == reg["model"] == "gpt-6-luna"
    assert settings["identities"] == reg["clients"]
    assert route(settings["connect_port"]) == reg["route"]
    assert settings["cap"] == reg["cap"] and reg["effort"] == "medium"
    assert sha(root / "qualified.json") == reg["qualification"]
    settings["tools"]["orch"] = str(cli)
    settings["identities"]["orch"]["sha256"] = sha(cli)
    out.mkdir()
    shutil.copyfile(root / "qualified.json", out / "qualified.json")
    trial = out / "first"
    trial.mkdir()
    save(trial / "settings.json", settings)
    campaign = Campaign({32: trial / "settings.json"}, reg["seconds"])
    campaign.verify_binaries()
    campaign.admit(600, 1, 3)
    reg.update(
        baseline=BASE,
        package=package,
        clients=campaign.identities,
        settings=sha(trial / "settings.json"),
        review_rule=(
            "Keep frozen automated scores even on missing trace evidence. Separately "
            "inspect each final answer and pre-edit output, including any exposure "
            "of rule body text. No manual upgrades, retries or performance ranking."
        ),
    )
    for name in (
        "workspace_audit_repeat.py",
        "workspace_audit_review.py",
        "workspace_audit_replay.py",
        "action_trace.py",
        "caller_comparison.py",
        "response_rounds.py",
    ):
        reg["sources"][name] = sha(HERE / name)
    save(trial / "registration.json", reg)
    identity = sha(trial / "registration.json")
    validate(trial, identity)
    print(identity)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    register(*(Path(arg).resolve() for arg in sys.argv[1:]))
