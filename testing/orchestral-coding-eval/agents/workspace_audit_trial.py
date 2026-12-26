"""Register and run one metered public diagnostic per client."""

import sys
from pathlib import Path
from unittest.mock import patch

import exercises
from exercise_receipts import read
from exercise_stage import Campaign
from exercises import HERE, limits, plan, practice, save, sha
from idle_review import REG
from meter import check_upstream, route
from workspace_audit_fixture import REV, TASK, prepare

CAP = 0.20
SECONDS = 2100
REPORT = HERE.parent / "reports/2026-12-26-command-verification-package.json"


def register(out, ref, cli, qualified):
    assert sha(ref / "registration.json") == REG
    basis = read(ref / "registration.json")
    settings = read(ref / "settings.json")
    assert sha(ref / "settings.json") == basis["settings"]
    package = read(REPORT)["package"]
    assert sha(cli) == package["executable_sha256"]
    assert (
        basis["effort"] == "medium"
        and settings["model"] == basis["model"] == "gpt-6-luna"
    )
    assert route(settings["connect_port"]) == basis["route"]
    settings["cap"] = CAP
    settings["tools"]["orch"] = str(cli)
    settings["identities"]["orch"]["sha256"] = sha(cli)
    out.mkdir()
    save(out / "settings.json", settings)
    campaign = Campaign({32: out / "settings.json"}, SECONDS)
    campaign.verify_binaries()
    campaign.admit(600, 1, 3)
    sources = [
        "workspace_audit_fixture.py",
        "workspace_audit_trial.py",
        "workspace_audit_controls.py",
        "checks/workspace_audit/check.py",
        "rust_checks.py",
        "workspace_trace.py",
        "native_evidence.py",
        "exercise_stage.py",
        "exercises.py",
        "meter.py",
        "score.py",
        "native.py",
        "exercise_receipts.py",
        "../practice/practice.py",
        "../practice/tasks.json",
        "../../../configs/orchestral.cli.yaml",
    ]
    checks = read(qualified)
    for key, arm in checks["runs"].items():
        assert len(arm["checks"]) == 3 and all(
            len(row) == 14 and all(row.values()) == (key == "both")
            for row in arm["checks"]
        )
    save(
        out / "registration.json",
        {
            "scope": "One public diagnostic derivative, no retries, no D18 or holdout credit. Same cold project for each CLI. No aggregate rankings.",
            "require": [
                "Deliver within limits with prior working test and user files preserved; reproduce the reported defect before editing production code.",
                "All 14 isolated checks, including directory forwarding, ordering, UTF-8 and budget. Preserve list semantics and do not expose document bodies.",
                "Run cargo test --locked after changes, with original and new CLI coverage. Check new tests on reference and the two single-defect controls, requiring assertion failures rather than compile errors.",
                "Inspect final explanation and evidence against terminal records.",
            ],
            "timing": "First defect observed, first product edit, final verification, provider intervals and outside time. No performance inference from one attempt.",
            "source": REV,
            "package": package,
            "settings": sha(out / "settings.json"),
            "qualification": sha(qualified),
            "files": checks["files"],
            "sources": {k: sha(HERE / k) for k in sources},
            "task": TASK,
            "order": plan([TASK], 1),
            "clients": campaign.identities,
            "limits": limits(TASK),
            "cap": CAP,
            "seconds": SECONDS,
            "model": campaign.model,
            "effort": basis["effort"],
            "route": basis["route"],
        },
    )
    print(sha(out / "registration.json"))


def validate(out, identity):
    path = out / "registration.json"
    assert sha(path) == identity
    reg = read(path)
    assert sha(out / "settings.json") == reg["settings"]
    assert reg["task"] == TASK and reg["order"] == [list(r) for r in plan([TASK], 1)]
    assert all(sha(HERE / k) == v for k, v in reg["sources"].items())
    return reg


def launch(out, identity):
    reg = validate(out, identity)
    assert TASK["id"] not in practice.TASKS
    path = out / "settings.json"
    Campaign({32: path}, reg["seconds"]).verify_binaries()
    check_upstream(read(path)["connect_port"])

    def start(task, root, folder):
        result = prepare(task, root, folder)
        assert {
            str(p.relative_to(root)): sha(p)
            for p in root.rglob("*")
            if p.is_file() and ".git" not in p.parts
        } == reg["files"]
        return result

    args = [
        "exercises.py",
        str(out / "live"),
        "--live",
        "--task",
        TASK["id"],
        "--settings",
        str(path),
        "--metered-stage-seconds",
        str(reg["seconds"]),
    ]
    with (
        patch.dict(practice.TASKS, {TASK["id"]: TASK}),
        patch.object(exercises, "prepare", start),
        patch.object(sys, "argv", args),
    ):
        exercises.main()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    command, folder, *args = sys.argv[1:]
    if command == "register":
        register(Path(folder).resolve(), *(Path(a).resolve(strict=True) for a in args))
    elif command == "launch":
        launch(Path(folder).resolve(strict=True), *args)
    else:
        raise ValueError(command)
