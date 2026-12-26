"""An isolated follow-up to release_blind, selecting the next two-turn task by digest."""

import hashlib
import os
import subprocess
import sys
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, HOLDOUT, holdout, limits, plan, practice, save, sha
from holdout_batch import GRADER
from meter import check_upstream
from native import provider_key
from release_blind import REFERENCE, REPORTS, sample

PACKAGE = REPORTS / "2026-12-26-verification-followup.json"
COST = 0.25
SECONDS = 3950


def registration(folder, settings):
    cases = holdout(folder)
    pool = sorted(
        (k for k, t in cases.items() if len(t["turns"]) == 2),
        key=lambda k: hashlib.sha256(f"{HOLDOUT}:{k}".encode()).digest(),
    )
    assert len(pool) == 8 and pool[0] == sample(cases)[1]
    task = cases[pool[1]]
    archive = read(PACKAGE)["archive"]
    ref = read(REFERENCE)["plan"]
    roster = {key: ref["configs"][key]["client"] for key in ref["order"]}
    roster["orch"]["sha256"] = archive["executable_sha256"]
    assert settings["identities"] == roster and settings["model"] == ref["model"]
    assert settings["limits"] == [32, 4096] and settings["cap"] == COST
    for key, value in roster.items():
        assert sha(Path(settings["tools"][key])) == value["sha256"]
    assert sha(HERE / "holdout_checks.py") == GRADER
    assert all(sha(HERE / k) == v for k, v in ref["sources"].items())
    return {
        "scope": "Select the second lowest SHA256(lock digest + colon + ID) of the eight sealed two-turn tasks. One fresh attempt per client. Original grader, isolation and two native turns. No replacements, human credit or stage score.",
        "comparison": "Require unmodified inspection, both deliveries, prompt continuity, scope and independent behavior before comparing second-turn times. Report all charges and missing results.",
        "holdout": HOLDOUT,
        "revision": archive["revision"],
        "clients": roster,
        "package": sha(PACKAGE),
        "reference": sha(REFERENCE),
        "model": ref["model"],
        "effort": "medium",
        "order": [list(t) for t in plan([task], 1)],
        "limits": {pool[1]: list(limits(task))},
        "seconds": SECONDS,
        "cap": COST,
        "python": sha(Path(sys.executable)),
        "native": ref["sources"],
        "config": sha(practice.REPO / "configs/orchestral.cli.yaml"),
        "files": {
            k: sha(HERE / k)
            for k in (
                "blind_feature.py",
                "release_blind.py",
                "release_blind_review.py",
                "exercise_receipts.py",
                "exercise_stage.py",
                "exercises.py",
                "holdout_batch.py",
                "holdout_checks.py",
                "score.py",
                "b_verification.py",
            )
        },
    }


def main(folder, settings, binary, work, identity=None):
    os.umask(0o077)
    opts = read(settings)
    opts["tools"]["orch"] = str(binary)
    opts["identities"]["orch"]["sha256"] = sha(binary)
    opts.update(cap=COST, limits=[32, 4096])
    reg = registration(folder, opts)
    params = work / "settings.json"
    path = work / "registration.json"
    if not identity:
        work.mkdir()
        save(params, opts)
        reg["settings"] = sha(params)
        save(path, reg)
        print(sha(path))
        return
    assert set(work.iterdir()) == {path, params}
    reg["settings"] = sha(params)
    assert identity == sha(path) and read(path) == reg and read(params) == opts
    assert provider_key()
    check_upstream(opts.get("connect_port"))
    (name,) = reg["limits"]
    with (work / "private.log").open("xb") as log:
        r = subprocess.run(
            [
                sys.executable,
                "-B",
                HERE / "exercises.py",
                work / "live",
                "--live",
                "--settings",
                params,
                "--holdout",
                folder,
                "--metered-stage-seconds",
                str(SECONDS),
                "--task",
                name,
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
            check=False,
        )
    save(work / "exit.json", {"exit": r.returncode})
    raise SystemExit(r.returncode)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    main(*(Path(v).resolve() for v in sys.argv[1:5]), *sys.argv[5:])
