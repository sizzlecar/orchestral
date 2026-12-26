"""Follow-up on the public A pair. Reuse the exact registered native client setup."""

import argparse
import os
import subprocess
from pathlib import Path

from exercise_receipts import read
from exercises import HERE, save, sha
from meter import check_upstream
from native import provider_key
from release_resume import REG
from verification_sensitivity import CATALOG, CROSS, EMPTY

PATCH = HERE.parent / "development/verification-inputs.patch"


def launch(source, runner, binary, live):
    work = Path.cwd().resolve()
    reference = read(source / "plan.json")
    identified = reference["configs"]["orch"]
    settings = source / "orch.settings.json"
    config = source / "orch.json"
    opts = read(settings)
    definition = read(config)
    if (
        sha(source / "plan.json") != REG
        or sha(settings) != identified["settings"]
        or sha(config) != identified["config"]
        or sha(runner) != reference["runner"]
        or sha(CATALOG) != reference["catalog"]
        or any(sha(HERE / n) != h for n, h in reference["sources"].items())
        or definition["argv"][4] != str(settings)
        or any((p / ".git").exists() for p in (work, *work.parents))
    ):
        raise ValueError("unverified comparison environment")
    client = {
        "version": subprocess.check_output([binary, "--version"], text=True).strip(),
        "sha256": sha(binary),
    }
    if (
        client["version"] != identified["client"]["version"]
        or client == identified["client"]
    ):
        raise ValueError("expected a distinct experiment on the release")
    opts["identities"]["orch"] = client
    opts["tools"]["orch"] = str(binary)
    opts["cap"] = 0.09
    definition["argv"][4] = str(work / settings.name)
    for path, data in ((settings, opts), (config, definition)):
        dest = work / path.name
        if not live:
            if dest.exists():
                raise FileExistsError(dest)
            save(dest, data)
        if read(dest) != data:
            raise ValueError("changed settings")
    plan = {
        **reference,
        "scope": "One follow-up per A task on the isolated patch. No new peer or stage credits. Require independent checks, preserved user changes, actual relevant tests, accurate gaps and no extra CLI builds. Compare to both previous timings when available.",
        "tasks": [EMPTY, CROSS],
        "configs": {
            "orch": {
                "config": sha(work / config.name),
                "settings": sha(work / settings.name),
                "steps": identified["steps"],
                "client": client,
            }
        },
        "order": ["orch"],
        "wall": 900,
        "requests": 36,
        "budget_usd": opts["cap"],
        "driver": sha(Path(__file__)),
        "release_plan": REG,
        "patch": sha(PATCH),
    }
    path = work / "plan.json"
    if not live:
        if path.exists():
            raise FileExistsError(path)
        save(path, plan)
        print(sha(path))
        return
    if (
        sha(path) != live
        or read(path) != plan
        or Path("jobs").exists()
        or Path("ledger.jsonl").exists()
        or not provider_key()
    ):
        raise ValueError("not a fresh registration")
    check_upstream(opts.get("connect_port"))
    args = [
        runner,
        "run",
        "--repo",
        HERE.parents[2],
        "--output",
        work / "jobs",
        "--timeout-secs",
        str(plan["limits"][0]),
        "--warm-dependencies",
        "--repetitions",
        "1",
        "--metered-stage-seconds",
        str(plan["wall"]),
        "--agent-config",
        work / config.name,
    ]
    for task in plan["tasks"]:
        args += ["--task", task]
    run = subprocess.run(args, check=False)
    save(work / "exit.json", {"runner_exit": run.returncode})
    raise SystemExit(run.returncode)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("source", "runner", "binary"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--live")
    options = parser.parse_args()
    os.umask(0o077)
    launch(
        options.source.resolve(),
        options.runner.resolve(),
        options.binary.resolve(),
        options.live,
    )
