"""Alternate bytecode policies on identical, fresh copies of the submitted D05 suite."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PY = "/opt/homebrew/bin/python3"
POLICIES = ("stock", "no_write", "isolated", "isolated_writes")


def measure(root, policy):
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp) / "trial"
        shutil.copytree(root, work)
        env = dict(os.environ)
        if policy in ("no_write", "isolated"):
            env["PYTHONDONTWRITEBYTECODE"] = "1"
        if policy.startswith("isolated"):
            env["PYTHONPYCACHEPREFIX"] = str(Path(tmp) / "cache")
        start = time.monotonic_ns()
        run = subprocess.run(
            [PY, "-m", "unittest", "-v"],
            env=env,
            cwd=work,
            timeout=15,
            capture_output=True,
            check=True,
        )
        elapsed = round((time.monotonic_ns() - start) / 1e6)
        if b"Ran 3 tests in" not in run.stderr or not run.stderr.rstrip().endswith(
            b"OK"
        ):
            raise ValueError(run.stderr[-500:])
        return [
            policy,
            elapsed,
            len(list(work.rglob("*.pyc"))),
            len(list((Path(tmp) / "cache").rglob("*.pyc"))),
        ]


if __name__ == "__main__":
    name, directory = sys.argv[1:]
    if name != "D05":
        raise ValueError(name)
    for i in range(len(POLICIES)):
        for arm in POLICIES[i:] + POLICIES[:i]:
            print(json.dumps(measure(Path(directory), arm)), flush=True)
    print(f"{name} behavioral probe passed")
