"""Reproduce the captured incomplete repair on macOS without model credentials."""

import io
import subprocess
import tarfile
import tempfile
from pathlib import Path

from a_campaign import CATALOG
from caller_format import replace_once
from catalog_callers import sandbox
from exercise_receipts import read
from exercises import HERE, snapshot
from meter import digest

REPORT = HERE.parent / "reports/2026-12-26-format-timeout.json"
PATCH = "f02eea74c83830bf6361befc30de1a4dccb67d95ad451d722258a803c2410f2e"


def replay():
    proof = read(REPORT)
    suite = read(CATALOG)
    base = suite["base_commit"]
    if (
        base != proof["base"]
        or digest(proof["patch_text"]) != proof["patch"]
        or proof["patch"] != PATCH
    ):
        raise ValueError("unexpected source or incomplete patch")
    (task,) = [t for t in suite["tasks"] if t["id"] == "instructions-path-validation"]
    (change,) = task["mutations"]
    (group,) = task["checks"]
    (target,) = group["fail_to_pass"]
    (guard,) = group["pass_to_pass"]
    cmd = [
        "cargo",
        "test",
        "--locked",
        "--offline",
        "-p",
        group["package"],
        "--test",
        "discovery",
    ]
    if cmd != proof["command"] or target != proof["failed"] or guard != proof["passed"]:
        raise ValueError("unexpected exercise")
    archive = subprocess.check_output(["git", "archive", base], cwd=HERE.parents[2])
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp).resolve() / "source"
        root.mkdir()
        with tarfile.open(fileobj=io.BytesIO(archive)) as tf:
            tf.extractall(root, filter="data")
        path = root / change["path"]
        path.write_text(
            replace_once(path.read_text(), change["before"], change["after"])
        )
        before = snapshot(root)[0]
        subprocess.run(
            ["git", "apply", "--include=" + change["path"], "-"],
            cwd=root,
            input=proof["patch_text"].encode(),
            check=True,
        )
        current = snapshot(root)[0]
        if current.keys() != before.keys() or [
            k for k in current if current[k] != before[k]
        ] != [change["path"]]:
            raise ValueError("unexpected patch scope")
        rc, out, _ = sandbox(root).run(*cmd, timeout=180)
        if (
            snapshot(root)[0] != current
            or rc != 101
            or rc != proof["exit"]
            or f"test {target} ... FAILED" not in out
            or f"test {guard} ... ok" not in out
            or "test result: FAILED. 4 passed; 1 failed" not in out
            or "C:private" not in out
        ):
            raise ValueError("the original failure was not reproduced")
        print("Reproduced the submitted prefix failure. Four other checks passed.")


if __name__ == "__main__":
    replay()
