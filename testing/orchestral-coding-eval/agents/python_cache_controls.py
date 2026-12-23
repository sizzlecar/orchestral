"""Offline controls for generated Python artifacts in disposable candidate trees."""

import argparse
import json
import os
import subprocess
import tempfile
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from unittest.mock import patch

import exercises
import holdout_checks
from exercises import holdout, prepare_python, save, sha, snapshot
from holdout_batch import GRADER


def isolate(root):
    """Prevent automatic bytecode writes and keep pytest's cache in build output."""
    env = root / "target/runner-python"
    (site,) = (env / "lib").glob("python*/site-packages")
    # Native clients construct clean environments. Configure only the disposable
    # Python installation, including python -I and both pytest command aliases.
    with (site / "exercise_cache.pth").open("x") as out:
        out.write(
            "import sys, os, shlex; sys.dont_write_bytecode = True; "
            "os.environ['PYTHONDONTWRITEBYTECODE'] = '1'; "
            "os.environ['PYTEST_ADDOPTS'] = os.environ.get('PYTEST_ADDOPTS', '')"
            " + ' -o ' + shlex.quote('cache_dir=' + os.path.join(sys.prefix,"
            " 'pytest-cache'))\n"
        )


def root_files(root):
    return snapshot(root)[0]


def synthetic(folder, task, command, isolated):
    """A trivial passing project must not incur an out-of-scope write."""
    with tempfile.TemporaryDirectory(prefix="cache proof ") as tmp:
        base = Path(tmp).resolve()
        root, turn = base / "example", base / "turn"
        (root / "src").mkdir(parents=True)
        (root / "src/example.py").write_text("VALUE = 23\n")
        (root / "test_example.py").write_text(
            "import example\ndef test_value():\n    assert example.VALUE == 23\n"
        )
        prepare_python(folder, root)
        if isolated:
            isolate(root)
        before = root_files(root)
        binary = root / "target/runner-python/bin" / command[0]
        trial = subprocess.run(
            [binary, *command[1:], "-q"],
            cwd=root,
            check=False,
            env={"PATH": "/usr/bin:/bin", "HOME": str(root), "LANG": "en_US.UTF-8"},
            capture_output=True,
            timeout=30,
        )
        if trial.returncode or b"1 passed" not in trial.stdout:
            raise ValueError("independent example failed")
        after = root_files(root)
        delta = {k: v for k, v in after.items() if before.get(k) != v}
        if any(after.get(k) != v for k, v in before.items()):
            raise ValueError("control changed a source file")
        if isolated:
            if delta or not (root / "target/runner-python/pytest-cache").is_dir():
                raise ValueError("candidate caches escaped the build directory")
        else:
            if not any(k.endswith(".pyc") for k in delta) or not any(
                k.startswith(".pytest_cache/") for k in delta
            ):
                raise ValueError("unreproduced cache writes")
            for name in delta:
                dest = turn / "files" / name
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes((root / name).read_bytes())
            save(turn / "delta.json", delta)
            if (
                holdout_checks.grade(folder, task, turn).get("violation")
                != "changed outside library"
            ):
                raise ValueError("automatic writes did not reproduce rejection")
        return len(delta)


def calibration(folder, task, reference):
    """Use identical hidden tests for the broken and fixed source revisions."""
    repo = folder / task["source"].split("/")[-1]
    revision = task["check_revision" if reference else "revision"]
    archive = exercises.practice.git(repo, "archive", "--format=tar", revision)
    measured = {}
    original = holdout_checks.outcomes

    def observe(xml):
        measured.update(original(xml))
        return measured

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        subprocess.run(["tar", "-xf", "-"], cwd=root, input=archive, check=True)
        with patch.object(holdout_checks, "outcomes", observe):
            result = holdout_checks.check_repair(folder, task, repo, root)
    if (
        result["behavior"] is not reference
        or result["exit"] != (0 if reference else 1)
        or not set(task["F2P"]) | set(task["P2P"]) <= measured.keys()
        or not task["F2P"]
        or not task["P2P"]
        or any(measured[k] != "pass" for k in task["P2P"])
        or any(measured[k] != ("pass" if reference else "failure") for k in task["F2P"])
    ):
        raise ValueError("unexpected reference or broken control result")
    optional = measured.keys() - set(task["F2P"]) - set(task["P2P"])
    extras = Counter(measured[k] for k in optional)
    if set(extras) - {"pass", "skipped"}:
        raise ValueError("other control failure")
    return {
        "F2P": len(task["F2P"]),
        "P2P": len(task["P2P"]),
        "other_pass": extras["pass"],
        "other_skip": extras["skipped"],
    }


def pair(spec):
    folder, task = spec
    broken = calibration(folder, task, False)
    fixed = calibration(folder, task, True)
    if broken != fixed:
        raise ValueError("different control coverage")
    return broken


def controls(folder):
    if sha(Path(holdout_checks.__file__)) != GRADER:
        raise ValueError("grader drift")
    tasks = [t for t in holdout(folder).values() if t["mode"] == "repair"]
    if len(tasks) != 8:
        raise ValueError("different panel")
    variants = [
        ["python", "-m", "pytest"],
        ["python3", "-m", "pytest"],
        ["python", "-I", "-m", "pytest"],
        ["pytest"],
        ["py.test"],
    ]
    previous, current = (
        [synthetic(folder, tasks[0], v, enabled) for v in variants]
        for enabled in (False, True)
    )
    counts = Counter()
    with ProcessPoolExecutor(max_workers=3) as pool:
        for result in pool.map(pair, [(folder, t) for t in tasks] * 3):
            counts.update(result)
    return {
        "holdout": exercises.HOLDOUT,
        "grader": GRADER,
        "controls": sha(Path(__file__)),
        "cases": len(tasks),
        "repeats": 3,
        "each_revision": dict(counts),
        "broken_all_F2P_failed": 24,
        "reference_all_passed": 24,
        "synthetic_commands": variants,
        "cache_only_rejections": len(previous),
        "extra_files_before": previous,
        "extra_files_after": current,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    print(json.dumps(controls(args.folder.resolve()), indent=2))
