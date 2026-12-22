"""Replay a sealed B-case delta against clean, evaluator-owned regression tests."""

import argparse
import hashlib
import importlib.util
import json
import os
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

from exercises import holdout, practice, save


def overlay(root, turn):
    changes = json.loads((turn / "delta.json").read_text())
    for key, entry in changes.items():
        path = Path(key)
        if (
            not path.parts
            or path.is_absolute()
            or ".." in path.parts
            or path.as_posix() != key
            or entry is None
            or set(entry) != {"mode", "sha256"}
        ):
            raise ValueError("expected an ordinary file change")
        dest = root / key
        source = turn / "files" / key
        if dest.resolve() != dest or source.resolve() != source or not source.is_file():
            raise ValueError("unexpected link in candidate overlay")
        data = source.read_bytes()
        if hashlib.sha256(data).hexdigest() != entry["sha256"]:
            raise ValueError("mismatched evidence digest")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
        dest.chmod(entry["mode"] & 0o777)
    return sorted(changes)


def outcomes(report):
    cases = {}
    for case in ET.parse(report).iter("testcase"):
        key = case.get("classname", "") + "::" + case.get("name", "")
        if key in cases:
            raise ValueError("ambiguous test identity")
        cases[key] = "pass" if not len(case) else case[0].tag
    return cases


def check_repair(folder, task, repo, root):
    # Trusted tests and launch options are identical to the qualification run.
    for name in task["tests"]:
        target = root / name
        if target.resolve() != target:
            raise ValueError("linked test path")
        target.write_bytes(
            practice.git(repo, "show", task["check_revision"] + ":" + name)
        )
    with tempfile.TemporaryDirectory() as work:
        tmp = Path(work).resolve()
        xml = tmp / "checks.xml"
        profile = f"""(version 1)
(allow default)
(deny network*)
(deny file-read-data (subpath {json.dumps(str(Path.home()))}))
(allow file-read-data (subpath {json.dumps(str(folder / ".venv"))}) (subpath {json.dumps(str(root))}))
(deny file-write*)
(allow file-write* (subpath {json.dumps(str(root))}) (subpath {json.dumps(str(tmp))}) (literal "/dev/null") (subpath "/dev/fd"))
"""
        env = {
            "HOME": str(root),
            "TMPDIR": str(tmp),
            "PYTHONPATH": str(root / "src") + ":" + str(root),
            "LANG": "en_US.UTF-8",
            "LC_ALL": "en_US.UTF-8",
            "PATH": "/usr/bin:/bin",
            "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
            "PYTHONHASHSEED": "28",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        args = [
            "/usr/bin/sandbox-exec",
            "-p",
            profile,
            folder / ".venv/bin/python",
            "-B",
            "-m",
            "pytest",
            "-c",
            "/dev/null",
            "--rootdir",
            root,
            "--junitxml",
            xml,
            "--disable-warnings",
            "--tb=short",
            "-q",
            *task["tests"],
        ]
        result = subprocess.run(
            args,
            cwd=root,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=50,
            check=False,
        )
        measured = outcomes(xml) if xml.is_file() and not xml.is_symlink() else {}
    missing = {
        group: sum(measured.get(t) != "pass" for t in task[group])
        for group in ("F2P", "P2P")
    }
    return {
        "exit": result.returncode,
        "checked": len(measured),
        "failed_or_missing": missing,
        "behavior": result.returncode == 0
        and all(task[g] for g in missing)
        and not any(missing.values()),
        "transcript": hashlib.sha256(result.stdout).hexdigest(),
    }


def check_feature(folder, task, root):
    # Import the pinned private grader outside the candidate. It launches the
    # candidate inside a separate sandbox without network or writable host paths.
    spec = importlib.util.spec_from_file_location(
        "sealed_probe", folder / "feature_ref.py"
    )
    grader = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(grader)
    code, log = grader.grade(root, task["id"])
    passed = code == 0 and {"controls-ok", "feature-ok"}.issubset(log.splitlines())
    return {
        "exit": code,
        "behavior": passed,
        "transcript": hashlib.sha256(log.encode()).hexdigest(),
    }


def grade(folder, task, turn):
    repo = folder / task["source"].split("/")[-1]
    archive = practice.git(repo, "archive", "--format=tar", task["revision"])
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        subprocess.run(["tar", "-xf", "-"], input=archive, cwd=root, check=True)
        files = overlay(root, turn)
        if task["mode"] == "repair":
            if any(
                not f.startswith(("src/", "more_itertools/")) or not f.endswith(".py")
                for f in files
            ):
                return {"behavior": False, "violation": "changed outside library"}
            return check_repair(folder, task, repo, root)
        return check_feature(folder, task, root)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("attempt", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    root = args.attempt.resolve()
    folder = args.folder.resolve()
    result = json.loads((root / "result.json").read_text())
    task = holdout(folder)[result["task"]]
    turn = root / f"turn-{len(result['turns'])}"
    evidence = grade(folder, task, turn)
    # A passing behavior probe alone never certifies delivery or user constraints.
    save(root / "behavior.json", evidence)
    print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    main()
