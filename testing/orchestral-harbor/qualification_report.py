"""Recheck local Oracle receipts against a pinned suite and ARM64 build metadata."""

import argparse
import hashlib
import itertools
import json
import subprocess
import tomllib
from datetime import datetime
from pathlib import Path

from qualify_terminal import oracle_exit, tree_hash


def receipt(path, task):
    data = json.loads(path.read_text())
    if (
        data["task_name"] != task
        or data.get("exception_info")
        or data["agent_info"]["name"] != "oracle"
        or data["verifier_result"]["rewards"] != {"reward": 1.0}
    ):
        raise ValueError(f"unqualified {task}")
    return {
        "oracle_exit": oracle_exit(path),
        "start": data["started_at"],
        "end": data["finished_at"],
        "reward": data["verifier_result"]["rewards"]["reward"],
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }


def consecutive(paths, task):
    trials = sorted((receipt(p, task) for p in paths), key=lambda r: r["start"])
    if len(trials) != 3 or len({r["sha256"] for r in trials}) != 3:
        raise ValueError(f"{task} needs three distinct trials")
    times = [
        datetime.fromisoformat(r[field]) for r in trials for field in ["start", "end"]
    ]
    if any(a >= b for a, b in itertools.pairwise(times)):
        raise ValueError(f"overlapping trial times for {task}")
    return trials


def check(source, definition, task, build, paths, *, policy=None, service=None):
    name = definition["name"]
    original = source / name
    if tree_hash(original) != definition["tree_sha256"]:
        raise ValueError("changed original")
    for item in ["tests", "solution"]:
        if tree_hash(task / item) != tree_hash(original / item):
            raise ValueError("changed oracle or verifier")
    if (task / "instruction.md").read_bytes() != (
        original / "instruction.md"
    ).read_bytes():
        raise ValueError("changed task")
    config = tomllib.loads((task / "task.toml").read_text())
    expected = tomllib.loads((original / "task.toml").read_text())
    image = config["environment"]["docker_image"]
    expected["environment"]["docker_image"] = image
    if policy:
        expected["agent"].update(policy)
    for phase, fields in (service or {}).items():
        expected[phase].update(fields)
    if config != expected:
        raise ValueError("changed task parameters")
    (info,) = json.loads(subprocess.check_output(["docker", "image", "inspect", image]))
    if info["Architecture"] != "arm64":
        raise ValueError("unexpected architecture")
    expected_build = {
        "original": definition["tree_sha256"],
        "built": tree_hash(task),
        "image": image,
        "id": info["Id"],
    }
    if build is None:
        build = dict(**expected_build, base=None, pip_pin=None)
    if any(build[key] != value for key, value in expected_build.items()):
        raise ValueError(f"build drift for {name}")
    trials = consecutive(paths, name)
    return {
        "task": name,
        "environment": build,
        "variant": bool(build.get("pip_pin") or build.get("apt_pins")),
        "clean_execution": all(t["oracle_exit"] == 0 for t in trials),
        "verifier_sha256": tree_hash(task / "tests"),
        "trials": trials,
    }


def report(root, folders):
    suite = Path(__file__).with_name("terminal-tasks.json")
    source = root / "orchestral-terminal"
    rows = []
    for definition in json.loads(suite.read_text())[0]["tasks"]:
        name = definition["name"]
        for folder in reversed(folders):
            path = root / folder
            if not (path / "qualification.json").exists():
                continue
            qualification = json.loads((path / "qualification.json").read_text())
            if not qualification.get(name, {}).get("qualified"):
                continue
            task = path / "tasks" / name
            paths = list((path / "jobs").glob(f"{name}-*/*/result.json"))
            build = json.loads((path / f"{name}.image.json").read_text())
            recorded = {r["result"] for r in qualification[name]["trials"]}
            if recorded != {hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}:
                raise ValueError("changed trial receipts")
            break
        else:
            # A preflight preceded the automated builder. Its base digest
            # was not recorded. Pin the actual image ID before comparison.
            task = root / "native" / name
            if not task.is_dir():
                raise ValueError(f"{name} has no qualified build")
            paths = [
                p
                for job in ("oracle-arm1", "oracle-arm-repeat")
                for p in (root / "jobs" / job).glob("*/result.json")
            ]
            build = None
        rows.append(check(source, definition, task, build, paths))
    return {
        "scope": "Harbor 0.22.0 Oracle, local ARM64 builds only, no candidate runs",
        "suite_sha256": hashlib.sha256(suite.read_bytes()).hexdigest(),
        "tasks": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument(
        "folders", nargs="+", help="qualification runs in chronological order"
    )
    args = parser.parse_args()
    print(json.dumps(report(args.root, args.folders), indent=2))
