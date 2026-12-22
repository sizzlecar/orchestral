"""Reconstruct the reserved same-stratum tasks from the locked Terminal-Bench registry."""

import argparse
import hashlib
import json
import subprocess
import tomllib
from pathlib import Path

from qualify_terminal import tree_hash

HERE = Path(__file__).resolve().parent
REPLACE = {
    "build-cython-ext": "unconstrained dependency failed the original verifier",
    "git-multibranch": "the unmodified reference script exits 127",
}


def stratum(path):
    data = tomllib.loads(path.read_text())
    env = data["environment"]
    return {
        "category": data["metadata"]["category"],
        "difficulty": data["metadata"]["difficulty"],
        "agent_seconds": data["agent"]["timeout_sec"],
        "verifier_seconds": data["verifier"]["timeout_sec"],
        "build_seconds": env["build_timeout_sec"],
        "cpus": env["cpus"],
        "memory": env["memory"],
        "storage": env["storage"],
        "gpus": env.get("gpus", 0),
    }


def candidates(root, registry):
    original = json.loads((HERE / "terminal-tasks.json").read_text())[0]["tasks"]
    known = {t["name"] for t in original}
    (source,) = [
        entry
        for entry in json.loads(registry.read_text())
        if entry["name"] == "terminal-bench" and entry["version"] == "2.0"
    ]
    all_tasks = source["tasks"]
    ids = [t["name"] for t in all_tasks]
    revision = subprocess.check_output(
        ["git", "-C", root, "rev-parse", "HEAD"], text=True
    ).strip()
    if (
        len(ids) != 89
        or len(set(ids)) != 89
        or not known.issubset(ids)
        or any(
            item["git_commit_id"] != revision
            or item["git_url"] != original[0]["git_url"]
            or item["name"] != item["path"]
            or Path(item["path"]).name != item["path"]
            for item in original + all_tasks
        )
    ):
        raise ValueError("inconsistent source pool")
    subprocess.run(["git", "-C", root, "diff", "--quiet", "HEAD", "--"], check=True)
    layers = {name: stratum(root / name / "task.toml") for name in ids}
    reserves = []
    for replaced, reason in REPLACE.items():
        for task in all_tasks:
            name = task["name"]
            if name in known or layers[name] != layers[replaced]:
                continue
            for required in ["tests", "solution", "environment", "instruction.md"]:
                if not (root / name / required).exists():
                    raise ValueError(f"complete the checkout for {name}")
            reserves.append(
                {
                    **task,
                    "replaces": replaced,
                    "reason": reason,
                    "stratum": layers[name],
                    "tree_sha256": tree_hash(root / name),
                }
            )
    return [
        {
            "name": "orchestral-terminal-reserve",
            "version": "2.0",
            "selection": "Exact stratum, original registry order, first eligible only",
            "pool_sha256": hashlib.sha256(
                json.dumps(all_tasks, sort_keys=True).encode()
            ).hexdigest(),
            "tasks": reserves,
        }
    ]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("registry", type=Path)
    args = parser.parse_args()
    print(json.dumps(candidates(args.root, args.registry), indent=2))
