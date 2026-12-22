"""Build pinned ARM64 variants and run unmodified Harbor oracles in isolated jobs."""

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import tomllib
from pathlib import Path

BASES = {
    "python:3.13-slim-bookworm": "mirror.gcr.io/library/python@sha256:251373b7c475f5f42f495b820558fab766b6fda7965d759d25db2f27ebbcc617",
    "python:3.11-slim": "mirror.gcr.io/library/python@sha256:9c504e2d8eba50b78e60b845f7d93fd7dc10017060e6a462ee09c020cf506876",
    "ubuntu:24.04": "mirror.gcr.io/library/ubuntu@sha256:90aa95dc2dc1c90f4757324b71c82f19bcafc69e46b22ac44fa3aeef7541a563",
}


def tree_hash(task):
    records = []
    for p in sorted(task.rglob("*")):
        if p.is_symlink():
            raise ValueError("unexpected link in task")
        if p.is_file():
            records.append(
                [
                    p.relative_to(task).as_posix(),
                    hashlib.sha256(p.read_bytes()).hexdigest(),
                ]
            )
    return hashlib.sha256(json.dumps(records).encode()).hexdigest()


def build(source, output, task):
    name = task["name"]
    original = source / name
    target = output / "tasks" / name
    if tree_hash(original) != task["tree_sha256"]:
        raise ValueError(f"{name}: unexpected task contents")
    shutil.copytree(original, target)
    env = target / "environment"
    text = (env / "Dockerfile").read_text()
    (base,) = re.findall(r"^FROM (\S+)$", text, flags=re.MULTILINE)
    pinned = text.replace("FROM " + base, "FROM " + BASES[base], 1)
    config = target / "task.toml"
    old = tomllib.loads(config.read_text())
    tag = f"orcheval-local/{name}:arm64-{hashlib.sha256(pinned.encode()).hexdigest()[:12]}"
    with (output / f"{name}.build.log").open("wb") as log:
        subprocess.run(
            [
                "docker",
                "build",
                "--platform",
                "linux/arm64",
                "-t",
                tag,
                "-f",
                "-",
                str(env),
            ],
            input=pinned.encode(),
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=old["environment"]["build_timeout_sec"],
        )
    (metadata,) = json.loads(
        subprocess.check_output(["docker", "image", "inspect", tag])
    )
    if metadata["Architecture"] != "arm64":
        raise ValueError("wrong platform")
    new = config.read_text().replace(old["environment"]["docker_image"], tag)
    old["environment"]["docker_image"] = tag
    if tomllib.loads(new) != old:
        raise ValueError("unexpected resource or timeout change")
    config.write_text(new)
    result = {
        "image": tag,
        "id": metadata["Id"],
        "base": BASES[base],
        "original": task["tree_sha256"],
        "built": tree_hash(target),
    }
    (output / f"{name}.image.json").write_text(json.dumps(result, indent=2))
    return target


def oracle(harbor, output, path, job):
    with (output / f"{job}.log").open("wb") as log:
        subprocess.run(
            [
                harbor,
                "run",
                "-p",
                path,
                "-a",
                "oracle",
                "-n",
                "1",
                "-k",
                "1",
                "--max-retries",
                "0",
                "--jobs-dir",
                output / "jobs",
                "--job-name",
                job,
            ],
            check=True,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    (result,) = (output / "jobs" / job).glob("*/result.json")
    data = json.loads(result.read_text())
    ok = not data.get("exception_info") and (data.get("verifier_result") or {}).get(
        "rewards"
    ) == {"reward": 1.0}
    return {
        "job": job,
        "pass": ok,
        "result": hashlib.sha256(result.read_bytes()).hexdigest(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--harbor", default="harbor")
    parser.add_argument("--task", action="append")
    parser.add_argument("--build-only", action="store_true")
    args = parser.parse_args()
    tasks = json.loads(Path(__file__).with_name("terminal-tasks.json").read_text())[0][
        "tasks"
    ]
    if args.task and set(args.task) - {t["name"] for t in tasks}:
        parser.error("unknown task")
    output = args.output.resolve()
    output.mkdir()
    results = {}
    for task in tasks:
        name = task["name"]
        if args.task and name not in args.task:
            continue
        entry = results[name] = {"trials": [], "qualified": False}
        try:
            target = build(args.source, output, task)
            entry["built"] = True
            if not args.build_only:
                for i in range(1, 4):
                    trial = oracle(args.harbor, output, target, f"{name}-{i}")
                    entry["trials"].append(trial)
                    if not trial["pass"]:
                        break
                else:
                    entry["qualified"] = True
        except (ValueError, KeyError, OSError, subprocess.SubprocessError) as exc:
            entry["error"] = str(exc)
        print(name, entry, flush=True)
        (output / "qualification.json").write_text(json.dumps(results, indent=2))
    if not all(
        m.get("built" if args.build_only else "qualified") for m in results.values()
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
