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


OEWN_URL = "https://huggingface.co/datasets/pimpalgaonkar/terminalbench-sqlite-db/resolve/84e42d43436afd2c21b4d3f94c05383fd3a6f78e/oewn.sqlite"
OEWN_SHA256 = "89eab7555b6b86a74b8e0ee5a7db7beec0b2575a45cd2b22fe132eae79f5ad5a"


def build(source, output, task, pin=None, cached_oewn=None, apt_pins=()):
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
    if cached_oewn:
        # Offline transport only. The digest comes from the LFS pointer at
        # the revision in the upstream Dockerfile, not the downloaded copy.
        fetch = f'RUN curl -L -o /app/oewn.sqlite "{OEWN_URL}"'
        if pinned.splitlines().count(fetch) != 1:
            raise ValueError("unexpected database source")
        with (env / "oewn.sqlite").open("xb") as dest:
            dest.write(cached_oewn.read_bytes())
        if (
            hashlib.sha256((env / "oewn.sqlite").read_bytes()).hexdigest()
            != OEWN_SHA256
        ):
            raise ValueError("cached database differs from the pinned LFS object")
        pinned = pinned.replace(fetch, "COPY oewn.sqlite /app/oewn.sqlite")
    if pin:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*==[0-9]+(?:\.[0-9]+)*", pin):
            raise ValueError("expected a single numeric package version")
        # Resolve an unpinned dependency at install time for every client,
        # including the oracle. Never edit the solver, tests or task budgets.
        pinned += (
            f"\nRUN echo '{pin}' > /opt/evaluation-constraints.txt\n"
            "ENV PIP_CONSTRAINT=/opt/evaluation-constraints.txt\n"
        )
    if apt_pins:
        if not all(
            re.fullmatch(r"[a-z0-9][a-z0-9.+-]+=[0-9][a-zA-Z0-9.:~+-]*", item)
            for item in apt_pins
        ) or len({item.split("=")[0] for item in apt_pins}) != len(apt_pins):
            raise ValueError("expected unique versioned Debian packages")
        pinned += (
            "\nRUN apt-get update && DEBIAN_FRONTEND=noninteractive "
            "apt-get install -y --no-install-recommends "
            + " ".join(apt_pins)
            + " && rm -rf /var/lib/apt/lists/*\n"
        )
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
        "cached_oewn_sha256": OEWN_SHA256 if cached_oewn else None,
        "pip_pin": pin,
        "apt_pins": list(apt_pins),
        "image": tag,
        "id": metadata["Id"],
        "base": BASES[base],
        "original": task["tree_sha256"],
        "built": tree_hash(target),
    }
    (output / f"{name}.image.json").write_text(json.dumps(result, indent=2))
    return target


def oracle_exit(result):
    # Harbor 0.22 only creates exit-code.txt for non-zero script exits.
    agent = result.parent / "agent"
    if not (agent / "oracle.txt").is_file():
        raise ValueError("missing Oracle execution log")
    code = agent / "exit-code.txt"
    return int(code.read_text()) if code.is_file() else 0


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
    code = oracle_exit(result)
    return {
        "job": job,
        "pass": ok and code == 0,
        "oracle_exit": code,
        "reward": (data.get("verifier_result") or {}).get("rewards"),
        "result": hashlib.sha256(result.read_bytes()).hexdigest(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--harbor", default="harbor")
    parser.add_argument("--task", action="append")
    parser.add_argument("--reserve", action="store_true")
    parser.add_argument(
        "--pip-pin",
        help="one explicit dependency pin for a separate environment variant",
    )
    parser.add_argument("--cached-oewn", type=Path)
    parser.add_argument("--apt-pin", action="append", default=[])
    parser.add_argument("--build-only", action="store_true")
    args = parser.parse_args()
    registry = "terminal-reserve.json" if args.reserve else "terminal-tasks.json"
    tasks = json.loads(Path(__file__).with_name(registry).read_text())[0]["tasks"]
    if args.reserve and not args.task:
        parser.error("explicitly select the next eligible reserve")
    if args.task and set(args.task) - {t["name"] for t in tasks}:
        parser.error("unknown task")
    if args.reserve:
        slots = {t["replaces"] for t in tasks if t["name"] in args.task}
        if len(slots) != len(args.task):
            parser.error("select at most one reserve per original slot")
    if args.cached_oewn and args.task != ["query-optimize"]:
        parser.error("--cached-oewn requires --task query-optimize")
    if (args.pip_pin or args.apt_pin) and len(args.task or []) != 1:
        parser.error("a pinned environment must select exactly one task")
    output = args.output.resolve()
    output.mkdir()
    results = {}
    for task in tasks:
        name = task["name"]
        if args.task and name not in args.task:
            continue
        entry = results[name] = {"trials": [], "qualified": False}
        try:
            target = build(
                args.source, output, task, args.pip_pin, args.cached_oewn, args.apt_pin
            )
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
