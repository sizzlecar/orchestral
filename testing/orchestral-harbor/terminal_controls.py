"""Qualify a new verifier-only download source against the original eight tasks."""

import argparse
import copy
import hashlib
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from phase_network import archive_options
from phase_report import validate_lock
from qualify_terminal import oracle_exit, tree_hash
from terminal_schedule import HERE, fingerprint, sha256, sources, validate
from terminal_trials import write
from verifier_cache import ARCHIVES, wheel_manifest
from verifier_evidence import verifier_evidence

# Oracle-only transport, separate from the verifier cache and all client runs.
ORACLE_ENV = {"PIP_DEFAULT_TIMEOUT": "90"}
ORACLE_WHEELS = "0e0e530efda442e9e628ef592809107767ca1defadde13240b2f4276ed552583"
ORACLE_STAGING = "/tmp/harbor-oracle-wheels"


def oracle_env(task):
    policy = task["policy"]
    if policy["network_mode"] == "allowlist" and {
        "pypi.org",
        "files.pythonhosted.org",
    } <= set(policy.get("allowed_hosts", [])):
        return {
            **ORACLE_ENV,
            "PIP_NO_INDEX": "1",
            "PIP_FIND_LINKS": "file://" + ORACLE_STAGING,
        }
    return dict(ORACLE_ENV)


def verify_oracle_wheels(folder):
    entries = list(folder.iterdir())
    if folder.is_symlink() or any(
        f.is_symlink() or not f.is_file() or f.suffix != ".whl" for f in entries
    ):
        raise ValueError("invalid reference cache")
    hashes = {f.name: sha256(f) for f in entries}
    if (
        hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()
        != ORACLE_WHEELS
    ):
        raise ValueError("changed reference downloads")


def cached_oracle():
    """Only the dedicated Oracle subprocess installs this setup hook."""
    from harbor.agents.oracle import OracleAgent

    from phase_network import harbor

    if sys.argv[1:2] != ["run"] or sys.argv[4:6] != ["-a", "oracle"]:
        raise ValueError("expected Oracle launch")
    source = Path.cwd() / "oracle-wheels"
    verify_oracle_wheels(source)
    original = OracleAgent.setup

    async def stage(agent, environment):
        await original(agent, environment)
        await environment.upload_dir(source_dir=source, target_dir=ORACLE_STAGING)
        print("staged reference downloads " + ORACLE_WHEELS, flush=True)

    OracleAgent.setup = stage
    harbor()


def read(path):
    return json.loads(path.read_bytes())


def amended(original, key, cache):
    """Only verifier transport and unique job identities may change."""
    if sha256(original) != key:
        raise ValueError("different original registration")
    previous = read(original)
    updated = copy.deepcopy(previous)
    inventory = updated["inventory"]
    current = sources()
    old = inventory["sources"]
    if current.keys() != old.keys() or {
        name for name, value in current.items() if old[name] != value
    } != {"phase_network.py", "verifier_cache.py", "terminal_trials.py"}:
        raise ValueError("unexpected runtime or harness change")
    inventory["sources"] = current
    updated["verifier_transport"] = {
        "files": {**ARCHIVES, **wheel_manifest()},
        "module_sha256": current["verifier_cache.py"],
    }
    for task in inventory["qualified"].values():
        task["cache"] = str(cache)
    # Deterministic per original trial and cache so a second invocation cannot
    # produce new identities for the same replacement.
    nonce = hashlib.sha256(
        json.dumps([key, current, wheel_manifest()], sort_keys=True).encode()
    ).hexdigest()
    updated["nonce"] = nonce[:32]
    validate(updated)
    return updated


def check_environment(meta):
    if fingerprint(Path("peers")) != meta["inventory"]["client_tree"]:
        raise ValueError("unexpected client tree")
    for task in meta["inventory"]["qualified"].values():
        target = Path(task["task_dir"])
        if tree_hash(target) != task["tree"]:
            raise ValueError("different task tree")
        from harbor.models.task.task import Task

        image = Task(target).config.environment.docker_image
        (info,) = json.loads(
            subprocess.check_output(["docker", "image", "inspect", image])
        )
        if info["Id"] != task["image"] or info["Architecture"] != "arm64":
            raise ValueError("different task image")


def reference(target, root, job, extra, env):
    launcher = (
        [Path(__file__).resolve(), "cached-oracle"]
        if "PIP_NO_INDEX" in env
        else [HERE / "phase_network.py", "harbor"]
    )
    with (root / f"{job}.log").open("xb") as log:
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                *launcher,
                "run",
                "-p",
                target,
                "-a",
                "oracle",
                *(
                    v
                    for k, value in env.items()
                    for v in ("--agent-env", f"{k}={value}")
                ),
                "-n",
                "1",
                "-k",
                "1",
                "--max-retries",
                "0",
                "--jobs-dir",
                root / "jobs",
                "--job-name",
                job,
                *extra,
            ],
            stdout=log,
            stderr=log,
            check=False,
            env={
                **{
                    k: os.environ[k]
                    for k in ("PATH", "HOME", "LANG")
                    if k in os.environ
                },
                "PYTHONPATH": str(HERE),
            },
        )
    if result.returncode:
        raise ValueError("unsuccessful control launch")


def attest(root, job, task, cache):
    (path,) = (root / "jobs" / job).glob("*/result.json")
    target = Path(task["task_dir"])
    validate_lock(path, target, task["lock_digest"], cache)
    data = read(path)
    env = oracle_env(task)
    staged = ("staged reference downloads " + ORACLE_WHEELS).encode()
    if (root / f"{job}.log").read_bytes().count(staged) != int("PIP_NO_INDEX" in env):
        raise ValueError("unexpected reference cache staging")
    if (
        data["agent_info"]["name"] != "oracle"
        or data["config"]["agent"].get("env") != env
        or data["config"]["agent"].get("kwargs")
        or data.get("exception_info")
        or data["verifier_result"]["rewards"] != {"reward": 1.0}
        or oracle_exit(path) != 0
        or tree_hash(target) != task["tree"]
    ):
        raise ValueError("reference failed")
    tests = verifier_evidence(path.parent)
    if (tests["tests"], tests["identities"]) != (
        task["test_count"],
        task["test_digest"],
    ):
        raise ValueError("test identity drift")
    return {
        "oracle_env": env,
        "receipt": sha256(path),
        "lock": sha256(path.with_name("lock.json")),
        **tests,
    }


def qualify(original, key, cache, root, live):
    verify_oracle_wheels(Path("oracle-wheels"))
    plan = amended(original, key, cache)
    check_environment(plan)
    extra, files = archive_options(cache)
    if files != plan["verifier_transport"]:
        raise ValueError("incomplete cache")
    if live:
        root.mkdir()
        write(root / "plan.json", plan)
    if read(root / "plan.json") != plan:
        raise ValueError("different control registration")
    tasks = list(plan["inventory"]["qualified"].values())

    def run(i):
        task = tasks[i % len(tasks)]
        job = f"control-{i:02d}"
        if live:
            reference(Path(task["task_dir"]), root, job, extra, oracle_env(task))
        row = attest(root, job, task, files)
        if live:
            write(root / f"{job}.json", row)
        if read(root / f"{job}.json") != row:
            raise ValueError("changed control evidence")
        print("checked", i, flush=True)
        return row

    with ThreadPoolExecutor(max_workers=2) as pool:
        rows = list(pool.map(run, range(3 * len(tasks))))
    if len({r["receipt"] for r in rows}) != 24:
        raise ValueError("reused reference receipt")
    check_environment(plan)
    report = {
        "original": key,
        "plan": sha256(root / "plan.json"),
        "runner": sha256(Path(__file__)),
        "oracle_env": ORACLE_ENV,
        "oracle_wheels": ORACLE_WHEELS,
        "files": files,
        "references": rows,
    }
    if live:
        write(root / "summary.json", report)
    if report != read(root / "summary.json"):
        raise ValueError("changed reference summary")


if __name__ == "__main__":
    os.umask(0o077)
    if sys.argv[1:2] == ["cached-oracle"]:
        del sys.argv[1]
        cached_oracle()
        sys.exit(0)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("original", "cache", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("key")
    parser.add_argument(
        "--live", action="store_true", help="run only Oracle controls with no model"
    )
    opts = parser.parse_args()
    qualify(
        opts.original.resolve(),
        opts.key,
        opts.cache.resolve(),
        opts.output.resolve(),
        opts.live,
    )
