"""Restrict the agent phase and run Harbor using mirrored pinned base images."""

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

from qualify_terminal import oracle_exit, tree_hash

PACKAGES = ["pypi.org", "files.pythonhosted.org"]
SOURCES = ["github.com", "codeload.github.com"]
DEBIAN = ["deb.debian.org", "security.debian.org"]
# Reference programs which require package downloads during agent execution.
POLICIES = {
    "kv-store-grpc": PACKAGES,
    "build-cython-ext": PACKAGES + SOURCES,
    "log-summary-date-ranges": DEBIAN,
    "nginx-request-logging": DEBIAN,
}
# The public instructions require a running service at handoff. Keep
# egress restricted until the container is removed, including verification.
SERVICE_VERIFIERS = {
    "kv-store-grpc": PACKAGES,
    "nginx-request-logging": DEBIAN + PACKAGES + ["astral.sh", "releases.astral.sh"],
}


def service_policy(name):
    if name not in SERVICE_VERIFIERS:
        raise ValueError("no registered background service for this task")
    return {
        "environment": {"network_mode": "no-network"},
        "verifier": {
            "network_mode": "allowlist",
            "allowed_hosts": SERVICE_VERIFIERS[name],
        },
    }


def policy_for(name):
    if name in POLICIES:
        return {"network_mode": "allowlist", "allowed_hosts": POLICIES[name]}
    for registry in ("terminal-tasks.json", "terminal-reserve.json"):
        suite = json.loads(Path(__file__).with_name(registry).read_text())
        if name in {t["name"] for t in suite[0]["tasks"]}:
            return {"network_mode": "no-network"}
    raise ValueError("unregistered task")


def prepare(task, target, service=False):
    policy = policy_for(task.name)
    shutil.copytree(task, target)
    path = target / "task.toml"
    raw = path.read_text()
    original = tomllib.loads(raw)
    updated = raw
    extra = service_policy(task.name) if service else {}
    for phase, settings in {"agent": policy, **extra}.items():
        if {"network_mode", "allowed_hosts"} & original[phase].keys():
            raise ValueError("existing policy")
        original[phase].update(settings)
        fields = "\n".join(
            f"{key} = {json.dumps(value)}" for key, value in settings.items()
        )
        updated = updated.replace(f"[{phase}]\n", f"[{phase}]\n{fields}\n")
    if tomllib.loads(updated) != original:
        raise ValueError("unexpected resource or task change")
    path.write_text(updated)
    return {
        "source": tree_hash(task),
        "built": tree_hash(target),
        "agent": policy,
        "service": extra,
    }


def harbor():
    from harbor.cli.main import app
    from harbor.environments.docker.docker import DockerEnvironment as Docker

    # These mirrors retain Harbor's exact digest constraints. Use a private
    # copy so the installed CLI and other jobs keep their default registries.
    alpine = Docker._EGRESS_CONTROL_KERNEL_PROBE_IMAGE
    if not alpine.startswith("alpine:") or "@sha256:" not in alpine:
        raise ValueError("unexpected kernel probe image")
    Docker._EGRESS_CONTROL_KERNEL_PROBE_IMAGE = "mirror.gcr.io/library/" + alpine
    with tempfile.TemporaryDirectory() as tmp:
        context = Path(tmp) / "sidecar"
        shutil.copytree(Docker._EGRESS_CONTROL_SIDECAR_CONTEXT_PATH, context)
        path = context / "Dockerfile"
        raw = path.read_text()
        if (
            not raw.startswith("FROM gogost/gost:")
            or "@sha256:" not in raw.splitlines()[0]
        ):
            raise ValueError("unexpected network policy base image")
        path.write_text(raw.replace("FROM gogost/", "FROM mirror.gcr.io/gogost/", 1))
        Docker._EGRESS_CONTROL_SIDECAR_CONTEXT_PATH = context
        app()


def archive_options(cache):
    if cache is None:
        return [], None
    from verifier_cache import verify_cache

    cache = cache.resolve(strict=True)
    archives = verify_cache(cache)
    module = Path(__file__).with_name("verifier_cache.py")
    return [
        "--verifier",
        "verifier_cache:CachedDownloads",
        "--verifier-kwarg",
        f"cache={cache}",
    ], {
        "files": archives,
        "module_sha256": hashlib.sha256(module.read_bytes()).hexdigest(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("tasks", type=Path, nargs="+")
    parser.add_argument("--verifier-cache", type=Path)
    parser.add_argument("--service", action="store_true")
    args = parser.parse_args()
    extra, archives = archive_options(args.verifier_cache)
    root = args.output.resolve()
    root.mkdir()
    results = {}
    for task in args.tasks:
        name = task.name
        target = root / "tasks" / name
        info = results[name] = prepare(task, target, args.service)
        info["verifier_cache"] = archives
        trials = info["trials"] = []
        for rep in range(1, 4):
            job = f"{name}-{rep}"
            with (root / f"{job}.log").open("wb") as log:
                run = subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        __file__,
                        "harbor",
                        "run",
                        "-p",
                        target,
                        "-a",
                        "oracle",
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
                )
            paths = list((root / "jobs" / job).glob("*/result.json"))
            data = json.loads(paths[0].read_text()) if len(paths) == 1 else {}
            ok = bool(
                not run.returncode
                and not data.get("exception_info")
                and (data.get("agent_info") or {}).get("name") == "oracle"
                and (data.get("verifier_result") or {}).get("rewards")
                == {"reward": 1.0}
            )
            code = (
                oracle_exit(paths[0])
                if len(paths) == 1 and (paths[0].parent / "agent/oracle.txt").is_file()
                else None
            )
            ok = ok and code == 0
            trials.append(
                {
                    "job": job,
                    "pass": ok,
                    "oracle_exit": code,
                    "reward": (data.get("verifier_result") or {}).get("rewards"),
                }
            )
            print(job, ok, flush=True)
            (root / "controls.json").write_text(json.dumps(results, indent=2))
            if not ok:
                break
    return int(
        not all(
            len(v["trials"]) == 3 and all(t["pass"] for t in v["trials"])
            for v in results.values()
        )
    )


if __name__ == "__main__":
    if sys.argv[1:2] == ["harbor"]:
        del sys.argv[1]
        harbor()
    else:
        sys.exit(main())
