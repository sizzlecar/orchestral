"""Prepare an allowlisted agent phase and run Harbor using mirrored pinned base images."""

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

from qualify_terminal import tree_hash

PACKAGES = ["pypi.org", "files.pythonhosted.org"]
SOURCES = ["github.com", "codeload.github.com"]
DEBIAN = ["deb.debian.org", "security.debian.org"]
# Only the three tasks whose reference programs require network access.
POLICIES = {
    "kv-store-grpc": PACKAGES,
    "build-cython-ext": PACKAGES + SOURCES,
    "log-summary-date-ranges": DEBIAN,
}


def prepare(task, target):
    name = task.name
    if name not in POLICIES:
        raise ValueError("no package downloads configured")
    shutil.copytree(task, target)
    path = target / "task.toml"
    raw = path.read_text()
    original = tomllib.loads(raw)
    if "network_mode" in original["agent"] or "allowed_hosts" in original["agent"]:
        raise ValueError("existing policy")
    policy = {"network_mode": "allowlist", "allowed_hosts": POLICIES[name]}
    original["agent"].update(policy)
    fields = "\n".join(f"{key} = {json.dumps(value)}" for key, value in policy.items())
    updated = raw.replace("[agent]\n", f"[agent]\n{fields}\n")
    if tomllib.loads(updated) != original:
        raise ValueError("unexpected resource or task change")
    path.write_text(updated)
    return {"source": tree_hash(task), "built": tree_hash(target), "agent": policy}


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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("tasks", type=Path, nargs="+")
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir()
    results = {}
    for task in args.tasks:
        name = task.name
        target = root / "tasks" / name
        info = results[name] = prepare(task, target)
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
            trials.append({"job": job, "pass": ok})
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
