"""Private reverse forwarding and a single-attempt native Harbor invocation."""

import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def remote_trial(host, remote, port, job, script, argv, timeout):
    if not re.fullmatch(r"(?:probe|trial)-[a-f0-9]{12,24}", job) or script not in {
        "terminal_probe",
        "terminal_trials",
    }:
        raise ValueError("invalid worker or job name")
    endpoint = remote + "/" + job + ".sock"
    if not re.fullmatch(r"/[a-zA-Z0-9._/-]+", remote) or len(endpoint) > 100:
        raise ValueError("use a short absolute private directory")
    args = [
        "ssh",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "ExitOnForwardFailure=yes",
        "-R",
        f"{endpoint}:127.0.0.1:{port}",
        "--",
        host,
    ]
    if os.environ.get("SSHPASS"):
        args = ["sshpass", "-e", *args]
    command = shlex.join(
        [
            ".venv/bin/python",
            "-B",
            f"testing/orchestral-harbor/{script}.py",
            "worker",
            job,
            endpoint,
            *argv,
        ]
    )
    result = subprocess.run(
        [
            *args,
            f"cd {shlex.quote(remote)} && (trap 'rm -f -- {job}.sock' EXIT; {command})",
        ],
        timeout=timeout,
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RuntimeError(f"worker {job} failed: " + result.stderr[-480:])
    return json.loads(result.stdout)


def run_harbor(
    task, output, clients, arm, endpoint, model, *, contract=None, verifier_args=()
):
    sys.path.insert(0, str(HERE / "src"))
    from metered_agent import ROOT

    contract_args = ["--ak", f"contract={contract}"] if contract else []
    mounts = json.dumps(
        [{"type": "bind", "source": str(clients), "target": ROOT, "read_only": True}]
    )
    with (output / "run.log").open("w") as log:
        ret = subprocess.run(
            [
                sys.executable,
                "-B",
                HERE / "phase_network.py",
                "harbor",
                "run",
                "-p",
                task,
                "-a",
                "metered_agent:Metered",
                "-m",
                "openai/" + model,
                "--ak",
                f"clients={clients}",
                "--ak",
                f"arm={arm}",
                "--ak",
                f"endpoint={endpoint}",
                *contract_args,
                *verifier_args,
                "--mounts",
                mounts,
                "--jobs-dir",
                output,
                "--job-name",
                "trial",
                "-n",
                "1",
                "-k",
                "1",
                "--max-retries",
                "0",
            ],
            stdout=log,
            check=False,
            stderr=log,
            env=dict(os.environ, PYTHONPATH=f"{HERE}:{HERE}/src"),
        )
    (result,) = (output / "trial").glob("*/result.json")
    return ret.returncode, result, json.loads(result.read_text())
