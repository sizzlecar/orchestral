"""Harbor 0.22 Docker adapter for a single native client and a private meter.

The caller mounts only the dedicated client distribution at /opt/clients,
read-only. The agent gets no provider credentials and cannot open the host
socket directly. Only use this module in a fresh, single-service Harbor job.
"""

import asyncio
import hashlib
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
import tomllib
import uuid
from contextlib import contextmanager
from pathlib import Path

import yaml
from harbor.environments.docker.docker import _sanitize_docker_compose_project_name

from client_smoke import BINARIES, NODE, sha256
from orchestral_harbor.agent import Orchestral
from orchestral_harbor.process import ContainerProcess
from phase_network import POLICIES, SERVICE_VERIFIERS, policy_for, service_policy
from qualify_terminal import tree_hash

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "orchestral-coding-eval" / "agents"))
from native import client

PORT = 8191
PYTHON = "mirror.gcr.io/library/python@sha256:251373b7c475f5f42f495b820558fab766b6fda7965d759d25db2f27ebbcc617"
ROOT = "/opt/clients"


def docker(*args):
    return subprocess.run(
        ["docker", *args], text=True, capture_output=True, check=True, timeout=15
    ).stdout.strip()


def task_container(session, clients):
    project = _sanitize_docker_compose_project_name(session)
    task = docker(
        "ps",
        "-q",
        "--no-trunc",
        "--filter",
        f"label=com.docker.compose.project={project}",
        "--filter",
        "label=com.docker.compose.service=main",
    )
    if not re.fullmatch("[a-f0-9]{64}", task):
        raise ValueError("expected a single running main service")
    (info,) = json.loads(docker("inspect", task))
    (mount,) = [m for m in info["Mounts"] if m["Destination"] == ROOT]
    if mount["RW"] or mount["Type"] != "bind" or mount["Source"] != str(clients):
        raise ValueError("expected a read-only mount of the dedicated client binaries")
    if info["HostConfig"]["Privileged"]:
        raise ValueError("unexpected privileged service")
    mode = info["HostConfig"]["NetworkMode"]
    if mode.startswith("container:"):
        owner = mode.removeprefix("container:")
        if (
            not re.fullmatch("[a-f0-9]{64}", owner)
            or info["NetworkSettings"]["Networks"]
        ):
            raise ValueError("unexpected shared network namespace")
        (sidecar,) = json.loads(docker("inspect", owner))
        labels = sidecar["Config"]["Labels"]
        if (
            labels.get("com.docker.compose.project") != project
            or labels.get("com.docker.compose.service")
            != "harbor-docker-egress-control-sidecar"
        ):
            raise ValueError("network owner is not the Harbor policy service")
        return task, mode, info["Image"]
    (network,) = info["NetworkSettings"]["Networks"]
    if network != f"{project}_default":
        raise ValueError("expected a dedicated unprivileged task network")
    return task, network, info["Image"]


def check_phase(network):
    if not network.startswith("container:"):
        return []
    owner = network.removeprefix("container:")
    lines = docker("exec", owner, "network-policy", "show").splitlines()
    if lines[:2] != [
        "mode: controlled egress",
        "allowlist: /opt/egress-sidecar/allowlist.txt",
    ]:
        raise RuntimeError("expected active agent-phase network restrictions")
    if lines[2:] == ["(empty: deny all controlled TCP egress)"]:
        return []
    hosts = [line.split()[-1] for line in lines[2:]]
    if hosts not in POLICIES.values():
        raise RuntimeError("unexpected package host list")
    return hosts


def pids(task):
    lines = docker("top", task, "-eo", "pid,lstart").splitlines()
    if len(lines) < 2:
        raise RuntimeError("no running process for the task")
    return set(lines[1:])


def execution_contract(path):
    frozen = json.loads(Path(path).read_text())
    task = Path(frozen["task_dir"]).resolve(strict=True)
    if task.name != frozen["name"] or tree_hash(task) != frozen["tree"]:
        raise ValueError("task changed after qualification")
    config = tomllib.loads((task / "task.toml").read_text())
    policies = {"agent": policy_for(task.name)}
    if task.name in SERVICE_VERIFIERS:
        policies.update(service_policy(task.name))
    for phase in ("agent", "environment", "verifier"):
        observed = {
            k: v
            for k, v in config[phase].items()
            if k in ("network_mode", "allowed_hosts")
        }
        if observed != policies.get(phase, {}):
            raise ValueError("unqualified network policy")
    return frozen


def check_endpoint(path):
    if (
        not path.is_socket()
        or path.is_symlink()
        or path.stat().st_uid != os.getuid()
        or path.parent.stat().st_uid != os.getuid()
        or path.parent.stat().st_mode & 0o077
    ):
        raise ValueError("meter requires a private, owned Unix socket directory")


@contextmanager
def bridge(task, path):
    check_endpoint(path)
    name = "orch-relay-" + uuid.uuid4().hex
    try:
        docker(
            "run",
            "-d",
            "--rm",
            "--name",
            name,
            "--pull=never",
            "--network=container:" + task,
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--read-only",
            "--pids-limit=8",
            "--memory=96m",
            "--mount",
            f"type=bind,src={path},dst=/meter.sock,readonly",
            "--mount",
            f"type=bind,src={HERE / 'meter_bridge.py'},dst=/bridge.py,readonly",
            "--entrypoint",
            "/usr/local/bin/python",
            PYTHON,
            "-B",
            "/bridge.py",
            "/meter.sock",
            str(PORT),
        )
        for _ in range(40):
            if docker("logs", name) == "READY":
                break
            time.sleep(0.05)
        else:
            raise RuntimeError("meter bridge did not become ready")
        yield
    finally:
        docker("rm", "-f", name)


class Metered(Orchestral):
    @staticmethod
    def name():
        return "metered-native"

    def __init__(self, *args, clients, arm, endpoint, contract=None, **kwargs):
        if arm not in BINARIES or kwargs.get("credential_file"):
            raise ValueError("expected a known client without provider credentials")
        self.clients = Path(clients).resolve(strict=True)
        super().__init__(
            *args,
            binary_path=self.clients / "orchestral",
            max_output_tokens=4096,
            max_model_steps=96,
            **kwargs,
        )
        self.arm = arm
        self.endpoint = Path(endpoint).absolute()
        check_endpoint(self.endpoint)
        if self.backend != "openai":
            raise ValueError("expected the Responses meter")
        self.binary = ROOT + "/" + BINARIES[arm]
        self.binary_digest = sha256(self.clients / BINARIES[arm])
        self.contract = execution_contract(contract) if contract else None
        if self.contract and self.contract["clients"][arm] != self.binary_digest:
            raise ValueError("wrong native binary")
        self.variables = {
            "OPENAI_API_KEY": "loopback-only",
            "PI_OFFLINE": "1",
            "OPENCODE_DISABLE_MODELS_FETCH": "1",
            "OPENCODE_DISABLE_AUTOUPDATE": "1",
        }

    def provider_env(self):
        return dict(self.variables)

    def get_version_command(self):
        prefix = f"{ROOT}/{NODE} " if self.arm == "pi" else ""
        return f"{prefix}{self.binary} --version"

    async def install(self, environment):
        self.task, self.network, self.image = task_container(
            environment.session_id, self.clients
        )
        if self.contract and (
            self.image != self.contract["image"]
            or not self.network.startswith("container:")
        ):
            raise ValueError("unexpected image or missing egress control")
        if not self.network.startswith("container:"):
            docker("network", "disconnect", self.network, self.task)
            if (
                docker("inspect", "-f", "{{json .NetworkSettings.Networks}}", self.task)
                != "{}"
            ):
                raise RuntimeError("task is not isolated")
        with tempfile.TemporaryDirectory(dir="/tmp", prefix="native-") as directory:
            home = Path(directory)
            self.variables.update(HOME=directory, ORCHESTRAL_HOME=directory)
            await self.exec_as_agent(environment, f"mkdir -m 700 {home}")
            config = home / "config.yaml"
            self.argv = client(
                self.arm,
                self.binary,
                home,
                f"http://127.0.0.1:{PORT}/v1",
                str(config),
                str(uuid.uuid4()),
                "",
                self.model,
                False,
                self.variables,
                self.max_output_tokens,
            )[:-1]
            self.argv = list(map(str, self.argv))
            if self.arm == "orch":
                config.write_text(yaml.safe_dump(self.native_config()))
                self.argv[self.argv.index("--input-mode") + 1] = "interactive"
                self.argv.append("--")
                (home / "approvals").write_text("y\n" * self.max_tool_calls)
            if self.arm == "pi":
                self.argv.insert(0, f"{ROOT}/{NODE}")
                await self.exec_as_agent(environment, f"mkdir {home}/pi")
            for path in home.rglob("*"):
                if path.is_file():
                    await self._upload_config_text(
                        environment,
                        content=path.read_text(),
                        remote_path=str(path),
                        filename=path.name,
                    )
        await self.exec_as_agent(
            environment, self.get_version_command(), env=self.provider_env()
        )

    def command(self, instruction, process):
        logs = self.environment_logs_dir
        stdin = (
            self.variables["HOME"] + "/approvals" if self.arm == "orch" else "/dev/null"
        )
        return (
            f"{process.launch([*self.argv, instruction])} < {shlex.quote(stdin)} "
            f"> {logs}/stdout.txt 2> {logs}/stderr.txt"
        )

    async def run(self, instruction, environment, context):
        hosts = check_phase(self.network)
        prompt = hashlib.sha256(instruction.encode()).hexdigest()
        service = False
        if self.contract:
            task = self.contract["name"]
            service = task in SERVICE_VERIFIERS
            if prompt != self.contract["instruction_sha256"] or hosts != POLICIES.get(
                task, []
            ):
                raise ValueError("prompt or active package policy drift")
        elapsed, code = None, None
        before = pids(self.task)
        try:
            with bridge(self.task, self.endpoint):
                process = ContainerProcess(self.environment_logs_dir / "owned-process")
                try:
                    started = time.monotonic_ns()
                    # Preserve the actual CLI exit for grading independently
                    # of the verifier's reward, even on a nonzero client exit.
                    result = await environment.exec(
                        command=self.command(instruction, process),
                        env=self.provider_env(),
                    )
                    code = result.return_code
                except asyncio.CancelledError:
                    await process.cancel(environment)
                    raise
                finally:
                    elapsed = (time.monotonic_ns() - started + 999999) // 1000000
        finally:
            # Re-enable dependency downloads only after the private relay is
            # gone and cancellation or normal exit has drained the task.
            remaining = pids(self.task) - before
            if remaining and not (
                service and code == 0 and self.network.startswith("container:")
            ):
                raise RuntimeError(
                    f"unconfirmed descendant cleanup ({len(remaining)} new processes), "
                    "abort verification"
                )
            # A shared Harbor sidecar can have an empty allowlist. Only
            # reconnect a network that install() disconnected ourselves.
            if not self.network.startswith("container:"):
                docker("network", "connect", self.network, self.task)
            context.metadata = {
                "client": self.arm,
                "binary_sha256": self.binary_digest,
                "image": self.image,
                "package_hosts": hosts,
                "network_mode": ("allowlist" if hosts else "no-network")
                if self.network.startswith("container:")
                else "disconnected",
                "usage_scope": "external meter only",
                "instruction_sha256": prompt,
                "exit_code": code,
                "elapsed_ms": elapsed,
                "handoff_processes": len(remaining),
            }

    def populate_context_post_run(self, context):
        # Local provider ledger is authoritative for all three clients.
        pass
