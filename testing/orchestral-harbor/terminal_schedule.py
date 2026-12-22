"""Plan five fresh trials per qualified terminal task and client. No live calls."""

import hashlib
import json
import math
import os
import uuid
from importlib.metadata import version
from pathlib import Path

from harbor.models.task.task import Task
from harbor.publisher.packager import Packager

from client_smoke import BINARIES, sha256
from phase_network import SERVICE_VERIFIERS, archive_options, policy_for, service_policy
from phase_report import select_slots
from qualify_terminal import tree_hash

HERE = Path(__file__).resolve().parent
CLIENTS = ("orch", "pi", "opencode")
REPEATS = 5
REQUESTS = 96
OUTPUT = 4096
MODEL = "gpt-6-luna"
SLOTS = [
    row["name"]
    for row in json.loads((HERE / "terminal-tasks.json").read_text())[0]["tasks"]
]
REPLACEMENTS = json.loads((HERE / "terminal-reserve.json").read_text())[0]["tasks"]


def sources():
    harness = [
        "terminal_trials.py",
        "terminal_transport.py",
        "terminal_schedule.py",
        "terminal_probe.py",
        "client_smoke.py",
        "metered_agent.py",
        "meter_bridge.py",
        "phase_network.py",
        "phase_report.py",
        "qualify_terminal.py",
        "qualification_report.py",
        "verifier_cache.py",
        "verifier_evidence.py",
        "src/orchestral_harbor/agent.py",
        "src/orchestral_harbor/process.py",
        "terminal-tasks.json",
        "terminal-reserve.json",
    ]
    agents = [
        "native.py",
        "meter.py",
        "session.py",
        "process_tree.py",
        "workspace_trace.py",
        "peer_replay.py",
        "native_evidence.py",
        "score.py",
    ]
    return {
        "harbor": version("harbor"),
        **{file: sha256(HERE / file) for file in harness},
        **{
            file: sha256(HERE.parent / "orchestral-coding-eval" / "agents" / file)
            for file in agents
        },
    }


def fingerprint(folder):
    parts = hashlib.sha256()
    folder = folder.resolve(strict=True)
    for path in sorted(folder.rglob("*")):
        if path.is_symlink():
            if not path.resolve(strict=True).is_relative_to(folder):
                raise ValueError("external client dependency")
            value = ("link", os.readlink(path))
        elif path.is_file():
            value = ("file", sha256(path))
        elif path.is_dir():
            continue
        else:
            raise ValueError("unexpected client data")
        parts.update(
            json.dumps(
                [path.relative_to(folder).as_posix(), path.lstat().st_mode, *value]
            ).encode()
        )
    return parts.hexdigest()


def schedule():
    # Rotate the starting client across both tasks and repetitions.
    return [
        [slot, rep + 1, CLIENTS[(task + rep + pos) % len(CLIENTS)]]
        for rep in range(REPEATS)
        for task, slot in enumerate(SLOTS)
        for pos in range(len(CLIENTS))
    ]


def build_contract(row, target, clients, cache):
    from subprocess import check_output

    task = Task(target.resolve())
    name = row["task"]
    image = row["environment"]
    digest, _ = Packager.compute_content_hash(target)
    if not (
        row["eligible"]
        and row["policy"] == policy_for(name)
        and row["service"]
        == (service_policy(name) if name in SERVICE_VERIFIERS else {})
        and row["clean_execution"]
        and not row["variant"]
        and len(row["trials"]) == 3
        and all(t["reward"] == 1 and t["oracle_exit"] == 0 for t in row["trials"])
        and len({t["sha256"] for t in row["trials"]}) == 3
        and len(row["test_runs"]) == 3
        and len({(v["tests"], v["identities"]) for v in row["test_runs"]}) == 1
        and row["test_runs"][0]["tests"] > 0
        and not task.has_steps
        and task.instruction.strip()
        and task.name == name
        and tree_hash(target) == image["built"]
        and task.config.environment.docker_image == image["image"]
        and "sha256:" + digest.removeprefix("sha256:") == row["lock_digest"]
    ):
        raise ValueError("unqualified or changed task")
    (info,) = json.loads(check_output(["docker", "image", "inspect", image["image"]]))
    if info["Id"] != image["id"] or info["Architecture"] != "arm64":
        raise ValueError("installed task image changed")
    archives = cache if row["verifier_cache"] else None
    if archive_options(archives)[1] != row["verifier_cache"]:
        raise ValueError("different verification transport")
    return {
        "name": name,
        "task_dir": str(target.resolve()),
        "image": image["id"],
        "tree": image["built"],
        "instruction_sha256": hashlib.sha256(task.instruction.encode()).hexdigest(),
        "clients": clients,
        "policy": row["policy"],
        "service": row["service"],
        "test_count": row["test_runs"][0]["tests"],
        "test_digest": row["test_runs"][0]["identities"],
        "cache": str(archives.resolve()) if archives else None,
        "lock_digest": row["lock_digest"],
        "agent_seconds": task.config.agent.timeout_sec,
        "verification_seconds": task.config.verifier.timeout_sec,
        "build_seconds": task.config.environment.build_timeout_sec,
    }


def inventory(report, folders, cache):
    data = json.loads(report.read_text())
    if data["suite_sha256"] != sha256(HERE / "terminal-tasks.json") or data[
        "reserve_sha256"
    ] != sha256(HERE / "terminal-reserve.json"):
        raise ValueError("wrong suite")
    clients = {
        key: sha256(Path("peers") / relative) for key, relative in BINARIES.items()
    }
    tasks = {}
    eligible = {t["task"] for t in data["tasks"] if t["eligible"]}
    if data["qualified_slots"] != select_slots(SLOTS, REPLACEMENTS, eligible):
        raise ValueError("wrong qualification order")
    for slot, name in data["qualified_slots"].items():
        (row,) = [t for t in data["tasks"] if t["task"] == name and t["eligible"]]
        (target,) = [
            p
            for base in folders
            if (p := base / "tasks" / name).is_dir()
            and tree_hash(p) == row["environment"]["built"]
            and {
                sha256(path)
                for path in (base / "jobs").glob(f"{name}-[123]/*/result.json")
            }
            == {t["sha256"] for t in row["trials"]}
        ]
        tasks[slot] = build_contract(row, target, clients, cache)
    return {
        "sources": sources(),
        "qualified": tasks,
        "qualification_sha256": sha256(report),
        "client_tree": fingerprint(Path("peers")),
    }


def validate(meta):
    if (
        meta["order"] != schedule()
        or len(meta["order"]) != 120
        or meta["model"] != MODEL
        or meta["effort"] != "medium"
    ):
        raise ValueError("unexpected terminal trial design")
    tasks = meta["inventory"]["qualified"]
    selected = {k: v["name"] for k, v in tasks.items()}
    if set(tasks) != set(SLOTS) or selected != select_slots(
        SLOTS, REPLACEMENTS, set(selected.values())
    ):
        raise ValueError("eight distinct qualified tasks required")
    if (
        uuid.UUID(hex=meta["nonce"]).hex != meta["nonce"]
        or len({json.dumps(t["clients"], sort_keys=True) for t in tasks.values()}) != 1
    ):
        raise ValueError("invalid study identity or inconsistent binaries")
    if meta["inventory"]["sources"] != sources():
        raise ValueError("use the frozen harness and Harbor version")
    if (
        meta["limits"] != [REQUESTS, OUTPUT]
        or meta["request_cap"] != len(meta["order"]) * REQUESTS
    ):
        raise ValueError("changed request or output limit")
    if any(
        not math.isfinite(meta[key]) or meta[key] <= 0
        for key in ("usd_cap", "wall_seconds")
    ):
        raise ValueError("positive finite total limits required")


def plan(snapshot, usd, seconds):
    meta = {
        "nonce": uuid.uuid4().hex,
        "inventory": snapshot,
        "model": MODEL,
        "effort": "medium",
        "order": schedule(),
        "limits": [REQUESTS, OUTPUT],
        "request_cap": len(schedule()) * REQUESTS,
        "usd_cap": usd,
        "wall_seconds": seconds,
    }
    validate(meta)
    return meta
