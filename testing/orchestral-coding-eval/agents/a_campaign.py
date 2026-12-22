"""Freeze a native A rotation. Only an exact match to --live can start it."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from exercises import HERE, save, sha
from native import CLIENTS
from stage_budget import CAPS, MODEL, REPEATS

# Prespecified before any calls on the three transfer cases. Use catalog order
# because Suite::select preserves it regardless of the order of command flags.
WAIT_TASKS = (
    "retry-error-classification",
    "editor-grapheme-forward",
    "patch-final-newline",
    "instruction-budget-contract",
)
SUITE = "a3835f8b933dd9b8cadd4502af963875ea47075274507a84cc08ff986c329a6d"
NATIVE = [
    "native.py",
    "meter.py",
    "session.py",
    "cargo-config.toml",
    "process_tree.py",
    "workspace_trace.py",
    "native_evidence.py",
]


def rotation(tasks, arms):
    return [
        [t, rep, arms[(i + rep - 1 + j) % len(arms)]]
        for i, t in enumerate(tasks)
        for rep in range(1, REPEATS + 1)
        for j in range(len(arms))
    ]


def settings(current, baseline):
    cap, hours = (2, 4) if baseline else CAPS["A"]
    opts = json.loads(current.read_text())
    if (
        opts["model"] != MODEL
        or opts["cap"] != cap
        or opts["limits"] != [12, 2048]
        or set(opts["identities"]) != set(CLIENTS)
    ):
        raise ValueError("unexpected client or spending limits")
    paths = dict.fromkeys(CLIENTS, current)
    if baseline:
        old = json.loads(baseline.read_text())

        def shared(data):
            d = json.loads(json.dumps(data))
            for k in ["tools", "identities"]:
                del d[k]["orch"]
            return d

        if (
            baseline.parent != current.parent
            or shared(old) != shared(opts)
            or old["identities"]["orch"]["sha256"]
            == opts["identities"]["orch"]["sha256"]
        ):
            raise ValueError("only the Orch binary may vary within one ledger")
        paths = {
            "baseline": baseline,
            "pi": current,
            "orch": current,
            "opencode": current,
        }
    return cap, hours * 3600, paths


def design(runner, current, baseline):
    cap, seconds, paths = settings(current, baseline)
    arms = list(paths)
    clients = {}
    for arm, path in paths.items():
        opts = json.loads(path.read_text())
        name = "orch" if arm == "baseline" else arm
        clients[arm] = opts["identities"][name]
        if sha(Path(opts["tools"][name])) != clients[arm]["sha256"]:
            raise ValueError("client binary changed")
    suite = json.loads((HERE.parent / "tasks.json").read_text())
    tasks = [t for t in suite["tasks"] if not baseline or t["id"] in WAIT_TASKS]
    names = [t["id"] for t in tasks]
    if (baseline and tuple(names) != WAIT_TASKS) or (not baseline and len(tasks) != 20):
        raise ValueError("wrong task list")
    turns = (
        sum(1 + int(t.get("inspect_first", False)) for t in tasks) * REPEATS * len(arms)
    )
    return {
        "scope": "wait development rotation" if baseline else "stage A",
        "primary": "delivered independently verified repairs within limits, preserving all constraints",
        "diagnostic": "repeated short exit waits on the same process followed by request exhaustion"
        if baseline
        else None,
        "review": "verify actual evidence and assertions independently before task credit",
        "model": MODEL,
        "effort": "medium",
        "limits": [165, 12, 2048],
        "wall_seconds": seconds,
        "usd_cap": cap,
        "max_requests": turns * 12,
        "turns": turns,
        "base": suite["base_commit"],
        "tasks": names,
        "suite": SUITE,
        "catalog": sha(HERE.parent / "tasks.json"),
        "runner": sha(runner),
        "native": {k: sha(HERE / k) for k in NATIVE},
        "driver": sha(Path(__file__)),
        "python": sha(Path(sys.executable)),
        "clients": clients,
        "order": rotation(names, arms),
        "settings": {arm: sha(path) for arm, path in paths.items()},
    }


def run(args):
    plan = design(args.runner, args.settings, args.baseline)
    if not args.live:
        print(json.dumps(plan, indent=2))
        return
    if args.output is None or plan != json.loads(args.live.read_text()):
        raise ValueError("output and identical preregistration required")
    _, _, paths = settings(args.settings, args.baseline)
    if (args.settings.parent / "ledger.jsonl").exists():
        raise ValueError("use a fresh spending ledger")
    output = args.output.resolve()
    if any((p / ".git").exists() for p in output.parents):
        raise ValueError("place the trial outside any Git checkout")
    output.mkdir()
    save(output / "plan.json", plan)
    cmd = [
        args.runner,
        "run",
        "--repo",
        args.repo,
        "--output",
        output / "jobs",
        "--timeout-secs",
        "165",
        "--warm-dependencies",
        "--repetitions",
        str(REPEATS),
        "--metered-stage-seconds",
        str(plan["wall_seconds"]),
    ]
    for name in plan["tasks"]:
        cmd.extend(["--task", name])
    for arm, path in paths.items():
        config = output / (arm + ".json")
        name = "orch" if arm == "baseline" else arm
        save(
            config,
            {
                "name": arm,
                "model": MODEL,
                "argv": [
                    sys.executable,
                    "-B",
                    str(HERE / "native.py"),
                    "launch",
                    str(path),
                    name,
                    "{config}",
                    "{session_id}",
                    "{prompt}",
                ],
            },
        )
        cmd.extend(["--agent-config", config])
    result = subprocess.run(cmd, check=False)
    save(output / "exit.json", {"runner_exit": result.returncode})
    raise SystemExit(result.returncode)


if __name__ == "__main__":
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ["runner", "settings"]:
        ap.add_argument(name, type=lambda s: Path(s).resolve(strict=True))
    ap.add_argument("--baseline", type=lambda s: Path(s).resolve(strict=True))
    ap.add_argument("--repo", type=Path, default=HERE.parents[2])
    ap.add_argument("--live", type=Path)
    ap.add_argument("--output", type=Path)
    run(ap.parse_args())
