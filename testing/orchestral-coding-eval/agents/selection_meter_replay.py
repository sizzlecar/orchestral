"""Compare normalized requests from two real CLIs on public two-turn histories."""

import argparse
import json
import subprocess
from pathlib import Path

import resume_history
from action_trace import load
from command_costs import observed_workspace
from exercises import save, sha


def compare(task, attempt, settings, config, instructions):
    folder = task / f"attempt-{attempt}"
    workspace = observed_workspace(load(folder, "orch", 1, expand_artifacts=False))
    if not workspace:
        raise ValueError("missing workspace")
    (journal,) = (folder / "session-journals").rglob("session-*.json")
    result = {"task": task.name, "attempt": attempt, "journal": sha(journal)}
    for index, key in enumerate(("normal", "expanded", "narrow")):
        pair = [
            resume_history.capture(
                folder,
                s,
                config,
                instructions,
                len(str(workspace).encode()),
                larger=key == "expanded",
                narrow=key == "narrow",
                fingerprint=True,
            )
            for s in settings[:: (-1 if (attempt + index) % 2 else 1)]
        ]
        if pair[0] != pair[1]:
            raise ValueError(f"request mismatch at {task.name}/{attempt}/{key}")
        if key == "expanded" and pair[0]["deferred"]:
            raise ValueError("incomplete wide-context control")
        result[key] = pair[0]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate", "config", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("tasks", type=Path, nargs="+")
    args = parser.parse_args()
    settings = [args.baseline, args.candidate]
    tools = [
        json.loads(p.read_bytes())["identities"]["orch"]["sha256"] for p in settings
    ]
    if len(set(tools)) != 2 or args.output.exists():
        raise ValueError("require two distinct builds and a fresh destination")
    report = {
        "scope": "Offline turn-two request equality after JSON parsing, compact encoding, and replacement of the disposable workspace root. Both user messages and complete call/result pairs required. No live model, tools or task credit.",
        "clients": tools,
        "config": sha(args.config),
        "driver": sha(Path(__file__)),
        "capture": sha(Path(resume_history.__file__)),
        "attempts": [],
    }
    for task in args.tasks:
        plan = task.parents[2] / "plan.json"
        info = json.loads(plan.read_bytes())
        if (
            task.name not in info["tasks"]
            or task.parent.name != f"client-{list(info['clients']).index('orch')}"
        ):
            raise ValueError("unexpected task or client")
        instructions = subprocess.check_output(
            ["git", "show", info["base"] + ":AGENTS.md"]
        )
        for n in range(1, 6):
            row = compare(task, n, settings, args.config, instructions)
            report["attempts"].append({"registration": sha(plan), **row})
        print(task.name, "matched", flush=True)
    save(args.output, report)


if __name__ == "__main__":
    main()
