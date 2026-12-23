"""Compare the same historical prefixes in two offline CLI builds."""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

import resume_history
from action_trace import load
from command_costs import observed_workspace
from exercises import save, sha
from poll_choice import MODEL


def pair(folder, settings, config, instructions):
    earlier = load(folder, "orch", 1)
    workspace = observed_workspace(earlier)
    source = "tool_result"
    if not workspace:
        # Old shell-only traces can lack an echoed workspace. Match the
        # byte length of the single successful absolute directory instead.
        # Never resolve or operate in a model-provided directory.
        (workspace,) = {
            a.args["workdir"]
            for a in earlier
            if a.tool == "exec_command"
            and a.error is False
            and a.result.get("exit_code") == 0
            and a.args.get("workdir", "").startswith("/")
        }
        source = "shell_workdir"
    width = len(str(workspace).encode())
    before, after = [
        resume_history.capture(folder, opts, config, instructions, width)
        for opts in settings
    ]
    (journal,) = (folder / "session-journals").rglob("session-*.json")
    return {
        "journal": sha(journal),
        "width_source": source,
        "before": before,
        "after": after,
        "newly_deferred": sorted(set(after["deferred"]) - set(before["deferred"])),
        "restored": sorted(set(before["deferred"]) - set(after["deferred"])),
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "registration", "settings", "before", "after", "output"):
        p.add_argument(name, type=Path)
    p.add_argument("--task", action="append", required=True)
    opts = p.parse_args()
    plan = json.loads(opts.registration.read_text())
    if (
        opts.output.exists()
        or plan["model"] != MODEL
        or next(iter(plan["clients"])) != "orch"
        or sha(opts.settings) != plan["settings"]["orch"]
        or len(set(opts.task)) != len(opts.task)
        or not set(opts.task) <= set(plan["tasks"])
        or sha(opts.before) == sha(opts.after)
    ):
        raise ValueError("unexpected comparison")
    config = opts.root / "jobs/agent-config.yaml"
    instructions = subprocess.check_output(["git", "show", plan["base"] + ":AGENTS.md"])
    with tempfile.TemporaryDirectory() as tmp:
        settings = []
        for key in ("before", "after"):
            binary = getattr(opts, key).resolve()
            inputs = json.loads(opts.settings.read_text())
            inputs["tools"]["orch"] = str(binary)
            inputs["identities"]["orch"]["sha256"] = sha(binary)
            dst = Path(tmp) / f"{key}.json"
            save(dst, inputs)
            settings.append(dst)
        cases = {
            name: [
                pair(
                    opts.root / "jobs/client-0" / name / f"attempt-{n}",
                    settings,
                    config,
                    instructions,
                )
                for n in range(1, 6)
            ]
            for name in opts.task
        }
        save(
            opts.output,
            {
                "scope": "Public two-turn A journal copies replayed with loopback text replies, original settings except CLI binary, identical capacity. No original command execution, provider calls, cache measurements or task credit.",
                "registration": sha(opts.registration),
                "config": sha(config),
                "script": sha(Path(__file__)),
                "capture": sha(Path(resume_history.__file__)),
                "before": sha(opts.before),
                "after": sha(opts.after),
                "cases": cases,
            },
        )


if __name__ == "__main__":
    main()
