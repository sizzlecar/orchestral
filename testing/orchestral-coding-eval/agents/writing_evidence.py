"""Join native unittest evidence to the separate public test-writing probes."""

import argparse
import re
from pathlib import Path

from action_trace import EDITS, executions, load
from checks.readme.check import count_success
from exercises import save, sha
from practice_diagnostics import panel, read
from practice_review import delta

COMMAND = re.compile(r"python3? -m unittest -v test_workload(?:\.py)?")
CACHE_ONLY = re.compile(
    r"\*\*\* Begin Patch\n(?:\*\*\* Delete File: __pycache__/[\w.-]+\.pyc\n)+\*\*\* End Patch\n?"
)


def observed(actions):
    edits = [a for a in actions if a.tool in EDITS]
    if any(a.end is None or a.error is not False for a in edits):
        raise ValueError("unresolved edit")
    relevant = [
        a.end
        for a in edits
        if not (
            a.tool == "apply_patch"
            and CACHE_ONLY.fullmatch(a.args.get("patchText", a.args.get("patch", "")))
        )
    ]
    if not relevant:
        raise ValueError("missing test edit")
    last = max(relevant)
    checks = []
    for cmd in executions(actions):
        direct = COMMAND.fullmatch(cmd.command) is not None
        if not direct and "unittest" not in cmd.command:
            continue
        record = {
            "after_edit": cmd.start > last,
            "direct": direct,
            "exit": cmd.exit_code,
            "tool_error": cmd.tool_error,
            "passed_tests": None,
        }
        if (
            direct
            and cmd.exit_code == 0
            and cmd.end is not None
            and cmd.complete_output
            and not cmd.tool_error
            and not cmd.interactive
        ):
            output = cmd.stdout + cmd.stderr
            expected = count_success(output.encode())
            names = re.findall(
                r"^(test_\w+ \(test_workload\.[\w.]+\)) \.\.\. ok$",
                output,
                re.MULTILINE,
            )
            if len(names) != expected or len(set(names)) != expected:
                raise ValueError("test names disagree with summary")
            record["passed_tests"] = expected
        checks.append(record)
    return {
        "checks": checks,
        "observed_pass": any(c["after_edit"] and c["passed_tests"] for c in checks),
    }


def review(root, registration, probes):
    rows = []
    sources = {}
    for name in ("D15", "D16"):
        folder = probes / name
        report = panel(root, registration, folder, name)
        sources[name] = report["private_probes"]
        for row in read(folder / "observations.json"):
            trial = root / "-".join(map(str, row["order"]))
            paths = delta(trial / "turn-1")
            if not row["delivered"] or not (paths.get("test_workload.py") or {}).get(
                "text"
            ):
                raise ValueError("missing submission")
            rest = set(paths) - {"test_workload.py"}
            if any(not re.fullmatch(r"__pycache__/[\w.-]+\.pyc", p) for p in rest):
                raise ValueError("additional file requires review")
            rows.append(
                {
                    "order": row["order"],
                    "result": row["result"],
                    "delta": row["delta"],
                    "bytecode_files": len(rest),
                    "independent": row["observation"]["behavior"],
                    **observed(load(trial, row["order"][2], 1)),
                }
            )
    return {
        "scope": "Native direct unittest runs after the last dedicated edit, excluding patches solely deleting bytecode. No inference about shell writes, policy or answer accuracy. Independent checks remain separate.",
        "driver": sha(Path(__file__)),
        "registration": report["registration"],
        "sources": sources,
        "rows": rows,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for k in ("root", "registration", "probes", "output"):
        cli.add_argument(k, type=Path)
    args = cli.parse_args()
    if args.output.exists():
        cli.error("new output path required")
    save(args.output, review(args.root, args.registration, args.probes))
