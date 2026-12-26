"""Reconcile a registered two-process repair with native and model-side evidence."""

import re
import sys
from pathlib import Path

from a_receipts import read
from a_replacement import attempt_dir
from action_trace import executions, load
from exercises import save, sha
from meter import digest
from native_evidence import final_text
from post_edit_batches import evidence, release
from response_rounds import matched
from score import calls_in_order

REG = "cff3825f57b7328e9725c3e92b39c33f1e90fa7d002ad4c13811793ca8bb1e3f"
PREFLIGHT = "d001ad593be69554a59657b5d736da0e663a3ad8fe284582567465cc6707ca99"


def startup(first, plan):
    original = read(first / "plan.json")
    stopped = read(first / "jobs/stopped.json")
    if (
        sha(first / "plan.json") != PREFLIGHT
        or (first / "ledger.jsonl").exists()
        or stopped["completed_attempts"] != 0
        or stopped["reason"] != "insufficient time for remaining rotation"
    ):
        raise ValueError("not an unused registration")
    for field in original.keys() | plan.keys():
        if (
            field not in ("driver", "configs", "wall")
            and original[field] != plan[field]
        ):
            raise ValueError("changed comparison")
    for arm in plan["order"]:
        # Configuration paths differ in the fresh directory. Check the native
        # client, settings (including budgets) and step limits independently.
        for field in ("settings", "client", "steps"):
            if original["configs"][arm][field] != plan["configs"][arm][field]:
                raise ValueError("changed client")
        report = read(first / f"jobs/client-{plan['order'].index(arm)}/report.json")
        if report["attempts"]:
            raise ValueError("an attempt was already made")
    return {"registration": PREFLIGHT, "wall": original["wall"], **stopped}


def turns(folder, arm):
    attempt = read(folder / "result.json")
    result = []
    history = []
    session = None
    for i, turn in enumerate(attempt["turns"], 1):
        path = folder / f"turn-{i}"
        state = folder / f"meter/turn-{i}.session"
        native = read(state)
        history.append(digest((path / "prompt.txt").read_text()))
        if (
            native["prompts"] != history
            or not native["session"]
            or (session is not None and session != native["session"])
        ):
            raise ValueError("wrong native session or user history")
        session = native["session"]
        records = calls_in_order(state.with_suffix(".jsonl"))
        actions = load(folder, arm, i)
        batches = list(matched(records, actions))
        successful = [r for _, r, _ in batches]
        answer = final_text(arm, (path / "stdout.txt").read_text())
        result.append(
            {
                "session": session,
                "receipt": sha(state),
                "prompts": history.copy(),
                "ms": turn["elapsed_ms"],
                "answer": answer,
                "requests": len(batches),
                "request_ms": [r["ms"] for r in successful],
                "inputs": [r["usage"]["input_tokens"] for r in successful],
                "uncached": [
                    r["usage"]["input_tokens"]
                    - r["usage"]["input_tokens_details"]["cached_tokens"]
                    for r in successful
                ],
                "commands": [
                    {
                        "compiler_errors": re.findall(
                            r"^error\[(E[0-9]{4})\]",
                            cmd.stderr + "\n" + cmd.stdout,
                            re.MULTILINE,
                        ),
                        "command": cmd.command,
                        "exit": cmd.exit_code,
                        "captured": cmd.complete_output,
                        **evidence(cmd),
                    }
                    for cmd in executions(actions)
                ],
                "full_prompt_history": [row["continuity"] for _, row, _ in batches],
                "batches": [
                    [action.tool for action in batch] for _, _, batch in batches
                ],
                "pure_polls": sum(label == "poll_only" for label, _, _ in batches),
            }
        )
    return result


def verdicts(directory):
    # Keep the named assertions, without local compiler paths or process IDs.
    lines = (directory / "0/stdout.txt").read_text().splitlines()
    return sorted(s for s in lines if s.startswith("test ") and " ... " in s)


def verify(first, root):
    report = release(root, registration=REG)
    plan = report["plan"]
    report["preflight"] = startup(first, plan)
    (task,) = plan["tasks"]
    report["controls"] = {
        key: verdicts(root / "jobs" / task / key) for key in ("reference", "regression")
    }
    for row in report["rows"]:
        arm = row["arm"]
        folder = attempt_dir(root, {"clients": plan["order"]}, [row["task"], 1, arm])
        evidence = turns(folder, arm)
        if (
            sum(t["ms"] for t in evidence) != row["ms"]
            or sum(t["requests"] for t in evidence)
            != row["usage"]["observed"]["requests"]
        ):
            raise ValueError("unreconciled timing or request count")
        row["turns"] = evidence
        row["assertions"] = (
            verdicts(folder / "verification")
            if (folder / "verification/0/stdout.txt").is_file()
            else []
        )
        row["diff"] = (folder / "changes.patch").read_text() if row["patch"] else None
    return report


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    first, root, output = map(Path, sys.argv[1:])
    save(output, verify(first, root))
