"""Offline comparison of a single registered A repair with its historical missed delivery."""

import hashlib
import sys
from dataclasses import replace
from itertools import pairwise
from pathlib import Path

from a_campaign import CATALOG, HERE, STAGE_CATALOG, SUITE
from a_receipts import ObservationReview, read, validate_checks, validated_reports
from action_trace import EDITS, executions, load
from exercises import save, sha
from meter import digest
from native import cargo_profile
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, collect, read_lines

TASK = "approval-duplicate-submission"
REG = "a72a66abd66c0d7d963e66a4da3b9b7099d09c9074714037398a2a3cff93ecc6"


def trace(folder, client, task):
    log = folder / "meter/turn-1.jsonl"
    calls = calls_in_order(log)
    steps = [
        replace(a, start=r["index"], end=r["index"])
        for _, r, batch in matched(
            calls, load(folder, client, 1, expand_artifacts=False)
        )
        for a in batch
    ]
    visible = executions(steps)
    hydrated = [
        replace(a, start=r["index"], end=r["index"])
        for _, r, batch in matched(calls, load(folder, client, 1))
        for a in batch
    ]
    commands = executions(hydrated)
    (target,) = task["checks"][0]["fail_to_pass"]
    paid = [r for r in calls if "reserved_usd" in r]
    intervals = []
    if all("timing_ns" in r for r in paid):
        intervals = [
            round((y["timing_ns"]["received"] - x["timing_ns"]["finished"]) / 1e6, 3)
            for x, y in pairwise(paid)
        ]
    first_edit = next((a.start for a in steps if a.tool in EDITS), None)
    return {
        "meter": sha(log),
        "first_edit_tool_batch": first_edit,
        "between_request_ms": intervals,
        "request_ms": sum(r["ms"] for r in paid),
        "prompt": sha(folder / "turn-1/prompt.txt"),
        "result": sha(folder / "result.json"),
        "patch": sha(folder / "changes.patch")
        if (folder / "changes.patch").is_file()
        else None,
        "requests": [
            {"calls": r.get("calls"), "ms": r.get("ms"), "rejected": r.get("rejected")}
            for r in calls
        ],
        "commands": [
            {
                "start": c.start,
                "end": c.end,
                "command_sha": digest(c.command),
                "exit": c.exit_code,
                "cargo_test": c.command.startswith("cargo test "),
                "denied_binds": sum(
                    "bind" in line and "Operation not permitted" in line
                    for line in (c.stdout + "\n" + c.stderr).splitlines()
                ),
                "complete": c.complete_output,
                "named_pass": f"test {target} ... ok"
                in (c.stdout + "\n" + c.stderr).splitlines(),
                "named_pass_inline": f"test {target} ... ok"
                in (inline.stdout + "\n" + inline.stderr).splitlines(),
                "archived_result": (inline.stdout, inline.stderr, inline.exit_code)
                != (c.stdout, c.stderr, c.exit_code),
                "summaries": [
                    line
                    for line in (c.stdout + "\n" + c.stderr).splitlines()
                    if line.startswith("test result: ") and len(line) < 180
                ],
                "output": digest(c.stdout),
                "stderr": digest(c.stderr),
            }
            for inline, c in zip(visible, commands, strict=True)
        ],
    }


def audit(root, original):
    assert sha(root / "plan.json") == REG
    spec = read(root / "plan.json")
    assert (
        spec["catalog"] == STAGE_CATALOG == sha(CATALOG)
        and spec["suite"] == SUITE
        and spec["task"] == TASK
    )
    assert (
        sha(root / "launch.py") == spec["driver"]
        and sha(original / "plan.json") == spec["original"]
    )
    assert all(sha(HERE / n) == value for n, value in spec["sources"].items())
    (task,) = [t for t in read(CATALOG)["tasks"] if t["id"] == TASK]
    arms = spec["order"]
    configs = spec["configs"]
    for arm in arms:
        assert sha(root / (arm + ".settings.json")) == configs[arm]["settings"]
        assert sha(root / (arm + ".json")) == configs[arm]["config"]
    tools = read(root / "orch.settings.json")["tools"]

    plan = {
        **spec,
        "tasks": [TASK],
        "clients": {a: configs[a]["client"] for a in arms},
        "native_step_limits": {a: configs[a]["steps"] for a in arms},
        "native": spec["sources"],
        "wall_seconds": spec["wall"],
        "effort": spec["reasoning"],
        "client_cargo_sha256": hashlib.sha256(
            cargo_profile(tools.get("macos_sdk"))
        ).hexdigest(),
    }
    jobs = root / "jobs"
    tasks = {TASK: task}
    reports = validated_reports(jobs, plan, tasks, 1)
    review = ObservationReview(plan, tasks)
    mechanical = collect(jobs)
    assert mechanical["measurement_complete"] and mechanical["versions"] == [
        spec["model"]
    ]
    rows = {}
    original_rows = {}
    history = []
    for i, arm in enumerate(("orch", "pi", "opencode")):
        for rep in range(1, 6):
            folder = original / "jobs" / f"client-{i}" / TASK / f"attempt-{rep}"
            result = read(folder / "result.json")
            assert result["task"] == TASK and result["repetition"] == rep
            assert validate_checks(
                task, result["verification"], folder / "verification"
            )
            record = trace(folder, arm, task)
            history.append(
                {
                    "arm": arm,
                    "rep": rep,
                    "result": record["result"],
                    "meter": record["meter"],
                    "status": result["status"],
                    "prompt": record["prompt"],
                    "cap": any(
                        r["rejected"] == "request cap" for r in record["requests"]
                    ),
                    "visible_named_pass_with_exit_0": any(
                        c["named_pass_inline"] and c["exit"] == 0
                        for c in record["commands"]
                    ),
                }
            )
            if rep == 5:
                assert result["status"] == ("agent_error" if not i else "passed")
                original_rows[arm] = {
                    "status": result["status"],
                    "ms": result["turns"][0]["elapsed_ms"],
                    **record,
                }
    paid = []
    for i, arm in enumerate(arms):
        folder = jobs / f"client-{i}" / TASK / "attempt-1"
        assert set(reports[arm]) == {(TASK, 1)}
        observation = review.inspect(jobs, [TASK, 1, arm], reports[arm][TASK, 1], paid)
        client = "orch" if arm == "baseline" else arm
        answer = (
            final_text(client, (folder / "turn-1/stdout.txt").read_text())
            if observation["delivered"]
            else ""
        )
        (measurement,) = mechanical["attempts"][arm]
        assert measurement["automated"] == observation["eligible_for_review"]
        rows[arm] = {
            **measurement,
            **observation,
            "answer": digest(answer) if answer else None,
            **trace(folder, client, task),
        }
    assert len({r["prompt"] for r in [*rows.values(), *history]}) == 1
    ledger = root / "ledger.jsonl"
    cost = ledger_check(read_lines(ledger), paid, spec["budget_usd"])
    assert (
        len(paid) <= spec["requests"]
        and abs(cost - sum(r["usage"]["usd"] for r in rows.values())) < 1e-10
    )
    return {
        "registration": REG,
        "plan": spec,
        "audit": sha(Path(__file__)),
        "historical_scope": "Original 15 independent checks passed. Visible named lines are a separate diagnostic. No judgement of answer quality inferred from command status.",
        "history": history,
        "historical_rep_5": original_rows,
        "rows": rows,
        "estimated_usd": cost,
        "rates": paid[0]["rates"],
        "ledger": sha(ledger),
        "runner_exit": read(root / "exit.json")["runner_exit"],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[3]), audit(Path(sys.argv[1]), Path(sys.argv[2])))
