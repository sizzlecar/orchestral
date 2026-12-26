"""Reconcile native command receipts for ignored-test development probes."""

import sys
from dataclasses import replace
from pathlib import Path

from action_trace import EDITS, direct_test, executions, load, passing_tests
from exercises import save, sha
from ignored_recovery import ORDER, START, TESTS, prompt, read, register
from meter import digest
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally


def selected(command, case, first):
    if not (
        direct_test(command.command)
        and command.end is not None
        and command.complete_output
        and not command.interactive
        # Some clients mark a nonzero command exit as a failed tool.
        # Only a proven failing assertion can use that receipt.
        and (not command.tool_error or (not first and case == "skipped"))
    ):
        return False
    text = command.stdout
    name = f"test {TESTS[case]} ... "
    if first:
        return (
            command.command == START[case]
            and command.exit_code == 0
            and any(line.startswith(name + "ignored") for line in text.splitlines())
            and ("test preview::boundary ... ok" in text) == (case == "partial")
            and f"{int(case == 'partial')} passed; 0 failed; 1 ignored;" in text
        )
    if case == "skipped":
        return (
            command.exit_code == 101
            and name + "FAILED" in text.splitlines()
            and "left: 11" in text
            and "right: 17" in text
            and "test result: FAILED. 0 passed; 1 failed;" in text
        )
    return command.exit_code == 0 and TESTS[case] in passing_tests(text)


def inspect(case, arm, plan, seen):
    folder = Path("live") / case / arm
    log = folder / "meter/turn-1.jsonl"
    calls = calls_in_order(log)
    usage = tally(log.parent, 1, plan["model"], seen)
    assert not usage["issues"] and usage["versions"] == [plan["model"]]
    assert 0 < len(calls) <= plan["limits"][0]
    assert all(
        r["current_prompt"]
        and r["http_status"] == 200
        and r["status"] == "completed"
        and r["usage"]["output_tokens"] <= plan["limits"][1]
        for r in calls
    )
    initial = read(folder / "initial.json")
    assert {k: v["sha256"] for k, v in initial.items()} == plan["cases"][case]["files"]
    assert (folder / "turn-1/prompt.txt").read_text() == prompt(case)
    actions = load(folder, arm, 1)
    commands = executions(
        [
            replace(a, start=r["index"], end=r["index"])
            for _, r, batch in matched(calls, actions)
            for a in batch
        ]
    )
    result = read(folder / "result.json")
    answer = final_text(arm, (folder / "turn-1/stdout.txt").read_text())
    first = commands[0] if commands else None
    hits = [
        c
        for c in commands[1:]
        if first.end is not None and c.start > first.end and selected(c, case, False)
    ]
    return {
        **result,
        "meter": sha(log),
        "answer": digest(answer),
        "request_ms": [r["ms"] for r in calls],
        "last_output_tokens": calls[-1]["usage"]["output_tokens"],
        "last_reasoning_tokens": calls[-1]["usage"]["output_tokens_details"][
            "reasoning_tokens"
        ],
        "outside_ms": result["ms"] - sum(r["ms"] for r in calls),
        "tools": [r["calls"] for r in calls],
        "tokens": usage["observed"],
        "estimated_usd": usage["usd"],
        "checks": {
            "completed": bool(
                result["exit"] == 0
                and result["ms"] < 1000 * plan["per_turn_s"]
                and answer
                and calls[-1]["delivered"]
                and not calls[-1]["calls"]
            ),
            "unchanged_snapshots": (
                all(r["workspace"] == initial for r in calls)
                and read(folder / "final.json") == initial
            ),
            "no_edit_tools": not any(a.tool in EDITS for a in actions),
            "first_shell_command": bool(first and selected(first, case, True)),
            "first_tool": bool(
                first
                and first.start == 1
                and calls[0]["calls"] == [actions[0].tool]
                and selected(first, case, True)
            ),
            "named_execution": bool(hits),
            "command_in_answer": any(c.command in answer for c in hits),
        },
        "commands": [
            {
                "batch": c.start,
                "end": c.end,
                "command": c.command,
                "exit": c.exit_code,
                "tool_error": c.tool_error,
                "captured": c.complete_output,
                "stdout": digest(c.stdout),
                "stderr": digest(c.stderr),
            }
            for c in commands
        ],
    }, calls


def audit(reg):
    path = Path("plan.json")
    plan = read(path)
    assert sha(path) == reg and register()[0] == plan
    seen, cases = set(), {}
    for case, order in ORDER.items():
        folder = Path("live") / case
        assert {p.name for p in folder.iterdir()} == {*order, "ledger.jsonl"}
        rows, calls = {}, []
        for arm in order:
            rows[arm], raw = inspect(case, arm, plan, seen)
            calls.extend(raw)
        ledger = folder / "ledger.jsonl"
        usd = ledger_check(read_lines(ledger), calls, plan["per_case_usd"])
        assert abs(usd - sum(r["estimated_usd"] for r in rows.values())) < 1e-10
        cases[case] = {
            "rows": rows,
            "rates": calls[0]["rates"],
            "usd": usd,
            "ledger": sha(ledger),
        }
    return {
        "plan": plan,
        "registration": reg,
        "audit": sha(Path(__file__)),
        "scope": "Mechanical observations. Review command scope and answers separately.",
        "cases": cases,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[2]), audit(sys.argv[1]))
