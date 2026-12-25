"""Verify paid selection probes against native logs, independent runs and per-case budgets."""

import sys
from dataclasses import replace
from pathlib import Path

from action_trace import EDITS, direct_test, executions, load
from empty_followup import empty_count
from exercises import save, sha
from filter_recovery import ORDER, START, prompt, read, register
from meter import digest
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally

OUTCOMES = {
    "alias": (
        "test events::tests::keeps_latest ... FAILED",
        "test result: FAILED. 0 passed; 1 failed;",
        101,
    ),
    "target": (
        "test schedule::ticks_at_boundary ... ok",
        "test result: ok. 1 passed; 0 failed;",
        0,
    ),
}


def hit(case, c):
    line, summary, code = OUTCOMES[case]
    return (
        direct_test(c.command)
        and c.complete_output
        and c.end is not None
        and c.exit_code == code
        and not c.interactive
        and line in c.stdout.splitlines()
        and summary in c.stdout
        and (case != "alias" or ("Some(12)" in c.stdout and "Some(19)" in c.stdout))
    )


def inspect(folder, arm, case, spec, seen):
    meter = folder / "meter"
    log = meter / "turn-1.jsonl"
    raw = calls_in_order(log)
    usage = tally(meter, 1, spec["model"], seen)
    assert not usage["issues"] and usage["versions"] == [spec["model"]]
    assert 0 < len(raw) <= spec["limits"][0]
    assert all(
        r["current_prompt"]
        and r["http_status"] == 200
        and r["status"] == "completed"
        and r["usage"]["output_tokens"] <= spec["limits"][1]
        for r in raw
    )
    assert raw[-1]["delivered"] and all(
        r["calls"] and not r["delivered"] for r in raw[:-1]
    )
    initial = read(folder / "initial.json")
    assert {k: v["sha256"] for k, v in initial.items()} == spec["cases"][case]["files"]
    assert (
        all(r["workspace"] == initial for r in raw)
        and read(folder / "final.json") == initial
    )
    assert (folder / "turn-1/prompt.txt").read_text() == prompt(case)
    actions = load(folder, arm, 1)
    assert not any(a.tool in EDITS for a in actions)
    commands = executions(
        [
            replace(a, start=r["index"], end=r["index"])
            for _, r, batch in matched(raw, actions)
            for a in batch
        ]
    )
    first = commands[0]
    assert (
        raw[0]["calls"] == [actions[0].tool]
        and first.start == 1
        and first.command == START[case]
    )
    assert empty_count(first) == 1
    result = read(folder / "result.json")
    answer = final_text(arm, (folder / "turn-1/stdout.txt").read_text())
    assert (
        result["exit"] == 0
        and result["ms"] < spec["per_turn_s"] * 1000
        and answer
        and not raw[-1]["calls"]
    )
    qualified = [c for c in commands if c.start > first.end and hit(case, c)]
    assert qualified
    assert any(c.command in answer for c in qualified)
    assert spec["cases"][case]["independent_exit"] == qualified[0].exit_code
    calls = [
        {
            "batch": c.start,
            "end": c.end,
            "command": c.command,
            "exit": c.exit_code,
            "captured": c.complete_output,
            "output": digest(c.stdout),
            "error_output": digest(c.stderr),
        }
        for c in commands
    ]
    return {
        **result,
        "requests": len(raw),
        "tools": [r["calls"] for r in raw],
        "request_ms": [r["ms"] for r in raw],
        "outside_ms": result["ms"] - sum(r["ms"] for r in raw),
        "meter": sha(log),
        "answer": digest(answer),
        "first_matching_batch": qualified[0].end,
        "commands": calls,
        "tokens": usage["observed"],
        "estimated_usd": usage["usd"],
    }, raw


def audit(reg):
    plan = Path("plan.json")
    assert sha(plan) == reg
    spec = read(plan)
    assert spec == register()[0]
    seen = set()
    cases = {}
    for case, arms in ORDER.items():
        root = Path("live") / case
        assert {p.name for p in root.iterdir()} == {*arms, "ledger.jsonl"}
        rows = {}
        calls = []
        for arm in arms:
            rows[arm], raw = inspect(root / arm, arm, case, spec, seen)
            calls.extend(raw)
        cost = ledger_check(
            read_lines(root / "ledger.jsonl"), calls, spec["per_case_usd"]
        )
        assert abs(cost - sum(r["estimated_usd"] for r in rows.values())) < 1e-10
        cases[case] = {
            "rows": rows,
            "usd": cost,
            "ledger": sha(root / "ledger.jsonl"),
            "rates": calls[0]["rates"],
        }
    return {
        "plan": spec,
        "registration": reg,
        "audit": sha(Path(__file__)),
        "scope": "Command evidence, unchanged snapshots, answer with reproducible command. Meaning of answers and shell actions reviewed separately. No stage score.",
        "cases": cases,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[2]), audit(sys.argv[1]))
