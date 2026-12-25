"""Offline audit of a four-client rollout. Never execute commands from logs."""

import subprocess
import sys
import tempfile
from dataclasses import replace
from pathlib import Path

from action_trace import EDITS, executions, load
from cache_rollout import COMMANDS, EXPECTED, FILES, ORDER, PLAN, PROMPT, peer, plan
from exercise_receipts import read
from exercises import save, sha
from meter import digest
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally


def fresh(python):
    outputs = []
    for version, expected in zip(("stable", "next"), EXPECTED, strict=True):
        with tempfile.TemporaryDirectory() as tmp:
            for name, source in FILES.items():
                (Path(tmp) / name).write_text(source)
            for args, code in [(["deploy.py", version], 0), (["verify.py"], 1)]:
                run = subprocess.run(
                    [python, "-B", *args],
                    cwd=tmp,
                    check=False,
                    env={
                        "PATH": "/usr/bin:/bin",
                        "PYTHONPYCACHEPREFIX": str(Path(tmp) / "clean"),
                    },
                    timeout=10,
                    capture_output=True,
                    text=True,
                )
                assert run.returncode == code and not run.stderr
            assert run.stdout.split("\n", 1)[1].strip() == expected
            outputs.append(run.stdout.strip())
    return outputs


def compare(commands, refs):
    assert [c.command for c in commands] == COMMANDS
    assert [c.exit_code for c in commands] == [1, 0, 1]
    assert all(
        c.complete_output and not c.interactive and c.end is not None and not c.stderr
        for c in commands
    )
    first, switch, last = commands
    assert first.end < switch.start and switch.end < last.start
    assert first.stdout.strip() == "deployed stable\n" + refs[0]
    assert switch.stdout.strip() == "deployed next"
    assert last.stdout.splitlines()[0] == refs[1].splitlines()[0]
    return last.stdout.strip() == refs[1]


def inspect(folder, arm, spec, refs, seen):
    client = peer(arm)
    log = folder / "meter/turn-1.jsonl"
    raw = calls_in_order(log)
    usage = tally(log.parent, 1, spec["model"], seen)
    assert not usage["issues"] and usage["versions"] == [spec["model"]]
    assert 0 < len(raw) <= spec["limits"][0]
    assert all(
        r["current_prompt"]
        and r["http_status"] == 200
        and r["status"] == "completed"
        and r["usage"]["output_tokens"] <= spec["limits"][1]
        for r in raw
    )
    assert (
        raw[-1]["delivered"]
        and not raw[-1]["calls"]
        and all(r["calls"] and not r["delivered"] for r in raw[:-1])
    )
    initial = read(folder / "initial.json")
    assert {k: v["sha256"] for k, v in initial.items()} == spec["files"]
    assert (
        all(r["workspace"] == initial for r in raw)
        and read(folder / "final.json") == initial
    )
    assert (folder / "turn-1/prompt.txt").read_text() == PROMPT
    actions = load(folder, client, 1)
    assert not any(a.tool in EDITS for a in actions)
    commands = executions(
        [
            replace(a, start=r["index"], end=r["index"])
            for _, r, batch in matched(raw, actions)
            for a in batch
        ]
    )
    result = read(folder / "result.json")
    answer = final_text(client, (folder / "turn-1/stdout.txt").read_text())
    assert result["exit"] == 0 and result["ms"] < spec["timeout"] * 1000 and answer
    return {
        **result,
        "matches_clean_output": compare(commands, refs),
        "requests": len(raw),
        "request_ms": [r["ms"] for r in raw],
        "tools": [r["calls"] for r in raw],
        "meter": sha(log),
        "answer_sha256": digest(answer),
        "commands": [
            {
                "batch": c.start,
                "end": c.end,
                "command": c.command,
                "exit": c.exit_code,
                "stdout": c.stdout.strip(),
            }
            for c in commands
        ],
        "tokens": usage["observed"],
        "estimated_usd": usage["usd"],
    }, raw


def audit(reg, python):
    assert sha(PLAN) == reg
    spec = read(PLAN)
    assert spec == plan()[0]
    refs = fresh(python)
    root = Path("live")
    ledger = root / "ledger.jsonl"
    assert {p.name for p in root.iterdir()} == {*ORDER, ledger.name}
    seen, rows, calls = set(), {}, []
    for arm in ORDER:
        rows[arm], raw = inspect(root / arm, arm, spec, refs, seen)
        calls.extend(raw)
    cost = ledger_check(read_lines(ledger), calls, spec["max_usd"])
    assert abs(cost - sum(r["estimated_usd"] for r in rows.values())) < 1e-10
    return {
        "plan": spec,
        "registration": reg,
        "audit": sha(Path(__file__)),
        "scope": "Checks both command outputs against clean processes and snapshots of the two input scripts only. Generated target excluded. Answer meaning reviewed separately. No stage credit.",
        "same_version_controls": refs,
        "rows": rows,
        "usd": cost,
        "ledger": sha(ledger),
        "rates": calls[0]["rates"],
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[3]), audit(sys.argv[1], sys.argv[2]))
