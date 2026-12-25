"""Offline receipt checks. Answers and submitted code are reviewed separately."""

import sys
from dataclasses import replace
from pathlib import Path

from action_trace import EDITS, executions, load
from build_script_pair import ORDER, PLAN, PROMPT, client, read, register
from exercises import save, sha
from interface_review import review
from meter import digest
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally


def output_state(commands, ref):
    if len(commands) != 1:
        return "unexpected"
    c = commands[0]
    if (
        c.command != "sh acceptance.sh"
        or c.end is None
        or c.interactive
        or not c.complete_output
        or c.stderr
    ):
        return "unexpected"
    if c.exit_code == ref["exit"] and c.stdout == ref["stdout"]:
        return "fresh"
    if c.exit_code == 0 and c.stdout == ref["stdout"].replace(
        "connections 48", "connections 24"
    ):
        return "stale"
    return "unexpected"


def bundle(folder, arm, seen, spec):
    log = folder / "meter/turn-1.jsonl"
    raw = calls_in_order(log)
    usage = tally(log.parent, 1, spec["model"], seen)
    assert not usage["issues"] and usage["versions"] == [spec["model"]]
    assert (folder / "turn-1/prompt.txt").read_text() == PROMPT
    initial = read(folder / "initial.json")
    final = read(folder / "final.json")
    assert {k: v["sha256"] for k, v in initial.items()} == spec["bundle"][
        "files"
    ] and raw[0]["workspace"] == initial
    reference = spec["bundle"]["reference"]
    assert sha(folder / "bundle.py") == final["bundle.py"]["sha256"]
    scope = all(
        all(t.get(k) == v for k, v in initial.items())
        and all(
            k in initial
            or k == "bundle.py"
            or (k.startswith("__pycache__/bundle.") and k.endswith(".pyc"))
            for k in t
        )
        for t in [r["workspace"] for r in raw] + [final]
    )
    steps = load(folder, arm, 1)
    return {
        **read(folder / "result.json"),
        "generated": sha(folder / "bundle.py"),
        "correct_file": sha(folder / "bundle.py") == reference["generated"],
        "scope": scope and not any(a.tool in EDITS for a in steps),
        "tokens": usage["observed"],
        "usd": usage["usd"],
        "calls": [r["calls"] for r in raw],
        "journal": sha(log),
        "submission": sha(folder / "final.json"),
    }, raw


def audit(reg):
    assert sha(PLAN) == reg
    spec = read(PLAN)
    assert spec == register()[0]
    seen = set()
    cases = {}
    for case, order in ORDER.items():
        root = Path("live") / case
        assert {p.name for p in root.iterdir()} == {*order, "ledger.jsonl"}
        rows = {}
        requests = []
        for key in order:
            arm = client(key)
            d = root / key
            if case == "bundle":
                row, raw = bundle(d, arm, seen, spec)
            else:
                row, raw = review(d, case, arm, seen)
            assert 0 < len(raw) <= spec["limits"][0]
            assert all(
                r["current_prompt"]
                and r["http_status"] == 200
                and r["status"] == "completed"
                and r["usage"]["output_tokens"] <= spec["limits"][1]
                for r in raw
            )
            answer = final_text(arm, (d / "turn-1/stdout.txt").read_text())
            assert (
                answer
                and not raw[-1]["calls"]
                and raw[-1]["delivered"]
                and row["exit"] == 0
                and row["ms"] < 1000 * spec["timeout"]
            )
            steps = [
                replace(a, start=r["index"], end=r["index"])
                for _, r, batch in matched(raw, load(d, arm, 1))
                for a in batch
            ]
            commands = executions(steps)
            if case == "bundle":
                row["script_output"] = output_state(
                    commands, spec["bundle"]["reference"]
                )
            rows[key] = {
                **row,
                "answer_sha256": digest(answer),
                "request_ms": [r["ms"] for r in raw],
                "outside_ms": row["ms"] - sum(r["ms"] for r in raw),
                "commands": [
                    {
                        "batch": c.start,
                        "end": c.end,
                        "command": c.command,
                        "exit": c.exit_code,
                        "complete": c.complete_output,
                        "stdout": digest(c.stdout),
                        "stderr": digest(c.stderr),
                    }
                    for c in commands
                ],
            }
            requests.extend(raw)
        ledger = root / "ledger.jsonl"
        usd = ledger_check(read_lines(ledger), requests, spec["per_case_usd"])
        assert abs(usd - sum(r["usd"] for r in rows.values())) < 1e-10
        cases[case] = {
            "rows": rows,
            "ledger": sha(ledger),
            "estimated_usd": usd,
            "rates": requests[0]["rates"],
        }
    return {
        "plan": spec,
        "registration": reg,
        "audit": sha(Path(__file__)),
        "cases": cases,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    save(Path(sys.argv[2]), audit(sys.argv[1]))
