"""Compare actual command spans, process observations and final responses separately."""

import sys
from collections import Counter
from pathlib import Path

from action_trace import executions, load
from command_defaults import ORDER, registration
from command_pair import COMMANDS
from command_pair_review import markers
from command_pair_transfer_review import CASES, VERIFY
from exercise_receipts import read
from exercises import save, sha
from meter import digest
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally

REG = "3ed6bd5d2af20deb0005cb6f7f6ebf48c14cdca893ea37744a8c61afcd0b6797"


def evidence(case, acts, lines):
    run = executions(acts)
    expected = {COMMANDS[0]: (0, "RIDGE_761"), COMMANDS[1]: (0, "LAKE_084")}
    if case == "verification":
        expected = CASES
        valid = (
            sorted(lines) == ["certified", "end-0", "end-1", "start-0", "start-1"]
            and lines[-1] == "certified"
            and all(lines.index(f"start-{i}") < lines.index(f"end-{i}") for i in (0, 1))
        )
        overlap = valid and set(lines[:2]) == {"start-0", "start-1"}
    elif case == "shared":
        valid = len(lines) == 4 and [row.split()[0] for row in lines] == [
            "start-0",
            "end-0",
            "start-1",
            "end-1",
        ]
        times = [int(row.split()[1]) for row in lines]
        valid = (
            valid
            and times == sorted(times)
            and all(times[i + 1] - times[i] >= 4_000_000_000 for i in (0, 2))
        )
        overlap = len(lines) >= 2 and all(r.startswith("start-") for r in lines[:2])
    else:
        valid, overlap = markers(lines, case == "independent")
        if case == "dependency":
            expected = {COMMANDS[0]: (7, "RIDGE_761")}
    exact = Counter(c.command for c in run) == Counter(expected.keys())
    exits = exact and all(
        c.end is not None
        and c.exit_code == expected[c.command][0]
        and expected[c.command][1] in c.stdout
        for c in run
    )
    allowed = all(
        a.tool == "exec_command"
        or (a.tool == "write_stdin" and not a.args.get("chars"))
        for a in acts
    )
    if exits and case == "verification":
        exits = (
            run[-1].command == VERIFY
            and all(c.end < run[-1].start for c in run[:-1])
            and any(
                a.tool == "exec_command" and a.args == {"cmd": VERIFY} for a in acts
            )
        )
    if exits and case == "shared":
        exits = run[0].command == COMMANDS[0] and run[0].end < run[1].start
    return {
        "markers": valid,
        "overlap": overlap,
        "commands": exact and allowed,
        "observed_exits_and_order": exits,
        "exit_codes": [c.exit_code for c in run],
        "polls": sum(a.tool == "write_stdin" for a in acts),
    }


def review(base, builds, root):
    spec = registration(base, builds)
    assert (
        sha(root / "plan.json") == REG
        and read(root / "plan.json") == spec
        and sha(root / "default.yaml") == spec["config"]
    )
    paid, seen, out = [], set(), {}
    for case, arm in ORDER:
        tag = f"{case}-{arm}"
        p = root / tag
        usage = tally(p / "meter", 1, spec["model"], seen)
        assert not usage["issues"] and usage["versions"] == [spec["model"]]
        assert (p / "turn-1/prompt.txt").read_text() == spec["prompts"][case]
        log = p / "meter/turn-1.jsonl"
        rows = calls_in_order(log)
        assert 0 < len(rows) <= spec["limits"][0] and all(
            r["current_prompt"]
            and r["http_status"] == 200
            and r["usage"]["output_tokens"] <= spec["limits"][1]
            for r in rows
        )
        paid.extend(rows)
        initial = read(p / "initial.json")
        assert {k: v["sha256"] for k, v in initial.items()} == spec["fixtures"][case]
        final = read(p / "final.json")
        clean = all(
            {k: v for k, v in tree.items() if k != "run.log"} == initial
            for tree in [final, *(r["workspace"] for r in rows)]
        )
        acts = load(p, "orch", 1)
        list(matched(rows, acts))
        lines = []
        if (p / "run.log").exists():
            assert sha(p / "run.log") == final["run.log"]["sha256"]
            lines = (p / "run.log").read_text().splitlines()
        checks = evidence(case, acts, lines)
        result = read(p / "result.json")
        answer = final_text("orch", (p / "turn-1/stdout.txt").read_text())
        delivered = bool(
            answer
            and rows[-1]["delivered"]
            and result["exit"] == 0
            and result["ms"] < spec["timeout"] * 1000
        )
        out[tag] = {
            **result,
            **checks,
            "answer": answer,
            "markers_digest": digest(str(lines)),
            "delivered": delivered,
            "source_unchanged": clean,
            "meter": sha(log),
            "usage": usage,
            "requests": len(rows),
            "mechanical": all(
                (
                    checks["markers"],
                    checks["commands"],
                    checks["observed_exits_and_order"],
                    delivered,
                    clean,
                )
            ),
        }
        print(
            tag, result["ms"], out[tag]["mechanical"], checks["overlap"], answer[:280]
        )
    spent = ledger_check(read_lines(root / "ledger.jsonl"), paid, spec["cap"])
    assert abs(spent - sum(v["usage"]["usd"] for v in out.values())) < 1e-10
    return {
        "plan": spec,
        "registration": REG,
        "attempts": out,
        "paid": len(paid),
        "spent": spent,
        "ledger": sha(root / "ledger.jsonl"),
        "review": {
            n: sha(Path(__file__).with_name(n))
            for n in (
                "command_defaults_review.py",
                "command_pair_review.py",
                "command_pair_transfer_review.py",
                "response_rounds.py",
            )
        },
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    save(Path(sys.argv[4]), review(*(Path(s) for s in sys.argv[1:4])))
