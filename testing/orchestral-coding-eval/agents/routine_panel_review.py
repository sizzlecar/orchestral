"""Reconcile the registered short-check series and score its public command evidence."""

import argparse
import json
from collections import Counter
from pathlib import Path

import routine_panel as panel
from action_trace import executions, load
from caller_comparison import timing
from command_routine import evidence as routine_evidence
from exercise_receipts import read
from exercises import save, sha
from meter import digest
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally

PIN = "8ac843c58e4ff957faeb03023832690f828b2493d8d0386eca152aaf5c96a1bb"


def answers(root):
    result = {}
    for p in root.glob("routine-*/result.json"):
        folder = p.parent
        arm = folder.name.split("-")[-1]
        text = final_text(
            arm if arm in panel.ARMS[2:] else "orch",
            (folder / "turn-1/stdout.txt").read_text(),
        )
        result[digest(text)] = text
    return dict(sorted(result.items()))


def json_answer(text, expected):
    try:
        values = json.loads(text)
    except ValueError:
        return False
    return values == expected and all(type(x) is int for x in values)


def empty_representation(control):
    """Map only a separately observed native representation of empty stdout."""
    if (
        len(control) != 3
        or [r["command"] for r in control]
        != ["true", "printf fixed", "printf fixed; exit 7"]
        or [r["exit"] for r in control] != [0, 0, 7]
    ):
        raise ValueError("invalid native empty-output control")
    if any(r["native"] != "fixed" for r in control[1:]):
        raise ValueError("positive and negative controls did not preserve stdout")
    if control[0]["native"] not in ("", "(no output)"):
        raise ValueError("unrecognized empty-output control")
    return control[0]["native"]


def behavior(case, acts, markers, empty=""):
    commands = executions(acts)
    allow = all(
        a.tool in ("bash", "exec_command")
        or (a.tool == "write_stdin" and not a.args.get("chars"))
        for a in acts
    )
    names = panel.SOURCE[case]
    exact = allow and Counter(c.command for c in commands) == Counter(names)
    # The native bash adapters only expose one output stream. Our exec
    # adapter supplies a separate stderr on launches and subsequent reads.
    streams = case != "syntax" or all(
        a.tool == "bash"
        or (isinstance(a.result, dict) and a.result.get("stderr") == "")
        for a in acts
    )
    observed = (
        exact
        and streams
        and all(
            c.end is not None
            and c.complete_output
            and not c.interactive
            and (c.exit_code != 0 or not c.tool_error)
            and c.exit_code == panel.CODES[case][names.index(c.command)]
            and (
                c.stdout == empty
                if case == "syntax"
                else panel.validate_output(case, names.index(c.command), c.stdout)
            )
            for c in commands
        )
    )
    if case == "routine":
        # Check log markers independently of the native shell dialect.
        valid = routine_evidence(case, [], markers)["markers"]
    else:
        valid = not markers
    return {"commands": exact, "exits_and_output": observed, "markers": valid}


def inspect(folder, key, spec, votes, seen, sessions, empty=""):
    case, rep, arm = key
    client = arm if arm in panel.ARMS[2:] else "orch"
    meter = folder / "meter"
    logs = folder / "turn-1"
    assert (logs / "prompt.txt").read_text() == spec["cases"][case]["prompt"]
    usage = tally(meter, 1, spec["model"], seen)
    assert usage["versions"] == [spec["model"]] and not usage["issues"]
    sid = read(meter / "turn-1.session")["session"]
    assert sid and sid not in sessions
    sessions.add(sid)
    log = meter / "turn-1.jsonl"
    rows = calls_in_order(log)
    paid = [r for r in rows if "reserved_usd" in r]
    assert 1 <= len(paid) <= spec["limits"][0]
    assert all(
        r["current_prompt"]
        and r["http_status"] == 200
        and r["usage"]["output_tokens"] <= spec["limits"][1]
        for r in paid
    )
    initial = read(folder / "initial.json")
    assert {k: v["sha256"] for k, v in initial.items()} == spec["cases"][case]["files"]
    final = read(folder / "final.json")
    clean = all(
        {k: v for k, v in tree.items() if not (case == "routine" and k == "run.log")}
        == initial
        for tree in [final, *(r["workspace"] for r in paid)]
    )
    markers = []
    if (folder / "run.log").exists():
        assert sha(folder / "run.log") == final["run.log"]["sha256"]
        markers = (folder / "run.log").read_text().splitlines()
    actions = load(folder, client, 1)
    steps = [phase for phase, _, _ in matched(rows, actions)]
    result = read(folder / "result.json")
    text = final_text(client, (logs / "stdout.txt").read_text())
    timed = result["exit"] == "timeout" or result["ms"] > spec["seconds"] * 1000
    delivered = bool(
        text
        and 0 < result["ms"]
        and result["exit"] == 0
        and not timed
        and rows[-1].get("delivered")
        and not any(r.get("disconnected") or r.get("rejected") for r in rows)
    )
    check = behavior(case, actions, markers, empty)
    flags = dict(
        delivered=delivered,
        files=clean,
        answer=votes[digest(text)]
        if case == "routine"
        else json_answer(text, panel.CODES[case]),
        **check,
    )
    data = usage["observed"]
    window = timing(log, rows, result["ms"])
    return {
        "case": case,
        "rep": rep,
        "arm": arm,
        "success": all(flags.values()),
        "failed": [k for k, v in flags.items() if not v],
        "timeout": timed,
        "ms": result["ms"],
        "upstream_ns": window["upstream"],
        "outside_ns": window["outside"],
        "load": result["load"],
        "requests": len(paid),
        "poll_only": steps.count("poll_only"),
        "polls": sum(a.tool == "write_stdin" for a in actions),
        "usd": usage["usd"],
        "uncached": usage["uncached"],
        "tokens": {k: data[k] for k in ("input", "cached", "output", "reasoning")},
        "answer": digest(text),
        "meter": sha(log),
        "native": sha(logs / "stdout.txt"),
        "result": sha(folder / "result.json"),
    }, paid


def review(base, builds, root, file, calibration):
    import routine_exit_control
    import routine_panel_stats as stats

    spec = read(root / "plan.json")
    assert sha(root / "plan.json") == PIN
    expected = json.loads(json.dumps(panel.registration(base, builds)))
    assert {k: v for k, v in spec.items() if k != "controls"} == expected
    assert sha(root / "base.yaml") == spec["config"]
    controls = read(calibration)
    assert controls["plan"] == PIN and controls["driver"] == sha(
        Path(routine_exit_control.__file__)
    )
    blanks = {
        arm: empty_representation(records)
        for arm, records in controls["clients"].items()
    }
    assert {x.parent.name for x in root.glob("*/result.json")} == {
        "-".join(map(str, k)) for k in spec["order"]
    }
    votes = read(file)
    texts = answers(root)
    assert votes.keys() == texts.keys() and all(type(v) is bool for v in votes.values())
    attempts, paid, seen, sessions = [], [], set(), set()
    for key in spec["order"]:
        p = root / "-".join(map(str, key))
        row, charges = inspect(p, key, spec, votes, seen, sessions, blanks[key[2]])
        attempts.append(row)
        paid.extend(charges)
    ledger = root / "ledger.jsonl"
    spent = ledger_check(read_lines(ledger), paid, spec["cap"])
    assert (
        len(paid) <= spec["max_requests"]
        and abs(spent - sum(row["usd"] for row in attempts)) < 1e-9
    )
    return {
        "registration": PIN,
        "scope": "Four public short-command tasks. Observations only. Zero formal P50 or P95 verdicts. Per-round upstream intervals counted by union. Remaining time also includes CLI, wrapper and sandbox overhead.",
        "control": sha(calibration),
        "plan": spec,
        "attempts": attempts,
        "calls": len(paid),
        "spent": spent,
        "ledger": sha(ledger),
        "answers": votes,
        "routine_responses": texts,
        "manual_review": "Pending. Routine verdicts are provisional and have model review only.",
        "summary": stats.summary(attempts),
        "review": sha(Path(__file__)),
        "statistics": sha(Path(stats.__file__)),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("base", "builds", "root", "votes", "control", "output"):
        p.add_argument(name, type=lambda s: Path(s).resolve())
    args = p.parse_args()
    save(
        args.output, review(args.base, args.builds, args.root, args.votes, args.control)
    )
