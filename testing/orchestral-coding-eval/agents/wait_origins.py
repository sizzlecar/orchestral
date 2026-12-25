"""Attribute empty command polls to their actual launch, without running any commands."""

import argparse
from collections import Counter
from pathlib import Path

from a_receipts import read
from a_replacement import attempt_dir
from action_trace import load
from exercises import save, sha
from response_rounds import launch_delay_ms, matched
from score import calls_in_order


def trace(rounds):
    totals = Counter()
    sessions = {}
    for index, (phase, _, actions) in enumerate(rounds):
        totals["requests"] += 1
        launches = [a for a in actions if a.tool in ("bash", "exec_command")]
        totals["launches"] += len(launches)
        if len(launches) >= 2:
            totals["multi_command_requests"] += 1
            if len(launches) == len(actions):
                totals["only_multiple_commands"] += 1
            commands = [
                a.args.get("cmd", a.args.get("command", "")).split() for a in launches
            ]
            heads = {tuple(args[:2]) for args in commands}
            if {("cargo", "test"), ("cargo", "fmt")} <= heads:
                totals["includes_test_and_format"] += 1
                formats = [args for args in commands if args[:2] == ["cargo", "fmt"]]
                # Describe literal observations only. Never infer shell safety.
                if all(
                    args == ["cargo", "fmt", "--all", "--", "--check"]
                    for args in formats
                ):
                    totals["test_with_exact_format_check"] += 1
                elif all("--check" in args for args in formats):
                    totals["test_with_other_format_check_token"] += 1
                else:
                    totals["test_with_unclassified_format"] += 1
        for a in launches:
            if a.tool == "exec_command" and a.result.get("alive") is True:
                sid = a.result["session_id"]
                if type(sid) is not int or sid in sessions:
                    raise ValueError("ambiguous launch")
                sessions[sid] = (index, a.args)
        if phase != "poll_only":
            for a in actions:
                if a.tool == "write_stdin" and type(a.result.get("exit_code")) is int:
                    sessions.pop(a.args["session_id"], None)
            continue
        origins = []
        for action in actions:
            sid = action.args["session_id"]
            if type(sid) is not int or sid not in sessions or sessions[sid][0] >= index:
                raise ValueError("missing preceding session")
            origin = sessions[sid]
            origins.append(origin)
            args = origin[1]
            totals["poll_calls"] += 1
            if launch_delay_ms(args) == 1000:
                totals["one_second_launch_calls"] += 1
            if action.result.get("alive") is True:
                if action.result["session_id"] != sid:
                    raise ValueError("changed session")
            elif type(action.result.get("exit_code")) is int:
                totals["received_exit"] += 1
                totals["nonzero_exit"] += int(action.result["exit_code"] != 0)
                del sessions[sid]
        totals["poll_requests"] += 1
        totals[f"poll_width_{len(actions)}"] += 1
        if all(launch_delay_ms(o[1]) == 1000 for o in origins):
            totals["all_from_one_second_launch"] += 1
        if all(o[0] == index - 1 for o in origins):
            totals["immediately_after_launch"] += 1
        if len(actions) >= 2 and len({o[0] for o in origins}) == 1:
            totals["multiple_from_single_batch"] += 1
    return totals


def report(root, registration):
    plan = read(registration)
    if plan != read(root / "plan.json"):
        raise ValueError("different campaign")
    missing = {
        (t, n, a) for t in plan["tasks"] for n in range(1, 6) for a in plan["clients"]
    }
    totals = {arm: Counter() for arm in plan["clients"]}
    rows = []
    for t, n, arm in plan["order"]:
        missing.remove((t, n, arm))
        d = attempt_dir(root, plan, (t, n, arm))
        result = read(d / "result.json")
        if (result["task"], result["repetition"]) != (t, n) or not result["turns"]:
            raise ValueError("wrong attempt")
        peer = "orch" if arm == "baseline" else arm
        counts = Counter()
        for turn in range(1, 1 + len(result["turns"])):
            meter = calls_in_order(d / f"meter/turn-{turn}.jsonl")
            counts.update(trace(matched(meter, load(d, peer, turn))))
        totals[arm].update(counts)
        rows.append(
            {
                "task": t,
                "repetition": n,
                "arm": arm,
                "receipt": sha(d / "result.json"),
                "counts": counts,
            }
        )
    if missing:
        raise ValueError("missing attempt")
    return {
        "scope": "Observed model batches only. Co-issued commands do not imply independence, concurrent execution or savings.",
        "plan": sha(registration),
        "source": sha(Path(__file__)),
        "totals": totals,
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "registration", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise ValueError("require fresh output")
    save(args.output, report(args.root, args.registration))
