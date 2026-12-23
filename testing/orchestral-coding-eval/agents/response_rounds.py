"""Attribute provider requests in a completed A prefix using matched native actions."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path

from action_trace import EDITS, executions, load
from exercise_receipts import read
from exercises import save, sha
from score import calls_in_order, collect, measured, quantile


def phase(batch):
    if not batch:
        return "without_tools"
    if all(a.tool == "write_stdin" and a.args.get("chars", "") == "" for a in batch):
        return "poll_only"
    if any(a.tool in EDITS for a in batch):
        return "with_edit"
    return "other"


def matched(records, actions):
    cursor = 0
    for row in records:
        if "reserved_usd" not in row:
            if row.get("rejected") == "request cap" and not row.get("calls"):
                continue
            raise ValueError("unidentified request")
        names = row["calls"]
        batch = actions[cursor : cursor + len(names)]
        if names != [a.tool for a in batch] or any(a.end is None for a in batch):
            raise ValueError("incomplete or inconsistent tool observations")
        cursor += len(batch)
        yield phase(batch), row, batch
    if cursor != len(actions):
        raise ValueError("extra native actions")


def processes(actions):
    live = {}
    counts = Counter()
    commands = executions(actions)
    counts["commands"] += len(commands)
    for a in actions:
        if a.tool == "exec_command" and a.result.get("alive") is True:
            live[a.result["session_id"]] = a
            counts["running_at_return"] += 1
        elif a.tool == "write_stdin":
            sid = a.args["session_id"]
            launch = live[sid]
            cmd = launch.args["cmd"]
            if a.args.get("chars", "") == "":
                counts["empty_polls"] += 1
                counts["launch_yield_1000"] += int(
                    launch.args.get("yield_time_ms") == 1000
                )
                counts["completion_60000"] += int(
                    a.args.get("wait_mode") == "completion"
                    and a.args.get("yield_time_ms") == 60000
                )
                for kind in ("test", "fmt"):
                    counts["after_cargo_" + kind] += int(
                        cmd.split()[:2] == ["cargo", kind]
                    )
            if (
                a.result.get("alive") is not True
                and type(a.result.get("exit_code")) is int
            ):
                counts["exit_on_poll"] += 1
                counts["nonzero_on_poll"] += int(a.result["exit_code"] != 0)
                del live[sid]
    for a in live.values():
        counts["no_terminal_observation"] += 1
        cmd = a.args["cmd"]
        if cmd == "cargo fmt --all -- --check" and any(
            c.start > a.start
            and c.command.startswith(cmd + " && ")
            and c.end is not None
            and c.exit_code == 0
            and not c.tool_error
            for c in commands
        ):
            counts["later_successful_format_chain"] += 1
    return counts


def inspect(root, registration, checkpoint):
    plan = read(registration)
    ref = read(checkpoint)
    tasks = plan["tasks"][: len(ref["tasks"])]
    if (
        plan != read(root / "plan.json")
        or ref["registration"] != sha(registration)
        or sorted(tasks) != ref["tasks"]
        or set(plan["clients"]) != set(ref["arms"])
    ):
        raise ValueError("unregistered tasks")
    attempts = collect(root / "jobs")["attempts"]
    data = {}
    times = {}
    for i, arm in enumerate(plan["clients"]):
        folder = root / "jobs" / f"client-{i}"
        index = {(r["task"], r["repetition"]): r for r in attempts[arm] if measured(r)}
        phases = defaultdict(Counter)
        proc = Counter()
        batches = Counter()
        paid = []
        times[arm] = {}
        for name, rep, client in plan["order"]:
            if client != arm or name not in tasks:
                continue
            record = index[name, rep]
            path = folder / name / f"attempt-{rep}"
            if read(path / "meter/manifest.json")["binary"] != plan["clients"][arm]:
                raise ValueError("different binary")
            if record["automated"]:
                times[arm][name, rep] = record["ms"]
            for turn in range(1, len(read(path / "result.json")["turns"]) + 1):
                actions = load(path, arm, turn)
                rows = calls_in_order(path / "meter" / f"turn-{turn}.jsonl")
                proc.update(processes(actions))
                for group, row, batch in matched(rows, actions):
                    paid.append(row)
                    phases[group].update(
                        requests=1, ms=row["ms"], estimated_usd=row["estimated_usd"]
                    )
                    if group == "poll_only":
                        batches[str(len(batch))] += 1
        expected = ref["arms"][arm]
        if (
            len(paid) != expected["requests"]
            or len(times[arm]) != expected["normal_and_verified"]
            or round(sum(r["estimated_usd"] for r in paid), 9) != expected["usd_all"]
        ):
            raise ValueError("checkpoint mismatch")
        for group in phases.values():
            group["estimated_usd"] = round(group["estimated_usd"], 9)
        data[arm] = {
            "phases": phases,
            "processes": proc,
            "poll_only_batch_sizes": batches,
        }
    timing = {}
    for opponent in ("pi", "opencode"):
        eligible = times["orch"].keys() & times[opponent].keys()
        timing[opponent] = {
            "common": len(eligible),
            "p50_ms": {
                arm: quantile([times[arm][k] for k in eligible], 0.5)
                for arm in ("orch", opponent)
            },
        }
    return {
        "scope": "A prefix, diagnostic only. Matched tool names in native order. Edit means dedicated editing tool. Empty process polls are counted separately from mixed requests and typed input. Request durations overlap process execution. The pairwise timings use mechanically verified deliveries pending review.",
        "registration": sha(registration),
        "checkpoint": sha(checkpoint),
        "collector": sha(Path(__file__)),
        "arms": data,
        "pairwise": timing,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "checkpoint", "output"):
        parser.add_argument(key, type=Path)
    opt = parser.parse_args()
    save(opt.output, inspect(opt.root, opt.registration, opt.checkpoint))
