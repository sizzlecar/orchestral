"""Trace immediate completion polls in the admitted A set. No commands are replayed."""

import argparse
from collections import Counter
from pathlib import Path

from a_replacement import attempt_dir
from a_request_mix import launch_windows, partition, totals
from action_trace import EDITS, load
from exercise_receipts import read
from exercises import save, sha
from response_rounds import launch_delay_ms, matched
from score import calls_in_order


def paths(rounds):
    counts = Counter()
    pending = {}
    previous = {}
    for i, (kind, row, batch) in enumerate(rounds):
        launches = {}
        polls = {}
        for action in batch:
            if action.tool == "exec_command" and action.result.get("alive") is True:
                sid = action.result["session_id"]
                if type(sid) is not int or sid in launches or sid in pending:
                    raise ValueError("ambiguous launch")
                launches[sid] = action
            elif action.tool == "write_stdin":
                sid = action.args["session_id"]
                if type(sid) is not int or sid not in pending or sid in polls:
                    raise ValueError("ambiguous poll")
                polls[sid] = action
        if kind == "poll_only":
            counts["poll_batches"] += 1
            if not polls or len(polls) != len(batch):
                raise ValueError("incomplete poll batch")
            crossed_edit = any(
                a.tool in EDITS and a.error is False
                for sid in polls
                for _, _, earlier in rounds[pending[sid] + 1 : i]
                for a in earlier
            )
            counts["after_intervening_edit"] += int(crossed_edit)
            if previous.keys() == polls.keys():
                counts["immediate"] += 1
                counts["immediate_usd"] += row["estimated_usd"]
                counts["sessions"] += len(polls)
                counts["one_session"] += int(len(polls) == 1)
                counts["no_other_tools_at_launch"] += int(
                    len(rounds[i - 1][2]) == len(polls)
                )
                clean = []
                exits = []
                for sid, poll in polls.items():
                    start = previous[sid]
                    ready = (
                        start.error is False
                        and poll.error is False
                        and launch_delay_ms(start.args) == 1000
                        and start.args.get("session", {}).get("kind", "background")
                        == "background"
                        and not start.args.get("tty", False)
                        and not start.args.get("stdin_open", False)
                        and start.args.get("wait_mode", "completion") == "completion"
                        and poll.args.get("wait_mode") == "completion"
                        and poll.args.get("yield_time_ms") == 60000
                        and poll.args.get("chars", "") == ""
                    )
                    same = start.args.get("max_output_tokens") == poll.args.get(
                        "max_output_tokens"
                    )
                    early = bool(
                        start.result.get("stdout") or start.result.get("stderr")
                    )
                    partial = any(
                        a.result.get("truncated") or a.result.get("dropped_bytes")
                        for a in (start, poll)
                    )
                    code = poll.result.get("exit_code")
                    done = type(code) is int and not poll.result.get("alive")
                    counts["short_then_completion"] += int(ready)
                    counts["different_output_arg"] += int(not same)
                    counts["early_text"] += int(early)
                    counts["incomplete_output"] += int(bool(partial))
                    counts["known_exit"] += int(done)
                    counts["nonzero"] += int(done and code != 0)
                    exits.append(done)
                    clean.append(ready and same and done and not early and not partial)
                counts["all_exited"] += int(all(exits))
                if all(clean):
                    counts["no_text_same_limit_complete"] += 1
                    counts["no_text_same_limit_complete_usd"] += row["estimated_usd"]
        for sid, poll in polls.items():
            if poll.result.get("alive") is True:
                if (
                    poll.result.get("session_id") != sid
                    or poll.result.get("exit_code") is not None
                ):
                    raise ValueError("inconsistent continuation")
            else:
                del pending[sid]
        pending.update(dict.fromkeys(launches, i))
        previous = launches
    return counts


def analyze(opts):
    plan, amended = read(opts.original), read(opts.receipt)
    panel, mix = read(opts.panel), read(opts.mix)
    collected = read(opts.output / "reconciled.json")
    index = read(opts.index)
    pinned = {r["key"]: r for r in index.values()}
    if (
        sha(opts.original) != panel["registration"]
        or sha(opts.panel) != mix["panel"]
        or sha(opts.receipt) != panel["amendment"]
        or collected["amendment"] != panel["amendment"]
        or len(index) != len(pinned)
        or len(pinned) != len(plan["order"])
    ):
        raise ValueError("different A registration")
    costs = []
    windows = Counter()
    stats = Counter()
    for entry, obs in zip(plan["order"], collected["observations"], strict=True):
        task, rep, arm = entry
        if arm != "orch":
            continue
        replaced = entry in amended["order"]
        folder = (
            attempt_dir(opts.output, amended["isolated"], (task, 1, arm))
            if replaced
            else attempt_dir(opts.root, plan, entry)
        )
        result = folder / "result.json"
        evidence = pinned.pop(f"{task}-{rep}-{arm}")
        if (
            sha(result) != evidence["source"]
            or [obs["task"], obs["repetition"], obs["arm"]] != entry
            or replaced != obs.get("replacement", False)
            or len(evidence["turns"]) != len(read(result)["turns"])
        ):
            raise ValueError("different A attempt")
        stats["attempts"] += 1
        for i, turn in enumerate(evidence["turns"], 1):
            meter = f"meter/turn-{i}.jsonl"
            files = [
                folder / meter,
                *sorted((folder / "session-journals").rglob("session-*.json")),
            ]
            if len(files) != 2 or any(
                sha(file) != turn["raw"][file.relative_to(folder).as_posix()]
                for file in files
            ):
                raise ValueError("different A meter or journal")
            actions = load(folder, arm, i)
            rows = calls_in_order(folder / meter)
            windows.update(launch_windows(rows, actions))
            costs.append(partition(rows, actions, plan["model"]))
            stats.update(paths(list(matched(rows, actions))))
    if (
        windows != mix["orch_launch_windows"]
        or totals(costs, panel["summary"]["orch"]) != mix["arms"]["orch"]
        or stats["poll_batches"]
        != mix["arms"]["orch"]["by_response"]["poll_only"]["requests"]
    ):
        raise ValueError("different accounting")
    return {
        "scope": "A, Orch only. The next model response polls exactly the set of still-running launches from the previous response. No savings or duration inferred. Output limits compare explicit arguments. Intervening edits count successful dedicated edit calls between launch and poll.",
        "driver": sha(Path(__file__)),
        "mix": sha(opts.mix),
        "index": sha(opts.index),
        "turns": len(costs),
        "stats": {k: round(v, 10) for k, v in stats.items()},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in (
        "root",
        "original",
        "output",
        "receipt",
        "index",
        "panel",
        "mix",
        "report",
    ):
        parser.add_argument(key, type=Path)
    opts = parser.parse_args()
    if opts.report.exists():
        parser.error("new report required")
    save(opts.report, analyze(opts))
