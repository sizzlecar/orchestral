"""Attribute admitted A costs to requests and fresh input to the preceding proposal."""

import argparse
import math
import os
import re
from collections import Counter, defaultdict
from dataclasses import replace
from pathlib import Path

import a_panel
from a_replacement import attempt_dir
from action_trace import direct_test, executions, load, passing_tests
from exercises import HERE, save, sha
from meter import quote
from response_rounds import launch_delay_ms, matched, processes, read
from score import calls_in_order


def partition(records, actions, model):
    """The first dedicated edit is a turn-local marker, not proof of a write."""
    edited = False
    previous = "first"
    phases = defaultdict(Counter)
    preceding = defaultdict(Counter)
    for kind, row, batch in matched(records, actions):
        usage = row["usage"]
        cost = quote(model, usage)
        if cost is None or cost != row["estimated_usd"] or row["model"] != model:
            raise ValueError("inconsistent price or observed model")
        details = usage["input_tokens_details"]
        uncached = usage["input_tokens"] - details["cached_tokens"]
        preceding[previous].update(requests=1, uncached=uncached)
        if kind == "other":
            kind = "after_edit" if edited else "before_edit"
        edited |= kind == "with_edit"
        previous = kind
        if kind in ("before_edit", "after_edit"):
            names = {a.tool for a in batch}
            if names <= {"bash", "exec_command"}:
                previous += "_shell"
            elif names <= {"read", "file_read"}:
                previous += "_read"
            else:
                previous += "_other"
        phases[kind].update(
            requests=1,
            usd=cost,
            uncached=uncached,
            cached=details["cached_tokens"],
            cache_write=details.get("cache_write_tokens", 0),
            output=usage["output_tokens"],
            reasoning=usage["output_tokens_details"]["reasoning_tokens"],
        )
    return phases, preceding


def totals(turns, expected):
    current, prior = defaultdict(Counter), defaultdict(Counter)
    for costs, inputs in turns:
        for group, subtotal in costs.items():
            current[group].update(subtotal)
        for group, subtotal in inputs.items():
            prior[group].update(subtotal)
    actual = Counter()
    for subtotal in current.values():
        actual.update(subtotal)
    if (
        any(actual[k] != expected["meter"][k] for k in actual if k != "usd")
        or any(
            sum(g[k] for g in prior.values()) != actual[k]
            for k in ("requests", "uncached")
        )
        or not math.isclose(
            actual["usd"], expected["usd"]["total"], rel_tol=0, abs_tol=1e-9
        )
    ):
        raise ValueError("different A totals")
    n = expected["automatic_passes"]
    return {
        "successful": n,
        "by_response": {
            key: {
                **value,
                "usd": round(value["usd"], 10),
                "per_success_usd": value["usd"] / n if n else None,
            }
            for key, value in current.items()
        },
        "by_previous_response": dict(prior),
    }


def followup(records, actions, packages):
    """Only later model responses can be reactions to a nonzero status."""
    rounds = list(matched(records, actions))
    timeline = [
        replace(a, start=i, end=i)
        for i, (_, _, batch) in enumerate(rounds)
        for a in batch
    ]
    commands = executions(timeline)
    whole = {f"cargo test -p {p}" for p in packages}
    failed = [
        c for c in commands if c.exit_code not in (None, 0) and c.command in whole
    ]
    if not failed:
        return Counter()
    first = min(c.end for c in failed)
    seen = [c for c in failed if c.end == first]
    messages = "\n".join(c.stdout + "\n" + c.stderr for c in seen)
    denied = bool(
        re.search(
            r"operation not permitted|permission denied|os error (?:1|13)\b",
            messages,
            re.IGNORECASE,
        )
    )
    retry = {c.start for c in commands if c.start > first and direct_test(c.command)}
    return Counter(
        nonzero=1,
        incomplete=int(any(not c.complete_output for c in seen)),
        permission_text=int(denied),
        with_later_test=int(bool(retry)),
        permission_text_and_later_test=int(denied and bool(retry)),
        later_test_proposals=len(retry),
        later_test_proposal_usd=math.fsum(rounds[i][1]["estimated_usd"] for i in retry),
    )


def notice_history(actions):
    """Inspect the stdout visible before each Orch diagnostic, within one Run."""
    counts = Counter()
    active = {}
    for action in actions:
        if action.tool not in ("exec_command", "write_stdin"):
            continue
        result = action.result
        poll = action.tool == "write_stdin"
        if poll:
            sid = action.args["session_id"]
            earlier, intact = active.pop(sid)
        else:
            sid = result.get("session_id")
            earlier, intact = "", True
        if result.get("test_notice"):
            counts["notices"] += 1
            counts["on_poll"] += int(poll)
            counts["prior_incomplete"] += int(not intact)
            counts["prior_stdout"] += int(bool(earlier))
            counts["prior_named_pass"] += int(intact and bool(passing_tests(earlier)))
        if result.get("alive") is True:
            if type(sid) is not int or sid in active or sid != result["session_id"]:
                raise ValueError("ambiguous process identity")
            out = result.get("stdout")
            intact &= (
                isinstance(out, str)
                and not result.get("dropped_bytes")
                and not result.get("truncated")
                and action.error is False
                and not action.args.get("chars")
            )
            active[sid] = (earlier + (out if isinstance(out, str) else ""), intact)
    return counts


def launch_windows(records, actions):
    """Associate explicit command windows with polls. Only earlier model batches count as history."""
    counts = processes(actions)
    previous = []
    first = True
    for kind, _, batch in matched(records, actions):
        if kind == "poll_only":
            counts[f"poll_only_batches_of_{len(batch)}"] += 1
        commands = [a.args for a in batch if a.tool == "exec_command"]
        for args in commands:
            words = args["cmd"].split()[:2]
            if words not in (["cargo", "test"], ["cargo", "fmt"]):
                continue
            name = words[1]
            counts[name + "_launches"] += 1
            counts[name + "_yield_1000"] += int(launch_delay_ms(args) == 1000)
            if first:
                first = False
                counts["first_" + name] += 1
                counts["earlier_one_second"] += int(1000 in previous)
                counts["earlier_all_omitted"] += int(
                    bool(previous) and set(previous) == {None}
                )
                counts["no_earlier_command"] += int(not previous)
        previous.extend(launch_delay_ms(a) for a in commands)
    return counts


def analyze(opts):
    panel = read(opts.panel)
    opts.private_review = None
    if a_panel.collect(opts) != {
        k: v for k, v in panel.items() if k != "verification_evidence"
    }:
        raise ValueError("changed A report")
    plan = read(opts.original)
    replacement = read(opts.receipt)["isolated"]
    arms = {k: [] for k in plan["clients"]}
    repeated = {k: Counter() for k in arms}
    notices = Counter()
    windows = Counter()
    packages = {
        t["id"]: {c["package"] for c in t["checks"]}
        for t in read(HERE.parent / "tasks.json")["tasks"]
    }
    for obs in read(opts.output / "reconciled.json")["observations"]:
        task, n, arm = obs["task"], obs["repetition"], obs["arm"]
        path = (
            attempt_dir(opts.output, replacement, (task, 1, arm))
            if obs.get("replacement")
            else attempt_dir(opts.root, plan, (task, n, arm))
        )
        for turn in range(1, len(read(path / "result.json")["turns"]) + 1):
            actions = load(path, arm, turn)
            rows = calls_in_order(path / f"meter/turn-{turn}.jsonl")
            arms[arm].append(partition(rows, actions, plan["model"]))
            repeated[arm].update(followup(rows, actions, packages[task]))
            if arm == "orch":
                notices.update(notice_history(actions))
                windows.update(launch_windows(rows, actions))
    return {
        "scope": "A, all admitted turns. Assign cost by current response and input by previous response within the same turn. Dedicated edits may fail, commands can also edit. Categories do not imply causality or savings.",
        "collector": sha(Path(__file__)),
        "panel": sha(opts.panel),
        "after_first_nonzero_whole_package": repeated,
        "orch_test_notices": notices,
        "orch_launch_windows": windows,
        "arms": {k: totals(v, panel["summary"][k]) for k, v in arms.items()},
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "root",
        "original",
        "runner",
        "settings",
        "output",
        "receipt",
        "panel",
        "report",
    ):
        parser.add_argument(name, type=Path)
    opts = parser.parse_args()
    if opts.report.exists():
        parser.error("new output required")
    save(opts.report, analyze(opts))
