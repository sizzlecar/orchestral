"""Distinguish recoverable command output from evidence requiring no artifact expansion."""

import argparse
import hashlib
import json
from collections import Counter
from dataclasses import replace
from pathlib import Path

import a_argument_costs
import action_trace
from a_replacement import attempt_dir
from action_trace import decode, direct_test, executions, verification_evidence
from exercises import save, sha
from response_rounds import read
from session import regular_file

TASKS = Path(__file__).resolve().parents[1] / "tasks.json"


def restrict(actions, native):
    """Keep verified process identities/exits, excluding stored chunks as full text."""
    result = []
    for action, original in zip(actions, native, strict=True):
        if replace(action, result=original.result) != original:
            raise ValueError("different tool observation")
        raw = original.result
        stored = (
            isinstance(raw, dict)
            and raw.get("kind") == "artifact"
            and raw.get("media_type") == "application/json"
        )
        if not stored:
            if action.result != raw:
                raise ValueError("unexpected expansion")
        elif action.tool in ("exec_command", "write_stdin"):
            action = replace(action, result={**action.result, "truncated": True})
        result.append(action)
    return result


def dropped_chunks(actions):
    """Identify the actual observation that lost bytes, including later polls."""
    live = {}
    counts = Counter()
    for a in actions:
        if a.tool not in ("exec_command", "write_stdin"):
            continue
        poll = a.tool == "write_stdin"
        test = live.pop(a.args["session_id"]) if poll else direct_test(a.args["cmd"])
        data = a.result
        if data.get("alive") is True:
            live[data["session_id"]] = test
        if not test or data.get("truncated") is not True:
            continue
        counts["orch_direct_truncated_chunks"] += 1
        counts["orch_direct_truncated_polls"] += int(poll)
        counts["orch_direct_bytes_dropped"] += data["dropped_bytes"]
        size = sum(len(data[stream].encode()) for stream in ("stdout", "stderr"))
        tokens = a.args.get("max_output_tokens")
        if type(tokens) is int and tokens >= 256 and 0 <= 4 * tokens - size <= 6:
            counts["orch_direct_at_requested_limit"] += 1
    return counts


def measure(actions, restricted, targets):
    totals = Counter(turns=1)
    for label, source in (("host", actions), ("without_expansion", restricted)):
        check = verification_evidence(source, targets)
        totals[label + "_target_pass"] += int(check["direct_target_pass"])
    for cmd, inline in zip(executions(actions), executions(restricted), strict=True):
        if "cargo test" not in cmd.command:
            continue
        log = cmd.stdout + cmd.stderr
        metrics = {
            "commands": 1,
            "unknown_exit": cmd.exit_code is None,
            "nonzero": cmd.exit_code not in (None, 0),
            "incomplete": not cmd.complete_output,
            "complete_needs_expansion": cmd.complete_output
            and not inline.complete_output,
            "incomplete_marker": not cmd.complete_output and "[... omitted ...]" in log,
            "incomplete_has_summary": not cmd.complete_output and "test result:" in log,
            "incomplete_exit_101": not cmd.complete_output and cmd.exit_code == 101,
            "incomplete_exit_zero": not cmd.complete_output and cmd.exit_code == 0,
        }
        totals.update(metrics)
        if direct_test(cmd.command):
            totals.update({"direct_" + k: v for k, v in metrics.items()})
    totals.update(dropped_chunks(actions))
    return totals


def attempts_with_native_results(opts, plan, admitted):
    attempts = iter(admitted)
    amended = read(opts.receipt)
    index = {e["key"]: e["turns"] for e in read(opts.index).values()}
    for entry in plan["order"]:
        task, rep, arm = entry
        swapped = entry in amended["order"]
        turns = index[f"{task}-{rep}-{arm}"]
        observed = []
        if arm == "orch":
            folder = attempt_dir(
                opts.output if swapped else opts.root,
                amended["isolated"] if swapped else plan,
                (task, 1 if swapped else rep, arm),
            )
            (journal,) = (folder / "session-journals").rglob("session-*.json")
            data = regular_file(journal)
            digest = hashlib.sha256(data).hexdigest()
            rows = json.loads(data)
        for i, turn in enumerate(turns, 1):
            case, client, replaced, records, actions = next(attempts)
            if (case, client, replaced) != (task, arm, swapped):
                raise ValueError("different order")
            native = actions
            if arm == "orch":
                if turn["raw"][journal.relative_to(folder).as_posix()] != digest:
                    raise ValueError("different unexpanded journal")
                native = decode(arm, rows, i)
            observed.append((records, actions, native))
        yield entry, observed
    if next(attempts, None) is not None:
        raise ValueError("unexpected attempt")


def analyze(opts):
    plan, _, _, admitted = a_argument_costs.admitted(opts)
    specs = {t["id"]: t["checks"] for t in read(TASKS)["tasks"]}
    arms = {arm: Counter() for arm in plan["clients"]}
    for (task, _, arm), turns in attempts_with_native_results(opts, plan, admitted):
        targets = {name for check in specs[task] for name in check["fail_to_pass"]}
        arms[arm]["attempts"] += 1
        for _, actions, native in turns:
            restricted = restrict(actions, native) if arm == "orch" else actions
            arms[arm].update(measure(actions, restricted, targets))
    return {
        "scope": "Public A only. Command text contains literal cargo test. Direct subset uses direct_test. Incomplete includes missing capture metadata. Target counts are turns with all named fail-to-pass checks evidenced after edits. Without expansion excludes commands requiring Orch JSON artifact expansion for complete text. It does not measure later artifact reads, model attention or task success.",
        "chunks": "Orch direct tests only. Count individual launch and poll observations with the truncation flag. At requested limit means at least 256 requested tokens and combined UTF-8 stream size within six bytes below four times that count. Dropped bytes are reported by the process tool.",
        "driver": sha(Path(__file__)),
        "decoder": sha(Path(action_trace.__file__)),
        "admission": sha(Path(a_argument_costs.__file__)),
        "tasks": sha(TASKS),
        "panel": sha(opts.panel),
        "waits": sha(opts.waits),
        "arms": arms,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in [
        "root",
        "original",
        "output",
        "receipt",
        "index",
        "panel",
        "mix",
        "waits",
        "report",
    ]:
        parser.add_argument(key, type=Path)
    opts = parser.parse_args()
    if opts.report.exists():
        parser.error("new output required")
    save(opts.report, analyze(opts))
