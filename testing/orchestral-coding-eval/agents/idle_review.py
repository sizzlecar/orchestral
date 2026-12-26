"""Reconcile a two-turn CLI feature trial against its fixed registration."""

import json
import re
import sys
import tempfile
from collections import Counter
from pathlib import Path
from unittest.mock import patch

from a_source_ranges import catalog, observed, returned
from action_trace import executions, load
from caller_comparison import timing
from exercise_receipts import collect, read
from exercises import HERE, practice, save, sha, snapshot
from extended_review import session_proof
from holdout_checks import overlay
from idle_trial import CHECK, NAME, TASK, design, prepare, sources
from meter import digest
from native_evidence import final_text
from practice_checks import run_probe
from response_rounds import matched
from score import calls_in_order

REG = "77ae98b250ebd6269132c93b69f4ceaef0f705341bb214f633d8f1faef6164b9"


def replay(folder, path):
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp).resolve()
        root = scratch / "workspace"
        prepare(TASK, root)
        assert snapshot(root)[0] == read(folder / "initial.json")
        assert not read(folder / "turn-1/delta.json")
        changes = overlay(root, folder / "turn-2")
        result, log = run_probe(NAME, root, scratch, checks=CHECK)
        path.write_bytes(log)
        flags = json.loads(log.splitlines()[0])
        assert len(flags) == 19 and all(type(v) is bool for v in flags.values())
        assert result["behavior"] == all(flags.values())
        return dict(**result, checks=flags, transcript=sha(path), files=changes)


def lines_seen(batches, arm, lookup):
    hits = set()
    for phase, _, batch in batches:
        if phase == "with_edit":
            break
        for a in batch:
            hits.update(observed(lookup, returned(a, arm)))
    return hits


def batches_timed(batches, split):
    gaps = split.get("gaps_after_round")
    rows = []
    for i, (phase, r, actions) in enumerate(batches):
        t = r["timing_ns"]
        assert r["status"] == "completed"
        tools = r["calls"]
        if "write_stdin" in tools:
            raise ValueError(
                "review polling across batches before assigning shell exits"
            )
        commands = executions(actions)
        rows.append(
            {
                "index": r["index"],
                "phase": phase,
                "tools": tools,
                "errors": sum(a.error is True for a in actions),
                "upstream_ns": t["eof"] - t["upstream"],
                "gap_after_ns": gaps[i] if gaps is not None and i < len(gaps) else None,
                "first_delta_ns": t["first_delta"] - t["upstream"]
                if "first_delta" in t
                else None,
                "input_tokens": r["usage"]["input_tokens"],
                "cached_tokens": r["usage"]["input_tokens_details"]["cached_tokens"],
                "output_tokens": r["usage"]["output_tokens"],
                "reasoning_tokens": r["usage"]["output_tokens_details"][
                    "reasoning_tokens"
                ],
                "shell": [
                    {
                        "command": digest(c.command),
                        "exit": c.exit_code,
                        "tool_error": c.tool_error,
                        "unittest_counts": [
                            int(n)
                            for n in re.findall(
                                r"^Ran (\d+) tests? in ",
                                c.stdout + "\n" + c.stderr,
                                re.MULTILINE,
                            )
                        ],
                        "suite": bool(
                            re.search(r"\bpython3?\s+-B\s+-m\s+unittest\b", c.command)
                        ),
                        "output": digest(c.stdout),
                        "stderr": digest(c.stderr),
                    }
                    for c in commands
                ],
            }
        )
    return rows


def turn(folder, arm, index, elapsed, lookup):
    log = folder / "meter" / f"turn-{index}.jsonl"
    raw = calls_in_order(log)
    acts = load(folder, arm, index, expand_artifacts=False)
    batches = list(matched(raw, acts))
    split = timing(log, raw, elapsed)
    details = batches_timed(batches, split)
    gaps = split.pop("gaps_after_round", None)
    if gaps is not None:
        split["between"] = sum(gaps)
        split["edges"] = split["outside"] - sum(gaps)
        assert split["edges"] >= 0
    split["meter_to_first_receive"] = min(r["timing_ns"]["received"] for r in raw)
    logs = folder / f"turn-{index}"
    text = final_text(arm, (logs / "stdout.txt").read_text())
    hits = lines_seen(batches, arm, lookup)
    return {
        "elapsed_ms": elapsed,
        "time_ns": split,
        "pre_edit_source_lines": dict(Counter(k for k, _ in hits)),
        "batches": details,
        "delta": sha(logs / "delta.json"),
        "reply": digest(text),
        "meter": sha(log),
        "starts": sha(log.with_suffix(".starts")),
    }, hits


def inspect(folder, arm, output, sessions):
    raw = read(folder / "result.json")
    proof = session_proof(folder, TASK, raw, sessions)
    lookup, _ = catalog(sources())
    assert len(raw["turns"]) == 2
    (one, first), (two, next_seen) = [
        turn(folder, arm, i, t["elapsed_ms"], lookup)
        for i, t in enumerate(raw["turns"], 1)
    ]
    repeated = first & next_seen
    return {
        "turns": [one, two],
        "session": proof,
        "reread_before_edit": dict(Counter(k for k, _ in repeated)),
        "replay": replay(folder, output / f"{arm}.log"),
    }


def review(root, output):
    reg = read(root / "registration.json")
    assert sha(root / "registration.json") == REG
    assert reg["task"] == TASK and reg["files"] == design()
    assert all(sha(HERE / k) == v for k, v in reg["sources"].items())
    live = root / "live"
    plan = read(live / "plan.json")
    c = plan["campaign"]
    assert [plan["order"], plan["limits"][NAME]] == [reg["order"], reg["limits"]]
    assert c["settings"]["32"] == sha(root / "settings.json") == reg["settings"]
    assert c["config"]["32"] == sha(live / "config-32.yaml")
    assert [c["usd_cap"], c["seconds"]] == [reg["cap"], reg["seconds"]]
    assert sha(live / "ledger.jsonl") == sha(root / "ledger.jsonl")
    with patch.dict(practice.TASKS, {NAME: TASK}):
        data = collect(live)
    assert data["metering_complete"] and data["clients"] == reg["clients"]
    assert (
        data["contract"]["model"] == reg["model"]
        and data["contract"]["reasoning"] == reg["effort"]
    )
    sessions = set()
    for row in data["attempts"]:
        arm = row["client"]
        folder = live / f"{NAME}-1-{arm}"
        assert read(folder / "meter/manifest.json")["route"] == reg["route"]
        row.update(inspect(folder, arm, output, sessions))
    data.update(
        design=reg,
        registration=REG,
        ledger=sha(root / "ledger.jsonl"),
        method="Time from upstream dispatch to EOF is a union. Gaps between adjacent non-overlapping requests include dispatch, tool execution and persistence. First receive is relative to local meter creation. Pre-edit repeats use unique five-line source windows, without resolving archived content. Build tests overlapped some samples. No peer ranking.",
        python=sys.version.split()[0],
        interpreter=sha(Path(sys.executable).resolve()),
        reviewers={
            k: sha(HERE / k)
            for k in (
                "idle_review.py",
                "action_trace.py",
                "extended_review.py",
                "a_source_ranges.py",
                "caller_comparison.py",
                "response_rounds.py",
                "meter_timing.py",
                "holdout_checks.py",
            )
        },
    )
    return data


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    source, output = map(Path, sys.argv[1:])
    output.mkdir()
    save(output / "review.json", review(source.resolve(), output.resolve()))
