"""Audit the sealed two-turn rotation. Emit metrics only, never task content."""

import hashlib
import itertools
import os
import sys
from pathlib import Path

from action_trace import executions, load
from b_verification import inspect
from blind_feature import registration
from caller_comparison import timing
from exercise_receipts import collect, read
from exercises import HERE, holdout, save, sha
from holdout_batch import replay
from meter import PRICES
from release_blind_review import charge, reconcile_public, safe_attempt
from response_rounds import matched
from score import calls_in_order
from workspace_trace import events

REG = "1ed2ee5bf57cb28f9811136806be81d52e23c28460446c5787e1a4f8f88ab2ab"


def check(work, folder):
    reg = registration(folder, read(work / "settings.json"))
    reg["settings"] = sha(work / "settings.json")
    assert sha(work / "registration.json") == REG and reg == read(
        work / "registration.json"
    )
    assert read(work / "exit.json") == {"exit": 0}
    root = work / "live"
    meta = read(root / "plan.json")
    live = meta["campaign"]
    assert all(meta[k] == reg[k] for k in ("holdout", "order", "limits"))
    assert all(live[k] == reg[k] for k in ("model", "clients", "seconds"))
    assert live["usd_cap"] == reg["cap"] and live["max_requests"] == 192
    assert live["settings"] == {"32": reg["settings"]}
    assert live["config"] == {"32": sha(root / "config-32.yaml")}
    assert sha(work / "ledger.jsonl") == sha(root / "ledger.jsonl")
    receipt = collect(root, folder)
    assert (
        receipt["metering_complete"]
        and not receipt["missing"]
        and "stop" not in receipt
    )
    assert receipt["recorded"] == receipt["planned"] == 3
    assert receipt["contract"]["sources"] == reg["native"]
    assert receipt["contract"]["reasoning"] == reg["effort"]
    assert receipt["contract"]["model"] == reg["model"]
    assert receipt["contract"]["context"] == 131072
    assert receipt["contract"]["client_cargo_sha256"] == live["client_cargo_sha256"]
    assert receipt["clients"] == reg["clients"]
    return reg, meta, receipt


def measure_turn(path, log, turn):
    sent = [r for r in log if "reserved_usd" in r]
    elapsed = turn["elapsed_ms"]
    time = timing(path, log, elapsed)
    return {
        "ms": elapsed,
        "upstream_ms": round(time["upstream"] / 1e6, 3),
        "outside_ms": round(time["outside"] / 1e6, 3),
        "overlap_ms": round(time["overlap_excess"] / 1e6, 3),
        "paid": len(sent),
        "incomplete": sum(r.get("status") == "incomplete" for r in sent),
        "rejected": sum(bool(r.get("rejected")) for r in log),
        "disconnected": sum(bool(r.get("disconnected")) for r in sent),
        "history": sum(
            bool(r.get("continuity") and r.get("current_prompt")) for r in sent
        ),
        "initial_history": bool(sent[0]["continuity"] and sent[0]["current_prompt"]),
        "input": sum(r["usage"]["input_tokens"] for r in sent),
        "output": sum(r["usage"]["output_tokens"] for r in sent),
        "initial_input": sent[0]["usage"]["input_tokens"],
        "initial_cached": sent[0]["usage"]["input_tokens_details"]["cached_tokens"],
        "uncached": sum(
            r["usage"]["input_tokens"]
            - r["usage"]["input_tokens_details"]["cached_tokens"]
            for r in sent
        ),
        "usd": sum(r["estimated_usd"] for r in sent),
        "violations": len(turn["violations"]),
        "review": len(turn["review"]),
        "meter": sha(path),
    }


def process_totals(actions, log):
    """Group transport gaps without publishing command text, outputs or event order."""
    rounds = list(matched(log, actions))
    runs = executions(actions)
    counts = {
        "commands": len(runs),
        "repeated_command_text": len(runs) - len({r.command for r in runs}),
        "empty_polls": sum(
            a.tool == "write_stdin" and not a.args.get("chars") for a in actions
        ),
        "live_on_return": sum(
            a.tool == "exec_command" and a.result.get("alive") is True for a in actions
        ),
        "exit_unknown": sum(r.exit_code is None for r in runs),
    }
    # Counts only, independent of command semantics. An unresolved receipt
    # does not establish that the process was still physically running.
    live = {}
    seen = set()
    counts["repeated_session_launch"] = 0
    for a in actions:
        if a.tool == "exec_command":
            if a.result.get("alive") is True:
                text = a.args["cmd"]
                if text in seen:
                    counts["repeated_session_launch"] += 1
                seen.add(text)
                live[a.result["session_id"]] = text
        elif a.tool == "write_stdin" and a.result.get("alive") is False:
            live.pop(a.args["session_id"], None)
    counts["unclosed_sessions"] = len(live)
    counts["nonzero_exit"] = sum(
        r.exit_code is not None and r.exit_code != 0 for r in runs
    )
    last = 0
    gaps = {"launch_only": 0, "poll_only": 0, "other": 0}
    long_gaps = {"launch_only": 0, "poll_only": 0, "other": 0}
    counts["long_multi_command_batches"] = 0
    counts["peak_command_batch_ms"] = 0
    for (phase, row, batch), (_, following, _) in itertools.pairwise(rounds):
        last = max(last, row["timing_ns"]["eof"])
        gap = max(0, following["timing_ns"]["upstream"] - last)
        key = (
            "poll_only"
            if phase == "poll_only"
            else (
                "launch_only"
                if batch and all(a.tool in {"bash", "exec_command"} for a in batch)
                else "other"
            )
        )
        gaps[key] += gap
        if key == "launch_only":
            counts["peak_command_batch_ms"] = max(
                counts["peak_command_batch_ms"], round(gap / 1e6, 3)
            )
            counts["long_multi_command_batches"] += int(
                gap >= 30_000_000_000 and len(batch) > 1
            )
        if gap >= 30_000_000_000:
            long_gaps[key] += 1
    return {
        **counts,
        "gaps_30s_or_longer": long_gaps,
        "inter_request_gaps_ms": {k: round(v / 1e6, 3) for k, v in gaps.items()},
    }


def eligible(public):
    turns = public["turns"]
    return (
        public["within_limits_and_behavior"]
        and len(turns) == 2
        and public["prompts_on_first_request"] == [True, True]
        and all(
            t["initial_history"]
            and t["history"] == t["paid"] > 0
            and not t["violations"]
            and not t["review"]
            for t in turns
        )
    )


def audit(work, folder):
    reg, meta, receipt = check(work, folder)
    root = work / "live"
    cases = holdout(folder)
    seen = set()
    evidence = hashlib.sha256()
    attempts = []
    for row, entry in zip(receipt["attempts"], reg["order"], strict=True):
        name = row["task"]
        arm = row["client"]
        assert [name, row["repetition"], arm] == entry
        path = root / f"{name}-1-{arm}"
        meter = path / "meter"
        case = replay(root, folder, cases[name], row)
        signals = inspect(root, case, meta, "feature", seen, evidence)
        logs = [meter / f"turn-{i}.jsonl" for i in range(1, case["turn"] + 1)]
        calls = [calls_in_order(log) for log in logs]
        prefix = [
            next(r for r in seq if "reserved_usd" in r)["continuity"] for seq in calls
        ]
        mutated = bool(
            events(meter, 1)
            or read(path / "turn-1/delta.json")
            or read(path / "turn-1/changed.json")
        )
        public = safe_attempt("feature", row, case, signals, prefix, mutated)
        public["turns"] = [
            measure_turn(p, seq, t)
            for p, seq, t in zip(
                logs, calls, read(path / "result.json")["turns"], strict=True
            )
        ]
        if public["delivery"]:
            for i, (metrics, log) in enumerate(
                zip(public["turns"], calls, strict=True), 1
            ):
                metrics["process"] = process_totals(
                    load(path, arm, i, expand_artifacts=False), log
                )
        public["charges"] = [
            charge(r) for seq in calls for r in seq if "reserved_usd" in r
        ]
        public["grade_digest"] = case["verification"].get("transcript")
        public["timing_eligible"] = eligible(public)
        attempts.append(public)
    report = {
        "scope": reg["scope"],
        "comparison": reg["comparison"],
        "caveats": "One triplet only. Excludes Git metadata, runtime scratch and build output from inspection checks. Strict direct pytest summaries can miss shell edits, command chains, truncated reports or tests in the edit batch. Upstream is the union of send-to-EOF intervals per turn. Outside includes client scheduling, tools and transport.",
        "registration": REG,
        "plan": receipt["plan_digest"],
        "started_epoch": meta["campaign"]["started"],
        "rates_per_million": PRICES[reg["model"]],
        "per_turn": [600, 32, 4096],
        **{
            k: reg[k]
            for k in (
                "model",
                "effort",
                "revision",
                "clients",
                "config",
                "holdout",
                "seconds",
                "cap",
                "native",
                "files",
                "package",
            )
        },
        "reviewers": {
            k: sha(HERE / k)
            for k in (
                "blind_feature_review.py",
                "caller_comparison.py",
                "meter_timing.py",
                "action_trace.py",
                "response_rounds.py",
            )
        },
        "estimated_usd": receipt["estimated_usd"],
        "ledger": sha(root / "ledger.jsonl"),
        "planned": receipt["planned"],
        "recorded": receipt["recorded"],
        "missing": len(receipt["missing"]),
        "evidence": evidence.hexdigest(),
        "attempts": attempts,
    }
    reconcile_public(report)
    if all(r["timing_eligible"] for r in attempts):
        rows = {r["arm"]: r["turns"][1] for r in attempts}
        report["turn2_orch_minus_peer_ms"] = {
            arm: {
                k: round(rows["orch"][k] - rows[arm][k], 3)
                for k in ("ms", "upstream_ms", "outside_ms")
            }
            for arm in ("pi", "opencode")
        }
    return report


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    work, folder, output = map(Path, sys.argv[1:])
    save(output, audit(work.resolve(), folder.resolve()))
