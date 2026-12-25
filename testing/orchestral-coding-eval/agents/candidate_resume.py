"""Reconcile a single three-client, two-turn A repair from private receipts."""

import argparse
import hashlib
import re
from dataclasses import replace
from pathlib import Path

import a_receipts
from a_campaign import CATALOG, SUITE
from a_receipts import ObservationReview, validated_reports
from action_trace import EDITS, direct_test, executions, load, passing_tests
from caller_comparison import digest, timing
from exercise_receipts import read
from exercises import HERE, save, sha
from meter import route
from native import cargo_profile, native_steps
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally
from verification_coverage import evidence
from workspace_trace import events


def build_times(command):
    """Read literal Cargo profile times, which can overlap model and sibling work."""
    if not direct_test(command.command) or not command.complete_output:
        return None
    # Some clients merge stderr into stdout. Keep multiple summaries separate.
    return [
        match.group(1)
        for stream in (command.stdout, command.stderr)
        for line in stream.splitlines()
        if (
            match := re.fullmatch(
                r"\s*Finished `test` profile .* target\(s\) in ((?:\d+m )?\d+(?:\.\d+)?s)",
                line,
            )
        )
    ]


def turn(folder, arm, n, outcome):
    path = folder / "meter" / f"turn-{n}.jsonl"
    segment = folder / f"turn-{n}"
    calls = calls_in_order(path)
    text = final_text(arm, (segment / "stdout.txt").read_text())
    changes = events(path.parent, n)
    elapsed = outcome["elapsed_ms"]
    data = {
        "ms": elapsed,
        "prompt": sha(segment / "prompt.txt"),
        "answer": digest(text) if text else None,
        "events": len(changes),
        "workspace": sha(path.with_suffix(".workspace")),
        "session_proof": sha(path.with_suffix(".session")),
        "meter": sha(path),
        "requests": sum("reserved_usd" in c for c in calls),
        "batches": [c.get("calls") for c in calls],
        "exit": outcome["exit_code"],
        "timeout": outcome["timed_out"],
    }
    if not outcome["timed_out"] and outcome["exit_code"] == 0:
        data["timing_ns"] = timing(path, calls, elapsed)
        actions = load(folder, arm, n)
        batches = list(matched(calls, actions))
        # Never infer order among siblings proposed in the same model response.
        ordered = [
            replace(a, start=i, end=i)
            for i, (_, _, batch) in enumerate(batches, 1)
            for a in batch
        ]
        last = max((a.start for a in ordered if a.tool in EDITS), default=None)
        data["last_edit_tool_batch"] = last
        data["only_polls"] = sum(kind == "poll_only" for kind, _, _ in batches)
        data["commands"] = [
            {
                "start_batch": c.start,
                "end_batch": c.end,
                "after_edit_tool": last is not None and c.start > last,
                "exit": c.exit_code,
                "tool_error": c.tool_error,
                "interactive": c.interactive,
                "command": digest(c.command),
                "complete": c.complete_output,
                "direct": direct_test(c.command),
                "cargo_reported_build_times": build_times(c),
                "named": len(passing_tests(c.stdout)) if c.complete_output else None,
            }
            for c in executions(ordered)
        ]
    return data


def review(root, registration):
    jobs = root / "jobs"
    p = read(root / "enrollment.json")
    opts = read(root / "settings.json")
    catalog = read(CATALOG)
    tasks = {t["id"]: t for t in catalog["tasks"]}
    name = p["task"]
    if (
        sha(root / "enrollment.json") != registration
        or sha(root / "settings.json") != p["settings"]
        or opts["identities"] != p["clients"]
        or list(p["clients"]) != p["order"]
        or sorted(p["order"]) != ["opencode", "orch", "pi"]
        or any(sha(HERE / n) != d for n, d in p["sources"].items())
        or not 0 < p["wall"]
        or p["base"] != catalog["base_commit"]
        or p["suite"] != SUITE
        or p["limits"] != [165, 12, 2048]
        or p["model"] != opts["model"]
        or p["limits"][1:] != opts["limits"]
        or p["cap"] != opts["cap"]
        or not tasks[name]["inspect_first"]
        or (jobs / "stopped.json").exists()
    ):
        raise ValueError("registration drift or stopped campaign")
    plan = dict(
        p,
        tasks=[name],
        effort="medium",
        wall_seconds=p["wall"],
        native=p["sources"],
        native_step_limits={a: native_steps(a, 12) for a in p["clients"]},
        client_cargo_sha256=hashlib.sha256(
            cargo_profile(opts["tools"]["macos_sdk"])
        ).hexdigest(),
        route=route(opts["connect_port"]),
    )
    reports = validated_reports(jobs, plan, tasks, 1)
    inspect = ObservationReview(plan, tasks)
    paid, seen, rows = [], set(), []
    for index, arm in enumerate(p["order"]):
        folder = jobs / f"client-{index}" / name / "attempt-1"
        if set(reports[arm]) != {(name, 1)}:
            raise ValueError("unexpected attempt inventory")
        record = reports[arm][name, 1]
        row = inspect.inspect(jobs, (name, 1, arm), record, paid)
        segments = record["turns"]
        usage = tally(folder / "meter", len(segments), p["model"], seen)
        if usage["issues"] or usage["versions"] != [p["model"]]:
            raise ValueError("incomplete usage or unverified native session")
        turns = [turn(folder, arm, n, t) for n, t in enumerate(segments, 1)]
        row.update(
            status=record["status"],
            usage=usage,
            turns=turns,
            inspection_clean=turns[0]["events"] == 0,
            violations=len(record["violations"]),
            result=sha(folder / "result.json"),
            patch=sha(folder / "changes.patch")
            if (folder / "changes.patch").exists()
            else None,
            independent=record["verification"],
        )
        if row["delivered"]:
            row["post_edit_named_checks"] = evidence(
                load(folder, arm, 2),
                calls_in_order(folder / "meter/turn-2.jsonl"),
                tasks[name]["checks"],
            )
        rows.append(row)
    charge = ledger_check(read_lines(root / "ledger.jsonl"), paid, p["cap"])
    if (
        len(paid) > len(rows) * 2 * p["limits"][1]
        or abs(charge - sum(r["usage"]["usd"] for r in rows)) > 1e-8
    ):
        raise ValueError("unreconciled charges")
    return {
        "scope": "Single development attempt per client. Independent repair, post-edit tests and delivery are distinct. No stage credit.",
        "plan": p,
        "effort": "medium",
        "client_cargo_sha256": plan["client_cargo_sha256"],
        "route": plan["route"],
        "registration": registration,
        "auditor": sha(Path(__file__)),
        "controls_driver": sha(Path(a_receipts.__file__)),
        "controls": {
            c: [
                sha(jobs / name / c / str(i) / "stdout.txt")
                for i in range(len(tasks[name]["checks"]))
            ]
            for c in ["reference", "regression"]
        },
        "ledger": sha(root / "ledger.jsonl"),
        "estimated_usd": round(charge, 10),
        "requests": len(paid),
        "rows": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("registration")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    save(args.output, review(args.root, args.registration))
