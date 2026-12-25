"""Reconcile two known caller trials from local archives, without executing tools.

Usage: python3 caller_comparison.py OLD_ROUND NEW_ROUND
Both paths contain enrollment.json, settings.json, jobs and the ledger.
"""

import hashlib
import itertools
import json
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

from a_campaign import CATALOG, SUITE
from a_receipts import ObservationReview, validated_reports
from action_trace import executions, load, passing_tests
from exercise_receipts import read
from exercises import HERE, sha
from meter import route
from meter_timing import measure
from native import cargo_profile, native_steps
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally
from verification_coverage import evidence


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def timing(log, raw, milliseconds):
    # Use the union of upstream intervals. Only split non-overlapping
    # requests where every response has a first content/tool delta.
    summary = measure(raw, read_lines(log.with_suffix(".starts")))
    intervals = summary["upstream_to_eof"]
    total = intervals["active"]
    outside = milliseconds * 1_000_000 - total
    if outside < 0:
        raise ValueError("request intervals exceed native turn")
    result = {
        "upstream": total,
        "outside": outside,
        "overlap_excess": intervals["overlap_excess"],
    }
    windows = [r["timing_ns"] for r in raw if "reserved_usd" in r]
    if not intervals["overlap_excess"]:
        result["gaps_after_round"] = [
            b["upstream"] - a["eof"] for a, b in itertools.pairwise(windows)
        ]
        if sum(result["gaps_after_round"]) != intervals["between"]:
            raise ValueError("request order disagrees with elapsed time")
    values = [s["to_delta"] for s in summary["samples"]]
    if not intervals["overlap_excess"] and None not in values:
        result.update(before_delta=sum(values), after_delta=total - sum(values))
    return result


def check(root, registration):
    jobs = root / "jobs"
    path = root / "enrollment.json"
    p = read(path)
    opts = read(root / "settings.json")
    if (
        sha(path) != registration
        or sha(root / "settings.json") != p["settings"]
        or opts["identities"] != p["clients"]
        or list(p["clients"]) != p["order"]
        or sorted(p["order"]) != ["opencode", "orch", "pi"]
        or any(sha(HERE / n) != d for n, d in p["sources"].items())
        or p["base"] != read(CATALOG)["base_commit"]
        or p["suite"] != SUITE
        or p["limits"] != [165, 12, 2048]
        or p["model"] != "gpt-6-luna"
        or p["cap"] != 0.15
        or p["wall"] != 1200
        or p["task"] != "instructions-path-validation"
        or (jobs / "stopped.json").exists()
    ):
        raise ValueError("unexpected registration or stopped run")
    name = p["task"]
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
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    reports = validated_reports(jobs, plan, tasks, 1)
    reviewer = ObservationReview(plan, tasks)
    file = "plugins/orchestral-project-instructions-fs/tests/discovery.rs"
    source = subprocess.check_output(
        ["git", "show", p["base"] + ":" + file], cwd=HERE, text=True
    )
    lines = source.splitlines()
    (target,) = tasks[name]["checks"][0]["fail_to_pass"]
    if (
        target not in lines[77]
        or '"C:private"' not in lines[83]
        or "is_err()" not in lines[91]
    ):
        raise ValueError("test reference changed")
    # Use the next test attribute as an independent boundary. The loop
    # closes on line 95, the test function itself closes on line 96.
    end = lines.index("#[test]", 78)
    excerpt = "\n".join(lines[77:end]).rstrip("\n")
    if excerpt.splitlines()[-1] != "}":
        raise ValueError("incomplete reference function")
    paid, seen, rows = [], set(), []
    for i, arm in enumerate(p["order"]):
        folder = jobs / f"client-{i}" / name / "attempt-1"
        record = reports[arm][name, 1]
        row = reviewer.inspect(jobs, (name, 1, arm), record, paid)
        log = folder / "meter/turn-1.jsonl"
        raw = calls_in_order(log)
        actions = load(folder, arm, 1)
        visible = load(folder, arm, 1, expand_artifacts=False)
        coverage = evidence(actions, raw, tasks[name]["checks"])
        steps = [
            replace(a, start=n, end=n)
            for n, (_, _, batch) in enumerate(matched(raw, visible), 1)
            for a in batch
        ]
        direct = [
            a.end
            for a in executions(steps)
            if a.exit_code == 0
            and not a.tool_error
            and a.complete_output
            and target in passing_tests(a.stdout)
        ]
        locations = []
        for a in steps:
            if a.tool != "text_search":
                continue
            for group in a.result.get("matches", []):
                if not isinstance(group, dict) or group.get("path") != file:
                    continue
                for loc in group.get("nearby_tests", []):
                    if loc["name"] == target:
                        locations.append(
                            {
                                "step": a.start,
                                "location": loc["line_number"],
                                "exact_excerpt": loc.get("source_excerpt") == excerpt,
                            }
                        )
        usage = tally(folder / "meter", 1, p["model"], seen)
        if usage["issues"] or usage["versions"] != [p["model"]]:
            raise ValueError("incomplete meter")
        text = final_text(arm, (folder / "turn-1/stdout.txt").read_text())
        row.update(
            timing_ns=timing(log, raw, record["turns"][0]["elapsed_ms"]),
            usage=usage,
            observed_checks=coverage,
            meter=sha(log),
            result=sha(folder / "result.json"),
            patch=sha(folder / "changes.patch"),
            answer=digest(text),
            batches=[r["calls"] for r in raw],
            exits=[e.exit_code for e in executions(actions)],
            target_pass_steps=direct,
            sample_visible_steps=[
                a.start for a in steps if "C:private" in str(a.result)
            ],
            test_locations=locations,
            status=record["status"],
            final_response={
                "status": raw[-1]["status"],
                "output": raw[-1]["usage"]["output_tokens"],
                "reasoning": raw[-1]["usage"]["output_tokens_details"][
                    "reasoning_tokens"
                ],
                "answer_present": bool(text.strip()),
            },
            patch_bytes=(folder / "changes.patch").stat().st_size,
            independent=record["verification"]["commands"],
            violations=record["violations"],
            ms=record["turns"][0]["elapsed_ms"],
            prompt=sha(folder / "turn-1/prompt.txt"),
        )
        rows.append(row)
    cost = ledger_check(read_lines(root / "ledger.jsonl"), paid, p["cap"])
    if len(paid) > 36 or abs(cost - sum(r["usage"]["usd"] for r in rows)) > 1e-8:
        raise ValueError("over budget or unreconciled ledger")
    return {
        "auditor": sha(Path(__file__)),
        "registration": registration,
        "plan": plan,
        "requests": len(paid),
        "estimated_usd": cost,
        "ledger": sha(root / "ledger.jsonl"),
        "reference_excerpt": digest(excerpt),
        "rows": rows,
    }


def compare(prior, current):
    previous = check(
        prior, "dfcb93cb950b1690d2c2b2ce8ef90facdcd9b6c24fe79bfae20cd10ae457dd7b"
    )
    new = check(
        current, "a4eeb1452aa5188055756fd6527bebed7a97c4176e8e427d66c3b4d36514a182"
    )
    if new["plan"]["earlier"] != previous["registration"]:
        raise ValueError("unexpected earlier registration")
    for k in (
        "suite",
        "base",
        "runner",
        "native",
        "limits",
        "effort",
        "model",
        "client_cargo_sha256",
        "route",
    ):
        if previous["plan"][k] != new["plan"][k]:
            raise ValueError(f"changed condition: {k}")
    for arm in ("opencode", "pi"):
        if new["plan"]["clients"][arm] != previous["plan"]["clients"][arm]:
            raise ValueError("peer version changed")
    rows = previous["rows"] + new["rows"]
    if len({r["prompt"] for r in rows}) != 1:
        raise ValueError("different prompts")
    for name in ("manifest.json", "turn-1.session"):
        sessions = [
            read(file)["session"]
            for run in (prior, current)
            for file in (run / "jobs").glob(f"client-*/*/attempt-*/meter/{name}")
        ]
        if len(set(sessions)) != len(rows) or len(sessions) != len(rows):
            raise ValueError("missing or reused session across rounds")
    for key in ("provider_request_id", "response_id", "id"):
        ids = [
            row[key]
            for run in [prior, current]
            for file in (run / "jobs").glob("client-*/*/attempt-*/meter/turn-1.jsonl")
            for row in calls_in_order(file)
            if "reserved_usd" in row
        ]
        if (
            len(set(ids)) != len(ids)
            or len(ids) != previous["requests"] + new["requests"]
        ):
            raise ValueError("duplicate or incomplete charge across rounds")
    return {
        "scope": "One known task per arm and build, no stage credit. Compare evidence and review answers manually. Times outside upstream intervals include all other work. No timing attribution or stable speed claim.",
        "previous": previous,
        "candidate": new,
    }


if __name__ == "__main__":
    print(
        json.dumps(
            compare(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()), indent=2
        )
    )
