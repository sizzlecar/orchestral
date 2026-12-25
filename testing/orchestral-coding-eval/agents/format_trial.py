"""Review a frozen four-arm A diagnostic, without rerunning model-proposed commands."""

import hashlib
import json
import sys
from dataclasses import replace
from pathlib import Path

from a_campaign import CATALOG, SUITE
from a_receipts import ObservationReview, validated_reports
from action_trace import direct_test, executions, load
from caller_comparison import timing
from caller_rotation import timeline
from exercise_receipts import read
from exercises import HERE, sha
from meter import route
from native import cargo_profile, native_steps
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines, tally
from verification_coverage import evidence

FROZEN = "ff054fcb8469abe28c03382e38bba1b009459cb8edde7c35c81cb510c433fe41"


def order(actions, records):
    steps = [
        replace(a, start=i, end=i)
        for i, (_, _, batch) in enumerate(matched(records, actions), 1)
        for a in batch
    ]
    return [
        {
            "start": cmd.start,
            "end": cmd.end,
            "exit": cmd.exit_code,
            "command_sha256": hashlib.sha256(cmd.command.encode()).hexdigest(),
            "kind": "format"
            if cmd.command
            in (
                "cargo fmt --all -- --check",
                "cargo fmt --all --check",
                "cargo fmt --check",
            )
            else "test"
            if direct_test(cmd.command)
            else "review",
        }
        for cmd in executions(steps)
    ]


def decision(rows):
    """Apply the preregistered single-task screen. Check compound commands manually."""
    arms = {r["arm"]: r for r in rows}
    if (
        len(arms) != 4
        or len(rows) != 4
        or set(arms) != {"baseline", "pi", "orch", "opencode"}
    ):
        raise ValueError("missing or duplicate arm")
    candidate, base = arms["orch"], arms["baseline"]
    changes = candidate["observed"]["edit_batches"]
    commands = candidate["commands"]
    checks = [
        c["start"]
        for c in commands
        if c["kind"] == "test" and changes and c["start"] >= min(changes)
    ]
    fmt = [
        c["end"]
        for c in commands
        if c["kind"] == "format"
        and c["exit"] == 0
        and c["end"] is not None
        and changes
        and c["start"] > max(changes)
    ]
    return {
        "independent_delivery": candidate["eligible_for_review"],
        "direct_target_and_guard_after_last_edit": candidate["verification"].get("both")
        == 1,
        "successful_format_before_direct_tests": bool(
            checks and fmt and min(fmt) < min(checks)
        ),
        "at_least_ten_percent_faster": (
            10 * candidate["ms"] <= 9 * base["ms"]
            if base["eligible_for_review"] and candidate["eligible_for_review"]
            else None
        ),
    }


def review(root):
    p = read(root / "enrollment.json")
    jobs = root / "jobs"
    opts = read(root / "trial.json")
    if (
        sha(root / "enrollment.json") != FROZEN
        or any(sha(root / k) != v for k, v in p["settings"].items())
        or any(sha(HERE / k) != v for k, v in p["sources"].items())
        or sha(jobs / "stopped.json")
        != "2ecc9e1415b344a67aa1014da9901e9cb54864a279d96da47bb5a5bcc1f8ed69"
        or sha(root / "ledger.jsonl")
        != "4ad8d0222aed1bb4a96e4c5fc82faa917d09aef5197c5d7298112d6e83aa9778"
        or p["suite"] != SUITE
        or p["base"] != read(CATALOG)["base_commit"]
        or list(p["clients"]) != p["order"]
    ):
        raise ValueError("registration or setup changed")
    task = p["task"]
    config = dict(
        p,
        tasks=[task],
        effort="medium",
        wall_seconds=p["wall"],
        native=p["sources"],
        native_step_limits={
            a: native_steps("orch" if a == "baseline" else a, 12) for a in p["clients"]
        },
        client_cargo_sha256=hashlib.sha256(
            cargo_profile(opts["tools"]["macos_sdk"])
        ).hexdigest(),
        route=route(opts["connect_port"]),
    )
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    checks = tasks[task]["checks"]
    (target,) = checks[0]["fail_to_pass"]
    reports = validated_reports(jobs, config, tasks, 1)
    auditor = ObservationReview(config, tasks)
    rows = []
    seen = set()
    paid = []
    for i, arm in enumerate(p["order"]):
        if arm == "pi":
            if reports[arm] or any((jobs / f"client-{i}").rglob("*.starts")):
                raise ValueError("unexpected fourth client")
            rows.append(
                {"arm": arm, "status": "not_started", "eligible_for_review": False}
            )
            continue
        if list(reports[arm]) != [(task, 1)]:
            raise ValueError("unexpected attempt")
        result = reports[arm][task, 1]
        peer = "orch" if arm == "baseline" else arm
        folder = jobs / f"client-{i}" / task / "attempt-1"
        meter = folder / "meter/turn-1.jsonl"
        records = calls_in_order(meter)
        if arm == "baseline":
            if (
                sha(meter)
                != "273b2a56746e42d6f4e9214da2e659e36cc0c708a49ed38aa08f1c9c59f28ff5"
                or result != read(folder / "result.json")
                or result["status"] != "infrastructure_error"
                or result["verification"] is not None
                or not result["turns"][0]["timed_out"]
                or read(meter.with_suffix(".cleanup"))["metering_complete"] is not False
                or read(folder / "meter/manifest.json")["binary"]
                != config["clients"][arm]
                or read_lines(meter.with_suffix(".starts"))
                != [{"id": r["id"], "index": r["index"]} for r in records]
            ):
                raise ValueError("unexpected incomplete attempt")
            paid.extend(records)
            rows.append(
                {
                    "arm": arm,
                    "status": result["status"],
                    "eligible_for_review": False,
                    "meter": sha(meter),
                    "prompt": sha(folder / "turn-1/prompt.txt"),
                    "result": sha(folder / "result.json"),
                    "patch": sha(folder / "changes.patch"),
                    "requests": len(records),
                    "timed_out": True,
                    "verification": None,
                }
            )
            continue
        row = auditor.inspect(jobs, (task, 1, arm), result, paid)
        actions = load(folder, peer, 1)
        used = tally(folder / "meter", 1, p["model"], seen)
        if used["issues"] or used["versions"] != [p["model"]]:
            raise ValueError("unverified model usage")
        answer = final_text(peer, (folder / "turn-1/stdout.txt").read_text())
        ms = result["turns"][0]["elapsed_ms"]
        row.update(
            ms=ms,
            usage=used,
            status=result["status"],
            violations=result["violations"],
            independent=result["verification"]["commands"],
            commands=order(actions, records),
            verification=evidence(actions, records, checks),
            observed=timeline(actions, records, target),
            timing_ns=timing(meter, records, ms),
            meter=sha(meter),
            result=sha(folder / "result.json"),
            patch=sha(folder / "changes.patch"),
            prompt=sha(folder / "turn-1/prompt.txt"),
            answer=hashlib.sha256(answer.encode()).hexdigest(),
        )
        rows.append(row)
    ledger = read_lines(root / "ledger.jsonl")
    (gap,) = [r for r in paid if not r.get("provider_request_id")]
    if (
        gap.get("rejected") != "BrokenPipeError"
        or gap["index"] != 3
        or gap["delivered"]
        or {"usage", "http_status", "estimated_usd", "response_id", "calls"}
        & gap.keys()
        or [e["id"] for e in ledger if e["phase"] == "reserve"]
        != [r["id"] for r in paid]
        or [e for e in ledger if e["id"] == gap["id"]]
        != [{"phase": "reserve", "id": gap["id"], "usd": gap["reserved_usd"]}]
        or len({r["prompt"] for r in rows if "prompt" in r}) != 1
    ):
        raise ValueError("unexpected transport gap or different prompt")
    settled = ledger_check(
        [e for e in ledger if e["id"] != gap["id"]],
        [r for r in paid if r is not gap],
        p["cap"] - gap["reserved_usd"],
    )
    return {
        "registration": FROZEN,
        "auditor": sha(Path(__file__)),
        "plan": config,
        "rows": rows,
        "screen": decision(rows),
        "requests": len(paid),
        "estimated_usd": None,
        "held_usd": gap["reserved_usd"],
        "settled_estimated_usd": settled,
        "scope": "Stopped at client 3. One missing receipt. No timing, cost or stage comparison.",
        "ledger": sha(root / "ledger.jsonl"),
    }


if __name__ == "__main__":
    print(json.dumps(review(Path(sys.argv[1]).resolve()), indent=2))
