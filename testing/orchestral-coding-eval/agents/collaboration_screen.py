"""Independently rebuild D19 turn snapshots for one registered three-client screen."""

import argparse
import os
import re
import subprocess
import tempfile
import time
from pathlib import Path

import action_trace
import batch_intervals
import extended_review
import list_continuity
import meter_timing
import multi_turn_checks
import multi_verification_trace
import response_rounds
import rust_checks
from diagnosis_sensitivity import clean_root
from exercise_receipts import collect, delivered, read
from exercises import practice, save, sha, snapshot
from score import calls_in_order, read_lines


def timeline(meter, actions, elapsed_ms):
    """Count an entire sibling batch once. Gaps include tools and client work."""
    calls = calls_in_order(meter)
    intervals = meter_timing.measure(calls, read_lines(meter.with_suffix(".starts")))
    batches = list(response_rounds.matched(calls, actions))
    totals = batch_intervals.breakdown(batches, elapsed_ms)
    if totals["upstream_ns"] != intervals["upstream_to_eof"]["active"]:
        raise ValueError("overlapping upstream requests")
    return {
        "requests": len(calls),
        "poll_only_batches": totals["poll_batches"],
        "upstream_ms": round(totals["upstream_ns"] / 1e6),
        "between_ms": round(totals["between_ns"] / 1e6),
        "including_test_batches_ms": round(totals["test_ns"] / 1e6),
        "edges_ms": round(totals["edge_ns"] / 1e6),
    }


def reference_probe(template, initial, output):
    """Check the original CLI in isolation. Timings are separate from live grading."""
    package = rust_checks.PACKAGE
    with clean_root(template) as root:
        subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=90)
        if snapshot(root)[0] != initial:
            raise ValueError("fixture changed")
        sandbox = rust_checks.Sandbox(root)
        manifest = read(root / package / "tasks.json")
        base = manifest["base_commit"]
        task_id = manifest["tasks"][0]["id"]
        build = ["cargo", "build", "--offline", "--locked", "-q", "-p", package.name]
        if sandbox.run(*build)[0]:
            raise ValueError("original build failed")
        binary = root / "target/build/debug" / package.name
        code, _, err = sandbox.run(binary, "validate", "--repo", ".", "--task", task_id)
        if code == 0 or "not a tree object" not in err or base not in err:
            raise ValueError("original failure did not match")
        expected = sandbox.run(binary, "list")
        if expected[0] or not expected[1]:
            raise ValueError("empty baseline")
        pairs = []
        sdk_warnings = 0
        for order in (("cargo", "direct"), ("direct", "cargo")) * 2:
            pair = {}
            for mode in order:
                start = time.monotonic_ns()
                if mode == "direct" and sandbox.run(*build)[0]:
                    raise ValueError("rebuild failed")
                cmd = (
                    ["cargo", "run", *build[2:], "--"] if mode == "cargo" else [binary]
                )
                for _ in range(5):
                    actual = sandbox.run(*cmd, "list")
                    if actual[:2] != expected[:2]:
                        raise ValueError("list status or output drift")
                    if actual[2] != expected[2]:
                        if mode != "cargo" or not re.fullmatch(
                            r"warning: output of `xcrun` while finding MacOSX[.]sdk\s+"
                            r"[|]\s+= note: xcrun: error: couldn't create cache file "
                            r"'[^'\n]+/xcrun_db-[A-Za-z0-9]+' \(errno=Operation not permitted\)\s*",
                            actual[2],
                        ):
                            raise ValueError("unexpected list diagnostics")
                        sdk_warnings += 1
                pair[mode] = round((time.monotonic_ns() - start) / 1e6)
            pairs.append(pair)
        save(
            output / "reference-probe.json",
            {
                "scope": "Pristine fixture, no edits or parallel tasks. Four alternating pairs of five identical list calls after warmup. Direct includes one cargo build per pair. Separate sandbox launches. Not live timings.",
                "validate_failed_missing_tree": base,
                "task": task_id,
                "elapsed_ms": pairs,
                "cargo_run_sdk_cache_warnings": sdk_warnings,
            },
        )


def assess(output, trials, task):
    output.mkdir()
    with tempfile.TemporaryDirectory(prefix="collaboration-checks-") as tmp:
        template = Path(tmp).resolve() / "workspace"
        initial = multi_turn_checks.warm(task, template)
        ref = list_continuity.run(template, initial, output / "reference")
        list_continuity.valid_reference(ref)
        if list_continuity.compare(ref, ref)["help_has_both_options"]:
            raise ValueError("missing negative control")
        for p in trials:
            if read(p / "initial.json") != initial:
                raise ValueError("source drift")
            for n in range(1, len(read(p / "result.json")["turns"]) + 1):
                dest = output / f"{p.name}-{n}"
                info = multi_turn_checks.inspect_turn(
                    template, initial, "D19", p, n, dest
                )
                print(p.name, n, info["verified"], flush=True)
                if n == 3:
                    list_continuity.run(
                        template, initial, output / p.name, p / "turn-3"
                    )

        reference_probe(template, initial, output)


def audit(folder, output, build):
    root = folder / "live"
    design = read(folder / "registration.json")
    plan = read(root / "plan.json")
    campaign = plan["campaign"]
    if (
        {k: v for k, v in plan.items() if k != "campaign"} != design["design"]
        or campaign["clients"] != design["clients"]
        or campaign["model"] != design["model"]
        or campaign["usd_cap"] != design["usd_cap"]
        or campaign["seconds"] != design["seconds"]
        or sha(folder / "settings.json") != design["settings"]
        or set(plan["limits"]) != {"D19"}
        or sorted(plan["order"]) != [["D19", 1, c] for c in ("opencode", "orch", "pi")]
    ):
        raise ValueError("registration drift")
    audit = collect(root)
    task = practice.TASKS["D19"]
    trials = [root / f"{name}-{rep}-{c}" for name, rep, c in plan["order"]]
    if (
        not audit["metering_complete"]
        or audit["missing"]
        or audit["contract"]["reasoning"] != design["effort"]
    ):
        raise ValueError("incomplete screen")
    if build:
        assess(output, trials, task)
    sessions = set()
    rows = []
    ref = read(output / "reference/observations.json")
    list_continuity.valid_reference(ref)
    for p in trials:
        result = read(p / "result.json")
        client = result["client"]
        proof = extended_review.session_proof(p, task, result, sessions)
        trial = {
            "client": client,
            "result": sha(p / "result.json"),
            "sessions": proof,
            "delivered": delivered(p, task, result),
            "turns": [],
            "usage": result["usage"],
        }
        for i, t in enumerate(result["turns"], 1):
            dest = output / f"{p.name}-{i}"
            logs = p / f"turn-{i}"
            checks = extended_review.bound_checks(
                dest, sha(dest / "checks.json"), "D19", sha(logs / "delta.json")
            )
            verified = extended_review.verify_turn("D19", i, checks, dest)
            names = action_trace.passing_tests((dest / "cargo.log").read_text())
            if (
                checks["driver"] != sha(Path(rust_checks.__file__))
                or len(names) != checks["passed"]
            ):
                raise ValueError("independent test inventory mismatch")
            actions = action_trace.load(p, client, i)
            commands = (
                multi_verification_trace.inspect(actions, names) if names else None
            )
            meter = p / "meter" / f"turn-{i}.jsonl"
            trial["turns"].append(
                {
                    "elapsed_ms": t["elapsed_ms"],
                    **timeline(meter, actions, t["elapsed_ms"]),
                    "meter": sha(meter),
                    "delta": checks["delta"],
                    "checks": sha(dest / "checks.json"),
                    "verified": verified,
                    "list_checks": checks.get("list_checks", []),
                    "tests": sorted(names - rust_checks.EXPECTED),
                    "post_edit": commands,
                }
            )
            if i == 3:
                record = output / p.name / "observations.json"
                trial.update(
                    compatibility=list_continuity.compare(ref, read(record)),
                    legacy=sha(record),
                )
        trial["all_turns_verified"] = multi_turn_checks.observations(
            3, trial["turns"], trial["delivered"]
        )["delivered_and_verified"]
        rows.append(trial)
    drivers = [
        Path(__file__),
        *[
            Path(m.__file__)
            for m in [
                extended_review,
                list_continuity,
                multi_turn_checks,
                multi_verification_trace,
                rust_checks,
                action_trace,
                batch_intervals,
                response_rounds,
                meter_timing,
            ]
        ],
    ]
    return {
        "scope": "One D19 development trial per client. Per-turn replay, original test inventory and selected CLI compatibility. No full-stage or timing inference.",
        "registration": design,
        "drivers": {f.name: sha(f) for f in drivers},
        "plan": audit["plan_digest"],
        "ledger": sha(root / "ledger.jsonl"),
        "reference_probe": read(output / "reference-probe.json"),
        "reference": sha(output / "reference/observations.json"),
        "estimated_usd": audit["estimated_usd"],
        "rows": rows,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("folder", type=Path)
    ap.add_argument("checks", type=Path)
    ap.add_argument("report", type=Path)
    ap.add_argument("--build", action="store_true")
    args = ap.parse_args()
    os.umask(0o077)
    save(args.report, audit(args.folder.resolve(), args.checks.resolve(), args.build))
