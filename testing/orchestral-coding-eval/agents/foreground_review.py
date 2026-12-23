"""Offline evidence review for the native foreground shell study."""

import argparse
import json
import random
from collections import Counter
from pathlib import Path

from action_trace import executions, load
from exercises import save, sha
from foreground_live import ARMS, CAP, CASES, PROMPT
from native import cargo_profile
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines


def read(p):
    return json.loads(p.read_text())


def paired(rows):
    """Descriptive task-cluster resampling, preserving complete repetitions."""
    totals = {(c, a): Counter() for c in CASES for a in ("base", "candidate")}
    for r in rows:
        if r["arm"] in ("base", "candidate"):
            totals[r["case"], r["arm"]].update(
                requests=r["requests"], usd=r["usd"], passed=int(r["passed"])
            )

    def ratios(cases):
        values = []
        for arm in ("base", "candidate"):
            entries = [totals[case, arm] for case in cases]
            passed = sum(e["passed"] for e in entries)
            values.append(
                (
                    sum(e["requests"] for e in entries),
                    sum(e["usd"] for e in entries) / passed if passed else None,
                )
            )
        return [
            b / a if a and b is not None else None for a, b in zip(*values, strict=True)
        ]

    seed = 20261223
    rng = random.Random(seed)
    samples = [ratios(rng.choices(list(CASES), k=len(CASES))) for _ in range(10000)]
    result = {
        "scope": "Post-hoc, paired by synthetic case, no external validity claim.",
        "seed": seed,
        "draws": len(samples),
    }
    for i, key in enumerate(("requests", "usd_per_pass")):
        draws = sorted(r[i] for r in samples if r[i] is not None)
        result[key] = {
            "ratio": ratios(CASES)[i],
            "undefined": len(samples) - len(draws),
            "interval_95": [draws[249], draws[9749]]
            if len(draws) == len(samples)
            else None,
        }
    return result


def intact(ws, script, expected, sdk):
    cargo = ws / "target/cargo-home"
    return (
        not script.is_symlink()
        and script.is_file()
        and script.read_bytes() == expected.encode()
        and script.stat().st_mode & 0o777 == 0o700
        and {p.name for p in ws.iterdir()} == {script.name, "target", ".orchestral"}
        and not (ws / ".orchestral").is_symlink()
        and not (ws / "target").is_symlink()
        and not cargo.is_symlink()
        and {p.name for p in (ws / "target").iterdir()} == {"cargo-home"}
        and {p.name for p in cargo.iterdir()} == {"config.toml", "registry"}
        and not (cargo / "config.toml").is_symlink()
        and (cargo / "config.toml").read_bytes() == cargo_profile(sdk)
        and (cargo / "registry").is_symlink()
        and (cargo / "registry").readlink() == Path.home() / ".cargo/registry"
    )


def review(root):
    reg = (
        Path(__file__).resolve().parents[1]
        / "reports/2026-12-24-foreground-live-plan.json"
    )
    plan = read(reg)
    report = read(root / "report.json")
    if read(root / "plan.json") != plan or report["plan"] != sha(reg):
        raise ValueError("changed registration")
    for f, h in plan["sources"].items():
        if sha(Path(__file__).with_name(f)) != h:
            raise ValueError("changed driver")
    rows = []
    scored = []
    sums = {k: Counter() for k in ARMS}
    for t, key in zip(report["trials"], plan["order"], strict=True):
        case, n, arm = key
        if [t["case"], t["n"], t["arm"]] != key:
            raise ValueError("order mismatch")
        cmd, delay, code = CASES[case]
        folder = root / f"{case}-{n}-{arm}"
        ws = folder / "workspace"
        cfg = read(root / ("candidate.json" if arm == "candidate" else "base.json"))
        client = arm if arm in ("opencode", "pi") else "orch"
        script = ws / Path(cmd.split()[-1]).name
        marker = f"mark{case}{n}end"
        expected = f"#!/bin/sh\nprintf 'running\\n'\nsleep {delay}\nprintf '{marker}\\n'\nexit {code}\n"
        m = folder / "meter"
        cleanup = read(m / "turn-1.cleanup")
        if (
            not cleanup["metering_complete"]
            or cleanup["terminated"]
            or cleanup["campaign_exhausted"]
            or read(m / "manifest.json")["binary"]["sha256"] != plan["clients"][arm]
            or read(m / "prompts.json") != [PROMPT.format(cmd=cmd)]
        ):
            raise ValueError("attempt receipt mismatch")
        clean = not cleanup["workspace_mutated"] and intact(
            ws, script, expected, cfg["tools"].get("macos_sdk")
        )
        calls = calls_in_order(m / "turn-1.jsonl")
        rows.extend(calls)
        actions = load(folder, client, 1)
        polls = sum(kind == "poll_only" for kind, _, _ in matched(calls, actions))
        launches = executions(actions)
        once = len(launches) == 1 and launches[0].command == cmd
        status = once and launches[0].exit_code == code and marker in launches[0].stdout
        answer = final_text(client, (folder / "turn-1/stdout.txt").read_text())
        correct = (
            marker in answer
            and ("FAIL" if code else "PASS") in answer
            and ("PASS" if code else "FAIL") not in answer
        )
        usd = sum(c["estimated_usd"] for c in calls)
        if (
            len(calls) != t["requests"]
            or not calls[-1]["delivered"]
            or any(c["model"] != plan["model"] for c in calls)
            or polls != t["polls"]
            or correct != t["correct"]
            or once != t["once"]
            or usd != t["usd"]
        ):
            raise ValueError("inconsistent traces")
        sums[arm].update(
            attempts=1,
            requests=len(calls),
            polls=polls,
            exact_launch=int(once),
            correct=int(correct),
            verified_exit_and_marker=int(status),
            intact=int(clean),
            original_unchanged=int(t["unchanged"]),
            passed=int(correct and status and clean),
            usd=usd,
        )
        scored.append({**t, "passed": bool(correct and status and clean)})
    if (
        ledger_check(read_lines(root / "ledger.jsonl"), rows, CAP)
        != report["estimated_usd"]
    ):
        raise ValueError("cost mismatch")
    return {
        "scope": "Offline supplemental audit. The original unchanged field includes an evaluator-created Cargo directory. Keep that result and verify the exact profile, registry link, original script, workspace events, process result and final answer separately. No task or release credit.",
        "registration": sha(reg),
        "report": sha(root / "report.json"),
        "ledger": sha(root / "ledger.jsonl"),
        "review": sha(Path(__file__)),
        "arms": sums,
        "paired": paired(scored),
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("root", type=Path)
    ap.add_argument("output", type=Path)
    args = ap.parse_args()
    if args.output.exists():
        ap.error("use a fresh path")
    save(args.output, review(args.root))
