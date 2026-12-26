"""Reconcile single-turn workloads and independently validate delivered code."""

import argparse
import ast
import json
import re
import sys
from pathlib import Path

import benchmark_delivery
import practice_checks
from action_trace import executions, load
from exercise_receipts import delivered, read
from exercise_stage import reconcile
from exercises import HERE, practice, save, sha
from extended_review import session_proof
from native import native_steps
from native_evidence import final_text
from performance_review import timings
from practice_review import delta, initial
from report_triplet import measure
from score import calls_in_order, check_turn, tally
from workload_rotation import ORDER, session
from workspace_trace import events

REG = "11408de6c63c751b06a74cb66c725e8f82f7f5c7bdd8a218039f4b7296f340f7"


def registration(root):
    source = root / "plan.json"
    assert sha(source) == REG
    plan = read(source)
    assert plan["order"] == ORDER and plan["config"] == sha(root / "config-32.yaml")
    configs = []
    for group, identity in plan["settings"].items():
        settings = root / group / "settings.json"
        assert sha(settings) == identity
        data = read(settings)
        assert data.pop("cap") == plan["caps"][group]
        assert data["identities"].pop("orch") == plan["clients"][group]
        data["tools"].pop("orch")
        configs.append(data)
    assert configs[0] == configs[1]
    for name, digest in plan["sources"].items():
        assert sha(HERE / name) == digest
    return plan


def evidence(folder, arm):
    turn = folder / "turn-1"
    answer = final_text(arm, (turn / "stdout.txt").read_text())
    changed = delta(turn)
    commands = executions(load(folder, arm, 1))
    origin, script = None, None
    try:
        origin, script = benchmark_delivery.benchmark(changed, answer)
    except (SyntaxError, TypeError, ValueError):
        origin = "needs_review"
    source = (changed.get("workload.py") or {}).get("text")
    imports = []
    if source:
        try:
            imports = [
                n.module if isinstance(n, ast.ImportFrom) else a.name
                for n in ast.walk(ast.parse(source))
                if isinstance(n, (ast.Import, ast.ImportFrom))
                for a in n.names
            ]
        except SyntaxError:
            imports = None
    return (
        {
            "files": sorted(changed),
            "answer": benchmark_delivery.digest(answer),
            "modules": imports,
            "benchmark_origin": origin,
            "script": benchmark_delivery.digest(script) if script else None,
            "commands": [
                {
                    "cmd": benchmark_delivery.digest(c.command),
                    "stdout": benchmark_delivery.digest(c.stdout),
                    "stderr": benchmark_delivery.digest(c.stderr),
                    "status": c.exit_code,
                    "tool_error": c.tool_error,
                    "complete": c.complete_output,
                    "mentions_timer": bool(
                        re.search(
                            r"perf_counter|timeit|bench", c.command, re.IGNORECASE
                        )
                    ),
                    "mentions_cache": "__pycache__" in c.command,
                    "cache_output": "__pycache__" in c.stdout + c.stderr,
                }
                for c in commands
            ],
        },
        source,
        script,
    )


def intervals(rows):
    """Measure holes in the union, including overlap and nested requests."""
    gaps = []
    previous = end = 0
    for i, r in enumerate(rows):
        start, stop = (r["timing_ns"][k] for k in ("upstream", "eof"))
        if not 0 <= start <= stop or (i and start < previous):
            raise ValueError("request order mismatch")
        previous = start
        if i:
            gaps.append(max(0, start - end))
        end = max(stop, end)
    return [round(ns / 1e6) for ns in gaps]


def audit(root):
    plan = registration(root)
    seen, sessions = set(), set()
    profiles = set()
    groups = {k: [] for k in plan["caps"]}
    rows = []
    for name, label in ORDER:
        group, arm = session(label)
        f = root / f"{name}-{label}"
        result = read(f / "result.json")
        assert result["client"] == arm and result["task"] == name
        task = practice.TASKS[name]
        assert read(f / "initial.json") == initial(task)
        meter = f / "meter"
        manifest = read(meter / "manifest.json")
        profiles.add(manifest["client_cargo_sha256"])
        assert manifest["route"] == "direct" and manifest["client"] == arm
        assert manifest["native_step_limit"] == native_steps(arm, plan["limits"][1])
        assert manifest["binary"] == plan["clients"][label]
        assert (
            manifest["model"] == plan["model"]
            and manifest["reasoning"] == plan["effort"]
        )
        assert manifest["limits"] == plan["limits"][1:]
        receipt = session_proof(f, task, result, sessions)
        (turn,) = result["turns"]
        usage = tally(meter, 1, plan["model"], seen)
        assert usage == result["usage"] and not usage["issues"]
        calls = calls_in_order(meter / "turn-1.jsonl")
        paid = check_turn(
            read(meter / "turn-1.cleanup"),
            calls,
            events(meter, 1),
            plan["limits"],
            plan["model"],
        )
        assert len(paid) == len(calls)
        groups[group].extend(paid)
        live = evidence(f, arm)[0]
        rows.append(
            {
                "name": name,
                "client": label,
                "session": receipt[0],
                "manifest": sha(meter / "manifest.json"),
                "meter": sha(meter / "turn-1.jsonl"),
                "result": sha(f / "result.json"),
                "delta": sha(f / "turn-1/delta.json"),
                "delivered": delivered(f, task, result),
                "ms": turn["elapsed_ms"],
                "usage": usage,
                "upstream_ms": measure(calls),
                "gap_ms": intervals(calls),
                "call_ms": [measure([r]) for r in calls],
                "tools": [v["calls"] for v in calls],
                "observed": live,
            }
        )
    assert len(profiles) == 1
    cost = {
        k: reconcile(root / k / "ledger.jsonl", v, plan["caps"][k])
        for k, v in groups.items()
    }
    assert abs(sum(r["usage"]["usd"] for r in rows) - sum(cost.values())) < 1e-9
    for key in ("response_id", "provider_request_id"):
        ids = [r[key] for g in groups.values() for r in g]
        assert all(ids) and len(set(ids)) == len(ids)
    return {
        "scope": "Same model and per-task caps. Prior already redirected Python caches. It predates per-command isolation. Timings between requests include all intervening tools and client work. A replay exit code does not establish benchmark validity. No stage score.",
        "plan": plan,
        "registration": REG,
        "cost": cost,
        "ledger": {k: sha(root / k / "ledger.jsonl") for k in groups},
        "reviewers": {
            k: sha(HERE / k)
            for k in (
                Path(__file__).name,
                "benchmark_delivery.py",
                "practice_review.py",
                "exercise_receipts.py",
                "action_trace.py",
                "report_triplet.py",
                "extended_review.py",
                "native_evidence.py",
            )
        },
        "attempts": rows,
    }


def require_runtime(log):
    text = log.read_bytes()
    if text.startswith(b"dyld[") and b"Library not loaded:" in text:
        raise RuntimeError("interpreter not loaded, no candidate verdict")


def validate(root, run):
    report = audit(root)
    if run:
        check, output = benchmark_delivery.replay(
            "D11", "def run(x): return x", "import workload; print(workload.run([3]))"
        )
        if check["exit"] != 0 or output != b"[3]\n":
            raise RuntimeError("isolated Python failed preflight")
    report["review_python"] = {
        "version": sys.version.split()[0],
        "binary": sha(Path(sys.executable).resolve()),
    }
    for row in report["attempts"]:
        name, label = row["name"], row["client"]
        folder = root / f"{name}-{label}"
        observed, source, script = evidence(folder, session(label)[1])
        assert observed == row["observed"]
        if run and not (folder / "behavior.json").exists():
            print(name, label, flush=True)
            assert not (folder / "behavior.log").exists()
            practice_checks.grade(folder)
        checked = read(folder / "behavior.json")
        assert (
            checked["probe"] == report["plan"]["sources"]["../practice/check.py"]
            and checked["delta"] == row["delta"]
        )
        log = folder / "behavior.log"
        require_runtime(log)
        lines = log.read_text().splitlines()
        row["independent"] = {
            **checked,
            "log": sha(log),
            "timing": timings(name, lines, checked["behavior"]),
            "raw": [json.loads(s) for s in lines if s.startswith("{")],
        }
        if script and source:
            saved = folder / "benchmark.json"
            if run and not saved.exists():
                assert not (folder / "benchmark.log").exists()
                result, output = benchmark_delivery.replay(name, source, script)
                (folder / "benchmark.log").write_bytes(output)
                save(
                    saved,
                    {**result, "script": observed["script"], "delta": row["delta"]},
                )
            require_runtime(folder / "benchmark.log")
            verdict = read(saved)
            assert (
                verdict["script"] == observed["script"]
                and verdict["delta"] == row["delta"]
            )
            assert verdict["log"] == sha(folder / "benchmark.log")
            row["benchmark_replay"] = verdict
    return report


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("root", type=Path)
    ap.add_argument("output", type=Path)
    ap.add_argument("--run", action="store_true")
    args = ap.parse_args()
    save(args.output, validate(args.root.resolve(), args.run))
