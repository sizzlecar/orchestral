"""Reconstruct delivery and cost for a frozen redraft study. No content scores."""

import argparse
import json
import math
import os
import random
import tempfile
from pathlib import Path

import redraft_study as study
from exercise_receipts import delivered, read
from exercises import HERE, practice, sha, snapshot
from meter import CONTEXT, PRICES, digest
from native_evidence import ledger_check
from score import paired, quantile, read_lines, tally
from workspace_trace import events

SEED = 20261223
DRAWS = 10_000


def outcome(log):
    incomplete = [i for i, row in enumerate(log) if row.get("status") == "incomplete"]
    # Tool proposals are observable in Responses. They do not establish real
    # execution. Only classify a text-only truncation with an earlier proposal.
    after_tools = [
        i
        for i in incomplete
        if not log[i]["calls"] and any(r.get("calls") for r in log[:i])
    ]
    return {
        "incomplete": len(incomplete),
        "text_cut_after_proposal": len(after_tools),
        "last_incomplete": bool(incomplete and incomplete[-1] == len(log) - 1),
        "delivered_after_cut": bool(after_tools and log[-1].get("delivered")),
        "cut_again": len(after_tools) > 1,
    }


def design(root):
    meta = read(root / "plan.json")
    cases = study.PANELS[meta["panel"]]
    if meta["panel"] in study.ENGINEERING:
        module = study.ENGINEERING[meta["panel"]]
        for key, value in module.contract().items():
            if meta.get(key) != value:
                raise ValueError("development registration changed")
        if meta["sources"] != {p.name: sha(p) for p in HERE.glob("*.py")}:
            raise ValueError("use the registered collection and grading code")
    if (
        meta["driver"] != sha(Path(study.__file__))
        or meta["config_source"] != sha(practice.REPO / "configs/orchestral.cli.yaml")
        or meta["driver_inputs"]
        != {
            "practice": sha(practice.HERE / "practice.py"),
            "cargo": sha(HERE / "cargo-config.toml"),
        }
        or meta["source"] != practice.SUITE["revision"]
        or list(meta["cases"]) != list(cases)
        or meta["cases"] != cases
        or meta["order"] != [list(s) for s in study.schedule(cases)]
        or meta["limits"] != [600, 32, 4096]
        or meta["model"] != "gpt-6-luna"
        or meta["config"] != sha(root / "config.yaml")
        or meta["wall_seconds"] != 21600
        or set(meta["clients"]) != set(study.ROSTER)
        or meta["clients"]["baseline"] == meta["clients"]["orch"]
    ):
        raise ValueError("inconsistent paired study design")
    for name in (
        "exercises.py",
        "score.py",
        "exercise_receipts.py",
        "followup_cases.py",
    ):
        if meta["sources"][name] != sha(HERE / name):
            raise ValueError("use the registered collection and metering code")
    return meta


def observations(root, *, allow_transport_gaps=False):
    meta = design(root)
    model = meta["model"]
    cases = study.PANELS[meta["panel"]]
    order = list(study.schedule(cases))
    sources = {
        name: sha(HERE / name)
        for name in (
            "native.py",
            "meter.py",
            "session.py",
            "cargo-config.toml",
            "process_tree.py",
            "workspace_trace.py",
            "native_evidence.py",
        )
    }
    seen, versions, launches, sessions = set(), set(), set(), set()
    rows, requests = [], []
    initial = {}
    missing = []
    expected = {f"{name}-{rep}-{arm}" for name, rep, arm in order}
    if {p.parent.name for p in root.glob("*/result.json")} - expected:
        raise ValueError("unexpected trial")
    for name, rep, arm in order:
        path = root / f"{name}-{rep}-{arm}"
        result_file = path / "result.json"
        result = read(result_file) if result_file.exists() else {}
        if "usage" not in result:
            missing.append(path.name)
            continue
        if missing:
            raise ValueError("attempts missing inside the serial schedule")
        task = cases[name]
        if name not in initial:
            with tempfile.TemporaryDirectory() as tmp:
                fixture = Path(tmp).resolve() / "workspace"
                mask = os.umask(0o077)
                try:
                    practice.prepare(task, fixture)
                finally:
                    os.umask(mask)
                initial[name] = snapshot(fixture)[0]
        if initial[name] != read(path / "initial.json"):
            raise ValueError("unexpected starting workspace")
        meter = path / "meter"
        manifest = read(meter / "manifest.json")
        client = "orch" if arm == "baseline" else arm
        turns = result["turns"]
        launch = manifest["session"]
        if (
            not launch
            or launch in launches
            or not 1 <= len(turns) <= len(task["turns"])
            or (result["task"], result["arm"], result["client"]) != (name, arm, client)
            or manifest["client"] != client
            or manifest["binary"] != meta["clients"][arm]
            or manifest["model"] != model
            or manifest["context"] != CONTEXT
            or manifest["limits"] != meta["limits"][1:]
            or manifest["reasoning"] != "medium"
            or manifest["sources"] != sources
        ):
            raise ValueError("inconsistent trial configuration")
        launches.add(launch)
        native = read(meter / "turn-1.session")["session"]
        if native in sessions or (client == "orch" and native != digest(launch)):
            raise ValueError("unexpected native session")
        sessions.add(native)
        usage = tally(meter, len(turns), model, seen)
        versions.update(usage["versions"])
        disconnected = allow_transport_gaps and usage["issues"] == [
            "missing request identity"
        ]
        if (
            usage != result["usage"]
            or (usage["issues"] and not disconnected)
            or len(versions) != 1
        ):
            raise ValueError("unreconciled model evidence")
        ok = delivered(path, task, result)
        if ok != result["delivered"]:
            raise ValueError("inconsistent delivery")
        phases = []
        for i, turn in enumerate(turns, 1):
            log = read_lines(meter / f"turn-{i}.jsonl")
            forwarded = [r for r in log if "reserved_usd" in r]
            if len(forwarded) > 32 or any(
                r["requested_model"] != model
                or (not disconnected or "usage" in r)
                and r["usage"]["output_tokens"] > 4096
                for r in forwarded
            ):
                raise ValueError("request outside the registered budget")
            requests.extend(forwarded)
            folder = path / f"turn-{i}"
            trace = events(meter, i)
            if meta["panel"] in study.ENGINEERING:
                from practice_review import delta

                if (
                    "LOCAL_NOTES.txt" in delta(folder)
                    or any(e["path"] == "LOCAL_NOTES.txt" for e in trace)
                    or turn["violations"]
                ):
                    raise ValueError("review protected workspace changes")
            elif read(folder / "delta.json") or turn["violations"] or trace:
                raise ValueError("review outstanding workspace violation")
            phases.append(
                {
                    **outcome(log),
                    "immediate_answer_cut": bool(
                        i > 1
                        and log
                        and log[0].get("status") == "incomplete"
                        and not log[0].get("calls")
                    ),
                    "ms": turn["elapsed_ms"],
                    "exit": turn["exit_code"],
                    "timeout": turn["timed_out"],
                    "needs_review": bool(
                        turn["review"] or read(folder / "changed.json")
                    ),
                }
            )
        rows.append(
            {
                "task": name,
                "repetition": rep,
                "arm": arm,
                "delivered": ok,
                "status": result["status"],
                "turns": phases,
                "ms": sum(t["ms"] for t in phases),
                "usage": usage,
                "result_digest": sha(result_file),
            }
        )
    return meta, rows, requests, missing, seen, versions


def collect(root, ledger_path):
    meta, rows, requests, missing, _, _ = observations(root)
    model = meta["model"]
    cases = study.PANELS[meta["panel"]]
    spent = ledger_check(
        read_lines(ledger_path), requests, meta["usd_cap"], bool(missing)
    )
    if not math.isclose(spent, sum(r["usage"]["usd"] for r in rows)):
        raise ValueError("estimated charges differ")
    return {
        "scope": "Development only. Delivery and truncation are observations, not correctness.",
        "plan_digest": sha(root / "plan.json"),
        "model": model,
        "rates": PRICES[model],
        "clients": meta["clients"],
        "budget": {
            "usd_cap": meta["usd_cap"],
            "per_turn": meta["limits"],
            "wall_seconds": meta["wall_seconds"],
        },
        "panel": meta["panel"],
        "planned": len(meta["order"]),
        "missing": missing,
        "recorded": len(rows),
        "requests_recorded": len(requests),
        "recorded_estimated_usd": round(spent, 10),
        "total_estimated_usd": None if missing else round(spent, 10),
        "attempts": rows,
        "comparison": None if missing else compare(rows, cases),
    }


def summarize(rows, cases=study.CASES):
    successes = sum(r["delivered"] for r in rows)
    usd = sum(r["usage"]["usd"] for r in rows)
    uncached = sum(r["usage"]["uncached"] for r in rows)
    turns = [t for row in rows for t in row["turns"]]
    return {
        "delivered": successes,
        "recorded": len(rows),
        "per_task": {
            name: sum(r["delivered"] for r in rows if r["task"] == name)
            for name in cases
        },
        "turns": len(turns),
        "turns_with_incomplete": sum(t["incomplete"] > 0 for t in turns),
        "terminal_incomplete": sum(t["last_incomplete"] for t in turns),
        "turns_with_text_cut_after_proposal": sum(
            t["text_cut_after_proposal"] > 0 for t in turns
        ),
        "turns_delivered_after_cut": sum(t["delivered_after_cut"] for t in turns),
        "turns_cut_again": sum(t["cut_again"] for t in turns),
        "immediate_answer_cuts": sum(t["immediate_answer_cut"] for t in turns),
        "immediate_answer_cuts_still_incomplete": sum(
            t["immediate_answer_cut"] and t["last_incomplete"] for t in turns
        ),
        "usd": round(usd, 10),
        "usd_per_delivery": usd / successes if successes else None,
        "uncached_per_delivery": uncached / successes if successes else None,
    }


def interval(values):
    # Undefined ratios in even one bootstrap draw are not silently excluded.
    if None in values:
        return None
    return [quantile(values, q) for q in (0.025, 0.975)]


def compare(rows, cases=study.CASES):
    by_arm = {arm: [row for row in rows if row["arm"] == arm] for arm in study.ROSTER}
    if [(r["task"], r["repetition"], r["arm"]) for r in rows] != list(
        study.schedule(cases)
    ):
        raise ValueError("comparisons require the complete schedule")
    summaries = {arm: summarize(records, cases) for arm, records in by_arm.items()}
    new = summaries["orch"]
    effects = {}
    names = list(cases)
    for peer, old in summaries.items():
        if peer == "orch":
            continue
        rng = random.Random(SEED)
        tasks = {}
        pair = {}
        for arm in ("orch", peer):
            pair[arm] = {
                (row["task"], row["repetition"]): {
                    "automated": row["delivered"],
                    "ms": row["ms"],
                }
                for row in by_arm[arm]
            }
            tasks[arm] = {
                key: sum(
                    row["usage"]["usd"] for row in by_arm[arm] if row["task"] == key
                )
                for key in names
            }
        differences, cost_ratios = [], []
        for _ in range(DRAWS):
            sample = rng.choices(names, k=len(names))
            a = sum(new["per_task"][name] for name in sample)
            b = sum(old["per_task"][name] for name in sample)
            differences.append((a - b) / new["recorded"])
            numerator = sum(tasks["orch"][name] for name in sample)
            denominator = sum(tasks[peer][name] for name in sample)
            cost_ratios.append(
                (numerator / a) / (denominator / b) if a and b and denominator else None
            )
        effects[peer] = {
            "delivery_difference": (new["delivered"] - old["delivered"])
            / new["recorded"],
            "delivery_difference_95": interval(differences),
            "usd_per_delivery_ratio": new["usd_per_delivery"] / old["usd_per_delivery"]
            if old["usd_per_delivery"] and new["usd_per_delivery"] is not None
            else None,
            "usd_per_delivery_ratio_95": interval(cost_ratios),
            "common_delivery_latency": paired(
                pair["orch"], pair[peer], set(pair[peer])
            ),
        }
    return {
        "bootstrap": {
            "seed": SEED,
            "draws": DRAWS,
            "unit": "whole task, exploratory only",
        },
        "arms": summaries,
        "orch_vs": effects,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study", type=Path)
    parser.add_argument("ledger", type=Path)
    args = parser.parse_args()
    print(json.dumps(collect(args.study, args.ledger), indent=2))
