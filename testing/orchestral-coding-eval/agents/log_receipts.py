"""Offline reconciliation of the log diagnosis comparison, including native pages."""

import argparse
import hashlib
from collections import Counter
from pathlib import Path

import log_diagnosis as run
import paired_diagnostics as paired
from action_trace import executions, load
from exercises import HERE, save, sha
from log_diagnosis import CASES, EXPECTED, LIMITS, read
from native_evidence import ledger_check
from score import read_lines
from session import checked_blob


def verify_page(data, raw):
    start, end = data["offset"], data["next_offset"]
    if not (
        0 <= start <= end <= len(raw)
        and len(raw) == data["total_bytes"]
        and end - start == data["bytes_read"]
        and raw[start:end] == data["content"].encode()
        and data["complete"] is (end == len(raw))
    ):
        raise ValueError("page differs from stored bytes")


def traces(folder, client, name, fixture):
    calls = load(folder, client, 1)
    commands = executions(calls)
    archive = read(folder / "meter/turn-1.session").get("artifacts", {})
    pages = []
    for call in calls:
        if call.tool != "artifact_read" or call.error:
            continue
        data = call.result
        key = data["digest"]
        if key != data["artifact_ref"] or key != call.args["artifact_ref"]:
            raise ValueError("unmatched artifact reference")
        raw = checked_blob(folder / "meter/artifacts" / key, key, archive[key])
        verify_page(data, raw)
        pages.append(
            [
                call.args.get("max_bytes"),
                data["offset"],
                data["next_offset"],
                EXPECTED[name][2] in data["content"],
            ]
        )
    # The counter is independent of attempts rejected by a tool before launch.
    returned = [cmd for cmd in commands if cmd.exit_code is not None]
    single = (
        len(returned) == 1
        and returned[0].command == "./check"
        and returned[0].exit_code == EXPECTED[name][0]
        and not returned[0].interactive
        and all(c.command == "./check" and not c.interactive for c in commands)
    )
    restored = bool(
        single
        and hashlib.sha256(
            (returned[0].stdout + returned[0].stderr).encode()
        ).hexdigest()
        == fixture["log"]
    )
    return {
        "single_exit": single,
        "exact_log": restored,
        "page_ranges": pages,
        "calls": dict(Counter(c.tool for c in calls)),
    }


def metadata(meta, native, arm):
    client = "orch" if arm == "baseline" else arm
    expected = {
        "model": meta["model"],
        "reasoning": meta["reasoning"],
        "limits": meta["limits"][1:],
        "binary": meta["clients"][arm],
        "client": client,
        "native_step_limit": None if client == "pi" else meta["limits"][1],
        "context": 131072,
    }
    if (
        any(native.get(k) != v for k, v in expected.items())
        or not native["sources"]
        or any(v != meta["sources"].get(k) for k, v in native["sources"].items())
    ):
        raise ValueError("changed client or instrumentation")
    return client


def metrics(rows, draws=paired.DRAWS, *, numbered=False):
    cases = run.FOLLOWUP if numbered else CASES
    tasks = [paired.Task(name, "logs", name, "synthetic", "mac") for name in cases]
    arms = {arm: {} for arm in (*run.BUILDS, "pi", "opencode")}
    totals = {arm: Counter() for arm in arms}
    for row in rows:
        name, rep, arm = row["order"]
        if (name, rep) in arms[arm]:
            raise ValueError("duplicate result")
        arms[arm][name, rep] = {
            "automated": row["passed"],
            "timeout": row["timeout"],
            "fraction": row["ms"] / (1000 * LIMITS[0]),
            "ms": row["ms"],
            "usage": row["usage"],
        }
        counts = totals[arm]
        counts.update(
            {
                key: int(row[key])
                for key in (
                    "passed",
                    "delivered",
                    "exact",
                    "evidence",
                    "complete",
                    "exact_log",
                    "pages",
                    "commands",
                    "starts",
                )
            }
        )
        counts["repeat_process"] += row["starts"] > 1
        counts["extra_launch_calls"] += row["commands"] > 1
        counts["one_actual_run_with_correct_answer"] += all(
            row[k]
            for k in (
                "once",
                "single_exit",
                "allowed",
                "clean",
                "delivered",
                "evidence",
                "exact",
            )
        )
        counts["usd"] += row["usage"]["usd"]
        counts.update(
            {
                k: row["usage"]["observed"][k]
                for k in ("requests", "input", "cached", "uncached", "output")
            }
        )
    comparison = paired.analyze(tasks, arms, draws=draws)
    primary = comparison["comparisons"]["baseline"]
    ratio = primary["metrics"]["usd"]["point"]
    gates = {
        "at_least_19": totals["orch"]["passed"] >= 19,
        "improved_by_four": totals["orch"]["passed"] - totals["baseline"]["passed"]
        >= 4,
        "no_case_decline": primary["losses"] == 0,
        "no_repeated_command": totals["orch"]["repeat_process"]
        == totals["orch"]["extra_launch_calls"]
        == 0,
        "within_cost_guard": ratio is not None and ratio <= 1.10,
    }
    if numbered:
        checks = totals["orch"]
        del gates["at_least_19"], gates["improved_by_four"]
        gates.update(
            all_cases=checks["passed"] == 20,
            delivery=checks["delivered"] == 20,
            original_without_pages=all(
                not r["pages"] and r["passed"]
                for r in rows
                if r["order"][0] == "migration" and r["order"][2] == "orch"
            ),
            intact=checks["exact_log"] == checks["complete"] == 20,
            within_cost_guard=ratio is not None and ratio <= 1.05,
        )
    return {"totals": totals, "gates": gates, "paired": comparison}


def audit(meta, root, partial=False):
    numbered = meta["builds"] == run.NEW_BUILDS
    cases = run.FOLLOWUP if numbered else CASES
    if (not numbered and meta["builds"] != run.BUILDS) or meta["order"] != [
        list(k) for k in run.schedule(cases)
    ]:
        raise ValueError("unregistered builds or order")
    if read(root / "plan.json") != meta or any(
        sha(HERE / key) != value for key, value in meta["sources"].items()
    ):
        raise ValueError("unregistered revision")
    versions, profiles, sessions, seen = set(), set(), set(), set()
    requests, rows = [], []
    for order in meta["order"]:
        name, rep, arm = order
        folder = root / f"{name}-{rep}-{arm}"
        if partial and not (folder / "verified.json").exists():
            break
        manifest = read(folder / "meter/manifest.json")
        client = metadata(meta, manifest, arm)
        versions.add(manifest["model"])
        profiles.add(manifest["client_cargo_sha256"])
        if manifest["session"] in sessions:
            raise ValueError("session reused")
        sessions.add(manifest["session"])
        result = run.inspect(folder, name, client, seen, requests)
        if result != read(folder / "verified.json"):
            raise ValueError("different decision or native data")
        versions.update(result["usage"]["versions"])
        trace = traces(folder, client, name, meta["fixtures"][name])
        rows.append(
            {
                "order": order,
                **result,
                **trace,
                "timeout": read(folder / "result.json")["timed_out"],
            }
        )
    if len(versions) != 1 or len(profiles) != 1:
        raise ValueError("model or cargo profile mismatch")
    ledger = root / "ledger.jsonl"
    spent = ledger_check(read_lines(ledger), requests, meta["usd_cap"], partial=partial)
    if partial:
        return len(rows), len(requests), spent
    if len(rows) != 80 or {p.parent.name for p in root.glob("*/result.json")} != {
        "-".join(map(str, k)) for k in meta["order"]
    }:
        raise ValueError("missing or extra results")
    return {
        "scope": "Development only. Strict registered results retain all launch calls, including calls rejected before execution. Secondary one_actual_run_with_correct_answer counts a single observed process with matching exit and counter, tolerating rejected calls. exact_log compares unmodified stream bytes with the fixture. Page records contain requested bytes, start, end, and diagnostic code present. Four synthetic cases, no release, ranking or reliable latency inference.",
        "audit": sha(Path(__file__)),
        "statistics": sha(Path(paired.__file__)),
        "registration": sha(root / "plan.json"),
        "ledger": sha(ledger),
        "requests": len(requests),
        "usd": spent,
        **metrics(rows, numbered=numbered),
        "attempts": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registration", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path, nargs="?")
    args = parser.parse_args()
    if args.output is None:
        print(audit(read(args.registration), args.root, partial=True))
    else:
        if args.output.exists():
            parser.error("new output required")
        save(args.output, audit(read(args.registration), args.root))
