"""Reconcile separate development windows without attributing missing cost or credit."""

import argparse
import os
from collections import Counter
from pathlib import Path

from a_receipts import ObservationReview, reconcile_workers, validated_reports
from a_replacement import attempt_dir
from action_trace import EDITS, direct_test, executions, load
from exercises import save, sha
from reproduction_trace import failures
from response_rounds import matched
from score import calls_in_order, tally
from verification_coverage import evidence
from verify_supplement import OLD, REPORTS, read, review

PRIOR = REPORTS / "2026-12-25-verify-repair-interruption.json"
EXTRA = REPORTS / "2026-12-25-verify-repair-supplement.json"
CATALOG = REPORTS.parent / "development/verify-repair.json"


def windows(plan, incident, supplement):
    if (
        incident["remaining"] != supplement["order"]
        or supplement["completed_prefixes"] != incident["completed_prefixes"]
    ):
        raise ValueError("changed remaining schedule")
    keys = [tuple(e) for e in plan["order"]]
    recorded = [tuple(r["entry"]) for r in incident["records"]]
    recorded.remove(tuple(incident["interrupted"]))
    remaining = list(map(tuple, supplement["order"]))
    if (
        len(keys) != len(set(keys))
        or Counter(keys) != Counter(recorded + remaining)
        or recorded != [e for e in keys if e in recorded]
        or remaining != [e for e in keys if e in remaining]
    ):
        raise ValueError("duplicate, missing or rearranged position")
    return {e: "supplement" if e in remaining else "original" for e in keys}


def check_inventory(jobs, reports, expected, tasks):
    actual = {(t, n, a) for a, rows in reports.items() for t, n in rows}
    if actual != set(expected) or len(actual) != len(expected):
        raise ValueError("unexpected results")
    for i in range(len(reports)):
        report = read(jobs / f"client-{i}/report.json")
        checks = [v["task"] for v in report["validations"]]
        if Counter(checks) != Counter(tasks.keys()):
            raise ValueError("incomplete reference coverage")


def reproduced(actions, calls, checks):
    """Secondary diagnostic only. Exclude tests proposed alongside the edit."""
    targets = {t for check in checks for t in check["fail_to_pass"]}
    earlier = []
    for _, _, batch in matched(calls, actions):
        if any(a.tool in EDITS for a in batch):
            break
        earlier.extend(batch)
    else:
        return False
    seen = set()
    # A failing cargo test may be a tool error in one CLI and a normal
    # nonzero exit in another. Require the same test transcript and exit.
    for cmd in executions(earlier):
        if (
            direct_test(cmd.command)
            and cmd.exit_code == 101
            and cmd.complete_output
            and cmd.end is not None
            and not cmd.interactive
        ):
            seen.update(failures(cmd.stdout))
    return bool(targets) and targets <= seen


def measure(prior, meter, extra=None):
    plan = read(OLD)
    record = review(prior, meter / "ledger.jsonl")
    supplement = read(EXTRA)
    if (
        record != read(PRIOR)
        or supplement["original"] != sha(OLD)
        or sha(CATALOG) != plan["catalog"]
    ):
        raise ValueError("changed original controls")
    sources = windows(plan, record, supplement)
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    inspect = ObservationReview(plan, tasks)
    control = validated_reports(prior / "jobs", plan, tasks, 5)
    check_inventory(
        prior / "jobs", control, [tuple(r["entry"]) for r in record["records"]], tasks
    )
    roots = {"original": prior}
    reports = {"original": control}
    if extra is not None:
        if (
            read(extra / "plan.json") != supplement
            or read(extra / "exit.json") != {"runner_exit": 0}
            or (extra / "jobs/stopped.json").exists()
            or any(
                sha(extra / "meter" / (k + ".json")) != digest
                for k, digest in supplement["settings"].items()
            )
        ):
            raise ValueError("incomplete or changed supplement")
        local = validated_reports(extra / "jobs", {**plan, **supplement}, tasks, 5)
        check_inventory(
            extra / "jobs",
            local,
            [e for e in sources if sources[e] == "supplement"],
            tasks,
        )
        roots["supplement"] = extra
        reports["supplement"] = local
    totals = {a: Counter() for a in plan["clients"]}
    streams = {key: [[] for _ in plan["tasks"]] for key in roots}
    observations = []
    identities = set()
    versions = set()
    partial = attempt_dir(prior, plan, record["interrupted"])
    # Include all identifiable calls in the interrupted attempt when checking uniqueness.
    interrupted = tally(partial / "meter", 1, plan["model"], identities)
    if interrupted["issues"] != ["missing request identity"]:
        raise ValueError("unexpected interruption issues")
    versions.update(interrupted["versions"])
    for key, phase in sources.items():
        if phase not in roots:
            continue
        name, rep, arm = key
        root = roots[phase]
        d = attempt_dir(root, plan, key)
        client = "orch" if arm == "baseline" else arm
        stream = streams[phase][plan["tasks"].index(name)]
        result = reports[phase][arm][name, rep]
        row = inspect.inspect(root / "jobs", key, result, stream)
        usage = tally(d / "meter", 1, plan["model"], identities)
        if usage["issues"]:
            raise ValueError("unknown usage or duplicate request")
        versions.update(usage["versions"])
        raw = d / "turn-1/stdout.txt"
        log = d / "meter/turn-1.jsonl"
        actions = load(d, client, 1)
        calls = calls_in_order(log)
        checks = evidence(actions, calls, tasks[name]["checks"])
        red = reproduced(actions, calls, tasks[name]["checks"])
        flags = {
            "recorded": 1,
            "red_before": int(red),
            "red_then_direct": int(red and checks.get("target", 0)),
            "delivered": int(row["delivered"]),
            "verified": int(row["verified"]),
            "eligible": int(row["eligible_for_review"]),
            "direct": checks.get("target", 0),
            "protected": checks.get("guard", 0),
            "both": checks.get("both", 0),
        }
        totals[arm].update(flags)
        observations.append(
            {
                "order": key,
                "window": phase,
                "result": sha(d / "result.json"),
                "meter": sha(log),
                "stdout": sha(raw),
                **flags,
                "usage": usage,
            }
        )
    if len(versions) != 1:
        raise ValueError("model version drift")
    amount = None
    if extra is not None:
        amount = reconcile_workers(
            extra / "meter/ledger.jsonl", streams["supplement"], supplement["usd_cap"]
        )
        if (
            sum(map(len, streams["supplement"])) > supplement["max_requests"]
            or abs(
                amount
                - sum(
                    r["usage"]["usd"]
                    for r in observations
                    if r["window"] == "supplement"
                )
            )
            > 1e-9
        ):
            raise ValueError("supplement charges differ")
    return {
        "scope": "Diagnostic only. Eligible requires delivery, scope and verified repair. Direct requires a successful named test after the last dedicated edit. Red before is a post hoc diagnostic for a named failure before the first dedicated edit proposal. No release, claims or timing credit.",
        "driver": sha(Path(__file__)),
        "previous": sha(PRIOR),
        "registration": sha(EXTRA),
        "supplement_ledger": sha(extra / "meter/ledger.jsonl") if extra else None,
        "supplement_usd": amount,
        "total_usd": None,
        "planned": len(sources),
        "observed": len(observations),
        "versions": sorted(versions),
        "totals": totals,
        "rows": observations,
    }


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for key in ("prior", "meter", "output"):
        cli.add_argument(key, type=Path)
    cli.add_argument("--extra", type=Path)
    args = cli.parse_args()
    if args.output.exists():
        cli.error("use a new output path")
    save(args.output, measure(args.prior, args.meter, args.extra))
