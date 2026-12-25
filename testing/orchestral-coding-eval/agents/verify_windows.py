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
GROUPS = REPORTS / "2026-12-25-verify-repair-groups.json"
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


def assign_groups(sources, groups):
    redo = list(map(tuple, groups["order"]))
    pairs = {k[:2] for k in redo}
    if (
        len(pairs) != 2
        or redo != [k for k in sources if k[:2] in pairs]
        or any(sources[k] != "supplement" for k in redo)
    ):
        raise ValueError("incomplete or overlapping groups")
    return {k: "groups" if k in redo else v for k, v in sources.items()}


def group_exit(root, plan, groups):
    """Record the frozen runner's nonzero aggregate status without rewriting it."""
    code = read(root / "exit.json")
    if (
        code != {"runner_exit": 1}
        or groups["runner"]
        != "7fd24dd567006eebceeaec50e49f5e43dea2ebe600ca41c984328e02648999b9"
    ):
        raise ValueError("unexpected replacement runner or exit")
    expected = Counter(a for _, _, a in groups["order"])
    reported = {}
    hashes = []
    for index, arm in enumerate(plan["clients"]):
        folder = root / "jobs" / f"client-{index}"
        report = read(folder / "report.json")
        summary = read(folder / "summary.json")
        total = report["planned_attempts"]
        n = expected[arm]
        if (
            not n < total
            or total != len(plan["tasks"]) * report["execution"]["repetitions"]
            or len(report["attempts"]) != n
            or any(r["status"] != "passed" for r in report["attempts"])
            or summary["planned_attempts"] != total
            or summary["completed_attempts"] != n
            or summary["not_run"] != total - n
            or summary["status_counts"] != {"passed": n}
            or summary["pass_rate"] is not None
        ):
            raise ValueError("exit not explained by planned count")
        reported[arm] = total
        hashes.append(sha(folder / "report.json"))
    return {
        **code,
        "reported_plans": reported,
        "registered_counts": dict(expected),
        "reports": hashes,
    }


def measure(prior, meter, extra=None, final=None):
    from verify_groups import incident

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
    groups = read(GROUPS)
    if extra is not None:
        if any(groups[k] != v for k, v in incident(extra).items()):
            raise ValueError("inconsistent interrupted window")
        sources = assign_groups(sources, groups)
        roots["supplement"] = extra
        reports["supplement"] = validated_reports(
            extra / "jobs", {**plan, **supplement}, tasks, 5
        )
    if final is not None:
        if (
            extra is None
            or read(final / "plan.json") != groups
            or (final / "jobs/stopped.json").exists()
            or any(
                sha(final / "meter" / (k + ".json")) != v
                for k, v in groups["settings"].items()
            )
        ):
            raise ValueError("incomplete or changed replacement")
        roots["groups"] = final
        reports["groups"] = validated_reports(
            final / "jobs", {**plan, **groups}, tasks, 5
        )
        check_inventory(
            final / "jobs", reports["groups"], list(map(tuple, groups["order"])), tasks
        )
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
    if extra is not None:
        for entry in groups["recorded"]:
            if entry not in groups["order"]:
                continue
            d = attempt_dir(extra, plan, entry)
            billed = tally(d / "meter", 1, plan["model"], identities)
            allowed = ["missing request identity"] if entry in groups["failed"] else []
            if not billed["versions"] and allowed:
                allowed.insert(0, "ambiguous model or pricing")
            if billed["issues"] != allowed:
                raise ValueError("unexpected discarded calls")
            if not allowed:
                t, n, a = entry
                inspect.inspect(
                    extra / "jobs", entry, reports["supplement"][a][t, n], []
                )
            versions.update(billed["versions"])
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
    if final is not None:
        amount = reconcile_workers(
            final / "meter/ledger.jsonl", streams["groups"], groups["usd_cap"]
        )
        if (
            sum(map(len, streams["groups"])) > groups["max_requests"]
            or abs(
                amount
                - sum(
                    r["usage"]["usd"] for r in observations if r["window"] == "groups"
                )
            )
            > 1e-9
        ):
            raise ValueError("groups charges differ")
    return {
        "scope": "Diagnostic only. Eligible requires delivery, scope and verified repair. Direct requires a successful named test after the last dedicated edit. Red before is a post hoc diagnostic for a named failure before the first dedicated edit proposal. No release, claims or timing credit.",
        "driver": sha(Path(__file__)),
        "previous": sha(PRIOR),
        "registration": sha(EXTRA),
        "supplement_ledger": sha(extra / "meter/ledger.jsonl") if extra else None,
        "supplement_usd": groups["settled_usd"] if extra else None,
        "groups_plan": sha(GROUPS),
        "groups_ledger": sha(final / "meter/ledger.jsonl") if final else None,
        "groups_usd": amount,
        "groups_exit": group_exit(final, plan, groups) if final else None,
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
    cli.add_argument("--final", type=Path)
    args = cli.parse_args()
    if args.output.exists():
        cli.error("use a new output path")
    save(args.output, measure(args.prior, args.meter, args.extra, args.final))
